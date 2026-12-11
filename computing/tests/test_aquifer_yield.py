"""Tests for the specific yield used for well depth: the yield is averaged over only the part of
a watershed that has a yield in the aquifer map, well depth is left empty when that part is under
MIN_KNOWN_YIELD_SHARE, unrecognised yield text stops the run, and an old aquifer cache is rebuilt.

Run in the container:
    docker compose exec backend python manage.py test computing.tests.test_aquifer_yield
"""

import json
import tempfile
from pathlib import Path
from unittest import TestCase

import geopandas as gpd
import numpy as np
import pandas as pd
from shapely.geometry import box

from computing.misc import aquifer_vector_local as avl
from computing.mws import generate_hydrology_local as ghl

YEAR_COLUMN = "2022_2023"


def _aquifers(*rows):
    """rows: (west, east, yield text) strips spanning latitude 0-1."""
    return gpd.GeoDataFrame(
        {"yeild__": [text for _, _, text in rows], "Principal_": "Sandstone"},
        geometry=[box(west, 0, east, 1) for west, east, _ in rows],
        crs="EPSG:4326",
    )


def _watersheds(*rows):
    """rows: (uid, west, east) watersheds spanning latitude 0-1."""
    return gpd.GeoDataFrame(
        {"uid": [uid for uid, _, _ in rows]},
        geometry=[box(west, 0, east, 1) for _, west, east in rows],
        crs="EPSG:4326",
    )


def _specific_yield(watersheds, aquifers):
    result = avl.compute_watershed_specific_yield(
        watersheds_gdf=watersheds,
        aquifers_projected=avl._prepare_aquifers_for_intersection(aquifers),
    )
    return result.set_index("uid")


class SpecificYieldTests(TestCase):
    def test_average_uses_only_the_part_with_a_yield(self):
        # 60% of the watershed is 3% rock, 40% has no yield. The old whole-watershed
        # average gave 0.6 * 3% = 1.8%.
        result = _specific_yield(
            _watersheds(("a", 0, 1)),
            _aquifers((0, 0.6, "Upto 3%"), (0.6, 1, "-")),
        )
        self.assertAlmostEqual(result.at["a", "yield_known_share"], 0.6, places=6)
        self.assertAlmostEqual(result.at["a", "weighted_avg_yeild"], 0.03, places=6)

    def test_area_weighted_between_known_yields(self):
        result = _specific_yield(
            _watersheds(("a", 0, 1)),
            _aquifers((0, 0.5, "Upto 2%"), (0.5, 1, "8 - 18%")),
        )
        self.assertAlmostEqual(result.at["a", "yield_known_share"], 1.0, places=6)
        self.assertAlmostEqual(result.at["a", "weighted_avg_yeild"], 0.10, places=6)

    def test_no_known_yield_gives_nan(self):
        result = _specific_yield(
            _watersheds(("a", 0, 1), ("b", 2, 3)),
            _aquifers((0, 1, "-"), (2, 3, "Upto 3%")),
        )
        self.assertEqual(result.at["a", "yield_known_share"], 0.0)
        self.assertTrue(np.isnan(result.at["a", "weighted_avg_yeild"]))

    def test_overlapping_polygons_are_not_double_counted(self):
        result = _specific_yield(
            _watersheds(("a", 0, 1)),
            _aquifers((0, 1, "Upto 2%"), (0, 1, "Upto 4%")),
        )
        self.assertAlmostEqual(result.at["a", "yield_known_share"], 1.0, places=6)
        self.assertAlmostEqual(result.at["a", "weighted_avg_yeild"], 0.03, places=6)

    def test_unrecognised_yield_text_stops(self):
        with self.assertRaisesRegex(ValueError, "Upto 2 %%"):
            avl._prepare_aquifers_for_intersection(
                _aquifers((0, 1, "Upto 2%"), (1, 2, "Upto 2 %%"))
            )

    def test_blank_and_dash_are_recognised_as_no_data(self):
        prepared = avl._prepare_aquifers_for_intersection(
            _aquifers((0, 1, "Upto 2%"), (1, 2, "-"), (2, 3, ""), (3, 4, "Not Explored"))
        )
        self.assertEqual(list(prepared["yeild__"]), ["Upto 2%"])


class WellDepthTests(TestCase):
    def _frame(self, uids):
        values = json.dumps({"DeltaG": -300.0})
        return pd.DataFrame({"uid": uids, YEAR_COLUMN: [values] * len(uids)})

    def _well_depths(self, frame):
        return [json.loads(value)["WellDepth"] for value in frame[YEAR_COLUMN]]

    def test_well_depth_empty_below_min_known_share(self):
        cache = pd.DataFrame(
            {
                "weighted_avg_yeild": [0.03, 0.03],
                "yield_known_share": [0.6, ghl.MIN_KNOWN_YIELD_SHARE - 0.01],
            },
            index=pd.Index(["a", "b"], name="uid"),
        )
        result = ghl._add_annual_well_depth(
            self._frame(["a", "b"]),
            annual_columns=[YEAR_COLUMN],
            aquifer_vector_path=None,
            aquifer_cache=cache,
        )
        well_depths = self._well_depths(result)
        self.assertAlmostEqual(well_depths[0], -10.0)
        self.assertIsNone(well_depths[1])
        self.assertTrue(np.isnan(result["weighted_avg_yeild"].iloc[1]))

    def test_well_depth_from_aquifer_file_without_cache(self):
        frame = gpd.GeoDataFrame(
            self._frame(["a", "b"]),
            geometry=[box(0, 0, 1, 1), box(2, 0, 3, 1)],
            crs="EPSG:4326",
        )
        aquifers = _aquifers((0, 0.6, "Upto 3%"), (0.6, 1, "-"), (2, 2.1, "Upto 3%"), (2.1, 3, "-"))
        result = ghl._add_annual_well_depth(
            frame,
            annual_columns=[YEAR_COLUMN],
            aquifer_vector_path=None,
            aquifers_gdf=aquifers,
        )
        well_depths = self._well_depths(result)
        self.assertAlmostEqual(well_depths[0], -10.0, places=4)
        self.assertIsNone(well_depths[1])


class AquiferCacheTests(TestCase):
    def test_cache_without_known_share_is_ignored(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "aquifer_by_uid.parquet"
            pd.DataFrame({"uid": ["a"], "weighted_avg_yeild": [0.0001]}).to_parquet(path)
            self.assertIsNone(
                ghl._read_complete_uid_cache(path, {"a"}, ghl.AQUIFER_CACHE_COLUMNS)
            )
