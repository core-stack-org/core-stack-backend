"""
Tests for the per-micro-watershed (MWS) yearly resistance / resilience
class-area reduction in computing/hazards/hazard_class_area_local.py.

Every test builds a small synthetic EPSG:4326 raster with known class values
and compares the module's output against an independent brute-force
reference: a pixel counts for an MWS when its centre lies inside the polygon
(same rule as rasterio / GDAL rasterize with all_touched=False), and its area
is the spherical lat/lon cell area. Polygon edges are kept away from pixel
centres so the reference is unambiguous.
"""

import math
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import geopandas as gpd
import numpy as np
import rasterio
from rasterio.transform import from_origin
from shapely.geometry import MultiPolygon, Point, Polygon, box

import computing.hazards.hazard_class_area_local as hca

# Synthetic grid: 40 cols x 30 rows of 0.01 deg cells, top-left at (80E, 21N).
WEST, NORTH, RES = 80.0, 21.0, 0.01
WIDTH, HEIGHT = 40, 30
YEARS = (2010, 2011, 2012)
EARTH_RADIUS_M = 6378137.0


def _cell_area_ha(row):
    """Independent spherical area (ha) of one grid cell in the given row."""
    lat_top = math.radians(NORTH - row * RES)
    lat_bottom = math.radians(NORTH - (row + 1) * RES)
    area_m2 = (
        EARTH_RADIUS_M**2
        * math.radians(RES)
        * abs(math.sin(lat_top) - math.sin(lat_bottom))
    )
    return area_m2 * 0.0001


def _pixel(col, row, dc=0.0, dr=0.0):
    """Lon/lat at pixel (col, row) shifted by a fraction of a pixel."""
    return (WEST + (col + dc) * RES, NORTH - (row + dr) * RES)


def _synthetic_bands(seed=7):
    """
    Interleaved [resistance_y, resilience_y, ...] class bands with unscored 0,
    NaN nodata and out-of-range values sprinkled in.
    """
    rng = np.random.default_rng(seed)
    bands = []
    for _ in YEARS:
        resistance = rng.integers(0, 5, size=(HEIGHT, WIDTH)).astype("float32")
        # Resilience only where resistance is class 1 (deep drop), as in GEE.
        resilience = np.where(
            resistance == 1, rng.integers(1, 6, size=(HEIGHT, WIDTH)), 0
        ).astype("float32")
        for band in (resistance, resilience):
            band[rng.random((HEIGHT, WIDTH)) < 0.05] = np.nan  # nodata
            band[rng.random((HEIGHT, WIDTH)) < 0.02] = 9.0  # out of range
            band[rng.random((HEIGHT, WIDTH)) < 0.02] = -1.0  # out of range
        bands.extend([resistance, resilience])
    return np.stack(bands)


def _write_raster(path, data, named=True, nodata=float("nan")):
    """Write the class bands as a GeoTIFF, optionally with band names."""
    profile = {
        "driver": "GTiff",
        "width": WIDTH,
        "height": HEIGHT,
        "count": data.shape[0],
        "dtype": "float32",
        "crs": "EPSG:4326",
        "transform": from_origin(WEST, NORTH, RES, RES),
        "nodata": nodata,
    }
    with rasterio.open(path, "w", **profile) as dst:
        dst.write(data)
        if named:
            names = hca.interleaved_band_names(
                data.shape[0], hca.RESISTANCE_RESILIENCE_METRICS, YEARS[0]
            )
            for index, name in enumerate(names, start=1):
                dst.set_band_description(index, name)
    return str(path)


def _reference(geom, data, nodata=None, years=YEARS):
    """Brute-force class areas (ha) for one polygon in EPSG:4326."""
    out = {}
    for y_index, year in enumerate(years):
        for m_index, (_, prefix, classes) in enumerate(
            hca.RESISTANCE_RESILIENCE_METRICS
        ):
            band = data[y_index * 2 + m_index]
            for value in classes:
                out[hca.class_area_column(prefix, value, year)] = 0.0
            if geom is None or geom.is_empty:
                continue
            for row in range(HEIGHT):
                for col in range(WIDTH):
                    raw = float(band[row, col])
                    if not math.isfinite(raw) or (nodata is not None and raw == nodata):
                        continue
                    if int(round(raw)) not in classes:
                        continue
                    if geom.contains(Point(_pixel(col, row, 0.5, 0.5))):
                        key = hca.class_area_column(prefix, int(round(raw)), year)
                        out[key] += _cell_area_ha(row)
    return out


def _mws_gdf():
    """MWS polygons covering the cases the reduction has to handle."""
    # A and B share an edge at col 20.3 (between pixel centres).
    a = Polygon(
        [_pixel(2, 2, 0.3, 0.3), _pixel(20, 2, 0.3, 0.3), _pixel(20, 14, 0.3, 0.3),
         _pixel(8, 18, 0.2, 0.7), _pixel(2, 12, 0.3, 0.3)]
    )
    b = Polygon(
        [_pixel(20, 2, 0.3, 0.3), _pixel(33, 4, 0.7, 0.2), _pixel(30, 16, 0.3, 0.7),
         _pixel(20, 14, 0.3, 0.3)]
    )
    # Two-part MultiPolygon.
    c = MultiPolygon(
        [
            box(*_pixel(3, 27, 0.3, 0.3), *_pixel(9, 21, 0.3, 0.3)),
            box(*_pixel(14, 28, 0.3, 0.3), *_pixel(18, 22, 0.3, 0.3)),
        ]
    )
    # Partly outside the raster's east edge.
    d = box(*_pixel(34, 25, 0.3, 0.3), *_pixel(48, 18, 0.3, 0.3))
    # Fully outside the raster.
    e = box(*_pixel(60, 10, 0.3, 0.3), *_pixel(70, 2, 0.3, 0.3))
    # Missing geometry.
    f = None
    gdf = gpd.GeoDataFrame(
        {"uid": ["a", "b", "c", "d", "e", "f"]},
        geometry=[a, b, c, d, e, f],
        crs="EPSG:4326",
    )
    # Non-default index: output must keep it.
    gdf.index = [10, 11, 12, 13, 14, 15]
    return gdf


class HazardClassAreaTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        cls.data = _synthetic_bands()
        cls.named_path = _write_raster(Path(cls.tmp.name) / "named.tif", cls.data)
        cls.unnamed_path = _write_raster(
            Path(cls.tmp.name) / "unnamed.tif", cls.data, named=False
        )
        cls.gdf = _mws_gdf()
        cls.expected = [_reference(g, cls.data) for g in cls.gdf.geometry]

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def _run(self, raster_path, gdf=None, **kwargs):
        return hca.compute_yearly_class_areas_for_micro_watersheds(
            micro_watersheds_gdf=self.gdf if gdf is None else gdf,
            raster_paths=[raster_path],
            **kwargs,
        )

    def _assert_matches_reference(self, result, expected_rows, places=4):
        # Output areas are rounded to 4 decimals (1 m2), so compare at 4 places.
        for (_, row), expected in zip(result.iterrows(), expected_rows):
            for column, value in expected.items():
                self.assertAlmostEqual(row[column], value, places=places, msg=column)

    def test_output_schema(self):
        result = self._run(self.named_path)
        expected_cols = [
            hca.class_area_column(prefix, value, year)
            for _, prefix, classes in hca.RESISTANCE_RESILIENCE_METRICS
            for year in YEARS
            for value in classes
        ]
        # 3 years x (4 resistance + 5 resilience) classes; class 0 never reported.
        self.assertEqual(len(expected_cols), 27)
        for column in expected_cols:
            self.assertIn(column, result.columns)
        self.assertFalse(any(c.startswith("re_c0") for c in result.columns))
        # One row per MWS, input index / columns / CRS kept, no NaNs.
        self.assertEqual(list(result.index), list(self.gdf.index))
        self.assertEqual(list(result["uid"]), list(self.gdf["uid"]))
        self.assertEqual(result.crs, self.gdf.crs)
        self.assertFalse(result[expected_cols].isna().any().any())

    def test_named_bands_match_brute_force_reference(self):
        result = self._run(self.named_path)
        self._assert_matches_reference(result, self.expected)
        # Sanity: the reference is not trivially zero for the inside polygons.
        self.assertGreater(sum(self.expected[0].values()), 0)

    def test_unnamed_bands_use_fallback_start_year(self):
        named = self._run(self.named_path)
        unnamed = self._run(self.unnamed_path, fallback_start_year=YEARS[0])
        cols = [c for c in named.columns if c.startswith(("rt_c", "re_c"))]
        np.testing.assert_array_equal(named[cols].to_numpy(), unnamed[cols].to_numpy())

    def test_unnamed_bands_without_fallback_raise(self):
        with self.assertRaises(ValueError):
            self._run(self.unnamed_path)

    def test_outside_and_missing_geometries_are_zero(self):
        result = self._run(self.named_path)
        cols = [c for c in result.columns if c.startswith(("rt_c", "re_c"))]
        self.assertEqual(result.loc[14, cols].sum(), 0.0)  # fully outside
        self.assertEqual(result.loc[15, cols].sum(), 0.0)  # no geometry
        self.assertGreater(result.loc[13, cols].sum(), 0.0)  # partly outside

    def test_shared_window_chunked_and_fallback_paths_agree(self):
        default = self._run(self.named_path)
        # One band per read.
        with patch.object(hca, "MAX_SHARED_WINDOW_VALUES", 1):
            chunked = self._run(self.named_path)
        # Per-MWS window reads.
        with patch.object(hca, "_use_shared_tehsil_window", return_value=False):
            per_mws = self._run(self.named_path)
        cols = [c for c in default.columns if c.startswith(("rt_c", "re_c"))]
        np.testing.assert_array_equal(default[cols].to_numpy(), chunked[cols].to_numpy())
        np.testing.assert_array_equal(default[cols].to_numpy(), per_mws[cols].to_numpy())

    def test_projected_input_crs_is_reprojected(self):
        projected = self.gdf.to_crs("EPSG:32644")
        result = self._run(self.named_path, gdf=projected)
        # Output keeps the caller's CRS but areas match the EPSG:4326 reference.
        self.assertEqual(result.crs, projected.crs)
        self._assert_matches_reference(result, self.expected, places=4)

    def test_year_filter(self):
        result = self._run(self.named_path, start_year=2011, end_year=2011)
        metric_cols = [c for c in result.columns if c.startswith(("rt_c", "re_c"))]
        self.assertEqual(len(metric_cols), 9)
        self.assertTrue(all(c.endswith("_2011") for c in metric_cols))
        expected_2011 = [_reference(g, self.data) for g in self.gdf.geometry]
        expected_2011 = [
            {k: v for k, v in e.items() if k.endswith("_2011")} for e in expected_2011
        ]
        self._assert_matches_reference(result, expected_2011)

    def test_numeric_nodata_is_ignored(self):
        data = self.data.copy()
        data[np.isnan(data)] = -9999.0
        path = _write_raster(Path(self.tmp.name) / "nodata.tif", data, nodata=-9999.0)
        result = self._run(path)
        self._assert_matches_reference(result, self.expected)

    def test_existing_metric_columns_are_replaced(self):
        stale = self.gdf.copy()
        stale["rt_c1_2010"] = 12345.0
        result = self._run(self.named_path, gdf=stale)
        self.assertEqual(list(result.columns).count("rt_c1_2010"), 1)
        self.assertAlmostEqual(
            result.loc[10, "rt_c1_2010"],
            self.expected[0]["rt_c1_2010"],
            places=4,
        )

    def test_excluded_mws_metadata_columns_are_dropped(self):
        # Precomputed tehsil MWS vectors include bacode, sbcode, wsconc, stroke;
        # output layers must omit them while keeping uid and area_in_ha.
        with_meta = self.gdf.copy()
        with_meta["area_in_ha"] = 123.45
        with_meta["bacode"] = "12"
        with_meta["sbcode"] = "12A"
        with_meta["wsconc"] = "12A01"
        with_meta["stroke"] = "#555555"
        result = self._run(self.named_path, gdf=with_meta)
        for dropped in ("bacode", "sbcode", "wsconc", "stroke"):
            self.assertNotIn(dropped, result.columns)
        self.assertIn("uid", result.columns)
        self.assertIn("area_in_ha", result.columns)

    def test_tiling_mws_sum_to_whole_raster(self):
        # 4 x 3 tiles with edges on pixel boundaries partition every pixel once.
        tiles = []
        for col0 in range(0, WIDTH, 10):
            for row0 in range(0, HEIGHT, 10):
                tiles.append(
                    box(*_pixel(col0, row0 + 10), *_pixel(col0 + 10, row0))
                )
        gdf = gpd.GeoDataFrame({"uid": range(len(tiles))}, geometry=tiles, crs="EPSG:4326")
        result = self._run(self.named_path, gdf=gdf)
        whole = _reference(box(*_pixel(0, HEIGHT), *_pixel(WIDTH, 0)), self.data)
        for column, value in whole.items():
            self.assertAlmostEqual(result[column].sum(), value, places=3, msg=column)

    def test_resilience_total_equals_resistance_class_1(self):
        # Synthetic data follows the GEE rule (resilience only for class 1), so
        # wherever both bands are valid the totals must agree for every MWS.
        data = self.data.copy()
        for y in range(len(YEARS)):
            invalid = ~np.isfinite(data[2 * y]) | ~np.isfinite(data[2 * y + 1])
            invalid |= (data[2 * y] > 4) | (data[2 * y] < 0)
            invalid |= (data[2 * y + 1] > 5) | (data[2 * y + 1] < 0)
            data[2 * y][invalid] = np.nan
            data[2 * y + 1][invalid] = np.nan
        path = _write_raster(Path(self.tmp.name) / "consistent.tif", data)
        result = self._run(path)
        for year in YEARS:
            resilience = sum(result[f"re_c{v}_{year}"] for v in range(1, 6))
            np.testing.assert_allclose(
                resilience, result[f"rt_c1_{year}"], atol=1e-3
            )

    def test_interleaved_band_names(self):
        names = hca.interleaved_band_names(4, hca.RESISTANCE_RESILIENCE_METRICS, 2004)
        self.assertEqual(
            names,
            [
                "resistance_class_2004",
                "resilience_class_2004",
                "resistance_class_2005",
                "resilience_class_2005",
            ],
        )
        with self.assertRaises(ValueError):
            hca.interleaved_band_names(5, hca.RESISTANCE_RESILIENCE_METRICS, 2004)

    def test_missing_crs_raises(self):
        # Plain shapely geometries carry no CRS. set_crs(None) needs
        # geopandas 1.0+, and environment.yml pins 0.14.
        no_crs = gpd.GeoDataFrame(
            self.gdf.drop(columns="geometry"), geometry=list(self.gdf.geometry)
        )
        with self.assertRaisesRegex(ValueError, "CRS is missing"):
            self._run(self.named_path, gdf=no_crs)


if __name__ == "__main__":
    unittest.main()
