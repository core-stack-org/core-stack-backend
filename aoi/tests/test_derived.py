"""Layers the backend computes per watershed, computed for the AOI itself."""

import geopandas as gpd
import numpy as np
import pandas as pd
import rasterio
from django.test import TestCase
from rasterio.transform import from_origin
from shapely.geometry import box

from aoi import data, orchestration, registry
from aoi.auth import user_for_google_identity
from aoi.executor import execute_step
from aoi.models import AoiStep
from aoi.tests.helpers import TEST_REGISTRY, TempDataMixin, square
from aoi.tests.test_steps import make_aoi

DERIVED_REGISTRY = TEST_REGISTRY.replace("overlap:", """  - id: croppingintensity_annual
    title: Cropping intensity
    category: land
    aoi: {method: cropping_intensity}
    inputs:
      - path: base_layers/lulc_{year}.tif
        years: 2017-2019
overlap:""", 1)

# LULC classes of the AOI's ten pixel columns (77.200-77.210 E) each year; every
# row of the AOI the same. 8 single kharif, 9 single non-kharif, 10 double,
# 11 triple, 12 shrubs, 1 built-up.
LULC = {
    2017: [8, 8, 10, 10, 1, 1, 1, 1, 1, 1],
    2018: [11, 11, 12, 12, 9, 1, 1, 1, 1, 1],
    2019: [10, 10, 10, 10, 1, 1, 1, 1, 1, 1],
}


class CroppingIntensityTests(TempDataMixin, TestCase):
    def setUp(self):
        super().setUp()
        (self.tmp / "layer_registry.yaml").write_text(DERIVED_REGISTRY)
        registry._load.cache_clear()
        self.write_layers()
        profile = {"driver": "GTiff", "height": 500, "width": 500, "count": 1, "crs": "EPSG:4326",
                   "transform": from_origin(77.0, 28.9, 0.001, 0.001), "dtype": "uint8", "nodata": 0}
        for year, columns in LULC.items():
            band = np.ones((500, 500), dtype="uint8")
            band[:, 200:210] = columns
            with rasterio.open(self.base_dir / "base_layers" / f"lulc_{year}.tif", "w", **profile) as dst:
                dst.write(band, 1)
        self.aoi = make_aoi(user_for_google_identity("sub-1", "owner@example.org"))

    def run_step(self, **years):
        run = orchestration.start_run(self.aoi, ["croppingintensity_annual"], **years)
        for dataset in run.steps.values_list("dataset", flat=True):
            execute_step(run.uid, dataset)
        return run.steps.get(dataset="croppingintensity_annual")

    def test_intensity_divides_by_the_area_cropped_in_any_year_from_2017(self):
        step = self.run_step(start_year=2018, end_year=2019)
        self.assertEqual(step.state, AoiStep.State.SUCCESS, step.message)
        self.assertIn("any year 2017-2020", step.message)
        table = pd.read_parquet(self.aoi.folder / "tables" / "croppingintensity_annual.parquet").set_index("year")
        self.assertEqual(list(table.index), ["2018-2019", "2019-2020"])  # only the run's years
        # Ever cropped 2017-2019: the first five columns. 2018: one single
        # (non-kharif) and two triple columns: (1 + 3 x 2) / 5.
        self.assertAlmostEqual(table.loc["2018-2019", "cropping_intensity"], 7 / 5, places=4)
        self.assertAlmostEqual(table.loc["2019-2020", "cropping_intensity"], 2 * 4 / 5, places=4)
        area = table.loc["2018-2019"]
        self.assertAlmostEqual(area.total_cropable_area_ever_ha, 5 * area.single_non_kharif_cropped_area_ha, places=3)
        self.assertEqual(area.single_kharif_cropped_area_ha, 0.0)
        self.assertAlmostEqual(area.single_cropped_area_ha, area.single_non_kharif_cropped_area_ha)
        self.assertAlmostEqual(area.triply_cropped_area_ha, 2 * area.single_cropped_area_ha, places=3)
        # Half the AOI (about 1.09 km2) was cropped some year.
        self.assertAlmostEqual(area.total_cropable_area_ever_ha, self.aoi.area_sqkm * 100 / 2, delta=1)

        sheets = pd.read_excel(self.aoi.folder / "outputs" / "aoi_summary.xlsx", sheet_name=None)
        self.assertEqual(list(sheets["croppingintensity_annual"]["year"]), ["2018-2019", "2019-2020"])

    def test_the_data_endpoint_has_the_same_values(self):
        self.run_step(start_year=2018, end_year=2019)
        (row,) = data.data_payload(self.aoi)["aoi_data"]["croppingintensity_annual"]
        annual = row["annual"]
        self.assertEqual(annual["time"], ["2018", "2019"])
        self.assertEqual(annual["cropping_intensity"], [1.4, 1.6])
        self.assertEqual(annual["single_kharif_cropped_area"][0], 0.0)
        self.assertAlmostEqual(annual["triply_cropped_area"][0], 2 * annual["single_cropped_area"][0], delta=0.02)

    def test_a_missing_year_fails_since_the_denominator_needs_every_year(self):
        (self.base_dir / "base_layers" / "lulc_2017.tif").unlink()
        step = self.run_step(start_year=2018, end_year=2019)
        self.assertEqual(step.state, AoiStep.State.FAILED)
        self.assertIn("lulc_2017", step.message)


# Dataset (change_detection_<this>) -> the backend's change.
CHANGES = {"urbanization": "Urbanization", "degradation": "Degradation", "cropintensity": "CropIntensity",
           "shrubchange": "ShrubChange", "tree_cover_decrease": "Deforestation",
           "tree_cover_increase": "Afforestation"}
CHANGE_REGISTRY = TEST_REGISTRY.replace("overlap:", "".join(f"""  - id: change_detection_{name}
    title: Land-use change
    category: land
    aoi: {{method: change_detection, change: {change}}}
    inputs:
      - path: base_layers/lulc_{{year}}.tif
        years: 2017-2022
""" for name, change in CHANGES.items()) + "overlap:", 1)

# The AOI's ten pixel columns: LULC in 2017-2019 ("then") and 2020-2022 ("now").
THEN = [6, 6, 7, 8, 12, 1, 1, 1, 1, 1]
NOW = [1, 6, 6, 10, 8, 1, 1, 1, 1, 1]


class ChangeDetectionTests(TempDataMixin, TestCase):
    def setUp(self):
        super().setUp()
        (self.tmp / "layer_registry.yaml").write_text(CHANGE_REGISTRY)
        registry._load.cache_clear()
        self.write_layers()
        profile = {"driver": "GTiff", "height": 500, "width": 500, "count": 1, "crs": "EPSG:4326",
                   "transform": from_origin(77.0, 28.9, 0.001, 0.001), "dtype": "uint8", "nodata": 0}
        for year in range(2017, 2023):
            band = np.ones((500, 500), dtype="uint8")
            band[:, 200:210] = THEN if year <= 2019 else NOW
            with rasterio.open(self.base_dir / "base_layers" / f"lulc_{year}.tif", "w", **profile) as dst:
                dst.write(band, 1)
        self.aoi = make_aoi(user_for_google_identity("sub-1", "owner@example.org"))

    def run_step(self, **years):
        run = orchestration.start_run(self.aoi, [f"change_detection_{n}" for n in CHANGES], **years)
        for dataset in run.steps.values_list("dataset", flat=True):
            execute_step(run.uid, dataset)
        return {n: run.steps.get(dataset=f"change_detection_{n}") for n in CHANGES}

    def test_each_change_gets_its_area_in_the_aoi(self):
        steps = self.run_step()
        tables = {}
        for name, step in steps.items():
            self.assertEqual(step.state, AoiStep.State.SUCCESS, step.message)
            self.assertEqual(step.message, "LULC mode 2017-2020 against 2020-2023")
            tables[name] = pd.read_parquet(
                self.aoi.folder / "tables" / f"change_detection_{name}.parquet").set_index("label")
        column = tables["urbanization"].area_ha["bu_bu"] / 5  # five built-up columns
        expected = {
            ("urbanization", "tr_bu"): 1, ("urbanization", "total_urb"): 1,
            ("tree_cover_decrease", "fo_bu"): 1, ("tree_cover_decrease", "fo_fo"): 1,
            ("tree_cover_decrease", "total_def"): 1,
            ("tree_cover_increase", "ba_fo"): 1, ("tree_cover_increase", "total_aff"): 1,
            ("cropintensity", "si_do"): 1, ("cropintensity", "total_change"): 1,
            ("cropintensity", "si_si"): 0,
            ("shrubchange", "sh_fa"): 1, ("shrubchange", "sh_sh"): 0,
            ("degradation", "f_f"): 1, ("degradation", "total_deg"): 0,
        }
        for (name, label), columns in expected.items():
            self.assertAlmostEqual(tables[name].area_ha[label], columns * column, places=3, msg=f"{name} {label}")
        self.assertEqual(tables["tree_cover_decrease"].what["fo_bu"], "trees to built-up")
        self.assertAlmostEqual(tables["urbanization"].percent_of_aoi["bu_bu"], 50.0, delta=0.5)

        with rasterio.open(self.aoi.folder / "rasters" / "change_Deforestation_2017_2022.tif") as src:
            band = src.read(1)
        self.assertEqual(sorted(np.unique(band).tolist()), [0, 1, 2])  # none, fo_fo, fo_bu
        self.assertEqual(sorted(p.name for p in (self.aoi.folder / "rasters").glob("change_*.tif")),
                         sorted(f"change_{c}_2017_2022.tif" for c in CHANGES.values()))
        sheets = pd.read_excel(self.aoi.folder / "outputs" / "aoi_summary.xlsx", sheet_name=None)
        # Excel cuts a sheet name at 31 characters.
        self.assertIn("change_detection_urbanization", sheets)
        self.assertIn("change_detection_tree_cover_dec", sheets)
        self.assertIn("change_detection_tree_cover_inc", sheets)

    def test_the_data_endpoint_names_each_change_as_the_tehsil_sheet(self):
        self.run_step()
        found = {n: row for n, (row,) in data.data_payload(self.aoi)["aoi_data"].items()}
        self.assertEqual(sorted(found), sorted(f"change_detection_{n}" for n in CHANGES))
        column = found["change_detection_urbanization"]["built_up_to_built_up_area"] / 5
        self.assertAlmostEqual(found["change_detection_urbanization"]["tree_farm_to_built_up_area"], column, delta=0.02)
        self.assertAlmostEqual(found["change_detection_tree_cover_decrease"]["forest_to_built_up_area"], column,
                               delta=0.02)
        self.assertAlmostEqual(found["change_detection_tree_cover_increase"]["barren_to_forest_area"], column,
                               delta=0.02)
        self.assertAlmostEqual(found["change_detection_cropintensity"]["single_to_double_area"], column, delta=0.02)
        self.assertAlmostEqual(found["change_detection_shrubchange"]["shrub_to_farm_area"], column, delta=0.02)
        self.assertEqual(found["change_detection_degradation"]["total_degradation_area"], 0.0)

    def test_fewer_than_six_years_is_skipped(self):
        for step in self.run_step(start_year=2018, end_year=2022).values():
            self.assertEqual(step.state, AoiStep.State.SKIPPED)
            self.assertIn("at least 6", step.message)


TREE_REGISTRY = TEST_REGISTRY.replace("overlap:", """  - id: canopy_height
    title: Tree canopy height
    category: forest
    aoi:
      method: tree_health
      tree: ch
      mask: base_layers/lulc_{year}.tif
      categorical: true
      classes: {0: Short trees, 1: Medium height trees, 2: Tall trees, 3: Missing data}
    inputs:
      - path: base_layers/ch_{year}.tif
        years: 2017-2018
  - id: overall_tree_change
    title: Tree cover change
    category: forest
    aoi:
      method: tree_overall_change
      tree_years: 2017-2023
      lulc: base_layers/lulc_{year}.tif
      categorical: true
    inputs:
      - path: base_layers/overall_change.tif
overlap:""", 1)


class TreeHealthTests(TempDataMixin, TestCase):
    def setUp(self):
        super().setUp()
        (self.tmp / "layer_registry.yaml").write_text(TREE_REGISTRY)
        registry._load.cache_clear()
        self.write_layers()
        self.profile = {"driver": "GTiff", "height": 500, "width": 500, "count": 1, "crs": "EPSG:4326",
                        "transform": from_origin(77.0, 28.9, 0.001, 0.001)}
        # LULC of the AOI's ten columns. Column 0: trees, then built-up from
        # 2021; 1: barren, then trees from 2021; 2 and 3: trees; 4-9 farm.
        for year in range(2017, 2025):
            later = year >= 2021
            self.write(f"lulc_{year}", [1 if later else 6, 6 if later else 7, 6, 6] + [8] * 6, "uint8", 0)
        # Canopy height codes, every column: the masked layer keeps columns
        # that are trees in that year's LULC.
        for year in (2017, 2018):
            self.write(f"ch_{year}", [0, 1, 5, 8, 2, 2, 2, 2, 2, 2], "float32", None)
        # Pan-India tree change: degradation (-1) in column 3, improvement (1)
        # in column 2, -2 and 2 elsewhere that LULC change detection overrides.
        self.write("overall_change", [-2, 2, 1, -1, 0, 0, 0, 0, 0, 0], "float64", None)
        self.aoi = make_aoi(user_for_google_identity("sub-1", "owner@example.org"))

    def write(self, name, columns, dtype, nodata):
        band = np.zeros((500, 500), dtype=dtype) if nodata is not None else np.full((500, 500), np.nan, dtype)
        band[:, 200:210] = columns
        with rasterio.open(self.base_dir / "base_layers" / f"{name}.tif", "w", dtype=dtype,
                           nodata=nodata, **self.profile) as dst:
            dst.write(band, 1)

    def run_steps(self, datasets, **years):
        run = orchestration.start_run(self.aoi, datasets, **years)
        for dataset in run.steps.values_list("dataset", flat=True):
            execute_step(run.uid, dataset)
        return run

    def areas(self, name):
        table = pd.read_parquet(self.aoi.folder / "tables" / f"{name}_class_areas.parquet")
        return table.set_index("class")["area_ha"]

    def test_canopy_height_is_kept_on_the_years_lulc_trees_with_every_code(self):
        run = self.run_steps(["canopy_height"])
        step = run.steps.get(dataset="canopy_height")
        self.assertEqual(step.state, AoiStep.State.SUCCESS, step.message)
        # 2017: columns 0, 2, 3 are trees (codes 0, 5, 8); column 1 is barren.
        areas = self.areas("ch_2017")
        self.assertEqual(sorted(areas.index), [0, 5, 8])
        self.assertAlmostEqual(areas[5], areas[0], places=3)
        sheets = pd.read_excel(self.aoi.folder / "outputs" / "aoi_summary.xlsx", sheet_name=None)
        sheet = sheets["canopy_height"].set_index("class")
        self.assertEqual(sheet.loc[0, "class_name"], "Short trees")
        self.assertTrue(pd.isna(sheet.loc[5, "class_name"]))  # 4-8 stay codes

    def test_overall_change_takes_deforestation_and_afforestation_from_lulc(self):
        run = self.run_steps(["overall_tree_change"])
        step = run.steps.get(dataset="overall_tree_change")
        self.assertEqual(step.state, AoiStep.State.SUCCESS, step.message)
        # Tree years 2017-2023: change detection to one year past, 2024.
        self.assertIn("LULC mode 2017-2020 against 2022-2025", step.message)
        areas = self.areas("overall_tree_change")
        # Column 0 trees to built-up: -2; column 1 barren to trees: 2;
        # columns 2 and 3 stayed trees: the pan-India 1 and -1; farms: none.
        self.assertEqual(sorted(areas.index), [-2, -1, 1, 2])
        self.assertAlmostEqual(areas[-2], areas[2], places=3)

    def test_overall_change_falls_back_to_the_last_tree_year(self):
        (self.base_dir / "base_layers" / "lulc_2024.tif").unlink()
        step = self.run_steps(["overall_tree_change"]).steps.get(dataset="overall_tree_change")
        self.assertEqual(step.state, AoiStep.State.SUCCESS, step.message)
        self.assertIn("against 2021-2024", step.message)


ZOI_REGISTRY = TEST_REGISTRY.replace("overlap:", """  - id: zone_of_influence
    title: Zone of influence
    category: water
    aoi:
      method: zone_of_influence
      lulc: base_layers/lulc_{year}.tif
      lulc_years: 2017-2019
    inputs:
      - path: base_layers/waterbodies.fgb
overlap:""", 1)


class ZoneOfInfluenceTests(TempDataMixin, TestCase):
    """The AOI is the square 77.20-77.21 E, 28.60-28.61 N."""

    def setUp(self):
        super().setUp()
        (self.tmp / "layer_registry.yaml").write_text(ZOI_REGISTRY)
        registry._load.cache_clear()
        self.write_layers()
        layers = self.base_dir / "base_layers"
        gpd.GeoDataFrame(
            {"wb_id": ["middle", "edge", "outside"], "area_ored": [1.0, 0.05, 5.0]},
            geometry=[box(77.2045, 28.6045, 77.2055, 28.6055),  # in the AOI's middle
                      box(77.208, 28.602, 77.212, 28.603),  # across its east edge
                      box(77.212, 28.605, 77.213, 28.606)],  # outside; its ring would reach in
            crs="EPSG:4326",
        ).to_file(layers / "waterbodies.fgb", driver="FlatGeobuf")
        # 10 m LULC, all double cropped, every year: cropping intensity 2.
        profile = {"driver": "GTiff", "height": 300, "width": 300, "count": 1, "crs": "EPSG:4326",
                   "transform": from_origin(77.19, 28.62, 0.0001, 0.0001), "dtype": "uint8", "nodata": 0}
        for year in (2017, 2018, 2019):
            with rasterio.open(layers / f"lulc_{year}.tif", "w", **profile) as dst:
                dst.write(np.full((300, 300), 10, dtype="uint8"), 1)
        self.aoi = make_aoi(user_for_google_identity("sub-1", "owner@example.org"))

    def test_rings_of_the_aois_waterbodies_cut_to_the_aoi(self):
        run = orchestration.start_run(self.aoi, ["zone_of_influence"], start_year=2018)
        for dataset in run.steps.values_list("dataset", flat=True):
            execute_step(run.uid, dataset)
        step = run.steps.get(dataset="zone_of_influence")
        self.assertEqual(step.state, AoiStep.State.SUCCESS, step.message)
        self.assertIn("1 cross the AOI's edge", step.message)

        rings = gpd.read_file(self.aoi.folder / "vectors" / "zone_of_influence.gpkg").set_index("UID")
        self.assertEqual(sorted(rings.index), ["edge", "middle"])
        middle = rings.loc["middle"]
        self.assertAlmostEqual(middle.zoi, 140 * np.log(1.05) + 500, delta=1)  # a large waterbody's fit
        self.assertAlmostEqual(middle.zoi_area, np.pi * middle.zoi ** 2 / 1e4, delta=0.1)
        # The AOI is about 976 m wide and 1110 m high: the 1014 m wide ring
        # loses a circular segment on its east and on its west side.
        r, d = middle.zoi, 0.005 * 111320 * np.cos(np.radians(28.605))
        segment = r ** 2 * np.arccos(d / r) - d * np.sqrt(r ** 2 - d ** 2)
        self.assertAlmostEqual(middle.zoi_area_in_aoi_ha, (np.pi * r ** 2 - 2 * segment) / 1e4,
                               delta=0.005 * middle.zoi_area)
        self.assertLess(middle.zoi_area_in_aoi_ha, middle.zoi_area - 0.3)
        # The edge waterbody's ring is centred on the whole waterbody (77.210 E),
        # not on its piece inside the AOI (77.209 E), and cut at the edge.
        edge = rings.loc["edge"]
        west, _, east, _ = edge.geometry.bounds
        radius_deg = edge.zoi / (111320 * np.cos(np.radians(28.6025)))
        self.assertAlmostEqual(west, 77.21 - radius_deg, delta=0.00005)
        self.assertLessEqual(east, 77.21 + 1e-9)
        for uid in ("middle", "edge"):
            self.assertAlmostEqual(rings.loc[uid, "cropping_intensity_2018"], 2.0, places=6)
            self.assertNotIn("cropping_intensity_2017", rings.columns)  # only the run's years
            self.assertAlmostEqual(rings.loc[uid, "doubly_cropped_area_2018"],
                                   rings.loc[uid, "zoi_area_in_aoi_ha"], delta=0.05 * rings.loc[uid, "zoi_area_in_aoi_ha"])
        self.assertIn("total_cropable_area_ever_hydroyear_2017_2019", rings.columns)
        sheets = pd.read_excel(self.aoi.folder / "outputs" / "aoi_summary.xlsx", sheet_name=None)
        self.assertIn("zone_of_influence", sheets)


TERRAIN_REGISTRY = TEST_REGISTRY.replace("overlap:", """  - id: terrain
    title: Terrain cluster
    category: terrain
    aoi: {method: terrain_clusters}
    inputs:
      - path: base_layers/terrain.tif
overlap:""", 1)


class TerrainClusterTests(TempDataMixin, TestCase):
    def setUp(self):
        super().setUp()
        (self.tmp / "layer_registry.yaml").write_text(TERRAIN_REGISTRY)
        registry._load.cache_clear()
        self.write_layers()
        # Landform classes on a 0.001 degree grid over 77.0-77.5 E: west of
        # 77.215 E plain (5), then valley (2), ridge (10) and slopy (6) columns.
        band = np.full((500, 500), 5, dtype="uint8")
        band[:, 215:] = 2
        band[:, 225:] = 10
        band[:, 235:] = 6
        band[300:, :] = 0  # no data south of 28.6 N
        profile = {"driver": "GTiff", "height": 500, "width": 500, "count": 1, "crs": "EPSG:4326",
                   "transform": from_origin(77.0, 28.9, 0.001, 0.001), "dtype": "uint8", "nodata": 0}
        with rasterio.open(self.base_dir / "base_layers" / "terrain.tif", "w", **profile) as dst:
            dst.write(band, 1)
        self.owner = user_for_google_identity("sub-1", "owner@example.org")

    def run_step(self, aoi):
        run = orchestration.start_run(aoi, ["terrain"])
        for dataset in run.steps.values_list("dataset", flat=True):
            execute_step(run.uid, dataset)
        return run.steps.get(dataset="terrain")

    def test_a_plain_aoi_is_mostly_plains_and_a_small_one_is_noted(self):
        aoi = make_aoi(self.owner)  # 77.20-77.21 E: all plain, about 108 ha
        step = self.run_step(aoi)
        self.assertEqual(step.state, AoiStep.State.SUCCESS, step.message)
        self.assertIn("Mostly Plains (cluster 1)", step.message)
        self.assertIn(f"the AOI is {aoi.area_sqkm * 100:.0f} ha", step.message)
        row = gpd.read_file(aoi.folder / "vectors" / "terrain.gpkg").iloc[0]
        self.assertEqual((row.terrainClusters, row.terrain_description), (1, "Mostly Plains"))
        self.assertEqual(row.plain_area, 100.0)
        self.assertAlmostEqual(row.area_in_ha, aoi.area_sqkm * 100, places=3)
        sheets = pd.read_excel(aoi.folder / "outputs" / "aoi_summary.xlsx", sheet_name=None)
        self.assertEqual(sheets["terrain"]["terrain_description"].tolist(), ["Mostly Plains"])

    def test_the_percentages_and_the_nearest_centre_of_a_mixed_aoi(self):
        # 77.20-77.24 E, 28.60-28.64 N (about 1,740 ha): 15 pixel columns of
        # plain, 10 of valley, 10 of ridge and 5 of slopy.
        aoi = make_aoi(self.owner, square(77.20, 28.60, 0.04))
        step = self.run_step(aoi)
        self.assertEqual(step.state, AoiStep.State.SUCCESS, step.message)
        self.assertNotIn("the AOI is", step.message)
        row = gpd.read_file(aoi.folder / "vectors" / "terrain.gpkg").iloc[0]
        shares = [row.plain_area, row.valley_area, row.ridge_area, row.slopy_area, row.hill_slopes_area]
        for share, expected in zip(shares, (37.5, 25.0, 25.0, 12.5, 0.0)):
            self.assertAlmostEqual(share, expected, delta=2.5)
        from computing.local_compute_helper import TERRAIN_CLUSTER_CENTROIDS
        vector = np.array([row.slopy_area, row.plain_area, row.ridge_area, row.valley_area,
                           row.hill_slopes_area]) / 100
        nearest = int(np.argmin(((TERRAIN_CLUSTER_CENTROIDS - vector) ** 2).sum(axis=1)))
        self.assertEqual(row.terrainClusters, nearest)

    def test_no_terrain_data_skips(self):
        aoi = make_aoi(self.owner, square(77.20, 28.50))
        step = self.run_step(aoi)
        self.assertEqual(step.state, AoiStep.State.SKIPPED)
        self.assertEqual(step.message, "No terrain data over the AOI")


TERRAIN_LULC_REGISTRY = TEST_REGISTRY.replace("overlap:", "".join(f"""  - id: terrain_lulc_{part[:-1]}
    title: Land use on {part}
    category: terrain
    aoi:
      method: terrain_lulc
      part: {part}
      aez: base_layers/aez.geojson
      lulc: base_layers/lulc_{{year}}.tif
      lulc_years: 2022-2025
    inputs:
      - path: base_layers/terrain.tif
""" for part in ("plains", "slopes")) + "overlap:", 1)


class TerrainLulcTests(TempDataMixin, TestCase):
    """AOIs of 77.20-77.24 E, 28.60-28.64 N (about 1,740 ha) unless said."""

    def setUp(self):
        super().setUp()
        (self.tmp / "layer_registry.yaml").write_text(TERRAIN_LULC_REGISTRY)
        registry._load.cache_clear()
        self.write_layers()
        layers = self.base_dir / "base_layers"
        # AEZ 4 west of 77.23 E (three quarters of the AOI), AEZ 5 east of it.
        gpd.GeoDataFrame({"ae_regcode": [4, 5]}, geometry=[box(77.0, 28.0, 77.23, 29.0), box(77.23, 28.0, 78.0, 29.0)],
                         crs="EPSG:4326").to_file(layers / "aez.geojson", driver="GeoJSON")
        # LULC on a 0.0001 degree grid: 2022 barren, then double, double, single
        # kharif: the mode of the last three years is double cropped everywhere.
        profile = {"driver": "GTiff", "height": 600, "width": 600, "count": 1, "crs": "EPSG:4326",
                   "transform": from_origin(77.19, 28.65, 0.0001, 0.0001), "dtype": "uint8", "nodata": 0}
        for year, value in ((2022, 7), (2023, 10), (2024, 10), (2025, 8)):
            with rasterio.open(layers / f"lulc_{year}.tif", "w", **profile) as dst:
                dst.write(np.full((600, 600), value, dtype="uint8"), 1)
        self.owner = user_for_google_identity("sub-1", "owner@example.org")

    def write_terrain(self, slopy_from):
        """Plain (5) west of 77.2xx E, slopy (6) from column slopy_from (0.001 degree grid)."""
        band = np.full((500, 500), 5, dtype="uint8")
        band[:, slopy_from:] = 6
        profile = {"driver": "GTiff", "height": 500, "width": 500, "count": 1, "crs": "EPSG:4326",
                   "transform": from_origin(77.0, 28.9, 0.001, 0.001), "dtype": "uint8", "nodata": 0}
        with rasterio.open(self.base_dir / "base_layers" / "terrain.tif", "w", **profile) as dst:
            dst.write(band, 1)

    def run_steps(self, aoi):
        run = orchestration.start_run(aoi, ["terrain_lulc_plain", "terrain_lulc_slope"],
                                      start_year=2022, end_year=2025)
        for dataset in run.steps.values_list("dataset", flat=True):
            execute_step(run.uid, dataset)
        return run.steps.get(dataset="terrain_lulc_plain"), run.steps.get(dataset="terrain_lulc_slope")

    def nearest(self, part, vector):
        from computing.lulc_X_terrain.utils import aez_lulcXterrain_cluster_centroids
        centres = aez_lulcXterrain_cluster_centroids["aez4"][part]
        vectors = np.array([centres[str(i)]["cluster_vector"] for i in range(len(centres))])
        index = int(np.argmin(((vectors - np.array(vector)) ** 2).sum(axis=1)))
        return index, centres[str(index)]["cluster_name"]

    def test_a_mostly_plain_aoi_gets_plains_and_not_slopes(self):
        self.write_terrain(230)  # 30 plain columns, 10 slopy: Mostly Plains (1)
        plain, slope = self.run_steps(make_aoi(self.owner, square(77.20, 28.60, 0.04)))
        self.assertEqual(plain.state, AoiStep.State.SUCCESS, plain.message)
        self.assertEqual(slope.state, AoiStep.State.SKIPPED)
        self.assertEqual(slope.message, "The AOI is Mostly Plains (terrain cluster 1): the backend makes "
                                        "LULC on slopes only for terrain clusters 0, 3")
        row = gpd.read_file(plain.run.aoi.folder / "vectors" / "terrain_lulc_plain.gpkg").iloc[0]
        self.assertEqual((row.aez, row.terrain_cluster), (4, 1))  # AEZ 4: the larger overlap
        # All double cropped (the 2022 barren year is not among the last three);
        # the plain three quarters of the plain and slopy land.
        self.assertAlmostEqual(row.double_crop, 75.0, delta=1.5)
        self.assertEqual(row.barren + row.sing_crop + row.forest, 0.0)
        cluster, name = self.nearest("plains", [0, row.double_crop / 100, 0, 0, 0, 0, 0])
        self.assertEqual((row.LxP_cluster, row.clust_name), (cluster, name))
        self.assertIn("LULC mode 2023-2026", plain.message)
        self.assertIn(f"{name} (cluster {cluster} of AEZ 4)", plain.message)

    def test_a_slopy_aoi_gets_both(self):
        self.write_terrain(224)  # 24 plain columns, 16 slopy: Broad Plains and Slopes (3)
        plain, slope = self.run_steps(make_aoi(self.owner, square(77.20, 28.60, 0.04)))
        self.assertEqual(plain.state, AoiStep.State.SUCCESS, plain.message)
        self.assertEqual(slope.state, AoiStep.State.SUCCESS, slope.message)
        row = gpd.read_file(slope.run.aoi.folder / "vectors" / "terrain_lulc_slope.gpkg").iloc[0]
        self.assertEqual(row.terrain_cluster, 3)
        self.assertAlmostEqual(row.double, 40.0, delta=1.5)
        self.assertEqual((row.LxS_cluster, row.clust_name), self.nearest("slopes", [0, 0, 0]))
        sheets = pd.read_excel(slope.run.aoi.folder / "outputs" / "aoi_summary.xlsx", sheet_name=None)
        self.assertIn("terrain_lulc_plain", sheets)
        self.assertIn("terrain_lulc_slope", sheets)

    def test_an_aoi_of_400_ha_or_less_is_skipped(self):
        self.write_terrain(224)
        plain, slope = self.run_steps(make_aoi(self.owner))  # about 108 ha
        for step in (plain, slope):
            self.assertEqual(step.state, AoiStep.State.SKIPPED)
            self.assertRegex(step.message, r"^The AOI is 10\d ha: the backend makes LULC on \w+ only for areas "
                                           r"of over 400 ha$")


DRAINAGE_REGISTRY = TEST_REGISTRY.replace("overlap:", """  - id: drainage_density
    title: Drainage density
    category: water
    aoi: {method: drainage_density}
    inputs:
      - path: base_layers/drainage.gpkg
overlap:""", 1)


class DrainageDensityTests(TempDataMixin, TestCase):
    """The AOI is the square 77.20-77.21 E, 28.60-28.61 N (about 1.08 km2)."""

    def setUp(self):
        super().setUp()
        (self.tmp / "layer_registry.yaml").write_text(DRAINAGE_REGISTRY)
        registry._load.cache_clear()
        self.write_layers()
        from shapely.geometry import LineString
        gpd.GeoDataFrame(
            {"ORDER": [1, 3, 2]},
            geometry=[LineString([(77.19, 28.605), (77.22, 28.605)]),  # across the AOI, west to east
                      LineString([(77.205, 28.59), (77.205, 28.62)]),  # across it, south to north
                      LineString([(77.19, 28.65), (77.22, 28.65)])],  # outside it
            crs="EPSG:4326",
        ).to_file(self.base_dir / "base_layers" / "drainage.gpkg", layer="drainage_density", driver="GPKG")
        self.owner = user_for_google_identity("sub-1", "owner@example.org")

    def run_step(self, aoi):
        run = orchestration.start_run(aoi, ["drainage_density"])
        for dataset in run.steps.values_list("dataset", flat=True):
            execute_step(run.uid, dataset)
        return run.steps.get(dataset="drainage_density")

    def test_the_km_of_lines_inside_per_km2_plain_and_weighted(self):
        from pyproj import Geod
        from shapely.geometry import LineString
        aoi = make_aoi(self.owner)
        step = self.run_step(aoi)
        self.assertEqual(step.state, AoiStep.State.SUCCESS, step.message)
        # True lengths of the parts inside, about 0.98 and 1.11 km; the
        # backend's EPSG:7755 makes them 1.6% shorter at 28.6 N.
        geod = Geod(ellps="WGS84")
        east = geod.line_length([77.20, 77.21], [28.605, 28.605]) / 1000
        north = geod.line_length([77.205, 77.205], [28.60, 28.61]) / 1000
        projected = gpd.GeoSeries([LineString([(77.20, 28.605), (77.21, 28.605)])], crs="EPSG:4326").to_crs(7755)
        self.assertAlmostEqual(projected.length.iloc[0] / 1000 / east, 0.984, places=3)
        km2 = aoi.area_sqkm
        row = gpd.read_file(aoi.folder / "vectors" / "drainage_density.gpkg").iloc[0]
        self.assertAlmostEqual(row.drainage_density_std, (east + north) / km2, places=6)
        weighted = (east * 60 / 385 + north * 50 / 385) * 100 / km2
        self.assertAlmostEqual(row.drainage_density_weighted, weighted, places=5)
        self.assertEqual(row.stream_length_km.count(","), 10)  # the backend's list of 11 orders
        table = pd.read_parquet(aoi.folder / "tables" / "drainage_density_by_order.parquet").set_index("stream_order")
        self.assertEqual(list(table.index), list(range(1, 12)))
        self.assertAlmostEqual(table.loc[1, "length_km"], east, places=4)
        self.assertEqual(table.loc[2, "length_km"], 0.0)  # the order 2 line is outside
        self.assertAlmostEqual(table.loc[3, "length_km"], north, places=4)
        self.assertAlmostEqual(table.weighted_density.sum(), row.drainage_density_weighted, places=3)
        sheets = pd.read_excel(aoi.folder / "outputs" / "aoi_summary.xlsx", sheet_name=None)
        self.assertIn("drainage_density", sheets)
        self.assertEqual(len(sheets["drainage_density_by_order"]), 11)

    def test_no_line_in_the_aoi_gives_0(self):
        aoi = make_aoi(self.owner, square(77.30, 28.70))
        step = self.run_step(aoi)
        self.assertEqual(step.state, AoiStep.State.SUCCESS, step.message)
        self.assertEqual(step.message, "No drainage line in the AOI: drainage density 0")
        row = gpd.read_file(aoi.folder / "vectors" / "drainage_density.gpkg").iloc[0]
        self.assertEqual((row.drainage_density_std, row.drainage_density_weighted), (0.0, 0.0))


FACILITY_REGISTRY = TEST_REGISTRY.replace("overlap:", """  - id: facilities_proximity
    title: Distance to facilities
    category: people
    aoi: {method: facility_distance}
    inputs:
      - path: base_resources/facilities.gpkg
        layer: facilities
overlap:""", 1)

# (L3 class, longitude, latitude) around the AOI, 77.20-77.21 E, 28.60-28.61 N.
FACILITIES = [
    ("school_primary", 77.205, 28.605),  # inside
    ("school_primary", 77.30, 28.605),
    ("school_upper_primary", 77.22, 28.605),  # 0.01 degree east of the edge
    ("school_secondary", 77.205, 28.63),  # 0.02 degree north of it
    ("school_higher_secondary", 77.205, 29.50),  # about 99 km north
    ("college", 77.205, 31.61),  # 3 degrees north
    ("health_dis_h", 77.205, 31.61),  # beyond the backend's 2 degree search
    # The search starts 0.25 degree round the AOI: one in its corner, about
    # 35 km away, and a nearer one, about 25 km east, just outside it.
    ("pds", 77.45, 28.85),
    ("pds", 77.47, 28.605),
]


class FacilityDistanceTests(TempDataMixin, TestCase):
    def setUp(self):
        super().setUp()
        (self.tmp / "layer_registry.yaml").write_text(FACILITY_REGISTRY)
        registry._load.cache_clear()
        self.write_layers()
        from computing.misc.facilities.pipeline import CONFIG_PATH
        from utilities.pipelines.schema import load_config
        columns = load_config(CONFIG_PATH)["facility_columns"]
        rows = []
        for n, (name, lon, lat) in enumerate(FACILITIES):
            row = {c: None for c in columns}
            row.update({"facility_uid": f"f{n}", "facility_name": f"{name} {n}", "latitude": lat,
                        "longitude": lon, "class_l3_facility_class": name})
            rows.append(row)
        frame = pd.DataFrame(rows).astype({c: "object" for c in columns if c not in ("latitude", "longitude")})
        gpd.GeoDataFrame(frame, geometry=gpd.points_from_xy(frame.longitude, frame.latitude), crs="EPSG:4326").to_file(
            self.base_dir / "base_resources" / "facilities.gpkg", layer="facilities", driver="GPKG")
        self.aoi = make_aoi(user_for_google_identity("sub-1", "owner@example.org"))

    def test_the_nearest_of_each_type_from_the_aois_edge_and_the_groups(self):
        from pyproj import Geod
        run = orchestration.start_run(self.aoi, ["facilities_proximity"])
        for dataset in run.steps.values_list("dataset", flat=True):
            execute_step(run.uid, dataset)
        step = run.steps.get(dataset="facilities_proximity")
        self.assertEqual(step.state, AoiStep.State.SUCCESS, step.message)
        self.assertIn("1 of 25 facility types inside the AOI", step.message)
        self.assertIn("beyond the backend's 2-degree search: college 333 km, health_dis_h 333 km", step.message)
        geod = Geod(ellps="WGS84")
        km = lambda lon1, lat1, lon2, lat2: geod.inv(lon1, lat1, lon2, lat2)[2] / 1000

        types = gpd.read_file(self.aoi.folder / "vectors" / "facilities_proximity.gpkg").set_index("class_l3_facility_class")
        self.assertEqual(len(types), 25)
        self.assertEqual((types.loc["school_primary", "distance_km"], types.loc["school_primary", "facilities_inside_aoi"]), (0, 1))
        self.assertEqual(types.loc["school_primary", "facility_uid"], "f0")
        self.assertAlmostEqual(types.loc["school_upper_primary", "distance_km"], km(77.21, 28.605, 77.22, 28.605), places=2)
        self.assertAlmostEqual(types.loc["school_secondary", "distance_km"], km(77.205, 28.61, 77.205, 28.63), places=2)
        self.assertAlmostEqual(types.loc["school_higher_secondary", "distance_km"], km(77.205, 28.61, 77.205, 29.5), places=2)
        # Not the corner one found first: the nearer one just outside the first search.
        self.assertEqual(types.loc["pds", "facility_uid"], "f8")
        self.assertAlmostEqual(types.loc["pds", "distance_km"], km(77.21, 28.605, 77.47, 28.605), places=2)
        self.assertTrue(np.isnan(types.loc["bank_atm", "distance_km"]))

        groups = pd.read_parquet(self.aoi.folder / "tables" / "facilities_proximity_groups.parquet").set_index("class_l2_filter_group")
        self.assertEqual(len(groups), 11)
        # A bundle takes its farthest member, alternatives their nearest.
        self.assertEqual((groups.loc["essential_education", "rule"], groups.loc["essential_education", "selected_l3"]),
                         ("max", "school_secondary"))
        self.assertEqual(groups.loc["essential_education", "distance_km"], types.loc["school_secondary", "distance_km"])
        self.assertEqual((groups.loc["higher_education", "rule"], groups.loc["higher_education", "selected_l3"]),
                         ("min", "school_higher_secondary"))
        self.assertEqual(groups.loc["essential_services", "selected_l3"], "pds")
        self.assertTrue(np.isnan(groups.loc["financial_inclusion", "distance_km"]))  # no member found
        self.assertEqual(groups.loc["apmc_access", "backend_column"], "market_cat_distance_km")
        sheets = pd.read_excel(self.aoi.folder / "outputs" / "aoi_summary.xlsx", sheet_name=None)
        self.assertEqual(len(sheets["facilities_proximity"]), 25)
        self.assertEqual(len(sheets["facilities_proximity_groups"]), 11)
