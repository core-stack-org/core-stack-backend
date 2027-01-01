"""GET /aois/<uid>/data/ and /timeseries/: get_tehsil_data's names, fields and
parameters, for the AOI."""

import json
from unittest import mock

import geopandas as gpd
import numpy as np
import pandas as pd
import rasterio
from rasterio.transform import from_origin
from shapely.geometry import LineString, box

from aoi import orchestration, registry
from aoi.executor import execute_step
from aoi.models import Aoi, AoiStep
from aoi.steps import rows
from aoi.tests.helpers import TEST_REGISTRY
from aoi.tests.test_api import V2, ApiTestCase
from stats_generator.sheet_names import TEHSIL_SHEET_SPECS

LAYERS = """  - id: lulc_vector
    title: Land use
    category: land
    aoi: {method: raster_clip, categorical: true}
    inputs:
      - path: base_layers/lulc_{year}.tif
        years: 2017-2018
  - id: dem
    title: Elevation
    category: terrain
    aoi: {method: raster_clip}
    inputs:
      - path: base_layers/dem.tif
  - id: river
    title: Rivers
    category: water
    aoi: {method: vector_clip}
    inputs:
      - path: base_layers/named_rivers.gpkg
  - id: mining
    title: Mining
    category: people
    aoi: {method: vector_clip}
    inputs:
      - path: base_layers/mines.gpkg
  - id: surfacewaterbodies_annual
    title: Waterbodies
    category: water
    aoi: {method: vector_clip}
    inputs:
      - path: base_layers/waterbodies.gpkg
  - id: fortnight_hydrology
    title: Fortnightly water balance
    category: water
    aoi: {method: mws_lookup, reader: hydrology, unit: mm, variables: [Precipitation, RunOff, ET, DeltaG, G],
          running_sum: {G: DeltaG}}
    inputs:
      - path: base_layers/hydrology_fortnightly_{year}_{next_year}.gpkg
        years: 2017-2018
  - id: aez
    title: Zones
    category: land
    aoi: {method: raster_clip}
    inputs:
      - path: base_layers/dem.tif
  - id: aquifer_vector
    title: Aquifers
    category: water
    aoi: {method: vector_clip}
    inputs:
      - path: base_layers/aquifer.gpkg
  - id: soge_vector
    title: Groundwater extraction
    category: water
    aoi: {method: vector_clip}
    inputs:
      - path: base_layers/gwra_{year}.gpkg
        years: [2011, 2025]
overlap:"""
ALL = ["lulc_vector", "dem", "river", "mining", "surfacewaterbodies_annual", "fortnight_hydrology", "aez"]


class DataTests(ApiTestCase):
    """The AOI is the square 77.20-77.21 E, 28.60-28.61 N, ten LULC columns wide."""

    def setUp(self):
        super().setUp()
        (self.tmp / "layer_registry.yaml").write_text(TEST_REGISTRY.replace("overlap:", LAYERS, 1))
        registry._load.cache_clear()
        self.write_layers()
        layers = self.base_dir / "base_layers"
        profile = {"driver": "GTiff", "height": 500, "width": 500, "count": 1, "crs": "EPSG:4326",
                   "transform": from_origin(77.0, 28.9, 0.001, 0.001), "dtype": "uint8", "nodata": 0}
        # Trees (6), plantation (13), built-up (1) and double cropped (10).
        for year, columns in ((2017, [6, 6, 13, 1, 1, 1, 1, 1, 1, 1]), (2018, [6, 6, 13, 13, 10, 10, 10, 10, 10, 10])):
            band = np.ones((500, 500), dtype="uint8")
            band[:, 200:210] = columns
            with rasterio.open(layers / f"lulc_{year}.tif", "w", **profile) as dst:
                dst.write(band, 1)
        gpd.GeoDataFrame({"rivname": ["Banas", "Far"]}, geometry=[LineString([(77.19, 28.605), (77.22, 28.605)]),
                                                                  LineString([(80, 20), (80.1, 20.1)])],
                         crs="EPSG:4326").to_file(layers / "named_rivers.gpkg", driver="GPKG")
        gpd.GeoDataFrame({"company_na": ["Far"]}, geometry=[box(80, 20, 80.1, 20.1)],
                         crs="EPSG:4326").to_file(layers / "mines.gpkg", driver="GPKG")
        # One inside, one half across the east edge, one outside.
        gpd.GeoDataFrame(
            {"wb_id": [1, 2, 3], "area_ored": [2.0, 4.0, 100.0], "mws_uid_list": ["12_1", "12_1|12_2", "12_9"],
             **{f"{k}_17-18": v for k, v in {"area": [1.0, 2.0, 50.0], "k": [50.0, 50.0, 50.0],
                                             "kr": [25.0, 25.0, 50.0], "krz": [0.0, 10.0, 50.0]}.items()},
             **{f"{k}_18-19": [0.0, 0.0, 0.0] for k in ("area", "k", "kr", "krz")}},
            geometry=[box(77.204, 28.604, 77.205, 28.605), box(77.209, 28.602, 77.211, 28.603),
                      box(77.22, 28.60, 77.23, 28.61)],
            crs="EPSG:4326").to_file(layers / "waterbodies.gpkg", driver="GPKG")
        period = {"Precipitation": 5, "RunOff": 1, "ET": 2, "DeltaG": 2, "G": 9, "WellDepth": 1}
        for year in (2017, 2018):
            gpd.GeoDataFrame(
                {"uid": ["12_1"], f"{year}-07-01": [json.dumps(period)],
                 f"{year}-07-15": [json.dumps({**period, "DeltaG": 3})]},
                geometry=[box(77.1, 28.5, 77.3, 28.605)], crs="EPSG:4326",
            ).to_file(layers / f"hydrology_fortnightly_{year}_{year + 1}.gpkg", driver="GPKG")

    def write_aquifers(self, yields):
        """Alluvium under the AOI's west 60%, basalt under the rest."""
        same = {c: ["1", "2"] for c in ("Age", "Lithology_", "Major_Aq_1", "Major_Aqui", "Recommende", "zone_m")}
        gpd.GeoDataFrame({"Principal_": ["Alluvium", "Basalt"], "yeild__": yields, **same},
                         geometry=[box(77.1, 28.5, 77.206, 28.7), box(77.206, 28.5, 77.3, 28.7)],
                         crs="EPSG:4326").to_file(self.base_dir / "base_layers" / "aquifer.gpkg", driver="GPKG")

    def make(self, datasets=ALL, run=True, **fields):
        with mock.patch.object(orchestration, "dispatch"):
            response = self.register(datasets=datasets, **fields)
        self.assertIn(response.status_code, (200, 201, 202), response.content)
        aoi = Aoi.objects.get(uid=self.data(response)["aoi"]["uid"])
        self.aoi_run = aoi.runs.get()
        if run:
            for dataset in self.aoi_run.steps.values_list("dataset", flat=True):
                execute_step(self.aoi_run.uid, dataset)
        return aoi

    def ask(self, aoi, path="data", client=None, **query):
        return (client or self.client).get(f"{V2}/aois/{aoi.uid}/{path}/", query)

    def test_every_name_is_get_tehsil_datas(self):
        known = {api for _, api, _ in TEHSIL_SHEET_SPECS} | {"fortnight_hydrology"}
        self.assertEqual(set(rows.BUILDERS) - known, set())

    def test_the_answer_has_the_tehsil_shape(self):
        aoi = self.make()
        response = self.ask(aoi)
        self.assertEqual(response.status_code, 200, response.content)
        body = response.json()
        self.assertEqual(list(body), ["status", "error_message", "request", "data"])
        data = body["data"]
        self.assertEqual(sorted(data["aoi_data"]), ["dem", "lulc_vector", "mining", "river", "surfacewaterbodies_annual"])
        self.assertNotIn("tehsil_", response.content.decode())
        self.assertNotIn("12_1", response.content.decode())  # no watershed

        (lulc,) = data["aoi_data"]["lulc_vector"]
        self.assertEqual(lulc["metadata"]["uid"], aoi.uid)
        self.assertEqual(lulc["annual"]["time"], ["2017", "2018"])
        column = lulc["annual"]["tree_forest_area"][0] / 3  # 6, 6 and 13: plantations are trees
        self.assertAlmostEqual(column, aoi.area_sqkm * 100 / 10, delta=0.1)
        self.assertAlmostEqual(lulc["annual"]["tree_forest_area"][1], 4 * column, delta=0.05)
        self.assertAlmostEqual(lulc["annual"]["doubly_cropped_area"][1], 6 * column, delta=0.05)
        self.assertEqual(lulc["annual_units"]["tree_forest_area"], "ha")
        self.assertIn("lulc_classes", data["aoi_field_metadata"]["lulc_vector"])

        (dem,) = data["aoi_data"]["dem"]
        self.assertEqual((dem["min_elevation"], dem["max_elevation"], dem["uid"]), (290, 299, aoi.uid))
        self.assertEqual(data["aoi_data"]["river"], [{"uid": aoi.uid, "river_name": "Banas"}])
        self.assertEqual(data["aoi_data"]["mining"], [{"uid": aoi.uid, "mining": 0}])  # a zero, not a gap

        saved = json.loads((aoi.folder / "outputs" / "aoi_data.json").read_text())
        self.assertEqual(sorted(saved["aoi_data"]), sorted(data["aoi_data"]))
        self.assertEqual(saved["datasets"]["aez"]["state"], "success")

    def test_a_waterbody_on_the_edge_counts_whole(self):
        (row,) = self.ask(self.make(), data="surfacewaterbodies_annual").json()["data"]["aoi_data"][
            "surfacewaterbodies_annual"]
        self.assertEqual(row["annual"]["time"], ["2017", "2018"])
        self.assertEqual(row["annual"]["total_area"], [3.0, 0.0])
        self.assertEqual(row["annual"]["kharif_area"], [3.0, 0.0])  # 2 x 50% + 4 x 50%
        self.assertEqual(row["annual"]["rabi_area"], [1.5, 0.0])
        self.assertEqual(row["annual"]["zaid_area"], [0.4, 0.0])
        self.assertEqual(row["metadata"]["total_swb_area"], 6.0)

    def aquifers(self, aoi):
        (row,) = self.ask(aoi).json()["data"]["aoi_data"]["aquifer_vector"]
        return dict(zip(row["aquifer_classes"], row["aquifer_percentages"])), row["aquifer_class"]

    def test_aquifers_are_shares_of_the_aoi(self):
        self.write_aquifers(["Upto 8%", "Upto 2%"])
        shares, main = self.aquifers(self.make(["aquifer_vector"]))
        self.assertAlmostEqual(shares["alluvium"], 60, delta=0.5)
        self.assertAlmostEqual(shares["basalt"], 40, delta=0.5)
        self.assertAlmostEqual(sum(shares.values()), 100, delta=0.1)
        self.assertEqual(main, "Alluvium")

    def test_aquifers_without_a_yield_are_zeros_and_no_class(self):
        self.write_aquifers(["-", None])
        aoi = self.make(["aquifer_vector"])
        self.assertNotIn("could not be made", self.aoi_run.steps.get(dataset="aquifer_vector").message)
        shares, main = self.aquifers(aoi)
        self.assertEqual((set(shares.values()), main), ({0.0}, None))

    def test_soge_is_the_unit_over_most_of_the_aoi_and_empty_where_it_has_no_number(self):
        for year, total in ((2011, 7.5), (2025, None)):
            gpd.GeoDataFrame(
                {"class": ["Safe", "Critical"], "agwd_dom_i": [1.0, 9.0], "agwd_irr": [2.0, 9.0],
                 "agwd_tot": [total, 9.0], "ar_gwr_tot": [3.0, 9.0], "na_gwa": [4.0, 9.0],
                 "nat_discharge": [0.5, 9.0], "sgw_dev_pe": [40.0, 95.0], "code": [1, 2], "gwr_2011_2": [1.0, 1.0],
                 "objectid": [1, 2], "block": ["a", "b"], "district": ["a", "b"], "state": ["a", "b"],
                 "tehsil": ["a", "b"]},
                geometry=[box(77.1, 28.5, 77.206, 28.7), box(77.206, 28.5, 77.3, 28.7)], crs="EPSG:4326",
            ).to_file(self.base_dir / "base_layers" / f"gwra_{year}.gpkg", driver="GPKG")
        (row,) = self.ask(self.make(["soge_vector"])).json()["data"]["aoi_data"]["soge_vector"]
        self.assertEqual(row["annual"]["time"], ["2011", "2025"])
        self.assertEqual(row["annual"]["class_name"], ["Safe", "Safe"])
        self.assertEqual(row["annual"]["soge_dev"], [40.0, 40.0])
        self.assertEqual(row["annual"]["total_extraction_in_bcm"], [7.5, None])  # not -9999

    def test_parameters_work_as_in_get_tehsil_data(self):
        aoi = self.make()
        data = self.ask(aoi, data="lulc_vector,dem", fields="tree_forest_area,mean_elevation", years="2018",
                        compact="true").json()["data"]
        self.assertEqual(data["aoi_time"], {"lulc_vector": ["2018"]})
        self.assertEqual(list(data["aoi_data"]["lulc_vector"][0]["annual"]), ["tree_forest_area"])
        self.assertNotIn("annual_units", data["aoi_data"]["lulc_vector"][0])
        self.assertEqual(sorted(data["aoi_data"]["dem"][0]), ["mean_elevation", "uid"])
        self.assertEqual(self.ask(aoi, data="lulc_vector", years="latest").json()["data"]["aoi_data"][
            "lulc_vector"][0]["annual"]["time"], ["2018"])
        for query, words in (({"data": "nope"}, "nope"), ({"data": "aez"}, "files only, at /layers/"),
                             ({"data": "fortnight_hydrology"}, "/timeseries/"), ({"fields": "nope"}, "Unknown field"),
                             ({"years": "soon"}, "years")):
            response = self.ask(aoi, **query)
            self.assertEqual(response.status_code, 400, query)
            self.assertIn(words, response.json()["error_message"])

    def test_tehsil_aliases_are_known(self):
        from aoi import data

        with mock.patch.object(data, "names", return_value=["croppingdrought_kharif", "change_detection_tree_cover_decrease"]):
            self.assertEqual(data.parse_datasets(["drought,change_detection_deforestation", "Drought"]),
                             ["croppingdrought_kharif", "change_detection_tree_cover_decrease"])
            self.assertIsNone(data.parse_datasets(["all"]))
            self.assertIsNone(data.parse_datasets([]))

    def test_a_dataset_is_served_once_its_step_ends(self):
        aoi = self.make(run=False)
        response = self.ask(aoi)
        self.assertEqual(response.status_code, 202)
        self.assertEqual(response.json()["data"]["aoi_data"], {})
        execute_step(self.aoi_run.uid, "dem")
        response = self.ask(aoi)
        self.assertEqual(response.status_code, 202)
        self.assertEqual(list(response.json()["data"]["aoi_data"]), ["dem"])
        self.assertIn("lulc_vector", response.json()["data"]["pending_datasets"])
        self.assertEqual(self.ask(aoi, data="dem").status_code, 200)
        self.assertEqual(self.ask(aoi, "timeseries").status_code, 202)

    def test_what_was_not_computed_is_named(self):
        aoi = self.make(["dem"])
        data = self.ask(aoi, data="dem,lulc_vector").json()["data"]
        self.assertEqual(data["missing_datasets"], ["lulc_vector"])
        response = self.ask(aoi, data="lulc_vector")
        self.assertEqual(response.status_code, 404)
        self.assertEqual(response.json()["data"]["available_datasets"], ["dem"])
        self.assertEqual(self.ask(aoi, "timeseries").status_code, 404)

    def test_an_older_runs_rows_are_not_shown_beside_a_failed_one(self):
        aoi = self.make(["dem", "lulc_vector"])
        self.aoi_run.steps.filter(dataset="dem").update(state=AoiStep.State.FAILED, message="broke")
        data = self.ask(aoi).json()["data"]
        self.assertEqual((data["missing_datasets"], data["dataset_messages"]["dem"]), (["dem"], "broke"))

    def test_rows_that_cannot_be_made_leave_the_files_and_say_so(self):
        with mock.patch.dict(rows.BUILDERS, {"dem": mock.Mock(side_effect=KeyError("mean"))}):
            aoi = self.make(["dem"])
        step = self.aoi_run.steps.get(dataset="dem")
        self.assertEqual(step.state, AoiStep.State.SUCCESS)
        self.assertIn("data endpoint could not be made: KeyError", step.message)
        self.assertTrue((aoi.folder / "rasters" / "dem.tif").is_file())
        self.assertEqual(self.ask(aoi, data="dem").status_code, 404)

    def test_a_private_aois_values_are_its_owners(self):
        aoi = self.make(["dem"])
        for path in ("data", "timeseries"):
            self.assertEqual(self.ask(aoi, path, client=self.bob_client).status_code, 404)
        Aoi.objects.filter(pk=aoi.pk).update(visibility=Aoi.Visibility.PUBLIC)
        self.assertEqual(self.ask(aoi, client=self.anon).status_code, 200)

    def test_timeseries(self):
        aoi = self.make()
        data = self.ask(aoi, "timeseries").json()["data"]
        self.assertEqual(data["metadata"], {"aoi_uid": aoi.uid})
        self.assertEqual(data["fortnight"]["time"], ["2017-07-01", "2017-07-15", "2018-07-01", "2018-07-15"])
        self.assertEqual(data["fortnight"]["precipitation"], [5.0] * 4)
        self.assertEqual(data["fortnight"]["g"], [2.0, 5.0, 7.0, 10.0])  # running on across the years
        self.assertEqual(data["fortnight_units"]["delta_g"], "mm")
        some = self.ask(aoi, "timeseries", fields="G,et").json()["data"]
        self.assertEqual(list(some["fortnight"]), ["time", "et", "g"])
        self.assertEqual(self.ask(aoi, "timeseries", fields="welldepth").status_code, 400)


class PlainTests(ApiTestCase):
    def test_no_nan_or_numpy_reaches_the_json(self):
        value = {"a": np.float64("nan"), "b": np.int64(3), "c": [pd.NaT, np.inf, 1.5], "d": pd.Timestamp("2020-01-02")}
        self.assertEqual(json.loads(json.dumps(rows._plain(value), allow_nan=False)),
                         {"a": None, "b": 3, "c": [None, None, 1.5], "d": "2020-01-02 00:00:00"})
