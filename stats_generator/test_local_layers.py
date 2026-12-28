import tempfile
from pathlib import Path
from unittest.mock import MagicMock, patch

import geopandas as gpd
import pandas as pd
from django.test import SimpleTestCase
from shapely.geometry import Point, box

from stats_generator import local_layers
from stats_generator.local_layers import (
    LocalLayerSource,
    SheetTemplateStore,
    _integral_floats_to_int,
    find_spec,
    local_paths_for,
)
from stats_generator.utils import get_vector_layer_geoserver


def _write_gpkg(path, gdf):
    path.parent.mkdir(parents=True, exist_ok=True)
    gdf.to_file(path, driver="GPKG")
    return path


class FindSpecTests(SimpleTestCase):
    def test_matches_config_entry_and_captures_params(self):
        spec, params = find_spec(
            "change_detection", "change_vector_banka_banka_Afforestation", "banka", "banka"
        )
        self.assertEqual(spec.name, "change detection vector")
        self.assertEqual(params, {"param_name": "Afforestation"})

    def test_captures_years_in_layer_name(self):
        spec, params = find_spec(
            "canopy_height_vector", "ch_vector_banka_banka_2017_2023", "banka", "banka"
        )
        self.assertEqual(params, {"start_year": "2017", "end_year": "2023"})

    def test_same_workspace_picks_matching_layer(self):
        slope, _ = find_spec("terrain_lulc", "banka_banka_lulc_slope", "banka", "banka")
        plain, _ = find_spec("terrain_lulc", "banka_banka_lulc_plain", "banka", "banka")
        self.assertEqual(slope.name, "terrain_lulc_slope_cluster")
        self.assertEqual(plain.name, "terrain_lulc_plain_cluster")

    def test_per_year_layer_with_and_without_year(self):
        spec, params = find_spec("soge", "soge_vector_banka_banka", "banka", "banka")
        self.assertTrue(spec.per_year)
        self.assertEqual(params, {})
        _, params = find_spec("soge", "soge_vector_banka_banka_2022", "banka", "banka")
        self.assertEqual(params, {"year": "2022"})

    def test_other_tehsil_or_unknown_workspace_does_not_match(self):
        self.assertIsNone(find_spec("mining", "x_y_mining", "banka", "banka")[0])
        self.assertIsNone(find_spec("no_such_ws", "banka_banka", "banka", "banka")[0])

    def test_stream_order_is_local(self):
        spec, _ = find_spec(
            "stream_order", "stream_order_banka_banka_vector", "banka", "banka"
        )
        self.assertIsNotNone(spec)
        self.assertTrue(spec.is_local)

    def test_gee_only_layers_have_no_local_path(self):
        gee_only = [
            {
                "name": "gee_only_example",
                "geoserver_workspace": "gee_only_ws",
                "geoserver_layer": "gee_only_{district}_{block}_vector",
                "layer_type": "vector",
            }
        ]
        with patch.object(local_layers, "derived_layers", return_value=gee_only):
            local_layers.local_layer_specs.cache_clear()
            try:
                spec, _ = find_spec(
                    "gee_only_ws", "gee_only_banka_banka_vector", "banka", "banka"
                )
                self.assertIsNotNone(spec)
                self.assertFalse(spec.is_local)
            finally:
                local_layers.local_layer_specs.cache_clear()


class LocalPathTests(SimpleTestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.data_dir = Path(tmp.name)
        patcher = patch.object(local_layers, "DATA_DIR", self.data_dir)
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_wildcards_unknown_placeholders(self):
        target = (
            self.data_dir / "layers/bihar/banka/banka/change_detection/change_detection_vector_local"
            / "change_vector_banka_banka_Afforestation_2017_2024.gpkg"
        )
        target.parent.mkdir(parents=True)
        target.touch()
        (target.parent / "change_vector_banka_banka_Urbanization_2017_2024.gpkg").touch()
        spec, params = find_spec(
            "change_detection", "change_vector_banka_banka_Afforestation", "banka", "banka"
        )
        self.assertEqual(local_paths_for(spec, params, "bihar", "banka", "banka"), [target])

    def test_hyphenated_names_fall_back_to_underscores(self):
        target = self.data_dir / "layers/bihar/east_champaran/x/mining/east_champaran_x_mining.gpkg"
        target.parent.mkdir(parents=True)
        target.touch()
        spec, params = find_spec(
            "mining", "east-champaran_x_mining", "east-champaran", "x"
        )
        self.assertEqual(
            local_paths_for(spec, params, "bihar", "east-champaran", "x"), [target]
        )


class IntegralFloatTests(SimpleTestCase):
    def test_whole_number_floats_become_ints_and_real_floats_stay(self):
        gdf = gpd.GeoDataFrame(
            {
                "vill_ID": [244706.0, None],
                "area": [1.5, 2.0],
                "geometry": [Point(0, 0), Point(1, 1)],
            },
            crs="EPSG:4326",
        )
        out = _integral_floats_to_int(gdf)
        self.assertEqual(str(out["vill_ID"].dtype), "Int64")
        self.assertEqual(out["vill_ID"].iloc[0], 244706)
        self.assertEqual(str(out["area"].dtype), "float64")


class LocalLayerSourceTests(SimpleTestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.data_dir = Path(tmp.name)
        patcher = patch.object(local_layers, "DATA_DIR", self.data_dir)
        patcher.start()
        self.addCleanup(patcher.stop)

    def _mining_file(self):
        gdf = gpd.GeoDataFrame(
            {"uid": ["1_1"], "id": [7.0], "geometry": [box(0, 0, 1, 1)]}, crs="EPSG:4326"
        )
        return _write_gpkg(
            self.data_dir / "layers/bihar/banka/banka/mining/banka_banka_mining.gpkg", gdf
        )

    def test_reads_local_file_as_geoserver_shaped_geojson(self):
        path = self._mining_file()
        source = LocalLayerSource("Bihar", "Banka", "Banka")
        data = source.fetch("mining", "banka_banka_mining")
        self.assertEqual(data["features"][0]["properties"]["uid"], "1_1")
        self.assertEqual(data["features"][0]["properties"]["id"], 7)
        self.assertIn("crs", data)
        self.assertEqual(source.origins["banka_banka_mining"], local_layers.ORIGIN_LOCAL)
        self.assertEqual(source.paths["banka_banka_mining"], str(path))

    @patch("stats_generator.local_layers.requests.get")
    def test_missing_layer_of_inactive_tehsil_is_not_fetched(self, get):
        source = LocalLayerSource("bihar", "banka", "banka", is_active=False)
        self.assertIsNone(source.fetch("mining", "banka_banka_mining"))
        get.assert_not_called()
        self.assertEqual(source.origins["banka_banka_mining"], local_layers.ORIGIN_MISSING)

    @patch("stats_generator.local_layers.requests.get")
    def test_missing_layer_of_active_tehsil_comes_from_geoserver(self, get):
        get.return_value = MagicMock(json=lambda: {"features": [{"properties": {}}]})
        source = LocalLayerSource("bihar", "banka", "banka", is_active=True)
        self.assertEqual(len(source.fetch("mining", "banka_banka_mining")["features"]), 1)
        self.assertIn("typeName=mining:banka_banka_mining", get.call_args[0][0])
        self.assertEqual(source.origins["banka_banka_mining"], local_layers.ORIGIN_GEOSERVER)

    @patch("stats_generator.local_layers.requests.get")
    def test_fallback_can_be_disabled(self, get):
        source = LocalLayerSource(
            "bihar", "banka", "banka", is_active=True, geoserver_fallback=False
        )
        self.assertIsNone(source.fetch("mining", "banka_banka_mining"))
        get.assert_not_called()

    def test_soge_years_are_read_oldest_first(self):
        base = self.data_dir / "layers/bihar/banka/banka/SOGE_vector"
        for year in (2022, 2011):
            gdf = gpd.GeoDataFrame(
                {"uid": [str(year)], "geometry": [box(0, 0, 1, 1)]}, crs="EPSG:4326"
            )
            _write_gpkg(base / f"soge_vector_banka_banka_{year}.gpkg", gdf)
        source = LocalLayerSource("bihar", "banka", "banka")
        years = source.fetch_years("soge", "soge_vector_banka_banka")
        self.assertEqual([y for y, _ in years], [2011, 2022])


class LocalExcelGenerationTests(SimpleTestCase):
    """get_vector_layer_geoserver in local mode, with one layer missing."""

    LAYERS = [
        {"layer_name": "mws_{district}_{block}", "workspace": "mws",
         "start_year": None, "end_year": None},
        {"layer_name": "{district}_{block}_mining", "workspace": "mining",
         "start_year": None, "end_year": None},
        {"layer_name": "{district}_{block}_dem_vector", "workspace": "dem",
         "start_year": None, "end_year": None},
    ]

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name)
        self.data_dir = self.tmp / "data"
        patchers = [
            patch.object(local_layers, "DATA_DIR", self.data_dir),
            patch.object(
                local_layers, "sheet_templates", SheetTemplateStore(self.tmp / "t.json")
            ),
            patch(
                "stats_generator.utils.fetch_layers_for_excel_generation",
                return_value=self.LAYERS,
            ),
        ]
        for p in patchers:
            p.start()
            self.addCleanup(p.stop)
        mws = gpd.GeoDataFrame(
            {"uid": ["1_2", "1_1"], "area_in_ha": [10.0, 20.0],
             "wsconc": ["a", "b"], "bacode": [1, 1], "sbcode": [2, 2],
             "geometry": [box(0, 0, 1, 1), box(1, 0, 2, 1)]},
            crs="EPSG:4326",
        )
        _write_gpkg(
            self.data_dir / "base_layers/tehsil_mws/bihar/banka/banka"
            / "filtered_mws_banka_banka_uid.geojson",
            mws,
        )

    def _run(self, name):
        source = LocalLayerSource("bihar", "banka", "banka")
        out = self.tmp / name
        results = get_vector_layer_geoserver(
            "bihar", "banka", "banka", layer_source=source, xlsx_file=str(out)
        )
        return results, pd.read_excel(out, sheet_name=None)

    def test_missing_layer_gets_blank_sheet_with_learned_headers(self):
        local_layers.sheet_templates.learn(
            "mining|{district}_{block}_mining",
            {"mining": ["UID", "division", "proposal"]},
        )
        local_layers.sheet_templates.learn(
            "dem|{district}_{block}_dem_vector",
            {"dem": ["UID", "min_elevation_in_m", "max_elevation_in_m"]},
        )
        results, sheets = self._run("out.xlsx")

        self.assertEqual(
            [(r["workspace"], r["origin"]) for r in results],
            [("mws", "local"), ("mining", "missing"), ("dem", "missing")],
        )
        self.assertEqual(sheets["mws"]["UID"].tolist(), ["1_1", "1_2"])
        # Sparse/entity sheets must stay 0 rows (never pre-fill MWS UIDs).
        mining = sheets["mining"]
        self.assertEqual(list(mining.columns), ["UID", "division", "proposal"])
        self.assertTrue(mining.empty)
        # 1-row-per-MWS attribute sheets still pre-fill UIDs with NaN attributes.
        dem = sheets["dem"]
        self.assertEqual(list(dem.columns), ["UID", "min_elevation_in_m", "max_elevation_in_m"])
        self.assertEqual(dem["UID"].tolist(), ["1_1", "1_2"])
        self.assertTrue(dem[["min_elevation_in_m", "max_elevation_in_m"]].isna().all().all())

    def test_learns_headers_of_written_sheets(self):
        self._run("out.xlsx")
        self.assertEqual(
            local_layers.sheet_templates.get("mws|mws_{district}_{block}"),
            {"mws": ["UID", "area_in_ha", "watershed_code", "basin_code", "sub_basin_code"]},
        )


class GeoserverModeUnchangedTests(SimpleTestCase):
    @patch(
        "stats_generator.utils.fetch_layers_for_excel_generation",
        return_value=[{"layer_name": "mws_{district}_{block}", "workspace": "mws",
                       "start_year": None, "end_year": None}],
    )
    @patch("stats_generator.utils.requests.get")
    def test_default_mode_fetches_from_geoserver(self, get, _layers):
        get.return_value = MagicMock(
            json=lambda: {"features": [{"properties": {"uid": "1_1", "area_in_ha": 3}}]}
        )
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "x.xlsx"
            results = get_vector_layer_geoserver("bihar", "banka", "banka", xlsx_file=str(out))
            sheets = pd.read_excel(out, sheet_name=None)
        get.assert_called_once()
        self.assertIn("typeName=mws:mws_banka_banka", get.call_args[0][0])
        self.assertEqual(results, [{"layer": "mws_banka_banka", "status": "success", "workspace": "mws"}])
        self.assertEqual(sheets["mws"]["UID"].tolist(), ["1_1"])


class ComputeParamApiTests(SimpleTestCase):
    """Optional ?compute=local on the stats excel APIs."""

    def _get(self, view, **params):
        from rest_framework.test import APIRequestFactory

        query = {"state": "Bihar", "district": "Nalanda", "block": "Hilsa", **params}
        return view(APIRequestFactory().get("/x/", query))

    @patch("stats_generator.utils.get_vector_layer_geoserver")
    @patch("stats_generator.utils.generate_local_stats_excel")
    def test_download_generates_locally_only_with_compute_local(self, local, geo):
        from stats_generator import api

        with tempfile.TemporaryDirectory() as tmp, patch(
            "stats_generator.utils.EXCEL_PATH", tmp
        ):
            self._get(api.download_stats_excel_file, compute="local")
            local.assert_called_once_with("bihar", "nalanda", "hilsa")
            geo.assert_not_called()

            local.reset_mock()
            self._get(api.download_stats_excel_file)
            geo.assert_called_once_with("bihar", "nalanda", "hilsa")
            local.assert_not_called()

    @patch("stats_generator.utils.get_vector_layer_geoserver")
    @patch("stats_generator.utils.generate_local_stats_excel")
    def test_generate_passes_compute_through(self, local, geo):
        from stats_generator import api

        with patch("stats_generator.api.generate_stats_excel_file") as gen:
            from django.http import HttpResponse

            gen.return_value = HttpResponse(b"ok")
            self._get(api.generate_stats_excel_file_data, compute="LOCAL")
            gen.assert_called_once_with("bihar", "nalanda", "hilsa", compute="local")
            gen.reset_mock()
            self._get(api.generate_stats_excel_file_data)
            gen.assert_called_once_with("bihar", "nalanda", "hilsa", compute="gee")

    def test_invalid_compute_is_rejected(self):
        from stats_generator import api

        response = self._get(api.generate_stats_excel_file_data, compute="foo")
        self.assertEqual(response.status_code, 500)
        self.assertIn("compute must be", response.data["message"])


class WriterFailureTests(LocalExcelGenerationTests):
    """A sheet writer crashing in local mode blanks that layer, not the tehsil."""

    def test_crashing_writer_leaves_blank_sheet(self):
        local_layers.sheet_templates.learn(
            "mws|mws_{district}_{block}", {"mws": ["UID", "area_in_ha"]}
        )
        with patch("stats_generator.utils.create_excel_for_mws", side_effect=AttributeError("boom")):
            results, sheets = self._run("crash.xlsx")
        self.assertEqual(results[0]["status"], "failed")
        self.assertEqual(sheets["mws"]["UID"].tolist(), ["1_1", "1_2"])
        self.assertTrue(sheets["mws"]["area_in_ha"].isna().all())

    def test_learns_headers_of_written_sheets(self):  # covered by the parent
        pass

    def test_missing_layer_gets_blank_sheet_with_learned_headers(self):
        pass


class GeoserverModeStillRaisesTests(SimpleTestCase):
    @patch(
        "stats_generator.utils.fetch_layers_for_excel_generation",
        return_value=[{"layer_name": "mws_{district}_{block}", "workspace": "mws",
                       "start_year": None, "end_year": None}],
    )
    @patch("stats_generator.utils.requests.get")
    def test_writer_error_propagates_in_geoserver_mode(self, get, _layers):
        get.return_value = MagicMock(json=lambda: {"features": []})
        with tempfile.TemporaryDirectory() as tmp, patch(
            "stats_generator.utils.create_excel_for_mws", side_effect=AttributeError("boom")
        ):
            # Not swallowed (closing the then-empty workbook may raise IndexError on top).
            with self.assertRaises((AttributeError, IndexError)):
                get_vector_layer_geoserver(
                    "bihar", "banka", "banka", xlsx_file=str(Path(tmp) / "x.xlsx")
                )


class SwbSeasonalAreaTests(SimpleTestCase):
    """k_/kr_/krz_ are % of area_ored, so ha = area_ored * pct / 100."""

    def _sheet(self, properties):
        from io import BytesIO

        from stats_generator.utils import create_excel_for_swb

        buf = BytesIO()
        with pd.ExcelWriter(buf, engine="openpyxl") as writer:
            create_excel_for_swb(
                {"features": [{"properties": {"MWS_UID": "1_1", **properties}}]},
                None, writer, 2022, 2022,
            )
        buf.seek(0)
        return pd.read_excel(buf, sheet_name="surfaceWaterBodies_annual").iloc[0]

    def test_seasonal_hectares_use_area_ored(self):
        row = self._sheet({
            "area_ored": 10.0, "area_22-23": 6.0,
            "k_22-23": 60.0, "kr_22-23": 30.0, "krz_22-23": 10.0,
        })
        self.assertAlmostEqual(row["total_area_in_ha_2022-2023"], 6.0)
        self.assertAlmostEqual(row["kharif_area_in_ha_2022-2023"], 6.0)  # was 3.6
        self.assertAlmostEqual(row["rabi_area_in_ha_2022-2023"], 3.0)    # was 1.8
        self.assertAlmostEqual(row["zaid_area_in_ha_2022-2023"], 1.0)    # was 0.6
        self.assertAlmostEqual(row["total_swb_area_in_ha"], 10.0)

    def test_area_ored_derived_when_missing(self):
        row = self._sheet({"area_22-23": 6.0, "k_22-23": 60.0, "kr_22-23": 30.0})
        self.assertAlmostEqual(row["rabi_area_in_ha_2022-2023"], 3.0)


class SheetDependencyAndSelectiveUpdateTests(SimpleTestCase):
    """lulc_vector runs before forest_fringes/tree_overall_vector; --workspace updates in-place."""

    LAYERS = [
        {
            "layer_name": "{district}_{block}_forest_fringe",
            "workspace": "forest_fringes",
            "start_year": None,
            "end_year": None,
        },
        {
            "layer_name": "mws_{district}_{block}",
            "workspace": "mws",
            "start_year": None,
            "end_year": None,
        },
        {
            "layer_name": "lulc_vector_{district}_{block}",
            "workspace": "lulc_vector",
            "start_year": 2017,
            "end_year": 2019,
        },
    ]

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name)
        self.data_dir = self.tmp / "data"
        self.excel_dir = self.tmp / "stats_excel_files"
        patchers = [
            patch.object(local_layers, "DATA_DIR", self.data_dir),
            patch.object(local_layers, "STATS_EXCEL_BASE_DIR", self.excel_dir),
            patch.object(
                local_layers, "sheet_templates", SheetTemplateStore(self.tmp / "t.json")
            ),
            patch(
                "stats_generator.utils.fetch_layers_for_excel_generation",
                return_value=self.LAYERS,
            ),
            patch(
                "stats_generator.management.commands.generate_local_stats_excel.fetch_layers_for_excel_generation",
                return_value=self.LAYERS,
            ),
        ]
        for p in patchers:
            p.start()
            self.addCleanup(p.stop)

        _write_gpkg(
            self.data_dir
            / "base_layers/tehsil_mws/bihar/banka/banka/filtered_mws_banka_banka_uid.geojson",
            gpd.GeoDataFrame(
                {
                    "uid": ["1_1"],
                    "area_in_ha": [100.0],
                    "wsconc": ["w1"],
                    "bacode": [1],
                    "sbcode": [2],
                    "geometry": [box(0, 0, 1, 1)],
                },
                crs="EPSG:4326",
            ),
        )
        self._write_lulc(tree_2017=30.0, tree_2018=60.0, tree_2019=90.0)
        self._write_forest_fringe(fringe_area=12.5)

    def _write_lulc(self, *, tree_2017, tree_2018, tree_2019):
        _write_gpkg(
            self.data_dir
            / "layers/bihar/banka/banka/lulc/lulc_vector_local/lulc_vector_banka_banka.gpkg",
            gpd.GeoDataFrame(
                {
                    "uid": ["1_1"],
                    "area_in_ha": [100.0],
                    "tree_forest_area_2017": [tree_2017],
                    "tree_forest_area_2018": [tree_2018],
                    "tree_forest_area_2019": [tree_2019],
                    "geometry": [box(0, 0, 1, 1)],
                },
                crs="EPSG:4326",
            ),
        )

    def _write_forest_fringe(self, *, fringe_area):
        _write_gpkg(
            self.data_dir
            / "layers/bihar/banka/banka/forest_fringe/banka_banka_forest_fringe.gpkg",
            gpd.GeoDataFrame(
                {
                    "uid": ["1_1"],
                    "mws_area_in_ha": [100.0],
                    "forest_fringe_area_in_ha": [fringe_area],
                    "geometry": [box(0, 0, 1, 1)],
                },
                crs="EPSG:4326",
            ),
        )

    def test_order_layers_places_lulc_vector_before_dependents(self):
        from stats_generator.utils import order_layers_for_dependencies

        layers = [
            {"workspace": "forest_fire", "layer_name": "a"},
            {"workspace": "forest_fringes", "layer_name": "b"},
            {"workspace": "mws", "layer_name": "c"},
            {"workspace": "tree_overall_vector", "layer_name": "d"},
            {"workspace": "lulc_vector", "layer_name": "e"},
        ]
        ordered = [l["workspace"] for l in order_layers_for_dependencies(layers)]
        self.assertLess(ordered.index("lulc_vector"), ordered.index("forest_fringes"))
        self.assertLess(
            ordered.index("lulc_vector"), ordered.index("tree_overall_vector")
        )
        self.assertEqual(ordered[0], "forest_fire")

    def test_expand_dependent_workspaces(self):
        from stats_generator.utils import expand_dependent_workspaces

        self.assertEqual(
            expand_dependent_workspaces(["lulc_vector"]),
            ["lulc_vector", "forest_fringes", "tree_overall_vector"],
        )
        self.assertEqual(
            expand_dependent_workspaces(["forest_fringes"]),
            ["forest_fringes"],
        )
        self.assertEqual(
            expand_dependent_workspaces(
                ["lulc_vector"], available_workspaces={"lulc_vector", "forest_fringes"}
            ),
            ["lulc_vector", "forest_fringes"],
        )

    def test_forest_fringes_gets_area_under_tree_cover_even_when_listed_before_lulc(self):
        source = LocalLayerSource("bihar", "banka", "banka")
        out = self.tmp / "full.xlsx"
        get_vector_layer_geoserver(
            "bihar", "banka", "banka", layer_source=source, xlsx_file=str(out)
        )
        sheets = pd.read_excel(out, sheet_name=None)
        ff = sheets["forest_fringes"]
        self.assertIn("area_under_tree_cover", ff.columns)
        self.assertAlmostEqual(ff.loc[0, "area_under_tree_cover"], 60.0)

    def test_specific_sheets_string_matches_exact_workspace(self):
        source = LocalLayerSource("bihar", "banka", "banka")
        out = self.tmp / "exact.xlsx"
        with pd.ExcelWriter(out, engine="openpyxl") as writer:
            pd.DataFrame({"UID": ["1_1"]}).to_excel(
                writer, sheet_name="existing", index=False
            )
        results = get_vector_layer_geoserver(
            "bihar",
            "banka",
            "banka",
            specific_sheets="mws_layers",
            layer_source=source,
            xlsx_file=str(out),
        )
        # Should NOT substring-match "mws"
        self.assertEqual(results, [])
        self.assertEqual(list(pd.read_excel(out, sheet_name=None).keys()), ["existing"])

    def test_selective_workspace_update_preserves_other_sheets_and_updates_target(self):
        from stats_generator.management.commands.generate_local_stats_excel import (
            _generate_one,
        )

        excel_path = local_layers.stats_excel_path("bihar", "banka", "banka")
        excel_path.parent.mkdir(parents=True, exist_ok=True)
        # Seed an existing workbook with an outdated forest_fringes (missing
        # area_under_tree_cover) and an unrelated custom sheet ("mws") that must
        # remain untouched.
        with pd.ExcelWriter(excel_path, engine="openpyxl") as writer:
            pd.DataFrame({"UID": ["1_1"], "sentinel": ["keep_me"]}).to_excel(
                writer, sheet_name="mws", index=False
            )
            pd.DataFrame(
                {
                    "UID": ["1_1"],
                    "area_in_ha": [100.0],
                    "tree_forest_area_in_ha_2017": [15.0],
                    "tree_forest_area_in_ha_2018": [30.0],
                    "tree_forest_area_in_ha_2019": [45.0],
                }
            ).to_excel(writer, sheet_name="lulc_vector", index=False)
            pd.DataFrame(
                {"UID": ["1_1"], "forest_fringe_area_in_ha": [999.0]}
            ).to_excel(writer, sheet_name="forest_fringes", index=False)

        _, _, rows, _, err, _ = _generate_one(
            ("bihar", "banka", "banka"),
            is_active=False,
            geoserver_fallback=False,
            skip_existing=False,
            layers=self.LAYERS,
            workspaces=["forest_fringes"],
        )
        self.assertEqual(err, "")
        self.assertEqual([r["workspace"] for r in rows], ["forest_fringes"])

        sheets = pd.read_excel(excel_path, sheet_name=None)
        self.assertEqual(sheets["mws"].loc[0, "sentinel"], "keep_me")
        # forest_fringes replaced from local file AND read existing lulc_vector (avg 30.0)
        self.assertAlmostEqual(
            sheets["forest_fringes"].loc[0, "forest_fringe_area_in_ha"], 12.5
        )
        self.assertAlmostEqual(
            sheets["forest_fringes"].loc[0, "area_under_tree_cover"], 30.0
        )

    def test_selective_workspace_skips_missing_excel(self):
        from stats_generator.management.commands.generate_local_stats_excel import (
            _generate_one,
        )

        _, _, rows, _, err, _ = _generate_one(
            ("bihar", "banka", "banka"),
            is_active=False,
            geoserver_fallback=False,
            skip_existing=False,
            layers=self.LAYERS,
            workspaces=["forest_fringes"],
        )
        self.assertEqual(err, "skipped (no excel)")
        self.assertEqual(rows, [])
        self.assertFalse(local_layers.stats_excel_path("bihar", "banka", "banka").exists())

    def test_command_workspace_auto_includes_dependents_and_validates_flags(self):
        from io import StringIO

        from django.core.management import call_command
        from django.core.management.base import CommandError

        from computing.bulk_layer_generation import Location

        loc = Location("Bihar", "Banka", "Banka")
        excel_path = local_layers.stats_excel_path("bihar", "banka", "banka")
        excel_path.parent.mkdir(parents=True, exist_ok=True)
        with pd.ExcelWriter(excel_path, engine="openpyxl") as writer:
            pd.DataFrame({"UID": ["1_1"], "sentinel": ["keep_me"]}).to_excel(
                writer, sheet_name="mws", index=False
            )

        with patch(
            "stats_generator.management.commands.generate_local_stats_excel.get_all_locations",
            return_value=[loc],
        ), patch.object(local_layers, "active_location_slugs", return_value=set()):
            with self.assertRaises(CommandError):
                call_command("generate_local_stats_excel", workspace=["bogus_ws"])
            with self.assertRaises(CommandError):
                call_command(
                    "generate_local_stats_excel",
                    workspace=["lulc_vector"],
                    filters_only=True,
                )
            with self.assertRaises(CommandError):
                call_command(
                    "generate_local_stats_excel",
                    workspace=["lulc_vector"],
                    skip_existing=True,
                )

            out = StringIO()
            call_command(
                "generate_local_stats_excel",
                workspace=["lulc_vector"],
                no_probe=True,
                no_geoserver_fallback=True,
                stdout=out,
            )
            self.assertIn("forest_fringes", out.getvalue())

        sheets = pd.read_excel(excel_path, sheet_name=None)
        self.assertEqual(sheets["mws"].loc[0, "sentinel"], "keep_me")
        # lulc_vector updated (avg 60.0) AND dependent forest_fringes updated with 60.0
        self.assertAlmostEqual(
            sheets["lulc_vector"].loc[0, "tree_forest_area_in_ha_2019"], 90.0
        )
        self.assertAlmostEqual(
            sheets["forest_fringes"].loc[0, "area_under_tree_cover"], 60.0
        )

        # Now update lulc_vector with --no-dependents: forest_fringes must NOT change
        self._write_lulc(tree_2017=3.0, tree_2018=6.0, tree_2019=9.0)
        with patch(
            "stats_generator.management.commands.generate_local_stats_excel.get_all_locations",
            return_value=[loc],
        ), patch.object(local_layers, "active_location_slugs", return_value=set()):
            call_command(
                "generate_local_stats_excel",
                workspace=["lulc_vector"],
                no_dependents=True,
                no_probe=True,
                no_geoserver_fallback=True,
                stdout=StringIO(),
            )
        sheets = pd.read_excel(excel_path, sheet_name=None)
        self.assertAlmostEqual(
            sheets["lulc_vector"].loc[0, "tree_forest_area_in_ha_2019"], 9.0
        )
        self.assertAlmostEqual(
            sheets["forest_fringes"].loc[0, "area_under_tree_cover"], 60.0
        )

    def test_selective_update_clears_stale_prefilled_sparse_sheets(self):
        from stats_generator.management.commands.generate_local_stats_excel import (
            _generate_one,
        )

        sparse_layers = [
            {
                "layer_name": "{district}_{block}_factory_csr",
                "workspace": "factory_csr",
                "start_year": None,
                "end_year": None,
            },
            {
                "layer_name": "{district}_{block}_lcw_conflict",
                "workspace": "lcw",
                "start_year": None,
                "end_year": None,
            },
        ]
        # Empty 0-feature local file for factory_csr; missing local file for lcw.
        _write_gpkg(
            self.data_dir
            / "layers/bihar/banka/banka/factory_csr/banka_banka_factory_csr.gpkg",
            gpd.GeoDataFrame(
                {"uid": pd.Series(dtype="str"), "geometry": gpd.GeoSeries([], crs="EPSG:4326")},
                crs="EPSG:4326",
            ),
        )
        local_layers.sheet_templates.learn(
            "lcw|{district}_{block}_lcw_conflict",
            {"lcw_conflict": ["UID", "title_of_conflict", "link_to_conflict"]},
        )

        excel_path = local_layers.stats_excel_path("bihar", "banka", "banka")
        excel_path.parent.mkdir(parents=True, exist_ok=True)
        with pd.ExcelWriter(excel_path, engine="openpyxl") as writer:
            pd.DataFrame({"UID": ["1_1"], "sentinel": ["keep_me"]}).to_excel(
                writer, sheet_name="mws", index=False
            )
            # Pre-populate both sparse sheets with bogus placeholder rows
            pd.DataFrame(
                {
                    "UID": ["1_1", "1_2"],
                    "Company_Name": [None, None],
                    "ADDRESS": [None, None],
                    "LOCATION T": [None, None],
                }
            ).to_excel(writer, sheet_name="factory_csr", index=False)
            pd.DataFrame(
                {
                    "UID": ["1_1", "1_2"],
                    "title_of_conflict": [None, None],
                    "link_to_conflict": [None, None],
                }
            ).to_excel(writer, sheet_name="lcw_conflict", index=False)

        _, _, rows, _, err, _ = _generate_one(
            ("bihar", "banka", "banka"),
            is_active=False,
            geoserver_fallback=False,
            skip_existing=False,
            layers=sparse_layers,
            workspaces=["factory_csr", "lcw"],
        )
        self.assertEqual(err, "")
        self.assertEqual([r["workspace"] for r in rows], ["factory_csr", "lcw"])

        sheets = pd.read_excel(excel_path, sheet_name=None)
        self.assertEqual(sheets["mws"].loc[0, "sentinel"], "keep_me")
        self.assertTrue(sheets["factory_csr"].empty)
        self.assertEqual(
            list(sheets["factory_csr"].columns),
            ["UID", "Company_Name", "ADDRESS", "LOCATION T"],
        )
        self.assertTrue(sheets["lcw_conflict"].empty)
        self.assertEqual(
            list(sheets["lcw_conflict"].columns),
            ["UID", "title_of_conflict", "link_to_conflict"],
        )
