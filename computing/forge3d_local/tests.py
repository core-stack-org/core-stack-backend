"""Meaningful geospatial contract tests; run with standard-library unittest."""

import copy
import io
import json
from contextlib import redirect_stderr, redirect_stdout
from unittest.mock import patch
import os
import tempfile
import unittest
from pathlib import Path

import geopandas as gpd
import numpy as np
import rasterio
import yaml
from rasterio.transform import from_origin
from shapely.geometry import Point, box

from .prepare import file_hash, load_config, prepare, texture
from .presentation import plan_view, srt_time
from .sources import fetch_demo, with_query
from .__main__ import main
from .resolver import resolve_scene, utm_epsg
from .presentation import legend_rows


class LocalGridTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.root = Path(self.directory.name)
        self.transform = from_origin(500000, 2670000, 50, 50)
        self.crs = "EPSG:32645"
        self.palette = {1: {"label": "Land", "color": "#bbccaa"},
                        2: {"label": "Water", "color": "#126cce"}}
        yy, xx = np.mgrid[:16, :16]
        self.write_raster("dem.tif", (100 + xx + yy).astype(np.float32))
        first = np.where(xx < 8, 1, 2).astype(np.float32)
        second = np.where(yy < 8, 2, 1).astype(np.float32)
        second[6:8, 6:8] = -9999
        self.write_raster("first.tif", first)
        self.write_raster("second.tif", second)
        gpd.GeoDataFrame({"uid": ["chosen", "other"]}, geometry=[
            box(500150, 2669350, 500650, 2669850),
            box(500000, 2669200, 500100, 2669300)], crs=self.crs).to_file(
                self.root / "roi.geojson", driver="GeoJSON", engine="fiona")
        gpd.GeoDataFrame({"name": ["northwest"]}, geometry=[Point(500200, 2669800)],
                         crs=self.crs).to_file(self.root / "points.geojson", driver="GeoJSON", engine="fiona")
        self.config = {
            "title": "Local contract fixture", "dem": {"path": "dem.tif", "kind": "elevation", "units": "m"},
            "roi": {"path": "roi.geojson", "field": "uid", "value": "chosen"},
            "layers": [{"id": "points", "path": "points.geojson", "style": "point",
                        "label": "Recorded points", "color": "#ff00cc"}],
            "periods": [{"id": name, "label": name,
                         "lulc": {"path": path, "palette": self.palette}, "water_classes": [2]}
                        for name, path in [("first", "first.tif"), ("second", "second.tif")]],
            "render": {"grid_size": 64, "buffer_m": 100}, "flyover": {"enabled": False},
        }
        self.config_path = self.root / "scene.yaml"
        self.save_config()

    def tearDown(self):
        self.directory.cleanup()

    def write_raster(self, name, array):
        with rasterio.open(self.root / name, "w", driver="GTiff", width=16, height=16,
                           count=1, dtype=array.dtype, crs=self.crs,
                           transform=self.transform, nodata=-9999) as dataset:
            dataset.write(array, 1)

    def save_config(self):
        self.config_path.write_text(yaml.safe_dump(self.config, sort_keys=False))

    def prepared(self):
        config = load_config(self.config_path)
        return config, *prepare(config, self.root)

    def test_alignment_preserves_categories_and_original_files(self):
        files = [self.root / n for n in ["dem.tif", "first.tif", "second.tif", "roi.geojson"]]
        before = [file_hash(p) for p in files]
        config, data, meta = self.prepared()
        self.assertEqual(before, [file_hash(p) for p in files])
        self.assertEqual(meta["shape"], [64, 64])
        self.assertAlmostEqual(meta["bounds"][2] - meta["bounds"][0], meta["bounds"][3] - meta["bounds"][1])
        for period in config["periods"]:
            values = data["lulc_" + period["id"]]
            self.assertEqual(set(np.unique(values[np.isfinite(values)])), {1, 2})
        self.assertEqual(meta["resampling"]["lulc"], "nearest")

    def test_common_mask_and_northwest_point_alignment(self):
        config, data, meta = self.prepared()
        expected = np.isfinite(data["lulc_first"]) & np.isfinite(data["lulc_second"]) & data["valid_dem"]
        np.testing.assert_array_equal(data["comparison_valid"], expected)
        self.assertLess(meta["common_lulc_fraction_in_roi"], 1)
        rows, columns = np.nonzero(data["layer_points"])
        self.assertLess(rows.mean(), 32)
        self.assertLess(columns.mean(), 32)
        image = texture(data, config, meta, config["periods"][0], context=False)
        missing = data["valid_dem"] & ~expected & ~data["roi_outline"]
        self.assertTrue(np.all(image[missing, :3] == [191, 191, 191]))

    def test_incomplete_elevation_is_blocked(self):
        dem = np.ones((16, 16), dtype=np.float32) * 100
        dem[6:9, 6:9] = -9999
        self.write_raster("dem.tif", dem)
        with self.assertRaisesRegex(ValueError, "complete selected watershed"):
            self.prepared()

    def test_fractional_lulc_is_blocked(self):
        values = np.ones((16, 16), dtype=np.float32)
        values[6, 6] = 1.5
        self.write_raster("first.tif", values)
        with self.assertRaisesRegex(ValueError, "Non-integer category"):
            self.prepared()

    def test_unknown_class_is_blocked(self):
        values = np.ones((16, 16), dtype=np.float32) * 9
        self.write_raster("first.tif", values)
        with self.assertRaisesRegex(ValueError, "missing from palette"):
            self.prepared()

    def test_legend_drift_and_path_ids_are_blocked(self):
        self.config["periods"][1]["lulc"]["palette"] = copy.deepcopy(self.palette)
        self.config["periods"][1]["lulc"]["palette"][2]["color"] = "#ffffff"
        self.save_config()
        with self.assertRaisesRegex(ValueError, "same class IDs"):
            load_config(self.config_path)
        self.config["periods"][1]["lulc"]["palette"] = self.palette
        self.config["periods"][1]["id"] = "../../escape"
        self.save_config()
        with self.assertRaisesRegex(ValueError, "period id"):
            load_config(self.config_path)

    def test_remote_and_virtual_inputs_rejected_before_open(self):
        for source in ("https://example.invalid/dem.tif", "/vsicurl/remote.tif", "remote.vrt"):
            self.config["dem"]["path"] = source
            self.save_config()
            with self.assertRaises(ValueError):
                load_config(self.config_path)

    def test_classified_terrain_cannot_be_used_as_elevation(self):
        self.config["dem"]["kind"] = "terrain_classes"
        self.save_config()
        with self.assertRaisesRegex(ValueError, "kind: elevation"):
            load_config(self.config_path)

    def test_empty_common_coverage_is_blocked(self):
        self.write_raster("first.tif", np.full((16, 16), -9999, np.float32))
        with self.assertRaisesRegex(ValueError, "No common valid"):
            self.prepared()

    def test_query_encoding_and_subtitle_time(self):
        self.assertIn("bbox=1%2C2%2C3%2C4%2CEPSG%3A4326", with_query("https://example.org/?service=WFS", bbox="1,2,3,4,EPSG:4326"))
        self.assertEqual(srt_time(61.25), "00:01:01,250")

    @unittest.skipUnless(os.environ.get("CORESTACK_FORGE3D_GPU_TEST") == "1", "physical GPU acceptance is opt-in")
    def test_native_north_up_render_preserves_quadrants(self):
        from .render import Renderer
        config, prepared, metadata = self.prepared()
        # Flat geometry with asymmetric cardinal colours makes mirroring observable.
        prepared["heightmap"][:] = 0
        rgba = np.full((64, 64, 4), 255, np.uint8)
        rgba[:32, :32, :3] = [255, 0, 0]     # northwest
        rgba[:32, 32:, :3] = [0, 255, 0]     # northeast
        rgba[32:, :32, :3] = [0, 0, 255]     # southwest
        rgba[32:, 32:, :3] = [255, 255, 0]   # southeast
        renderer = Renderer(config, metadata, self.root)
        image = np.array(renderer.render(prepared, rgba, size=(512, 512), azimuth=-90, polar=1))
        self.assertEqual(int(np.argmax(image[180, 180])), 0)
        self.assertEqual(int(np.argmax(image[180, 330])), 1)
        self.assertEqual(int(np.argmax(image[330, 180])), 2)
        self.assertLess(int(image[330, 330, 2]), int(image[330, 330, 0]))


    def test_multilevel_choropleth_preserves_grid_and_legend(self):
        baseline, before, _ = self.prepared()
        path = self.root / "pm25.gpkg"
        frame = gpd.GeoDataFrame({"tier": ["low", "high"], "mean": [10.0, 19.0]},
                                 geometry=[box(500000, 2669600, 500800, 2670000),
                                           box(500000, 2669200, 500800, 2669600)], crs=self.crs)
        for layer, rows in [("district", frame.iloc[:1]), ("village", frame)]:
            rows.to_crs(4326).to_file(path, layer=layer, driver="GPKG", engine="fiona")
        style = {"id": "pm25", "label": "PM2.5", "path": path.name, "layer": "village",
                 "style": "choropleth", "field": "tier",
                 "palette": {"low": {"label": "Low", "color": "#123456"},
                             "high": {"label": "High", "color": "#abcdef"}}}
        for field in ("tier", "mean"):
            with self.subTest(field=field):
                if field == "mean":
                    style.update(field="mean", breaks=[10])
                self.config["layers"] = [style]
                self.save_config()
                config, data, meta = self.prepared()
                self.assertEqual(meta["layers"][0]["count_in_extent"], 2)
                for key in ("heightmap", "lulc_first", "lulc_second", "comparison_valid"):
                    np.testing.assert_array_equal(before[key], data[key])
                image = texture(data, config, meta)
                np.testing.assert_array_equal(image[16, 32, :3], [18, 52, 86])
                np.testing.assert_array_equal(image[48, 32, :3], [171, 205, 239])
                self.assertEqual(legend_rows(config, meta, context=True)[:2],
                                 [("PM2.5 · Low", "#123456"), ("PM2.5 · High", "#abcdef")])
                plain = texture(data, config, meta, baseline["periods"][0], context=False)
                self.assertFalse(np.any(np.all(plain[:, :, :3] == [18, 52, 86], axis=-1)))
        style["breaks"] = [20, 10]
        self.save_config()
        with self.assertRaisesRegex(ValueError, "breaks"):
            load_config(self.config_path)


class ResolverTests(unittest.TestCase):
    def setUp(self):
        for target in ("socket.socket.connect", "socket.getaddrinfo", "requests.Session.request"):
            guard = patch(target, side_effect=AssertionError("Network access attempted"))
            mock = guard.start()
            self.addCleanup(guard.stop)
            self.addCleanup(mock.assert_not_called)

    def test_fuzzy_and_field_queries(self):
        for kwargs in (dict(state="Jharkand", district="Dumkaa", block="Masaliya"),
                       dict(q="Masalia Dumka"), dict(q="मासलिया"),
                       dict(q="Vill Masalia Dist Dumka 814141")):
            with self.subTest(**kwargs):
                scene = resolve_scene(**kwargs, offline=True)
                self.assertEqual([scene[k] for k in ("state", "district", "block")],
                                 ["jharkhand", "dumka", "masalia"])
                self.assertTrue(scene["ready"], scene["issues"])
                self.assertIn("masalia_demo_v1", scene["dem"]["path"])
                self.assertEqual(scene["utm_epsg"], 32645)
                self.assertTrue(Path(scene["local_files"]["admin"]).is_file())

    def test_codes_coordinates_and_watershed(self):
        scene = resolve_scene(mws_id="12_359307", offline=True)
        self.assertTrue(scene["ready"])
        for kwargs in (dict(code=scene["olc"]), dict(code=scene["digipin"]),
                       dict(q=scene["olc"][4:] + ", Masalia"),
                       dict(code="CS-MWS:12_359307@" + scene["olc"]),
                       scene["center"], dict(q="12_359307"), dict(code="CS-MWS:12_359307")):
            with self.subTest(**kwargs):
                result = resolve_scene(**kwargs, offline=True)
                self.assertEqual(result["mws_id"], "12_359307")
                self.assertEqual(result["bbox"], scene["bbox"])
        point = resolve_scene(q="24.28 N 87.25 E", offline=True)
        self.assertEqual(point["center"], {"lat": 24.28, "lon": 87.25})
        self.assertEqual(point["district"], "dumka")
        self.assertFalse(point["ready"])
        with self.assertRaises(ValueError):
            resolve_scene(lat=24.28, offline=True)

    def test_digipin_levels_and_aliases(self):
        for length in range(1, 11):
            with self.subTest(level=length):
                result = resolve_scene(code="253686C8F8"[:length], offline=True)
                self.assertTrue(result["block"])
                self.assertTrue(result["digipin"].startswith("253686C8F8"[:length]))
        for query, state in [("Kurseong", "west_bengal"), ("Anantapur", "andhra_pradesh")]:
            self.assertEqual(resolve_scene(query, offline=True)["state"], state)

    def test_all_shrug_families_in_configured_layer_tree(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            expected = {}
            for family in ("pm25", "rwi", "viirs_nightlights", "vcf_forest",
                           "secc_consumption", "economic_census"):
                directory = root / "layers/jharkhand/dumka/masalia" / family
                directory.mkdir(parents=True)
                path = directory / f"{family}.gpkg"
                gpd.GeoDataFrame({"tier": ["A"]}, geometry=[box(87.1, 24.1, 87.2, 24.2)],
                                 crs=4326).to_file(path, driver="GPKG", engine="fiona")
                expected[family] = [str(path)]

            def local_path(name):
                return root / name.split("/", 1)[1]

            with patch("computing.forge3d_local.resolver.resolve_data_path", side_effect=local_path):
                scene = resolve_scene(block="Masalia", offline=True)
            self.assertEqual(scene["local_files"]["shrug"], expected)
            self.assertFalse(scene["ready"])

    def test_utm(self):
        for lon, lat, expected in [(87.12, 24.1, 32645), (84, 0, 32645),
                                   (77.61, 14.66, 32643), (180, -10, 32760)]:
            self.assertEqual(utm_epsg(lon, lat), expected)
        with self.assertRaises(ValueError):
            utm_epsg(0, 89)

    def test_resolve_cli_json_and_yaml_prepare(self):
        with tempfile.TemporaryDirectory() as folder, redirect_stdout(io.StringIO()) as output:
            path = Path(folder) / "scene.yaml"
            main(["resolve", "--q", "Masalia Dumka", "--offline", "--json", "--out", str(path)])
            result = json.loads(output.getvalue())
            self.assertEqual(result, json.loads(json.dumps(yaml.safe_load(path.read_text()))))
            config = load_config(path)
            _, meta = prepare(config, Path(folder))
            self.assertEqual(meta["crs"], "EPSG:32645")
            self.assertLess(meta["transform"][4], 0)

    def test_offline_demo_and_run(self):
        with tempfile.TemporaryDirectory() as folder, redirect_stdout(io.StringIO()):
            with patch("computing.forge3d_local.__main__.fetch_demo") as fetch:
                main(["demo", "--offline", "--destination", folder, "--download-only"])
                self.assertEqual(load_config(Path(folder) / "scene.yaml")["mws_id"], "12_359307")
                with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                    main(["demo", "--q", "Kurseong", "--offline", "--destination", folder])
                fetch.assert_not_called()
            with self.assertRaisesRegex(ValueError, "Offline"):
                fetch_demo(folder, offline=True)
            with patch("computing.forge3d_local.pipeline.run_pipeline") as run:
                main(["run", "--mws-id", "12_359307", "--offline", "--output-root", folder])
                run.assert_called_once()


if __name__ == "__main__":
    unittest.main()
