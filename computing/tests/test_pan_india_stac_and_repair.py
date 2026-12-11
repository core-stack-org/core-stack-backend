import json
import os
import sqlite3
import tempfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import numpy as np
import rasterio
from django.test import SimpleTestCase, override_settings
from rasterio.transform import from_bounds

from computing.STAC_specs.s3_catalog_repair import (
    _parse_json_lenient,
    _reconcile_parent_collection,
    rebuild_block_collection_payload,
)
from computing.STAC_specs.stac_collection import (
    LocalFileMetadataReader,
    STACCollectionGenerator,
    STACConfig,
)
from public_api.local_layer_serving import extract_relative_layer_path


def _create_sample_tif(path):
    arr = np.ones((10, 12), dtype=np.uint8)
    transform = from_bounds(75.0, 25.0, 75.5, 25.4, 12, 10)
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        height=10,
        width=12,
        count=1,
        dtype="uint8",
        crs="EPSG:4326",
        transform=transform,
    ) as dst:
        dst.write(arr, 1)


def _create_sample_gpkg(path):
    conn = sqlite3.connect(path)
    try:
        conn.execute(
            """
            CREATE TABLE gpkg_contents (
                table_name TEXT,
                data_type TEXT,
                min_x REAL,
                min_y REAL,
                max_x REAL,
                max_y REAL,
                srs_id INTEGER
            )
            """
        )
        conn.execute(
            "INSERT INTO gpkg_contents VALUES ('terrain_tbl', 'features', 75.1, 25.1, 75.4, 25.3, 4326)"
        )
        conn.execute(
            "CREATE TABLE terrain_tbl (fid INTEGER PRIMARY KEY, geom BLOB, uid TEXT, area_ha REAL)"
        )
        conn.commit()
    finally:
        conn.close()


class LocalSTACAndSwapTests(SimpleTestCase):
    def test_local_metadata_reader_extracts_raster_and_gpkg_without_geoserver(self):
        with tempfile.TemporaryDirectory() as tmp:
            tif_path = os.path.join(tmp, "sample.tif")
            gpkg_path = os.path.join(tmp, "sample.gpkg")
            _create_sample_tif(tif_path)
            _create_sample_gpkg(gpkg_path)

            r_meta = LocalFileMetadataReader.fetch_raster_metadata(tif_path)
            self.assertIsNotNone(r_meta)
            r_bbox, _, r_epsg, r_shape = r_meta
            self.assertEqual(r_epsg, 4326)
            self.assertEqual(r_shape, [10, 12])
            self.assertAlmostEqual(r_bbox[0], 75.0)
            self.assertAlmostEqual(r_bbox[3], 25.4)

            v_meta = LocalFileMetadataReader.fetch_vector_metadata(gpkg_path)
            self.assertIsNotNone(v_meta)
            v_bbox, _, cols = v_meta
            self.assertEqual(v_bbox, [75.1, 25.1, 75.4, 25.3])
            col_map = {c["name"]: c["type"] for c in cols}
            self.assertEqual(col_map["uid"], "object")
            self.assertEqual(col_map["area_ha"], "float64")
            self.assertNotIn("geom", col_map)

    def test_sync_local_stac_then_swap_to_geoserver_makes_zero_geoserver_calls(self):
        with tempfile.TemporaryDirectory() as tmp:
            tif_path = os.path.join(tmp, "r.tif")
            gpkg_path = os.path.join(tmp, "v.gpkg")
            _create_sample_tif(tif_path)
            _create_sample_gpkg(gpkg_path)

            cfg = STACConfig(
                geoserver_base_url="https://gs.example.org/geoserver",
                local_data_dir=tmp,
                stac_files_dir=os.path.join(tmp, "catalog"),
                thumbnail_dir=os.path.join(tmp, "thumbs"),
                style_file_dir=os.path.join(tmp, "styles"),
            )
            gen = STACCollectionGenerator(config=cfg)
            # Guard: any GeoServer network method called must fail the test
            gen.geoserver._get = MagicMock(side_effect=AssertionError("GeoServer hit!"))
            gen.metadata.get_layer_description = MagicMock(return_value="desc")
            gen.metadata.get_vector_column_descriptions = MagicMock(
                return_value={"column_name": [], "column_description": []}
            )
            gen.metadata.get_layer_mapping = MagicMock(
                side_effect=lambda lname, d, b, yr="", **kw: (
                    {
                        "workspace": "terrain",
                        "layer_name": f"{d}_{b}_terrain_raster",
                        "style_file_url": "",
                        "display_name": "Terrain",
                        "ee_layer_name": "terrain_raster",
                        "gsd": 30.0,
                        "theme": "terrain",
                    }
                    if lname == "terrain_raster"
                    else {
                        "workspace": "terrain",
                        "layer_name": f"{d}_{b}_cluster",
                        "style_file_url": "",
                        "display_name": "Terrain Clusters",
                        "ee_layer_name": "terrain_clusters",
                        "gsd": None,
                        "theme": "terrain",
                    }
                )
            )

            targets = [
                {
                    "layer_type": "raster",
                    "layer_name": "terrain_raster",
                    "local_path": tif_path,
                    "local_download_url": "https://local.example/api/v1/download_local_layer/?path=a.tif&exp=0&sig=abc",
                    "skip_thumbnail": True,
                    "local_only": True,
                },
                {
                    "layer_type": "vector",
                    "layer_name": "terrain_vector",
                    "local_path": gpkg_path,
                    "local_download_url": "https://local.example/api/v1/download_local_layer/?path=a.gpkg&exp=0&sig=def",
                    "skip_thumbnail": True,
                    "local_only": True,
                },
            ]
            res = gen.sync_tehsil_layers(
                "Rajasthan", "Bhilwara", "Mandalgarh", targets, upload_to_s3=False
            )
            self.assertEqual(len(res["built"]), 2)
            self.assertEqual(len(res["failed"]), 0)
            gen.geoserver._get.assert_not_called()

            # Verify items on disk have local URLs
            block_dir = gen.catalog_mgr._block_dir("rajasthan", "bhilwara", "mandalgarh")
            r_item_path = os.path.join(
                block_dir,
                "rajasthan_bhilwara_mandalgarh_terrain_raster",
                "rajasthan_bhilwara_mandalgarh_terrain_raster.json",
            )
            with open(r_item_path) as fh:
                r_item = json.load(fh)
            self.assertEqual(r_item["properties"]["corestack:asset_source"], "local")
            self.assertIn("/download_local_layer/", r_item["assets"]["data"]["href"])

            # Swap to GeoServer on activation (still 0 GeoServer calls!)
            swap = gen.swap_tehsil_urls_to_geoserver(
                "Rajasthan", "Bhilwara", "Mandalgarh", upload_to_s3=False
            )
            self.assertEqual(len(swap["swapped"]), 2)
            self.assertEqual(swap["already_geoserver"], 0)
            gen.geoserver._get.assert_not_called()

            with open(r_item_path) as fh:
                r_item_after = json.load(fh)
            self.assertEqual(
                r_item_after["properties"]["corestack:asset_source"], "geoserver"
            )
            self.assertIn("/terrain/wcs?", r_item_after["assets"]["data"]["href"])
            self.assertIn(
                "/download_local_layer/",
                r_item_after["assets"]["local_download"]["href"],
            )

            # Second swap is idempotent
            swap2 = gen.swap_tehsil_urls_to_geoserver(
                "Rajasthan", "Bhilwara", "Mandalgarh", upload_to_s3=False
            )
            self.assertEqual(len(swap2["swapped"]), 0)
            self.assertEqual(swap2["already_geoserver"], 2)


class LocalServingBaseLayerTests(SimpleTestCase):
    def test_extract_relative_path_allows_mws_and_admin_base_layers(self):
        self.assertEqual(
            extract_relative_layer_path(
                "/storage/data/base_layers/tehsil_mws/bihar/banka/banka/filtered_mws_banka_banka_uid.geojson"
            ),
            "base_layers/tehsil_mws/bihar/banka/banka/filtered_mws_banka_banka_uid.geojson",
        )
        self.assertEqual(
            extract_relative_layer_path(
                "/storage/data/base_layers/admin-boundary/output/bihar/banka/banka/banka_banka.geojson"
            ),
            "base_layers/admin-boundary/output/bihar/banka/banka/banka_banka.geojson",
        )
        self.assertIsNone(
            extract_relative_layer_path("/storage/data/base_layers/secret/file.tif")
        )


class S3CatalogRepairTests(SimpleTestCase):
    def test_parse_json_lenient_detects_trailing_garbage(self):
        corrupt = '{"type": "Collection", "id": "patamda", "links": []}\n  ]\n}'
        obj, was_corrupt = _parse_json_lenient(corrupt)
        self.assertTrue(was_corrupt)
        self.assertEqual(obj["id"], "patamda")

    def test_reconcile_parent_adds_missing_and_prunes_inactive(self):
        existing = {
            "type": "Collection",
            "id": "ranchi",
            "links": [
                {"rel": "child", "href": "./ormanjhi/collection.json", "title": "ormanjhi"},
                {"rel": "child", "href": "./inactive_block/collection.json", "title": "inactive_block"},
            ],
        }
        updated, added, pruned = _reconcile_parent_collection(
            existing,
            coll_id="ranchi",
            title="ranchi",
            description="desc",
            parent_href="../collection.json",
            parent_title="jharkhand",
            root_href="../../../catalog.json",
            child_entries=[
                ("ormanjhi", "./ormanjhi/collection.json", [85.0, 23.0, 85.5, 23.5]),
                ("kanke", "./kanke/collection.json", [85.1, 23.1, 85.6, 23.6]),
            ],
            keywords=["ranchi"],
            prune_inactive=True,
        )
        self.assertEqual(added, 1)
        self.assertEqual(pruned, 1)
        child_hrefs = [l["href"] for l in updated["links"] if l["rel"] == "child"]
        self.assertEqual(
            child_hrefs, ["./kanke/collection.json", "./ormanjhi/collection.json"]
        )

    def test_rebuild_block_collection_merges_item_bboxes(self):
        payload = rebuild_block_collection_payload(
            "jharkhand",
            "ranchi",
            "ormanjhi",
            [
                ("./item_b/item_b.json", [85.2, 23.2, 85.4, 23.5]),
                ("./item_a/item_a.json", [85.0, 23.1, 85.3, 23.4]),
            ],
        )
        self.assertEqual(payload["extent"]["spatial"]["bbox"], [[85.0, 23.1, 85.4, 23.5]])
        item_hrefs = [l["href"] for l in payload["links"] if l["rel"] == "item"]
        self.assertEqual(item_hrefs, ["./item_a/item_a.json", "./item_b/item_b.json"])


class ActivateBlockSyncApiStacSwapTests(SimpleTestCase):
    @patch("computing.tasks.swap_tehsil_stac_to_geoserver_task.apply_async")
    @patch("computing.pending_geoserver_sync._sync_boundaries")
    @patch("computing.pending_geoserver_sync.fetch_unsynced_layers", return_value=[])
    def test_skip_stac_false_queues_stac_swap_for_tehsil(
        self, _fetch, _boundaries, mock_swap_async
    ):
        from django.test import override_settings
        from rest_framework.test import APIRequestFactory

        from computing.api import sync_local_layers_to_geoserver

        mock_swap_async.return_value = SimpleNamespace(id="swap-task-1")
        factory = APIRequestFactory()

        with override_settings(PROD_BACKEND_API_KEY="test-key"):
            req = factory.post(
                "/api/v1/sync_local_layers_to_geoserver/",
                {
                    "state": "Rajasthan",
                    "district": "Bhilwara",
                    "block": "Mandalgarh",
                    "skip_stac": False,
                },
                format="json",
                HTTP_X_API_KEY="test-key",
            )
            resp = sync_local_layers_to_geoserver(req)

        self.assertEqual(resp.status_code, 200)
        self.assertIn("stac_swap", resp.data)
        self.assertEqual(resp.data["stac_swap"]["queued"], 1)
        self.assertEqual(resp.data["stac_swap"]["tehsils"][0]["task_id"], "swap-task-1")
        mock_swap_async.assert_called_once_with(
            kwargs={
                "state": "Rajasthan",
                "district": "Bhilwara",
                "block": "Mandalgarh",
                "keep_local_alternate": True,
            },
            queue="geoserver",
        )

    @patch("computing.tasks.swap_tehsil_stac_to_geoserver_task.apply_async")
    @patch("computing.pending_geoserver_sync._sync_boundaries")
    @patch("computing.pending_geoserver_sync.fetch_unsynced_layers", return_value=[])
    def test_dry_run_previews_stac_swap_without_queuing(
        self, _fetch, _boundaries, mock_swap_async
    ):
        from django.test import override_settings
        from rest_framework.test import APIRequestFactory

        from computing.api import sync_local_layers_to_geoserver

        factory = APIRequestFactory()
        with override_settings(PROD_BACKEND_API_KEY="test-key"):
            req = factory.post(
                "/api/v1/sync_local_layers_to_geoserver/",
                {
                    "state": "Rajasthan",
                    "district": "Bhilwara",
                    "block": "Mandalgarh",
                    "skip_stac": False,
                    "dry_run": True,
                },
                format="json",
                HTTP_X_API_KEY="test-key",
            )
            resp = sync_local_layers_to_geoserver(req)

        self.assertEqual(resp.status_code, 200)
        self.assertEqual(resp.data["stac_swap"]["queued"], 1)
        self.assertNotIn("task_id", resp.data["stac_swap"]["tehsils"][0])
        mock_swap_async.assert_not_called()

    @patch("computing.tasks.swap_tehsil_stac_to_geoserver_task.apply_async")
    @patch("computing.pending_geoserver_sync._sync_boundaries")
    @patch("computing.pending_geoserver_sync.fetch_unsynced_layers", return_value=[])
    def test_default_skip_stac_true_does_not_queue_swap(
        self, _fetch, _boundaries, mock_swap_async
    ):
        from django.test import override_settings
        from rest_framework.test import APIRequestFactory

        from computing.api import sync_local_layers_to_geoserver

        factory = APIRequestFactory()
        with override_settings(PROD_BACKEND_API_KEY="test-key"):
            req = factory.post(
                "/api/v1/sync_local_layers_to_geoserver/",
                {
                    "state": "Rajasthan",
                    "district": "Bhilwara",
                    "block": "Mandalgarh",
                },
                format="json",
                HTTP_X_API_KEY="test-key",
            )
            resp = sync_local_layers_to_geoserver(req)

        self.assertEqual(resp.status_code, 200)
        self.assertNotIn("stac_swap", resp.data)
        mock_swap_async.assert_not_called()


class LocalThumbnailAndBatchWriterTests(SimpleTestCase):
    def test_local_thumbnail_renderer_creates_compact_raster_and_vector_pngs(self):
        from PIL import Image

        from computing.STAC_specs.stac_collection import LocalThumbnailRenderer

        with tempfile.TemporaryDirectory() as tmp:
            tif_path = os.path.join(tmp, "r.tif")
            _create_sample_tif(tif_path)
            r_png = os.path.join(tmp, "r.png")
            ok_r = LocalThumbnailRenderer.render_raster_thumbnail(
                tif_path,
                r_png,
                style_classes=[{"value": 1, "color": "#2e7d32", "label": "Forest"}],
            )
            self.assertTrue(ok_r)
            self.assertTrue(os.path.isfile(r_png))
            self.assertLess(os.path.getsize(r_png), 15_000)
            with Image.open(r_png) as im:
                self.assertEqual(im.format, "PNG")

            gj_path = os.path.join(tmp, "v.geojson")
            with open(gj_path, "w") as fh:
                json.dump(
                    {
                        "type": "FeatureCollection",
                        "features": [
                            {
                                "type": "Feature",
                                "properties": {"id": 1},
                                "geometry": {
                                    "type": "Polygon",
                                    "coordinates": [
                                        [
                                            [75.0, 25.0],
                                            [75.5, 25.0],
                                            [75.5, 25.4],
                                            [75.0, 25.4],
                                            [75.0, 25.0],
                                        ]
                                    ],
                                },
                            }
                        ],
                    },
                    fh,
                )
            v_png = os.path.join(tmp, "v.png")
            ok_v = LocalThumbnailRenderer.render_vector_thumbnail(gj_path, v_png)
            self.assertTrue(ok_v)
            self.assertTrue(os.path.isfile(v_png))
            self.assertLess(os.path.getsize(v_png), 15_000)
            with Image.open(v_png) as im:
                self.assertEqual(im.format, "PNG")

    @patch("computing.STAC_specs.stac_collection._mark_layer_stac_generated")
    def test_batch_write_and_reconcile_parents_with_local_thumbnail_and_no_db_mark(
        self, mock_mark
    ):
        with tempfile.TemporaryDirectory() as tmp:
            tif_path = os.path.join(tmp, "r.tif")
            _create_sample_tif(tif_path)

            cfg = STACConfig(
                geoserver_base_url="https://gs.example.org/geoserver",
                local_data_dir=tmp,
                stac_files_dir=os.path.join(tmp, "catalog"),
                thumbnail_dir=os.path.join(tmp, "thumbs"),
                style_file_dir=os.path.join(tmp, "styles"),
            )
            # Pre-seed root catalog with PanIndiaCatalogs to ensure reconcile preserves it
            os.makedirs(cfg.stac_files_dir, exist_ok=True)
            with open(os.path.join(cfg.stac_files_dir, "catalog.json"), "w") as fh:
                json.dump(
                    {
                        "type": "Catalog",
                        "id": "corestack_STAC",
                        "stac_version": "1.1.0",
                        "description": "root",
                        "links": [
                            {"rel": "child", "href": "./PanIndiaCatalogs/collection.json", "title": "Pan India"}
                        ],
                    },
                    fh,
                )

            gen = STACCollectionGenerator(config=cfg)
            gen.geoserver._get = MagicMock(side_effect=AssertionError("GeoServer hit!"))
            gen.metadata.get_layer_description = MagicMock(return_value="desc")
            gen.metadata.get_layer_mapping = MagicMock(
                return_value={
                    "workspace": "terrain",
                    "layer_name": "bhilwara_mandalgarh_terrain_raster",
                    "style_file_url": "",
                    "display_name": "Terrain",
                    "ee_layer_name": "terrain_raster",
                    "gsd": 30.0,
                    "theme": "terrain",
                }
            )

            res = gen.sync_tehsil_layers(
                "Rajasthan",
                "Bhilwara",
                "Mandalgarh",
                [
                    {
                        "layer_type": "raster",
                        "layer_name": "terrain_raster",
                        "layer_ids": [101],
                        "local_path": tif_path,
                        "local_download_url": "https://local.example/api/v1/download_local_layer/?path=r.tif&exp=0&sig=abc",
                        "local_thumbnail": True,
                        "local_only": True,
                    }
                ],
                upload_to_s3=False,
                batch_write=True,
                update_parents=False,
                mark_db=False,
            )
            self.assertEqual(len(res["built"]), 1)
            self.assertIsNotNone(res["bbox"])
            mock_mark.assert_not_called()
            gen.geoserver._get.assert_not_called()

            # Reconcile parent collections once
            gen.catalog_mgr.reconcile_parents(
                [(res["state_slug"], res["district_slug"], res["block_slug"], res["bbox"])]
            )
            with open(os.path.join(cfg.stac_files_dir, "catalog.json")) as fh:
                root = json.load(fh)
            child_hrefs = {l["href"] for l in root["links"] if l["rel"] == "child"}
            self.assertIn("./PanIndiaCatalogs/collection.json", child_hrefs)
            self.assertIn("./tehsil_wise/catalog.json", child_hrefs)

            # Verify local thumbnail PNG was generated and linked
            thumb_file = os.path.join(
                cfg.thumbnail_dir, "rajasthan_bhilwara_mandalgarh_terrain_raster.png"
            )
            self.assertTrue(os.path.isfile(thumb_file))
            item_json = os.path.join(
                gen.catalog_mgr._block_dir("rajasthan", "bhilwara", "mandalgarh"),
                "rajasthan_bhilwara_mandalgarh_terrain_raster",
                "rajasthan_bhilwara_mandalgarh_terrain_raster.json",
            )
            with open(item_json) as fh:
                item_dict = json.load(fh)
            self.assertIn("thumbnail", item_dict["assets"])

    def test_for_local_pan_india_uses_clean_data_dir_paths_and_maps_s3_prefixes(self):
        from computing import config_loader
        from computing.STAC_specs.stac_collection import S3Syncer

        cfg = STACConfig.for_local_pan_india()
        expected_base = os.path.join(str(config_loader.DATA_DIR), "STAC_specs", "pan_india")
        self.assertEqual(cfg.local_data_dir, expected_base)
        self.assertEqual(cfg.stac_files_dir, os.path.join(expected_base, "catalog"))
        self.assertEqual(cfg.thumbnail_dir, os.path.join(expected_base, "thumbnails"))
        self.assertNotIn("merged_collection", cfg.stac_files_dir)
        self.assertNotIn("merged_collection", cfg.thumbnail_dir)

        # S3Syncer maps clean local dirs back to prod S3 prefixes
        syncer = S3Syncer(
            "k",
            "s",
            cfg.local_data_dir,
            path_prefix_map=[
                (cfg.stac_files_dir, cfg.s3_catalog_prefix),
                (cfg.thumbnail_dir, cfg.s3_thumbnail_prefix),
            ],
        )
        self.assertEqual(
            syncer._s3_relpath(os.path.join(cfg.stac_files_dir, "tehsil_wise", "catalog.json")),
            "CorestackCatalogs_merged_collection/tehsil_wise/catalog.json",
        )
        self.assertEqual(
            syncer._s3_relpath(os.path.join(cfg.thumbnail_dir, "bihar_banka_banka_terrain.png")),
            "STAC_output_merged_collection/bihar_banka_banka_terrain.png",
        )

        # Custom output_dir override also works
        with tempfile.TemporaryDirectory() as tmp:
            custom_cfg = STACConfig.for_local_pan_india(output_dir=os.path.join(tmp, "custom_stac"))
            self.assertEqual(custom_cfg.stac_files_dir, os.path.join(tmp, "custom_stac", "catalog"))
            self.assertEqual(custom_cfg.thumbnail_dir, os.path.join(tmp, "custom_stac", "thumbnails"))


class PanIndiaDiskDiscoveryTests(SimpleTestCase):
    def _touch(self, root: str, rel: str) -> str:
        path = os.path.join(root, rel)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "wb") as fh:
            fh.write(b"x")
        return path

    def test_plan_from_disk_discovers_all_patterns_and_signs_inactive_urls(self):
        from urllib.parse import parse_qs, urlparse
        from computing.pan_india_stac import plan_pan_india_stac_from_disk
        from public_api.local_layer_serving import verify_local_layer_signature
        from utilities.geoserver_sync_gate import _key as _tehsil_key

        with tempfile.TemporaryDirectory() as tmp:
            # Tehsil 1: active (bihar/banka/banka)
            b_rel = "layers/bihar/banka/banka"
            self._touch(tmp, f"{b_rel}/lulc/lulc_v4_local/banka_banka_2017-07-01_2018-06-30_LULCmap_10m.tif")
            self._touch(tmp, f"{b_rel}/lulc/lulc_v4_local/banka_banka_2025-07-01_2026-06-30_LULCmap_10m.tif")
            self._touch(tmp, f"{b_rel}/soil_health/banka_banka_soil_health_raster_OC.tif")
            self._touch(tmp, f"{b_rel}/soil_health/banka_banka_soil_health_raster_OC_OLM.tif")
            self._touch(tmp, f"{b_rel}/soil_health/banka_banka_soil_health_vector.gpkg")
            self._touch(tmp, f"{b_rel}/SOGE_vector/soge_vector_banka_banka_2017.gpkg")
            self._touch(tmp, f"{b_rel}/SOGE_vector/soge_vector_banka_banka_2025.gpkg")
            self._touch(tmp, f"{b_rel}/cropping_intensity/banka_banka_intensity.gpkg")
            self._touch(tmp, f"{b_rel}/cropping_intensity/banka_banka_intensity_ZOI.gpkg")
            self._touch(tmp, f"{b_rel}/facilities/facilities_banka_banka.gpkg")
            self._touch(tmp, f"{b_rel}/facilities/facilities_banka_banka.facility_points.gpkg")
            self._touch(tmp, f"{b_rel}/tree_health/ccd_raster_banka_banka_2017.tif")
            self._touch(tmp, f"{b_rel}/tree_health/ccd_raster_banka_banka_2023.tif")
            self._touch(tmp, "base_layers/admin-boundary/output/bihar/banka/banka/banka_banka.geojson")

            # Tehsil 2: inactive (rajasthan/bhilwara/mandalgarh)
            r_rel = "layers/rajasthan/bhilwara/mandalgarh"
            self._touch(tmp, f"{r_rel}/terrain/fabdem_local/bhilwara_mandalgarh_terrain_raster.tif")
            self._touch(tmp, f"{r_rel}/nrega_assets/bhilwara_mandalgarh.gpkg")
            self._touch(tmp, f"{r_rel}/nrega_assets/nrega_bhilwara_mandalgarh.gpkg")
            self._touch(
                tmp,
                "base_layers/admin-boundary/output/rajasthan/bhilwara/mandalgarh/bhilwara_mandalgarh.geojson",
            )

            active_keys = frozenset({_tehsil_key("Bihar", "Banka", "Banka")})
            with override_settings(
                LOCAL_LAYER_DOWNLOAD_BASE_URL="https://local.example",
                LOCAL_LAYER_SIGNING_SECRET="test-secret-123",
                LOCAL_LAYER_URL_TTL_SECONDS=3600,
            ):
                plan = plan_pan_india_stac_from_disk(
                    mode="auto",
                    active_keys=active_keys,
                    local_thumbnails=True,
                    data_dir=tmp,
                )

            self.assertEqual(plan["source"], "disk")
            self.assertEqual(plan["tehsils_found"], 2)
            self.assertEqual(plan["skipped"], [])
            by_block = {tp["block"]: tp for tp in plan["tehsil_plans"]}

            # Active tehsil: GeoServer asset source, local_only=True, no local_download_url
            banka = by_block["banka"]
            self.assertEqual(banka["asset_source"], "geoserver")
            names_years = [(t["layer_name"], t["start_year"]) for t in banka["targets"]]
            self.assertIn(("land_use_land_cover_raster", "2017"), names_years)
            self.assertIn(("land_use_land_cover_raster", "2025"), names_years)
            self.assertIn(("tree_canopy_cover_density_raster", "2017"), names_years)
            self.assertIn(("tree_canopy_cover_density_raster", "2023"), names_years)
            self.assertIn(("soil_health_raster_OC", ""), names_years)
            self.assertIn(("soil_health_raster_OC_OLM", ""), names_years)
            self.assertIn(("soil_health_vector", ""), names_years)
            self.assertIn(("admin_boundaries_vector", ""), names_years)

            by_name = {t["layer_name"]: t for t in banka["targets"] if not t["start_year"]}
            # Latest SOGE year picked
            self.assertTrue(by_name["stage_of_groundwater_extraction_vector"]["local_path"].endswith("_2025.gpkg"))
            # ZOI excluded from cropping_intensity; facility_points excluded from facilities
            self.assertTrue(by_name["cropping_intensity_vector"]["local_path"].endswith("_intensity.gpkg"))
            self.assertTrue(by_name["facilities_proximity_vector"]["local_path"].endswith("facilities_banka_banka.gpkg"))
            for t in banka["targets"]:
                self.assertIsNone(t["local_download_url"])
                self.assertTrue(t["local_only"])
                self.assertTrue(t["local_thumbnail"])
                self.assertTrue(t["skip_thumbnail"])

            # Inactive tehsil: signed permanent (exp=0) local URLs, including admin_boundaries_vector
            mandal = by_block["mandalgarh"]
            self.assertEqual(mandal["asset_source"], "local")
            mandal_by_name = {t["layer_name"]: t for t in mandal["targets"]}
            self.assertTrue(mandal_by_name["nrega_vector"]["local_path"].endswith("nrega_bhilwara_mandalgarh.gpkg"))
            for layer_name in ("terrain_raster", "nrega_vector", "admin_boundaries_vector"):
                url = mandal_by_name[layer_name]["local_download_url"]
                self.assertIsNotNone(url)
                qs = {k: v[0] for k, v in parse_qs(urlparse(url).query).items()}
                self.assertEqual(qs["exp"], "0")
                ok, err = verify_local_layer_signature(qs, "test-secret-123")
                self.assertTrue(ok, f"{layer_name} signature invalid: {err}")

            # --layer-type filtering by group or exact STAC layer name
            with override_settings(
                LOCAL_LAYER_DOWNLOAD_BASE_URL="https://local.example",
                LOCAL_LAYER_SIGNING_SECRET="test-secret-123",
            ):
                soil_plan = plan_pan_india_stac_from_disk(
                    mode="auto",
                    layer_type="soil_health",
                    active_keys=active_keys,
                    data_dir=tmp,
                )
            self.assertEqual(soil_plan["tehsils_found"], 1)
            soil_names = {t["layer_name"] for t in soil_plan["tehsil_plans"][0]["targets"]}
            self.assertEqual(
                soil_names,
                {"soil_health_vector", "soil_health_raster_OC", "soil_health_raster_OC_OLM"},
            )

    def test_metadata_provider_caches_csv_in_memory(self):
        import pandas as pd
        from computing.STAC_specs.stac_collection import MetadataProvider

        with tempfile.TemporaryDirectory() as tmp:
            csv_path = os.path.join(tmp, "layer_mapping.csv")
            pd.DataFrame([{"layer_name": "terrain_raster"}]).to_csv(csv_path, index=False)
            cfg = STACConfig.for_local_pan_india(output_dir=tmp)
            provider = MetadataProvider(cfg)

            with patch("computing.STAC_specs.stac_collection.pd.read_csv", wraps=pd.read_csv) as spy:
                df1 = provider._read_or_fetch_csv(csv_path, "https://unused.example/x.csv")
                df2 = provider._read_or_fetch_csv(csv_path, "https://unused.example/x.csv")
            self.assertEqual(len(df1), 1)
            self.assertIs(df1, df2)
            self.assertEqual(spy.call_count, 1)




