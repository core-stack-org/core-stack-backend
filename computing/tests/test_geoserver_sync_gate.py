from types import SimpleNamespace
from unittest.mock import patch

from django.test import SimpleTestCase, override_settings

from computing import celery_task_logging
from computing.local_compute_helper import queue_local_raster_for_geoserver
from utilities import geoserver_sync_gate as gate

LOCATION = ("Maharashtra", "Pune", "Mulshi Paud")
ACTIVE = frozenset({gate._key(*LOCATION)})


def raster_call():
    return queue_local_raster_for_geoserver(
        file_path="/tmp/layer.tif", layer_name="layer", workspace="ws", layer_id=1
    )


@patch("utilities.geoserver_sync_gate.fetch_active_tehsil_keys", return_value=ACTIVE)
@patch("computing.tasks.publish_local_layer.apply_async")
class GateTests(SimpleTestCase):
    def test_requested_and_active_pushes(self, apply_async, _active):
        apply_async.return_value.id = "t"
        with gate.geoserver_sync_context(True, *LOCATION):
            response = raster_call()
        self.assertTrue(response["queued"])
        apply_async.assert_called_once()

    def test_requested_but_inactive_stays_local(self, apply_async, _active):
        with gate.geoserver_sync_context(True, "Maharashtra", "Pune", "Other"):
            response = raster_call()
        self.assertTrue(response["skipped"])
        self.assertEqual(response["status_code"], 202)
        apply_async.assert_not_called()

    def test_not_requested_stays_local_even_if_active(self, apply_async, _active):
        with gate.geoserver_sync_context(False, *LOCATION):
            response = raster_call()
        self.assertTrue(response["skipped"])
        apply_async.assert_not_called()

    def test_no_context_is_unchanged(self, apply_async, _active):
        apply_async.return_value.id = "t"
        response = raster_call()
        self.assertTrue(response["queued"])

    def test_inactive_when_active_lookup_fails(self, apply_async, active):
        active.side_effect = RuntimeError("prod down")
        self.assertFalse(gate.is_tehsil_active(*LOCATION))


class ParseBoolTests(SimpleTestCase):
    def test_values(self):
        self.assertTrue(gate.parse_bool("true"))
        self.assertTrue(gate.parse_bool("1"))
        self.assertFalse(gate.parse_bool(None))
        self.assertFalse(gate.parse_bool("false"))


class CeleryPropagationTests(SimpleTestCase):
    def test_context_round_trips_through_headers(self):
        headers = {}
        with gate.geoserver_sync_context(False, *LOCATION):
            celery_task_logging.propagate_geoserver_sync_gate(headers=headers)
        self.assertIn(gate.CELERY_HEADER, headers)
        self.assertIsNone(gate.get_context())

        task = SimpleNamespace(
            request=SimpleNamespace(**{gate.CELERY_HEADER: headers[gate.CELERY_HEADER]})
        )
        celery_task_logging.restore_geoserver_sync_gate(task_id="1", task=task)
        self.assertTrue(gate.should_skip_sync())
        celery_task_logging.clear_geoserver_sync_gate(task_id="1")
        self.assertIsNone(gate.get_context())

    def test_no_header_without_context(self):
        headers = {}
        celery_task_logging.propagate_geoserver_sync_gate(headers=headers)
        self.assertEqual(headers, {})


class ActiveSourceTests(SimpleTestCase):
    @override_settings(PROD_BACKEND_URL="https://prod.example")
    @patch("computing.bulk_layer_generation.get_active_locations_from_api")
    def test_uses_prod_api_when_configured(self, api):
        from computing.bulk_layer_generation import Location

        api.return_value = [Location(*LOCATION)]
        gate._active_cache["fetched_at"] = 0.0
        self.assertTrue(gate.is_tehsil_active("maharashtra", "pune", "mulshi-paud"))
        self.assertFalse(gate.is_tehsil_active("maharashtra", "pune", "nowhere"))
        api.assert_called_once()


class PublishArgsTests(SimpleTestCase):
    def test_vector_path_with_extension_is_split(self):
        import tempfile, os
        from computing.pending_geoserver_sync import _publish_args

        with tempfile.TemporaryDirectory() as tmp:
            gpkg = os.path.join(tmp, "layer.gpkg")
            open(gpkg, "w").close()
            args = _publish_args(
                {"path": gpkg, "workspace": "ws", "layer_name": "layer",
                 "layer_type": "vector", "layer_id": 7}
            )
        self.assertEqual(args["path"], gpkg[:-5])
        self.assertEqual(args["file_type"], "gpkg")
        self.assertEqual(args["layer_id"], 7)

    def test_gee_asset_or_missing_file_is_unusable(self):
        from computing.pending_geoserver_sync import _publish_args

        base = {"workspace": "ws", "layer_name": "layer", "layer_type": "raster"}
        self.assertIsNone(_publish_args({**base, "path": "projects/ee/asset"}))
        self.assertIsNone(_publish_args({**base, "path": "/nonexistent/x.tif"}))


class BoundaryGateTests(SimpleTestCase):
    @patch("computing.local_compute_helper.sync_tehsil_boundaries_to_geoserver")
    @patch("computing.local_compute_helper.ensure_tehsil_watershed")
    @patch("computing.local_compute_helper._resolve_local_admin_boundary_file")
    def test_boundaries_stay_local_when_gate_closed(self, _admin, _mws, sync):
        from computing.local_compute_helper import prepare_local_tehsil_boundaries

        with gate.geoserver_sync_context(False, *LOCATION):
            result = prepare_local_tehsil_boundaries(*LOCATION)
        self.assertEqual(result, {"skipped": True})
        sync.assert_not_called()

    @patch("computing.local_compute_helper.sync_tehsil_boundaries_to_geoserver")
    @patch("computing.local_compute_helper.ensure_tehsil_watershed")
    @patch("computing.local_compute_helper._resolve_local_admin_boundary_file")
    def test_boundaries_pushed_without_gate(self, _admin, _mws, sync):
        from computing.local_compute_helper import prepare_local_tehsil_boundaries

        prepare_local_tehsil_boundaries(*LOCATION)
        sync.assert_called_once()


class SkipExistingTests(SimpleTestCase):
    TASK = SimpleNamespace(name="computing.lulc.lulc_v3_local.clip_lulc_v3")

    @patch("computing.bulk_layer_generation.datasets_exist_locally", return_value=True)
    def test_existing_layer_is_skipped_by_default(self, _exists):
        from utilities.skip_existing import maybe_skip, skip_existing_context

        with skip_existing_context(True, *LOCATION) as ctx:
            self.assertTrue(maybe_skip(self.TASK).skipped)
        self.assertEqual(ctx["skipped"], [self.TASK.name])

    @patch("computing.bulk_layer_generation.datasets_exist_locally", return_value=True)
    def test_regenerate_all_runs_the_task(self, _exists):
        from utilities.skip_existing import maybe_skip, skip_existing_context

        with skip_existing_context(False, *LOCATION):
            self.assertIsNone(maybe_skip(self.TASK))

    @patch("computing.bulk_layer_generation.datasets_exist_locally", return_value=True)
    def test_unmapped_task_and_missing_tehsil_always_run(self, _exists):
        from utilities.skip_existing import maybe_skip, skip_existing_context

        with skip_existing_context(True, *LOCATION):
            self.assertIsNone(maybe_skip(SimpleNamespace(name="some.gee.task")))
        with skip_existing_context(True, "Maharashtra", None, None):
            self.assertIsNone(maybe_skip(self.TASK))

    @patch("computing.bulk_layer_generation.datasets_exist_locally", return_value=False)
    def test_missing_layer_runs(self, _exists):
        from utilities.skip_existing import maybe_skip, skip_existing_context

        with skip_existing_context(True, *LOCATION):
            self.assertIsNone(maybe_skip(self.TASK))


class HydrologySyncFilterTests(SimpleTestCase):
    def test_fortnightly_and_annual_filters_split_by_layer_prefix(self):
        from computing.bulk_layer_generation import get_layer_sync_filter

        self.assertEqual(
            get_layer_sync_filter("hydrology_fortnightly"),
            (("Hydrology",), "deltaG_fortnight_"),
        )
        self.assertEqual(
            get_layer_sync_filter("hydrology_annual"),
            (("Hydrology",), "deltaG_well_depth_"),
        )

    def test_queryset_applies_dataset_and_prefix(self):
        from computing.pending_geoserver_sync import unsynced_local_layers_queryset

        sql = str(
            unsynced_local_layers_queryset(layer_type="hydrology_annual", force=True).query
        )
        self.assertIn("LIKE deltaG", sql)  # underscores are escaped in the SQL
        self.assertIn("well", sql)
        self.assertIn("Hydrology", sql)

    def test_unmapped_function_pipeline_raises_value_error(self):
        from computing.bulk_layer_generation import get_regeneration_dataset_names

        with self.assertRaises(ValueError):
            get_regeneration_dataset_names("hydrology_annual")


class GeeAndSyncFilterTests(SimpleTestCase):
    def test_all_local_and_gee_pipelines_have_sync_filters(self):
        from computing.bulk_layer_generation import get_layer_sync_filter, pipeline_names

        for compute in ("local", "gee"):
            for name in pipeline_names(compute):
                datasets, _prefix = get_layer_sync_filter(name)
                self.assertTrue(datasets, f"{compute}:{name}")

    def test_gee_pipeline_sync_filters(self):
        from computing.bulk_layer_generation import get_layer_sync_filter

        self.assertEqual(
            get_layer_sync_filter("ndvi_timeseries"),
            (("NDVI Timeseries",), None),
        )
        self.assertEqual(
            get_layer_sync_filter("generate_ndvi_timeseries"),
            (("NDVI Timeseries",), None),
        )
        self.assertEqual(
            get_layer_sync_filter("generate_clart"),
            (("CLART",), None),
        )
        self.assertEqual(
            get_layer_sync_filter("crop_grid"),
            (("Crop GridXlulc",), None),
        )
        self.assertEqual(
            get_layer_sync_filter("mws_layer"),
            (("MWS",), None),
        )
        self.assertEqual(
            get_layer_sync_filter("generate_tehsil_shape_file_data"),
            (("Admin Boundary",), None),
        )
        self.assertEqual(
            get_layer_sync_filter("calculate_drought"),
            (("Drought",), None),
        )
        self.assertEqual(
            get_layer_sync_filter("generate_hydrology"),
            (("Hydrology",), None),
        )

    def test_unknown_pipeline_raises_value_error(self):
        from computing.bulk_layer_generation import get_layer_sync_filter

        with self.assertRaises(ValueError):
            get_layer_sync_filter("not_a_real_pipeline")

    def test_unsynced_querysets_accept_gee_only_layer_type(self):
        from computing.pending_geoserver_sync import (
            unsynced_gee_layers_queryset,
            unsynced_local_layers_queryset,
        )

        for queryset_fn in (unsynced_local_layers_queryset, unsynced_gee_layers_queryset):
            sql = str(queryset_fn(layer_type="ndvi_timeseries", force=True).query)
            self.assertIn("NDVI Timeseries", sql)

    @patch("computing.bulk_layer_generation.datasets_exist_locally", return_value=True)
    def test_gee_tasks_still_not_skipped_by_local_skip_existing(self, _exists):
        from utilities.skip_existing import maybe_skip, skip_existing_context

        task = SimpleNamespace(name="computing.misc.ndvi_time_series.ndvi_timeseries")
        with skip_existing_context(True, *LOCATION):
            self.assertIsNone(maybe_skip(task))

    @override_settings(PROD_BACKEND_URL="https://prod.example", PROD_BACKEND_API_KEY="k")
    @patch("computing.pending_geoserver_sync.requests.get")
    def test_fetch_unsynced_layers_surfaces_prod_400_error(self, mock_get):
        from computing.pending_geoserver_sync import fetch_unsynced_layers

        mock_get.return_value = SimpleNamespace(
            status_code=400,
            json=lambda: {"error": "Unknown pipeline 'bad'."},
            raise_for_status=lambda: (_ for _ in ()).throw(AssertionError("should raise ValueError first")),
        )
        with self.assertRaisesMessage(ValueError, "Unknown pipeline 'bad'."):
            fetch_unsynced_layers(layer_type="bad")


class LeakPreventionTests(SimpleTestCase):
    @patch("utilities.geoserver_utils.Geoserver")
    def test_terrain_clusters_push_respects_closed_gate(self, mock_gs):
        from computing.terrain_descriptor.terrain_clusters_local import (
            _push_vector_to_geoserver,
        )

        with gate.geoserver_sync_context(False, *LOCATION):
            result = _push_vector_to_geoserver(
                gdf=None, layer_name="pune_mulshi_paud_cluster", local_path="/tmp/x.gpkg"
            )
        self.assertTrue(result["skipped"])
        mock_gs.assert_not_called()

    @patch("computing.local_compute_helper._push_to_geoserver_targets")
    def test_direct_local_push_and_boundary_sync_respect_closed_gate(self, mock_push):
        from computing.local_compute_helper import (
            push_local_raster_to_geoserver,
            push_local_vector_to_geoserver,
            sync_tehsil_boundaries_to_geoserver,
        )

        with gate.geoserver_sync_context(False, *LOCATION):
            r_vec = push_local_vector_to_geoserver("/tmp/a", "a", "ws")
            r_ras = push_local_raster_to_geoserver("/tmp/a.tif", "a", "ws")
            r_bnd = sync_tehsil_boundaries_to_geoserver(*LOCATION)
        self.assertTrue(r_vec["skipped"])
        self.assertTrue(r_ras["skipped"])
        self.assertTrue(r_bnd["skipped"])
        mock_push.assert_not_called()

    @patch("computing.STAC_specs.stac_collection.generate_stac_collection_task.apply_async")
    @patch("computing.signals.stac_task_kwargs_for_layer")
    def test_stac_signal_skips_inactive_tehsil(self, mock_kwargs, mock_apply_async):
        from computing.signals import trigger_stac_on_geoserver_sync

        mock_kwargs.return_value = {
            "layer_type": "vector",
            "state": "Bihar",
            "district": "Banka",
            "block": "Banka",
            "layer_name": "terrain_vector",
            "start_year": "",
            "end_year": "",
            "upload_to_s3": False,
            "overwrite_metadata": False,
            "layer_id": 42,
        }

        inactive_layer = SimpleNamespace(
            id=42,
            is_sync_to_geoserver=True,
            is_stac_specs_generated=False,
            state=SimpleNamespace(active_status=True),
            district=SimpleNamespace(active_status=True),
            block=SimpleNamespace(active_status=False),
        )
        with override_settings(STAC_AUTO_TRIGGER_ON_SYNC=True):
            trigger_stac_on_geoserver_sync(
                None, inactive_layer, created=False, update_fields=["is_sync_to_geoserver"]
            )
            mock_apply_async.assert_not_called()

            inactive_layer.block.active_status = True
            trigger_stac_on_geoserver_sync(
                None, inactive_layer, created=False, update_fields=["is_sync_to_geoserver"]
            )
            mock_apply_async.assert_called_once()

