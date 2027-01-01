"""The AOI steps on small synthetic layers, run the way aoi-worker runs them."""

import io
import json
from unittest import mock

import geopandas as gpd
import numpy as np
import pandas as pd
import rasterio
from rasterio.transform import from_origin
from django.test import TestCase, override_settings
from django.utils import timezone

from aoi import orchestration
from aoi.auth import user_for_google_identity
from aoi import executor
from aoi.executor import LocalRunner, execute_step, fail_unfinished
from aoi.geometry import check_aoi, geometry_from_geojson, write_aoi_geojson
from aoi.models import Aoi, AoiFile, AoiRun, AoiStep
from aoi.steps import clip
from aoi.tests.helpers import TempDataMixin, square


def make_aoi(owner, geojson=None, **fields) -> Aoi:
    checked = check_aoi(geometry_from_geojson(geojson or square()))
    aoi = Aoi.objects.create(
        owner=owner, name=fields.pop("name", "Test AOI"), fingerprint=checked.fingerprint,
        area_sqkm=checked.area_sqkm, bbox=checked.bbox, n_parts=checked.n_parts,
        n_vertices=checked.n_vertices, **fields,
    )
    write_aoi_geojson(checked, aoi.geometry_path, {"aoi_uid": aoi.uid})
    return aoi


class StepTests(TempDataMixin, TestCase):
    def setUp(self):
        super().setUp()
        self.write_layers()
        self.user = user_for_google_identity("sub-1", "owner@example.org")
        self.aoi = make_aoi(self.user)

    def run_all(self, datasets, **years):
        run = orchestration.start_run(self.aoi, datasets, **years)
        results = {d: execute_step(run.uid, d) for d in run.steps.values_list("dataset", flat=True)}
        run.refresh_from_db()
        self.aoi.refresh_from_db()
        return run, results

    def step(self, run, dataset) -> AoiStep:
        return run.steps.get(dataset=dataset)

    def test_full_run(self):
        run, results = self.run_all(["cat_raster", "dem_raster", "rivers", "missing_layer"])
        folder = self.aoi.folder

        # Overlap: two villages split the AOI; one watershed covers half of it.
        details = self.aoi.details
        self.assertEqual(details["villages"]["count"], 2)
        self.assertAlmostEqual(details["villages"]["covered_share"], 1.0, places=3)
        self.assertEqual({row["district"] for row in details["admin"]}, {"New Delhi"})
        self.assertEqual(details["watersheds"]["count"], 1)
        self.assertAlmostEqual(details["watersheds"]["covered_share"], 0.5, places=2)
        villages = pd.read_parquet(folder / "tables" / "villages.parquet")
        self.assertEqual(sorted(villages.village_name), ["East", "West"])
        self.assertAlmostEqual(villages.share_of_aoi.sum(), 1.0, places=3)

        # Categorical raster: a COG, and class areas that add up to the AOI.
        cat = self.step(run, "cat_raster")
        self.assertEqual(cat.state, AoiStep.State.SUCCESS)
        self.assertIn("cat_2021", cat.message)  # the 2021 file is not on disk
        with rasterio.open(folder / "rasters" / "cat_2020.tif") as src:
            self.assertEqual(src.tags(ns="IMAGE_STRUCTURE").get("LAYOUT"), "COG")
            self.assertLessEqual(max(src.width, src.height), 11)
        classes = pd.read_parquet(folder / "tables" / "cat_2020_class_areas.parquet")
        self.assertEqual(dict(zip(classes["class"], classes["pixels"])), {1: 50, 2: 50})
        self.assertAlmostEqual(classes.area_ha.sum(), self.aoi.area_sqkm * 100, delta=0.01)

        # Continuous raster: stats.
        dem = self.step(run, "dem_raster").result["summary"]["outputs"][0]
        self.assertEqual(dem["pixels"], 100)

        # Vector: only the river through the AOI, cut at its edges; GeoPackage's
        # reserved fid column is renamed.
        rivers = gpd.read_file(folder / "vectors" / "rivers.gpkg")
        self.assertEqual(list(rivers["name"]), ["through"])
        self.assertIn("source_fid", rivers.columns)
        self.assertLessEqual(rivers.total_bounds[2], 77.21 + 1e-9)
        self.assertGreater(self.step(run, "rivers").result["summary"]["outputs"][0]["length_km"], 0.9)

        # A dataset with no input file fails; the run is partial, not failed.
        self.assertEqual(self.step(run, "missing_layer").state, AoiStep.State.FAILED)
        self.assertEqual(run.state, AoiRun.State.PARTIAL)
        self.assertEqual(self.aoi.status, Aoi.Status.PARTIAL)

        # Manifest, summary and STAC items.
        manifest = json.loads((folder / "manifest.json").read_text())
        paths = {f["path"] for f in manifest["files"]}
        self.assertIn("rasters/cat_2020.tif", paths)
        self.assertIn("outputs/aoi_data.json", paths)
        self.assertTrue(all(len(f["sha256"]) == 64 for f in manifest["files"]))
        for aoi_file in AoiFile.objects.filter(aoi=self.aoi):
            item = json.loads((folder / "stac" / f"{aoi_file.stac_item_id}.json").read_text())
            self.assertEqual(item["assets"]["data"]["href"], aoi_file.path)
        summary = json.loads((folder / "outputs" / "aoi_data.json").read_text())
        self.assertEqual(summary["datasets"]["missing_layer"]["state"], "failed")

        # The Excel summary: one sheet per table, class names from the registry.
        self.assertIn("outputs/aoi_summary.xlsx", paths)
        self.assertTrue(AoiFile.objects.filter(aoi=self.aoi, kind=AoiFile.Kind.EXCEL).exists())
        book = pd.read_excel(folder / "outputs" / "aoi_summary.xlsx", sheet_name=None)
        self.assertEqual(
            list(book),
            ["aoi", "datasets", "admin", "villages", "mws", "cat_raster", "raster_stats", "rivers"],
        )
        facts = dict(zip(book["aoi"]["field"], book["aoi"]["value"]))
        self.assertEqual(facts["uid"], self.aoi.uid)
        cat_sheet = book["cat_raster"]
        self.assertEqual(list(cat_sheet["class_name"]), ["One", "Two"])
        self.assertAlmostEqual(cat_sheet["area_ha"].sum(), self.aoi.area_sqkm * 100, delta=0.01)
        self.assertAlmostEqual(cat_sheet["% of AOI"].sum(), 100, delta=0.1)
        self.assertEqual(list(book["rivers"]["name"]), ["through"])
        self.assertGreater(book["rivers"]["length_km_in_aoi"][0], 0.9)
        states = dict(zip(book["datasets"]["dataset"], book["datasets"]["state"]))
        self.assertEqual(states["missing_layer"], "failed")

        # Writes stay inside the AOI folder: no temporary files are left.
        self.assertEqual([p for p in folder.rglob(".*")], [])

    def test_all_succeeding_is_completed(self):
        run, _ = self.run_all(["dem_raster", "rivers"])
        self.assertEqual(run.state, AoiRun.State.COMPLETED)
        self.assertEqual(self.aoi.status, Aoi.Status.COMPLETED)

    def test_nothing_over_the_aoi_still_completes(self):
        far = make_aoi(self.user, square(x=79.0, y=21.0), name="Far")
        run = orchestration.start_run(far, ["dem_raster"])
        for dataset in run.steps.values_list("dataset", flat=True):
            execute_step(run.uid, dataset)
        run.refresh_from_db()
        self.assertEqual(self.step(run, "dem_raster").state, AoiStep.State.SKIPPED)
        self.assertEqual(run.state, AoiRun.State.COMPLETED)

    def test_year_range_limits_yearly_inputs(self):
        run, _ = self.run_all(["cat_raster"], start_year=2021, end_year=2021)
        # Only 2021 was asked for, and it is not on disk.
        self.assertEqual(self.step(run, "cat_raster").state, AoiStep.State.FAILED)
        self.assertEqual(run.state, AoiRun.State.FAILED)

    def test_aoi_outside_a_layer_is_skipped(self):
        far = make_aoi(self.user, square(x=79.0, y=21.0), name="Far")
        run = orchestration.start_run(far, ["dem_raster"])
        result = execute_step(run.uid, "dem_raster")
        self.assertEqual(result["status"], AoiStep.State.SKIPPED)

    def test_a_finished_step_is_not_run_again(self):
        run = orchestration.start_run(self.aoi, ["dem_raster"])
        first = execute_step(run.uid, "dem_raster")
        with mock.patch("aoi.steps.clip.clip_raster") as clip:
            again = execute_step(run.uid, "dem_raster")
        clip.assert_not_called()
        self.maxDiff = None
        self.assertEqual(first, again)
        self.assertEqual(self.step(run, "dem_raster").attempts, 1)

    def test_a_crashing_step_is_recorded(self):
        run = orchestration.start_run(self.aoi, ["dem_raster"])
        with mock.patch("aoi.steps.clip.clip_raster", side_effect=RuntimeError("disk on fire")):
            result = execute_step(run.uid, "dem_raster")
        self.assertEqual(result["status"], AoiStep.State.FAILED)
        step = self.step(run, "dem_raster")
        self.assertIn("disk on fire", step.message)
        self.assertIn("Traceback", step.log_tail)

    def test_a_broken_excel_summary_does_not_fail_the_run(self):
        with mock.patch("aoi.excel.build", side_effect=ValueError("bad sheet")):
            run, _ = self.run_all(["dem_raster"])
        self.assertEqual(run.state, AoiRun.State.COMPLETED)
        self.assertIn("bad sheet", self.step(run, "aoi_finalize").message)
        self.assertFalse(AoiFile.objects.filter(aoi=self.aoi, kind=AoiFile.Kind.EXCEL).exists())
        self.assertFalse((self.aoi.folder / "outputs" / "aoi_summary.xlsx").exists())

    def test_a_step_another_process_left_running_runs_again(self):
        run = orchestration.start_run(self.aoi, ["dem_raster"])
        run.steps.filter(dataset="dem_raster").update(
            state=AoiStep.State.RUNNING, runner="a-dead-worker", started_at=timezone.now(), attempts=1
        )
        result = execute_step(run.uid, "dem_raster")  # no wait: that worker is gone
        self.assertEqual(result["status"], AoiStep.State.SUCCESS)
        step = self.step(run, "dem_raster")
        self.assertEqual(step.attempts, 2)
        self.assertEqual(step.runner, executor.BOOT_ID)

    def test_recover_resets_steps_a_restart_cut_short(self):
        run = orchestration.start_run(self.aoi, ["dem_raster"])
        run.steps.filter(dataset="dem_raster").update(
            state=AoiStep.State.RUNNING, runner="a-dead-worker", started_at=timezone.now()
        )
        ended = orchestration.start_run(make_aoi(self.user, square(x=79.0, y=21.0), name="Old"), ["dem_raster"])
        ended.steps.filter(dataset="dem_raster").update(state=AoiStep.State.RUNNING)
        AoiRun.objects.filter(pk=ended.pk).update(state=AoiRun.State.FAILED)
        self.assertEqual(executor.recover(), [])
        step = self.step(run, "dem_raster")
        self.assertEqual(step.state, AoiStep.State.PENDING)
        self.assertIsNone(step.started_at)
        self.assertEqual(self.step(ended, "dem_raster").state, AoiStep.State.FAILED)

    @override_settings(AIRFLOW_API_BASE="http://airflow:8080/airflow")
    def test_recover_hands_local_runs_to_airflow(self):
        run = orchestration.start_run(self.aoi, ["dem_raster"])
        AoiRun.objects.filter(pk=run.pk).update(executor="local", state=AoiRun.State.RUNNING)
        gone = make_aoi(self.user, square(x=79.0, y=21.0), name="Gone")
        gone_run = orchestration.start_run(gone, ["dem_raster"])
        AoiRun.objects.filter(pk=gone_run.pk).update(executor="local")
        Aoi.objects.filter(pk=gone.pk).update(deleted_at=timezone.now())
        with mock.patch.object(orchestration, "dispatch") as dispatch:
            moved = executor.recover()
        self.assertEqual(moved, [run.uid])
        self.assertEqual([c.args[0].uid for c in dispatch.call_args_list], [run.uid])
        self.assertEqual(AoiRun.objects.get(pk=run.pk).executor, "airflow")

    def test_unfinished_run_is_closed(self):
        run = orchestration.start_run(self.aoi, ["dem_raster"])
        execute_step(run.uid, "aoi_overlap")
        fail_unfinished(run, "Airflow gave up")
        run.refresh_from_db()
        self.assertEqual(run.state, AoiRun.State.FAILED)
        self.assertEqual(self.step(run, "dem_raster").message, "Airflow gave up")
        self.aoi.refresh_from_db()
        self.assertEqual(self.aoi.status, Aoi.Status.FAILED)

    def test_nan_pixels_are_not_data(self):
        # Like soil_health_OC_OLM: missing pixels are NaN, and nodata is something else.
        values = np.full((500, 500), 2.5, dtype="float32")
        values[:, 200:205] = np.nan  # half of the AOI's columns
        with rasterio.open(
            self.base_dir / "base_layers" / "dem.tif", "w", driver="GTiff", height=500, width=500,
            count=1, dtype="float32", nodata=-9999, crs="EPSG:4326",
            transform=from_origin(77.0, 28.9, 0.001, 0.001),
        ) as dst:
            dst.write(values, 1)
        run = orchestration.start_run(self.aoi, ["dem_raster"])
        self.assertEqual(execute_step(run.uid, "dem_raster")["status"], AoiStep.State.SUCCESS)
        output = self.step(run, "dem_raster").result["summary"]["outputs"][0]
        self.assertEqual((output["pixels"], output["min"], output["max"]), (50, 2.5, 2.5))

    def test_a_result_that_cannot_be_stored_fails_the_step(self):
        run = orchestration.start_run(self.aoi, ["dem_raster"])
        bad = {"band": None, "valid": None, "transform": None, "crs": None,
               "stats": {"pixels": 1, "min": float("nan"), "max": 1.0, "mean": 1.0}}
        with mock.patch("aoi.steps.clip.clip_raster", return_value=bad), \
                mock.patch("aoi.steps.StepContext.record",
                           return_value=(AoiFile(path="rasters/dem_raster.tif", stac_item_id="x"), {})):
            result = execute_step(run.uid, "dem_raster")
        self.assertEqual(result["status"], AoiStep.State.FAILED)
        self.assertIn("ValueError", self.step(run, "dem_raster").message)

    def test_a_deleted_aoi_stops_its_step_between_input_files(self):
        run = orchestration.start_run(self.aoi, ["cat_raster"])  # inputs: cat_2020, cat_2021
        calls = []

        def delete_while_clipping(*args, **kwargs):
            calls.append(args[0])
            Aoi.objects.filter(pk=self.aoi.pk).update(deleted_at=timezone.now())
            return None

        with mock.patch("aoi.steps.clip.clip_raster", side_effect=delete_while_clipping):
            result = execute_step(run.uid, "cat_raster")
        self.assertEqual(len(calls), 1)  # the second year never started
        self.assertEqual(result["status"], AoiStep.State.SKIPPED)
        self.assertEqual(self.step(run, "cat_raster").message, "The AOI was deleted")
        self.assertFalse(self.aoi.folder.exists())

    def test_a_step_closed_while_it_ran_keeps_that_record(self):
        run = orchestration.start_run(self.aoi, ["dem_raster"])
        real = clip.clip_raster

        def closed_meanwhile(*args, **kwargs):
            # What deleting the AOI does to its running steps.
            run.steps.filter(dataset="dem_raster").update(
                state=AoiStep.State.SKIPPED, message="The AOI was deleted"
            )
            return real(*args, **kwargs)

        with mock.patch("aoi.steps.clip.clip_raster", side_effect=closed_meanwhile):
            result = execute_step(run.uid, "dem_raster")
        step = self.step(run, "dem_raster")
        self.assertEqual((step.state, step.message), (AoiStep.State.SKIPPED, "The AOI was deleted"))
        self.assertEqual(result["status"], AoiStep.State.SKIPPED)

    def test_the_local_runner_goes_on_after_an_error(self):
        run = orchestration.start_run(self.aoi, ["dem_raster", "rivers"])
        real = executor.execute_step

        def flaky(run_uid, dataset):
            if dataset == "dem_raster":
                raise RuntimeError("worker hiccup")
            return real(run_uid, dataset)

        with mock.patch.object(executor, "execute_step", side_effect=flaky):
            LocalRunner.run(run.uid)
        run.refresh_from_db()
        self.assertEqual(self.step(run, "rivers").state, AoiStep.State.SUCCESS)
        self.assertEqual(self.step(run, "aoi_finalize").state, AoiStep.State.SUCCESS)
        self.assertEqual(run.state, AoiRun.State.PARTIAL)

    def test_the_outputs_command_rewrites_the_workbook(self):
        from django.core.management import call_command

        run, _ = self.run_all(["cat_raster"])
        path = self.aoi.folder / "outputs" / "aoi_summary.xlsx"
        path.unlink()
        AoiFile.objects.filter(aoi=self.aoi, kind=AoiFile.Kind.EXCEL).delete()
        call_command("aoi_outputs", self.aoi.uid, stdout=io.StringIO())
        self.assertIn("cat_raster", pd.read_excel(path, sheet_name=None))
        manifest = json.loads((self.aoi.folder / "manifest.json").read_text())
        self.assertIn("outputs/aoi_summary.xlsx", {f["path"] for f in manifest["files"]})

    def test_yearly_class_areas_get_a_column_per_year(self):
        import dataclasses

        from aoi import excel, registry

        layer = registry.aoi_layers()["cat_raster"]
        outputs = [
            {"name": "cat_2020", "class_areas": [{"class": 1, "area_ha": 3.0}, {"class": 2, "area_ha": 1.0}]},
            {"name": "cat_2021", "class_areas": [{"class": 2, "area_ha": 4.0}]},
        ]
        layer = dataclasses.replace(layer, id="cat")
        table = excel._class_table(outputs, layer, aoi_ha=4.0)
        self.assertEqual(
            list(table.columns),
            ["class", "class_name", "area_ha 2020", "area_ha 2021", "% of AOI 2020", "% of AOI 2021"],
        )
        self.assertEqual(list(table["area_ha 2021"]), [0.0, 4.0])
        self.assertEqual(list(table["% of AOI 2020"]), [75.0, 25.0])

    def test_a_step_that_never_ran_is_failed_at_the_end(self):
        run = orchestration.start_run(self.aoi, ["dem_raster", "rivers"])
        execute_step(run.uid, "aoi_overlap")
        execute_step(run.uid, "dem_raster")
        execute_step(run.uid, "aoi_finalize")  # rivers was never started
        run.refresh_from_db()
        rivers = self.step(run, "rivers")
        self.assertEqual(rivers.state, AoiStep.State.FAILED)
        self.assertIn("regenerate the DAG", rivers.message)
        self.assertEqual(run.state, AoiRun.State.PARTIAL)
