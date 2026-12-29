"""Tests for the runoff/hydrology records (refuse old runoff, rebuild out-of-date base layers, skip
up-to-date tehsil layers), the rainfall-archive reuse check and the runoff year lookup.

No GPU needed. Run in the container:
    docker compose exec backend python manage.py test computing.tests.test_hydrology_runoff_records
"""

import json
import tempfile
from pathlib import Path
from unittest import TestCase, mock

import numpy as np
import pandas as pd
import xarray as xr

from computing.hydrology_gpu import rainfall_archive
from computing.mws import generate_hydrology_local as ghl
from computing.mws import hydrology_records as hr
from computing.mws import runoff_gpu

YEAR = 2023


def write_archive(path, days, written=None, x=(69.95, 70.55, 71.15), y=(11.15, 10.55, 9.95),
                  rain=1.0, mark=False):
    """An archive like Download_to_database's: a skeleton of zeros (written straight away for
    every day), then each day's rainfall (rain + the day's index / 10 when rain is "by day")."""
    skeleton = xr.Dataset(
        {"precipitation": (["time", "y", "x"], np.zeros((len(days), len(y), len(x)), "float32"))},
        coords={"time": days, "y": list(y), "x": list(x)})
    skeleton.to_zarr(path, mode="w", compute=False, zarr_format=2,
                     encoding={"precipitation": {"chunks": (1, len(y), len(x))}})
    day = skeleton.isel(time=slice(0, 1)).drop_vars(["x", "y"])
    for t in range(len(days) if written is None else written):
        value = (1.0 + t / 10) if rain == "by day" else rain
        (day + value).assign_coords(time=days[t:t + 1]).to_zarr(path, region={"time": slice(t, t + 1)})
    if mark:
        rainfall_archive.mark_complete(path)


class _Files(TestCase):
    """A temp folder with LULC (and its temporal-correction manifest), slope and soil files."""

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.lulc_dir = self.root / "lulc"
        self.lulc_dir.mkdir()
        self.lulc = hr.lulc_path_for_year(YEAR, lulc_dir=self.lulc_dir, lulc_version="v4")
        self.lulc.write_bytes(b"lulc" * 10)
        self.write_manifest(status="final", written="2026-11-17T15:49:08")
        self.slope = self.root / "slope.tif"
        self.slope.write_bytes(b"slope" * 10)
        self.soil = self.root / "soil.tif"
        self.soil.write_bytes(b"soil" * 10)
        self.year_dir = self.root / "runoff" / hr.year_key(YEAR)
        self.year_dir.mkdir(parents=True)

    def tearDown(self):
        self._tmp.cleanup()

    def write_manifest(self, status, written):
        manifest = {"years": {str(YEAR): {"file": self.lulc.name, "status": status, "written": written}}}
        (self.lulc_dir / hr.LULC_MANIFEST_NAME).write_text(json.dumps(manifest))

    def record(self, **overrides):
        record = hr.runoff_record(
            year=YEAR, start_date=f"{YEAR}-07-01", end_date=f"{YEAR + 1}-07-01",
            lulc_path=self.lulc, slope_path=self.slope, soil_path=self.soil,
            rainfall={"reused_archive": True}, lead_in=None, lulc_version="v4",
        )
        record.update(overrides)
        return record

    def check(self):
        return hr.check_runoff_record(self.year_dir, YEAR, lulc_path=self.lulc, slope_path=self.slope,
                                      soil_path=self.soil, lulc_version="v4")


class RunoffRecordTests(_Files):
    def test_runoff_without_a_record_is_refused_as_old(self):
        with self.assertRaisesRegex(hr.StaleInputError, "before runoff records existed"):
            self.check()

    def test_runoff_with_a_matching_record_is_accepted(self):
        hr.write_record(hr.runoff_record_path(self.year_dir), self.record())
        self.assertEqual(self.check()["method_version"], hr.RUNOFF_METHOD_VERSION)

    def test_the_record_names_the_lulc_status_from_the_manifest(self):
        lulc = self.record()["lulc"]
        self.assertEqual((lulc["version"], lulc["status"], lulc["written"]),
                         ("v4", "final", "2026-11-17T15:49:08"))

    def test_runoff_of_an_older_method_is_refused(self):
        hr.write_record(hr.runoff_record_path(self.year_dir), self.record(method_version="local-runoff-1.0"))
        with self.assertRaisesRegex(hr.StaleInputError, "runoff method 'local-runoff-1.0'"):
            self.check()

    def test_runoff_of_part_of_the_year_is_refused(self):
        hr.write_record(hr.runoff_record_path(self.year_dir), self.record(end_date=f"{YEAR}-12-01"))
        with self.assertRaisesRegex(hr.StaleInputError, "the whole hydrological year"):
            self.check()

    def test_a_record_for_other_dates_is_checked_against_those_dates(self):
        hr.write_record(hr.runoff_record_path(self.year_dir), self.record(end_date=f"{YEAR}-12-01"))
        record = hr.check_runoff_record(
            self.year_dir, YEAR, lulc_path=self.lulc, slope_path=self.slope, soil_path=self.soil,
            lulc_version="v4", start_date=f"{YEAR}-07-01", end_date=f"{YEAR}-12-01")
        self.assertEqual(record["end_date"], f"{YEAR}-12-01")

    def test_runoff_from_v3_lulc_is_refused(self):
        record = self.record()
        record["lulc"]["version"] = "v3"
        hr.write_record(hr.runoff_record_path(self.year_dir), record)
        with self.assertRaisesRegex(hr.StaleInputError, "LULC 'v3', current 'v4'"):
            self.check()

    def test_runoff_from_a_since_remade_lulc_is_refused(self):
        hr.write_record(hr.runoff_record_path(self.year_dir), self.record())
        # e.g. a provisional year finalised by the temporal correction
        self.write_manifest(status="final", written="2027-01-05T10:00:00")
        with self.assertRaisesRegex(hr.StaleInputError, "lulc was .*now"):
            self.check()

    def test_runoff_from_another_slope_raster_is_refused(self):
        hr.write_record(hr.runoff_record_path(self.year_dir), self.record())
        self.slope.write_bytes(b"other slope")
        with self.assertRaisesRegex(hr.StaleInputError, "slope was"):
            self.check()

    def test_inputs_missing_on_this_machine_are_not_compared(self):
        hr.write_record(hr.runoff_record_path(self.year_dir), self.record())
        self.lulc.unlink()
        self.slope.unlink()
        self.assertEqual(self.check()["year"], hr.year_key(YEAR))

    def test_a_damaged_record_counts_as_none(self):
        hr.runoff_record_path(self.year_dir).write_text("{not json")
        with self.assertRaises(hr.StaleInputError):
            self.check()


class BaseLayerAndTehsilRecordTests(_Files):
    def setUp(self):
        super().setUp()
        self.base = self.root / "fortnightly" / f"hydrology_fortnightly_{hr.year_key(YEAR)}.gpkg"
        self.base.parent.mkdir()
        self.runoff = [self.record()]

    def write_base(self, version="local-2.0", runoff=None):
        self.base.write_bytes(b"gpkg")
        hr.write_record(hr.record_path_for(self.base), hr.base_layer_record(
            algorithm_version=version, runoff_records=runoff or self.runoff))

    def problem(self, runoff=None):
        return hr.base_layer_problem(self.base, algorithm_version="local-2.0", runoff_records=runoff)

    def test_missing_base_layer(self):
        self.assertEqual(self.problem(), "missing")

    def test_base_layer_without_a_record_is_out_of_date(self):
        self.base.write_bytes(b"gpkg")
        self.assertIn("no record", self.problem())

    def test_base_layer_of_an_older_version_is_out_of_date(self):
        self.write_base(version="local-1.0")
        self.assertIn("'local-1.0'", self.problem())

    def test_base_layer_from_since_rerun_runoff_is_out_of_date(self):
        self.write_base()
        rerun = [self.record(created="2027-01-01T00:00:00")]
        self.assertIsNone(self.problem(self.runoff))
        self.assertIn("rerun", self.problem(rerun))

    def test_record_is_next_to_the_layer(self):
        self.assertEqual(hr.record_path_for(self.base).name,
                         f"hydrology_fortnightly_{hr.year_key(YEAR)}_record.json")

    def test_tehsil_layer_is_current_until_its_base_layer_is_rebuilt(self):
        self.write_base()
        tehsil = self.root / "deltaG_fortnight_x_y.gpkg"
        tehsil.write_bytes(b"gpkg")
        hr.write_record(hr.record_path_for(tehsil), hr.tehsil_record(
            algorithm_version="local-2.0", base_layer_paths=[self.base]))
        current = dict(algorithm_version="local-2.0", base_layer_paths=[self.base])
        self.assertTrue(hr.tehsil_layer_is_current(tehsil, **current))
        self.write_base(runoff=[self.record(created="2027-01-01T00:00:00")])
        self.assertFalse(hr.tehsil_layer_is_current(tehsil, **current))

    def test_tehsil_layer_without_a_record_is_not_current(self):
        self.write_base()
        tehsil = self.root / "deltaG_fortnight_x_y.gpkg"
        tehsil.write_bytes(b"gpkg")
        self.assertFalse(hr.tehsil_layer_is_current(
            tehsil, algorithm_version="local-2.0", base_layer_paths=[self.base]))


class HydrologyUsesRecordsTests(_Files):
    """generate_hydrology_local refuses old runoff and old base layers."""

    def test_hydrology_refuses_runoff_without_a_record(self):
        series = self.year_dir / ghl.PAN_INDIA_RUNOFF_TIMESERIES_DIR_NAME / "pan_india_timeseries_tile_series"
        series.mkdir(parents=True)
        (self.root / "et" / hr.year_key(YEAR)).mkdir(parents=True)
        with mock.patch.object(ghl, "PAN_INDIA_RUNOFF_OUTPUT_ROOT", self.root / "runoff"), \
                mock.patch.object(ghl, "PAN_INDIA_ET_OUTPUT_ROOT", self.root / "et"):
            with self.assertRaisesRegex(hr.StaleInputError, "before runoff records existed"):
                ghl._resolve_year_inputs(YEAR, hydrology_output_root=self.root / "none")

    def test_old_base_layers_are_reported_as_missing_with_the_reason(self):
        base = ghl._base_layer_path(self.root, YEAR, is_annual=True)
        base.parent.mkdir(parents=True)
        base.write_bytes(b"gpkg")  # built before records existed
        missing = ghl.missing_hydrology_base_layers(
            start_year=YEAR, end_year=YEAR, is_annual=True, base_layer_root=self.root)
        self.assertEqual([m["year_key"] for m in missing], [hr.year_key(YEAR)])
        self.assertIn("no record", missing[0]["reason"])

    def test_tehsil_cut_refuses_a_base_layer_without_a_record(self):
        base = ghl._base_layer_path(self.root, 2017, is_annual=False)
        base.parent.mkdir(parents=True)
        base.write_bytes(b"gpkg")
        with self.assertRaisesRegex(hr.StaleInputError, "Generate it again"):
            ghl._run_clip_hydrology_area_from_base_layers(
                state="s", district="d", block="b", start_year=2017, end_year=2017,
                is_annual=False, output_base_dir=self.root / "out", base_layer_root=self.root,
                push_to_geoserver=False, sync_layer_metadata=False)

    def _current_tehsil_layer(self):
        base = ghl._base_layer_path(self.root, 2017, is_annual=False)
        base.parent.mkdir(parents=True)
        base.write_bytes(b"gpkg")
        hr.write_record(hr.record_path_for(base), hr.base_layer_record(
            algorithm_version=ghl.LOCAL_ALGORITHM_VERSION, runoff_records=[self.record()]))
        out = ghl.build_output_vector_path(
            layer_name=ghl._layer_name("d", "b", False), state="s", district="d", block="b",
            output_base_dir=self.root / "out", block_fallback="unknown_block")
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_bytes(b"gpkg")
        hr.write_record(hr.record_path_for(out), hr.tehsil_record(
            algorithm_version=ghl.LOCAL_ALGORITHM_VERSION, base_layer_paths=[base]))

    def _cut(self, overwrite):
        return ghl._run_clip_hydrology_area_from_base_layers(
            state="s", district="d", block="b", start_year=2017, end_year=2017,
            is_annual=False, output_base_dir=self.root / "out", base_layer_root=self.root,
            push_to_geoserver=False, sync_layer_metadata=False, overwrite=overwrite)

    def test_up_to_date_tehsil_layer_is_skipped_without_overwrite(self):
        self._current_tehsil_layer()
        with mock.patch.object(ghl, "load_precomputed_watersheds", side_effect=AssertionError("rebuilt")):
            self.assertEqual(self._cut(overwrite=False)["status"], hr.ALREADY_DONE)

    def test_overwrite_rebuilds_an_up_to_date_tehsil_layer(self):
        self._current_tehsil_layer()
        with mock.patch.object(ghl, "load_precomputed_watersheds", side_effect=RuntimeError("rebuilding")):
            with self.assertRaisesRegex(RuntimeError, "rebuilding"):
                self._cut(overwrite="true")

    def test_the_task_passes_overwrite_to_the_cut(self):
        with mock.patch.object(ghl, "_run_clip_hydrology_area_from_base_layers") as cut:
            ghl.run_generate_hydrology_local(state="s", district="d", block="b", start_year=2017,
                                             end_year=2018, overwrite=True)
        self.assertTrue(cut.call_args.kwargs["overwrite"])


class RainfallArchiveTests(TestCase):
    START, END = "2023-07-01", "2023-07-06"
    BOUNDS = (70.0, 10.0, 71.0, 11.0)

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.path = Path(self._tmp.name) / rainfall_archive.ARCHIVE_NAME

    def tearDown(self):
        self._tmp.cleanup()

    def write(self, days=None, **kwargs):
        days = pd.date_range(self.START, self.END, freq="D", inclusive="left") if days is None else days
        write_archive(self.path, days, **kwargs)

    def covers(self, bounds=BOUNDS):
        return rainfall_archive.archive_covers(self.path, self.START, self.END, bounds)

    def test_complete_archive_is_reused(self):
        self.write()
        reusable, note = self.covers()
        self.assertTrue(reusable, note)

    def test_missing_archive(self):
        self.assertFalse(self.covers()[0])

    def test_half_written_archive_is_not_reused(self):
        self.write(written=3)  # the download stopped after 3 of 5 days
        reusable, note = self.covers()
        self.assertFalse(reusable)
        self.assertIn("2 of 5 days have no rain", note)

    def test_archive_marked_complete_is_reused_even_with_a_dry_day(self):
        self.write(rain=0.0, mark=True)  # a small area can have dry days
        self.assertTrue(self.covers()[0])

    def test_unmarked_archive_with_a_dry_day_is_downloaded_again(self):
        self.write(rain=0.0)
        self.assertFalse(self.covers()[0])

    def test_archive_of_other_dates_is_not_reused(self):
        self.write(days=pd.date_range("2022-07-01", periods=5, freq="D"))
        self.assertFalse(self.covers()[0])

    def test_archive_not_covering_the_area_is_not_reused(self):
        self.write()
        self.assertFalse(self.covers(bounds=(70.0, 10.0, 75.0, 11.0))[0])

    def test_the_real_archives_on_disk_cover_their_year(self):
        root = runoff_gpu.PAN_INDIA_RUNOFF_OUTPUT_ROOT / "2023_2024" / "rainfall"
        if not rainfall_archive.archive_path(root).exists():
            self.skipTest("no 2023_2024 rainfall archive on this machine")
        reusable, note = rainfall_archive.archive_covers(
            rainfall_archive.archive_path(root), "2023-07-01", "2024-07-01", (68.1, 8.1, 97.4, 37.0))
        self.assertTrue(reusable, note)


class RunoffYearTests(TestCase):
    def test_dates_in_january_belong_to_the_hydrological_year_that_began_in_july(self):
        self.assertEqual(runoff_gpu._resolve_dates("2024-01-01", "2024-03-01")[2:], (2023, 2024))

    def test_dates_in_july_onwards(self):
        self.assertEqual(runoff_gpu._resolve_dates("2023-08-01", "2023-12-31")[2:], (2023, 2024))

    def test_a_whole_year(self):
        self.assertEqual(runoff_gpu._resolve_dates("2023-07-01", "2024-07-01")[2:], (2023, 2024))

    def test_dates_across_two_hydrological_years_are_refused(self):
        with self.assertRaisesRegex(ValueError, "more than one hydrological year"):
            runoff_gpu._resolve_dates("2023-06-01", "2023-08-01")

    def test_start_and_end_year(self):
        self.assertEqual(runoff_gpu._resolve_dates(None, None, 2023, 2024),
                         ("2023-07-01", "2024-07-01", 2023, 2024))

    def test_runner_uses_the_lulc_version_and_the_slope_raster(self):
        args = runoff_gpu._build_runner_args(
            state=None, district=None, tehsil=None, pan_india=True, start_date="2023-07-01",
            end_date="2024-07-01", local_lulc_path="lulc.tif", annual_key="2023_2024")
        self.assertEqual(args.lulc_source, f"indiasat{runoff_gpu.LULC_VERSION}")
        self.assertEqual(args.local_slope, str(runoff_gpu.RUNOFF_SLOPE_RASTER_PATH))
        self.assertNotEqual(args.local_slope, args.local_dem)


class RunoffSkipTests(_Files):
    """Runoff already made for a year by this method from these inputs is not made again (so a
    second delivery of the same task is harmless); overwrite makes it again."""

    def run_runoff(self, **kwargs):
        from django.test import override_settings

        ran = mock.Mock(validate_local_raster=mock.Mock(side_effect=RuntimeError("ran")))
        with override_settings(GPU_AVAILABLE=True), \
                mock.patch.object(runoff_gpu, "_ensure_default_inputs_exist"), \
                mock.patch.object(runoff_gpu, "_resolve_lulc_path", return_value=self.lulc), \
                mock.patch.object(runoff_gpu, "PAN_INDIA_RUNOFF_OUTPUT_ROOT", self.root / "runoff"), \
                mock.patch.object(runoff_gpu, "DEFAULT_LOCAL_SLOPE_PATH", self.slope), \
                mock.patch.object(runoff_gpu, "DEFAULT_LOCAL_SOIL_PATH", self.soil), \
                mock.patch.object(hr, "LULC_VERSION", "v4"), \
                mock.patch.object(hr, "LULC_BASE_DIR", self.lulc_dir), \
                mock.patch.object(runoff_gpu, "hydro_runoff", ran):
            return runoff_gpu.run_runoff_gpu_local(pan_india=True, start_year=YEAR, end_year=YEAR + 1,
                                                   **kwargs)

    def test_up_to_date_runoff_is_skipped(self):
        hr.write_record(hr.runoff_record_path(self.year_dir), self.record())
        result = self.run_runoff()
        self.assertEqual(result["status"], hr.ALREADY_DONE)
        self.assertEqual(result["annual_key"], hr.year_key(YEAR))

    def test_overwrite_makes_it_again(self):
        hr.write_record(hr.runoff_record_path(self.year_dir), self.record())
        with self.assertRaisesRegex(RuntimeError, "ran"):
            self.run_runoff(overwrite="true")

    def test_runoff_without_a_record_is_made(self):
        with self.assertRaisesRegex(RuntimeError, "ran"):
            self.run_runoff()

    def test_runoff_from_other_inputs_is_made_again(self):
        hr.write_record(hr.runoff_record_path(self.year_dir), self.record())
        self.slope.write_bytes(b"another slope raster")
        with self.assertRaisesRegex(RuntimeError, "ran"):
            self.run_runoff()

    def test_the_task_passes_overwrite_on(self):
        with mock.patch.object(runoff_gpu, "run_runoff_gpu_local", return_value={}) as run:
            runoff_gpu.generate_runoff_gpu.apply(
                kwargs={"pan_india": True, "start_year": YEAR, "end_year": YEAR + 1, "overwrite": True})
        self.assertTrue(run.call_args.kwargs["overwrite"])


class RedeliveryTimeoutTests(TestCase):
    def test_redis_does_not_hand_out_a_long_task_again_while_it_runs(self):
        from nrm_app.celery import app

        # longer than any task, e.g. one runoff year (~7 hours)
        self.assertGreaterEqual(app.conf.broker_transport_options["visibility_timeout"], 24 * 3600)


class AlreadyDoneTaskTests(_Files):
    """A queued task whose work is already done stops at once and says so in
    logs/already_done.log, with what is needed to debug a repeated delivery."""

    def patches(self):
        from contextlib import ExitStack
        from django.test import override_settings

        stack = ExitStack()
        stack.enter_context(override_settings(GPU_AVAILABLE=True))
        for target, value in ((runoff_gpu, {"PAN_INDIA_RUNOFF_OUTPUT_ROOT": self.root / "runoff",
                                            "DEFAULT_LOCAL_SLOPE_PATH": self.slope,
                                            "DEFAULT_LOCAL_SOIL_PATH": self.soil}),
                              (hr, {"LULC_VERSION": "v4", "LULC_BASE_DIR": self.lulc_dir})):
            for name, new in value.items():
                stack.enter_context(mock.patch.object(target, name, new))
        stack.enter_context(mock.patch.object(
            runoff_gpu, "run_runoff_gpu_local", side_effect=AssertionError("ran again")))
        return stack

    def test_the_task_stops_and_logs_already_done(self):
        hr.write_record(hr.runoff_record_path(self.year_dir), self.record())
        with self.patches(), self.assertLogs("core_stack.already_done", level="WARNING") as logs:
            result = runoff_gpu.generate_runoff_gpu.apply(
                kwargs={"pan_india": True, "start_year": YEAR, "end_year": YEAR + 1}).get()
        self.assertEqual(result["status"], hr.ALREADY_DONE)
        line = logs.output[0]
        for part in (f"ALREADY DONE | runoff_gpu {hr.year_key(YEAR)} | source=celery",
                     "redelivered=False", "visibility_timeout=", "overwrite=true"):
            self.assertIn(part, line)

    def test_the_task_runs_when_not_done(self):
        with self.patches():
            with self.assertRaisesRegex(AssertionError, "ran again"):
                runoff_gpu.generate_runoff_gpu.apply(
                    kwargs={"pan_india": True, "start_year": YEAR, "end_year": YEAR + 1}).get()

    def test_a_redelivered_task_is_marked_as_such(self):
        with self.assertLogs("core_stack.already_done", level="WARNING") as logs:
            hr.log_already_done(what="runoff_gpu", key="2023_2024", record_path="r.json",
                                created="2026-11-26T09:44:07", source="celery", task_id="t1",
                                redelivered=True)
        self.assertIn("task=t1 redelivered=True", logs.output[0])

    def test_the_log_file_is_with_the_other_pipeline_logs(self):
        self.assertEqual(hr.ALREADY_DONE_LOG.parent.name, "logs")
        self.assertEqual(hr.ALREADY_DONE_LOG.name, "already_done.log")


from rest_framework.test import APISimpleTestCase  # noqa: E402
from django.urls import reverse  # noqa: E402


class AlreadyDoneAPITests(APISimpleTestCase):
    """The APIs answer "already done" without queueing anything, unless overwrite is asked."""

    DONE = {"status": "already_done", "annual_key": "2023_2024", "year_key": "2023_2024",
            "layer_name": "deltaG_fortnight_raichur_devadurga", "record": "/x/r.json",
            "created": "2026-11-26T09:44:07", "message": "already done"}

    def setUp(self):
        self.client.force_authenticate(user=mock.MagicMock(is_authenticated=True))

    def post(self, name, payload):
        return self.client.post(reverse(name), payload, format="json")

    def test_runoff_already_done_is_not_queued(self):
        with mock.patch("computing.api.runoff_already_done", return_value=self.DONE), \
                mock.patch("computing.api._heavy_queue", return_value="heavy"), \
                mock.patch("computing.api.generate_runoff_gpu_task.apply_async") as queue:
            response = self.post("runoff_gpu", {"compute": "local", "pan_india": True,
                                                "start_year": 2023, "end_year": 2024})
        self.assertEqual((response.status_code, response.json()["status"]), (200, "already_done"))
        queue.assert_not_called()

    def test_runoff_with_overwrite_is_queued_without_the_check(self):
        with mock.patch("computing.api.runoff_already_done", return_value=self.DONE) as check, \
                mock.patch("computing.api._heavy_queue", return_value="heavy"), \
                mock.patch("computing.api.generate_runoff_gpu_task.apply_async",
                           return_value=mock.MagicMock(id="t1")) as queue:
            response = self.post("runoff_gpu", {"compute": "local", "pan_india": True,
                                                "start_year": 2023, "end_year": 2024,
                                                "overwrite": True})
        self.assertEqual(response.status_code, 200)
        check.assert_not_called()
        self.assertTrue(queue.call_args.kwargs["kwargs"]["overwrite"])

    def test_runoff_not_done_is_queued(self):
        with mock.patch("computing.api.runoff_already_done", return_value=None), \
                mock.patch("computing.api._heavy_queue", return_value="heavy"), \
                mock.patch("computing.api.generate_runoff_gpu_task.apply_async",
                           return_value=mock.MagicMock(id="t1")) as queue:
            response = self.post("runoff_gpu", {"compute": "local", "pan_india": True,
                                                "start_year": 2023, "end_year": 2024})
        self.assertEqual(response.json()["task_id"], "t1")
        queue.assert_called_once()

    def test_pan_india_hydrology_already_done_is_not_queued(self):
        with mock.patch("computing.api.base_layer_already_done", return_value=self.DONE), \
                mock.patch("computing.api._heavy_queue", return_value="heavy"), \
                mock.patch("computing.api.generate_hydrology_base_layer_task.apply_async") as queue:
            response = self.post("pan_india_hydrology_annual",
                                 {"compute": "local", "start_year": 2023, "end_year": 2024})
        self.assertEqual((response.status_code, response.json()["status"]), (200, "already_done"))
        queue.assert_not_called()

    def test_tehsil_hydrology_already_done_is_not_queued(self):
        # this endpoint does its own JWT check (api_security_check), not DRF's
        with mock.patch("utilities.auth_check_decorator.check_authentication",
                        return_value={"valid": True}), \
                mock.patch("computing.local_compute_helper.prepare_local_tehsil_boundaries"), \
                mock.patch("computing.api.tehsil_layer_already_done", return_value=self.DONE), \
                mock.patch("computing.api.generate_hydrology_local_task.apply_async") as queue:
            response = self.post("hydrology_fortnightly", {
                "compute": "local", "state": "karnataka", "district": "raichur",
                "block": "devadurga", "start_year": 2017, "end_year": 2024})
        self.assertEqual((response.status_code, response.json()["status"]), (200, "already_done"))
        queue.assert_not_called()


# ------------------------------------------------------- lead-in: the rain before July 1-5


LEAD_IN_DAYS = pd.date_range(f"{YEAR}-06-26", periods=5, freq="D")


class LeadInArchiveTests(TestCase):
    """The rain of June 26-30 comes from the previous year's archive."""

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.year_dir = self.root / hr.year_key(YEAR)
        self.archive = rainfall_archive.previous_year_archive(self.year_dir, YEAR)
        self.archive.parent.mkdir(parents=True)

    def tearDown(self):
        self._tmp.cleanup()

    def test_the_lead_in_is_the_5_days_before_july_1(self):
        self.assertEqual(list(rainfall_archive.lead_in_dates(f"{YEAR}-07-01")), list(LEAD_IN_DAYS))
        self.assertEqual(rainfall_archive.ANTECEDENT_DAYS, 5)

    def test_it_comes_from_the_previous_years_archive(self):
        self.assertEqual(self.archive, self.root / f"{YEAR - 1}_{YEAR}" / "rainfall" / "rainfall_archive.zarr")

    def test_a_whole_previous_year_has_them(self):
        write_archive(self.archive, pd.date_range(f"{YEAR - 1}-07-01", f"{YEAR}-07-01", freq="D",
                                                  inclusive="left"))
        available, note = rainfall_archive.lead_in_available(self.archive, LEAD_IN_DAYS,
                                                             (70.0, 10.0, 71.0, 11.0))
        self.assertTrue(available, note)

    def test_an_archive_of_just_those_days_has_them(self):
        write_archive(self.archive, LEAD_IN_DAYS, mark=True)
        self.assertTrue(rainfall_archive.lead_in_available(self.archive, LEAD_IN_DAYS)[0])

    def test_no_archive(self):
        self.assertFalse(rainfall_archive.lead_in_available(self.archive, LEAD_IN_DAYS)[0])

    def test_a_missing_day(self):
        write_archive(self.archive, LEAD_IN_DAYS[:4], mark=True)
        available, note = rainfall_archive.lead_in_available(self.archive, LEAD_IN_DAYS)
        self.assertFalse(available)
        self.assertIn(f"does not have {YEAR}-06-30", note)

    def test_an_unmarked_archive_with_days_of_zeros(self):
        write_archive(self.archive, LEAD_IN_DAYS, written=3)  # the download stopped
        available, note = rainfall_archive.lead_in_available(self.archive, LEAD_IN_DAYS)
        self.assertFalse(available)
        self.assertIn("2 of 5 lead-in days have no rain", note)

    def test_an_archive_not_covering_the_area(self):
        write_archive(self.archive, LEAD_IN_DAYS, mark=True)
        self.assertFalse(rainfall_archive.lead_in_available(
            self.archive, LEAD_IN_DAYS, (70.0, 10.0, 75.0, 11.0))[0])

    def test_the_identity_names_the_archive_relative_to_the_runoff_root(self):
        write_archive(self.archive, LEAD_IN_DAYS, mark=True, rain="by day")
        identity = rainfall_archive.lead_in_identity(self.archive, LEAD_IN_DAYS, self.root)
        self.assertEqual(identity["archive"], f"{YEAR - 1}_{YEAR}/rainfall/rainfall_archive.zarr")
        self.assertEqual(identity["dates"], [day.date().isoformat() for day in LEAD_IN_DAYS])
        self.assertEqual(identity["checksum"],
                         rainfall_archive.lead_in_checksum(self.archive, LEAD_IN_DAYS))

    def test_the_checksum_changes_with_the_rain(self):
        write_archive(self.archive, LEAD_IN_DAYS, mark=True, rain="by day")
        before = rainfall_archive.lead_in_checksum(self.archive, LEAD_IN_DAYS)
        write_archive(self.archive, LEAD_IN_DAYS, mark=True, rain=2.0)
        self.assertNotEqual(rainfall_archive.lead_in_checksum(self.archive, LEAD_IN_DAYS), before)


class LeadInRecordTests(_Files):
    """Runoff made before the lead-in (no runoff on July 1-5) is refused, with a rerun asked;
    a record's lead-in must still match the rain it came from."""

    def setUp(self):
        super().setUp()
        self.archive = rainfall_archive.previous_year_archive(self.year_dir, YEAR)
        self.archive.parent.mkdir(parents=True)

    def lead_in(self):
        return rainfall_archive.lead_in_identity(self.archive, LEAD_IN_DAYS, self.year_dir.parent)

    def write(self, record):
        hr.write_record(hr.runoff_record_path(self.year_dir), record)

    def test_runoff_made_before_the_lead_in_is_refused_and_a_rerun_asked(self):
        record = self.record()
        del record[hr.LEAD_IN_KEY]
        self.write(record)
        with self.assertRaisesRegex(hr.StaleInputError,
                                    rf"no runoff on its first 5 days.*Rerun runoff for {YEAR}_{YEAR + 1}"):
            self.check()

    def test_runoff_with_its_lead_in_is_accepted(self):
        write_archive(self.archive, LEAD_IN_DAYS, mark=True, rain="by day")
        self.write(self.record(lead_in=self.lead_in()))
        self.assertEqual(self.check()[hr.LEAD_IN_KEY]["dates"][0], f"{YEAR}-06-26")

    def test_runoff_whose_lead_in_rain_has_changed_is_refused(self):
        write_archive(self.archive, LEAD_IN_DAYS, mark=True, rain="by day")
        self.write(self.record(lead_in=self.lead_in()))
        write_archive(self.archive, LEAD_IN_DAYS, mark=True, rain=3.0)  # downloaded again
        with self.assertRaisesRegex(hr.StaleInputError, "lead-in rain in .* has changed"):
            self.check()

    def test_a_lead_in_archive_not_on_this_machine_is_not_compared(self):
        write_archive(self.archive, LEAD_IN_DAYS, mark=True, rain="by day")
        self.write(self.record(lead_in=self.lead_in()))
        import shutil
        shutil.rmtree(self.archive)
        self.assertTrue(self.check()[hr.LEAD_IN_KEY])

    def test_a_lead_in_of_other_days_is_refused(self):
        write_archive(self.archive, LEAD_IN_DAYS, mark=True, rain="by day")
        lead_in = self.lead_in()
        lead_in["dates"] = lead_in["dates"][1:]
        self.write(self.record(lead_in=lead_in))
        with self.assertRaisesRegex(hr.StaleInputError, "its lead-in is"):
            self.check()

    def test_none_is_accepted_without_the_previous_years_rain(self):
        self.write(self.record(lead_in=None))
        self.assertIsNone(self.check()[hr.LEAD_IN_KEY])

    def test_none_is_refused_once_the_previous_years_rain_is_there(self):
        self.write(self.record(lead_in=None))
        write_archive(self.archive, LEAD_IN_DAYS, mark=True)
        with self.assertRaisesRegex(hr.StaleInputError, "made without the rain before"):
            self.check()

    def test_none_is_right_for_a_run_starting_after_july_1(self):
        write_archive(self.archive, LEAD_IN_DAYS, mark=True)
        self.write(self.record(start_date=f"{YEAR}-08-01", lead_in=None))
        record = hr.check_runoff_record(
            self.year_dir, YEAR, lulc_path=self.lulc, slope_path=self.slope, soil_path=self.soil,
            lulc_version="v4", start_date=f"{YEAR}-08-01", end_date=f"{YEAR + 1}-07-01")
        self.assertIsNone(record[hr.LEAD_IN_KEY])

    def test_base_layers_from_runoff_without_the_lead_in_are_out_of_date_once_it_has_it(self):
        before = self.record()
        del before[hr.LEAD_IN_KEY]
        base = self.root / "base.gpkg"
        base.write_bytes(b"gpkg")
        hr.write_record(hr.record_path_for(base), hr.base_layer_record(
            algorithm_version="local-2.0", runoff_records=[before]))
        write_archive(self.archive, LEAD_IN_DAYS, mark=True)
        after = {**before, hr.LEAD_IN_KEY: self.lead_in()}
        self.assertEqual(hr.base_layer_problem(base, algorithm_version="local-2.0",
                                               runoff_records=[after]),
                         "built from runoff that has since been rerun")


class ResolveLeadInTests(TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.year_dir = self.root / hr.year_key(YEAR)
        self.archive = rainfall_archive.previous_year_archive(self.year_dir, YEAR)
        self.archive.parent.mkdir(parents=True)

    def tearDown(self):
        self._tmp.cleanup()

    def resolve(self, start_date=f"{YEAR}-07-01", pan_india=True):
        return runoff_gpu._resolve_lead_in(output_root=self.year_dir, year=YEAR, start_date=start_date,
                                           bounds=(70.0, 10.0, 71.0, 11.0), pan_india=pan_india)

    def test_pan_india_without_the_previous_years_rain_does_not_start(self):
        with self.assertRaisesRegex(FileNotFoundError, rf"download_lead_in_rainfall\({YEAR}\)"):
            self.resolve()

    def test_a_smaller_area_without_it_has_no_runoff_on_july_1_to_5(self):
        self.assertEqual(self.resolve(pan_india=False), (None, None))

    def test_a_run_starting_later_has_no_lead_in(self):
        write_archive(self.archive, LEAD_IN_DAYS, mark=True)
        self.assertEqual(self.resolve(start_date=f"{YEAR}-08-01"), (None, None))

    def test_with_the_previous_years_rain(self):
        write_archive(self.archive, LEAD_IN_DAYS, mark=True)
        lead_in_cfg, identity = self.resolve()
        self.assertEqual(lead_in_cfg, {"zarr_path": str(self.archive),
                                       "dates": [day.date().isoformat() for day in LEAD_IN_DAYS]})
        self.assertEqual(identity["archive"], f"{YEAR - 1}_{YEAR}/rainfall/rainfall_archive.zarr")


class RunoffLeadInOrderTests(_Files):
    """A pan-India run without the previous year's rain stops before it touches the year."""

    def test_the_record_stays_when_the_lead_in_is_missing(self):
        from django.test import override_settings

        self.year_dir.joinpath("rainfall").mkdir()
        hr.write_record(hr.runoff_record_path(self.year_dir), self.record())

        def resolve_boundary(args):
            args.boundary = args.microwatersheds = "boundary.geojson"

        hydro = mock.Mock(resolve_boundary=mock.Mock(side_effect=resolve_boundary))
        with override_settings(GPU_AVAILABLE=True), \
                mock.patch.object(runoff_gpu, "_ensure_default_inputs_exist"), \
                mock.patch.object(runoff_gpu, "_resolve_lulc_path", return_value=self.lulc), \
                mock.patch.object(runoff_gpu, "PAN_INDIA_RUNOFF_OUTPUT_ROOT", self.root / "runoff"), \
                mock.patch.object(runoff_gpu, "ensure_runoff_tehsil_watersheds"), \
                mock.patch.object(runoff_gpu, "_boundary_uses_watershed_root", return_value=True), \
                mock.patch.object(runoff_gpu, "_write_boundary_source_marker"), \
                mock.patch.object(runoff_gpu, "_boundary_bounds", return_value=(70.0, 10.0, 71.0, 11.0)), \
                mock.patch.object(runoff_gpu, "hydro_runoff", hydro):
            with self.assertRaisesRegex(FileNotFoundError, "needs the rain of"):
                runoff_gpu.run_runoff_gpu_local(pan_india=True, start_year=YEAR, end_year=YEAR + 1,
                                                overwrite=True)
        self.assertTrue(hr.runoff_record_path(self.year_dir).exists())
        hydro.modify_cfg.assert_not_called()


class BaseLayerSqliteLookupTests(_Files):
    """Tehsil clipping reads only its UIDs from base-layer GPKGs via an indexed SQLite lookup."""

    def _write_gpkg_base(self, year, is_annual, rows, *, create_index=False):
        import geopandas as gpd
        from shapely.geometry import box

        base = ghl._base_layer_path(self.root, year, is_annual=is_annual)
        base.parent.mkdir(parents=True, exist_ok=True)
        gdf = gpd.GeoDataFrame(
            rows,
            geometry=[box(70 + i * 0.01, 20, 70 + (i + 1) * 0.01, 20.01) for i in range(len(rows))],
            crs="EPSG:4326",
        )
        gdf.to_file(base, layer=ghl._base_layer_name(year, is_annual), driver="GPKG")
        if create_index:
            ghl._ensure_gpkg_uid_index(base)
        hr.write_record(
            hr.record_path_for(base),
            hr.base_layer_record(
                algorithm_version=ghl.LOCAL_ALGORITHM_VERSION,
                runoff_records=[self.record()],
            ),
        )
        return base

    def _watersheds(self, uids):
        import geopandas as gpd
        from shapely.geometry import box

        return gpd.GeoDataFrame(
            {"uid": uids},
            geometry=[box(70 + i * 0.01, 20, 70 + (i + 1) * 0.01, 20.01) for i in range(len(uids))],
            crs="EPSG:4326",
        )

    def test_fortnightly_clip_uses_sqlite_creates_index_and_handles_hyphens_and_duplicates(self):
        import sqlite3
        import geopandas as gpd

        periods = [key for _, _, key in ghl._build_periods(2017, is_annual=False)]
        rows = [
            {"uid": "20_1", **{k: json.dumps({"DeltaG": 1.0}) for k in periods}},
            {"uid": "20_2", **{k: json.dumps({"DeltaG": 2.0}) for k in periods}},
            # Duplicate uid: last row must win, matching drop_duplicates(keep="last").
            {"uid": "20_2", **{k: json.dumps({"DeltaG": 9.0}) for k in periods}},
            {"uid": "20_other", **{k: json.dumps({"DeltaG": 99.0}) for k in periods}},
        ]
        base = self._write_gpkg_base(2017, is_annual=False, rows=rows)
        watersheds = self._watersheds(["20_2", "20_1"])

        with mock.patch.object(
            ghl, "load_precomputed_watersheds", return_value=(watersheds, "mock")
        ), mock.patch.object(
            ghl.gpd, "read_file", side_effect=AssertionError("should not read full GPKG")
        ):
            result = ghl._run_clip_hydrology_area_from_base_layers(
                state="s", district="d", block="b", start_year=2017, end_year=2017,
                is_annual=False, output_base_dir=self.root / "out", base_layer_root=self.root,
                push_to_geoserver=False, sync_layer_metadata=False,
            )

        with sqlite3.connect(str(base)) as conn:
            self.assertTrue(ghl._gpkg_has_uid_index(conn, ghl._base_layer_name(2017, False)))

        out = gpd.read_file(result["output"])
        self.assertEqual(list(out["uid"]), ["20_2", "20_1"])
        self.assertEqual(json.loads(out.loc[0, periods[0]])["DeltaG"], 9.0)
        self.assertEqual(json.loads(out.loc[1, periods[0]])["DeltaG"], 1.0)

    def test_annual_clip_chunks_uids_and_preserves_yield_and_net_columns(self):
        import geopandas as gpd

        for year in range(2017, 2022):
            col = ghl._year_key(year)
            rows = [
                {"uid": f"u_{i}", col: json.dumps({"DeltaG": float(i), "WellDepth": 1.0 if i != 3 else None}),
                 "weighted_avg_yeild": 0.05 if i != 3 else None}
                for i in range(5)
            ]
            self._write_gpkg_base(year, is_annual=True, rows=rows)

        watersheds = self._watersheds(["u_4", "u_3", "u_1", "u_0", "u_2"])
        with mock.patch.object(ghl, "GPKG_SQLITE_IN_BATCH_SIZE", 2), \
                mock.patch.object(ghl, "load_precomputed_watersheds", return_value=(watersheds, "mock")), \
                mock.patch.object(ghl.gpd, "read_file", side_effect=AssertionError("should not read full GPKG")):
            result = ghl._run_clip_hydrology_area_from_base_layers(
                state="s", district="d", block="b", start_year=2017, end_year=2021,
                is_annual=True, output_base_dir=self.root / "out", base_layer_root=self.root,
                push_to_geoserver=False, sync_layer_metadata=False,
            )

        out = gpd.read_file(result["output"]).set_index("uid")
        self.assertEqual(list(out.index), ["u_4", "u_3", "u_1", "u_0", "u_2"])
        self.assertAlmostEqual(out.loc["u_4", "Net2017_22"], 5.0)
        self.assertTrue(pd.isna(out.loc["u_3", "Net2017_22"]))
        self.assertTrue(pd.isna(out.loc["u_3", "weighted_avg_yeild"]))
        self.assertAlmostEqual(out.loc["u_1", "weighted_avg_yeild"], 0.05)

    def test_integer_uid_and_read_only_gpkg_still_work(self):
        import os

        rows = [
            {"uid": 101, "2017_2018": json.dumps({"DeltaG": 4.0, "WellDepth": 0.5}), "weighted_avg_yeild": 0.02},
            {"uid": 102, "2017_2018": json.dumps({"DeltaG": 5.0, "WellDepth": 0.6}), "weighted_avg_yeild": 0.03},
        ]
        base = self._write_gpkg_base(2017, is_annual=True, rows=rows, create_index=False)
        os.chmod(base, 0o444)
        try:
            frame, cols = ghl._read_base_layer_rows(
                base, ["102", "101"], ["2017_2018"], is_annual=True, include_yield=True
            )
        finally:
            os.chmod(base, 0o644)
        self.assertEqual(cols, ["2017_2018", "weighted_avg_yeild"])
        self.assertEqual(set(frame.index), {"101", "102"})
        self.assertEqual(json.loads(frame.loc["102", "2017_2018"])["DeltaG"], 5.0)

    def test_missing_columns_and_missing_uids_raise_expected_errors(self):
        base = self._write_gpkg_base(
            2017, is_annual=True, rows=[{"uid": "u_1", "wrong_col": "x"}]
        )
        with self.assertRaisesRegex(ValueError, "missing columns"):
            ghl._read_base_layer_rows(
                base, ["u_1"], ["2017_2018"], is_annual=True, include_yield=True
            )

        self._write_gpkg_base(
            2017, is_annual=True, rows=[{"uid": "u_1", "2017_2018": json.dumps({"DeltaG": 1.0})}]
        )
        watersheds = self._watersheds(["u_1", "u_missing"])
        with mock.patch.object(ghl, "load_precomputed_watersheds", return_value=(watersheds, "mock")):
            with self.assertRaisesRegex(FileNotFoundError, "missing 1 watershed UIDs"):
                ghl._run_clip_hydrology_area_from_base_layers(
                    state="s", district="d", block="b", start_year=2017, end_year=2017,
                    is_annual=True, output_base_dir=self.root / "out", base_layer_root=self.root,
                    push_to_geoserver=False, sync_layer_metadata=False,
                )
