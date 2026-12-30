"""
Running AOI steps inside aoi-worker.

execute_step is what Airflow's task for a dataset calls. It is idempotent per
run and dataset: a finished step returns its stored result, and a retry that
arrives while the first try still runs in this process waits for that try
instead of starting a second one. A "running" step owned by another process
died with it (aoi-worker runs one gunicorn process), so it runs again.

With AIRFLOW_API_BASE empty, LocalRunner plays Airflow's part: one run at a
time, each step in the DAG's order. recover() runs when aoi-worker starts.
"""

import logging
import queue
import shutil
import threading
import time
import traceback
import uuid
from datetime import timedelta

from django.conf import settings
from django.db import close_old_connections, connection, transaction
from django.utils import timezone

from aoi import registry
from aoi.geometry import read_aoi_geometry
from aoi.models import Aoi, AoiRun, AoiStep
from aoi.steps import (
    StepCancelled,
    StepContext,
    StepResult,
    clip,
    derived,
    finalize,
    lookup,
    overlap,
    rows,
    villages,
)

logger = logging.getLogger(__name__)

METHODS = {"raster_clip": clip.raster_clip, "vector_clip": clip.vector_clip, "mws_lookup": lookup.mws_lookup,
           "cropping_intensity": derived.cropping_intensity, "change_detection": derived.change_detection,
           "tree_health": derived.tree_health, "tree_overall_change": derived.tree_overall_change,
           "zone_of_influence": derived.zone_of_influence, "terrain_clusters": derived.terrain_clusters,
           "terrain_lulc": derived.terrain_lulc, "drainage_density": derived.drainage_density,
           "facility_distance": derived.facility_distance, "village_data": villages.village_data}
WAIT_POLL_S = 5
ACTIVE_RUN_STATES = (AoiRun.State.QUEUED, AoiRun.State.RUNNING)
# This process; a step marked running by any other one is no longer running.
BOOT_ID = uuid.uuid4().hex


class StepNotFound(LookupError):
    pass


def step_function(dataset: str):
    if dataset == registry.OVERLAP_STEP:
        return overlap.run, None
    if dataset == registry.FINALIZE_STEP:
        return finalize.run, None
    layer = registry.aoi_layers().get(dataset)
    if layer is None:
        raise StepNotFound(f"Unknown dataset {dataset}")
    return METHODS[layer.method], layer


def step_response(step: AoiStep) -> dict:
    result = step.result or {}
    return {
        "status": step.state,
        "message": step.message,
        "asset_id": result.get("asset_id", []),
        "stac_items": result.get("stac_items", []),
    }


def execute_step(run_uid: str, dataset: str) -> dict:
    try:
        run = AoiRun.objects.select_related("aoi", "aoi__project").get(uid=run_uid)
    except AoiRun.DoesNotExist as exc:
        raise StepNotFound(f"Unknown run {run_uid}") from exc
    function, layer = step_function(dataset)
    timeout = timedelta(seconds=settings.AOI_STEP_TIMEOUT_S)

    with transaction.atomic():
        try:
            step = AoiStep.objects.select_for_update().get(run=run, dataset=dataset)
        except AoiStep.DoesNotExist as exc:
            raise StepNotFound(f"Run {run_uid} has no step {dataset}") from exc
        if step.state in (AoiStep.State.SUCCESS, AoiStep.State.SKIPPED):
            return step_response(step)
        in_flight = (
            step.state == AoiStep.State.RUNNING
            and step.runner == BOOT_ID
            and step.started_at
            and timezone.now() - step.started_at < timeout
        )
        if not in_flight:
            step.state = AoiStep.State.RUNNING
            step.runner = BOOT_ID
            step.attempts += 1
            step.started_at = timezone.now()
            step.ended_at = None
            step.message = ""
            step.save(update_fields=["state", "runner", "attempts", "started_at", "ended_at", "message"])

    if in_flight:
        return _wait_for(step, timeout)

    _mark_started(run)
    try:
        if run.aoi.deleted_at:
            raise StepCancelled("The AOI was deleted")
        ctx = StepContext(
            aoi=run.aoi, run=run, step=step, geometry=read_aoi_geometry(run.aoi.geometry_path)
        )
        result: StepResult = function(ctx, layer) if layer else function(ctx)
        if layer and result.state == AoiStep.State.SUCCESS:
            note = rows.save(ctx, layer, result.summary.get("outputs", []))
            result.message = "; ".join(m for m in (result.message, note) if m)
        step.state = result.state
        step.message = result.message[:4000]
        step.result = result.as_dict()
        step.log_tail = ""
    except StepCancelled as exc:
        logger.info("AOI step %s of run %s stopped: %s", dataset, run_uid, exc)
        step.state = AoiStep.State.SKIPPED
        step.message = str(exc)
        step.log_tail = ""
    except Exception as exc:  # any failure is the step's, recorded for the user
        logger.exception("AOI step %s failed for run %s", dataset, run_uid)
        step.state = AoiStep.State.FAILED
        step.message = f"{type(exc).__name__}: {exc}"[:4000]
        step.log_tail = traceback.format_exc()[-8000:]
    step.ended_at = timezone.now()
    # Only while the step is still this process's: a delete or a run that ended
    # meanwhile closed it, and that record stands.
    mine = AoiStep.objects.filter(pk=step.pk, state=AoiStep.State.RUNNING, runner=BOOT_ID)
    try:
        mine.update(state=step.state, message=step.message, result=step.result,
                    log_tail=step.log_tail, ended_at=step.ended_at)
    except Exception as exc:  # never leave a step "running" because its record failed
        logger.exception("Could not record step %s of run %s", dataset, run_uid)
        mine.update(
            state=AoiStep.State.FAILED,
            message=f"The step's result could not be recorded: {type(exc).__name__}"[:4000],
            result={},
            log_tail=traceback.format_exc()[-8000:],
            ended_at=step.ended_at,
        )
    step.refresh_from_db()
    if Aoi.objects.filter(pk=run.aoi_id, deleted_at__isnull=False).exists():
        # Deleted while this step ran: drop what it wrote.
        shutil.rmtree(run.aoi.folder, ignore_errors=True)
    return step_response(step)


def _mark_started(run: AoiRun) -> None:
    now = timezone.now()
    AoiRun.objects.filter(pk=run.pk, state=AoiRun.State.QUEUED).update(
        state=AoiRun.State.RUNNING, started_at=now
    )
    Aoi.objects.filter(pk=run.aoi_id, status=Aoi.Status.QUEUED).update(
        status=Aoi.Status.RUNNING, updated_at=now
    )


def recover() -> list[str]:
    """When aoi-worker starts: steps marked running died with the last process,
    and unfinished runs go on under the executor now configured (a run the
    local runner held is handed to Airflow, and back). Returns the run uids
    handed over; LocalRunner.start() queues its own."""
    global BOOT_ID
    BOOT_ID = uuid.uuid4().hex  # new even when gunicorn forks a preloaded app
    executor = "airflow" if settings.AIRFLOW_API_BASE else "local"
    interrupted = AoiStep.objects.filter(state=AoiStep.State.RUNNING)
    interrupted.filter(run__state__in=ACTIVE_RUN_STATES).update(
        state=AoiStep.State.PENDING, started_at=None, message="Interrupted by a restart; runs again"
    )
    interrupted.update(
        state=AoiStep.State.FAILED, ended_at=timezone.now(),
        message="Interrupted by a restart after its run had ended",
    )
    moved = list(
        AoiRun.objects.filter(state__in=ACTIVE_RUN_STATES, aoi__deleted_at__isnull=True)
        .exclude(executor=executor)
        .values_list("uid", flat=True)
    )
    AoiRun.objects.filter(uid__in=moved).update(executor=executor, airflow_run_id="")
    if executor == "airflow":
        from aoi import orchestration

        for run in AoiRun.objects.filter(uid__in=moved).select_related("aoi", "aoi__project"):
            logger.info("Handing run %s to Airflow", run.uid)
            orchestration.dispatch(run)
    return moved


def _wait_for(step: AoiStep, timeout: timedelta) -> dict:
    deadline = time.monotonic() + timeout.total_seconds()
    while time.monotonic() < deadline:
        time.sleep(WAIT_POLL_S)
        step.refresh_from_db()
        if step.state in AoiStep.DONE_STATES:
            break
    return step_response(step)


def fail_unfinished(run: AoiRun, message: str) -> None:
    """For a run that ended before every step ran (e.g. the DAG failed)."""
    with transaction.atomic():
        now = timezone.now()
        run.steps.filter(state__in=[AoiStep.State.PENDING, AoiStep.State.RUNNING]).update(
            state=AoiStep.State.FAILED, message=message, ended_at=now
        )
        state = finalize.final_state(list(run.steps.all()))
        AoiRun.objects.filter(pk=run.pk).update(state=state, ended_at=now, message=message)
        Aoi.objects.filter(pk=run.aoi_id).update(
            status=Aoi.Status.FAILED if state == AoiRun.State.FAILED else Aoi.Status.PARTIAL,
            updated_at=now,
        )


class LocalRunner:
    """Airflow's part when AIRFLOW_API_BASE is empty: one run at a time."""

    def __init__(self):
        self._queue = queue.Queue()
        self._started = False
        self._lock = threading.Lock()

    def submit(self, run_uid: str) -> None:
        self.start()
        self._queue.put(run_uid)

    def start(self) -> None:
        with self._lock:
            if self._started:
                return
            self._started = True
            # Runs a restart cut short start again (recover() reset their steps).
            unfinished = AoiRun.objects.filter(
                executor="local", state__in=ACTIVE_RUN_STATES, aoi__deleted_at__isnull=True
            )
            for uid in unfinished.order_by("created_at").values_list("uid", flat=True):
                self._queue.put(uid)
            threading.Thread(target=self._loop, name="aoi-local-runner", daemon=True).start()

    def _loop(self) -> None:
        while True:
            run_uid = self._queue.get()
            close_old_connections()
            try:
                self.run(run_uid)
            except Exception:
                logger.exception("Local run %s failed", run_uid)
            finally:
                connection.close()

    @staticmethod
    def run(run_uid: str) -> None:
        run = AoiRun.objects.get(uid=run_uid)
        if run.state not in (AoiRun.State.QUEUED, AoiRun.State.RUNNING):
            return
        for dataset in run.steps.order_by("id").values_list("dataset", flat=True):
            # Like an Airflow task: one step's error never stops the others.
            try:
                execute_step(run_uid, dataset)
            except Exception:
                logger.exception("Step %s of run %s did not finish", dataset, run_uid)
        run.refresh_from_db()
        if run.state in (AoiRun.State.QUEUED, AoiRun.State.RUNNING):
            fail_unfinished(run, "The run ended before its last step")


local_runner = LocalRunner()
