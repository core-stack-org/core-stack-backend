"""
Starting AOI runs. The aoi container never computes: it records the run and
its steps, then hands the run to Airflow (AIRFLOW_API_BASE set) or to
aoi-worker's local runner (empty).
"""

import logging

import requests
from django.conf import settings
from django.db import transaction
from django.utils import timezone

from aoi import registry
from aoi.models import Aoi, AoiRun, AoiStep

logger = logging.getLogger(__name__)
HTTP_TIMEOUT_S = 15


class DispatchError(RuntimeError):
    pass


def start_run(aoi: Aoi, datasets, start_year=None, end_year=None) -> AoiRun:
    steps = registry.step_order(datasets)
    executor = "airflow" if settings.AIRFLOW_API_BASE else "local"
    with transaction.atomic():
        run = AoiRun.objects.create(
            aoi=aoi,
            datasets=steps[1:-1],
            start_year=start_year,
            end_year=end_year,
            executor=executor,
        )
        AoiStep.objects.bulk_create([AoiStep(run=run, dataset=d) for d in steps])
        Aoi.objects.filter(pk=aoi.pk).update(status=Aoi.Status.QUEUED, updated_at=timezone.now())
        aoi.status = Aoi.Status.QUEUED
        transaction.on_commit(lambda: dispatch(run))
    return run


def dispatch(run: AoiRun) -> None:
    try:
        if run.executor == "airflow":
            run_id = trigger_airflow(run)
            AoiRun.objects.filter(pk=run.pk).update(airflow_run_id=run_id)
        else:
            submit_local(run)
    except DispatchError as exc:
        logger.error("Run %s was not dispatched: %s", run.uid, exc)
        from aoi.executor import fail_unfinished

        fail_unfinished(run, f"The run could not be started: {exc}")


def airflow_conf(run: AoiRun) -> dict:
    aoi = run.aoi
    return {
        "project_id": aoi.project.uid if aoi.project_id else None,
        "aoi_uid": aoi.uid,
        "run_uid": run.uid,
        "aoi_geometry_path": str(aoi.geometry_path),
        "years": {"start": run.start_year, "end": run.end_year},
        "targets": run.datasets,
        "visibility": aoi.visibility,
        "step_url": f"{settings.AOI_WORKER_URL}/api/v1/aoi/steps/{{dataset}}/",
        "callback_url": f"{settings.CORESTACK_API_BASE}/api/v1/aoi/runs/{run.uid}/callback/",
    }


def airflow_auth():
    if not settings.AIRFLOW_USERNAME:
        return None
    return (settings.AIRFLOW_USERNAME, settings.AIRFLOW_PASSWORD)


def trigger_airflow(run: AoiRun) -> str:
    dag_run_id = f"aoi__{run.uid}"
    url = f"{settings.AIRFLOW_API_BASE}/api/v1/dags/{settings.AIRFLOW_DAG_ID}/dagRuns"
    try:
        response = requests.post(
            url,
            json={"dag_run_id": dag_run_id, "conf": airflow_conf(run)},
            auth=airflow_auth(),
            timeout=HTTP_TIMEOUT_S,
        )
    except requests.RequestException as exc:
        raise DispatchError(f"Airflow is unreachable ({type(exc).__name__})") from exc
    if response.status_code not in (200, 201):
        raise DispatchError(f"Airflow answered {response.status_code}")
    return response.json().get("dag_run_id", dag_run_id)


def stop_airflow_run(dag_run_id: str) -> bool:
    """Mark a DAG run failed (its AOI was deleted). Airflow then schedules none of
    its tasks and stops those running; the step one of them asked aoi-worker for
    stops at its next check (StepContext.check_cancelled). True when stopped."""
    if not settings.AIRFLOW_API_BASE or not dag_run_id:
        return False
    url = f"{settings.AIRFLOW_API_BASE}/api/v1/dags/{settings.AIRFLOW_DAG_ID}/dagRuns/{dag_run_id}"
    try:
        response = requests.patch(url, json={"state": "failed"}, auth=airflow_auth(), timeout=HTTP_TIMEOUT_S)
    except requests.RequestException as exc:
        # The run still winds down by itself: its remaining steps are skipped.
        logger.warning("Could not stop DAG run %s: %s", dag_run_id, type(exc).__name__)
        return False
    if response.status_code != 200:
        logger.warning("Airflow refused to stop DAG run %s: %s", dag_run_id, response.status_code)
        return False
    logger.info("Stopped DAG run %s", dag_run_id)
    return True


def submit_local(run: AoiRun) -> None:
    url = f"{settings.AOI_WORKER_URL}/api/v1/aoi/runs/{run.uid}/execute/"
    try:
        response = requests.post(
            url, headers={"X-Service-Token": settings.AOI_SERVICE_TOKEN}, timeout=HTTP_TIMEOUT_S
        )
    except requests.RequestException as exc:
        raise DispatchError(f"aoi-worker is unreachable ({type(exc).__name__})") from exc
    if response.status_code != 202:
        raise DispatchError(f"aoi-worker answered {response.status_code}")


def worker_datasets() -> dict | None:
    """Base-layer availability; only aoi-worker mounts the base layers."""
    try:
        response = requests.get(
            f"{settings.AOI_WORKER_URL}/api/v1/aoi/datasets/",
            headers={"X-Service-Token": settings.AOI_SERVICE_TOKEN},
            timeout=HTTP_TIMEOUT_S,
        )
        response.raise_for_status()
        return response.json()["data"]
    except (requests.RequestException, KeyError, ValueError) as exc:
        logger.warning("Dataset availability unavailable from aoi-worker: %s", exc)
        return None
