"""aoi_finalize: the manifest, the per-dataset summary, the Excel summary and
the run's final state."""

import logging

from django.utils import timezone

from aoi import data, excel, registry
from aoi.models import Aoi, AoiFile, AoiRun, AoiStep
from aoi.steps import StepContext, StepResult, write_json

logger = logging.getLogger(__name__)
EXCEL_PATH = ("outputs", "aoi_summary.xlsx")


def final_state(steps) -> str:
    """completed: no dataset failed; partial: some did; failed: all did.
    A dataset with nothing over the AOI (skipped) is a result, not a failure."""
    datasets = [s for s in steps if s.dataset not in (registry.OVERLAP_STEP, registry.FINALIZE_STEP)]
    overlap = next((s for s in steps if s.dataset == registry.OVERLAP_STEP), None)
    succeeded = [s for s in datasets if s.state in (AoiStep.State.SUCCESS, AoiStep.State.SKIPPED)]
    if datasets and not succeeded:
        return AoiRun.State.FAILED
    if len(succeeded) == len(datasets) and (overlap is None or overlap.state == AoiStep.State.SUCCESS):
        return AoiRun.State.COMPLETED
    return AoiRun.State.PARTIAL


def step_summaries(steps) -> dict:
    return {
        s.dataset: {"state": s.state, "message": s.message,
                    "outputs": (s.result or {}).get("summary", {}).get("outputs", [])}
        for s in steps if s.dataset not in (registry.OVERLAP_STEP, registry.FINALIZE_STEP)
    }


def write_data(ctx: StepContext, summary: dict):
    """outputs/aoi_data.json: the AOI's facts, what each dataset of the run
    gave, and the whole answer of /data/ (aoi_data, aoi_units, ...)."""
    aoi = ctx.aoi
    try:
        answer = data.data_payload(aoi)
    except data.NotGenerated:
        answer = {"aoi_data": {}, "aoi_units": {}}
    path = ctx.path("outputs", "aoi_data.json")
    write_json(path, {
        "aoi_uid": aoi.uid,
        "name": aoi.name,
        "area_sqkm": aoi.area_sqkm,
        "bbox": aoi.bbox,
        "details": aoi.details,
        "datasets": summary,
        **answer,
    })
    return ctx.record(path, registry.FINALIZE_STEP, "aoi_data", AoiFile.Kind.JSON)


def write_excel(ctx: StepContext, steps):
    """outputs/aoi_summary.xlsx from the run's steps, recorded as the AOI's file."""
    path = ctx.path(*EXCEL_PATH)
    try:
        sheets = excel.build(ctx.aoi, steps, ctx.folder, path)
    except Exception:
        logger.exception("Excel summary for AOI %s failed", ctx.aoi.uid)
        path.unlink(missing_ok=True)
        AoiFile.objects.filter(aoi=ctx.aoi, path="/".join(EXCEL_PATH)).delete()
        raise
    return ctx.record(
        path, registry.FINALIZE_STEP, "aoi_summary", AoiFile.Kind.EXCEL,
        properties={"corestack:sheets": sheets},
    )


def write_manifest(ctx: StepContext, versions: dict) -> None:
    write_json(ctx.path("manifest.json"), {
        "aoi_uid": ctx.aoi.uid,
        "run_uid": ctx.run.uid,
        "created_at": timezone.now().isoformat(),
        "data_versions": versions,
        "files": [
            {"path": f.path, "dataset": f.dataset, "year": f.year, "size_bytes": f.size_bytes,
             "sha256": f.sha256}
            for f in AoiFile.objects.filter(aoi=ctx.aoi).order_by("path")
        ],
    })


NEVER_RAN = (
    "This step never ran: a step it depends on failed, or the Airflow DAG has no "
    "task for it (regenerate the DAG with manage.py aoi_build_dag after adding a layer)."
)


def run(ctx: StepContext, layer=None) -> StepResult:
    # Finalize runs after every other step was given its turn, so a step still
    # pending was never started (a layer newer than the deployed DAG).
    ctx.run.steps.exclude(pk=ctx.step.pk).filter(state=AoiStep.State.PENDING).update(
        state=AoiStep.State.FAILED, message=NEVER_RAN, ended_at=timezone.now()
    )
    steps = list(ctx.run.steps.exclude(pk=ctx.step.pk))
    versions = {s.dataset: (s.result or {}).get("summary", {}).get("inputs", {}) for s in steps}
    summary = step_summaries(steps)

    aoi = ctx.aoi
    data_file, data_item = write_data(ctx, summary)
    files, items = [data_file], [data_item]
    excel_error = ""
    try:
        excel_file, excel_item = write_excel(ctx, steps)
        files.append(excel_file)
        items.append(excel_item)
    except Exception as exc:  # noqa: BLE001
        # The workbook is a convenience: the run's data stands without it.
        excel_error = f"The Excel summary could not be written: {exc}"
    write_manifest(ctx, versions)

    state = final_state(steps)
    now = timezone.now()
    AoiRun.objects.filter(pk=ctx.run.pk).update(state=state, ended_at=now)
    aoi.data_versions = versions
    aoi.status = {
        AoiRun.State.COMPLETED: Aoi.Status.COMPLETED,
        AoiRun.State.PARTIAL: Aoi.Status.PARTIAL,
        AoiRun.State.FAILED: Aoi.Status.FAILED,
    }[state]
    aoi.save(update_fields=["data_versions", "status", "updated_at"])
    return StepResult(
        state=AoiStep.State.SUCCESS,
        message=excel_error,
        summary={"run_state": state},
        files=files,
        stac_items=items,
    )
