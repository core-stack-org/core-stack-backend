"""aoi-worker's endpoints: called only by Airflow and the aoi container, with the service token."""

from django.conf import settings
from rest_framework.decorators import api_view, authentication_classes, permission_classes
from rest_framework.permissions import IsAuthenticated

from aoi import registry
from aoi.auth import ServiceTokenAuthentication
from aoi.executor import StepNotFound, execute_step, local_runner
from aoi.models import AoiRun
from aoi.responses import error, ok


@api_view(["POST"])
@authentication_classes([ServiceTokenAuthentication])
@permission_classes([IsAuthenticated])
def step(request, dataset):
    """Run one step of a run; Airflow's task for that dataset calls this."""
    run_uid = request.data.get("run_uid")
    if not run_uid:
        return error("run_uid is required", 400)
    try:
        return ok(execute_step(run_uid, dataset))
    except StepNotFound as exc:
        return error(str(exc), 404)


@api_view(["POST"])
@authentication_classes([ServiceTokenAuthentication])
@permission_classes([IsAuthenticated])
def execute(request, run_uid):
    """Queue a run on the local runner (only when Airflow is not configured)."""
    if settings.AIRFLOW_API_BASE:
        return error("Runs go through Airflow on this deployment", 409)
    if not AoiRun.objects.filter(uid=run_uid, executor="local").exists():
        return error("Unknown run", 404)
    local_runner.submit(run_uid)
    return ok({"run_uid": run_uid, "queued": True}, 202)


@api_view(["GET"])
@authentication_classes([ServiceTokenAuthentication])
@permission_classes([IsAuthenticated])
def datasets(request):
    layers = {
        layer_id: {**layer.as_dict(), **layer.availability()}
        for layer_id, layer in registry.aoi_layers().items()
    }
    overlap = {}
    for name in ("villages", "watersheds"):
        inp = registry.overlap_input(name)
        overlap[name] = bool(inp and inp.exists)
    return ok({"layers": layers, "overlap": overlap})
