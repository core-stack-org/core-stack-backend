import json
import os

from django.http import JsonResponse
from django.utils import timezone
from rest_framework.decorators import api_view, schema
from rest_framework.response import Response

from moderation.tasks import sync_odk_data_task
from moderation.views import sync_odk_to_csdb
from .utils.utils import MODEL_FIELD_EXTRACTORS
from .views import (
    FETCH_FIELD_MAP,
    SubmissionsOfPlan,
    DemandValidator,
)
from .utils.form_mapping import model_map


@api_view(["GET"])
@schema(None)
def get_paginated_submissions(request, form, plan_id):
    page = request.GET.get("page")

    mapping = {
        "Settlement": SubmissionsOfPlan.get_settlement,
        "Well": SubmissionsOfPlan.get_well,
        "Waterbody": SubmissionsOfPlan.get_waterbody,
        "Groundwater": SubmissionsOfPlan.get_groundwater,
        "Agri": SubmissionsOfPlan.get_agri,
        "Livelihood": SubmissionsOfPlan.get_livelihood,
        "Crop": SubmissionsOfPlan.get_crop,
        "Agri Maintenance": SubmissionsOfPlan.get_agri_maintenance,
        "GroundWater Maintenance": SubmissionsOfPlan.get_gw_maintenance,
        "Surface Water Body Maintenance": SubmissionsOfPlan.get_swb_maintenance,
        "Surface Water Body Remotely Sensed Maintenance": SubmissionsOfPlan.get_swb_rs_maintenance,
        "Agrohorticulture": SubmissionsOfPlan.get_agrohorticulture,
    }

    if form not in mapping:
        return JsonResponse({"error": "Invalid form name"}, status=400)

    result = mapping[form](plan_id, page)
    return JsonResponse(result, safe=False)


@api_view(["GET"])
@schema(None)
def get_form_names(request):
    forms_path = os.path.join(os.path.dirname(__file__), "utils", "forms.json")
    with open(forms_path, "r") as file:
        data = json.load(file)
    return JsonResponse({"forms": data["Forms"]}, safe=False)


@api_view(["PUT"])
@schema(None)
def update_submission(request, form_name, uuid):
    Model = model_map.get(form_name)
    if not Model:
        return Response({"success": False, "message": "Invalid form"}, status=400)
    field_name = FETCH_FIELD_MAP.get(Model)
    if not field_name:
        return Response(
            {"success": False, "message": "No JSON field configured"},
            status=400,
        )
    try:
        obj = Model.objects.get(uuid=uuid)
    except Model.DoesNotExist:
        return Response({"success": False, "message": "Not found"}, status=404)

    existing_data = getattr(obj, field_name) or {}
    if not obj.is_moderated:
        obj.data_before_moderation = existing_data.copy()

    update_payload = request.data.get("data", request.data)
    existing_data.update(update_payload)
    setattr(obj, field_name, existing_data)

    obj.is_moderated = True
    obj.moderated_at = timezone.now()
    obj.moderated_by = request.user if request.user.is_authenticated else None
    obj.moderation_reason = (
        request.data.get("moderation_reason") or obj.moderation_reason
    )

    update_fields = [
        field_name,
        "is_moderated",
        "moderated_at",
        "moderated_by",
        "moderation_reason",
        "data_before_moderation",
    ]

    extractor = MODEL_FIELD_EXTRACTORS.get(Model)
    if extractor:
        model_fields = extractor(existing_data)
        for attr, value in model_fields.items():
            setattr(obj, attr, value)
        update_fields.extend(model_fields.keys())

    obj.save(update_fields=update_fields)
    return Response({"success": True})


@api_view(["DELETE"])
@schema(None)
def delete_submission(request, form_name, uuid):
    Model = model_map.get(form_name)
    if not Model:
        return Response({"success": False, "message": "Invalid form"}, status=400)

    try:
        obj = Model.objects.get(uuid=uuid)
        obj.is_deleted = True
        obj.deleted_at = timezone.now()
        obj.deleted_by = request.user if request.user.is_authenticated else None
        obj.save(update_fields=["is_deleted", "deleted_at", "deleted_by"])
        return Response({"success": True})
    except Model.DoesNotExist:
        return Response({"success": False, "message": "Not found"}, status=404)


@api_view(["POST"])
@schema(None)
def trigger_odk_sync(request):

    async_mode = request.query_params.get("async", "true").lower() == "true"

    if async_mode:
        task = sync_odk_data_task.delay()
        return Response(
            {"status": "queued", "task_id": task.id, "message": "ODK sync task queued"}
        )
    else:
        result = sync_odk_to_csdb()
        return Response({"status": "completed", "result": str(result)})


@api_view(["GET"])
@schema(None)
def site_paln(request):
    plan_id = request.query_params.get("plan_id")
    district = request.query_params.get("district").lower()
    block = request.query_params.get("block").lower()
    layer_type = request.query_params.get("layer_type").lower()
    plan_site = DemandValidator.plan_sites(
        plan_number=plan_id, district=district, block=block, layer_type=layer_type
    )
    return JsonResponse(plan_site, safe=False)


@api_view(["GET"])
@schema(None)
def site_validate(request):
    lat = request.query_params.get("lat")
    lon = request.query_params.get("lon")
    structure_type = request.query_params.get("structure_type")
    lulc_class = request.query_params.get("lulc_class")
    validate_site = DemandValidator.validate_site(
        lat=lat, lon=lon, structure_type=structure_type, lulc_class=lulc_class
    )
    return JsonResponse(validate_site, safe=False)
