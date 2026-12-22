from collections import defaultdict

from django.db.models import Count, Q

from .mapping import (
    IRRIGATION_STRUCTURE_REVERSE_MAPPING,
    RECHARGE_STRUCTURE_REVERSE_MAPPING,
    RS_WATER_STRUCTIRE_REVERSE_MAPPING,
    WATER_STRUCTURE_REVERSE_MAPPING,
    classify_demand_type,
)
from .models import (
    DEMAND_STATUS_CHOICES,
    DPR_STATUS_CHOICES,
    DPR_Report,
    DPRStatusHistory,
    Agri_maintenance,
    GW_maintenance,
    ODK_agri,
    ODK_agrohorticulture,
    ODK_crop,
    ODK_groundwater,
    ODK_livelihood,
    ODK_settlement,
    ODK_waterbody,
    ODK_well,
    SWB_RS_maintenance,
    SWB_maintenance,
)
from .utils import ensure_str, format_text, get_waterbody_repair_activities


def _active_settlements(plan_id):
    return (
        ODK_settlement.objects.filter(plan_id=plan_id)
        .exclude(status_re="rejected")
        .exclude(is_deleted=True)
    )


def _active_qs(model, plan_id, data_field=None):
    qs = model.objects.filter(plan_id=plan_id).exclude(is_deleted=True)
    if data_field:
        qs = qs.exclude(status_re="rejected")
    return qs


# ---------------------------------------------------------------------------
# Summary
# ---------------------------------------------------------------------------


def get_dpr_summary(plan_id):
    pid = str(plan_id)
    return {
        "plan_id": plan_id,
        "sections": {
            "settlements": _active_settlements(pid).count(),
            "crops": ODK_crop.objects.filter(plan_id=pid)
            .exclude(status_re="rejected")
            .exclude(is_deleted=True)
            .count(),
            "wells": ODK_well.objects.filter(plan_id=pid)
            .exclude(status_re="rejected")
            .exclude(is_deleted=True)
            .count(),
            "waterbodies": ODK_waterbody.objects.filter(plan_id=pid)
            .exclude(status_re="rejected")
            .exclude(is_deleted=True)
            .count(),
            "maintenance": {
                "gw": GW_maintenance.objects.filter(plan_id=pid)
                .exclude(is_deleted=True)
                .count(),
                "agri": Agri_maintenance.objects.filter(plan_id=pid)
                .exclude(is_deleted=True)
                .count(),
                "swb": SWB_maintenance.objects.filter(plan_id=pid)
                .exclude(is_deleted=True)
                .count(),
                "swb_rs": SWB_RS_maintenance.objects.filter(plan_id=pid)
                .exclude(is_deleted=True)
                .count(),
            },
            "nrm_works": {
                "recharge": ODK_groundwater.objects.filter(plan_id=pid)
                .exclude(status_re="rejected")
                .exclude(is_deleted=True)
                .count(),
                "irrigation": ODK_agri.objects.filter(plan_id=pid)
                .exclude(status_re="rejected")
                .exclude(is_deleted=True)
                .count(),
            },
            "livelihood": ODK_livelihood.objects.filter(plan_id=pid)
            .exclude(status_re="rejected")
            .exclude(is_deleted=True)
            .count(),
            "agrohorticulture": ODK_agrohorticulture.objects.filter(plan_id=pid)
            .exclude(status_re="rejected")
            .exclude(is_deleted=True)
            .count(),
        },
    }


# ---------------------------------------------------------------------------
# Section A – Team Details
# ---------------------------------------------------------------------------


def get_team_details(plan):
    return {
        "organization": plan.organization.name if plan.organization else None,
        "project": plan.project.name if plan.project else None,
        "plan": plan.plan,
        "facilitator": plan.facilitator_name,
        "process": "PRA, Gram Sabha, Transect Walk, GIS Mapping",
    }


# ---------------------------------------------------------------------------
# Section B – Village Brief
# ---------------------------------------------------------------------------


def get_village_brief(plan):
    pid = str(plan.id)
    return {
        "village_name": plan.village_name,
        "gram_panchayat": plan.gram_panchayat,
        "tehsil": plan.tehsil_soi.tehsil_name if plan.tehsil_soi else None,
        "district": plan.district_soi.district_name if plan.district_soi else None,
        "state": plan.state_soi.state_name if plan.state_soi else None,
        "total_settlements": _active_settlements(pid).count(),
        "latitude": float(plan.latitude) if plan.latitude else None,
        "longitude": float(plan.longitude) if plan.longitude else None,
    }


# ---------------------------------------------------------------------------
# Section C – Socio-Economic Profile
# ---------------------------------------------------------------------------


def _settlements_queryset(plan_id):
    return (
        _active_settlements(str(plan_id))
        .only(
            "settlement_id",
            "settlement_name",
            "number_of_households",
            "largest_caste",
            "smallest_caste",
            "settlement_status",
            "data_settlement",
            "farmer_family",
            "nrega_job_applied",
            "nrega_job_card",
            "nrega_work_days",
            "nrega_past_work",
            "nrega_demand",
            "nrega_issues",
            "latitude",
            "longitude",
        )
        .order_by("settlement_id")
    )


def _format_settlement(item):
    ds = item.data_settlement or {}
    ff = item.farmer_family or {}
    largest_caste = (item.largest_caste or "").lower()

    if largest_caste == "single caste group":
        caste_group_detail = item.smallest_caste
    elif largest_caste == "mixed caste group":
        caste_group_detail = item.settlement_status
    else:
        caste_group_detail = None

    return {
        "settlement_id": item.settlement_id,
        "settlement_name": item.settlement_name,
        "number_of_households": item.number_of_households,
        "settlement_type": item.largest_caste,
        "caste_group_detail": caste_group_detail,
        "caste_counts": {
            "sc": ds.get("count_sc"),
            "st": ds.get("count_st"),
            "obc": ds.get("count_obc"),
            "general": ds.get("count_general"),
        },
        "marginal_farmers": ff.get("marginal_farmers"),
        "nrega_job_applied": item.nrega_job_applied,
        "nrega_job_card": item.nrega_job_card,
        "nrega_work_days": item.nrega_work_days,
        "nrega_past_work": item.nrega_past_work,
        "nrega_demand": item.nrega_demand,
        "nrega_issues": item.nrega_issues,
        "latitude": item.latitude,
        "longitude": item.longitude,
    }


def get_settlements_queryset_and_formatter(plan_id):
    return _settlements_queryset(plan_id), _format_settlement


def get_settlements_data(plan_id):
    qs, fmt = get_settlements_queryset_and_formatter(plan_id)
    return [fmt(item) for item in qs]


def _crops_queryset(plan_id):
    return (
        ODK_crop.objects.filter(plan_id=str(plan_id))
        .exclude(status_re="rejected")
        .exclude(is_deleted=True)
        .only(
            "crop_grid_id",
            "beneficiary_settlement",
            "irrigation_source",
            "land_classification",
            "cropping_patterns_kharif",
            "cropping_patterns_rabi",
            "cropping_patterns_zaid",
            "agri_productivity",
            "data_crop",
        )
        .order_by("crop_grid_id")
    )


def _format_crop(crop):
    dc = crop.data_crop or {}

    def _to_acres(key):
        raw = dc.get(key)
        if raw in (None, "NA", ""):
            return None
        try:
            return round(float(raw) * 2.47105, 4)
        except (ValueError, TypeError):
            return None

    return {
        "crop_grid_id": crop.crop_grid_id,
        "beneficiary_settlement": crop.beneficiary_settlement,
        "irrigation_source": crop.irrigation_source,
        "land_classification": crop.land_classification,
        "kharif_crops": crop.cropping_patterns_kharif,
        "kharif_acres": _to_acres("total_area_cultivation_kharif"),
        "rabi_crops": crop.cropping_patterns_rabi,
        "rabi_acres": _to_acres("total_area_cultivation_Rabi"),
        "zaid_crops": crop.cropping_patterns_zaid,
        "zaid_acres": _to_acres("total_area_cultivation_Zaid"),
        "cropping_intensity": crop.agri_productivity,
    }


def get_crops_queryset_and_formatter(plan_id):
    return _crops_queryset(plan_id), _format_crop


def get_crops_data(plan_id):
    qs, fmt = get_crops_queryset_and_formatter(plan_id)
    return [fmt(crop) for crop in qs]


_LIVESTOCK_TYPES = ("Goats", "Sheep", "Cattle", "Piggery", "Poultry")


def _livestock_queryset(plan_id):
    return (
        _active_settlements(str(plan_id))
        .only("settlement_id", "settlement_name", "livestock_census")
        .order_by("settlement_id")
    )


def _format_livestock(item):
    def _fmt(val):
        return None if val in (None, "", "0", 0, "None") else str(val)

    lc = item.livestock_census or {}
    return {
        "settlement_id": item.settlement_id,
        "settlement_name": item.settlement_name,
        **{lt.lower(): _fmt(lc.get(lt)) for lt in _LIVESTOCK_TYPES},
    }


def get_livestock_queryset_and_formatter(plan_id):
    return _livestock_queryset(plan_id), _format_livestock


def get_livestock_data(plan_id):
    qs, fmt = get_livestock_queryset_and_formatter(plan_id)
    return [fmt(item) for item in qs]


# ---------------------------------------------------------------------------
# Section D – Wells and Water Structures
# ---------------------------------------------------------------------------


def _extract_well_fields(well):
    dw = well.data_well or {}

    well_type = dw.get("select_one_well_type")
    beneficiary_name = dw.get("Beneficiary_name")
    beneficiary_father_name = dw.get("ben_father")
    water_availability = dw.get("select_one_year")

    well_usage = None
    usage_data = dw.get("Well_usage", {})
    if usage_data:
        sow = ensure_str(usage_data.get("select_one_well_used"))
        sow_other = usage_data.get("select_one_well_used_other")
        if sow and sow.lower() == "other" and sow_other:
            well_usage = f"Other: {sow_other}"
        elif sow:
            well_usage = sow

    repair_activities = None
    if usage_data:
        repairs = ensure_str(usage_data.get("repairs_type"))
        repairs_other = usage_data.get("repairs_type_other")
        if repairs and repairs.lower() == "other" and repairs_other:
            repair_activities = f"Other: {repairs_other}"
        elif repairs:
            repair_activities = repairs.replace("_", " ")

    if not repair_activities:
        condition_data = dw.get("Well_condition", {})
        if condition_data:
            repairs = ensure_str(condition_data.get("select_one_repairs_well"))
            repairs_other = condition_data.get("select_one_repairs_well_other")
            if repairs and repairs.lower() == "other" and repairs_other:
                repair_activities = f"Other: {repairs_other}"
            elif repairs:
                repair_activities = repairs.replace("_", " ")

    return {
        "well_id": well.well_id,
        "beneficiary_settlement": well.beneficiary_settlement,
        "well_type": well_type,
        "owner": well.owner,
        "beneficiary_name": beneficiary_name,
        "beneficiary_father_name": beneficiary_father_name,
        "water_availability": water_availability,
        "households_benefitted": well.households_benefitted,
        "caste_uses": well.caste_uses,
        "well_usage": well_usage,
        "need_maintenance": well.need_maintenance,
        "repair_activities": repair_activities,
        "latitude": well.latitude,
        "longitude": well.longitude,
    }


def get_wells_queryset_and_formatter(plan_id):
    qs = (
        ODK_well.objects.filter(plan_id=str(plan_id))
        .exclude(status_re="rejected")
        .exclude(is_deleted=True)
        .only(
            "well_id",
            "beneficiary_settlement",
            "owner",
            "households_benefitted",
            "caste_uses",
            "need_maintenance",
            "latitude",
            "longitude",
            "data_well",
        )
        .order_by("well_id")
    )
    return qs, _extract_well_fields


def get_wells_data(plan_id):
    qs, fmt = get_wells_queryset_and_formatter(plan_id)
    return [fmt(w) for w in qs]


def _extract_waterbody_fields(wb):
    dw = wb.data_waterbody or {}

    who_manages = wb.who_manages or None
    if who_manages and who_manages.lower() == "other":
        who_manages = "Other: " + (wb.specify_other_manager or "")

    water_structure_type = wb.water_structure_type or None
    if water_structure_type and water_structure_type.lower() == "other":
        water_structure_type = "Other: " + (wb.water_structure_other or "")

    repair_activities = get_waterbody_repair_activities(dw, water_structure_type or "")

    usage_raw = dw.get("select_multiple_uses_structure")
    usage = format_text(usage_raw).strip() if usage_raw else None

    return {
        "waterbody_id": wb.waterbody_id,
        "beneficiary_settlement": wb.beneficiary_settlement,
        "owner": wb.owner,
        "beneficiary_name": dw.get("Beneficiary_name"),
        "beneficiary_father_name": dw.get("ben_father"),
        "who_manages": who_manages,
        "caste_who_uses": wb.caste_who_uses,
        "households_benefitted": wb.household_benefitted,
        "water_structure_type": water_structure_type,
        "usage": usage,
        "need_maintenance": wb.need_maintenance,
        "repair_activities": repair_activities,
        "latitude": wb.latitude,
        "longitude": wb.longitude,
    }


def get_waterbodies_queryset_and_formatter(plan_id):
    qs = (
        ODK_waterbody.objects.filter(plan_id=str(plan_id))
        .exclude(status_re="rejected")
        .exclude(is_deleted=True)
        .only(
            "waterbody_id",
            "beneficiary_settlement",
            "owner",
            "who_manages",
            "specify_other_manager",
            "caste_who_uses",
            "household_benefitted",
            "water_structure_type",
            "water_structure_other",
            "need_maintenance",
            "latitude",
            "longitude",
            "data_waterbody",
        )
        .order_by("waterbody_id")
    )
    return qs, _extract_waterbody_fields


def get_waterbodies_data(plan_id):
    qs, fmt = get_waterbodies_queryset_and_formatter(plan_id)
    return [fmt(wb) for wb in qs]


# ---------------------------------------------------------------------------
# Section E – Maintenance
# ---------------------------------------------------------------------------


def _resolve_repair_activity(
    data, structure_type, reverse_mapping, fallback_key="select_one_activities"
):
    repair_activities = None
    if structure_type and structure_type != "NA" and structure_type in reverse_mapping:
        repair_key = reverse_mapping[structure_type]
        repair_val = ensure_str(data.get(repair_key))
        if repair_val and repair_val.lower() == "other":
            repair_activities = data.get(f"{repair_key}_other")
        else:
            repair_activities = repair_val
    if not repair_activities:
        repair_activities = data.get(fallback_key)
    return repair_activities


def _format_gw_maintenance(m):
    d = m.data_gw_maintenance or {}
    structure_type = (
        d.get("select_one_recharge_structure")
        or d.get("select_one_water_structure")
        or "NA"
    )
    repair = _resolve_repair_activity(
        d, structure_type, RECHARGE_STRUCTURE_REVERSE_MAPPING
    )
    return {
        "id": m.gw_maintenance_id,
        "demand_type": classify_demand_type(d.get("demand_type")),
        "beneficiary_settlement": d.get("beneficiary_settlement"),
        "beneficiary_name": d.get("Beneficiary_Name"),
        "gender": d.get("select_gender"),
        "beneficiary_father_name": d.get("ben_father"),
        "structure_type": structure_type,
        "repair_activities": repair,
        "latitude": m.latitude,
        "longitude": m.longitude,
        "resource_type": "gw_maintenance",
        "status": m.recharge_structure_maintenance_status,
    }


def _format_agri_maintenance(m):
    d = m.data_agri_maintenance or {}
    structure_type = (
        d.get("select_one_water_structure")
        or d.get("select_one_irrigation_structure")
        or "NA"
    )
    repair = _resolve_repair_activity(
        d, structure_type, IRRIGATION_STRUCTURE_REVERSE_MAPPING
    )
    return {
        "id": m.agri_maintenance_id,
        "demand_type": classify_demand_type(d.get("demand_type")),
        "beneficiary_settlement": d.get("beneficiary_settlement"),
        "beneficiary_name": d.get("Beneficiary_Name"),
        "beneficiary_father_name": d.get("ben_father"),
        "structure_type": structure_type,
        "repair_activities": repair,
        "latitude": m.latitude,
        "longitude": m.longitude,
        "resource_type": "agri_maintenance",
        "status": m.irrigation_structure_maintenance_status,
    }


def _format_swb_maintenance(m):
    d = m.data_swb_maintenance or {}
    structure_type = (
        d.get("TYPE_OF_WORK") or d.get("select_one_water_structure") or "NA"
    )
    repair = _resolve_repair_activity(
        d, structure_type, WATER_STRUCTURE_REVERSE_MAPPING
    )
    return {
        "id": m.swb_maintenance_id,
        "demand_type": classify_demand_type(d.get("demand_type")),
        "beneficiary_settlement": d.get("beneficiary_settlement"),
        "beneficiary_name": d.get("Beneficiary_Name"),
        "gender": d.get("select_gender"),
        "beneficiary_father_name": d.get("ben_father"),
        "structure_type": structure_type,
        "repair_activities": repair,
        "latitude": m.latitude,
        "longitude": m.longitude,
        "resource_type": "swb_maintenance",
        "status": m.swb_maintenance_status,
    }


def _format_swb_rs_maintenance(m):
    d = m.data_swb_rs_maintenance or {}
    structure_type = d.get("TYPE_OF_WORK") or "NA"
    repair = _resolve_repair_activity(
        d, structure_type, RS_WATER_STRUCTIRE_REVERSE_MAPPING
    )
    return {
        "id": m.swb_rs_maintenance_id,
        "demand_type": classify_demand_type(d.get("demand_type")),
        "beneficiary_settlement": d.get("beneficiary_settlement"),
        "beneficiary_name": d.get("Beneficiary_Name"),
        "gender": d.get("select_gender"),
        "beneficiary_father_name": d.get("ben_father"),
        "structure_type": structure_type,
        "repair_activities": repair,
        "latitude": m.latitude,
        "longitude": m.longitude,
        "resource_type": "swb_rs_maintenance",
        "status": m.swb_rs_maintenance_status,
    }


def get_maintenance_queryset_and_formatter(plan_id, maintenance_type):
    pid = str(plan_id)
    if maintenance_type == "gw":
        return (
            GW_maintenance.objects.filter(plan_id=pid)
            .exclude(is_deleted=True)
            .only(
                "gw_maintenance_id",
                "data_gw_maintenance",
                "latitude",
                "longitude",
                "recharge_structure_maintenance_status",
            )
            .order_by("gw_maintenance_id"),
            _format_gw_maintenance,
        )
    if maintenance_type == "agri":
        return (
            Agri_maintenance.objects.filter(plan_id=pid)
            .exclude(is_deleted=True)
            .only(
                "agri_maintenance_id",
                "data_agri_maintenance",
                "latitude",
                "longitude",
                "irrigation_structure_maintenance_status",
            )
            .order_by("agri_maintenance_id"),
            _format_agri_maintenance,
        )
    if maintenance_type == "swb":
        return (
            SWB_maintenance.objects.filter(plan_id=pid)
            .exclude(is_deleted=True)
            .only(
                "swb_maintenance_id",
                "data_swb_maintenance",
                "latitude",
                "longitude",
                "swb_maintenance_status",
            )
            .order_by("swb_maintenance_id"),
            _format_swb_maintenance,
        )
    if maintenance_type == "swb_rs":
        return (
            SWB_RS_maintenance.objects.filter(plan_id=pid)
            .exclude(is_deleted=True)
            .only(
                "swb_rs_maintenance_id",
                "data_swb_rs_maintenance",
                "latitude",
                "longitude",
                "swb_rs_maintenance_status",
            )
            .order_by("swb_rs_maintenance_id"),
            _format_swb_rs_maintenance,
        )
    return [], lambda m: m


def get_maintenance_data(plan_id, maintenance_type):
    qs, fmt = get_maintenance_queryset_and_formatter(plan_id, maintenance_type)
    return [fmt(m) for m in qs]


# ---------------------------------------------------------------------------
# Section F – New NRM Works
# ---------------------------------------------------------------------------


def get_nrm_works_data(plan_id):
    pid = str(plan_id)
    result = []

    for structure in (
        ODK_groundwater.objects.filter(plan_id=pid)
        .exclude(status_re="rejected")
        .exclude(is_deleted=True)
        .only(
            "recharge_structure_id",
            "work_type",
            "beneficiary_settlement",
            "latitude",
            "longitude",
            "recharge_structure_demand_status",
            "data_groundwater",
        )
    ):
        dg = structure.data_groundwater or {}
        result.append(
            {
                "id": structure.recharge_structure_id,
                "work_category": "Recharge Structure",
                "demand_type": classify_demand_type(dg.get("demand_type")),
                "work_demand": structure.work_type,
                "beneficiary_settlement": structure.beneficiary_settlement,
                "beneficiary_name": dg.get("Beneficiary_Name"),
                "gender": dg.get("select_gender"),
                "beneficiary_father_name": dg.get("ben_father"),
                "latitude": structure.latitude,
                "longitude": structure.longitude,
                "resource_type": "groundwater",
                "status": structure.recharge_structure_demand_status,
            }
        )

    for irr in (
        ODK_agri.objects.filter(plan_id=pid)
        .exclude(status_re="rejected")
        .exclude(is_deleted=True)
        .only(
            "irrigation_work_id",
            "work_type",
            "beneficiary_settlement",
            "latitude",
            "longitude",
            "irrigation_work_demand_status",
            "data_agri",
        )
    ):
        da = irr.data_agri or {}
        work_demand = irr.work_type
        if (irr.work_type or "").lower() == "other":
            work_demand = da.get("TYPE_OF_WORK_ID_other") or "Other (unspecified)"
        result.append(
            {
                "id": irr.irrigation_work_id,
                "work_category": "Irrigation Work",
                "demand_type": classify_demand_type(da.get("demand_type_irrigation")),
                "work_demand": work_demand,
                "beneficiary_settlement": irr.beneficiary_settlement,
                "beneficiary_name": da.get("Beneficiary_Name"),
                "gender": da.get("gender"),
                "beneficiary_father_name": da.get("ben_father"),
                "latitude": irr.latitude,
                "longitude": irr.longitude,
                "resource_type": "agri",
                "status": irr.irrigation_work_demand_status,
            }
        )

    return result


# ---------------------------------------------------------------------------
# Section G – Livelihood
# ---------------------------------------------------------------------------


def get_livelihood_data(plan_id):
    pid = str(plan_id)
    result = []

    for record in (
        ODK_livelihood.objects.filter(plan_id=pid)
        .exclude(status_re="rejected")
        .exclude(is_deleted=True)
        .only(
            "livelihood_id",
            "beneficiary_settlement",
            "latitude",
            "longitude",
            "livestock_demand_status",
            "fisheries_demand_status",
            "plantation_demand_status",
            "kitchen_garden_demand_status",
            "data_livelihood",
        )
    ):
        dl = record.data_livelihood or {}

        livestock_group = dl.get("Livestock") or {}
        fisheries_group = dl.get("fisheries") or {}
        plantation_group = dl.get("plantations") or {}
        kitchen_garden_group = dl.get("kitchen_gardens") or {}

        is_livestock = (
            ensure_str(livestock_group.get("is_demand_livestock", "")).lower() == "yes"
            or ensure_str(dl.get("select_one_demand_promoting_livestock", "")).lower()
            == "yes"
        )
        if is_livestock:
            demands = ensure_str(livestock_group.get("demands_promoting_livestock"))
            if demands and demands.lower() == "other":
                demands = livestock_group.get("demands_promoting_livestock_other")
            if not demands:
                demands = ensure_str(dl.get("select_one_promoting_livestock"))
                if demands and demands.lower() == "other":
                    demands = dl.get("select_one_promoting_livestock_other")
            result.append(
                {
                    "id": record.livelihood_id,
                    "livelihood_work": "Livestock",
                    "demand_type": livestock_group.get("livestock_demand"),
                    "work_demand": format_text(demands).strip() if demands else None,
                    "beneficiary_settlement": record.beneficiary_settlement,
                    "beneficiary_name": dl.get("beneficiary_name")
                    or livestock_group.get("ben_livestock"),
                    "gender": livestock_group.get("gender_livestock"),
                    "beneficiary_father_name": livestock_group.get(
                        "ben_father_livestock"
                    ),
                    "latitude": record.latitude,
                    "longitude": record.longitude,
                    "resource_type": "livelihood_livestock",
                    "status": record.livestock_demand_status,
                }
            )

        is_fisheries = (
            ensure_str(fisheries_group.get("is_demand_fisheris", "")).lower() == "yes"
            or ensure_str(dl.get("select_one_demand_promoting_fisheries", "")).lower()
            == "yes"
        )
        if is_fisheries:
            demands = ensure_str(fisheries_group.get("select_one_promoting_fisheries"))
            if demands and demands.lower() == "other":
                demands = fisheries_group.get("select_one_promoting_fisheries_other")
            if not demands:
                demands = ensure_str(dl.get("select_one_promoting_fisheries"))
                if demands and demands.lower() == "other":
                    demands = dl.get("select_one_promoting_fisheries_other")
            result.append(
                {
                    "id": record.livelihood_id,
                    "livelihood_work": "Fisheries",
                    "demand_type": fisheries_group.get("demand_type_fisheries"),
                    "work_demand": format_text(demands).strip() if demands else None,
                    "beneficiary_settlement": record.beneficiary_settlement,
                    "beneficiary_name": dl.get("beneficiary_name")
                    or fisheries_group.get("ben_fisheries"),
                    "gender": fisheries_group.get("gender_fisheries"),
                    "beneficiary_father_name": fisheries_group.get(
                        "ben_father_fisheries"
                    ),
                    "latitude": record.latitude,
                    "longitude": record.longitude,
                    "resource_type": "livelihood_fisheries",
                    "status": record.fisheries_demand_status,
                }
            )

        is_plantation = (
            ensure_str(dl.get("select_one_demand_plantation", "")).lower() == "yes"
            or ensure_str(plantation_group.get("select_plantation_demands", "")).lower()
            == "yes"
        )
        if is_plantation:
            result.append(
                {
                    "id": record.livelihood_id,
                    "livelihood_work": "Plantations",
                    "demand_type": classify_demand_type(
                        plantation_group.get("demand_type_plantations")
                    ),
                    "work_demand": dl.get("Plantation")
                    or plantation_group.get("crop_name"),
                    "beneficiary_settlement": record.beneficiary_settlement,
                    "beneficiary_name": dl.get("beneficiary_name")
                    or plantation_group.get("ben_plantation"),
                    "gender": plantation_group.get("gender"),
                    "beneficiary_father_name": plantation_group.get("ben_father"),
                    "total_acres": dl.get("Plantation_crop")
                    or plantation_group.get("crop_area"),
                    "latitude": record.latitude,
                    "longitude": record.longitude,
                    "resource_type": "livelihood_plantation",
                    "status": record.plantation_demand_status,
                }
            )

        is_kitchen_garden = (
            ensure_str(dl.get("indi_assets", "")).lower() == "yes"
            or ensure_str(kitchen_garden_group.get("assets_kg", "")).lower() == "yes"
        )
        if is_kitchen_garden:
            result.append(
                {
                    "id": record.livelihood_id,
                    "livelihood_work": "Kitchen Garden",
                    "demand_type": kitchen_garden_group.get(
                        "demand_type_kitchen_garden"
                    ),
                    "work_demand": dl.get("Plantation"),
                    "beneficiary_settlement": record.beneficiary_settlement,
                    "beneficiary_name": dl.get("beneficiary_name")
                    or kitchen_garden_group.get("ben_kitchen_gardens"),
                    "gender": kitchen_garden_group.get("gender_kitchen_gardens"),
                    "beneficiary_father_name": kitchen_garden_group.get(
                        "ben_father_kitchen_gardens"
                    ),
                    "total_acres": dl.get("area_didi_badi")
                    or kitchen_garden_group.get("area_kg"),
                    "latitude": record.latitude,
                    "longitude": record.longitude,
                    "resource_type": "livelihood_kitchen_garden",
                    "status": record.kitchen_garden_demand_status,
                }
            )

    for agrohorti in (
        ODK_agrohorticulture.objects.filter(plan_id=pid)
        .exclude(status_re="rejected")
        .exclude(is_deleted=True)
        .only(
            "agrohorticulture_id",
            "latitude",
            "longitude",
            "agrohorticulture_demand_status",
            "data_agohorticulture",
        )
    ):
        data = agrohorti.data_agohorticulture or {}
        species_parts = filter(
            None,
            [
                data.get("select_multiple_species"),
                data.get("select_multiple_species_other"),
            ],
        )
        species = " ".join(species_parts) or None
        result.append(
            {
                "id": agrohorti.agrohorticulture_id,
                "livelihood_work": "Plantations",
                "demand_type": classify_demand_type(
                    data.get("demand_type_plantations")
                ),
                "work_demand": species,
                "beneficiary_settlement": data.get("beneficiary_settlement"),
                "beneficiary_name": data.get("beneficiary_name"),
                "gender": data.get("gender"),
                "beneficiary_father_name": data.get("ben_father"),
                "total_acres": data.get("crop_area"),
                "latitude": agrohorti.latitude,
                "longitude": agrohorti.longitude,
                "resource_type": "agrohorticulture",
                "status": agrohorti.agrohorticulture_demand_status,
            }
        )

    return result


# ---------------------------------------------------------------------------
# DPR Status Tracking & Demand Status Updates
# ---------------------------------------------------------------------------

RESOURCE_TYPE_MAP = {
    "settlement": (ODK_settlement, "settlement_id", "settlement_demand_status"),
    "well": (ODK_well, "well_id", "well_demand_status"),
    "waterbody": (ODK_waterbody, "waterbody_id", "waterbody_demand_status"),
    "crop": (ODK_crop, "crop_grid_id", "crop_pattern_demand_status"),
}

DEMAND_TYPE_MAP = {
    "groundwater": (
        ODK_groundwater,
        "recharge_structure_id",
        "recharge_structure_demand_status",
    ),
    "agri": (ODK_agri, "irrigation_work_id", "irrigation_work_demand_status"),
    "livelihood_livestock": (
        ODK_livelihood,
        "livelihood_id",
        "livestock_demand_status",
    ),
    "livelihood_fisheries": (
        ODK_livelihood,
        "livelihood_id",
        "fisheries_demand_status",
    ),
    "livelihood_kitchen_garden": (
        ODK_livelihood,
        "livelihood_id",
        "kitchen_garden_demand_status",
    ),
    "livelihood_plantation": (
        ODK_livelihood,
        "livelihood_id",
        "plantation_demand_status",
    ),
    "agrohorticulture": (
        ODK_agrohorticulture,
        "agrohorticulture_id",
        "agrohorticulture_demand_status",
    ),
    "gw_maintenance": (
        GW_maintenance,
        "gw_maintenance_id",
        "recharge_structure_maintenance_status",
    ),
    "swb_rs_maintenance": (
        SWB_RS_maintenance,
        "swb_rs_maintenance_id",
        "swb_rs_maintenance_status",
    ),
    "swb_maintenance": (
        SWB_maintenance,
        "swb_maintenance_id",
        "swb_maintenance_status",
    ),
    "agri_maintenance": (
        Agri_maintenance,
        "agri_maintenance_id",
        "irrigation_structure_maintenance_status",
    ),
}

ALL_TYPE_MAP = {**RESOURCE_TYPE_MAP, **DEMAND_TYPE_MAP}

VALID_DEMAND_STATUSES = {c[0] for c in DEMAND_STATUS_CHOICES}


def _group_type_map_by_model(type_map):
    """Group (model, pk_field, demand_field) entries by model so shared tables
    (like ODK_livelihood, which has 4 demand-status columns) are scanned once."""
    grouped = defaultdict(list)
    for model, pk_field, demand_field in type_map.values():
        grouped[model].append((pk_field, demand_field))
    return grouped


def _count_by_status(type_map, plan_id, target_status):
    pid = str(plan_id)
    total = 0
    for model, fields in _group_type_map_by_model(type_map).items():
        agg_kwargs = {
            f"c_{idx}": Count(pk_field, filter=Q(**{demand_field: target_status}))
            for idx, (pk_field, demand_field) in enumerate(fields)
        }
        row = (
            model.objects.filter(plan_id=pid)
            .exclude(is_deleted=True)
            .aggregate(**agg_kwargs)
        )
        total += sum(v or 0 for v in row.values())
    return total


def _build_global_status_totals(type_map, plan_ids=None):
    """
    Returns {status: count} aggregated across all plans and all models in type_map.
    Runs one conditional-aggregate query per distinct model (scanning
    ODK_livelihood once for all 4 status columns instead of 4 times).
    """
    totals = defaultdict(int)
    for model, fields in _group_type_map_by_model(type_map).items():
        qs = model.objects.exclude(is_deleted=True)
        if plan_ids is not None:
            qs = qs.filter(plan_id__in=plan_ids)
        if len(fields) == 1:
            pk_field, demand_field = fields[0]
            for row in qs.values(demand_field).annotate(count=Count(pk_field)):
                totals[row[demand_field]] += row["count"]
        else:
            agg_kwargs = {}
            key_to_status = {}
            for idx, (pk_field, demand_field) in enumerate(fields):
                for st in VALID_DEMAND_STATUSES:
                    alias = f"c_{idx}_{st}"
                    agg_kwargs[alias] = Count(pk_field, filter=Q(**{demand_field: st}))
                    key_to_status[alias] = st
            row = qs.aggregate(**agg_kwargs)
            for alias, cnt in row.items():
                if cnt:
                    totals[key_to_status[alias]] += cnt
    return totals


def _build_per_plan_status_totals(type_map, plan_ids):
    """
    Returns {plan_id (str): {status: count}} aggregated per plan for all models
    in type_map. Runs one GROUP BY query per distinct model (scanning
    ODK_livelihood once for all 4 status columns instead of 4 times).
    """
    totals = defaultdict(lambda: defaultdict(int))
    if not plan_ids:
        return totals
    for model, fields in _group_type_map_by_model(type_map).items():
        qs = model.objects.exclude(is_deleted=True).filter(plan_id__in=plan_ids)
        if len(fields) == 1:
            pk_field, demand_field = fields[0]
            rows = qs.values("plan_id", demand_field).annotate(count=Count(pk_field))
            for row in rows:
                totals[row["plan_id"]][row[demand_field]] += row["count"]
        else:
            agg_kwargs = {}
            key_to_status = {}
            for idx, (pk_field, demand_field) in enumerate(fields):
                for st in VALID_DEMAND_STATUSES:
                    alias = f"c_{idx}_{st}"
                    agg_kwargs[alias] = Count(pk_field, filter=Q(**{demand_field: st}))
                    key_to_status[alias] = st
            rows = qs.values("plan_id").annotate(**agg_kwargs)
            for row in rows:
                pid = row["plan_id"]
                for alias, st in key_to_status.items():
                    cnt = row[alias]
                    if cnt:
                        totals[pid][st] += cnt
    return totals


CFPT_ORG_ID = "2e4fed85-39d2-4691-a7dd-f5cf70a78ec6"


def _filtered_plan_queryset(filters):
    """
    Base PlanApp queryset scoped by optional geo/org filters, with test/demo
    plans and the CFPT organisation always excluded.

    filters (dict): plan_id, state_id, district_id, block_id, organization_id
    plan_id is an explicit direct lookup, so it bypasses the test/demo/CFPT
    exclusions and all other filters — if you ask for a specific plan, you
    get it.
    """
    from django.db.models import Q
    from plans.models import PlanApp

    plan_qs = PlanApp.objects.filter(enabled=True)

    if filters.get("plan_id"):
        return plan_qs.filter(id=filters["plan_id"])

    plan_qs = plan_qs.exclude(
        Q(plan__icontains="test") | Q(plan__icontains="demo")
    ).exclude(organization_id=CFPT_ORG_ID)
    if filters.get("state_id"):
        plan_qs = plan_qs.filter(state_soi_id=filters["state_id"])
    if filters.get("district_id"):
        plan_qs = plan_qs.filter(district_soi_id=filters["district_id"])
    if filters.get("block_id"):
        plan_qs = plan_qs.filter(tehsil_soi_id=filters["block_id"])
    if filters.get("organization_id"):
        plan_qs = plan_qs.filter(organization_id=filters["organization_id"])
    return plan_qs


def _narrow_plan_ids_by_status(plan_ids, status_filter):
    """Keeps only plan_ids that have >=1 resource/demand record in status_filter."""
    matching_ids = set()
    for model, fields in _group_type_map_by_model(ALL_TYPE_MAP).items():
        status_q = Q()
        for _pk_field, demand_field in fields:
            status_q |= Q(**{demand_field: status_filter})
        ids = (
            model.objects.exclude(is_deleted=True)
            .filter(plan_id__in=plan_ids)
            .filter(status_q)
            .values_list("plan_id", flat=True)
            .distinct()
        )
        matching_ids.update(str(i) for i in ids)
    return [pid for pid in plan_ids if str(pid) in matching_ids]


def _status_totals(resource_counts, demand_counts):
    """
    Builds the {status: {resources, demands}} dict for all valid statuses.
    An APPROVED item was necessarily SUBMITTED first, so APPROVED counts are
    folded into SUBMITTED as well (SUBMITTED becomes a cumulative "at least
    submitted" count, not an exclusive one).
    """
    totals = {
        st: {
            "resources": resource_counts.get(st, 0),
            "demands": demand_counts.get(st, 0),
        }
        for st in VALID_DEMAND_STATUSES
    }
    totals["SUBMITTED"]["resources"] += totals["APPROVED"]["resources"]
    totals["SUBMITTED"]["demands"] += totals["APPROVED"]["demands"]
    return totals


def get_global_status_tracking(filters=None):
    """
    Returns global totals of resource and demand counts by status, with optional
    geo/org filtering. Does not return per-plan detail — use
    get_status_tracking_by_plan for that. APPROVED counts are folded into
    SUBMITTED (see _status_totals) since approval implies prior submission.

    filters (dict, optional):
        state_id, district_id, block_id, organization_id  -- geo/org scoping
        status -- filter the plan set to only plans that have at least one
                  resource/demand in this status before computing totals

    Test/demo plans and the CFPT organisation are always excluded.
    """
    filters = filters or {}

    plan_ids = list(_filtered_plan_queryset(filters).values_list("id", flat=True))

    status_filter = filters.get("status")
    if status_filter:
        plan_ids = _narrow_plan_ids_by_status(plan_ids, status_filter)

    resource_totals = _build_global_status_totals(RESOURCE_TYPE_MAP, plan_ids)
    demand_totals = _build_global_status_totals(DEMAND_TYPE_MAP, plan_ids)

    return {
        "plan_count": len(plan_ids),
        "totals": _status_totals(resource_totals, demand_totals),
    }


def get_status_tracking_by_plan(filters=None):
    """
    Same breakdown as get_global_status_tracking, but returns one row per plan
    instead of a single aggregated total. APPROVED counts are folded into
    SUBMITTED (see _status_totals) since approval implies prior submission.

    filters (dict, optional):
        plan_id -- return just this one plan (bypasses all other filters)
        state_id, district_id, block_id, organization_id  -- geo/org scoping
        status -- filter the plan set to only plans that have at least one
                  resource/demand in this status before computing totals

    Test/demo plans and the CFPT organisation are always excluded, unless
    plan_id is given.
    """
    filters = filters or {}

    plans = list(
        _filtered_plan_queryset(filters).select_related(
            "organization", "state_soi", "district_soi", "tehsil_soi"
        )
    )
    plan_ids = [str(p.id) for p in plans]

    status_filter = filters.get("status")
    if status_filter:
        plan_ids = _narrow_plan_ids_by_status(plan_ids, status_filter)
        plans = [p for p in plans if str(p.id) in plan_ids]

    resource_totals = _build_per_plan_status_totals(RESOURCE_TYPE_MAP, plan_ids)
    demand_totals = _build_per_plan_status_totals(DEMAND_TYPE_MAP, plan_ids)

    return [
        {
            "plan_id": p.id,
            "plan_name": p.plan,
            "organization": p.organization.name if p.organization else None,
            "state": p.state_soi.state_name if p.state_soi else None,
            "district": p.district_soi.district_name if p.district_soi else None,
            "block": p.tehsil_soi.tehsil_name if p.tehsil_soi else None,
            "totals": _status_totals(
                resource_totals.get(str(p.id), {}), demand_totals.get(str(p.id), {})
            ),
        }
        for p in plans
    ]


def get_dpr_status_tracking(plan_id):
    """Single-pass per-table conditional aggregation (12 queries instead of 45)."""
    pid = str(plan_id)
    resources_submitted = 0
    demands_submitted = 0
    approved = 0
    rejected = 0

    for is_resource, type_map in (
        (True, RESOURCE_TYPE_MAP),
        (False, DEMAND_TYPE_MAP),
    ):
        for model, fields in _group_type_map_by_model(type_map).items():
            agg_kwargs = {}
            for idx, (pk_field, demand_field) in enumerate(fields):
                agg_kwargs[f"sub_{idx}"] = Count(
                    pk_field, filter=Q(**{demand_field: "SUBMITTED"})
                )
                agg_kwargs[f"app_{idx}"] = Count(
                    pk_field, filter=Q(**{demand_field: "APPROVED"})
                )
                agg_kwargs[f"rej_{idx}"] = Count(
                    pk_field, filter=Q(**{demand_field: "REJECTED"})
                )
            row = (
                model.objects.filter(plan_id=pid)
                .exclude(is_deleted=True)
                .aggregate(**agg_kwargs)
            )
            for idx in range(len(fields)):
                sub_val = row.get(f"sub_{idx}") or 0
                if is_resource:
                    resources_submitted += sub_val
                else:
                    demands_submitted += sub_val
                approved += row.get(f"app_{idx}") or 0
                rejected += row.get(f"rej_{idx}") or 0

    return {
        "statuses": [
            {
                "key": "SUBMITTED",
                "label": "Submitted",
                "sub_sections": [
                    {
                        "key": "RESOURCES_SUBMITTED",
                        "label": "Resources Submitted",
                        "count": resources_submitted,
                    },
                    {
                        "key": "DEMANDS_SUBMITTED",
                        "label": "Demands Submitted",
                        "count": demands_submitted,
                    },
                ],
            },
            {
                "key": "APPROVED",
                "label": "Approved",
                "count": approved,
            },
            {
                "key": "REJECTED",
                "label": "Rejected",
                "count": rejected,
            },
        ]
    }


def update_demand_status(plan_id, resource_type, resource_id, new_status):
    if resource_type not in ALL_TYPE_MAP:
        return (
            None,
            f"Invalid resource_type. Choose from: {', '.join(sorted(ALL_TYPE_MAP))}",
        )

    if new_status not in VALID_DEMAND_STATUSES:
        return (
            None,
            f"Invalid status. Choose from: {', '.join(sorted(VALID_DEMAND_STATUSES))}",
        )

    model, pk_field, demand_field = ALL_TYPE_MAP[resource_type]
    try:
        obj = model.objects.get(**{pk_field: resource_id, "plan_id": str(plan_id)})
    except model.DoesNotExist:
        return None, "Resource not found"

    setattr(obj, demand_field, new_status)
    obj.save(update_fields=[demand_field])
    if resource_type in DEMAND_TYPE_MAP:
        from .demand_summary import safe_refresh_plan_demand_summary

        safe_refresh_plan_demand_summary([plan_id])
    return {
        "resource_type": resource_type,
        "resource_id": str(resource_id),
        "status": new_status,
    }, None


# ---------------------------------------------------------------------------
# DPR Report Workflow Status
# ---------------------------------------------------------------------------

# Statuses the frontend toggle is allowed to set (GENERATED is system-only,
# REVERTED is excluded per product decision).
ALLOWED_DPR_WORKFLOW_STATUSES = {"SUBMITTED", "APPROVED", "REJECTED"}


def get_dpr_report_status(plan_id):
    try:
        report = DPR_Report.objects.get(plan_id=plan_id)
    except DPR_Report.DoesNotExist:
        return None
    return {
        "dpr_report_id": report.dpr_report_id,
        "plan_id": plan_id,
        "status": report.status,
        "generation_status": report.generation_status,
        "review_status": report.review_status,
        "submitted_breakdown": {
            "resources_submitted": _count_by_status(
                RESOURCE_TYPE_MAP, plan_id, "SUBMITTED"
            ),
            "demands_submitted": _count_by_status(
                DEMAND_TYPE_MAP, plan_id, "SUBMITTED"
            ),
        },
        "dpr_report_s3_url": report.dpr_report_s3_url,
        "dpr_generated_at": report.dpr_generated_at,
        "last_updated_at": report.last_updated_at,
        "last_updated_by": report.last_updated_by_id,
    }


def _bulk_update_group(type_map, plan_id, new_status):
    pid = str(plan_id)
    for model, _pk, demand_field in type_map.values():
        model.objects.filter(plan_id=pid).exclude(is_deleted=True).update(
            **{demand_field: new_status}
        )


def get_dpr_report_status_summary(filters=None):
    """
    Returns counts of generated DPR_Report records grouped by workflow status,
    with optional geo/org filtering through the related PlanApp.
    Test/demo plans and the CFPT organisation are always excluded.
    Only reports with generation_status='GENERATED' are included.

    Semantics:
      - GENERATED = all generated reports (cumulative; equals total)
      - COMPLETED = generated reports not yet reviewed (review_status is None)
      - SUBMITTED = review_status in (SUBMITTED, APPROVED) (cumulative)
      - APPROVED / REVERTED / REJECTED = exact counts on review_status
    """
    from django.db.models import Count, Q

    filters = filters or {}

    qs = (
        DPR_Report.objects.filter(generation_status="GENERATED")
        .exclude(
            Q(plan_id__plan__icontains="test") | Q(plan_id__plan__icontains="demo")
        )
        .exclude(plan_id__organization_id=CFPT_ORG_ID)
    )
    if filters.get("state_id"):
        qs = qs.filter(plan_id__state_soi_id=filters["state_id"])
    if filters.get("district_id"):
        qs = qs.filter(plan_id__district_soi_id=filters["district_id"])
    if filters.get("block_id"):
        qs = qs.filter(plan_id__tehsil_soi_id=filters["block_id"])
    if filters.get("organization_id"):
        qs = qs.filter(plan_id__organization_id=filters["organization_id"])

    rows = qs.values("review_status").annotate(count=Count("dpr_report_id"))
    review_counts = {row["review_status"]: row["count"] for row in rows}
    total = sum(review_counts.values())

    result = {st: 0 for st, _ in DPR_STATUS_CHOICES}
    result["GENERATED"] = total
    result["COMPLETED"] = review_counts.get(None, 0)
    result["SUBMITTED"] = review_counts.get("SUBMITTED", 0) + review_counts.get(
        "APPROVED", 0
    )
    result["APPROVED"] = review_counts.get("APPROVED", 0)
    result["REVERTED"] = review_counts.get("REVERTED", 0)
    result["REJECTED"] = review_counts.get("REJECTED", 0)

    return {
        "total": total,
        "breakdown": result,
    }


def patch_dpr_report_status(plan_id, payload, user):
    """
    payload keys (all optional, at least one required):
      status               – updates DPR_Report.status (SUBMITTED / APPROVED / REJECTED)
      resources_submitted  – bulk-sets demand_status on all resource models
      demands_submitted    – bulk-sets demand_status on all demand models

    Side effects on PlanApp (one-way — never reset automatically):
      SUBMITTED → is_completed = True, is_dpr_reviewed = True
      APPROVED  → is_dpr_approved = True
    """
    from django.utils import timezone

    new_status = payload.get("status")
    resources_status = payload.get("resources_submitted")
    demands_status = payload.get("demands_submitted")

    if not any([new_status, resources_status, demands_status]):
        return (
            None,
            "At least one of status, resources_submitted, or demands_submitted is required",
        )

    if new_status and new_status not in ALLOWED_DPR_WORKFLOW_STATUSES:
        return (
            None,
            f"Invalid status. Choose from: {', '.join(sorted(ALLOWED_DPR_WORKFLOW_STATUSES))}",
        )

    for label, value in [
        ("resources_submitted", resources_status),
        ("demands_submitted", demands_status),
    ]:
        if value and value not in VALID_DEMAND_STATUSES:
            return (
                None,
                f"Invalid {label} status. Choose from: {', '.join(sorted(VALID_DEMAND_STATUSES))}",
            )

    try:
        report = DPR_Report.objects.select_related("plan_id").get(plan_id=plan_id)
    except DPR_Report.DoesNotExist:
        return None, "DPR report not found for this plan"

    if resources_status:
        _bulk_update_group(RESOURCE_TYPE_MAP, plan_id, resources_status)

    if demands_status:
        _bulk_update_group(DEMAND_TYPE_MAP, plan_id, demands_status)

    old_review_status = report.review_status
    if new_status:
        report.review_status = new_status

        plan = report.plan_id
        plan_fields = []
        if new_status == "SUBMITTED":
            _bulk_update_group(RESOURCE_TYPE_MAP, plan_id, "SUBMITTED")
            _bulk_update_group(DEMAND_TYPE_MAP, plan_id, "SUBMITTED")
            plan.is_completed = True
            plan.is_dpr_reviewed = True
            plan_fields = ["is_completed", "is_dpr_reviewed", "updated_at"]
        elif new_status == "APPROVED":
            plan.is_dpr_approved = True
            plan_fields = ["is_dpr_approved", "updated_at"]
        if plan_fields:
            plan.updated_at = timezone.now()
            plan.save(update_fields=plan_fields)

    report.last_updated_at = timezone.now()
    report.last_updated_by = user
    report.save(
        update_fields=["review_status", "status", "last_updated_at", "last_updated_by"]
    )

    if new_status and new_status != old_review_status:
        DPRStatusHistory.objects.create(
            report=report,
            old_status=old_review_status,
            new_status=new_status,
            changed_by=user if getattr(user, "is_authenticated", False) else None,
            source="api",
        )

    if demands_status or new_status == "SUBMITTED":
        from .demand_summary import safe_refresh_plan_demand_summary

        safe_refresh_plan_demand_summary([plan_id])

    return {
        "dpr_report_id": report.dpr_report_id,
        "plan_id": plan_id,
        "status": report.status,
        "generation_status": report.generation_status,
        "review_status": report.review_status,
        "submitted_breakdown": {
            "resources_submitted": _count_by_status(
                RESOURCE_TYPE_MAP, plan_id, "SUBMITTED"
            ),
            "demands_submitted": _count_by_status(
                DEMAND_TYPE_MAP, plan_id, "SUBMITTED"
            ),
        },
        "last_updated_at": report.last_updated_at,
        "last_updated_by": report.last_updated_by_id,
    }, None
