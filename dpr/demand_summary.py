"""
Pre-aggregated per-plan demand rollup (`dpr_plan_demand_summary`) and
multi-level Demands Dashboard query engine (All India / State / District /
Tehsil / Plan).
"""

import logging
from collections import defaultdict

from django.db import connection, transaction
from django.db.models import Avg, Count, Q, Sum

from plans.models import PlanApp

from .models import (
    Agri_maintenance,
    GW_maintenance,
    ODK_agri,
    ODK_agrohorticulture,
    ODK_groundwater,
    ODK_livelihood,
    PlanDemandSummary,
    SWB_RS_maintenance,
    SWB_maintenance,
)

logger = logging.getLogger(__name__)

CFPT_ORG_ID = "2e4fed85-39d2-4691-a7dd-f5cf70a78ec6"

DEMAND_MODELS = (
    ODK_groundwater,
    ODK_agri,
    ODK_livelihood,
    ODK_agrohorticulture,
    GW_maintenance,
    Agri_maintenance,
    SWB_maintenance,
    SWB_RS_maintenance,
)

SECTORS = (
    ("groundwater_recharge", "Groundwater Recharge"),
    ("irrigation", "Irrigation"),
    ("surface_water_maint", "Surface Water Maint."),
    ("agrohorticulture", "Agrohorticulture"),
    ("livelihood", "Livelihood"),
)

# Mirrors STATE_CENTROIDS in plans/views.py for state-level map pins.
STATE_CENTROIDS = {
    "Jammu & Kashmir": {"lat": 34.0837, "lon": 74.7973},
    "Himachal Pradesh": {"lat": 31.1048, "lon": 77.1734},
    "Punjab": {"lat": 31.1471, "lon": 75.3412},
    "Uttarakhand": {"lat": 30.0668, "lon": 79.0193},
    "Haryana": {"lat": 29.0588, "lon": 76.0856},
    "Delhi": {"lat": 28.7041, "lon": 77.1025},
    "Uttar Pradesh": {"lat": 26.8467, "lon": 80.9462},
    "Rajasthan": {"lat": 26.4499, "lon": 74.6399},
    "Madhya Pradesh": {"lat": 22.9734, "lon": 78.6569},
    "Gujarat": {"lat": 22.2587, "lon": 71.1924},
    "Maharashtra": {"lat": 19.7515, "lon": 75.7139},
    "Karnataka": {"lat": 15.3173, "lon": 75.7139},
    "Goa": {"lat": 15.2993, "lon": 74.1240},
    "Ladakh": {"lat": 34.1526, "lon": 77.5771},
    "Kerala": {"lat": 10.8505, "lon": 76.2711},
    "Tamil Nadu": {"lat": 11.1271, "lon": 78.6569},
    "Andhra Pradesh": {"lat": 15.9129, "lon": 79.7400},
    "Odisha": {"lat": 20.9517, "lon": 85.0985},
    "West Bengal": {"lat": 22.9868, "lon": 87.8550},
    "Jharkhand": {"lat": 23.6102, "lon": 85.2799},
    "Bihar": {"lat": 25.0961, "lon": 85.3131},
    "Assam": {"lat": 26.2006, "lon": 92.9376},
    "Sikkim": {"lat": 27.5330, "lon": 88.5122},
    "Mizoram": {"lat": 23.1645, "lon": 92.9376},
    "Manipur": {"lat": 24.6637, "lon": 93.9063},
    "Meghalaya": {"lat": 25.4670, "lon": 91.3662},
    "Arunachal Pradesh": {"lat": 27.1004, "lon": 93.6166},
    "Nagaland": {"lat": 25.6751, "lon": 94.1086},
    "Tripura": {"lat": 23.7451, "lon": 91.7468},
    "Chhattisgarh": {"lat": 21.2787, "lon": 81.8661},
    "Lakshadweep": {"lat": 10.5667, "lon": 72.6417},
    "Puducherry": {"lat": 11.9416, "lon": 79.8083},
    "Chandigarh": {"lat": 30.7333, "lon": 76.7794},
    "Andaman & Nicobar": {"lat": 11.7401, "lon": 92.6586},
    "Telangana": {"lat": 17.1232, "lon": 79.2088},
    "Dadra & Nagar Haveli and Daman & Diu": {"lat": 20.2376, "lon": 73.0167},
}

_TS_EXTRACT_SQL = """
    COALESCE(
        EXTRACT(YEAR FROM (
            COALESCE(
                {ts_col},
                CASE
                    WHEN ({json_alias} -> '__system' ->> 'submissionDate') ~ '^\\d{{4}}-\\d{{2}}-\\d{{2}}'
                    THEN ({json_alias} -> '__system' ->> 'submissionDate')::timestamptz
                END,
                p.created_at
            ) AT TIME ZONE 'Asia/Kolkata'
        ))::smallint,
        0
    )
"""

_REFRESH_INSERT_SQL = f"""
WITH scoped_plans AS (
    SELECT id, created_at
    FROM plans_planapp
    __PLAN_WHERE__
),
raw_demands AS (
    -- 1. Groundwater Recharge (New)
    SELECT
        p.id AS plan_id,
        {_TS_EXTRACT_SQL.format(ts_col="t.submission_time", json_alias="d")} AS year,
        'groundwater_recharge'::varchar(32) AS sector,
        'new'::varchar(16) AS demand_nature,
        d ->> 'demand_type' AS raw_ownership,
        d ->> 'select_gender' AS raw_gender,
        t.recharge_structure_demand_status AS raw_status
    FROM scoped_plans p
    JOIN odk_groundwater t ON t.plan_id = p.id::text
    CROSS JOIN LATERAL (
        SELECT COALESCE(t.data_groundwater::jsonb, '{{}}'::jsonb) AS d
    ) j
    WHERE NOT COALESCE(t.is_deleted, FALSE)
      AND t.status_re IS DISTINCT FROM 'rejected'

    UNION ALL

    -- 2. Groundwater Recharge (Maintenance)
    SELECT
        p.id AS plan_id,
        {_TS_EXTRACT_SQL.format(ts_col="t.submission_time", json_alias="d")} AS year,
        'groundwater_recharge'::varchar(32) AS sector,
        'maintenance'::varchar(16) AS demand_nature,
        d ->> 'demand_type' AS raw_ownership,
        d ->> 'select_gender' AS raw_gender,
        t.recharge_structure_maintenance_status AS raw_status
    FROM scoped_plans p
    JOIN odk_gw_maintenance t ON t.plan_id = p.id::text
    CROSS JOIN LATERAL (
        SELECT COALESCE(t.data_gw_maintenance::jsonb, '{{}}'::jsonb) AS d
    ) j
    WHERE NOT COALESCE(t.is_deleted, FALSE)

    UNION ALL

    -- 3. Irrigation (New)
    SELECT
        p.id AS plan_id,
        {_TS_EXTRACT_SQL.format(ts_col="t.submission_time", json_alias="d")} AS year,
        'irrigation'::varchar(32) AS sector,
        'new'::varchar(16) AS demand_nature,
        d ->> 'demand_type_irrigation' AS raw_ownership,
        d ->> 'gender' AS raw_gender,
        t.irrigation_work_demand_status AS raw_status
    FROM scoped_plans p
    JOIN odk_irrigation t ON t.plan_id = p.id::text
    CROSS JOIN LATERAL (
        SELECT COALESCE(t.data_agri::jsonb, '{{}}'::jsonb) AS d
    ) j
    WHERE NOT COALESCE(t.is_deleted, FALSE)
      AND t.status_re IS DISTINCT FROM 'rejected'

    UNION ALL

    -- 4. Irrigation (Maintenance)
    SELECT
        p.id AS plan_id,
        {_TS_EXTRACT_SQL.format(ts_col="t.submission_time", json_alias="d")} AS year,
        'irrigation'::varchar(32) AS sector,
        'maintenance'::varchar(16) AS demand_nature,
        d ->> 'demand_type' AS raw_ownership,
        COALESCE(d ->> 'select_gender', d ->> 'gender') AS raw_gender,
        t.irrigation_structure_maintenance_status AS raw_status
    FROM scoped_plans p
    JOIN odk_agri_maintenance t ON t.plan_id = p.id::text
    CROSS JOIN LATERAL (
        SELECT COALESCE(t.data_agri_maintenance::jsonb, '{{}}'::jsonb) AS d
    ) j
    WHERE NOT COALESCE(t.is_deleted, FALSE)

    UNION ALL

    -- 5. Surface Water Maintenance (SWB)
    SELECT
        p.id AS plan_id,
        {_TS_EXTRACT_SQL.format(ts_col="t.submission_time", json_alias="d")} AS year,
        'surface_water_maint'::varchar(32) AS sector,
        'maintenance'::varchar(16) AS demand_nature,
        d ->> 'demand_type' AS raw_ownership,
        d ->> 'select_gender' AS raw_gender,
        t.swb_maintenance_status AS raw_status
    FROM scoped_plans p
    JOIN odk_swb_maintenance t ON t.plan_id = p.id::text
    CROSS JOIN LATERAL (
        SELECT COALESCE(t.data_swb_maintenance::jsonb, '{{}}'::jsonb) AS d
    ) j
    WHERE NOT COALESCE(t.is_deleted, FALSE)

    UNION ALL

    -- 6. Surface Water Maintenance (SWB-RS)
    SELECT
        p.id AS plan_id,
        {_TS_EXTRACT_SQL.format(ts_col="t.submission_time", json_alias="d")} AS year,
        'surface_water_maint'::varchar(32) AS sector,
        'maintenance'::varchar(16) AS demand_nature,
        d ->> 'demand_type' AS raw_ownership,
        d ->> 'select_gender' AS raw_gender,
        t.swb_rs_maintenance_status AS raw_status
    FROM scoped_plans p
    JOIN odk_swb_rs_maintenance t ON t.plan_id = p.id::text
    CROSS JOIN LATERAL (
        SELECT COALESCE(t.data_swb_rs_maintenance::jsonb, '{{}}'::jsonb) AS d
    ) j
    WHERE NOT COALESCE(t.is_deleted, FALSE)

    UNION ALL

    -- 7. Agrohorticulture (New)
    SELECT
        p.id AS plan_id,
        {_TS_EXTRACT_SQL.format(ts_col="t.submission_time", json_alias="d")} AS year,
        'agrohorticulture'::varchar(32) AS sector,
        'new'::varchar(16) AS demand_nature,
        d ->> 'demand_type_plantations' AS raw_ownership,
        d ->> 'gender' AS raw_gender,
        t.agrohorticulture_demand_status AS raw_status
    FROM scoped_plans p
    JOIN odk_agrohorticulture t ON t.plan_id = p.id::text
    CROSS JOIN LATERAL (
        SELECT COALESCE(t.data_agohorticulture::jsonb, '{{}}'::jsonb) AS d
    ) j
    WHERE NOT COALESCE(t.is_deleted, FALSE)
      AND t.status_re IS DISTINCT FROM 'rejected'

    UNION ALL

    -- 8. Livelihood (New — single pass over odk_livelihood for all 4 sub-demands;
    --    plantations from the livelihood form remain under Livelihood)
    SELECT
        p.id AS plan_id,
        {_TS_EXTRACT_SQL.format(ts_col="t.submission_time", json_alias="dl")} AS year,
        'livelihood'::varchar(32) AS sector,
        'new'::varchar(16) AS demand_nature,
        sub.raw_ownership,
        sub.raw_gender,
        sub.raw_status
    FROM scoped_plans p
    JOIN odk_livelihood t ON t.plan_id = p.id::text
    CROSS JOIN LATERAL (
        SELECT COALESCE(t.data_livelihood::jsonb, '{{}}'::jsonb) AS dl
    ) j0
    CROSS JOIN LATERAL (
        SELECT
            CASE WHEN jsonb_typeof(dl -> 'Livestock') = 'object' THEN dl -> 'Livestock' ELSE '{{}}'::jsonb END AS liv,
            CASE WHEN jsonb_typeof(dl -> 'fisheries') = 'object' THEN dl -> 'fisheries' ELSE '{{}}'::jsonb END AS fish,
            CASE WHEN jsonb_typeof(dl -> 'plantations') = 'object' THEN dl -> 'plantations' ELSE '{{}}'::jsonb END AS plt,
            CASE WHEN jsonb_typeof(dl -> 'kitchen_gardens') = 'object' THEN dl -> 'kitchen_gardens' ELSE '{{}}'::jsonb END AS kg
    ) j1
    CROSS JOIN LATERAL (
        VALUES
            (
                lower(COALESCE(liv ->> 'is_demand_livestock', '')) = 'yes'
                    OR lower(COALESCE(dl ->> 'select_one_demand_promoting_livestock', '')) = 'yes',
                liv ->> 'livestock_demand',
                liv ->> 'gender_livestock',
                t.livestock_demand_status
            ),
            (
                lower(COALESCE(fish ->> 'is_demand_fisheris', '')) = 'yes'
                    OR lower(COALESCE(dl ->> 'select_one_demand_promoting_fisheries', '')) = 'yes',
                fish ->> 'demand_type_fisheries',
                fish ->> 'gender_fisheries',
                t.fisheries_demand_status
            ),
            (
                lower(COALESCE(dl ->> 'select_one_demand_plantation', '')) = 'yes'
                    OR lower(COALESCE(plt ->> 'select_plantation_demands', '')) = 'yes',
                plt ->> 'demand_type_plantations',
                plt ->> 'gender',
                t.plantation_demand_status
            ),
            (
                lower(COALESCE(dl ->> 'indi_assets', '')) = 'yes'
                    OR lower(COALESCE(kg ->> 'assets_kg', '')) = 'yes',
                kg ->> 'demand_type_kitchen_garden',
                kg ->> 'gender_kitchen_gardens',
                t.kitchen_garden_demand_status
            )
    ) AS sub(is_active, raw_ownership, raw_gender, raw_status)
    WHERE NOT COALESCE(t.is_deleted, FALSE)
      AND t.status_re IS DISTINCT FROM 'rejected'
      AND sub.is_active
),
normalized AS (
    SELECT
        plan_id,
        year,
        sector,
        demand_nature,
        CASE
            WHEN replace(lower(btrim(COALESCE(raw_ownership, ''))), '_', ' ') IN (
                'community', 'community well', 'community demand',
                'public', 'public well', 'shared among families'
            ) THEN 'community'
            WHEN replace(lower(btrim(COALESCE(raw_ownership, ''))), '_', ' ') IN (
                'private', 'privately owned', 'individual demand'
            ) THEN 'individual'
            ELSE 'unclassified'
        END AS ownership,
        CASE
            WHEN lower(btrim(COALESCE(raw_gender, ''))) IN ('female', 'f', 'woman', 'women')
                THEN 'female'
            WHEN lower(btrim(COALESCE(raw_gender, ''))) IN ('male', 'm', 'man', 'men')
                THEN 'male'
            WHEN lower(btrim(COALESCE(raw_gender, ''))) IN (
                'other', 'others', 'o', 'transgender', 'third gender'
            ) THEN 'other'
            ELSE 'unknown'
        END AS gender,
        CASE
            WHEN upper(btrim(COALESCE(raw_status, ''))) IN (
                'PENDING', 'SUBMITTED', 'APPROVED', 'REJECTED', 'REVERTED'
            ) THEN upper(btrim(raw_status))
            ELSE 'PENDING'
        END AS status
    FROM raw_demands
)
INSERT INTO dpr_plan_demand_summary (
    plan_id, year, sector, demand_nature, ownership, gender, status, demand_count
)
SELECT
    plan_id,
    year,
    sector,
    demand_nature,
    ownership,
    gender,
    status,
    COUNT(*)::integer AS demand_count
FROM normalized
GROUP BY plan_id, year, sector, demand_nature, ownership, gender, status
"""


def _normalize_plan_ids(plan_ids):
    """Coerce an int, str, or iterable of plan IDs into a sorted unique list of ints."""
    if plan_ids is None:
        return None
    if isinstance(plan_ids, (int, str)):
        plan_ids = [plan_ids]
    result = set()
    for pid in plan_ids:
        if pid is None or pid == "":
            continue
        try:
            result.add(int(pid))
        except (TypeError, ValueError):
            continue
    return sorted(result)


def backfill_agrohorticulture_submission_time():
    """
    Idempotently backfill NULL submission_time rows on odk_agrohorticulture from
    data_agohorticulture->__system->>submissionDate, falling back to
    plans_planapp.created_at. Returns number of rows updated.
    """
    sql = """
        UPDATE odk_agrohorticulture h
        SET submission_time = COALESCE(
            CASE
                WHEN (h.data_agohorticulture::jsonb -> '__system' ->> 'submissionDate') ~ '^\\d{4}-\\d{2}-\\d{2}'
                THEN (h.data_agohorticulture::jsonb -> '__system' ->> 'submissionDate')::timestamptz
            END,
            p.created_at
        )
        FROM plans_planapp p
        WHERE h.submission_time IS NULL
          AND h.plan_id = p.id::text
    """
    with connection.cursor() as cur:
        cur.execute(sql)
        return cur.rowcount


def refresh_plan_demand_summary(plan_ids=None):
    """
    Recompute rows in `dpr_plan_demand_summary`.

    - plan_ids=None: full rebuild across all plans in `plans_planapp`.
    - plan_ids=[...]: incremental delete + re-insert for only those plans (~3ms for 1 plan).

    Returns the number of summary rows inserted.
    """
    normalized_ids = _normalize_plan_ids(plan_ids)
    if normalized_ids is not None and len(normalized_ids) == 0:
        return 0

    with transaction.atomic(), connection.cursor() as cur:
        if normalized_ids is None:
            cur.execute("DELETE FROM dpr_plan_demand_summary")
            cur.execute(_REFRESH_INSERT_SQL.replace("__PLAN_WHERE__", ""))
        else:
            cur.execute(
                "DELETE FROM dpr_plan_demand_summary WHERE plan_id = ANY(%s)",
                [normalized_ids],
            )
            cur.execute(
                _REFRESH_INSERT_SQL.replace("__PLAN_WHERE__", "WHERE id = ANY(%s)"),
                [normalized_ids],
            )
        return cur.rowcount


def safe_refresh_plan_demand_summary(plan_ids):
    """Best-effort incremental refresh for write hooks so a rollup hiccup never
    breaks the primary API write."""
    try:
        return refresh_plan_demand_summary(plan_ids)
    except Exception:
        logger.exception(
            "Failed to incrementally refresh dpr_plan_demand_summary for plan_ids=%s",
            plan_ids,
        )
        return 0


# ---------------------------------------------------------------------------
# Demands Dashboard Query Engine
# ---------------------------------------------------------------------------


def _scoped_plan_queryset(filters):
    """
    Build the scoped PlanApp queryset.
    Matches existing DPR analytics rules: enabled=True, excludes test/demo plans
    and CFPT org unless an explicit plan_id is given.
    """
    qs = PlanApp.objects.filter(enabled=True)

    if filters.get("plan_id"):
        return qs.filter(id=filters["plan_id"])

    qs = qs.exclude(Q(plan__icontains="test") | Q(plan__icontains="demo")).exclude(
        organization_id=CFPT_ORG_ID
    )
    if filters.get("organization_id"):
        qs = qs.filter(organization_id=filters["organization_id"])
    if filters.get("project_id"):
        qs = qs.filter(project_id=filters["project_id"])
    if filters.get("tehsil_id"):
        qs = qs.filter(tehsil_soi_id=filters["tehsil_id"])
    elif filters.get("district_id"):
        qs = qs.filter(district_soi_id=filters["district_id"])
    elif filters.get("state_id"):
        qs = qs.filter(state_soi_id=filters["state_id"])
    return qs


def _resolve_scope(filters):
    """Determine current drill-down scope metadata and child map-pin level."""
    from geoadmin.models import DistrictSOI, StateSOI, TehsilSOI

    if filters.get("plan_id"):
        plan = (
            PlanApp.objects.filter(id=filters["plan_id"])
            .select_related("state_soi", "district_soi", "tehsil_soi")
            .first()
        )
        parents = []
        if plan and plan.state_soi:
            parents.append(
                {
                    "level": "state",
                    "id": plan.state_soi_id,
                    "name": plan.state_soi.state_name,
                }
            )
        if plan and plan.district_soi:
            parents.append(
                {
                    "level": "district",
                    "id": plan.district_soi_id,
                    "name": plan.district_soi.district_name,
                }
            )
        if plan and plan.tehsil_soi:
            parents.append(
                {
                    "level": "tehsil",
                    "id": plan.tehsil_soi_id,
                    "name": plan.tehsil_soi.tehsil_name,
                }
            )
        return (
            {
                "level": "plan",
                "id": filters["plan_id"],
                "name": plan.plan if plan else None,
                "parents": parents,
            },
            None,
        )

    if filters.get("tehsil_id"):
        tehsil = (
            TehsilSOI.objects.filter(id=filters["tehsil_id"])
            .select_related("district", "district__state")
            .first()
        )
        parents = []
        if tehsil and tehsil.district and tehsil.district.state:
            parents.append(
                {
                    "level": "state",
                    "id": tehsil.district.state_id,
                    "name": tehsil.district.state.state_name,
                }
            )
        if tehsil and tehsil.district:
            parents.append(
                {
                    "level": "district",
                    "id": tehsil.district_id,
                    "name": tehsil.district.district_name,
                }
            )
        return (
            {
                "level": "tehsil",
                "id": filters["tehsil_id"],
                "name": tehsil.tehsil_name if tehsil else None,
                "parents": parents,
            },
            "plan",
        )

    if filters.get("district_id"):
        district = (
            DistrictSOI.objects.filter(id=filters["district_id"])
            .select_related("state")
            .first()
        )
        parents = []
        if district and district.state:
            parents.append(
                {
                    "level": "state",
                    "id": district.state_id,
                    "name": district.state.state_name,
                }
            )
        return (
            {
                "level": "district",
                "id": filters["district_id"],
                "name": district.district_name if district else None,
                "parents": parents,
            },
            "tehsil",
        )

    if filters.get("state_id"):
        state = StateSOI.objects.filter(id=filters["state_id"]).first()
        return (
            {
                "level": "state",
                "id": filters["state_id"],
                "name": state.state_name if state else None,
                "parents": [],
            },
            "district",
        )

    return {"level": "country", "id": None, "name": "All India", "parents": []}, "state"


def _pct(numerator, denominator):
    if not denominator:
        return 0.0
    return round((numerator / denominator) * 100.0, 1)


def _build_map_pins(summary_qs, child_level):
    if child_level is None:
        return {"level": None, "items": []}

    valid_lat_filter = Q(plan__latitude__isnull=False) & ~Q(plan__latitude=0)
    valid_lon_filter = Q(plan__longitude__isnull=False) & ~Q(plan__longitude=0)

    if child_level == "state":
        rows = (
            summary_qs.filter(plan__state_soi__isnull=False)
            .values("plan__state_soi_id", "plan__state_soi__state_name")
            .annotate(
                total_demands=Sum("demand_count"),
                pending=Sum("demand_count", filter=Q(status="PENDING")),
                submitted=Sum("demand_count", filter=Q(status="SUBMITTED")),
                approved=Sum("demand_count", filter=Q(status="APPROVED")),
                rejected=Sum("demand_count", filter=Q(status="REJECTED")),
                reverted=Sum("demand_count", filter=Q(status="REVERTED")),
                plan_count=Count("plan_id", distinct=True),
                avg_lat=Avg("plan__latitude", filter=valid_lat_filter),
                avg_lon=Avg("plan__longitude", filter=valid_lon_filter),
            )
            .order_by("-total_demands")
        )
        items = []
        for r in rows:
            name = r["plan__state_soi__state_name"]
            centroid = STATE_CENTROIDS.get(name) or {}
            lat = centroid.get("lat")
            lon = centroid.get("lon")
            if lat is None and r["avg_lat"] is not None:
                lat = float(r["avg_lat"])
            if lon is None and r["avg_lon"] is not None:
                lon = float(r["avg_lon"])
            items.append(
                {
                    "id": r["plan__state_soi_id"],
                    "name": name,
                    "lat": round(lat, 6) if lat is not None else None,
                    "lon": round(lon, 6) if lon is not None else None,
                    "total_demands": r["total_demands"] or 0,
                    "pending": r["pending"] or 0,
                    "submitted": r["submitted"] or 0,
                    "approved": r["approved"] or 0,
                    "rejected": r["rejected"] or 0,
                    "reverted": r["reverted"] or 0,
                    "plan_count": r["plan_count"] or 0,
                }
            )
        return {"level": "state", "items": items}

    if child_level == "district":
        rows = (
            summary_qs.filter(plan__district_soi__isnull=False)
            .values("plan__district_soi_id", "plan__district_soi__district_name")
            .annotate(
                total_demands=Sum("demand_count"),
                pending=Sum("demand_count", filter=Q(status="PENDING")),
                submitted=Sum("demand_count", filter=Q(status="SUBMITTED")),
                approved=Sum("demand_count", filter=Q(status="APPROVED")),
                rejected=Sum("demand_count", filter=Q(status="REJECTED")),
                reverted=Sum("demand_count", filter=Q(status="REVERTED")),
                plan_count=Count("plan_id", distinct=True),
                avg_lat=Avg("plan__latitude", filter=valid_lat_filter),
                avg_lon=Avg("plan__longitude", filter=valid_lon_filter),
            )
            .order_by("-total_demands")
        )
        return {
            "level": "district",
            "items": [
                {
                    "id": r["plan__district_soi_id"],
                    "name": r["plan__district_soi__district_name"],
                    "lat": round(float(r["avg_lat"]), 6)
                    if r["avg_lat"] is not None
                    else None,
                    "lon": round(float(r["avg_lon"]), 6)
                    if r["avg_lon"] is not None
                    else None,
                    "total_demands": r["total_demands"] or 0,
                    "pending": r["pending"] or 0,
                    "submitted": r["submitted"] or 0,
                    "approved": r["approved"] or 0,
                    "rejected": r["rejected"] or 0,
                    "reverted": r["reverted"] or 0,
                    "plan_count": r["plan_count"] or 0,
                }
                for r in rows
            ],
        }

    if child_level == "tehsil":
        rows = (
            summary_qs.filter(plan__tehsil_soi__isnull=False)
            .values("plan__tehsil_soi_id", "plan__tehsil_soi__tehsil_name")
            .annotate(
                total_demands=Sum("demand_count"),
                pending=Sum("demand_count", filter=Q(status="PENDING")),
                submitted=Sum("demand_count", filter=Q(status="SUBMITTED")),
                approved=Sum("demand_count", filter=Q(status="APPROVED")),
                rejected=Sum("demand_count", filter=Q(status="REJECTED")),
                reverted=Sum("demand_count", filter=Q(status="REVERTED")),
                plan_count=Count("plan_id", distinct=True),
                avg_lat=Avg("plan__latitude", filter=valid_lat_filter),
                avg_lon=Avg("plan__longitude", filter=valid_lon_filter),
            )
            .order_by("-total_demands")
        )
        return {
            "level": "tehsil",
            "items": [
                {
                    "id": r["plan__tehsil_soi_id"],
                    "name": r["plan__tehsil_soi__tehsil_name"],
                    "lat": round(float(r["avg_lat"]), 6)
                    if r["avg_lat"] is not None
                    else None,
                    "lon": round(float(r["avg_lon"]), 6)
                    if r["avg_lon"] is not None
                    else None,
                    "total_demands": r["total_demands"] or 0,
                    "pending": r["pending"] or 0,
                    "submitted": r["submitted"] or 0,
                    "approved": r["approved"] or 0,
                    "rejected": r["rejected"] or 0,
                    "reverted": r["reverted"] or 0,
                    "plan_count": r["plan_count"] or 0,
                }
                for r in rows
            ],
        }

    # child_level == "plan"
    rows = (
        summary_qs.values(
            "plan_id",
            "plan__plan",
            "plan__village_name",
            "plan__latitude",
            "plan__longitude",
            "plan__coord_source",
        )
        .annotate(
            total_demands=Sum("demand_count"),
            pending=Sum("demand_count", filter=Q(status="PENDING")),
            submitted=Sum("demand_count", filter=Q(status="SUBMITTED")),
            approved=Sum("demand_count", filter=Q(status="APPROVED")),
            rejected=Sum("demand_count", filter=Q(status="REJECTED")),
            reverted=Sum("demand_count", filter=Q(status="REVERTED")),
        )
        .order_by("-total_demands")
    )
    return {
        "level": "plan",
        "items": [
            {
                "id": r["plan_id"],
                "name": r["plan__plan"],
                "village_name": r["plan__village_name"],
                "lat": float(r["plan__latitude"])
                if r["plan__latitude"] is not None
                else None,
                "lon": float(r["plan__longitude"])
                if r["plan__longitude"] is not None
                else None,
                "coord_source": r["plan__coord_source"],
                "total_demands": r["total_demands"] or 0,
                "pending": r["pending"] or 0,
                "submitted": r["submitted"] or 0,
                "approved": r["approved"] or 0,
                "rejected": r["rejected"] or 0,
                "reverted": r["reverted"] or 0,
                "plan_count": 1,
            }
            for r in rows
        ],
    }


def get_demands_dashboard(filters=None):
    """
    Query `dpr_plan_demand_summary` to return the complete Demands Dashboard
    payload (overview + 5 sectors + available_years + child map_pins) in O(ms).

    Approval status semantics (agreed):
      - pending   = demands raised awaiting submission
      - submitted = demands with status SUBMITTED
      - approved  = demands with status APPROVED
      - rejected  = demands with status REJECTED
      - reverted  = demands with status REVERTED
      - total_demands = sum of all active demands
    """
    filters = filters or {}
    scoped_plans = _scoped_plan_queryset(filters)

    base_summary_qs = PlanDemandSummary.objects.filter(plan__in=scoped_plans)

    # Available years ignore the `years` filter so the UI always sees all
    # selectable year pills for the current geo/org scope.
    available_years = sorted(
        yr
        for yr in base_summary_qs.exclude(year=0)
        .values_list("year", flat=True)
        .distinct()
    )

    years = filters.get("years")
    summary_qs = base_summary_qs
    if years:
        summary_qs = summary_qs.filter(year__in=years)

    # Single compact GROUP BY across the 5 tiny enum columns (~100 rows max).
    bucket_rows = list(
        summary_qs.values(
            "sector", "demand_nature", "ownership", "gender", "status"
        ).annotate(total=Sum("demand_count"))
    )

    plan_count = summary_qs.values("plan_id").distinct().count()

    # Accumulate overview and per-sector stats in memory from the tiny bucket set.
    def _empty_bucket():
        return {
            "total": 0,
            "new": 0,
            "maintenance": 0,
            "ownership": {"community": 0, "individual": 0, "unclassified": 0},
            "status": {
                "PENDING": 0,
                "SUBMITTED": 0,
                "APPROVED": 0,
                "REJECTED": 0,
                "REVERTED": 0,
            },
            "gender": {"female": 0, "male": 0, "other": 0, "unknown": 0},
        }

    overall = _empty_bucket()
    by_sector = {key: _empty_bucket() for key, _label in SECTORS}

    for row in bucket_rows:
        cnt = row["total"] or 0
        if not cnt:
            continue
        sec = row["sector"]
        nat = row["demand_nature"]
        own = row["ownership"]
        gen = row["gender"]
        st = row["status"]

        targets = [overall]
        if sec in by_sector:
            targets.append(by_sector[sec])

        for b in targets:
            b["total"] += cnt
            if nat in ("new", "maintenance"):
                b[nat] += cnt
            if own in b["ownership"]:
                b["ownership"][own] += cnt
            if st in b["status"]:
                b["status"][st] += cnt
            if gen in b["gender"]:
                b["gender"][gen] += cnt

    def _gender_block(g):
        known = g["female"] + g["male"] + g["other"]
        return {
            "female": g["female"],
            "male": g["male"],
            "other": g["other"],
            "unknown": g["unknown"],
            "female_pct": _pct(g["female"], known) if known else None,
        }

    overall_total = overall["total"]
    overall_approved = overall["status"]["APPROVED"]
    overall_submitted = overall["status"]["SUBMITTED"]
    overall_pending = overall["status"]["PENDING"]

    by_category = []
    for key, label in SECTORS:
        b = by_sector[key]
        sec_total = b["total"]
        sec_approved = b["status"]["APPROVED"]
        sec_submitted = b["status"]["SUBMITTED"]
        by_category.append(
            {
                "key": key,
                "label": label,
                "total": sec_total,
                "pending": b["status"]["PENDING"],
                "submitted": sec_submitted,
                "approved": sec_approved,
                "rejected": b["status"]["REJECTED"],
                "reverted": b["status"]["REVERTED"],
                "approval_pct": _pct(sec_approved, sec_total),
                "new": b["new"],
                "maintenance": b["maintenance"],
                "ownership": b["ownership"],
                "gender": _gender_block(b["gender"]),
            }
        )

    scope, child_level = _resolve_scope(filters)
    map_pins = _build_map_pins(summary_qs, child_level)

    return {
        "scope": scope,
        "filters_applied": {
            "state_id": filters.get("state_id"),
            "district_id": filters.get("district_id"),
            "tehsil_id": filters.get("tehsil_id"),
            "plan_id": filters.get("plan_id"),
            "organization_id": filters.get("organization_id"),
            "project_id": filters.get("project_id"),
            "years": years or None,
        },
        "available_years": available_years,
        "overview": {
            "total_demands": overall_total,
            "plan_count": plan_count,
            "ownership": overall["ownership"],
            "approval_status": {
                "pending": overall_pending,
                "submitted": overall_submitted,
                "approved": overall_approved,
                "rejected": overall["status"]["REJECTED"],
                "reverted": overall["status"]["REVERTED"],
                "approval_pct": _pct(overall_approved, overall_total),
            },
            "demand_type": {
                "new": overall["new"],
                "maintenance": overall["maintenance"],
            },
            "gender": _gender_block(overall["gender"]),
        },
        "by_category": by_category,
        "map_pins": map_pins,
    }


def get_demand_type_counts_from_summary(plan_ids):
    """
    Fast replacement for `plans.views._count_demand_types(plan_id_strs)` backed
    by `dpr_plan_demand_summary`. Falls back to None if the rollup table is
    empty (e.g. before initial backfill) so callers can decide whether to fall
    back to raw tables.
    """
    int_ids = _normalize_plan_ids(plan_ids)
    if not int_ids:
        return {
            "community_demands": 0,
            "individual_demands": 0,
            "unclassified_demands": 0,
            "total_classified_demands": 0,
            "total_demands": 0,
        }

    if not PlanDemandSummary.objects.exists():
        return None

    rows = (
        PlanDemandSummary.objects.filter(plan_id__in=int_ids)
        .values("ownership")
        .annotate(total=Sum("demand_count"))
    )
    counts = {r["ownership"]: r["total"] or 0 for r in rows}
    community = counts.get("community", 0)
    individual = counts.get("individual", 0)
    unclassified = counts.get("unclassified", 0)
    total = community + individual + unclassified
    return {
        "community_demands": community,
        "individual_demands": individual,
        "unclassified_demands": unclassified,
        "total_classified_demands": community + individual,
        "total_demands": total,
    }
