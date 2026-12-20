import json
from datetime import timedelta

from django.http import HttpRequest
from django.utils import timezone
from rest_framework import status
from rest_framework.decorators import api_view, schema
from rest_framework.request import Request
from rest_framework.response import Response

from drf_yasg.utils import swagger_auto_schema

from public_api.swagger_schemas import generate_api_key_schema
from utilities.auth_check_decorator import api_security_check
from utilities.auth_utils import auth_free

from .models import StateSOI, DistrictSOI, TehsilSOI, UserAPIKey, GramPanchayat
from .serializers import BlockSerializer, DistrictSerializer, StateSerializer
from .utils import activated_tehsils, normalize_name, transform_data
from plans.models import PlanApp


def _filter_rows_fuzzy(rows, field_name, search_term, *, is_state=False):
    """Filter serialized admin rows using exact/alias/phonetic fuzzy similarity."""
    term = str(search_term or "").strip()
    if not term:
        return rows
    try:
        from utilities.fuzzy_search import normalize_name_bundle, score_string_similarity

        q_bnd = normalize_name_bundle(term, include_state_abbreviations=is_state)
        t_low = term.lower()
        scored = []
        for row in rows:
            val = str(row.get(field_name) or "")
            if t_low in val.lower():
                scored.append((100.0, row))
                continue
            sim = score_string_similarity(
                q_bnd,
                normalize_name_bundle(val, include_state_abbreviations=is_state),
            )
            if sim.score >= 70.0:
                scored.append((sim.score, row))
        scored.sort(key=lambda pair: (-pair[0], str(pair[1].get(field_name) or "")))
        return [pair[1] for pair in scored]
    except Exception:
        t_low = term.lower()
        return [r for r in rows if t_low in str(r.get(field_name) or "").lower()]


# state id is the census code while the district id is the id of the district from the DB
# block id is the id of the block from the DB
@api_security_check(auth_type="Auth_free")
@schema(None)
def get_states(request):
    try:
        states = StateSOI.objects.all()
        serializer = StateSerializer(states, many=True)
        states_data = serializer.data

        for state in states_data:
            state["normalized_state_name"] = normalize_name(state["state_name"])
        search_q = (request.query_params.get("q") or request.query_params.get("search") or "").strip()
        if search_q:
            states_data = _filter_rows_fuzzy(states_data, "state_name", search_q, is_state=True)
        return Response({"states": states_data}, status=status.HTTP_200_OK)
    except Exception as e:
        print("Exception in get_states api :: ", e)
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_security_check(auth_type="Auth_free")
@schema(None)
def get_districts(request, state_id):
    try:
        districts = DistrictSOI.objects.filter(state_id=state_id)
        serializer = DistrictSerializer(districts, many=True)
        districts_data = serializer.data

        for district in districts_data:
            district["normalized_district_name"] = normalize_name(
                district["district_name"]
            )
        search_q = (request.query_params.get("q") or request.query_params.get("search") or "").strip()
        if search_q:
            districts_data = _filter_rows_fuzzy(districts_data, "district_name", search_q)
        return Response({"districts": districts_data}, status=status.HTTP_200_OK)
    except Exception as e:
        print("Exception in get_districts api :: ", e)
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_security_check(auth_type="Auth_free")
@schema(None)
def get_blocks(request, district_id):
    try:
        blocks = TehsilSOI.objects.filter(district=district_id)
        serializer = BlockSerializer(blocks, many=True)
        tehsils_data = serializer.data

        for tehsil in tehsils_data:
            tehsil["normalized_tehsil_name"] = normalize_name(tehsil["tehsil_name"])
            tehsil["normalized_block_name"] = normalize_name(tehsil["tehsil_name"])
            tehsil["block_name"] = tehsil["tehsil_name"]
        search_q = (request.query_params.get("q") or request.query_params.get("search") or "").strip()
        if search_q:
            tehsils_data = _filter_rows_fuzzy(tehsils_data, "tehsil_name", search_q)
        return Response({"blocks": tehsils_data}, status=status.HTTP_200_OK)
    except Exception as e:
        print("Exception in get_blocks api :: ", e)
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_security_check(auth_type="Auth_free")
@schema(None)
def proposed_blocks(request):
    try:
        response_data = activated_tehsils()
        transformed_data = transform_data(data=response_data)
        search_q = (request.query_params.get("q") or request.query_params.get("search") or "").strip()
        if search_q:
            from utilities.fuzzy_search import normalize_name_bundle, score_string_similarity

            q_bnd = normalize_name_bundle(search_q, include_state_abbreviations=True)
            t_low = search_q.lower()

            def _hit(label):
                val = str(label or "")
                if t_low in val.lower():
                    return True
                return score_string_similarity(q_bnd, normalize_name_bundle(val, include_state_abbreviations=True)).score >= 70.0

            filtered = []
            for st_item in transformed_data:
                if _hit(st_item.get("label")):
                    filtered.append(st_item)
                    continue
                d_kept = []
                for dt_item in st_item.get("district") or []:
                    if _hit(dt_item.get("label")):
                        d_kept.append(dt_item)
                        continue
                    b_kept = [b_item for b_item in (dt_item.get("blocks") or []) if _hit(b_item.get("label"))]
                    if b_kept:
                        d_kept.append({**dt_item, "blocks": b_kept})
                if d_kept:
                    filtered.append({**st_item, "district": d_kept})
            transformed_data = filtered
        return Response(transformed_data, status=status.HTTP_200_OK)
    except Exception as e:
        print("Exception in proposed_blocks api :: ", e)
        return Response(
            {"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR
        )


@api_view(["PATCH"])
@auth_free
@schema(None)
def activate_location(request):
    """
    Update activation status of a location (state/district/block).

    Request body should contain:
    {
        "location_type": "state|district|block",
        "location_id": str,
        "active": bool
    }

    Hierarchical validation rules:
    - Districts can only be activated if their State is active
    - Blocks can only be activated if both their State and District are active
    """
    try:
        location_type = request.data.get("location_type")
        location_id = request.data.get("location_id")
        active = request.data.get("active")
        location_name = (
            request.data.get("location_name")
            or request.data.get("name")
            or request.data.get("q")
            or ""
        ).strip()

        if not location_id and location_name and location_type in ["state", "district", "block"]:
            try:
                from utilities.fuzzy_search import resolve_admin_hierarchy_fuzzy

                st_h = (request.data.get("state") or "").strip() or None
                dt_h = (request.data.get("district") or "").strip() or None
                fres = resolve_admin_hierarchy_fuzzy(
                    state=location_name if location_type == "state" else st_h,
                    district=location_name if location_type == "district" else dt_h,
                    tehsil=location_name if location_type == "block" else None,
                    source="soi",
                )
                if fres.get("resolved"):
                    if location_type == "state" and fres.get("state"):
                        obj = StateSOI.objects.filter(state_name__iexact=fres["state"]).first()
                        location_id = obj.id if obj else location_id
                    elif location_type == "district" and fres.get("district"):
                        qs = DistrictSOI.objects.filter(district_name__iexact=fres["district"])
                        if fres.get("state"):
                            qs = qs.filter(state__state_name__iexact=fres["state"])
                        obj = qs.first()
                        location_id = obj.id if obj else location_id
                    elif location_type == "block" and fres.get("tehsil"):
                        qs = TehsilSOI.objects.filter(tehsil_name__iexact=fres["tehsil"])
                        if fres.get("district"):
                            qs = qs.filter(district__district_name__iexact=fres["district"])
                        if fres.get("state"):
                            qs = qs.filter(district__state__state_name__iexact=fres["state"])
                        obj = qs.first()
                        location_id = obj.id if obj else location_id
            except Exception:
                pass

        if not all([location_type, location_id, active is not None]):
            return Response(
                {
                    "error": "Missing required fields. Please provide location_type, location_id, and active status"
                },
                status=status.HTTP_400_BAD_REQUEST,
            )

        if location_type not in ["state", "district", "block"]:
            return Response(
                {
                    "error": "Invalid location_type. Must be one of: state, district, block"
                },
                status=status.HTTP_400_BAD_REQUEST,
            )

        try:
            if location_type == "state":
                location = StateSOI.objects.get(id=location_id)
            elif location_type == "district":
                location = DistrictSOI.objects.get(id=location_id)

                if active and not location.state.active_status:
                    return Response(
                        {"error": "State not active yet, please activate."},
                        status=status.HTTP_400_BAD_REQUEST,
                    )
            else:
                location = TehsilSOI.objects.get(id=location_id)

                if active:
                    state_active = location.district.state.active_status
                    district_active = location.district.active_status

                    if not state_active and not district_active:
                        return Response(
                            {
                                "error": "State and District not active yet, please activate them first."
                            },
                            status=status.HTTP_400_BAD_REQUEST,
                        )
                    elif not district_active:
                        return Response(
                            {"error": "District not active yet, please activate."},
                            status=status.HTTP_400_BAD_REQUEST,
                        )
                    elif not state_active:
                        return Response(
                            {"error": "State not active yet, please activate."},
                            status=status.HTTP_400_BAD_REQUEST,
                        )

            if location.active_status != active:
                location.active_status = active
                location.save()
                message = (
                    "Successfully activated a location"
                    if active
                    else "Successfully deactivated a location"
                )
                return Response(
                    {
                        "message": message,
                        "location_type": location_type,
                        "location_id": location_id,
                        "active": active,
                    },
                    status=status.HTTP_200_OK,
                )
            else:
                message = (
                    "Location already active" if active else "Location already inactive"
                )
                return Response(
                    {
                        "message": message,
                        "location_type": location_type,
                        "location_id": location_id,
                        "active": active,
                    },
                    status=status.HTTP_200_OK,
                )

        except (
            StateSOI.DoesNotExist,
            DistrictSOI.DoesNotExist,
            TehsilSOI.DoesNotExist,
        ):
            return Response(
                {"error": f"{location_type.title()} with id {location_id} not found"},
                status=status.HTTP_404_NOT_FOUND,
            )

    except Exception as e:
        print(f"Exception in activate_location api: {e}")
        return Response({"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@swagger_auto_schema(**generate_api_key_schema)
@api_security_check(allowed_methods="POST")
def generate_api_key(request):
    """
    Single API for generating and deactivating API keys
    POST /api/v1/generate_api_key/

    Generate new API key (default action - no params needed):
    {}
    OR
    {
        "name": "My API Key",
        "expiry_days": 30
    }

    Deactivate API key:
    {
        "action": "deactivate",
        "user_id": 123,
        "api_key": "knog3H.OZ7LCmWNjLWK6HcaxUEM1tP2"
    }
    """
    try:
        if request.content_type == "application/json":
            data = json.loads(request.body)
        else:
            data = request.POST

        action = data.get("action", "generate")
        if action == "generate":
            try:
                expiry_days = int(data.get("expiry_days", 3000))
                name = data.get(
                    "name", f"API Key {timezone.now().strftime('%Y-%m-%d %H:%M')}"
                )

                expires_at = timezone.now() + timedelta(days=expiry_days)
                api_key_obj, generated_key = UserAPIKey.objects.create_key(
                    user=request.user, name=name, expires_at=expires_at
                )

                api_key_obj.api_key = generated_key
                api_key_obj.save()

                response_data = {
                    "action": "generate",
                    "success": True,
                    "message": "API key generated successfully",
                    "data": {
                        "api_key": generated_key,
                        "is_active": api_key_obj.is_active,
                        "expires_at": api_key_obj.expires_at,
                        "created_at": api_key_obj.created_at,
                    },
                }

                return Response(response_data, status=status.HTTP_201_CREATED)

            except ValueError:
                return Response(
                    {"success": False, "error": "Invalid expiry_days value"},
                    status=status.HTTP_400_BAD_REQUEST,
                )

        elif action == "deactivate":
            user_id = data.get("user_id")
            api_key = data.get("api_key")

            if not user_id or not api_key:
                return Response(
                    {
                        "success": False,
                        "error": "user_id and api_key are required for deactivation",
                    },
                    status=status.HTTP_400_BAD_REQUEST,
                )

            try:
                api_key_obj = UserAPIKey.objects.get(user_id=user_id, api_key=api_key)
                api_key_obj.is_active = False
                api_key_obj.expires_at = timezone.now()
                api_key_obj.save(update_fields=["is_active", "expires_at"])

                response_data = {
                    "action": "deactivate",
                    "success": True,
                    "message": "API key deactivated successfully",
                    "data": {
                        "api_key": api_key,
                        "is_active": api_key_obj.is_active,
                        "expires_at": api_key_obj.expires_at,
                    },
                }

                return Response(response_data, status=status.HTTP_200_OK)

            except UserAPIKey.DoesNotExist:
                return Response(
                    {"success": False, "error": "API key not found"},
                    status=status.HTTP_404_NOT_FOUND,
                )

        else:
            return Response(
                {"error": "Invalid action. Use: generate, deactivate"},
                status=status.HTTP_400_BAD_REQUEST,
            )

    except Exception as e:
        return Response(
            {"success": False, "error": str(e)},
            status=status.HTTP_500_INTERNAL_SERVER_ERROR,
        )


@api_security_check()
@schema(None)
def get_user_api_keys(request):
    """
    Get all API keys for the authenticated user (Simplified version)
    GET /api/v1/get_user_api_keys/
    """
    try:
        api_keys = UserAPIKey.objects.filter(
            user=request.user, is_active=True, api_key__isnull=False
        ).order_by("-created_at")
        formatted_keys = []
        for api_key_obj in api_keys:
            formatted_keys.append(
                {
                    "api_key": api_key_obj.api_key,
                    "is_active": api_key_obj.is_active,
                    "expires_at": api_key_obj.expires_at,
                    "created_at": api_key_obj.created_at,
                }
            )

        response_data = {
            "success": True,
            "message": "API keys retrieved successfully",
            "api_keys": formatted_keys,
        }

        return Response(response_data, status=status.HTTP_200_OK)

    except Exception as e:
        return Response(
            {"success": False, "error": str(e)},
            status=status.HTTP_500_INTERNAL_SERVER_ERROR,
        )


# return GP on the basis of tehsil by plan id
@api_view(["GET"])
@api_security_check()
@schema(None)
def fetch_gp_tehsilwise(request):
    plan_id = request.query_params.get("plan_id")

    if not plan_id:
        return Response(
            {"success": False, "message": "plan_id is required"},
            status=400,
        )

    try:
        plan = PlanApp.objects.get(id=plan_id)

    except PlanApp.DoesNotExist:
        return Response(
            {"success": False, "message": "Plan not found"},
            status=404,
        )

    if not plan.tehsil_soi:
        return Response(
            {"success": False, "message": "Tehsil not mapped with plan"},
            status=400,
        )

    gp_queryset = (
        GramPanchayat.objects.filter(tehsil=plan.tehsil_soi)
        .values(
            "gram_panchayat_code",
            "gram_panchayat_name",
        )
        .order_by("gram_panchayat_name")
    )

    return Response(
        {
            "success": True,
            "tehsil": plan.tehsil_soi.tehsil_name,
            "count": gp_queryset.count(),
            "data": list(gp_queryset),
        }
    )


@api_security_check(auth_type="Auth_free")
@schema(None)
def get_GP(request):
    try:

        gp_code = request.query_params.get("gram_panchayat_code")
        gp_name_q = (request.query_params.get("gp_name") or "").strip()
        search_q = (request.query_params.get("q") or request.query_params.get("search") or gp_name_q).strip()
        district_q = (request.query_params.get("district") or "").strip()
        tehsil_q = (request.query_params.get("tehsil") or request.query_params.get("block") or "").strip()

        gp_queryset = GramPanchayat.objects.all()

        if gp_code:
            gp_queryset = gp_queryset.filter(gram_panchayat_code=gp_code)
        if not gp_code and gp_name_q:
            try:
                from utilities.fuzzy_search import resolve_admin_hierarchy_fuzzy

                fres = resolve_admin_hierarchy_fuzzy(
                    state=(request.query_params.get("state") or "").strip() or None,
                    district=district_q or None,
                    tehsil=tehsil_q or None,
                    gp=gp_name_q,
                    source="soi",
                )
                if fres.get("resolved") and fres.get("gp_id"):
                    matched_qs = gp_queryset.filter(gram_panchayat_code=fres["gp_id"])
                    if matched_qs.exists():
                        gp_queryset = matched_qs
                        search_q = ""
            except Exception:
                pass
        if tehsil_q:
            gp_queryset = gp_queryset.filter(tehsil__tehsil_name__icontains=tehsil_q)
        if district_q:
            gp_queryset = gp_queryset.filter(tehsil__district__district_name__icontains=district_q)

        gp_rows = list(
            gp_queryset.values(
                "gram_panchayat_code",
                "gram_panchayat_name",
            )
        )
        if search_q:
            gp_rows = _filter_rows_fuzzy(gp_rows, "gram_panchayat_name", search_q)

        return Response(
            {
                "success": True,
                "count": len(gp_rows),
                "data": gp_rows,
            },
            status=status.HTTP_200_OK,
        )

    except Exception as e:

        print("Exception in get_GP api :: ", e)

        return Response(
            {
                "success": False,
                "message": str(e),
            },
            status=status.HTTP_500_INTERNAL_SERVER_ERROR,
        )


@api_security_check(auth_type="JWT_or_API_key", allowed_methods=["GET"])
@schema(None)
def get_gp_mapped_with_plan(request):
    try:
        org = request.query_params.get("org_id")
        tehsil = request.query_params.get("tehsil_id")
        plan_queryset = (
            PlanApp.objects.filter(
                organization=org,
                enabled=True,
                is_dpr_reviewed=True,
                is_completed=True,
                gp__isnull=False,
                tehsil_soi=tehsil,
            )
            .order_by("gp")
            .distinct("gp")
            .values(
                "gp",
                "gp__gram_panchayat_name",
            )
        )

        return Response(
            {
                "success": True,
                "count": plan_queryset.count(),
                "data": list(plan_queryset),
            },
            status=status.HTTP_200_OK,
        )
    except Exception as e:
        print("Exception in get_gp_mapped_with_plan api :: ", e)
        return Response(
            {
                "success": False,
                "message": str(e),
            },
            status=status.HTTP_500_INTERNAL_SERVER_ERROR,
        )


# get district in which org is working
@api_security_check(auth_type="JWT_or_API_key", allowed_methods=["GET"])
@schema(None)
def get_district_org(request):
    try:
        org = request.query_params.get("org_id")
        plan_queryset = (
            PlanApp.objects.filter(
                organization=org,
                enabled=True,
                is_dpr_reviewed=True,
                is_completed=True,
            )
            .order_by("district_soi")
            .distinct("district_soi")
            .values(
                "district_soi",
                "district_soi__district_name",
            )
        )
        return Response(
            {
                "success": True,
                "count": plan_queryset.count(),
                "data": list(plan_queryset),
            },
            status=status.HTTP_200_OK,
        )
    except Exception as e:
        print("Exception in get_district_org api :: ", e)
        return Response(
            {
                "success": False,
                "message": str(e),
            },
            status=status.HTTP_500_INTERNAL_SERVER_ERROR,
        )


# get tehsil in which org is working
@api_security_check(auth_type="JWT_or_API_key", allowed_methods=["GET"])
@schema(None)
def get_tehsil_org(request):
    try:
        org = request.query_params.get("org_id")
        district = request.query_params.get("district_id")
        plan_queryset = (
            PlanApp.objects.filter(
                organization=org,
                enabled=True,
                is_dpr_reviewed=True,
                is_completed=True,
                district_soi=district,
            )
            .order_by("tehsil_soi")
            .distinct("tehsil_soi")
            .values(
                "tehsil_soi",
                "tehsil_soi__tehsil_name",
            )
        )
        return Response(
            {
                "success": True,
                "count": plan_queryset.count(),
                "data": list(plan_queryset),
            },
            status=status.HTTP_200_OK,
        )
    except Exception as e:
        print("Exception in get_district_org api :: ", e)
        return Response(
            {
                "success": False,
                "message": str(e),
            },
            status=status.HTTP_500_INTERNAL_SERVER_ERROR,
        )
