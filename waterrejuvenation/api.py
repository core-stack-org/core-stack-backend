import io
import json
import math
import os
from datetime import datetime, timezone

import pandas as pd
from django.http import HttpResponse
from drf_yasg.utils import swagger_auto_schema
from rest_framework import status
from rest_framework.decorators import schema
from rest_framework.renderers import JSONRenderer
from rest_framework.response import Response

from nrm_app.settings import (
    MONGODB_DB_NAME,
    MONGODB_URI,
    MONGODB_WATERBODIES_COLLECTION,
)
from utilities.auth_check_decorator import api_security_check
from utilities.gee_utils import valid_gee_text
from utilities.openmeteo_format import (
    echo_query_params,
    error_envelope,
    success_envelope,
    waterbody_structure_from_dict,
)
from utilities.renderers import round_floats
from .models import WaterbodiesDesiltingLog
from .swagger_schemas import (
    waterbodies_by_admin_schema,
    waterbodies_by_admin_schema_v2,
    waterbodies_by_latlon_schema_v2,
    batch_waterbodies_by_latlon_schema_v2,
    waterbody_geometries_schema,
    waterbody_geometries_schema_v2,
)
from .utils import (
    WaterbodyGeoServerError,
    WaterbodyLayerNotFoundError,
    get_merged_waterbodies_with_zoi,
    get_nearest_waterbodies_by_latlon,
    get_waterbody_geometries_data,
    resolve_waterbody_merged_path,
)

try:
    from pymongo import MongoClient
except Exception:
    MongoClient = None

_MONGO_CACHE_STATUS_LOGGED = False


def _error_response(message, http_status, details=None, code=None, layer=None):
    payload = error_envelope(message, details)
    if code is not None:
        payload["code"] = code
    if layer is not None:
        payload["layer"] = layer
    return Response(payload, status=http_status)


def _success_response_for_admin(
    items, state_norm, district_l, block_l, request=None, missing_uids=None
):
    if isinstance(items, dict):
        data = list(items.values())
    elif isinstance(items, list):
        data = items
    else:
        data = []
    timeseries_data = [waterbody_structure_from_dict(item) for item in data]
    req_params = echo_query_params(request) if request is not None else None
    resolved_loc = getattr(request, "_resolved_location", None) if request is not None else None
    if resolved_loc:
        req_params = {**(req_params or {}), "resolved_location": resolved_loc}
    body = success_envelope(timeseries_data, request_params=req_params)
    body["location"] = {
        "state": state_norm,
        "district": district_l,
        "tehsil": block_l,
    }
    if missing_uids:
        body["missing_uids"] = list(missing_uids)
    return Response(round_floats(body, precision=2), status=status.HTTP_200_OK)


def _extract_uid_list(request):
    """Parse optional waterbody UID filter from ``uid`` (or ``uids``) query params.

    Supports single, comma-separated, and repeated parameters, e.g.:
    ``uid=1306013``, ``uid=1306013,1306007``, or
    ``uid=1306013&uid=1306007``.
    """
    raw_values = list(request.query_params.getlist("uid")) + list(
        request.query_params.getlist("uids")
    )
    uids = []
    seen = set()
    for raw in raw_values:
        if raw is None:
            continue
        for part in str(raw).split(","):
            token = part.strip()
            if token and token not in seen:
                seen.add(token)
                uids.append(token)
    return uids


def _extract_admin_params(request):
    from public_api.views import is_valid_string
    from public_api.location_code_service import canonicalize_soi_admin_params

    state = request.query_params.get("state")
    district = request.query_params.get("district")
    block = request.query_params.get("tehsil") or request.query_params.get("block")
    uid = request.query_params.get("uid")

    setattr(request, "_geo_verified", False)
    setattr(request, "_geo_suggestions", [])
    if block and (state or district) and all(
        is_valid_string(v) for v in (state, district, block) if v
    ):
        st_s, dt_s, bl_s, verified, res_meta, suggestions = canonicalize_soi_admin_params(
            state=state,
            district=district,
            tehsil=block,
        )
        setattr(request, "_geo_verified", verified)
        setattr(request, "_geo_suggestions", suggestions)
        if res_meta:
            setattr(request, "_resolved_location", res_meta)
        if verified and st_s and dt_s and bl_s:
            state = st_s
            district = dt_s
            block = bl_s
    return state, district, block, uid


def _get_mongo_collection():
    global _MONGO_CACHE_STATUS_LOGGED
    if not MONGODB_URI or MongoClient is None:
        if not _MONGO_CACHE_STATUS_LOGGED:
            print(
                "Mongo cache disabled: set MONGODB_URI and install pymongo "
                "to enable waterbodies cache."
            )
            _MONGO_CACHE_STATUS_LOGGED = True
        return None, None
    try:
        client = MongoClient(MONGODB_URI, serverSelectionTimeoutMS=3000)
        collection = client[MONGODB_DB_NAME][MONGODB_WATERBODIES_COLLECTION]
        if not _MONGO_CACHE_STATUS_LOGGED:
            print(
                f"Mongo cache enabled: db={MONGODB_DB_NAME}, "
                f"collection={MONGODB_WATERBODIES_COLLECTION}"
            )
            _MONGO_CACHE_STATUS_LOGGED = True
        return client, collection
    except Exception as exc:
        if not _MONGO_CACHE_STATUS_LOGGED:
            print(f"Mongo cache unavailable at startup: {exc}")
            _MONGO_CACHE_STATUS_LOGGED = True
        print(f"Mongo init failed, falling back to file cache: {exc}")
        return None, None


def _mongo_cache_key(state_norm, district_l, block_l):
    return {
        "state": state_norm,
        "district": district_l,
        "block": block_l,
    }


def _load_from_mongo(state_norm, district_l, block_l):
    client, collection = _get_mongo_collection()
    if collection is None:
        return None
    try:
        doc = collection.find_one(
            _mongo_cache_key(state_norm, district_l, block_l),
            {"_id": 0, "data": 1},
        )
        return doc.get("data") if doc else None
    except Exception as exc:
        print(f"Mongo read failed, falling back to file cache: {exc}")
        return None
    finally:
        if client is not None:
            client.close()


def _save_to_mongo(state_norm, district_l, block_l, merged_data):
    client, collection = _get_mongo_collection()
    if collection is None:
        return
    try:
        payload = {
            **_mongo_cache_key(state_norm, district_l, block_l),
            "data": merged_data,
            "updated_at": datetime.now(timezone.utc),
        }
        collection.update_one(
            _mongo_cache_key(state_norm, district_l, block_l),
            {"$set": payload},
            upsert=True,
        )
    except Exception as exc:
        print(f"Mongo write failed: {exc}")
    finally:
        if client is not None:
            client.close()


def _load_or_generate_merged_data(state_norm, district_l, block_l, regenerate=False):
    if not regenerate:
        mongo_data = _load_from_mongo(state_norm, district_l, block_l)
        if mongo_data is not None:
            return mongo_data

    merged_path = resolve_waterbody_merged_path(state_norm, district_l, block_l)

    merged_data = None
    if not regenerate and os.path.exists(merged_path):
        try:
            with open(merged_path, "r", encoding="utf-8") as fh:
                merged_data = json.load(fh)
            # Backfill Mongo cache when file cache exists but Mongo is empty.
            _save_to_mongo(state_norm, district_l, block_l, merged_data)
        except Exception as exc:
            print(f"Error reading cached merged file {merged_path}: {exc}")
            merged_data = None

    if merged_data is None:
        merged_data = get_merged_waterbodies_with_zoi(
            state=state_norm,
            district=district_l,
            block=block_l,
            regenerate=regenerate,
        )
        # Persist generated output to Mongo cache when configured.
        if merged_data is not None:
            _save_to_mongo(state_norm, district_l, block_l, merged_data)
    return merged_data


def _get_uid_item(merged_data, uid):
    uid_str = str(uid)
    item = merged_data.get(uid_str)
    if item is None and uid_str.isdigit():
        item = merged_data.get(int(uid_str))
    return uid_str, item


def _handle_waterbodies_request(request):
    state, district, block, _ = _extract_admin_params(request)
    requested_uids = _extract_uid_list(request)
    regenerate = str(request.query_params.get("regenerate", "")).lower() in {
        "1",
        "true",
        "yes",
    }

    if not state or not district or not block:
        return _error_response(
            "'state', 'district' and 'tehsil' (or 'block') parameters are required.",
            status.HTTP_400_BAD_REQUEST,
        )

    state_norm = valid_gee_text(state.strip().lower()).upper()
    district_l = valid_gee_text(district.strip().lower())
    block_l = valid_gee_text(block.strip().lower())
    expected_layers = [
        f"swb:surface_waterbodies_{district_l}_{block_l}",
        f"swb:waterbodies_zoi_{district_l}_{block_l}",
    ]

    try:
        merged_data = _load_or_generate_merged_data(
            state_norm, district_l, block_l, regenerate=regenerate
        )
    except WaterbodyLayerNotFoundError as exc:
        from public_api.location_code_service import record_geography_demand

        if not getattr(request, "_geo_verified", False):
            sugg = getattr(request, "_geo_suggestions", None) or []
            return _error_response(
                f"Unknown geography state={state!r}, district={district!r}, tehsil={block!r}.",
                status.HTTP_404_NOT_FOUND,
                details={"suggestions": sugg} if sugg else None,
                code="UNKNOWN_LOCATION",
            )
        record_geography_demand(
            state_norm,
            district_l,
            block_l,
            artifact_type="waterbodies",
            sample_query={"endpoint": "get_waterbodies_by_admin"},
        )
        primary_layer = exc.layers[0] if exc.layers else expected_layers[0]
        return _error_response(
            str(exc),
            status.HTTP_404_NOT_FOUND,
            details={
                "code": "DATA_NOT_GENERATED",
                "layer": primary_layer,
                "layers": exc.layers,
                "precompute_queued": True,
            },
            code="DATA_NOT_GENERATED",
            layer=primary_layer,
        )
    except WaterbodyGeoServerError as exc:
        return _error_response(
            "Layer service is temporarily unavailable for waterbody data.",
            status.HTTP_502_BAD_GATEWAY,
            details={"code": "UPSTREAM_UNAVAILABLE", "reason": str(exc)},
            code="UPSTREAM_UNAVAILABLE",
        )
    except Exception as exc:
        print(f"Error generating merged data for {state_norm}/{district_l}/{block_l}: {exc}")
        return _error_response(
            "Failed to generate merged dataset.",
            status.HTTP_500_INTERNAL_SERVER_ERROR,
            details=str(exc),
        )

    if merged_data is None:
        primary_layer = expected_layers[0]
        return _error_response(
            f"Waterbody layer not generated on GeoServer: {primary_layer}",
            status.HTTP_404_NOT_FOUND,
            details={
                "code": "DATA_NOT_GENERATED",
                "layer": primary_layer,
                "layers": expected_layers,
            },
            code="DATA_NOT_GENERATED",
            layer=primary_layer,
        )

    if requested_uids:
        matched_items = []
        missing_uids = []
        for req_uid in requested_uids:
            uid_str, item = _get_uid_item(merged_data, req_uid)
            if item is None:
                missing_uids.append(uid_str)
            else:
                matched_items.append(item)
        if not matched_items:
            missing_label = (
                f"UID '{missing_uids[0]}'"
                if len(missing_uids) == 1
                else "UIDs " + ", ".join(f"'{u}'" for u in missing_uids)
            )
            return _error_response(
                f"{missing_label} not found for state={state_norm}, district={district_l}, tehsil={block_l}.",
                status.HTTP_404_NOT_FOUND,
            )
        return _success_response_for_admin(
            items=matched_items,
            state_norm=state_norm,
            district_l=district_l,
            block_l=block_l,
            request=request,
            missing_uids=missing_uids or None,
        )

    return _success_response_for_admin(
        items=merged_data,
        state_norm=state_norm,
        district_l=district_l,
        block_l=block_l,
        request=request,
    )


def _handle_waterbodies_request_v2(request):
    return _handle_waterbodies_request(request)


@swagger_auto_schema(**waterbodies_by_admin_schema)
@api_security_check(auth_type="API_key")
def get_waterbodies_by_admin_and_uid(request):
    try:
        return _handle_waterbodies_request(request)
    except Exception as exc:
        print(f"Unexpected error in get_waterbodies_by_admin_and_uid: {exc}")
        return _error_response(
            "Internal server error while retrieving waterbody data.",
            status.HTTP_500_INTERNAL_SERVER_ERROR,
            details=str(exc),
        )


@swagger_auto_schema(**waterbodies_by_admin_schema_v2)
@api_security_check(auth_type="API_key")
def get_waterbodies_by_admin_and_uid_v2(request):
    try:
        return _handle_waterbodies_request_v2(request)
    except Exception as exc:
        print(f"Unexpected error in get_waterbodies_by_admin_and_uid_v2: {exc}")
        return _error_response(
            "Internal server error while retrieving waterbody data.",
            status.HTTP_500_INTERNAL_SERVER_ERROR,
            details=str(exc),
        )


def _handle_waterbody_geometries_request(request, *, wrap_v2=False):
    state, district, block, uid = _extract_admin_params(request)
    layer = (request.query_params.get("layer") or "waterbody").strip().lower()

    if not state or not district or not block:
        msg = "'state', 'district' and 'tehsil' (or 'block') parameters are required."
        if wrap_v2:
            return _error_response(msg, status.HTTP_400_BAD_REQUEST)
        return Response({"error": msg}, status=status.HTTP_400_BAD_REQUEST)

    if layer not in ("waterbody", "zoi"):
        msg = "Invalid 'layer' parameter. Allowed values: 'waterbody', 'zoi'."
        if wrap_v2:
            return _error_response(msg, status.HTTP_400_BAD_REQUEST)
        return Response({"error": msg}, status=status.HTTP_400_BAD_REQUEST)

    try:
        geojson = get_waterbody_geometries_data(
            state=state,
            district=district,
            block=block,
            uid=uid,
            layer=layer,
        )
    except WaterbodyLayerNotFoundError as exc:
        primary_layer = exc.layers[0] if exc.layers else None
        if wrap_v2:
            return _error_response(
                str(exc),
                status.HTTP_404_NOT_FOUND,
                details={
                    "code": "DATA_NOT_GENERATED",
                    "layer": primary_layer,
                    "layers": exc.layers,
                },
                code="DATA_NOT_GENERATED",
                layer=primary_layer,
            )
        return Response({"error": str(exc)}, status=status.HTTP_404_NOT_FOUND)
    except WaterbodyGeoServerError as exc:
        msg = "Failed to fetch waterbody geometries from upstream layer service."
        if wrap_v2:
            return _error_response(
                msg, status.HTTP_502_BAD_GATEWAY, details=str(exc)
            )
        return Response({"error": f"{msg} ({exc})"}, status=status.HTTP_502_BAD_GATEWAY)

    if not geojson.get("features"):
        msg = (
            f"UID '{uid}' not found for layer='{layer}'."
            if uid
            else f"No {layer} geometries found for the given location."
        )
        if wrap_v2:
            return _error_response(msg, status.HTTP_404_NOT_FOUND)
        return Response({"error": msg}, status=status.HTTP_404_NOT_FOUND)

    if wrap_v2:
        include_codes = str(request.query_params.get("include_codes", "")).strip().lower() in {
            "1",
            "true",
            "yes",
        }
        if include_codes or uid:
            from public_api.location_code_service import enrich_geojson_with_location_codes

            geojson = enrich_geojson_with_location_codes(
                geojson,
                entity_type=layer,
                state=state,
                district=district,
                tehsil=block,
                include_full_coverage=include_codes,
                max_cells=32,
            )
        req_params = echo_query_params(request)
        resolved_loc = getattr(request, "_resolved_location", None)
        if resolved_loc:
            req_params = {**(req_params or {}), "resolved_location": resolved_loc}
        return Response(
            success_envelope(geojson, request_params=req_params),
            status=status.HTTP_200_OK,
        )
    return Response(geojson, status=status.HTTP_200_OK)


@swagger_auto_schema(**waterbody_geometries_schema)
@api_security_check(auth_type="API_key")
def get_waterbody_geometries(request):
    """v1: raw GeoJSON FeatureCollection for waterbody and ZOI polygons."""
    try:
        return _handle_waterbody_geometries_request(request, wrap_v2=False)
    except Exception as exc:
        print(f"Unexpected error in get_waterbody_geometries: {exc}")
        return Response(
            {"error": f"Internal server error: {exc}"},
            status=status.HTTP_500_INTERNAL_SERVER_ERROR,
        )


@swagger_auto_schema(**waterbody_geometries_schema_v2)
@api_security_check(auth_type="API_key")
def get_waterbody_geometries_v2(request):
    """v2: Open-Meteo envelope around GeoJSON FeatureCollection (full coordinate precision)."""
    try:
        return _handle_waterbody_geometries_request(request, wrap_v2=True)
    except Exception as exc:
        print(f"Unexpected error in get_waterbody_geometries_v2: {exc}")
        return _error_response(
            "Internal server error while fetching waterbody geometries.",
            status.HTTP_500_INTERNAL_SERVER_ERROR,
            details=str(exc),
        )


@swagger_auto_schema(**waterbodies_by_latlon_schema_v2)
@swagger_auto_schema(**batch_waterbodies_by_latlon_schema_v2)
@api_security_check(auth_type="API_key", allowed_methods=["GET", "POST"])
def get_waterbodies_by_latlon_v2(request):
    """v2: Return closest waterbodies (default 5) and geodesic distances for 1 (GET) or up to 500 (POST) points."""
    try:
        if request.method == "POST":
            from public_api.batch_lookup import batch_lookup_waterbodies_by_latlon

            body = request.data if isinstance(request.data, dict) else None
            if body is None:
                return _error_response(
                    "Request body must be a JSON object.",
                    status.HTTP_400_BAD_REQUEST,
                )
            try:
                payload = batch_lookup_waterbodies_by_latlon(body)
            except ValueError as exc:
                return _error_response(str(exc), status.HTTP_400_BAD_REQUEST)

            envelope = {
                "status": "success",
                "error_message": None,
                "request": {
                    "point_count": payload["total_points"],
                    "limit": payload["limit"],
                },
                "data": payload,
            }
            response = Response(envelope, status=status.HTTP_200_OK)
            response.accepted_renderer = JSONRenderer()
            response.accepted_media_type = "application/json"
            response.renderer_context = {}
            return response

        from public_api.location_code_service import (
            build_point_codes_with_admin,
            record_geography_demand,
            resolve_request_coordinates,
        )
        from public_api.views import get_location_info_by_lat_lon

        lat, lon, _parsed_code, err_msg, err_code = resolve_request_coordinates(
            request.query_params
        )
        if err_msg is not None:
            return _error_response(
                err_msg,
                status.HTTP_400_BAD_REQUEST,
                code=err_code if err_code == "INVALID_LOCATION_CODE" else None,
            )

        limit_raw = request.query_params.get("limit")
        limit = 5
        if limit_raw is not None and str(limit_raw).strip() != "":
            try:
                limit = int(str(limit_raw).strip())
            except (ValueError, TypeError):
                return _error_response(
                    "'limit' must be an integer between 1 and 50.",
                    status.HTTP_400_BAD_REQUEST,
                )
            if not (1 <= limit <= 50):
                return _error_response(
                    "'limit' must be an integer between 1 and 50.",
                    status.HTTP_400_BAD_REQUEST,
                )

        admin_info = get_location_info_by_lat_lon(lat, lon)
        if isinstance(admin_info, Response):
            err_data = admin_info.data if hasattr(admin_info, "data") else {}
            message = (
                err_data.get("error")
                or err_data.get("message")
                or "Unable to retrieve location data for the given coordinates."
            )
            return _error_response(
                message,
                admin_info.status_code,
                details=err_data,
                code=err_data.get("code"),
            )

        state = admin_info.get("State", "")
        district = admin_info.get("District", "")
        tehsil = admin_info.get("Tehsil", "")
        if not state or not district or not tehsil:
            return _error_response(
                "Unable to resolve administrative location for the given coordinates.",
                status.HTTP_404_NOT_FOUND,
            )

        try:
            waterbodies, units = get_nearest_waterbodies_by_latlon(
                state=state,
                district=district,
                block=tehsil,
                lat=lat,
                lon=lon,
                limit=limit,
            )
        except WaterbodyLayerNotFoundError as exc:
            record_geography_demand(
                state,
                district,
                tehsil,
                artifact_type="waterbodies",
                sample_query={"endpoint": "get_waterbodies_by_latlon_v2", "lat": lat, "lon": lon},
            )
            primary_layer = exc.layers[0] if exc.layers else None
            return _error_response(
                str(exc),
                status.HTTP_404_NOT_FOUND,
                details={
                    "code": "DATA_NOT_GENERATED",
                    "layer": primary_layer,
                    "layers": exc.layers,
                    "precompute_queued": True,
                },
                code="DATA_NOT_GENERATED",
                layer=primary_layer,
            )
        except WaterbodyGeoServerError as exc:
            return _error_response(
                "Layer service is temporarily unavailable for waterbody data.",
                status.HTTP_502_BAD_GATEWAY,
                details={"code": "UPSTREAM_UNAVAILABLE", "reason": str(exc)},
                code="UPSTREAM_UNAVAILABLE",
            )

        admin_meta = {
            "State": state,
            "District": district,
            "Tehsil": tehsil,
        }
        enriched_waterbodies = []
        for wb in waterbodies:
            wb_item = dict(wb) if isinstance(wb, dict) else wb
            if (
                isinstance(wb_item, dict)
                and wb_item.get("latitude") is not None
                and wb_item.get("longitude") is not None
            ):
                wb_item["location_codes"] = build_point_codes_with_admin(
                    wb_item["latitude"],
                    wb_item["longitude"],
                    admin_details=admin_meta,
                    entity_type="waterbody",
                    entity_id=wb_item.get("UID"),
                    entity_name=wb_item.get("waterbody_name"),
                )
            enriched_waterbodies.append(wb_item)

        payload = {
            "location": admin_meta,
            "query_point": {
                "latitude": round(lat, 6),
                "longitude": round(lon, 6),
                "location_codes": build_point_codes_with_admin(
                    lat, lon, admin_details=admin_meta
                ),
            },
            "waterbodies": enriched_waterbodies,
            "waterbody_units": units,
        }
        req_params = echo_query_params(request)
        body = {
            "status": "success",
            "error_message": None,
        }
        if req_params is not None:
            body["request"] = req_params
        body["data"] = payload
        response = Response(body, status=status.HTTP_200_OK)
        # Keep 6-decimal lat/lon precision (distances and area are already rounded to 2 decimals).
        response.accepted_renderer = JSONRenderer()
        response.accepted_media_type = "application/json"
        response.renderer_context = {}
        return response
    except Exception as exc:
        print(f"Unexpected error in get_waterbodies_by_latlon_v2: {exc}")
        return _error_response(
            "Internal server error while finding nearest waterbodies.",
            status.HTTP_500_INTERNAL_SERVER_ERROR,
            details=str(exc),
        )


@api_security_check(allowed_methods="POST")
@schema(None)
def generate_result_excel(request):
    print("Inside generate_result_excel API.")

    try:
        project_id = request.data.get("project_id")

        if not project_id:
            return Response(
                {"error": "project_id is required"}, status=status.HTTP_400_BAD_REQUEST
            )

        queryset = WaterbodiesDesiltingLog.objects.filter(
            project_id=project_id
        ).order_by("id")

        if not queryset.exists():
            return Response(
                {"error": "No records found for this project"},
                status=status.HTTP_404_NOT_FOUND,
            )

        #  Build rows for pandas
        from utilities.location_codes import encode_digipin, encode_olc, format_digipin_display

        rows = []
        for idx, obj in enumerate(queryset, start=1):
            olc_val = getattr(obj, "olc_code", None)
            dp_val = getattr(obj, "digipin_code", None)
            if not olc_val and obj.lat is not None and obj.lon is not None:
                try:
                    olc_val = encode_olc(float(obj.lat), float(obj.lon), code_length=10)
                    dp_val = encode_digipin(float(obj.lat), float(obj.lon), level=10, strict=False)
                except Exception:
                    pass
            rows.append(
                {
                    "sr no.": idx,
                    "name of ngo": obj.name_of_ngo,
                    "state": obj.State,
                    "district": obj.District,
                    "taluka": obj.Taluka,
                    "village": obj.Village,
                    "name of the waterbody": obj.waterbody_name,
                    "latitude": obj.lat,
                    "longitude": obj.lon,
                    "olc": olc_val or "",
                    "digipin": dp_val or "",
                    "digipin_display": format_digipin_display(dp_val) if dp_val else "",
                    "silt excavated as per app": obj.slit_excavated,
                    "intervention_year": obj.intervention_year,
                }
            )

        #  Create DataFrame with EXACT headers
        df = pd.DataFrame(rows)

        #  Append derived column (NO utils change)
        failure_map = dict(queryset.values_list("id", "failure_reason"))
        df["closest waterbody found"] = df.index.map(
            lambda i: "true" if queryset[i].process else "false"
        )
        df["Reason for not mapped"] = df.index.map(lambda i: queryset[i].failure_reason)

        #  Write Excel to memory
        output = io.BytesIO()
        with pd.ExcelWriter(output, engine="openpyxl") as writer:
            df.to_excel(writer, index=False, sheet_name="results")

        output.seek(0)

        response = HttpResponse(
            output,
            content_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        )
        response["Content-Disposition"] = (
            f'attachment; filename="waterbody_results_project_{project_id}.xlsx"'
        )

        return response

    except Exception as e:
        print("Exception in generate_result_excel API ::", e)
        return Response({"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)
