from datetime import datetime, timezone

from django.conf import settings
from django.core.exceptions import ObjectDoesNotExist
from django.http import FileResponse, HttpResponse, JsonResponse
from rest_framework.decorators import (
    api_view,
    authentication_classes,
    permission_classes,
)
from rest_framework.permissions import AllowAny
from rest_framework.renderers import JSONRenderer
from rest_framework.response import Response
from rest_framework import status
from utilities.gee_utils import (
    valid_gee_text,
)
from .views import (
    INVALID_GEO_NAME_ERROR,
    is_valid_string,
    is_valid_mws_id,
    excel_file_exists,
    fetch_generated_layer_urls,
    get_location_info_by_lat_lon,
    get_mws_id_by_lat_lon,
    get_mws_time_series_data,
    get_mws_json_from_kyl_indicator,
    get_tehsil_json,
    generate_mws_report_url,
    get_mws_geometry,
    get_mws_geometries_data,
    get_village_geometries,
    get_village_geometries_data,
    filter_village_feature_collection,
    village_rows_to_feature_collection,
)
from utilities.auth_check_decorator import api_security_check, validate_api_key, validate_jwt
from drf_yasg.utils import swagger_auto_schema
from .swagger_schemas import (
    admin_by_latlon_schema,
    mws_by_latlon_schema,
    tehsil_data_schema,
    generated_layer_urls_schema,
    mws_report_urls_schema,
    kyl_indicators_schema,
    generate_active_locations_schema,
    get_mws_data_schema,
    get_mws_data_v2_schema,
    get_mws_geometries_schema,
    get_village_geometries_schema,
    admin_by_latlon_schema_v2,
    mws_by_latlon_schema_v2,
    tehsil_data_schema_v2,
    kyl_indicators_schema_v2,
    generated_layer_urls_schema_v2,
    mws_report_urls_schema_v2,
    mws_geometries_schema_v2,
    village_geometries_schema_v2,
    generate_active_locations_schema_v2,
    list_tehsils_schema_v2,
    dataset_coverage_schema_v2,
    state_summary_schema_v2,
    list_basins_schema_v2,
    describe_basin_schema_v2,
    batch_admin_by_latlon_schema_v2,
    batch_mws_by_latlon_schema_v2,
    village_by_latlon_schema_v2,
    batch_village_by_latlon_schema_v2,
    location_codes_schema_v2,
    batch_location_codes_schema_v2,
    resolve_location_code_schema_v2,
    batch_resolve_location_code_schema_v2,
    precompute_recommendations_schema_v2,
    place_dossier_schema_v2,
    batch_place_dossier_schema_v2,
    data_catalog_schema_v2,
    search_schema_v2,
    search_post_schema_v2,
    nearby_schema_v2,
    nearby_post_schema_v2,
)
from .place_dossier import (
    batch_build_place_dossiers,
    build_data_catalog,
    build_place_dossier,
    render_place_dossier_csv,
)
from .location_code_service import (
    batch_resolve_location_codes,
    build_point_codes_with_admin,
    canonicalize_soi_admin_params,
    encode_entity_location_codes,
    enrich_geojson_with_location_codes,
    get_precompute_recommendations,
    get_tehsil_reference_point,
    record_geography_demand,
    resolve_location_code_full,
    resolve_request_coordinates,
)
from utilities.location_codes import (
    build_point_location_codes,
    build_polygon_location_codes,
)
from .batch_lookup import (
    batch_lookup_admin_by_latlon,
    batch_lookup_mws_by_latlon,
    batch_lookup_village_by_latlon,
    lookup_village_by_latlon,
)
from .basin_index import (
    AmbiguousBasinError,
    BasinIndexUnavailableError,
    describe_basin_inventory,
    list_basins_inventory,
)
from .aggregation import (
    build_state_summary,
    extract_mws_area_map,
    summarize_tehsil_payload,
)
from .inventory import (
    UnknownLocationError,
    get_dataset_coverage_summary,
    list_tehsils_inventory,
)
from geoadmin.utils import (
    transform_data,
    activated_tehsils,
    get_activated_location_json,
)
from .local_layer_serving import (
    content_type_for_path,
    query_local_layer_file,
    resolve_downloadable_local_file,
    resolve_queryable_local_file,
    verify_local_layer_query_signature,
    verify_local_layer_signature,
)
from .dataset_filters import (
    canonical_tehsil_data_token,
    compact_tehsil_payload,
    filter_active_locations,
    filter_kyl_indicator_payload,
    filter_kyl_v1_rows,
    filter_mws_fortnight_payload,
    filter_mws_v1_timeseries_payload,
    filter_tehsil_fields,
    filter_tehsil_mws_ids,
    filter_tehsil_payload,
    filter_tehsil_years,
    paginate_tehsil_payload,
    parse_coverage_dataset_filter,
    parse_fields_filter,
    parse_mws_id_filter,
    parse_pagination_params,
    parse_tehsil_data_filter,
    parse_years_filter,
    validate_mws_fortnight_fields,
)
from utilities.openmeteo_format import (
    echo_query_params,
    error_envelope,
    flat_active_locations_payload,
    flat_admin_detail_payload,
    flat_generated_layers_payload,
    flat_kyl_indicator_payload,
    flat_mws_report_url_payload,
    flat_mws_by_latlon_payload,
    flat_mws_geometry_payload,
    fortnight_structure_from_mws,
    legacy_hourly_to_fortnight_inner_block,
    normalize_payload,
    tehsil_structure_from_dict,
    success_envelope,
)

try:
    from pymongo import MongoClient
except Exception:
    MongoClient = None

_PUBLIC_API_V2_MONGO_LOGGED = False


def _get_mongo_collection_public_api_v2():
    global _PUBLIC_API_V2_MONGO_LOGGED
    uri = getattr(settings, "MONGODB_URI", "") or ""
    db_name = getattr(settings, "MONGODB_DB_NAME", "core_stack")
    coll_name = getattr(
        settings, "MONGODB_PUBLIC_API_V2_COLLECTION", "public_api_mws_v2_cache"
    )
    if not uri or MongoClient is None:
        if not _PUBLIC_API_V2_MONGO_LOGGED:
            print(
                "Public API v2 Mongo cache disabled: set MONGODB_URI and install pymongo."
            )
            _PUBLIC_API_V2_MONGO_LOGGED = True
        return None, None
    try:
        client = MongoClient(uri, serverSelectionTimeoutMS=3000)
        collection = client[db_name][coll_name]
        if not _PUBLIC_API_V2_MONGO_LOGGED:
            print(f"Public API v2 Mongo cache enabled: db={db_name}, collection={coll_name}")
            _PUBLIC_API_V2_MONGO_LOGGED = True
        return client, collection
    except Exception as exc:
        if not _PUBLIC_API_V2_MONGO_LOGGED:
            print(f"Public API v2 Mongo unavailable: {exc}")
            _PUBLIC_API_V2_MONGO_LOGGED = True
        return None, None


def _mongo_mws_v2_key(state_norm, district_l, tehsil_l, mws_id):
    return {
        "state": state_norm,
        "district": district_l,
        "tehsil": tehsil_l,
        "mws_id": str(mws_id),
    }


def _load_mws_v2_from_mongo(state_norm, district_l, tehsil_l, mws_id):
    client, collection = _get_mongo_collection_public_api_v2()
    if collection is None:
        return None
    try:
        doc = collection.find_one(
            _mongo_mws_v2_key(state_norm, district_l, tehsil_l, mws_id),
            {"_id": 0, "payload": 1},
        )
        return doc.get("payload") if doc else None
    except Exception as exc:
        print(f"Public API v2 Mongo read failed: {exc}")
        return None
    finally:
        if client is not None:
            client.close()


def _save_mws_v2_to_mongo(state_norm, district_l, tehsil_l, mws_id, payload):
    client, collection = _get_mongo_collection_public_api_v2()
    if collection is None:
        return
    try:
        collection.update_one(
            _mongo_mws_v2_key(state_norm, district_l, tehsil_l, mws_id),
            {
                "$set": {
                    **_mongo_mws_v2_key(state_norm, district_l, tehsil_l, mws_id),
                    "payload": payload,
                    "updated_at": datetime.now(timezone.utc),
                }
            },
            upsert=True,
        )
    except Exception as exc:
        print(f"Public API v2 Mongo write failed: {exc}")
    finally:
        if client is not None:
            client.close()


def _success_response(data, http_status=status.HTTP_200_OK):
    inner = normalize_payload(data)
    return Response(success_envelope(inner), status=http_status)


def _success_response_v2(data, http_status=status.HTTP_200_OK, request=None):
    """data is already an Open-Meteo inner block (e.g. cached MWS fortnightly bundle)."""
    inner = legacy_hourly_to_fortnight_inner_block(data)
    req_params = echo_query_params(request) if request is not None else None
    resolved_loc = getattr(request, "_resolved_location", None) if request is not None else None
    if resolved_loc:
        req_params = {**(req_params or {}), "resolved_location": resolved_loc}
    return Response(
        success_envelope(inner, request_params=req_params), status=http_status
    )


def _v2_ok(payload, request):
    req_params = echo_query_params(request) if request is not None else None
    resolved_loc = getattr(request, "_resolved_location", None) if request is not None else None
    if resolved_loc:
        req_params = {**(req_params or {}), "resolved_location": resolved_loc}
    return Response(
        success_envelope(payload, request_params=req_params),
        status=status.HTTP_200_OK,
    )


def _error_response(message, http_status, details=None, code=None):
    payload = error_envelope(message, details)
    if code is not None:
        payload["code"] = code
    return Response(payload, status=http_status)


def _error_response_v2(message, http_status, details=None):
    return _error_response(message, http_status, details)


def _get_required_query_param(request, name):
    value = request.query_params.get(name)
    if value is None:
        return None
    value = str(value).strip()
    return value if value else None


def _parse_bool_flag(raw_value):
    """Parse query-string boolean flags strictly (only 1/true/yes are True)."""
    if isinstance(raw_value, bool):
        return raw_value
    return str(raw_value or "").strip().lower() in {"1", "true", "yes"}


def _can_regenerate(request):
    """Allow cache rebuild (regenerate=true) only for admin/staff or JWT users."""
    user = getattr(request, "user", None)
    if user is not None and (
        getattr(user, "is_superuser", False) or getattr(user, "is_staff", False)
    ):
        return True
    if getattr(request, "auth_method", None) == "JWT":
        return True
    auth_header = request.headers.get("Authorization", "")
    if auth_header.startswith("Bearer "):
        token = auth_header.split("Bearer ", 1)[1].strip()
        if token:
            is_valid, _ = validate_jwt(token)
            if is_valid:
                return True
    return False


def _normalize_geo_params(request):
    state_raw = _get_required_query_param(request, "state")
    district_raw = _get_required_query_param(request, "district")
    tehsil_raw = _get_required_query_param(request, "tehsil") or _get_required_query_param(
        request, "block"
    )
    if not tehsil_raw or not (state_raw or district_raw):
        return None, None, None

    # Allow raw traversal/invalid characters to be caught by is_valid_string checks downstream
    for raw_v in (state_raw, district_raw, tehsil_raw):
        if raw_v and not is_valid_string(raw_v):
            setattr(request, "_geo_verified", False)
            setattr(request, "_geo_suggestions", [])
            return (
                valid_gee_text(state_raw.lower()) if state_raw else None,
                valid_gee_text(district_raw.lower()) if district_raw else None,
                valid_gee_text(tehsil_raw.lower()),
            )

    st_slug, dt_slug, th_slug, verified, res_meta, suggestions = canonicalize_soi_admin_params(
        state=state_raw,
        district=district_raw,
        tehsil=tehsil_raw,
    )
    setattr(request, "_geo_verified", verified)
    setattr(request, "_geo_suggestions", suggestions)
    if res_meta:
        setattr(request, "_resolved_location", res_meta)
    if not (st_slug and dt_slug and th_slug):
        return None, None, None
    return st_slug, dt_slug, th_slug


def _normalize_external_result(result, default_error="Unable to process request"):
    if isinstance(result, Response):
        data = result.data if hasattr(result, "data") else {}
        if 200 <= result.status_code < 300:
            inner = normalize_payload(data)
            return Response(success_envelope(inner), http_status=result.status_code)
        message = (
            data.get("error")
            or data.get("message")
            or data.get("Message")
            or default_error
        )
        return Response(error_envelope(message, data), status=result.status_code)
    return _success_response(result)


@swagger_auto_schema(**admin_by_latlon_schema)
@api_security_check(auth_type="API_key")
def get_admin_details_by_lat_lon(request):
    """
    v1: raw admin details for the given coordinates or location code (OLC / DIGIPIN).
    """
    try:
        lat, lon, _parsed_code, err_msg, _err_code = resolve_request_coordinates(
            request.query_params
        )
        if err_msg is not None:
            return Response(
                {"error": err_msg},
                status=status.HTTP_400_BAD_REQUEST,
            )

        return get_location_info_by_lat_lon(lat, lon)
    except Exception as e:
        print(f"Error occurred: {e}")
        return Response(
            {
                "status": "error",
                "message": "Unable to retrieve location data for the given coordinates",
            },
            status=status.HTTP_500_INTERNAL_SERVER_ERROR,
        )


######### Get Mws Id by lat lon #########
@swagger_auto_schema(**mws_by_latlon_schema)
@api_security_check(auth_type="API_key")
def get_mws_by_lat_lon(request):
    """
    v1: raw MWS id lookup for the given coordinates or location code (OLC / DIGIPIN).
    """
    print("Inside Get mws id by lat lon layer API")
    try:
        lat, lon, _parsed_code, err_msg, _err_code = resolve_request_coordinates(
            request.query_params
        )
        if err_msg is not None:
            return Response(
                {"error": err_msg},
                status=status.HTTP_400_BAD_REQUEST,
            )
        return get_mws_id_by_lat_lon(lon, lat)
    except Exception as e:
        print("Exception while getting the mws_id by lat long", str(e))
        return Response(
            {"State": "", "District": "", "Tehsil": "", "uid": ""}, status=404
        )


########## Get MWS Data by MWS ID  ##########
@swagger_auto_schema(**get_mws_data_schema)
@api_security_check(auth_type="API_key")
def get_mws_data(request):
    """
    Retrieve MWS data for a given state, district, tehsil, and MWS ID.
    """
    print("Inside mws data by excel api")
    try:
        state, district, tehsil = _normalize_geo_params(request)
        mws_id = _get_required_query_param(request, "mws_id")

        if state is None or district is None or tehsil is None or mws_id is None:
            return Response(
                {
                    "error": "'state', 'district', 'tehsil', and 'mws_id' parameters are required."
                },
                status=status.HTTP_400_BAD_REQUEST,
            )

        if (
            not is_valid_string(state)
            or not is_valid_string(district)
            or not is_valid_string(tehsil)
        ):
            return Response(
                {
                    "error": INVALID_GEO_NAME_ERROR
                },
                status=status.HTTP_400_BAD_REQUEST,
            )

        if not is_valid_mws_id(mws_id):
            return Response(
                {"error": "MWS id can only contain numbers and underscores"},
                status=status.HTTP_400_BAD_REQUEST,
            )

        data = get_mws_time_series_data(state, district, tehsil, mws_id)
        if not data:
            return Response(
                {"error": "Data not found for the given mws_id"},
                status=status.HTTP_404_NOT_FOUND,
            )
        if isinstance(data, dict) and data.get("error"):
            err_status = data.get("http_status") or status.HTTP_404_NOT_FOUND
            return Response(data, status=err_status)
        requested_fields = parse_fields_filter(request.query_params.getlist("fields"))
        if requested_fields:
            try:
                data = filter_mws_v1_timeseries_payload(data, requested_fields)
            except ValueError as exc:
                return Response(
                    {"error": str(exc)}, status=status.HTTP_400_BAD_REQUEST
                )
        return Response(data, status=200)
    except Exception as e:
        print("Exception in stats mws json :: ", e)
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@swagger_auto_schema(**get_mws_data_v2_schema)
@api_security_check(auth_type="API_key")
def get_mws_data_v2(request):
    """
    Retrieve MWS data in Open-Meteo-style time-series structure.
    Cached in MongoDB (same pattern as waterbodies); use regenerate=true to refresh from GeoServer.
    """
    print("Inside mws data by excel api v2")
    try:
        state, district, tehsil = _normalize_geo_params(request)
        mws_id = _get_required_query_param(request, "mws_id")
        regenerate = _parse_bool_flag(request.query_params.get("regenerate", ""))

        if state is None or district is None or tehsil is None or mws_id is None:
            return _error_response_v2(
                "'state', 'district', 'tehsil', and 'mws_id' parameters are required.",
                status.HTTP_400_BAD_REQUEST,
            )

        if (
            not is_valid_string(state)
            or not is_valid_string(district)
            or not is_valid_string(tehsil)
        ):
            return _error_response_v2(
                INVALID_GEO_NAME_ERROR,
                status.HTTP_400_BAD_REQUEST,
            )

        if not is_valid_mws_id(mws_id):
            return _error_response_v2(
                "MWS id can only contain numbers and underscores",
                status.HTTP_400_BAD_REQUEST,
            )

        requested_fields = parse_fields_filter(request.query_params.getlist("fields"))
        if requested_fields:
            try:
                validate_mws_fortnight_fields(requested_fields)
            except ValueError as exc:
                return _error_response_v2(str(exc), status.HTTP_400_BAD_REQUEST)

        state_norm = state.upper()
        if not regenerate:
            cached = _load_mws_v2_from_mongo(state_norm, district, tehsil, mws_id)
            if cached is not None:
                migrated = legacy_hourly_to_fortnight_inner_block(cached)
                filtered = filter_mws_fortnight_payload(migrated, requested_fields)
                return _success_response_v2(
                    filtered, http_status=status.HTTP_200_OK, request=request
                )

        data = get_mws_time_series_data(state, district, tehsil, mws_id)
        if not data:
            return _error_response_v2(
                "Data not found for the given mws_id",
                status.HTTP_404_NOT_FOUND,
            )
        if isinstance(data, dict) and data.get("error"):
            err_status = data.get("http_status") or status.HTTP_404_NOT_FOUND
            err_code = data.get("code")
            err_details = None
            if err_code or data.get("fallback") or data.get("details"):
                err_details = {}
                if err_code:
                    err_details["code"] = err_code
                if data.get("fallback"):
                    err_details["fallback"] = data["fallback"]
                if data.get("details"):
                    err_details["details"] = data["details"]
            return _error_response(
                str(data["error"]),
                err_status,
                details=err_details,
                code=err_code,
            )
        if isinstance(data, dict) and "Error in get mws data" in data:
            return _error_response_v2(
                "Failed to fetch MWS data from GeoServer.",
                status.HTTP_502_BAD_GATEWAY,
                details=data.get("Error in get mws data"),
            )

        v2_payload = fortnight_structure_from_mws(data)
        _save_mws_v2_to_mongo(state_norm, district, tehsil, mws_id, v2_payload)

        response_payload = filter_mws_fortnight_payload(v2_payload, requested_fields)
        return _success_response_v2(
            response_payload, http_status=status.HTTP_200_OK, request=request
        )
    except Exception as e:
        print("Exception in stats mws json v2 :: ", e)
        return _error_response_v2(
            "Internal server error while fetching MWS data",
            status.HTTP_500_INTERNAL_SERVER_ERROR,
            details=str(e),
        )


######### Get MWS DATA by Admin Details  ##########
@swagger_auto_schema(**tehsil_data_schema)
@api_security_check(auth_type="JWT_or_API_key")
def generate_tehsil_data(request):
    """
    Retrieve Tehsil-level JSON data for a given state, district, and tehsil.
    """
    print("Inside generating tehsil excel data")
    try:
        # Get query parameters
        state, district, tehsil = _normalize_geo_params(request)
        regenerate = _parse_bool_flag(request.query_params.get("regenerate", ""))
        if regenerate and not _can_regenerate(request):
            return Response(
                {
                    "error": "The 'regenerate' option is restricted to admin or JWT-authenticated users."
                },
                status=status.HTTP_403_FORBIDDEN,
            )

        if state is None or district is None or tehsil is None:
            return Response(
                {"error": "'state', 'district', and 'tehsil' parameters are required."},
                status=status.HTTP_400_BAD_REQUEST,
            )

        if (
            not is_valid_string(state)
            or not is_valid_string(district)
            or not is_valid_string(tehsil)
        ):
            return Response(
                {
                    "error": INVALID_GEO_NAME_ERROR
                },
                status=status.HTTP_400_BAD_REQUEST,
            )

        file_path, file_exists = excel_file_exists(state, district, tehsil)
        if not file_exists:
            return Response(
                {"Message": "Data not found for this state, district, tehsil"},
                status=status.HTTP_404_NOT_FOUND,
            )

        # Get JSON (from cache or generate)
        json_data = get_tehsil_json(state, district, tehsil, regenerate)
        json_data = _normalize_zero_default_sheets(json_data)
        return JsonResponse(json_data, status=200)

    except Exception as e:
        print(f"Error: {str(e)}")
        return Response(
            {"status": "error", "message": str(e)},
            status=status.HTTP_500_INTERNAL_SERVER_ERROR,
        )


########### Get KYL Data based on MWS ID  ###############
@swagger_auto_schema(**kyl_indicators_schema)
@api_security_check(auth_type="API_key")
def get_mws_json_by_kyl_indicator(request):
    """
    Retrieve KYL indicator data for a specific MWS ID in a given state, district, and tehsil.
    """
    print("Inside Mws kyl Indicator api")
    try:
        state, district, tehsil = _normalize_geo_params(request)
        mws_id = _get_required_query_param(request, "mws_id")

        if state is None or district is None or tehsil is None or mws_id is None:
            return Response(
                {
                    "error": "'state', 'district', 'tehsil', and 'mws_id' parameters are required."
                },
                status=status.HTTP_400_BAD_REQUEST,
            )

        if (
            not is_valid_string(state)
            or not is_valid_string(district)
            or not is_valid_string(tehsil)
        ):
            return Response(
                {
                    "error": INVALID_GEO_NAME_ERROR
                },
                status=status.HTTP_400_BAD_REQUEST,
            )

        if not is_valid_mws_id(mws_id):
            return Response(
                {"error": "MWS id can only contain numbers and underscores"},
                status=status.HTTP_400_BAD_REQUEST,
            )

        _, file_exists = excel_file_exists(state, district, tehsil)
        if not file_exists:
            return Response(
                {"Message": "Data not found for this state, district, tehsil."},
                status=status.HTTP_404_NOT_FOUND,
            )

        data = get_mws_json_from_kyl_indicator(state, district, tehsil, mws_id)
        if isinstance(data, dict) and data.get("error"):
            return Response(data, status=status.HTTP_404_NOT_FOUND)
        if not data:
            return Response(
                {"error": "Data not found for the given mws_id."},
                status=status.HTTP_404_NOT_FOUND,
            )
        requested_fields = parse_fields_filter(request.query_params.getlist("fields"))
        if requested_fields and isinstance(data, list):
            try:
                data = filter_kyl_v1_rows(data, requested_fields)
            except ValueError as exc:
                return Response(
                    {"error": str(exc)}, status=status.HTTP_400_BAD_REQUEST
                )
        return Response(data, status=200)
    except Exception as e:
        print("Exception in stats mws json :: ", e)
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


#############  Get Generated Layers Urls  ##################
@swagger_auto_schema(**generated_layer_urls_schema)
@api_security_check(auth_type="API_key")
def get_generated_layer_urls(request):
    try:
        print("Inside Get Generated Layer Urls API.")
        state, district, tehsil = _normalize_geo_params(request)

        if state is None or district is None or tehsil is None:
            return Response(
                {"error": "'state', 'district', and 'tehsil' parameters are required."},
                status=status.HTTP_400_BAD_REQUEST,
            )

        if (
            not is_valid_string(state)
            or not is_valid_string(district)
            or not is_valid_string(tehsil)
        ):
            return Response(
                {
                    "error": INVALID_GEO_NAME_ERROR
                },
                status=status.HTTP_400_BAD_REQUEST,
            )

        layers_details_json = fetch_generated_layer_urls(state, district, tehsil)
        if not layers_details_json:
            return Response(
                {"error": "Data not found for this state, district, tehsil."},
                status=status.HTTP_404_NOT_FOUND,
            )
        return Response(layers_details_json, status=200)

    except Exception as e:
        print(f"Error in get_generated_layer_urls: {str(e)}")
        return Response(
            {"status": "error", "message": str(e)},
            status=status.HTTP_500_INTERNAL_SERVER_ERROR,
        )


#############  Get MWS Report Urls  ##################
@swagger_auto_schema(**mws_report_urls_schema)
@api_security_check(auth_type="API_key")
def get_mws_report_urls(request):
    """
    API endpoint to get MWS report URLs.
    Handles request/response and parameter validation.
    """
    try:
        print("Inside Get Generated Layer Urls API.")

        # Get and validate parameters
        state, district, tehsil = _normalize_geo_params(request)
        mws_id = _get_required_query_param(request, "mws_id")

        if state is None or district is None or tehsil is None or mws_id is None:
            return Response(
                {
                    "error": "'state', 'district', 'tehsil', and 'mws_id' parameters are required."
                },
                status=status.HTTP_400_BAD_REQUEST,
            )

        if (
            not is_valid_string(state)
            or not is_valid_string(district)
            or not is_valid_string(tehsil)
        ):
            return Response(
                {
                    "error": INVALID_GEO_NAME_ERROR
                },
                status=status.HTTP_400_BAD_REQUEST,
            )

        if not is_valid_mws_id(mws_id):
            return Response(
                {"error": "MWS id can only contain numbers and underscores"},
                status=status.HTTP_400_BAD_REQUEST,
            )

        base_url = request.build_absolute_uri("/")[:-1]
        result, error_response = generate_mws_report_url(
            state, district, tehsil, mws_id, base_url
        )

        if error_response:
            return error_response

        return Response(result, status=status.HTTP_200_OK)

    except Exception as e:
        print(f"Error in get_generated_layer_urls: {str(e)}")
        return Response(
            {"status": "error", "message": str(e)},
            status=status.HTTP_500_INTERNAL_SERVER_ERROR,
        )


#############  Get MWS Geometry  ##################
@swagger_auto_schema(**get_mws_geometries_schema)
@api_security_check(auth_type="API_key")
def get_mws_geometries(request):
    """
    v1: raw GeoJSON FeatureCollection for every MWS in the tehsil.
    """
    print("Inside get MWS geometries")
    try:
        state, district, tehsil = _normalize_geo_params(request)

        if not all([state, district, tehsil]):
            return Response(
                {"error": "All parameters (state, district, tehsil) are required"},
                status=status.HTTP_400_BAD_REQUEST,
            )

        success, result = get_mws_geometries_data(state, district, tehsil)
        if not success:
            return Response(
                {"error": result},
                status=status.HTTP_404_NOT_FOUND,
            )

        return Response(result, status=status.HTTP_200_OK)
    except Exception as e:
        return Response(
            {"error": f"Internal server error: {str(e)}"},
            status=status.HTTP_500_INTERNAL_SERVER_ERROR,
        )


#############  Get Village Geometries  ##################
@swagger_auto_schema(**get_village_geometries_schema)
@api_security_check(auth_type="API_key")
def get_village_geometries_api(request):
    """
    v1: raw GeoJSON FeatureCollection for every village in the tehsil.
    """
    print("Inside get Village geometries")
    try:
        state, district, tehsil = _normalize_geo_params(request)

        if not all([state, district, tehsil]):
            return Response(
                {"error": "All parameters (state, district, tehsil) are required"},
                status=status.HTTP_400_BAD_REQUEST,
            )

        success, result = get_village_geometries_data(state, district, tehsil)
        if not success:
            return Response(
                {"error": result},
                status=status.HTTP_404_NOT_FOUND,
            )

        return Response(result, status=status.HTTP_200_OK)
    except Exception as e:
        return Response(
            {"error": f"Internal server error: {str(e)}"},
            status=status.HTTP_500_INTERNAL_SERVER_ERROR,
        )


@swagger_auto_schema(**generate_active_locations_schema)
@api_security_check(auth_type="API_key")
def generate_active_locations(request):
    """
    Return proposed blocks data from get_activated_location_json if available,
    otherwise generate and store the data
    """
    try:
        activated_locations_data = get_activated_location_json()

        if activated_locations_data is not None:
            return Response(activated_locations_data, status=status.HTTP_200_OK)

        response_data = activated_tehsils()
        transformed_data = transform_data(data=response_data)
        return Response(transformed_data, status=status.HTTP_200_OK)

    except Exception as e:
        print("Exception in proposed_blocks api :: ", e)
        return Response(
            {"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR
        )


def _v2_batch_json_response(payload):
    """Wrap a batch lat/lon payload in the v2 envelope preserving 6-decimal coordinates."""
    envelope = {
        "status": "success",
        "error_message": None,
        "request": {
            "point_count": payload["total_points"],
        },
        "data": payload,
    }
    response = Response(envelope, status=status.HTTP_200_OK)
    response.accepted_renderer = JSONRenderer()
    response.accepted_media_type = "application/json"
    response.renderer_context = {}
    return response


@swagger_auto_schema(**admin_by_latlon_schema_v2)
@swagger_auto_schema(**batch_admin_by_latlon_schema_v2)
@api_security_check(auth_type="API_key", allowed_methods=["GET", "POST"])
def get_admin_details_by_lat_lon_v2(request):
    try:
        if request.method == "POST":
            body = request.data if isinstance(request.data, dict) else None
            if body is None:
                return _error_response(
                    "Request body must be a JSON object.",
                    status.HTTP_400_BAD_REQUEST,
                )
            try:
                payload = batch_lookup_admin_by_latlon(body)
            except ValueError as exc:
                return _error_response(str(exc), status.HTTP_400_BAD_REQUEST)
            return _v2_batch_json_response(payload)

        lat, lon, _parsed_code, err_msg, err_code = resolve_request_coordinates(
            request.query_params
        )
        if err_msg is not None:
            return _error_response(
                err_msg,
                status.HTTP_400_BAD_REQUEST,
                code=err_code if err_code == "INVALID_LOCATION_CODE" else None,
            )

        properties_list = get_location_info_by_lat_lon(lat, lon)
        if isinstance(properties_list, Response):
            data = properties_list.data if hasattr(properties_list, "data") else {}
            message = (
                data.get("error")
                or data.get("message")
                or "Unable to retrieve location data for the given coordinates"
            )
            return _error_response(
                message,
                properties_list.status_code,
                details=data,
                code=data.get("code"),
            )
        payload = flat_admin_detail_payload(properties_list)
        payload["admin_details"]["location_codes"] = build_point_codes_with_admin(
            lat,
            lon,
            admin_details=payload["admin_details"],
        )
        return _v2_ok(payload, request)
    except Exception as e:
        print(f"Error occurred: {e}")
        return _error_response(
            "Unable to retrieve location data for the given coordinates",
            status.HTTP_500_INTERNAL_SERVER_ERROR,
            details=str(e),
        )


@swagger_auto_schema(**mws_by_latlon_schema_v2)
@swagger_auto_schema(**batch_mws_by_latlon_schema_v2)
@api_security_check(auth_type="API_key", allowed_methods=["GET", "POST"])
def get_mws_by_lat_lon_v2(request):
    print("Inside Get mws id by lat lon layer API")
    try:
        if request.method == "POST":
            body = request.data if isinstance(request.data, dict) else None
            if body is None:
                return _error_response(
                    "Request body must be a JSON object.",
                    status.HTTP_400_BAD_REQUEST,
                )
            try:
                payload = batch_lookup_mws_by_latlon(body)
            except ValueError as exc:
                return _error_response(str(exc), status.HTTP_400_BAD_REQUEST)
            return _v2_batch_json_response(payload)

        lat, lon, _parsed_code, err_msg, err_code = resolve_request_coordinates(
            request.query_params
        )
        if err_msg is not None:
            return _error_response(
                err_msg,
                status.HTTP_400_BAD_REQUEST,
                code=err_code if err_code == "INVALID_LOCATION_CODE" else None,
            )
        data = get_mws_id_by_lat_lon(lon, lat)
        if isinstance(data, Response):
            payload = data.data if hasattr(data, "data") else {}
            message = (
                payload.get("error")
                or payload.get("message")
                or "Unable to retrieve MWS id for the given coordinates"
            )
            return _error_response(
                message,
                data.status_code,
                details=payload,
                code=payload.get("code"),
            )
        payload = flat_mws_by_latlon_payload(data)
        payload["mws_details"]["location_codes"] = build_point_codes_with_admin(
            lat,
            lon,
            admin_details=payload["mws_details"],
            entity_type="mws",
            entity_id=payload["mws_details"].get("uid"),
        )
        return _v2_ok(payload, request)
    except Exception as e:
        print("Exception while getting the mws_id by lat long", str(e))
        return _error_response(
            "Unable to retrieve MWS id for the given coordinates",
            status.HTTP_404_NOT_FOUND,
            details=str(e),
        )


@swagger_auto_schema(**village_by_latlon_schema_v2)
@swagger_auto_schema(**batch_village_by_latlon_schema_v2)
@api_security_check(auth_type="API_key", allowed_methods=["GET", "POST"])
def get_village_by_lat_lon_v2(request):
    try:
        if request.method == "POST":
            body = request.data if isinstance(request.data, dict) else None
            if body is None:
                return _error_response(
                    "Request body must be a JSON object.",
                    status.HTTP_400_BAD_REQUEST,
                )
            try:
                payload = batch_lookup_village_by_latlon(body)
            except ValueError as exc:
                return _error_response(str(exc), status.HTTP_400_BAD_REQUEST)
            return _v2_batch_json_response(payload)

        lat, lon, _parsed_code, err_msg, err_code = resolve_request_coordinates(
            request.query_params
        )
        if err_msg is not None:
            return _error_response(
                err_msg,
                status.HTTP_400_BAD_REQUEST,
                code=err_code if err_code == "INVALID_LOCATION_CODE" else None,
            )

        payload, err_msg, err_code, http_code = lookup_village_by_latlon(lat, lon)
        if payload is None:
            return _error_response(
                err_msg or "Unable to retrieve village id for the given coordinates",
                http_code,
                code=err_code,
            )
        return _v2_ok(payload, request)
    except Exception as e:
        print("Exception while getting the village_id by lat long", str(e))
        return _error_response(
            "Unable to retrieve village id for the given coordinates",
            status.HTTP_500_INTERNAL_SERVER_ERROR,
            details=str(e),
        )


_FOREST_FIRE_ZERO_FIELDS = {
    "fire_count_per_year",
    "fire_frp_max_in_mw",
    "fire_frp_mean_in_mw",
}


def _extract_tehsil_mws_uids(json_data):
    """Extract ordered unique MWS UIDs from the tehsil's core sheets."""
    if not isinstance(json_data, dict):
        return []
    lower_map = {str(k).strip().lower(): v for k, v in json_data.items()}
    for sheet in ("mws", "hydrological_annual", "terrain", "dem", "aquifer_vector"):
        rows = lower_map.get(sheet)
        if not isinstance(rows, list) or not rows:
            continue
        uids = []
        seen = set()
        for row in rows:
            if not isinstance(row, dict):
                continue
            uid = row.get("uid") or row.get("UID") or row.get("mws_id")
            if uid is not None:
                uid_str = str(uid)
                if uid_str not in seen:
                    seen.add(uid_str)
                    uids.append(uid_str)
        if uids:
            return uids
    return []


def _is_placeholder_row(row):
    """Return True when a row only has uid/mws_id and every other field is null/empty."""
    if not isinstance(row, dict):
        return False
    non_id_values = [
        v for k, v in row.items() if str(k).strip().lower() not in {"uid", "mws_id"}
    ]
    if not non_id_values:
        return False
    return all(v is None or (isinstance(v, str) and not v.strip()) for v in non_id_values)


def _normalize_zero_default_sheets(json_data, requested_sheets=None):
    """
    Ensure absent forest fires and mines are represented as 0 instead of missing data.

    - Normalizes any legacy ``-9999`` / ``None`` values in ``forest_fire`` rows to ``0``.
    - Converts all-null placeholder ``mining`` rows to ``mining_count: 0``.
    - When ``forest_fire`` or ``mining`` is explicitly requested (via ``data=``) for a
      tehsil whose Excel exists, synthesizes 0-valued rows per MWS UID rather than
      returning 404 ``DATA_NOT_GENERATED``.
    """
    if not isinstance(json_data, dict) or not json_data:
        return json_data

    out = dict(json_data)
    uids = None

    def _get_uids():
        nonlocal uids
        if uids is None:
            uids = _extract_tehsil_mws_uids(out)
        return uids

    # 1. Normalize existing forest_fire / mining sheets in place
    for key in list(out.keys()):
        canon = canonical_tehsil_data_token(key)
        rows = out[key]
        if canon == "forest_fire" and isinstance(rows, list):
            if not rows:
                out[key] = [
                    {
                        "uid": uid,
                        "fire_count_per_year": 0,
                        "fire_frp_max_in_mw": 0,
                        "fire_frp_mean_in_mw": 0,
                    }
                    for uid in _get_uids()
                ]
            else:
                cleaned = []
                for row in rows:
                    if not isinstance(row, dict):
                        cleaned.append(row)
                        continue
                    new_row = dict(row)
                    for col, val in list(new_row.items()):
                        if str(col).strip().lower() in _FOREST_FIRE_ZERO_FIELDS:
                            if val is None or val in (-9999, -9999.0, ""):
                                new_row[col] = 0
                    cleaned.append(new_row)
                out[key] = cleaned
        elif canon == "mining" and isinstance(rows, list):
            real_rows = [r for r in rows if not _is_placeholder_row(r)]
            if not real_rows:
                target_uids = _get_uids()
                if not target_uids and rows:
                    target_uids = [
                        str(r.get("uid") or r.get("UID"))
                        for r in rows
                        if isinstance(r, dict) and (r.get("uid") or r.get("UID")) is not None
                    ]
                out[key] = [{"uid": uid, "mining_count": 0} for uid in target_uids]

    # 2. Synthesize 0-valued sheets if explicitly requested and absent from the Excel
    if requested_sheets:
        present_canon = {canonical_tehsil_data_token(k) for k in out.keys()}
        if "forest_fire" in requested_sheets and "forest_fire" not in present_canon:
            out["forest_fire"] = [
                {
                    "uid": uid,
                    "fire_count_per_year": 0,
                    "fire_frp_max_in_mw": 0,
                    "fire_frp_mean_in_mw": 0,
                }
                for uid in _get_uids()
            ]
        if "mining" in requested_sheets and "mining" not in present_canon:
            out["mining"] = [{"uid": uid, "mining_count": 0} for uid in _get_uids()]

    return out


@swagger_auto_schema(**tehsil_data_schema_v2)
@api_security_check(auth_type="JWT_or_API_key")
def generate_tehsil_data_v2(request):
    print("Inside generating tehsil excel data")
    try:
        state, district, tehsil = _normalize_geo_params(request)
        regenerate = _parse_bool_flag(request.query_params.get("regenerate", ""))
        if regenerate and not _can_regenerate(request):
            return _error_response(
                "The 'regenerate' option is restricted to admin or JWT-authenticated users.",
                status.HTTP_403_FORBIDDEN,
            )

        if state is None or district is None or tehsil is None:
            return _error_response(
                "'state', 'district', and 'tehsil' parameters are required.",
                status.HTTP_400_BAD_REQUEST,
            )

        if (
            not is_valid_string(state)
            or not is_valid_string(district)
            or not is_valid_string(tehsil)
        ):
            return _error_response(
                INVALID_GEO_NAME_ERROR,
                status.HTTP_400_BAD_REQUEST,
            )

        file_path, file_exists = excel_file_exists(state, district, tehsil)
        if not file_exists:
            if not getattr(request, "_geo_verified", False):
                sugg = getattr(request, "_geo_suggestions", None) or []
                return _error_response(
                    f"Unknown location state={state!r}, district={district!r}, tehsil={tehsil!r}.",
                    status.HTTP_404_NOT_FOUND,
                    details={"suggestions": sugg} if sugg else None,
                    code="UNKNOWN_LOCATION",
                )
            record_geography_demand(
                state,
                district,
                tehsil,
                artifact_type="tehsil_excel",
                sample_query={"endpoint": "get_tehsil_data_v2"},
            )
            return _error_response(
                "Data not found for this state, district, tehsil",
                status.HTTP_404_NOT_FOUND,
                details={"precompute_queued": True},
                code="DATA_NOT_GENERATED",
            )

        try:
            requested_sheets = parse_tehsil_data_filter(
                request.query_params.getlist("data")
            )
            requested_fields = parse_fields_filter(
                request.query_params.getlist("fields")
            )
            year_filter = parse_years_filter(
                request.query_params.getlist("years")
            )
            requested_mws_ids = parse_mws_id_filter(
                request.query_params.getlist("mws_id")
            )
            page_limit, page_offset = parse_pagination_params(
                request.query_params.get("limit"),
                request.query_params.get("offset"),
            )
        except ValueError as exc:
            return _error_response(str(exc), status.HTTP_400_BAD_REQUEST)

        compact = _parse_bool_flag(request.query_params.get("compact", ""))
        summary_raw = str(request.query_params.get("summary") or "").strip().lower()
        if summary_raw and summary_raw != "tehsil":
            return _error_response(
                f"Invalid 'summary' value '{summary_raw}'. Supported value: 'tehsil'.",
                status.HTTP_400_BAD_REQUEST,
            )

        json_data = get_tehsil_json(state, district, tehsil, regenerate)
        json_data = _normalize_zero_default_sheets(json_data, requested_sheets)
        uid_to_area = extract_mws_area_map(json_data) if summary_raw == "tehsil" else None
        available_datasets = sorted(
            {canonical_tehsil_data_token(k) for k in (json_data or {}).keys()}
        )
        if requested_sheets and isinstance(json_data, dict):
            wanted = {canonical_tehsil_data_token(t) for t in requested_sheets}
            subset_json = {
                k: v
                for k, v in json_data.items()
                if canonical_tehsil_data_token(k) in wanted
            }
            payload = tehsil_structure_from_dict(subset_json)
        else:
            wanted = set()
            full_payload = tehsil_structure_from_dict(json_data)
            payload = filter_tehsil_payload(full_payload, requested_sheets)
        matched_sheets = payload.get("tehsil_data") or {}
        if not matched_sheets:
            if requested_sheets:
                missing_datasets = sorted(requested_sheets)
                names = ", ".join(missing_datasets)
                message = f"Dataset not generated for this tehsil: {names}."
            else:
                missing_datasets = []
                message = "No datasets generated for this tehsil."
            return _error_response(
                message,
                status.HTTP_404_NOT_FOUND,
                details={
                    "code": "DATA_NOT_GENERATED",
                    "missing_datasets": missing_datasets,
                    "available_datasets": available_datasets,
                },
                code="DATA_NOT_GENERATED",
            )

        if wanted:
            matched_canon = {
                canonical_tehsil_data_token(k) for k in matched_sheets.keys()
            }
            partial_missing = sorted(wanted - matched_canon)
            if partial_missing:
                payload = {**payload, "missing_datasets": partial_missing}

        if requested_mws_ids:
            payload = filter_tehsil_mws_ids(payload, requested_mws_ids)
            has_any_rows = any(
                isinstance(rows, list) and len(rows) > 0
                for rows in (payload.get("tehsil_data") or {}).values()
            )
            if not has_any_rows:
                return _error_response(
                    "Data not found for the given mws_id.",
                    status.HTTP_404_NOT_FOUND,
                )

        if summary_raw != "tehsil" and (
            page_limit is not None or page_offset is not None
        ):
            payload = paginate_tehsil_payload(
                payload, limit=page_limit, offset=page_offset
            )

        if requested_fields:
            try:
                payload = filter_tehsil_fields(payload, requested_fields)
            except ValueError as exc:
                return _error_response(str(exc), status.HTTP_400_BAD_REQUEST)

        if year_filter:
            payload = filter_tehsil_years(payload, year_filter)

        if summary_raw == "tehsil":
            payload = summarize_tehsil_payload(payload, uid_to_area=uid_to_area)
        elif compact:
            payload = compact_tehsil_payload(payload)

        return _v2_ok(payload, request)
    except Exception as e:
        print(f"Error: {str(e)}")
        return _error_response(
            "Internal server error while generating tehsil data",
            status.HTTP_500_INTERNAL_SERVER_ERROR,
            details=str(e),
        )


@swagger_auto_schema(**kyl_indicators_schema_v2)
@api_security_check(auth_type="API_key")
def get_mws_json_by_kyl_indicator_v2(request):
    print("Inside Mws kyl Indicator api")
    try:
        state, district, tehsil = _normalize_geo_params(request)
        mws_id = _get_required_query_param(request, "mws_id")

        if state is None or district is None or tehsil is None or mws_id is None:
            return _error_response(
                "'state', 'district', 'tehsil', and 'mws_id' parameters are required.",
                status.HTTP_400_BAD_REQUEST,
            )

        if (
            not is_valid_string(state)
            or not is_valid_string(district)
            or not is_valid_string(tehsil)
        ):
            return _error_response(
                INVALID_GEO_NAME_ERROR,
                status.HTTP_400_BAD_REQUEST,
            )

        if not is_valid_mws_id(mws_id):
            return _error_response(
                "MWS id can only contain numbers and underscores",
                status.HTTP_400_BAD_REQUEST,
            )

        _, file_exists = excel_file_exists(state, district, tehsil)
        if not file_exists:
            if not getattr(request, "_geo_verified", False):
                sugg = getattr(request, "_geo_suggestions", None) or []
                return _error_response(
                    f"Unknown location state={state!r}, district={district!r}, tehsil={tehsil!r}.",
                    status.HTTP_404_NOT_FOUND,
                    details={"suggestions": sugg} if sugg else None,
                    code="UNKNOWN_LOCATION",
                )
            record_geography_demand(
                state,
                district,
                tehsil,
                artifact_type="tehsil_excel",
                sample_query={"endpoint": "get_mws_kyl_indicators_v2", "mws_id": mws_id},
            )
            return _error_response(
                "Data not found for this state, district, tehsil.",
                status.HTTP_404_NOT_FOUND,
                details={"precompute_queued": True},
                code="DATA_NOT_GENERATED",
            )

        data = get_mws_json_from_kyl_indicator(state, district, tehsil, mws_id)
        if isinstance(data, dict) and data.get("error"):
            return _error_response(
                str(data["error"]),
                status.HTTP_404_NOT_FOUND,
                code=data.get("code"),
            )
        if not data:
            return _error_response(
                "Data not found for the given mws_id.",
                status.HTTP_404_NOT_FOUND,
            )
        rows = data if isinstance(data, list) else []
        payload = flat_kyl_indicator_payload(rows)
        requested_fields = parse_fields_filter(request.query_params.getlist("fields"))
        if requested_fields:
            try:
                payload = filter_kyl_indicator_payload(payload, requested_fields)
            except ValueError as exc:
                return _error_response(str(exc), status.HTTP_400_BAD_REQUEST)
        return _v2_ok(payload, request)
    except Exception as e:
        print("Exception in stats mws json :: ", e)
        return _error_response(
            "Internal server error while fetching KYL indicator data",
            status.HTTP_500_INTERNAL_SERVER_ERROR,
            details=str(e),
        )


@swagger_auto_schema(**generated_layer_urls_schema_v2)
@api_security_check(auth_type="API_key")
def get_generated_layer_urls_v2(request):
    try:
        print("Inside Get Generated Layer Urls API.")
        state, district, tehsil = _normalize_geo_params(request)

        if state is None or district is None or tehsil is None:
            return _error_response(
                "'state', 'district', and 'tehsil' parameters are required.",
                status.HTTP_400_BAD_REQUEST,
            )

        if (
            not is_valid_string(state)
            or not is_valid_string(district)
            or not is_valid_string(tehsil)
        ):
            return _error_response(
                INVALID_GEO_NAME_ERROR,
                status.HTTP_400_BAD_REQUEST,
            )

        layers_details_json = fetch_generated_layer_urls(state, district, tehsil)
        if not layers_details_json:
            return _error_response(
                "Data not found for this state, district, tehsil.",
                status.HTTP_404_NOT_FOUND,
            )
        payload = flat_generated_layers_payload(layers_details_json)
        return _v2_ok(payload, request)
    except ObjectDoesNotExist as e:
        print(f"Error in get_generated_layer_urls: {str(e)}")
        return _error_response(
            "State, district, or tehsil not found.",
            status.HTTP_404_NOT_FOUND,
            details=str(e),
        )
    except Exception as e:
        print(f"Error in get_generated_layer_urls: {str(e)}")
        return _error_response(
            "Internal server error while fetching generated layer urls",
            status.HTTP_500_INTERNAL_SERVER_ERROR,
            details=str(e),
        )


@swagger_auto_schema(**mws_report_urls_schema_v2)
@api_security_check(auth_type="API_key")
def get_mws_report_urls_v2(request):
    try:
        print("Inside Get Generated Layer Urls API.")
        state, district, tehsil = _normalize_geo_params(request)
        mws_id = _get_required_query_param(request, "mws_id")

        if state is None or district is None or tehsil is None or mws_id is None:
            return _error_response(
                "'state', 'district', 'tehsil', and 'mws_id' parameters are required.",
                status.HTTP_400_BAD_REQUEST,
            )

        if (
            not is_valid_string(state)
            or not is_valid_string(district)
            or not is_valid_string(tehsil)
        ):
            return _error_response(
                INVALID_GEO_NAME_ERROR,
                status.HTTP_400_BAD_REQUEST,
            )

        if not is_valid_mws_id(mws_id):
            return _error_response(
                "MWS id can only contain numbers and underscores",
                status.HTTP_400_BAD_REQUEST,
            )

        base_url = request.build_absolute_uri("/")[:-1]
        result, error_response = generate_mws_report_url(
            state, district, tehsil, mws_id, base_url
        )

        if error_response:
            err_payload = (
                error_response.data if hasattr(error_response, "data") else {}
            )
            err_message = (
                err_payload.get("error")
                or err_payload.get("message")
                or err_payload.get("Message")
                or "Failed to generate MWS report URL"
            )
            return _error_response(
                err_message,
                error_response.status_code,
                details=err_payload,
            )

        payload = flat_mws_report_url_payload(result)
        return _v2_ok(payload, request)
    except Exception as e:
        print(f"Error in get_generated_layer_urls: {str(e)}")
        return _error_response(
            "Internal server error while fetching MWS report urls",
            status.HTTP_500_INTERNAL_SERVER_ERROR,
            details=str(e),
        )


@swagger_auto_schema(**mws_geometries_schema_v2)
@api_security_check(auth_type="API_key")
def get_mws_geometries_v2(request):
    """
    v2: envelope plus optional mws_id. Polygon coordinates stay at full precision.
    """
    try:
        state, district, tehsil = _normalize_geo_params(request)
        mws_id = _get_required_query_param(request, "mws_id")

        if state is None or district is None or tehsil is None:
            return _error_response(
                "'state', 'district', and 'tehsil' parameters are required.",
                status.HTTP_400_BAD_REQUEST,
            )

        if (
            not is_valid_string(state)
            or not is_valid_string(district)
            or not is_valid_string(tehsil)
        ):
            return _error_response(
                INVALID_GEO_NAME_ERROR,
                status.HTTP_400_BAD_REQUEST,
            )

        if mws_id is not None and not is_valid_mws_id(mws_id):
            return _error_response(
                "MWS id can only contain numbers and underscores",
                status.HTTP_400_BAD_REQUEST,
            )

        include_codes = _parse_bool_flag(request.query_params.get("include_codes", ""))
        adaptive_codes = (
            True
            if request.query_params.get("adaptive_codes") is None
            else _parse_bool_flag(request.query_params.get("adaptive_codes"))
        )
        olc_res_list = _parse_int_list_param(request.query_params.get("olc_resolutions"))
        dp_lvl_list = _parse_int_list_param(request.query_params.get("digipin_levels"))
        max_code_cells = _parse_clamped_int(
            request.query_params.get("max_code_cells"), default=32, low=4, high=500
        )

        if mws_id is None:
            ok, geojson_or_err = get_mws_geometries_data(state, district, tehsil)
            if ok:
                if include_codes:
                    geojson_or_err = enrich_geojson_with_location_codes(
                        geojson_or_err,
                        entity_type="mws",
                        state=state,
                        district=district,
                        tehsil=tehsil,
                        include_full_coverage=True,
                        requested_olc_resolutions=olc_res_list,
                        requested_digipin_levels=dp_lvl_list,
                        adaptive=adaptive_codes,
                        max_cells=max_code_cells,
                    )
                return _v2_ok(geojson_or_err, request)
            result, error_response = get_mws_geometry(
                state, district, tehsil, mws_id=None
            )
            if error_response:
                if not getattr(request, "_geo_verified", False):
                    sugg = getattr(request, "_geo_suggestions", None) or []
                    return _error_response(
                        f"Unknown location state={state!r}, district={district!r}, tehsil={tehsil!r}.",
                        status.HTTP_404_NOT_FOUND,
                        details={"suggestions": sugg} if sugg else None,
                        code="UNKNOWN_LOCATION",
                    )
                record_geography_demand(
                    state,
                    district,
                    tehsil,
                    artifact_type="mws_geometries",
                    sample_query={"endpoint": "get_mws_geometries_v2"},
                )
                err_payload = (
                    error_response.data if hasattr(error_response, "data") else {}
                )
                err_message = (
                    err_payload.get("error")
                    or err_payload.get("message")
                    or err_payload.get("Message")
                    or (
                        geojson_or_err
                        if isinstance(geojson_or_err, str)
                        else "Failed to fetch MWS geometries"
                    )
                )
                return _error_response(
                    err_message,
                    error_response.status_code,
                    details=err_payload,
                )
            if include_codes and isinstance(result, dict):
                result = enrich_geojson_with_location_codes(
                    result,
                    entity_type="mws",
                    state=state,
                    district=district,
                    tehsil=tehsil,
                    include_full_coverage=True,
                    requested_olc_resolutions=olc_res_list,
                    requested_digipin_levels=dp_lvl_list,
                    adaptive=adaptive_codes,
                    max_cells=max_code_cells,
                )
            return _v2_ok(result, request)

        result, error_response = get_mws_geometry(state, district, tehsil, mws_id)
        if error_response:
            err_payload = (
                error_response.data if hasattr(error_response, "data") else {}
            )
            err_message = (
                err_payload.get("error")
                or err_payload.get("message")
                or err_payload.get("Message")
                or "Failed to fetch MWS geometry"
            )
            return _error_response(
                err_message,
                error_response.status_code,
                details=err_payload,
            )

        payload = flat_mws_geometry_payload(result)
        raw_geom = (payload.get("mws_geometry") or {}).get("geometry")
        if raw_geom:
            try:
                ref = get_tehsil_reference_point(state, district, tehsil)
                ref_lat, ref_lon, ref_label = ref if ref else (None, None, None)
                payload["mws_geometry"]["location_codes"] = build_polygon_location_codes(
                    raw_geom,
                    include_full_coverage=include_codes,
                    requested_olc_resolutions=olc_res_list,
                    requested_digipin_levels=dp_lvl_list,
                    adaptive=adaptive_codes,
                    max_cells=max_code_cells,
                    entity_type="mws",
                    entity_id=mws_id,
                    state=state,
                    district=district,
                    tehsil=tehsil,
                    ref_lat=ref_lat,
                    ref_lon=ref_lon,
                    ref_locality=ref_label,
                )
            except Exception:
                pass
        return _v2_ok(payload, request)
    except Exception as e:
        print(f"Error in get_mws_geometries: {str(e)}")
        return _error_response(
            "Internal server error while fetching MWS geometry",
            status.HTTP_500_INTERNAL_SERVER_ERROR,
            details=str(e),
        )


@swagger_auto_schema(**village_geometries_schema_v2)
@api_security_check(auth_type="API_key")
def get_village_geometries_api_v2(request):
    try:
        state, district, tehsil = _normalize_geo_params(request)
        village_id = _get_required_query_param(request, "village_id")

        if state is None or district is None or tehsil is None:
            return _error_response(
                "'state', 'district', and 'tehsil' parameters are required.",
                status.HTTP_400_BAD_REQUEST,
            )

        if (
            not is_valid_string(state)
            or not is_valid_string(district)
            or not is_valid_string(tehsil)
        ):
            return _error_response(
                INVALID_GEO_NAME_ERROR,
                status.HTTP_400_BAD_REQUEST,
            )

        if village_id is not None and not str(village_id).isdigit():
            return _error_response(
                "village_id must be numeric",
                status.HTTP_400_BAD_REQUEST,
            )

        include_codes = _parse_bool_flag(request.query_params.get("include_codes", ""))
        adaptive_codes = (
            True
            if request.query_params.get("adaptive_codes") is None
            else _parse_bool_flag(request.query_params.get("adaptive_codes"))
        )
        olc_res_list = _parse_int_list_param(request.query_params.get("olc_resolutions"))
        dp_lvl_list = _parse_int_list_param(request.query_params.get("digipin_levels"))
        max_code_cells = _parse_clamped_int(
            request.query_params.get("max_code_cells"), default=32, low=4, high=500
        )

        success, result = get_village_geometries_data(state, district, tehsil)
        if success:
            geojson = filter_village_feature_collection(result, village_id)
            if village_id is not None and not geojson.get("features"):
                return _error_response(
                    "Village not found for the given village_id.",
                    status.HTTP_404_NOT_FOUND,
                )
            if include_codes or village_id is not None:
                geojson = enrich_geojson_with_location_codes(
                    geojson,
                    entity_type="village",
                    state=state,
                    district=district,
                    tehsil=tehsil,
                    include_full_coverage=include_codes,
                    requested_olc_resolutions=olc_res_list,
                    requested_digipin_levels=dp_lvl_list,
                    adaptive=adaptive_codes,
                    max_cells=max_code_cells,
                )
            return _v2_ok(geojson, request)

        rows, error_response = get_village_geometries(
            state, district, tehsil, village_id=village_id
        )
        if error_response:
            if not getattr(request, "_geo_verified", False):
                sugg = getattr(request, "_geo_suggestions", None) or []
                return _error_response(
                    f"Unknown location state={state!r}, district={district!r}, tehsil={tehsil!r}.",
                    status.HTTP_404_NOT_FOUND,
                    details={"suggestions": sugg} if sugg else None,
                    code="UNKNOWN_LOCATION",
                )
            record_geography_demand(
                state,
                district,
                tehsil,
                artifact_type="village_geometries",
                sample_query={"endpoint": "get_village_geometries_v2", "village_id": village_id},
            )
            err_payload = (
                error_response.data if hasattr(error_response, "data") else {}
            )
            err_message = (
                err_payload.get("error")
                or err_payload.get("message")
                or (
                    result
                    if isinstance(result, str)
                    else "Failed to fetch village geometries"
                )
            )
            return _error_response(
                err_message,
                error_response.status_code,
                details=err_payload,
            )

        fc = village_rows_to_feature_collection(rows)
        if include_codes or village_id is not None:
            fc = enrich_geojson_with_location_codes(
                fc,
                entity_type="village",
                state=state,
                district=district,
                tehsil=tehsil,
                include_full_coverage=include_codes,
                requested_olc_resolutions=olc_res_list,
                requested_digipin_levels=dp_lvl_list,
                adaptive=adaptive_codes,
                max_cells=max_code_cells,
            )
        return _v2_ok(fc, request)
    except Exception as e:
        print(f"Error in get_village_geometries_api: {str(e)}")
        return _error_response(
            "Internal server error while fetching village geometries",
            status.HTTP_500_INTERNAL_SERVER_ERROR,
            details=str(e),
        )


@swagger_auto_schema(**generate_active_locations_schema_v2)
@api_security_check(auth_type="API_key")
def generate_active_locations_v2(request):
    try:
        activated_locations_data = get_activated_location_json()

        if activated_locations_data is not None:
            locations = activated_locations_data
        else:
            locations = transform_data(data=activated_tehsils())

        if isinstance(locations, dict) and "locations" in locations:
            locations = locations.get("locations")

        locations = filter_active_locations(
            locations,
            state=request.query_params.get("state"),
            district=request.query_params.get("district"),
            block=request.query_params.get("tehsil")
            or request.query_params.get("block"),
        )
        payload = flat_active_locations_payload(locations)
        return _v2_ok(payload, request)
    except Exception as e:
        print("Exception in proposed_blocks api :: ", e)
        return _error_response(
            "Internal server error while generating active locations",
            status.HTTP_500_INTERNAL_SERVER_ERROR,
            details=str(e),
        )


@swagger_auto_schema(**list_tehsils_schema_v2)
@api_security_check(auth_type="API_key")
def list_tehsils_v2(request):
    try:
        state_raw = _get_required_query_param(request, "state")
        district_raw = _get_required_query_param(request, "district")
        if not state_raw:
            return _error_response(
                "'state' parameter is required.",
                status.HTTP_400_BAD_REQUEST,
            )

        if not is_valid_string(state_raw) or (
            district_raw is not None and not is_valid_string(district_raw)
        ):
            return _error_response(
                INVALID_GEO_NAME_ERROR,
                status.HTTP_400_BAD_REQUEST,
            )

        try:
            requested_datasets = parse_coverage_dataset_filter(
                request.query_params.getlist("dataset"),
                required=False,
            )
        except ValueError as exc:
            return _error_response(str(exc), status.HTTP_400_BAD_REQUEST)

        try:
            payload = list_tehsils_inventory(
                state_raw,
                district_name=district_raw,
                requested_datasets=requested_datasets,
            )
        except UnknownLocationError as exc:
            return _error_response(
                str(exc),
                status.HTTP_404_NOT_FOUND,
                code="UNKNOWN_LOCATION",
            )

        return _v2_ok(payload, request)
    except Exception as e:
        print("Exception in list_tehsils_v2 api :: ", e)
        return _error_response(
            "Internal server error while listing tehsils",
            status.HTTP_500_INTERNAL_SERVER_ERROR,
            details=str(e),
        )


@swagger_auto_schema(**dataset_coverage_schema_v2)
@api_security_check(auth_type="API_key")
def get_dataset_coverage_v2(request):
    try:
        dataset_raw = _get_required_query_param(request, "dataset")
        state_raw = _get_required_query_param(request, "state")
        district_raw = _get_required_query_param(request, "district")

        if not dataset_raw:
            return _error_response(
                "'dataset' parameter is required.",
                status.HTTP_400_BAD_REQUEST,
            )

        if (state_raw is not None and not is_valid_string(state_raw)) or (
            district_raw is not None and not is_valid_string(district_raw)
        ):
            return _error_response(
                INVALID_GEO_NAME_ERROR,
                status.HTTP_400_BAD_REQUEST,
            )

        try:
            payload = get_dataset_coverage_summary(
                dataset_raw,
                state_name=state_raw,
                district_name=district_raw,
            )
        except ValueError as exc:
            return _error_response(str(exc), status.HTTP_400_BAD_REQUEST)
        except UnknownLocationError as exc:
            return _error_response(
                str(exc),
                status.HTTP_404_NOT_FOUND,
                code="UNKNOWN_LOCATION",
            )

        return _v2_ok(payload, request)
    except Exception as e:
        print("Exception in get_dataset_coverage_v2 api :: ", e)
        return _error_response(
            "Internal server error while checking dataset coverage",
            status.HTTP_500_INTERNAL_SERVER_ERROR,
            details=str(e),
        )


@swagger_auto_schema(**state_summary_schema_v2)
@api_security_check(auth_type="API_key")
def get_state_summary_v2(request):
    try:
        state_raw = _get_required_query_param(request, "state")
        dataset_raw = _get_required_query_param(request, "dataset")
        district_raw = _get_required_query_param(request, "district")

        if not state_raw or not dataset_raw:
            return _error_response(
                "'state' and 'dataset' parameters are required.",
                status.HTTP_400_BAD_REQUEST,
            )

        if not is_valid_string(state_raw) or (
            district_raw is not None and not is_valid_string(district_raw)
        ):
            return _error_response(
                INVALID_GEO_NAME_ERROR,
                status.HTTP_400_BAD_REQUEST,
            )

        try:
            payload = build_state_summary(
                state_raw,
                dataset_raw,
                district_name=district_raw,
                fields_raw=request.query_params.getlist("fields"),
                years_raw=request.query_params.getlist("years"),
            )
        except ValueError as exc:
            return _error_response(str(exc), status.HTTP_400_BAD_REQUEST)
        except UnknownLocationError as exc:
            return _error_response(
                str(exc),
                status.HTTP_404_NOT_FOUND,
                code="UNKNOWN_LOCATION",
            )

        return _v2_ok(payload, request)
    except Exception as e:
        print("Exception in get_state_summary_v2 api :: ", e)
        return _error_response(
            "Internal server error while building state summary",
            status.HTTP_500_INTERNAL_SERVER_ERROR,
            details=str(e),
        )


@swagger_auto_schema(**list_basins_schema_v2)
@api_security_check(auth_type="API_key")
def list_basins_v2(request):
    try:
        include_sub_raw = request.query_params.get("include_sub_basins")
        include_sub_basins = (
            True if include_sub_raw is None else _parse_bool_flag(include_sub_raw)
        )

        try:
            payload = list_basins_inventory(
                include_sub_basins=include_sub_basins,
            )
        except BasinIndexUnavailableError as exc:
            return _error_response(
                str(exc),
                status.HTTP_503_SERVICE_UNAVAILABLE,
                code="BASIN_INDEX_UNAVAILABLE",
            )

        return _v2_ok(payload, request)
    except Exception as e:
        print("Exception in list_basins_v2 api :: ", e)
        return _error_response(
            "Internal server error while listing basins",
            status.HTTP_500_INTERNAL_SERVER_ERROR,
            details=str(e),
        )


@swagger_auto_schema(**describe_basin_schema_v2)
@api_security_check(auth_type="API_key")
def describe_basin_v2(request):
    try:
        basin_raw = _get_required_query_param(request, "basin")
        sub_basin_raw = _get_required_query_param(request, "sub_basin")
        state_raw = _get_required_query_param(request, "state")
        district_raw = _get_required_query_param(request, "district")

        if not basin_raw and not sub_basin_raw:
            return _error_response(
                "At least one of 'basin' or 'sub_basin' parameter is required.",
                status.HTTP_400_BAD_REQUEST,
            )

        for val in (basin_raw, sub_basin_raw, state_raw, district_raw):
            if val is not None and not is_valid_string(val):
                return _error_response(
                    INVALID_GEO_NAME_ERROR,
                    status.HTTP_400_BAD_REQUEST,
                )

        try:
            requested_datasets = parse_coverage_dataset_filter(
                request.query_params.getlist("dataset"),
                required=False,
            )
            limit, offset = parse_pagination_params(
                request.query_params.get("limit"),
                request.query_params.get("offset"),
            )
        except ValueError as exc:
            return _error_response(str(exc), status.HTTP_400_BAD_REQUEST)

        include_tehsils_raw = request.query_params.get("include_tehsils")
        include_tehsils = (
            True
            if include_tehsils_raw is None
            else _parse_bool_flag(include_tehsils_raw)
        )
        include_datasets = _parse_bool_flag(
            request.query_params.get("include_datasets")
        )
        include_mws = _parse_bool_flag(request.query_params.get("include_mws"))

        try:
            payload = describe_basin_inventory(
                basin_query=basin_raw,
                sub_basin_query=sub_basin_raw,
                state_name=state_raw,
                district_name=district_raw,
                requested_datasets=requested_datasets,
                include_tehsils=include_tehsils,
                include_datasets=include_datasets,
                include_mws=include_mws,
                limit=limit,
                offset=offset or 0,
            )
        except ValueError as exc:
            return _error_response(str(exc), status.HTTP_400_BAD_REQUEST)
        except AmbiguousBasinError as exc:
            return _error_response(
                str(exc),
                status.HTTP_404_NOT_FOUND,
                details={"candidates": exc.candidates} if exc.candidates else None,
                code="AMBIGUOUS_LOCATION",
            )
        except UnknownLocationError as exc:
            return _error_response(
                str(exc),
                status.HTTP_404_NOT_FOUND,
                code="UNKNOWN_LOCATION",
            )
        except BasinIndexUnavailableError as exc:
            return _error_response(
                str(exc),
                status.HTTP_503_SERVICE_UNAVAILABLE,
                code="BASIN_INDEX_UNAVAILABLE",
            )

        return _v2_ok(payload, request)
    except Exception as e:
        print("Exception in describe_basin_v2 api :: ", e)
        return _error_response(
            "Internal server error while describing basin",
            status.HTTP_500_INTERNAL_SERVER_ERROR,
            details=str(e),
        )


def _parse_int_list_param(raw_value):
    if raw_value is None or str(raw_value).strip() == "":
        return None
    out = []
    for token in str(raw_value).split(","):
        tok = token.strip()
        if tok:
            out.append(int(tok))
    return out or None


def _parse_clamped_int(raw_value, *, default: int, low: int, high: int) -> int:
    if raw_value is None or str(raw_value).strip() == "":
        return default
    val = int(str(raw_value).strip())
    return max(low, min(high, val))


@swagger_auto_schema(**location_codes_schema_v2)
@swagger_auto_schema(**batch_location_codes_schema_v2)
@api_security_check(auth_type="API_key", allowed_methods=["GET", "POST"])
def location_codes_v2(request):
    """
    v2: Encode coordinates, codes, GeoJSON geometries, or named CoRE Stack entities
    into multi-resolution Open Location Codes (Plus Codes) and India Post DIGIPINs.
    """
    try:
        if request.method == "POST":
            body = request.data if isinstance(request.data, dict) else None
            if body is None:
                return _error_response(
                    "Request body must be a JSON object.",
                    status.HTTP_400_BAD_REQUEST,
                )
            items = body.get("items")
            if not isinstance(items, list) or len(items) == 0:
                return _error_response(
                    "'items' must be a non-empty list of coordinate, code, or geometry objects.",
                    status.HTTP_400_BAD_REQUEST,
                )
            if len(items) > 500:
                return _error_response(
                    "Maximum 500 items allowed per batch request.",
                    status.HTTP_400_BAD_REQUEST,
                )
            adaptive = bool(body.get("adaptive", True))
            max_cells = _parse_clamped_int(
                body.get("max_cells"), default=64, low=4, high=500
            )
            olc_res = body.get("olc_resolutions")
            dp_lvls = body.get("digipin_levels")

            results = []
            ok_count = 0
            err_count = 0
            for idx, item in enumerate(items):
                if not isinstance(item, dict):
                    err_count += 1
                    results.append(
                        {
                            "id": str(idx),
                            "status": "error",
                            "error": "Item must be an object.",
                        }
                    )
                    continue
                item_id = item.get("id", str(idx))
                if item.get("geometry"):
                    try:
                        codes = build_polygon_location_codes(
                            item["geometry"],
                            include_full_coverage=True,
                            requested_olc_resolutions=olc_res,
                            requested_digipin_levels=dp_lvls,
                            adaptive=adaptive,
                            max_cells=max_cells,
                            entity_type=item.get("entity_type"),
                            entity_id=item.get("entity_id"),
                            entity_name=item.get("entity_name"),
                            state=item.get("state"),
                            district=item.get("district"),
                            tehsil=item.get("tehsil"),
                            village=item.get("village"),
                        )
                        ok_count += 1
                        results.append(
                            {"id": item_id, "status": "ok", "location_codes": codes}
                        )
                    except Exception as exc:
                        err_count += 1
                        results.append(
                            {"id": item_id, "status": "error", "error": str(exc)}
                        )
                    continue

                lat, lon, _parsed, err_msg, err_code = resolve_request_coordinates(item)
                if err_msg is not None:
                    err_count += 1
                    results.append(
                        {
                            "id": item_id,
                            "status": "error",
                            "code": err_code,
                            "error": err_msg,
                        }
                    )
                    continue

                codes = build_point_codes_with_admin(
                    lat,
                    lon,
                    admin_details={
                        "State": item.get("state"),
                        "District": item.get("district"),
                        "Tehsil": item.get("tehsil"),
                    },
                    entity_type=item.get("entity_type"),
                    entity_id=item.get("entity_id"),
                    entity_name=item.get("entity_name"),
                    village=item.get("village"),
                )
                ok_count += 1
                results.append(
                    {
                        "id": item_id,
                        "status": "ok",
                        "latitude": round(lat, 6),
                        "longitude": round(lon, 6),
                        "location_codes": codes,
                    }
                )

            return _v2_batch_json_response(
                {
                    "total_points": len(items),
                    "resolved_count": ok_count,
                    "error_count": err_count,
                    "results": results,
                }
            )

        # GET: named entity OR coordinate / code
        try:
            olc_res_list = _parse_int_list_param(
                request.query_params.get("olc_resolutions")
            )
            dp_lvl_list = _parse_int_list_param(
                request.query_params.get("digipin_levels")
            )
            max_cells = _parse_clamped_int(
                request.query_params.get("max_cells"), default=64, low=4, high=500
            )
        except ValueError:
            return _error_response(
                "Invalid integer resolution or max_cells parameter.",
                status.HTTP_400_BAD_REQUEST,
            )

        adaptive = (
            True
            if request.query_params.get("adaptive") is None
            else _parse_bool_flag(request.query_params.get("adaptive"))
        )
        entity_type = _get_required_query_param(request, "entity_type")
        if entity_type:
            payload, err_msg, err_code, http_code = encode_entity_location_codes(
                entity_type=entity_type,
                state=_get_required_query_param(request, "state"),
                district=_get_required_query_param(request, "district"),
                tehsil=_get_required_query_param(request, "tehsil")
                or _get_required_query_param(request, "block"),
                entity_id=_get_required_query_param(request, "entity_id")
                or _get_required_query_param(request, "mws_id")
                or _get_required_query_param(request, "village_id")
                or _get_required_query_param(request, "uid"),
                olc_resolutions=olc_res_list,
                digipin_levels=dp_lvl_list,
                adaptive=adaptive,
                max_cells=max_cells,
            )
            if payload is None:
                return _error_response(err_msg or "Entity lookup failed.", http_code, code=err_code)
            return _v2_ok(payload, request)

        lat, lon, parsed_code, err_msg, err_code = resolve_request_coordinates(
            request.query_params
        )
        if err_msg is not None:
            return _error_response(
                err_msg,
                status.HTTP_400_BAD_REQUEST,
                code=err_code,
            )

        admin_hint = {
            "State": _get_required_query_param(request, "state"),
            "District": _get_required_query_param(request, "district"),
            "Tehsil": _get_required_query_param(request, "tehsil")
            or _get_required_query_param(request, "block"),
        }
        codes = build_point_codes_with_admin(
            lat,
            lon,
            admin_details=admin_hint if any(admin_hint.values()) else None,
            entity_type=parsed_code.entity_type if parsed_code else None,
            entity_id=parsed_code.entity_id if parsed_code else None,
        )
        return _v2_ok(
            {
                "latitude": round(lat, 6),
                "longitude": round(lon, 6),
                "decoded_input": parsed_code.to_dict() if parsed_code else None,
                "location_codes": codes,
            },
            request,
        )
    except Exception as exc:
        print(f"Exception in location_codes_v2: {exc}")
        return _error_response(
            "Internal server error while encoding location codes",
            status.HTTP_500_INTERNAL_SERVER_ERROR,
            details=str(exc),
        )


@swagger_auto_schema(**resolve_location_code_schema_v2)
@swagger_auto_schema(**batch_resolve_location_code_schema_v2)
@api_security_check(auth_type="API_key", allowed_methods=["GET", "POST"])
def resolve_location_code_v2(request):
    """
    v2: Decode any OLC, locality short Plus Code, DIGIPIN (levels 1..10),
    or CoRE Stack entity handle and resolve all matching CoRE Stack entities.
    """
    try:
        if request.method == "POST":
            body = request.data if isinstance(request.data, dict) else None
            if body is None:
                return _error_response(
                    "Request body must be a JSON object.",
                    status.HTTP_400_BAD_REQUEST,
                )
            try:
                payload = batch_resolve_location_codes(body)
            except ValueError as exc:
                return _error_response(str(exc), status.HTTP_400_BAD_REQUEST)
            envelope = {
                "status": "success",
                "error_message": None,
                "request": {"code_count": payload["total_codes"]},
                "data": payload,
            }
            response = Response(envelope, status=status.HTTP_200_OK)
            response.accepted_renderer = JSONRenderer()
            response.accepted_media_type = "application/json"
            response.renderer_context = {}
            return response

        code_raw = (
            _get_required_query_param(request, "code")
            or _get_required_query_param(request, "olc")
            or _get_required_query_param(request, "plus_code")
            or _get_required_query_param(request, "digipin")
        )
        if not code_raw:
            return _error_response(
                "'code' (or 'olc'/'digipin') query parameter is required.",
                status.HTTP_400_BAD_REQUEST,
            )

        include_wb = (
            True
            if request.query_params.get("include_waterbodies") is None
            else _parse_bool_flag(request.query_params.get("include_waterbodies"))
        )
        wb_limit = _parse_clamped_int(
            request.query_params.get("waterbody_limit"), default=5, low=1, high=50
        )

        payload, err_msg, err_code, http_code = resolve_location_code_full(
            code_raw,
            include_waterbodies=include_wb,
            waterbody_limit=wb_limit,
        )
        if payload is None:
            return _error_response(err_msg or "Invalid location code.", http_code, code=err_code)
        if _parse_bool_flag(request.query_params.get("include_data", "")):
            dossier, _d_err, _d_code, _d_http = build_place_dossier(request.query_params)
            if dossier is not None:
                payload = {**payload, "dossier": dossier}
        return _v2_ok(payload, request)
    except Exception as exc:
        print(f"Exception in resolve_location_code_v2: {exc}")
        return _error_response(
            "Internal server error while resolving location code",
            status.HTTP_500_INTERNAL_SERVER_ERROR,
            details=str(exc),
        )


@swagger_auto_schema(**precompute_recommendations_schema_v2)
@api_security_check(auth_type="API_key")
def precompute_recommendations_v2(request):
    """
    v2: Return ranked demand-driven geography precompute recommendations.
    """
    try:
        state_raw = _get_required_query_param(request, "state")
        status_raw = _get_required_query_param(request, "status")
        artifact_raw = _get_required_query_param(request, "artifact_type")
        try:
            limit = _parse_clamped_int(
                request.query_params.get("limit"), default=100, low=1, high=500
            )
        except ValueError:
            return _error_response(
                "'limit' must be an integer between 1 and 500.",
                status.HTTP_400_BAD_REQUEST,
            )
        payload = get_precompute_recommendations(
            state=state_raw,
            status_filter=status_raw,
            artifact_type=artifact_raw,
            limit=limit,
        )
        return _v2_ok(payload, request)
    except Exception as exc:
        print(f"Exception in precompute_recommendations_v2: {exc}")
        return _error_response(
            "Internal server error while fetching precompute recommendations",
            status.HTTP_500_INTERNAL_SERVER_ERROR,
            details=str(exc),
        )


@swagger_auto_schema(**place_dossier_schema_v2)
@swagger_auto_schema(**batch_place_dossier_schema_v2)
@api_security_check(auth_type="API_key", allowed_methods=["GET", "POST"])
def place_dossier_v2(request):
    """
    v2: One-call complete CoRE Stack Place Dossier (JSON or tidy CSV) from any
    DIGIPIN, OLC/Plus Code, CoRE Stack handle, lat/lon, or admin/MWS query.
    """
    try:
        if request.method == "POST":
            body = request.data if isinstance(request.data, dict) else None
            if body is None:
                return _error_response(
                    "Request body must be a JSON object.",
                    status.HTTP_400_BAD_REQUEST,
                )
            if "items" in body:
                try:
                    payload = batch_build_place_dossiers(body)
                except ValueError as exc:
                    return _error_response(str(exc), status.HTTP_400_BAD_REQUEST)
                envelope = {
                    "status": "success",
                    "error_message": None,
                    "request": {"item_count": payload["total_items"]},
                    "data": payload,
                }
                response = Response(envelope, status=status.HTTP_200_OK)
                response.accepted_renderer = JSONRenderer()
                response.accepted_media_type = "application/json"
                response.renderer_context = {}
                return response

            dossier, err_msg, err_code, http_code = build_place_dossier(body)
            if dossier is None:
                return _error_response(err_msg or "Place dossier lookup failed.", http_code, code=err_code)
            return _v2_ok(dossier, request)

        output_format = str(
            request.query_params.get("output_format") or "json"
        ).strip().lower()
        if output_format not in ("json", "csv"):
            return _error_response(
                f"Invalid 'output_format' value '{output_format}'. Supported values: 'json', 'csv'.",
                status.HTTP_400_BAD_REQUEST,
            )

        dossier, err_msg, err_code, http_code = build_place_dossier(request.query_params)
        if dossier is None:
            return _error_response(err_msg or "Place dossier lookup failed.", http_code, code=err_code)

        if output_format == "csv":
            csv_text = render_place_dossier_csv(dossier)
            lc = dossier.get("location_codes") or {}
            slug = str(lc.get("digipin") or lc.get("olc") or "place").replace("+", "_").replace(" ", "_")
            resp = HttpResponse(csv_text, content_type="text/csv; charset=utf-8")
            resp["Content-Disposition"] = f'attachment; filename="corestack_dossier_{slug}.csv"'
            return resp

        return _v2_ok(dossier, request)
    except Exception as exc:
        print(f"Exception in place_dossier_v2: {exc}")
        return _error_response(
            "Internal server error while building place dossier",
            status.HTTP_500_INTERNAL_SERVER_ERROR,
            details=str(exc),
        )


@swagger_auto_schema(**data_catalog_schema_v2)
@api_security_check(auth_type="API_key")
def data_catalog_v2(request):
    """
    v2: Self-describing dataset, variable, and unit catalog backed by CoRE Stack's
    data dictionaries.
    """
    try:
        datasets_raw = request.query_params.getlist("dataset") or request.query_params.getlist("datasets")
        search_raw = _get_required_query_param(request, "search")
        detail_raw = _get_required_query_param(request, "detail")
        payload = build_data_catalog(
            datasets_raw=datasets_raw or None,
            search_raw=search_raw,
            detail=detail_raw,
        )
        return _v2_ok(payload, request)
    except Exception as exc:
        print(f"Exception in data_catalog_v2: {exc}")
        return _error_response(
            "Internal server error while reading data catalog",
            status.HTTP_500_INTERNAL_SERVER_ERROR,
            details=str(exc),
        )


def download_local_layer(request):
    """
    Serve a locally generated layer file using an HMAC-signed URL produced by
    ``build_local_layer_download_url`` on the prod/EC2 backend.
    """
    if request.method not in ("GET", "HEAD"):
        return JsonResponse(
            {"error": "Method not allowed."},
            status=status.HTTP_405_METHOD_NOT_ALLOWED,
        )

    secret = getattr(settings, "LOCAL_LAYER_SIGNING_SECRET", "").strip()
    if not secret:
        return JsonResponse(
            {"error": "Local layer serving is not configured on this server."},
            status=status.HTTP_503_SERVICE_UNAVAILABLE,
        )

    ok, err = verify_local_layer_signature(request.GET, secret)
    if not ok:
        return JsonResponse({"error": err}, status=status.HTTP_403_FORBIDDEN)

    resolved_path, rel_to_root = resolve_downloadable_local_file(request.GET)
    if resolved_path is None:
        return JsonResponse(
            {"error": "Requested local layer file was not found."},
            status=status.HTTP_404_NOT_FOUND,
        )

    content_type = content_type_for_path(resolved_path)
    disposition = f'attachment; filename="{resolved_path.name}"'
    sendfile_header = getattr(settings, "LOCAL_LAYER_SENDFILE_HEADER", "").strip()

    if sendfile_header:
        response = HttpResponse(status=200, content_type=content_type)
        response["Content-Disposition"] = disposition
        if sendfile_header.lower() == "x-accel-redirect":
            accel_prefix = getattr(
                settings, "LOCAL_LAYER_ACCEL_PREFIX", "/internal_layers"
            ).rstrip("/")
            response["X-Accel-Redirect"] = f"{accel_prefix}/{rel_to_root}"
        else:
            response[sendfile_header] = str(resolved_path)
        return response

    if request.method == "HEAD":
        response = HttpResponse(status=200, content_type=content_type)
        response["Content-Disposition"] = disposition
        response["Content-Length"] = str(resolved_path.stat().st_size)
        return response

    response = FileResponse(
        open(resolved_path, "rb"),
        as_attachment=True,
        filename=resolved_path.name,
        content_type=content_type,
    )
    return response


def query_local_layer(request):
    """
    Query features/attributes from a locally generated vector layer using an
    HMAC-signed URL produced by ``build_local_layer_query_url``.

    Returns a compact GeoServer-WFS-shaped GeoJSON FeatureCollection so the
    EC2 API server can serve ``get_mws_data``, ``get_mws_geometries``, and
    ``get_village_geometries`` without streaming entire GeoPackage files.
    """
    if request.method != "GET":
        return JsonResponse(
            {"error": "Method not allowed."},
            status=status.HTTP_405_METHOD_NOT_ALLOWED,
        )

    secret = getattr(settings, "LOCAL_LAYER_SIGNING_SECRET", "").strip()
    if not secret:
        return JsonResponse(
            {"error": "Local layer serving is not configured on this server."},
            status=status.HTTP_503_SERVICE_UNAVAILABLE,
        )

    ok, err = verify_local_layer_query_signature(request.GET, secret)
    if not ok:
        return JsonResponse({"error": err}, status=status.HTTP_403_FORBIDDEN)

    resolved_path, _ = resolve_queryable_local_file(request.GET)
    if resolved_path is None:
        return JsonResponse(
            {"error": "Requested local layer file was not found."},
            status=status.HTTP_404_NOT_FOUND,
        )

    uid = (request.GET.get("uid") or "").strip()
    include_geom = _parse_bool_flag(request.GET.get("include_geom", ""))
    properties = (request.GET.get("properties") or "").strip()

    try:
        geojson = query_local_layer_file(
            resolved_path,
            uid=uid,
            include_geom=include_geom,
            properties=properties,
        )
    except Exception as exc:
        print(f"Error querying local layer {resolved_path}: {exc}")
        return JsonResponse(
            {"error": f"Failed to query local layer: {exc}"},
            status=status.HTTP_500_INTERNAL_SERVER_ERROR,
        )

    return JsonResponse(geojson, status=status.HTTP_200_OK)


def _attach_optional_api_key(request):
    """Best-effort X-API-Key attribution without blocking unauthenticated public search clients."""
    api_key = request.headers.get("X-API-Key")
    if not api_key:
        return
    try:
        is_valid, user_info = validate_api_key(api_key)
        if is_valid:
            request.auth_method = "API_key"
            if isinstance(user_info, dict) and "id" in user_info:
                from django.contrib.auth import get_user_model

                User = get_user_model()
                try:
                    request.user = User.objects.get(id=user_info["id"])
                except Exception:
                    pass
    except Exception:
        pass


def _search_param(request, body, *keys):
    if body is not None:
        for k in keys:
            val = body.get(k)
            if val is not None and str(val).strip() != "":
                return val
    for k in keys:
        val = request.query_params.get(k)
        if val is not None and str(val).strip() != "":
            return val
    return None


@swagger_auto_schema(**search_schema_v2)
@swagger_auto_schema(**search_post_schema_v2)
@api_view(["GET", "POST"])
@authentication_classes([])
@permission_classes([AllowAny])
def search_v2(request):
    """
    v2: Pan-India universal fuzzy, phonetic, alias, location-code, ID, and geospatial search.
    """
    _attach_optional_api_key(request)
    try:
        body = request.data if (request.method == "POST" and isinstance(request.data, dict)) else None
        q = _search_param(request, body, "q", "query", "code") or ""
        types = _search_param(request, body, "types", "type")
        state = _search_param(request, body, "state", "state_name")
        district = _search_param(request, body, "district", "district_name")
        tehsil = _search_param(request, body, "tehsil", "tehsil_name", "block", "block_name")
        near = _search_param(request, body, "near")
        lat_raw = _search_param(request, body, "lat", "latitude")
        lon_raw = _search_param(request, body, "lon", "lng", "longitude")
        radius_raw = _search_param(request, body, "radius_km", "radius")
        bbox_raw = _search_param(request, body, "bbox")
        view_bbox_raw = _search_param(request, body, "view_bbox", "viewport_bbox")
        bias_lat_raw = _search_param(request, body, "bias_lat")
        bias_lon_raw = _search_param(request, body, "bias_lon")
        zoom_raw = _search_param(request, body, "zoom", "zoom_level")
        search_scope_raw = _search_param(request, body, "search_scope", "scope_mode")
        soft_scope_raw = _search_param(request, body, "soft_scope")
        limit_raw = _search_param(request, body, "limit")
        inc_codes_raw = _search_param(request, body, "include_codes")
        inc_nearby_raw = _search_param(request, body, "include_nearby")

        try:
            limit = _parse_clamped_int(limit_raw, default=15, low=1, high=100)
            lat = float(lat_raw) if lat_raw is not None else None
            lon = float(lon_raw) if lon_raw is not None else None
            radius_km = float(radius_raw) if radius_raw is not None else None
            bias_lat = float(bias_lat_raw) if bias_lat_raw is not None else None
            bias_lon = float(bias_lon_raw) if bias_lon_raw is not None else None
            zoom = float(zoom_raw) if zoom_raw is not None else None
        except (TypeError, ValueError) as exc:
            return _error_response(f"Invalid numeric search parameter: {exc}", status.HTTP_400_BAD_REQUEST)

        include_codes = True if inc_codes_raw is None else _parse_bool_flag(inc_codes_raw)
        include_nearby = True if inc_nearby_raw is None else _parse_bool_flag(inc_nearby_raw)
        soft_scope = False if soft_scope_raw is None else _parse_bool_flag(soft_scope_raw)

        from utilities.fuzzy_search import search_anything

        try:
            payload = search_anything(
                str(q),
                types=types,
                state=str(state) if state is not None else None,
                district=str(district) if district is not None else None,
                tehsil=str(tehsil) if tehsil is not None else None,
                near=str(near) if near is not None else None,
                lat=lat,
                lon=lon,
                radius_km=radius_km,
                bbox=bbox_raw,
                view_bbox=view_bbox_raw,
                bias_lat=bias_lat,
                bias_lon=bias_lon,
                zoom=zoom,
                search_scope=str(search_scope_raw) if search_scope_raw is not None else None,
                soft_scope=soft_scope,
                limit=limit,
                include_codes=include_codes,
                include_nearby=include_nearby,
            )
        except ValueError as exc:
            return _error_response(str(exc), status.HTTP_400_BAD_REQUEST)

        return _v2_ok(payload, request)
    except Exception as exc:
        print(f"Exception in search_v2: {exc}")
        return _error_response(
            "Internal server error while executing search",
            status.HTTP_500_INTERNAL_SERVER_ERROR,
            details=str(exc),
        )


@swagger_auto_schema(**nearby_schema_v2)
@swagger_auto_schema(**nearby_post_schema_v2)
@api_view(["GET", "POST"])
@authentication_classes([])
@permission_classes([AllowAny])
def nearby_v2(request):
    """
    v2: Return villages, GPs, MWS, waterbodies, PIN codes, and facilities near a point or anchor.
    """
    _attach_optional_api_key(request)
    try:
        body = request.data if (request.method == "POST" and isinstance(request.data, dict)) else None
        q = _search_param(request, body, "q", "query")
        near_anchor = _search_param(request, body, "near", "code", "location_code")
        types = _search_param(request, body, "types", "type")
        lat_raw = _search_param(request, body, "lat", "latitude")
        lon_raw = _search_param(request, body, "lon", "lng", "longitude")
        radius_raw = _search_param(request, body, "radius_km", "radius")
        limit_raw = _search_param(request, body, "limit")
        inc_codes_raw = _search_param(request, body, "include_codes")

        try:
            limit = _parse_clamped_int(limit_raw, default=25, low=1, high=100)
            radius_km = float(radius_raw) if radius_raw is not None else 10.0
            lat = float(lat_raw) if lat_raw is not None else None
            lon = float(lon_raw) if lon_raw is not None else None
        except (TypeError, ValueError) as exc:
            return _error_response(f"Invalid numeric parameter: {exc}", status.HTTP_400_BAD_REQUEST)

        include_codes = True if inc_codes_raw is None else _parse_bool_flag(inc_codes_raw)

        from utilities.fuzzy_search import search_anything, search_nearby

        anchor_label = None
        parsed_query_payload = None
        if lat is None or lon is None:
            anchor_q = str(near_anchor or q or "").strip()
            if not anchor_q:
                return _error_response(
                    "Provide 'lat' and 'lon' (or 'near'/'code'/'q') for nearby search.",
                    status.HTTP_400_BAD_REQUEST,
                )
            ares = search_anything(anchor_q, limit=3, include_codes=False, include_nearby=False)
            pq_a = ares.get("parsed_query") or {}
            parsed_query_payload = pq_a
            if pq_a.get("query_kind") == "short_map_url":
                warns = pq_a.get("warnings") or [
                    "Shortened map URLs cannot be expanded offline; please paste coordinates, Plus Code, DIGIPIN, or place name."
                ]
                return _error_response(
                    warns[0],
                    status.HTTP_400_BAD_REQUEST,
                    code="SHORT_MAP_URL_UNSUPPORTED",
                )
            if pq_a.get("offset_point"):
                op = pq_a["offset_point"]
                lat = float(op["lat"])
                lon = float(op["lon"])
                anchor_label = f"{op['distance_km']:g} km {op['direction']} of {pq_a.get('near_query') or anchor_q}"
            elif pq_a.get("lat") is not None and pq_a.get("lon") is not None:
                lat = float(pq_a["lat"])
                lon = float(pq_a["lon"])
            else:
                acands = [r for r in (ares.get("results") or []) if r.get("centroid")]
                if not acands:
                    return _error_response(
                        f"Could not resolve spatial anchor {anchor_q!r}.",
                        status.HTTP_404_NOT_FOUND,
                        code="UNKNOWN_LOCATION",
                    )
                lat = float(acands[0]["centroid"]["lat"])
                lon = float(acands[0]["centroid"]["lon"])
                anchor_label = str(acands[0].get("display_title") or acands[0].get("name"))
            if near_anchor and q and near_anchor == anchor_q:
                pass
            elif anchor_q == q:
                q = None
        else:
            from utilities.fuzzy_search import parse_universal_query

            parsed_query_payload = parse_universal_query(
                str(q or ""),
                lat=lat,
                lon=lon,
                radius_km=radius_km,
                types=types,
            ).to_dict()

        results = search_nearby(
            lat,
            lon,
            radius_km=radius_km,
            q=str(q) if q else None,
            types=types,
            limit=limit,
            include_codes=include_codes,
            anchor_label=anchor_label,
        )
        return _v2_ok(
            {
                "parsed_query": parsed_query_payload,
                "center": {"lat": round(lat, 6), "lon": round(lon, 6)},
                "radius_km": radius_km,
                "anchor": anchor_label,
                "returned": len(results),
                "results": results,
            },
            request,
        )
    except Exception as exc:
        print(f"Exception in nearby_v2: {exc}")
        return _error_response(
            "Internal server error while executing nearby search",
            status.HTTP_500_INTERNAL_SERVER_ERROR,
            details=str(exc),
        )
