from drf_yasg import openapi

# ============= COMMON PARAMETERS =============

# Location Parameters
latitude_param = openapi.Parameter(
    "latitude",
    openapi.IN_QUERY,
    description="Latitude coordinate (-90 to 90)",
    type=openapi.TYPE_NUMBER,
    required=True,
)

longitude_param = openapi.Parameter(
    "longitude",
    openapi.IN_QUERY,
    description="Longitude coordinate (-180 to 180)",
    type=openapi.TYPE_NUMBER,
    required=True,
)

# Administrative Parameters
state_param = openapi.Parameter(
    "state",
    openapi.IN_QUERY,
    description="Name of the state (e.g. 'Uttar Pradesh')",
    type=openapi.TYPE_STRING,
    required=True,
)

district_param = openapi.Parameter(
    "district",
    openapi.IN_QUERY,
    description="Name of the district (e.g. 'Jaunpur')",
    type=openapi.TYPE_STRING,
    required=True,
)

tehsil_param = openapi.Parameter(
    "tehsil",
    openapi.IN_QUERY,
    description="Name of the tehsil (e.g. 'Badlapur')",
    type=openapi.TYPE_STRING,
    required=True,
)

# Cache Parameters
regenerate_param = openapi.Parameter(
    "regenerate",
    openapi.IN_QUERY,
    description="Optional: set true/1/yes to bypass cache and regenerate data",
    type=openapi.TYPE_STRING,
    required=False,
)

# MWS / Waterbody Parameters
optional_uid_list_param = openapi.Parameter(
    "uid",
    openapi.IN_QUERY,
    description=(
        "Optional waterbody UID filter: pass a single numeric waterbody UID "
        "(e.g. '1306013'), comma-separated UIDs (e.g. '1306013,1306007'), or "
        "repeated 'uid' params ('uids' is also accepted). Values match "
        "'metadata.UID' / 'wb_id' in this response (or 'swb_uid' in "
        "mws_intersect_swb), not micro-watershed IDs like '12_91477'. "
        "Omit to return all waterbodies in the tehsil."
    ),
    type=openapi.TYPE_STRING,
    required=False,
)

optional_uid_param = openapi.Parameter(
    "uid",
    openapi.IN_QUERY,
    description=(
        "Optional unique waterbody identifier to filter to one feature "
        "(numeric waterbody UID, e.g. '1306013'; matches 'UID' / 'wb_id' in "
        "get_waterbodies_data_by_admin and 'swb_uid' in mws_intersect_swb)."
    ),
    type=openapi.TYPE_STRING,
    required=False,
)

waterbody_layer_param = openapi.Parameter(
    "layer",
    openapi.IN_QUERY,
    description="Geometry layer to return: 'waterbody' (default, waterbody polygons) or 'zoi' (zone-of-influence buffer rings)",
    type=openapi.TYPE_STRING,
    enum=["waterbody", "zoi"],
    required=False,
)

nearest_waterbodies_limit_param = openapi.Parameter(
    "limit",
    openapi.IN_QUERY,
    description="Optional number of closest waterbodies to return (default: 5, max: 50).",
    type=openapi.TYPE_INTEGER,
    required=False,
)

location_code_param = openapi.Parameter(
    "code",
    openapi.IN_QUERY,
    description=(
        "Optional location code alternative to latitude/longitude: full Open Location Code "
        "(Plus Code), short Plus Code + locality, India Post DIGIPIN (levels 1..10), or "
        "CoRE Stack handle ('CS-...')."
    ),
    type=openapi.TYPE_STRING,
    required=False,
)

# File Type Parameters
file_type_param = openapi.Parameter(
    "file_type",
    openapi.IN_QUERY,
    description="Output format - 'json' or 'excel' (default: 'excel')",
    type=openapi.TYPE_STRING,
    required=False,
)

# Authorization Parameters
authorization_param = openapi.Parameter(
    "X-API-Key",
    openapi.IN_HEADER,
    description="API Key in format: <your-api-key>",
    type=openapi.TYPE_STRING,
    required=True,
)

# ============= COMMON RESPONSES =============

# Error Responses
bad_request_response = openapi.Response(description="Bad Request - Invalid parameters")

unauthorized_response = openapi.Response(
    description="Unauthorized - Invalid or missing API key"
)

not_found_response = openapi.Response(description="Not Found - Data not found")

internal_error_response = openapi.Response(description="Internal Server Error")

# Response examples
waterbodies_success_example = {
    "status": "success",
    "error_message": None,
    "location": {
        "state": "RAJASTHAN",
        "district": "bhilwara",
        "tehsil": "mandalgarh",
    },
    "data": [
        {
            "metadata": {
                "UID": "1306013",
                "wb_id": 1306013,
                "mws_uid_list": "12_91477",
                "water_body_name": "NA",
                "area_ored": 0.37,
                "zoi_radius": 377.06,
                "zoi_area": 44.67,
                "total_cropable_area_ever_hydroyear": 31.67,
            },
            "annual": {
                "time": ["2017", "2018", "2019"],
                "area": [0.18, 0.24, 0.3],
                "cropping_intensity": [1.38, 1.52, 1.63],
            },
        }
    ],
}

waterbodies_error_example = {
    "status": "error",
    "error_message": "Merged dataset not available for given area.",
    "error": "Merged dataset not available for given area.",
}

# ============= API SCHEMAS =============

# Admin Details by Lat Lon Schema
waterbodies_by_admin_schema = {
    "method": "get",
    "operation_id": "get_waterbodies_by_admin_and_uid",
    "operation_summary": "List remotely sensed waterbodies",
    "operation_description": """
    Lists remotely sensed surface waterbodies in a tehsil.

    Omit ``uid`` to return every waterbody in the tehsil, or pass one or more
    waterbody IDs (comma-separated or repeated ``uid``) to return only those
    waterbodies.

    **Boundary MWS overlap**
    Because a tehsil includes all overlapping micro-watersheds (``mws_uid_list``),
    waterbodies in boundary MWSes can appear in adjacent tehsils as well.
    De-duplicate by ``UID`` when analyzing across multiple tehsils.

    **Returns**
    A list of matching waterbody records (plus ``missing_uids`` if a subset of
    requested UIDs is not found, or ``404`` if none match). Each record
    includes ``UID`` (numeric waterbody ID, e.g. ``1306013``; matches ``wb_id``
    and ``swb_uid`` in ``mws_intersect_swb``), ``mws_uid_list``,
    ``water_body_name``, surface area (``area_ored`` in hectares), zone of
    influence (``zoi_radius`` in meters, ``zoi_area`` in hectares), and
    annual water availability and ZOI cropping metrics.

    **Related**
    Get waterbody and ZOI geometries · List tehsil datasets
    """,
    "manual_parameters": [
        state_param,
        district_param,
        tehsil_param,
        optional_uid_list_param,
        regenerate_param,
    ],
    "responses": {
        200: openapi.Response(
            description="Success - Waterbody dataset response.",
            examples={"application/json": waterbodies_success_example},
        ),
        400: openapi.Response(
            description="Bad Request - Missing required parameters.",
            examples={
                "application/json": {
                    "status": "error",
                    "error_message": "'state', 'district' and 'tehsil' (or 'block') parameters are required.",
                    "error": "'state', 'district' and 'tehsil' (or 'block') parameters are required.",
                }
            },
        ),
        401: unauthorized_response,
        404: openapi.Response(
            description="Not Found - Waterbody layer not generated or none of the requested UID(s) exist in the requested admin area.",
            examples={
                "application/json": {
                    "status": "error",
                    "error_message": "UID '9999999' not found for state=RAJASTHAN, district=bhilwara, tehsil=mandalgarh.",
                    "error": "UID '9999999' not found for state=RAJASTHAN, district=bhilwara, tehsil=mandalgarh.",
                }
            },
        ),
        500: openapi.Response(
            description="Internal Server Error",
            examples={
                "application/json": {
                    "status": "error",
                    "error_message": "Failed to generate merged dataset.",
                    "error": "Failed to generate merged dataset.",
                    "details": "Upstream source timeout",
                }
            },
        ),
        502: openapi.Response(
            description="Bad Gateway - merged dataset unavailable",
            examples={"application/json": waterbodies_error_example},
        ),
    },
    "tags": ["Waterbody APIs v1"],
}


def v2_waterbodies_schema_from(base_schema, operation_id, path_suffix):
    schema = dict(base_schema)
    schema["operation_id"] = operation_id
    schema["tags"] = ["Waterbody APIs v2"]
    return schema


waterbodies_by_admin_schema_v2 = v2_waterbodies_schema_from(
    waterbodies_by_admin_schema,
    "get_waterbodies_by_admin_and_uid_v2",
    "get_waterbodies_data_by_admin/",
)
waterbodies_by_admin_schema_v2["operation_summary"] = (
    "List remotely sensed waterbodies"
)
waterbodies_by_admin_schema_v2["operation_description"] = """
Lists remotely sensed surface waterbodies in a tehsil.

Omit ``uid`` to return every waterbody in the tehsil, or pass one or more
numeric waterbody UIDs (comma-separated ``uid=1306013,1306007`` or repeated
``uid=`` params; ``uids=`` is also accepted) to return only those waterbodies.
Waterbody UIDs match ``metadata.UID`` / ``wb_id`` in this response (and
``swb_uid`` in ``mws_intersect_swb``), distinct from micro-watershed IDs
(``mws_uid_list``, e.g. ``12_91477``).

**Boundary MWS overlap**
Because a tehsil includes all overlapping micro-watersheds (``mws_uid_list``),
waterbodies in boundary MWSes can appear in adjacent tehsils as well.
De-duplicate by ``UID`` when analyzing across multiple tehsils.

**Returns**
``{status, error_message, request, data, location}`` where ``data`` is a list
of matching waterbody records with field units (plus ``missing_uids`` when a
subset of requested UIDs is not found; returns ``404`` if none match). Each
record includes ``UID``, ``mws_uid_list``, ``water_body_name``, ``area_ored``
(ha), ``zoi_radius`` (m), ``zoi_area`` (ha), and annual water and cropping
metrics.

**Related**
Get waterbody and ZOI geometries · List tehsil datasets
"""

waterbody_geometries_example = {
    "type": "FeatureCollection",
    "features": [
        {
            "type": "Feature",
            "properties": {
                "UID": "1306013",
                "mws_uid_list": "12_91477",
                "area_ored": 0.02,
            },
            "geometry": {
                "type": "Polygon",
                "coordinates": [[[75.1, 25.2], [75.11, 25.2], [75.11, 25.21], [75.1, 25.2]]],
            },
        }
    ],
}

waterbody_geometries_schema = {
    "method": "get",
    "operation_id": "get_waterbody_geometries",
    "operation_summary": "Get waterbody and ZOI geometries",
    "operation_description": """
    Returns GeoJSON polygon geometries for surface waterbodies (``layer=waterbody``,
    default) and their Zone of Influence buffer rings (``layer=zoi``) in a tehsil.
    Optionally pass ``uid`` to return a single feature.

    **Boundary MWS overlap**
    Because a tehsil includes overlapping boundary micro-watersheds
    (``MWS_UID``), waterbodies on tehsil boundaries can appear in adjacent
    tehsils as well; de-duplicate by ``UID`` when analyzing beyond a single
    tehsil.

    **When to use:** Only call this when polygon coordinates are strictly needed
    (e.g. map plotting or QGIS). Do not fetch waterbody geometries to inspect
    waterbody attributes, seasonal water availability, ZOI cropping intensity,
    or MWS links — use ``get_waterbodies_data_by_admin`` (with optional ``uid``)
    or ``get_tehsil_data`` with ``data=mws_intersect_swb`` instead.
    """,
    "manual_parameters": [
        state_param,
        district_param,
        tehsil_param,
        optional_uid_param,
        waterbody_layer_param,
    ],
    "responses": {
        200: openapi.Response(
            description="Success - GeoJSON FeatureCollection of waterbody and ZOI geometries.",
            examples={"application/json": waterbody_geometries_example},
        ),
        400: bad_request_response,
        401: unauthorized_response,
        404: not_found_response,
        500: internal_error_response,
        502: openapi.Response(description="Bad Gateway - Upstream GeoServer/local layer error"),
    },
    "tags": ["Waterbody APIs v1"],
}

waterbody_geometries_schema_v2 = v2_waterbodies_schema_from(
    waterbody_geometries_schema,
    "get_waterbody_geometries_v2",
    "get_waterbody_geometries/",
)
waterbody_geometries_schema_v2["responses"] = {
    **waterbody_geometries_schema["responses"],
    200: openapi.Response(
        description="Success - GeoJSON FeatureCollection wrapped in v2 envelope.",
        examples={
            "application/json": {
                "status": "success",
                "error_message": None,
                "data": waterbody_geometries_example,
            }
        },
    ),
}

nearest_waterbodies_example = {
    "status": "success",
    "error_message": None,
    "data": {
        "location": {
            "State": "RAJASTHAN",
            "District": "BHILWARA",
            "Tehsil": "MANDALGARH",
        },
        "query_point": {
            "latitude": 25.2,
            "longitude": 75.1,
        },
        "waterbodies": [
            {
                "UID": "1306013",
                "MWS_UID": "12_91477",
                "waterbody_name": "Talab",
                "area": 2.56,
                "distance_m": 142.35,
                "distance_km": 0.14,
                "latitude": 25.201245,
                "longitude": 75.100812,
            }
        ],
        "waterbody_units": {
            "UID": "id",
            "MWS_UID": "id",
            "waterbody_name": "name",
            "area": "ha",
            "distance_m": "m",
            "distance_km": "km",
            "latitude": "degrees",
            "longitude": "degrees",
        },
    },
}

waterbodies_by_latlon_schema_v2 = {
    "method": "get",
    "operation_id": "get_waterbodies_by_latlon_v2",
    "operation_summary": "Retrieve nearest waterbodies",
    "operation_description": """
Returns the closest remotely sensed surface waterbodies (default: 5) and their
distances for a given latitude and longitude.

Resolves the containing tehsil from ``latitude`` and ``longitude``, then ranks
waterbodies by geodesic distance from the query point to the nearest edge of
each waterbody polygon (``0`` if the point lies inside a waterbody).

Pass the returned ``UID`` value(s) to ``get_waterbodies_data_by_admin``
(``uid=...``) if you need full ZOI and annual cropping metrics.

**Returns**
``{status, error_message, request, data}`` with ``location``, ``query_point``,
``waterbodies`` (ordered nearest-first with ``distance_m`` and ``distance_km``),
and ``waterbody_units``.

**Related**
List remotely sensed waterbodies · Get waterbody and ZOI geometries · Retrieve admin details
""",
    "manual_parameters": [
        latitude_param,
        longitude_param,
        location_code_param,
        nearest_waterbodies_limit_param,
        authorization_param,
    ],
    "responses": {
        200: openapi.Response(
            description="Success - Nearest waterbodies and distances in v2 envelope.",
            examples={"application/json": nearest_waterbodies_example},
        ),
        400: openapi.Response(
            description="Bad Request - Missing or invalid latitude, longitude, or limit.",
            examples={
                "application/json": {
                    "status": "error",
                    "error_message": "Both 'latitude' and 'longitude' parameters are required.",
                    "error": "Both 'latitude' and 'longitude' parameters are required.",
                }
            },
        ),
        401: unauthorized_response,
        404: openapi.Response(
            description="Not Found - Coordinates outside SOI boundary or waterbody layer not generated.",
            examples={
                "application/json": {
                    "status": "error",
                    "error_message": "Latitude and longitude is not in SOI boundary.",
                    "error": "Latitude and longitude is not in SOI boundary.",
                }
            },
        ),
        500: internal_error_response,
        502: openapi.Response(
            description="Bad Gateway - Upstream GeoServer/local layer error"
        ),
    },
    "tags": ["Waterbody APIs v2"],
}

BATCH_WATERBODIES_REQUEST_SCHEMA = openapi.Schema(
    type=openapi.TYPE_OBJECT,
    required=["points"],
    properties={
        "points": openapi.Schema(
            type=openapi.TYPE_ARRAY,
            description=(
                "List of 1 to 500 coordinate objects with ``latitude`` & ``longitude`` "
                "(or ``lat`` & ``lon``) and optional caller ``id``."
            ),
            items=openapi.Schema(
                type=openapi.TYPE_OBJECT,
                required=["latitude", "longitude"],
                properties={
                    "id": openapi.Schema(type=openapi.TYPE_STRING),
                    "latitude": openapi.Schema(type=openapi.TYPE_NUMBER, format=openapi.FORMAT_DOUBLE),
                    "longitude": openapi.Schema(type=openapi.TYPE_NUMBER, format=openapi.FORMAT_DOUBLE),
                },
            ),
        ),
        "limit": openapi.Schema(
            type=openapi.TYPE_INTEGER,
            description="Closest waterbodies per point (1 to 50, default 5).",
            default=5,
        ),
    },
)

batch_waterbodies_by_latlon_schema_v2 = {
    "method": "post",
    "operation_id": "batch_get_waterbodies_by_latlon_v2",
    "operation_summary": "Batch retrieve nearest waterbodies (up to 500 points)",
    "operation_description": """
Resolves up to **500** ``(latitude, longitude)`` coordinates in one ``POST``
request to their closest remotely sensed surface waterbodies and WGS84 geodesic
distances.

Groups points by tehsil and loads each tehsil's waterbody polygon layer **once**
into an LRU-cached ``STRtree``, returning ordered per-point results with partial
error isolation.

**Request body**
- ``points`` (required): 1 to 500 objects with ``latitude`` & ``longitude`` (optional ``id``).
- ``limit`` (optional): 1 to 50 closest waterbodies per point (default 5).
""",
    "request_body": BATCH_WATERBODIES_REQUEST_SCHEMA,
    "manual_parameters": [authorization_param],
    "responses": {
        200: openapi.Response(
            description="Success - Ordered batch nearest-waterbody results in v2 envelope."
        ),
        400: openapi.Response(
            description="Bad Request - Missing/empty points, > 500 points, or invalid limit."
        ),
        401: unauthorized_response,
        500: internal_error_response,
    },
    "tags": ["Waterbody APIs v2"],
}
