import copy

from drf_yasg import openapi

from .dataset_filters import COVERAGE_DATASET_KEYS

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

# MWS Parameters
mws_id_param = openapi.Parameter(
    "mws_id",
    openapi.IN_QUERY,
    description="Unique MWS identifier (e.g. '12_234647')",
    type=openapi.TYPE_STRING,
    required=True,
)

mws_id_optional_param = openapi.Parameter(
    "mws_id",
    openapi.IN_QUERY,
    description="Unique MWS identifier (e.g. '12_234647'). Optional; if omitted returns all MWS geometries in the tehsil.",
    type=openapi.TYPE_STRING,
    required=False,
)

village_id_param = openapi.Parameter(
    "village_id",
    openapi.IN_QUERY,
    description="Village identifier (vill_ID). Optional; if omitted returns all villages in the tehsil layer.",
    type=openapi.TYPE_STRING,
    required=False,
)

tehsil_data_filter_param = openapi.Parameter(
    "data",
    openapi.IN_QUERY,
    description=(
        "Optional v2 sheet filter. Omit or pass ``all`` for every available sheet. "
        "Pass one or more canonical sheet keys (or aliases such as ``drought`` or ``ndvi_shrub``): "
        "``data=croppingdrought_kharif,stream_order`` or ``data=croppingdrought_kharif&data=stream_order``. "
        "Use ``list_tehsils`` to discover valid and available dataset keys for a tehsil."
    ),
    type=openapi.TYPE_STRING,
    required=False,
)

mws_data_fields_param = openapi.Parameter(
    "fields",
    openapi.IN_QUERY,
    description=(
        "Optional comma-separated metric filter (e.g. `fields=et,precipitation`). "
        "Valid fields: `et`, `runoff`, `precipitation`. `mws_id` and `time` are always returned."
    ),
    type=openapi.TYPE_STRING,
    required=False,
)

kyl_fields_param = openapi.Parameter(
    "fields",
    openapi.IN_QUERY,
    description=(
        "Optional comma-separated indicator filter (e.g. `fields=area,drought_category`). "
        "Returns only the requested fields plus the MWS identifier (`uid`/`mws_id`)."
    ),
    type=openapi.TYPE_STRING,
    required=False,
)

active_locations_state_filter_param = openapi.Parameter(
    "state",
    openapi.IN_QUERY,
    description="Optional state name filter (e.g. 'Rajasthan').",
    type=openapi.TYPE_STRING,
    required=False,
)

active_locations_district_filter_param = openapi.Parameter(
    "district",
    openapi.IN_QUERY,
    description="Optional district name filter (e.g. 'Bhilwara').",
    type=openapi.TYPE_STRING,
    required=False,
)

active_locations_tehsil_filter_param = openapi.Parameter(
    "tehsil",
    openapi.IN_QUERY,
    description="Optional tehsil / block name filter (e.g. 'Mandalgarh'). Alias: `block`.",
    type=openapi.TYPE_STRING,
    required=False,
)

active_locations_block_filter_param = openapi.Parameter(
    "block",
    openapi.IN_QUERY,
    description="Optional block name filter. Same as `tehsil`.",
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

jwt_authorization_param = openapi.Parameter(
    "Authorization",
    openapi.IN_HEADER,
    description="JWT from POST /api/v1/auth/login/. Format: Bearer <access>",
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

# ============= COMMON EXAMPLES =============
def success_example(data):
    return {"status": "success", "error_message": None, "data": data}


def error_example(message, details=None):
    payload = {"status": "error", "error_message": message, "error": message}
    if details is not None:
        payload["details"] = details
    return payload


def v1_error_example(message):
    return {"error": message}


def _set_json_example(schema, status_code, payload, description=None):
    existing = (schema.get("responses") or {}).get(status_code)
    desc = description
    if desc is None and existing is not None:
        desc = getattr(existing, "description", None) or "Response"
    schema.setdefault("responses", {})[status_code] = openapi.Response(
        description=desc,
        examples={"application/json": payload},
    )


ADMIN_V1_EXAMPLE = {
    "State": "UTTAR PRADESH",
    "District": "JAUNPUR",
    "Tehsil": "BADLAPUR",
}
ADMIN_V2_EXAMPLE = {
    "admin_details": dict(ADMIN_V1_EXAMPLE),
    "admin_field_hints": {
        "State": "state_name",
        "District": "district_name",
        "Tehsil": "tehsil_or_block_name",
    },
}
MWS_LATLON_V1_EXAMPLE = {
    "State": "UTTAR PRADESH",
    "District": "JAUNPUR",
    "Tehsil": "BADLAPUR",
    "mws_id": "12_234647",
    "uid": "12_234647",
}
MWS_LATLON_V2_EXAMPLE = {
    "mws_details": {
        "uid": "12_234647",
        "State": "UTTAR PRADESH",
        "District": "JAUNPUR",
        "Tehsil": "BADLAPUR",
    },
    "mws_field_hints": {
        "uid": "mws_identifier",
        "State": "state_name",
        "District": "district_name",
        "Tehsil": "tehsil_or_block_name",
    },
}
TEHSIL_V1_EXAMPLE = {
    "aquifer_vector": [
        {
            "uid": "12_207597",
            "area_in_ha": 2336.11,
            "aquifer_class": "Alluvium",
        }
    ],
    "Soge_vector": ["..............."],
}
TEHSIL_V2_EXAMPLE = {
    "tehsil_data": {
        "aquifer_vector": [
            {
                "uid": "12_207597",
                "area_in_ha": 2336.11,
                "aquifer_class": "Alluvium",
            }
        ]
    },
    "tehsil_units": {
        "aquifer_vector": {"area_in_ha": "ha"},
    },
}
KYL_V1_EXAMPLE = [
    {
        "mws_id": "12_234647",
        "terraincluster_id": 1,
        "avg_precipitation": 764.45,
        "total_nrega_assets": 550,
    }
]
KYL_V2_EXAMPLE = {
    "indicators": {
        "mws_id": "12_234647",
        "terraincluster_id": 1,
        "avg_precipitation": 764.45,
        "aquifer_class": 0,
        "total_nrega_assets": 550,
    },
    "indicator_units": {
        "mws_id": "id",
        "terraincluster_id": "id",
        "avg_precipitation": "mm",
        "aquifer_class": "class",
        "total_nrega_assets": "count",
    },
    "indicator_legends": {
        "aquifer_class": {"0": "Hard Rock", "1": "Alluvial"},
    },
}
LAYER_V1_EXAMPLE = [
    {
        "layer_name": "SOGE",
        "dataset_name": "SOGE",
        "layer_type": "vector",
        "layer_url": "https://geoserver.core-stack.org/geoserver/wfs?...",
        "layer_version": "1.0",
        "style_url": "",
        "gee_asset_path": "projects/ee-.../asset",
    }
]
LAYER_V2_EXAMPLE = {
    "layers": LAYER_V1_EXAMPLE,
    "layer_field_units": {
        "layer_name": "name",
        "dataset_name": "name",
        "layer_type": "vector|raster|point|custom",
        "layer_url": "geoserver_wfs_or_wcs_url",
        "layer_version": "version_label",
        "style_url": "style_url_or_empty",
        "gee_asset_path": "earth_engine_asset_id_or_null",
    },
}
REPORT_V1_EXAMPLE = {
    "Mws_report_url": "http://127.0.0.1:8000/api/v1/generate_mws_report/?state=uttar_pradesh&district=bara_banki&block=fatehpur&uid=12_208104"
}
REPORT_V2_EXAMPLE = {
    "report": dict(REPORT_V1_EXAMPLE),
    "report_field_hints": {"Mws_report_url": "mws_pdf_or_html_report_url"},
}
ACTIVE_LOCATIONS_V1_EXAMPLE = [
    {
        "label": "Rajasthan",
        "value": "1251",
        "state_id": "8",
        "district": [
            {
                "label": "Bhilwara",
                "district_id": "123",
                "blocks": [{"label": "Mandalgarh", "value": 1}],
            }
        ],
    }
]
ACTIVE_LOCATIONS_V2_EXAMPLE = {
    "locations": ACTIVE_LOCATIONS_V1_EXAMPLE,
    "location_field_hints": {
        "label": "display_name",
        "value": "ordinal_code_in_ui_list",
        "state_id": "state_identifier",
        "district_id": "district_identifier",
        "block_id": "block_tehsil_identifier",
        "district": "districts_under_state",
        "blocks": "blocks_tehsils_under_district",
    },
}
MWS_FC_EXAMPLE = {
    "type": "FeatureCollection",
    "features": [
        {
            "type": "Feature",
            "properties": {"uid": "12_208104"},
            "geometry": {
                "type": "Polygon",
                "coordinates": [
                    [
                        [75.02716659, 25.2401886],
                        [75.0868641493802, 25.20231618101583],
                        [75.091234567, 25.251234567],
                        [75.02716659, 25.2401886],
                    ]
                ],
            },
        }
    ],
}
VILLAGE_FC_EXAMPLE = {
    "type": "FeatureCollection",
    "features": [
        {
            "type": "Feature",
            "id": "jamui_jamui.1",
            "geometry": {
                "type": "MultiPolygon",
                "coordinates": [
                    [
                        [
                            [86.11306, 24.75025],
                            [86.11629, 24.74811],
                            [86.12035, 24.74641],
                            [86.11306, 24.75025],
                        ]
                    ]
                ],
            },
            "properties": {"vill_ID": 258411, "vill_name": "Example Village"},
        }
    ],
}


def v2_schema_from(base_schema, operation_id, path_suffix):
    schema = dict(base_schema)
    schema["operation_id"] = operation_id
    schema["tags"] = ["Dataset APIs v2"]
    if "responses" in schema:
        schema["responses"] = copy.deepcopy(schema["responses"])
    if "manual_parameters" in schema:
        schema["manual_parameters"] = list(schema["manual_parameters"])
    return schema


# ============= AUTH SCHEMAS =============

LOGIN_V1_EXAMPLE = {
    "access": "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9...",
    "refresh": "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9...",
    "user": {
        "id": 12,
        "username": "partner",
        "email": "partner@example.org",
    },
}

GENERATE_API_KEY_V1_EXAMPLE = {
    "action": "generate",
    "success": True,
    "message": "API key generated successfully",
    "data": {
        "api_key": "knog3H.OZ7LCmWNjLWK6HcaxUEM1tP2",
        "is_active": True,
        "expires_at": "2034-01-15T10:30:00Z",
        "created_at": "2026-01-15T10:30:00Z",
    },
}

login_schema = {
    "operation_id": "auth_login",
    "operation_summary": "Create a session",
    "operation_description": """
    Creates a session and returns a JWT.

    Send ``username`` and ``password``. Use ``access`` as
    ``Authorization: Bearer <access>`` on Create an API key.

    **Returns**
    ``access``, ``refresh``, and the signed-in ``user``. Tokens expire;
    call this again for a new pair.

    **Related**
    Create an API key
    """,
    "request_body": openapi.Schema(
        type=openapi.TYPE_OBJECT,
        required=["username", "password"],
        properties={
            "username": openapi.Schema(
                type=openapi.TYPE_STRING,
                description="Core Stack account username",
                example="partner",
            ),
            "password": openapi.Schema(
                type=openapi.TYPE_STRING,
                description="Account password",
                example="your-password",
            ),
        },
    ),
    "responses": {
        200: openapi.Response(
            description="Success - JWT access and refresh tokens.",
            examples={"application/json": LOGIN_V1_EXAMPLE},
        ),
        401: openapi.Response(
            description="Unauthorized - invalid username or password.",
            examples={
                "application/json": {
                    "detail": "No active account found with the given credentials"
                }
            },
        ),
    },
    "tags": ["Auth APIs"],
    "security": [],
}

generate_api_key_schema = {
    "method": "post",
    "operation_id": "generate_api_key",
    "operation_summary": "Create an API key",
    "operation_description": """
    Creates an ``X-API-Key`` for Dataset and Waterbody requests.

    Authenticate with ``Authorization: Bearer <access>`` from Create a
    session. An empty body, or ``name`` and ``expiry_days``, creates a
    key (default expiry 3000 days). Optional ``action=deactivate`` with
    ``user_id`` and ``api_key`` turns a key off.

    **Returns**
    ``data.api_key``. Send it as ``X-API-Key`` on every public request.

    **Related**
    Create a session · List app-enabled locations
    """,
    "manual_parameters": [jwt_authorization_param],
    "request_body": openapi.Schema(
        type=openapi.TYPE_OBJECT,
        properties={
            "name": openapi.Schema(
                type=openapi.TYPE_STRING,
                description="Optional label for the key",
                example="Partner integration key",
            ),
            "expiry_days": openapi.Schema(
                type=openapi.TYPE_INTEGER,
                description="Days until the key expires. Default 3000.",
                example=3000,
            ),
            "action": openapi.Schema(
                type=openapi.TYPE_STRING,
                description="``generate`` (default) or ``deactivate``",
                example="generate",
            ),
            "user_id": openapi.Schema(
                type=openapi.TYPE_INTEGER,
                description="Required only when action is deactivate",
            ),
            "api_key": openapi.Schema(
                type=openapi.TYPE_STRING,
                description="Required only when action is deactivate",
            ),
        },
    ),
    "responses": {
        201: openapi.Response(
            description="Created - new API key. Copy data.api_key into X-API-Key.",
            examples={"application/json": GENERATE_API_KEY_V1_EXAMPLE},
        ),
        400: openapi.Response(
            description="Bad Request - invalid action or expiry_days.",
            examples={
                "application/json": {
                    "success": False,
                    "error": "Invalid expiry_days value",
                }
            },
        ),
        401: openapi.Response(
            description="Unauthorized - missing or invalid JWT.",
            examples={
                "application/json": {
                    "error": "Authentication failed",
                    "details": "JWT token required in Authorization header",
                }
            },
        ),
    },
    "tags": ["Auth APIs"],
}

# ============= API SCHEMAS =============

# Admin Details by Lat Lon Schema
admin_by_latlon_schema = {
    "method": "get",
    "operation_id": "get_admin_details_by_latlon",
    "operation_summary": "Retrieve admin details",
    "operation_description": """
    Retrieves the ``State``, ``District``, and ``Tehsil`` for a given latitude and longitude.

    Use these exact strings on every other dataset route. CoRE Stack has
    generated datasets across Pan-India tehsils — a tehsil does not need to
    appear in List app-enabled locations before querying dataset endpoints.
    If data for a specific tehsil is missing, request it with the
    [Geospatial Data Request Form](https://docs.google.com/forms/d/e/1FAIpQLSesYshZg_HmNc0FgF-JSBye-AeN6mdyrhF2cjGmqLYeD7WgZA/viewform).

    **Returns**
    A raw admin object. Points outside the SOI boundary return ``{"error": "..."}``.

    **Related**
    List app-enabled locations · Retrieve a micro-watershed ID
    """,
    "manual_parameters": [latitude_param, longitude_param, authorization_param],
    "responses": {
        200: openapi.Response(
            description="Success - It will return JSON data having admin details.",
            examples={"application/json": ADMIN_V1_EXAMPLE},
        ),
        400: openapi.Response(
            description="Bad Request - Invalid latitude/longitude input.",
            examples={
                "application/json": v1_error_example(
                    "Both 'latitude' and 'longitude' parameters are required."
                )
            },
        ),
        401: unauthorized_response,
        404: openapi.Response(
            description="Not Found - Latitude and longitude is not in SOI boundary.",
            examples={
                "application/json": v1_error_example(
                    "Latitude and longitude is not in SOI boundary."
                )
            },
        ),
        500: internal_error_response,
    },
    "tags": ["Dataset APIs v1"],
}

# MWS ID by Lat Lon Schema
mws_by_latlon_schema = {
    "method": "get",
    "operation_id": "get_mwsid_by_latlon",
    "operation_summary": "Retrieve a micro-watershed ID",
    "operation_description": """
    Retrieves the micro-watershed that contains a given latitude and longitude.

    ``uid`` (also ``mws_id``) is the join key for time series, KYL, reports,
    and geometries.

    **Returns**
    A raw object with ``mws_id``, ``uid``, and admin names.

    **Related**
    Retrieve admin details · Retrieve MWS time series
    """,
    "manual_parameters": [latitude_param, longitude_param, authorization_param],
    "responses": {
        200: openapi.Response(
            description="Success - It will return JSON data having admin detail with mws_id.",
            examples={"application/json": MWS_LATLON_V1_EXAMPLE},
        ),
        400: bad_request_response,
        401: unauthorized_response,
        404: not_found_response,
        500: internal_error_response,
    },
    "tags": ["Dataset APIs v1"],
}

# MWS Data Schema
get_mws_data_schema = {
    "method": "get",
    "operation_id": "get_mws_data",
    "operation_summary": "Retrieve MWS time series",
    "operation_description": """
    Retrieves hydrology time series for one micro-watershed: ET, runoff,
    precipitation, and NDVI.

    Requires ``state``, ``district``, ``tehsil``, and ``mws_id``.

    **Returns**
    ``mws_id`` and a ``time_series`` row list. Missing IDs return ``{"error": "..."}``.

    **Related**
    Retrieve a micro-watershed ID · List tehsil datasets
    """,
    "manual_parameters": [
        state_param,
        district_param,
        tehsil_param,
        mws_id_param,
        authorization_param,
    ],
    "responses": {
        200: openapi.Response(
            description="Success - Returns MWS time series data",
            examples={
                "application/json": {
                    "mws_id": "12_208104",
                    "time_series": [],
                }
            },
        ),
        400: openapi.Response(
            description="Bad Request - Missing required parameters or invalid format",
            examples={
                "application/json": {
                    "error": "'state', 'district', 'tehsil', and 'mws_id' parameters are required."
                }
            },
        ),
        401: openapi.Response(description="Unauthorized - Invalid or missing API key"),
        404: openapi.Response(
            description="Not Found - MWS ID not found",
            examples={
                "application/json": {"error": "Data not found for the given mws_id"}
            },
        ),
        500: openapi.Response(
            description="Internal Server Error",
            examples={
                "application/json": {
                    "Exception": "Error message details",
                }
            },
        ),
    },
    "tags": ["Dataset APIs v1"],
}


get_mws_data_v2_schema = {
    "method": "get",
    "operation_id": "get_mws_data_v2",
    "operation_summary": "Retrieve MWS time series",
    "operation_description": """
    Retrieves hydrology time series for one micro-watershed: evapotranspiration
    (ET), runoff, and precipitation.

    Requires ``state``, ``district``, ``tehsil``, and ``mws_id`` (for example,
    from Retrieve admin details and Retrieve a micro-watershed ID).

    **Returns**
    ``{status, error_message, data}``. ``data.fortnight`` is aligned ~15-day
    arrays (``time``, ``et``, ``runoff``, ``precipitation``).
    ``data.fortnight_units`` names the units (``mm``, ``iso8601``). This is
    not the v1 ``time_series`` row list.

    **Related**
    Retrieve admin details · Retrieve a micro-watershed ID
    """,
    "manual_parameters": [
        state_param,
        district_param,
        tehsil_param,
        mws_id_param,
        mws_data_fields_param,
        authorization_param,
    ],
    "responses": {
        200: openapi.Response(
            description="Success - fortnight-aligned MWS time series in v2 envelope",
            examples={
                "application/json": success_example(
                    {
                        "metadata": {"mws_id": "12_208104"},
                        "fortnight": {
                            "time": ["2024-01-01", "2024-01-15"],
                            "et": [2.5, 3.1],
                            "runoff": [1.3, 0.8],
                            "precipitation": [10.2, 5.4],
                        },
                        "fortnight_units": {
                            "time": "iso8601",
                            "time_step": "14_days",
                            "et": "mm",
                            "runoff": "mm",
                            "precipitation": "mm",
                        },
                    }
                )
            },
        ),
        400: openapi.Response(
            description="Bad Request - Missing required parameters or invalid format",
            examples={
                "application/json": error_example(
                    "'state', 'district', 'tehsil', and 'mws_id' parameters are required."
                )
            },
        ),
        401: openapi.Response(description="Unauthorized - Invalid or missing API key"),
        404: openapi.Response(
            description="Not Found - MWS ID not found",
            examples={
                "application/json": error_example("Data not found for the given mws_id")
            },
        ),
        500: openapi.Response(
            description="Internal Server Error",
            examples={
                "application/json": error_example(
                    "Internal server error while fetching MWS data",
                    details="Error message details",
                )
            },
        ),
    },
    "tags": ["Dataset APIs v2"],
}


# Tehsil Data Schema
tehsil_data_schema = {
    "method": "get",
    "operation_id": "get_tehsil_data",
    "operation_summary": "List tehsil datasets",
    "operation_description": """
    Lists every analytical sheet for a tehsil: drought, hydrology, LULC,
    NREGA, and others.

    Requires ``state``, ``district``, and ``tehsil``. Datasets are available
    across Pan-India tehsils where pre-generated (not restricted to locations
    in List app-enabled locations).

    **Boundary MWS overlap**
    A tehsil includes all overlapping micro-watersheds (MWSes), so MWSes on the
    boundary appear in adjacent tehsils as well. If you are doing an analysis
    beyond a single tehsil, de-duplicate overlapping MWSes using their unique
    ID (``uid`` / ``mws_id``).

    **Returns**
    A raw object keyed by sheet name, one row per MWS. v1 has no ``data=`` filter.

    **Related**
    Retrieve admin details · Retrieve KYL indicators
    """,
    "manual_parameters": [
        state_param,
        district_param,
        tehsil_param,
        authorization_param,
    ],
    "responses": {
        200: openapi.Response(
            description="Success - It will return JSON data for the tehsil.",
            examples={"application/json": TEHSIL_V1_EXAMPLE},
        ),
        400: openapi.Response(
            description="Bad Request - 'state', 'district', and 'tehsil' are required. OR State/District/Tehsil contains invalid characters"
        ),
        401: openapi.Response(description="Unauthorized - Invalid or missing API key"),
        404: openapi.Response(
            description="Not Found - Data not found for this state, district, tehsil."
        ),
        500: openapi.Response(description="Internal Server Error"),
    },
    "tags": ["Dataset APIs v1"],
}


# KYL Indicators Schema
kyl_indicators_schema = {
    "method": "get",  # ✅ Changed = to :
    "operation_id": "get_mws_kyl_indicators",
    "operation_summary": "Retrieve KYL indicators",
    "operation_description": """
    Retrieves a single-row KYL snapshot for one micro-watershed.

    Use this for terrain class, average rainfall, and asset counts. This is
    not a time series.

    **Returns**
    The raw indicator object for ``mws_id``.

    **Related**
    Retrieve MWS time series · List tehsil datasets
    """,
    "manual_parameters": [
        state_param,
        district_param,
        tehsil_param,
        mws_id_param,
        authorization_param,
    ],
    "responses": {
        200: openapi.Response(
            description="Success - It will return JSON data of the KYL Indicator for the mws_id.",
            examples={"application/json": KYL_V1_EXAMPLE},
        ),
        400: openapi.Response(
            description="Bad Request - 'state', 'district', 'tehsil', and 'mws_id' parameters are required. OR State/District/Tehsil contains invalid characters OR MWS id can only contain numbers and underscores"
        ),
        401: openapi.Response(description="Unauthorized - Invalid or missing API key"),
        404: openapi.Response(
            description="Not Found - Data not found for this state, district, tehsil. OR Not Found - Data not found for the given mws_id."
        ),
        500: openapi.Response(description="Internal Server Error"),
    },
    "tags": ["Dataset APIs v1"],
}

# Generated Layer URLs Schema
generated_layer_urls_schema = {
    "method": "get",
    "operation_id": "get_generated_layer_urls",
    "operation_summary": "List generated layers",
    "operation_description": """
    Lists every generated dataset layer for a tehsil.

    Each record includes a GeoServer ``layer_url`` (WFS for vectors, WCS for
    rasters). Open that URL in QGIS or any WFS/WCS client.

    **Returns**
    Raw layer records. Missing locations return ``{"error": "..."}``.

    **Related**
    List app-enabled locations · List MWS geometries
    """,
    "manual_parameters": [
        state_param,
        district_param,
        tehsil_param,
        authorization_param,
    ],
    "responses": {
        200: openapi.Response(
            description="Success - It will return JSON data for the generated layers.",
            examples={"application/json": LAYER_V1_EXAMPLE},
        ),
        400: openapi.Response(
            description="Bad Request - 'state', 'district', and 'tehsil' parameters are required. OR State/District/Tehsil contains invalid characters"
        ),
        401: openapi.Response(description="Unauthorized - Invalid or missing API key"),
        404: openapi.Response(
            description="Not Found - Data not found for this state, district, tehsil."
        ),
        500: openapi.Response(description="Internal Server Error"),
    },
    "tags": ["Dataset APIs v1"],
}


# MWS Report URLs Schema
mws_report_urls_schema = {
    "method": "get",  # ✅ Changed = to :
    "operation_id": "get_mws_report",
    "operation_summary": "Retrieve an MWS report",
    "operation_description": """
    Retrieves the URL for a formatted micro-watershed PDF/HTML report intended
    for domain experts and planners (for visual review, sharing, or printing).

    Requires ``state``, ``district``, ``tehsil``, and ``mws_id``. The stats
    file and MWS layer must already exist.

    **When to use:** Only use this endpoint when you need the human-readable
    expert report URL. Do not use it to extract data or run analyses — for
    actual data, use the tabular APIs (``get_mws_kyl_indicators``,
    ``get_mws_data``, ``get_tehsil_data``).

    **Returns**
    A raw object with ``Mws_report_url``.

    **Related**
    Retrieve a micro-watershed ID · Retrieve KYL indicators · List tehsil datasets
    """,
    "manual_parameters": [
        state_param,
        district_param,
        tehsil_param,
        mws_id_param,
        authorization_param,
    ],
    "responses": {
        200: openapi.Response(
            description="Success - It will return JSON having mws report url.",
            examples={"application/json": REPORT_V1_EXAMPLE},
        ),
        400: openapi.Response(
            description="Bad Request - 'state', 'district', 'tehsil', and 'mws_id' parameters are required. OR State/District/Tehsil contains invalid characters OR MWS id can only contain numbers and underscores"
        ),
        401: openapi.Response(description="Unauthorized - Invalid or missing API key"),
        404: openapi.Response(
            description="Not Found - Data not found for the given mws_id OR Data not found for this state, district, tehsil. OR Mws Layer not found for the given location."
        ),
        500: openapi.Response(description="Internal Server Error"),
    },
    "tags": ["Dataset APIs v1"],
}


# MWS Geometry Schema
mws_geometries_schema = {
    "method": "get",
    "operation_id": "get_mws_geometries",
    "operation_summary": "List MWS geometries",
    "operation_description": """
    Lists micro-watershed polygons for a tehsil.

    Omit ``mws_id`` for every MWS; pass ``mws_id`` for one feature.

    **Returns**
    A GeoJSON FeatureCollection (or a single-feature payload). Vertices are
    the actual GeoServer coordinates. Save the collection to open it in QGIS.

    **Related**
    Retrieve a micro-watershed ID · List village geometries
    """,
    "manual_parameters": [
        state_param,
        district_param,
        tehsil_param,
        mws_id_optional_param,
        authorization_param,
    ],
    "responses": {
        200: openapi.Response(
            description="Success - One MWS geometry, or all tehsil geometries when mws_id is omitted.",
            examples={
                "application/json": success_example(
                    {
                        "type": "FeatureCollection",
                        "features": [
                            {
                                "type": "Feature",
                                "properties": {"uid": "12_208104"},
                                "geometry": {
                                    "type": "Polygon",
                                    "coordinates": [
                                        [
                                            [75.02716659, 25.2401886],
                                            [75.0868641493802, 25.20231618101583],
                                            [75.091234567, 25.251234567],
                                            [75.02716659, 25.2401886],
                                        ]
                                    ],
                                },
                            }
                        ],
                    }
                )
            },
        ),
        400: openapi.Response(
            description="Bad Request - 'state', 'district', and 'tehsil' are required. Invalid mws_id format if provided."
        ),
        401: openapi.Response(description="Unauthorized - Invalid or missing API key"),
        404: openapi.Response(
            description="Not Found - MWS layer or mws_id not found for this location"
        ),
        500: openapi.Response(description="Internal Server Error"),
    },
    "tags": ["Dataset APIs v1"],
}


village_geometries_schema = {
    "method": "get",
    "operation_id": "get_village_geometries",
    "operation_summary": "List village geometries",
    "operation_description": """
    Lists village / panchayat polygons for a tehsil.

    Optional ``village_id`` keeps a single feature.

    **Returns**
    A GeoJSON FeatureCollection. Rings are the actual GeoServer vertices.
    Save the collection to open it in QGIS.

    **Related**
    List MWS geometries · List app-enabled locations
    """,
    "manual_parameters": [
        state_param,
        district_param,
        tehsil_param,
        village_id_param,
        authorization_param,
    ],
    "responses": {
        200: openapi.Response(
            description="Success - Returns a GeoJSON FeatureCollection of village polygons",
            examples={
                "application/json": success_example(
                    {
                        "type": "FeatureCollection",
                        "features": [
                            {
                                "type": "Feature",
                                "id": "jamui_jamui.1",
                                "geometry": {
                                    "type": "MultiPolygon",
                                    "coordinates": [
                                        [
                                            [
                                                [86.11306, 24.75025],
                                                [86.11629, 24.74811],
                                                [86.12035, 24.74641],
                                                [86.11306, 24.75025],
                                            ]
                                        ]
                                    ],
                                },
                                "properties": {
                                    "vill_ID": 258411,
                                    "vill_name": "Example Village",
                                },
                            }
                        ],
                    }
                )
            },
        ),
        400: openapi.Response(description="Bad Request - invalid input or layer schema issue"),
        401: openapi.Response(description="Unauthorized - Invalid or missing API key"),
        404: openapi.Response(description="Not Found - layer or village not found"),
        500: openapi.Response(description="Internal Server Error"),
    },
    "tags": ["Dataset APIs v1"],
}


### Get app-enabled locations (legacy path: get_active_locations)
generate_active_locations_schema = {
    "method": "get",
    "operation_id": "generate_active_locations",
    "operation_summary": "List app-enabled locations",
    "operation_description": """
    Lists app-enabled tehsils where data is enabled on the CoRE Stack app /
    Know Your Landscape (KYL) interface.

    **Not a dataset coverage list:** CoRE Stack also has generated datasets
    for Pan-India tehsils beyond the locations listed here. Do not treat this
    endpoint as a coverage list or restrict other dataset queries to the
    locations returned here.

    Use Retrieve admin details (by lat/lon) or SOI state, district, and tehsil
    names to query any Pan-India tehsil directly. To request a location to be
    enabled on the app, submit the
    [Geospatial Data Request Form](https://docs.google.com/forms/d/e/1FAIpQLSesYshZg_HmNc0FgF-JSBye-AeN6mdyrhF2cjGmqLYeD7WgZA/viewform).

    **Returns**
    A raw state → district → tehsil tree of app-enabled locations. v1 has no place filter.

    **Related**
    Retrieve admin details · List tehsil datasets
    """,
    "manual_parameters": [
        authorization_param,
    ],
    "responses": {
        200: openapi.Response(
            description="Success - Returns app-enabled locations data (not a dataset coverage list)",
            examples={"application/json": ACTIVE_LOCATIONS_V1_EXAMPLE},
        ),
        401: openapi.Response(description="Unauthorized - Invalid or missing API key"),
        500: openapi.Response(
            description="Internal Server Error",
            examples={
                "application/json": {"Exception": "Error message details"}
            },
        ),
    },
    "tags": ["Dataset APIs v1"],
}


### Get MWS Geometry
### Get MWS Geometry
get_mws_geometries_schema = {
    "method": "get",
    "operation_id": "get_mws_geometries",
    "operation_summary": "List MWS geometries",
    "operation_description": """
    Lists every micro-watershed boundary in a tehsil.

    Each feature has ``properties.uid`` and a Polygon or MultiPolygon ring.
    A tehsil includes all overlapping MWSes, so boundary MWSes appear in
    adjacent tehsils as well; de-duplicate by ``uid`` when analysing beyond a
    single tehsil.

    **Returns**
    A GeoJSON FeatureCollection at the top level. Save the file and open it
    in QGIS. Vertices are the actual GeoServer coordinates.

    **Related**
    Retrieve a micro-watershed ID · List village geometries
    """,
    "manual_parameters": [
        state_param,
        district_param,
        tehsil_param,
        authorization_param,
    ],
    "responses": {
        200: openapi.Response(
            description="Success - Returns GeoJSON FeatureCollection with all MWS geometries",
            examples={
                "application/json": {
                    "type": "FeatureCollection",
                    "features": [
                        {
                            "type": "Feature",
                            "id": "mws_amaravati_achalpur.1",
                            "geometry": {
                                "type": "MultiPolygon",
                                "coordinates": [
                                    [
                                        [
                                            [77.311209, 21.226113],
                                            [77.311195, 21.22611],
                                            [77.311185, 21.226108],
                                            [77.311552, 21.226182],
                                            [77.311209, 21.226113],
                                        ]
                                    ]
                                ],
                            },
                            "geometry_name": "the_geom",
                            "properties": {"uid": "1_235"},
                        },
                        {
                            "type": "Feature",
                            "id": "mws_amaravati_achalpur.2",
                            "geometry": {
                                "type": "MultiPolygon",
                                "coordinates": [
                                    [
                                        [
                                            [77.312345, 21.227890],
                                            [77.312456, 21.228000],
                                            [77.312567, 21.228111],
                                            [77.312345, 21.227890],
                                        ]
                                    ]
                                ],
                            },
                            "geometry_name": "the_geom",
                            "properties": {"uid": "1_424"},
                        },
                    ],
                }
            },
        ),
        400: openapi.Response(
            description="Bad Request - Missing required parameters or invalid format",
            examples={
                "application/json": {
                    "error": "'state', 'district', and 'tehsil' parameters are required."
                }
            },
        ),
        401: openapi.Response(
            description="Unauthorized - Invalid or missing API key",
            examples={
                "application/json": {
                    "error": "Authentication credentials were not provided."
                }
            },
        ),
        404: openapi.Response(
            description="Not Found - No MWS features found in layer",
            examples={"application/json": {"error": "No features found in layer"}},
        ),
        500: openapi.Response(
            description="Internal Server Error",
            examples={"application/json": {"error": "Internal server error"}},
        ),
    },
    "tags": ["Dataset APIs v1"],
}


### Get Village Geometries
get_village_geometries_schema = {
    "method": "get",
    "operation_id": "get_village_geometries",
    "operation_summary": "List village geometries",
    "operation_description": """
    Lists every village / panchayat boundary in a tehsil.

    Features include ``vill_ID``, ``vill_name``, and MultiPolygon rings.

    **Returns**
    A GeoJSON FeatureCollection at the top level. Save the file and open it
    in QGIS. Coordinates are the actual GeoServer vertices.

    **Related**
    List MWS geometries · List app-enabled locations
    """,
    "manual_parameters": [
        state_param,
        district_param,
        tehsil_param,
        authorization_param,
    ],
    "responses": {
        200: openapi.Response(
            description="Success - Returns GeoJSON FeatureCollection with all village geometries",
            examples={
                "application/json": {
                    "type": "FeatureCollection",
                    "features": [
                        {
                            "type": "Feature",
                            "id": "amaravati_achalpur.3",
                            "geometry": {
                                "type": "MultiPolygon",
                                "coordinates": [
                                    [
                                        [
                                            [77.311209, 21.226113],
                                            [77.311195, 21.22611],
                                            [77.311185, 21.226108],
                                            [77.311552, 21.226182],
                                            [77.311209, 21.226113],
                                        ]
                                    ]
                                ],
                            },
                            "geometry_name": "the_geom",
                            "properties": {"vill_ID": 0, "vill_name": "ALIPUR"},
                        },
                        {
                            "type": "Feature",
                            "id": "amaravati_achalpur.4",
                            "geometry": {
                                "type": "MultiPolygon",
                                "coordinates": [
                                    [
                                        [
                                            [77.312345, 21.227890],
                                            [77.312456, 21.228000],
                                            [77.312567, 21.228111],
                                            [77.312345, 21.227890],
                                        ]
                                    ]
                                ],
                            },
                            "geometry_name": "the_geom",
                            "properties": {"vill_ID": 1, "vill_name": "BHAGPUR"},
                        },
                    ],
                }
            },
        ),
        400: openapi.Response(
            description="Bad Request - Missing required parameters or invalid format",
            examples={
                "application/json": {
                    "error": "'state', 'district', and 'tehsil' parameters are required."
                }
            },
        ),
        401: openapi.Response(
            description="Unauthorized - Invalid or missing API key",
            examples={
                "application/json": {
                    "error": "Authentication credentials were not provided."
                }
            },
        ),
        500: openapi.Response(
            description="Internal Server Error",
            examples={
                "application/json": {
                    "error": "Internal server error: Unexpected error occurred"
                }
            },
        ),
    },
    "tags": ["Dataset APIs v1"],
}

# ============= V2 API SCHEMAS (distinct operation_id for Swagger/ReDoc) =============

admin_by_latlon_schema_v2 = v2_schema_from(
    admin_by_latlon_schema,
    "get_admin_details_by_latlon_v2",
    "get_admin_details_by_latlon/",
)
_set_json_example(
    admin_by_latlon_schema_v2,
    200,
    success_example(ADMIN_V2_EXAMPLE),
    "Success - admin details in the v2 envelope",
)
_set_json_example(
    admin_by_latlon_schema_v2,
    400,
    error_example("Both 'latitude' and 'longitude' parameters are required."),
    "Bad Request - Invalid latitude/longitude input.",
)
_set_json_example(
    admin_by_latlon_schema_v2,
    404,
    error_example("Latitude and longitude is not in SOI boundary."),
    "Not Found - Latitude and longitude is not in SOI boundary.",
)
admin_by_latlon_schema_v2["operation_summary"] = "Retrieve admin details"
admin_by_latlon_schema_v2["operation_description"] = """
Retrieves the ``State``, ``District``, and ``Tehsil`` for a given latitude and longitude.

Use these exact strings on every other dataset route. CoRE Stack has generated
datasets across Pan-India tehsils — a tehsil does not need to appear in
List app-enabled locations before querying dataset endpoints. If data for a
specific tehsil is missing, request it with the
[Geospatial Data Request Form](https://docs.google.com/forms/d/e/1FAIpQLSesYshZg_HmNc0FgF-JSBye-AeN6mdyrhF2cjGmqLYeD7WgZA/viewform).

**Returns**
``{status, error_message, data}`` with ``admin_details`` and ``admin_field_hints``.

**Related**
List app-enabled locations · Retrieve a micro-watershed ID
"""
mws_by_latlon_schema_v2 = v2_schema_from(
    mws_by_latlon_schema,
    "get_mwsid_by_latlon_v2",
    "get_mwsid_by_latlon/",
)
_set_json_example(
    mws_by_latlon_schema_v2,
    200,
    success_example(MWS_LATLON_V2_EXAMPLE),
    "Success - MWS id and admin details in the v2 envelope",
)
mws_by_latlon_schema_v2["operation_summary"] = "Retrieve a micro-watershed ID"
mws_by_latlon_schema_v2["operation_description"] = """
Retrieves the micro-watershed that contains a given latitude and longitude.

Use ``uid`` as ``mws_id`` on other v2 dataset routes.

**Returns**
``{status, error_message, data}`` with ``mws_details`` and ``mws_field_hints``.

**Related**
Retrieve admin details · Retrieve MWS time series
"""
tehsil_data_schema_v2 = v2_schema_from(
    tehsil_data_schema,
    "get_tehsil_data_v2",
    "get_tehsil_data/",
)
tehsil_data_schema_v2["operation_summary"] = "List tehsil datasets"
tehsil_fields_filter_param = openapi.Parameter(
    "fields",
    openapi.IN_QUERY,
    description=(
        "Optional comma-separated column/series names to keep in each returned "
        "sheet (e.g. ``mild,moderate,severe,no_drought``). Identifier columns "
        "(``uid`` / ``mws_id``) and ``time`` are always preserved."
    ),
    type=openapi.TYPE_STRING,
    required=False,
)

tehsil_years_filter_param = openapi.Parameter(
    "years",
    openapi.IN_QUERY,
    description=(
        "Optional year filter for annual sheets: comma-separated 4-digit years "
        "(``2022,2023,2024``), inclusive range (``2020-2024``), or ``latest``."
    ),
    type=openapi.TYPE_STRING,
    required=False,
)

tehsil_mws_id_filter_param = openapi.Parameter(
    "mws_id",
    openapi.IN_QUERY,
    description=(
        "Optional comma-separated micro-watershed UID(s) to restrict returned rows "
        "(e.g. ``12_100174`` or ``12_100174,12_100175``)."
    ),
    type=openapi.TYPE_STRING,
    required=False,
)

tehsil_compact_param = openapi.Parameter(
    "compact",
    openapi.IN_QUERY,
    description=(
        "Set ``compact=true`` to omit repeated per-row ``annual_units`` and "
        "``metadata_units`` (already in ``data.tehsil_units``) and hoist shared "
        "``annual.time`` arrays once into ``data.tehsil_time``."
    ),
    type=openapi.TYPE_BOOLEAN,
    required=False,
)

tehsil_limit_param = openapi.Parameter(
    "limit",
    openapi.IN_QUERY,
    description=(
        "Optional max number of watershed rows to return per dataset sheet "
        "(sliced in lockstep across all requested sheets; returns ``data.pagination``)."
    ),
    type=openapi.TYPE_INTEGER,
    required=False,
)

tehsil_offset_param = openapi.Parameter(
    "offset",
    openapi.IN_QUERY,
    description=(
        "Optional 0-based row offset for paginating tehsil sheets in lockstep "
        "with ``limit`` (e.g. ``limit=50&offset=50``)."
    ),
    type=openapi.TYPE_INTEGER,
    required=False,
)

tehsil_summary_param = openapi.Parameter(
    "summary",
    openapi.IN_QUERY,
    description=(
        "Set ``summary=tehsil`` to collapse watershed rows into one "
        "area-weighted tehsil summary per dataset sheet (using MWS areas from "
        "the tehsil's ``mws`` sheet; includes ``aggregation_methods``)."
    ),
    type=openapi.TYPE_STRING,
    required=False,
)

tehsil_data_schema_v2["operation_description"] = """
Returns analytical dataset sheets for a tehsil (drought, hydrology, LULC,
cropping intensity, NREGA, soil, terrain, and more).

Datasets are available across Pan-India tehsils where pre-generated (not
restricted to locations in List app-enabled locations). Filter with
``data=all`` (default) or comma-separated sheet keys such as
``data=croppingdrought_kharif,stream_order`` (aliases such as ``drought`` and
``ndvi_shrub`` are also accepted). Call ``list_tehsils`` to discover all valid
dataset keys and see which ones are generated for a tehsil; passing an unknown
``data=`` key also returns the full list of accepted keys.

**Filtering, aggregation & paging**
- ``summary=tehsil`` — collapse watershed rows into one area-weighted tehsil summary per sheet (with ``aggregation_methods``).
- ``fields=`` — keep only selected columns/series (e.g. ``fields=mild,moderate,severe,no_drought``).
- ``years=`` — slice annual series (``2020-2024``, ``2022,2024``, or ``latest``).
- ``mws_id=`` — restrict rows to one or more micro-watershed UIDs.
- ``compact=true`` — drop repeated per-row unit maps (already in ``tehsil_units``) and hoist shared ``annual.time`` into ``tehsil_time``.
- ``limit=`` / ``offset=`` — paginate all requested sheets in lockstep (returns ``data.pagination``).
- ``data.missing_datasets`` lists any requested sheet not generated for the tehsil.

**Boundary MWS overlap**
A tehsil includes all overlapping micro-watersheds (MWSes), so boundary MWSes
appear in adjacent tehsils as well. When analyzing across multiple tehsils,
de-duplicate overlapping MWSes by ``uid`` / ``mws_id``.

**Zero-occurrence datasets**
If no forest fires or mines exist in a tehsil/MWS, ``forest_fire`` and
``mining`` return ``0`` rather than being flagged as missing data.

**Returns**
``{status, error_message, request, data}`` with ``tehsil_data``,
``tehsil_units``, and optional ``tehsil_field_metadata`` (field definitions,
formulas, and class legends for returned sheets where applicable),
``tehsil_time`` (when ``compact=true``), ``pagination`` (when ``limit`` /
``offset`` is used), ``summary_level`` + ``aggregation_methods`` (when
``summary=tehsil``), and ``missing_datasets``.

**Related**
List tehsils and dataset availability · Retrieve state summary · Retrieve KYL indicators
"""
tehsil_data_schema_v2["manual_parameters"] = list(
    tehsil_data_schema_v2["manual_parameters"]
) + [
    tehsil_data_filter_param,
    tehsil_summary_param,
    tehsil_fields_filter_param,
    tehsil_years_filter_param,
    tehsil_mws_id_filter_param,
    tehsil_compact_param,
    tehsil_limit_param,
    tehsil_offset_param,
]
_set_json_example(
    tehsil_data_schema_v2,
    200,
    success_example(TEHSIL_V2_EXAMPLE),
    "Success - tehsil sheets in the v2 envelope",
)
kyl_indicators_schema_v2 = v2_schema_from(
    kyl_indicators_schema,
    "get_mws_kyl_indicators_v2",
    "get_mws_kyl_indicators/",
)
kyl_indicators_schema_v2["operation_summary"] = "Retrieve KYL indicators"
kyl_indicators_schema_v2["operation_description"] = """
Retrieves a single-row KYL snapshot for one micro-watershed.

This is a flat table, not a time series.

**Returns**
``{status, error_message, data}`` with ``indicators``, ``indicator_units``
(mm, ha, count, ``% of cropped area``, and similar), and ``indicator_legends``
(code-to-label lookup maps for coded/classed indicators such as ``aquifer_class``,
``soge_class``, ``drought_category``, ``soil_drainage``, ``soil_texture``, trend
codes, and presence flags).

``avg_single_cropped``, ``avg_double_cropped``, and ``avg_triple_cropped`` are
reported in ``% of cropped area``, where *cropped area* means land cropped in
any year of the period (``sum_area_in_ha``).

``avg_kharif_surface_water_mws``, ``avg_rabi_surface_water_mws``, and
``avg_zaid_surface_water_mws`` are reported in ``% of that year's water area``,
where the denominator is that year's total observed surface-water area in the
micro-watershed (``total_area_in_ha_<year>``, not total waterbody capacity),
and ``null`` is returned when no year has data.

``cropping_intensity_change_area`` (formerly ``degradation_cropping_intensity``)
is reported in ``ha`` and measures total area where cropping intensity changed,
counting **both** decreases (double→single, triple→single, triple→double) and
increases (single→double, single→triple, double→triple).

``avg_water_surface_to_cropped_area_kharif``, ``avg_water_surface_to_cropped_area_rabi``,
and ``avg_water_surface_to_cropped_area_zaid`` (formerly ``avg_wsr_ratio_*``) are
reported in ``%`` as the per-year average of ``(season_water_area / season_cropped_area) * 100``
(Zaid denominator is triple-cropped area only, ``triply_cropped_area_in_ha_<year>``;
``null`` when no year has positive cropped area).

**Related**
Retrieve MWS time series · List tehsil datasets
"""
kyl_indicators_schema_v2["manual_parameters"] = list(
    kyl_indicators_schema_v2["manual_parameters"]
) + [kyl_fields_param]
_set_json_example(
    kyl_indicators_schema_v2,
    200,
    success_example(KYL_V2_EXAMPLE),
    "Success - KYL indicators in the v2 envelope",
)
generated_layer_urls_schema_v2 = v2_schema_from(
    generated_layer_urls_schema,
    "get_generated_layer_urls_v2",
    "get_generated_layer_urls/",
)
generated_layer_urls_schema_v2["operation_summary"] = "List generated layers"
generated_layer_urls_schema_v2["operation_description"] = """
Lists every generated dataset layer for a tehsil (LULC rasters return Level 3
only; legacy ``LULC_level_1`` and ``LULC_level_2`` are excluded).

Each record includes a GeoServer ``layer_url`` (WFS for vectors, WCS for
rasters) or a signed local download URL. Open that URL in QGIS or any WFS/WCS client.

**When to use:** Only use this route when you actually need downloadable GIS
rasters/vectors (e.g. for QGIS or external GIS workflows). For analytical
queries, village/tehsil names, MWS-village/waterbody links, and indicators —
especially from LLMs/MCP agents — use the regular tabular/summary APIs
(``list_tehsils``, ``get_state_summary``, ``get_tehsil_data``, ``get_mws_data``,
``get_mws_kyl_indicators``, ``get_waterbodies_data_by_admin``) instead of
downloading layers and running spatial operations.

**Returns**
``{status, error_message, request, data}`` with ``layers`` (sorted by dataset
and layer name) and ``layer_field_units``.

**Related**
List tehsils and dataset availability · List tehsil datasets · List MWS geometries
"""
_set_json_example(
    generated_layer_urls_schema_v2,
    200,
    success_example(LAYER_V2_EXAMPLE),
    "Success - generated layer URLs in the v2 envelope",
)
mws_report_urls_schema_v2 = v2_schema_from(
    mws_report_urls_schema,
    "get_mws_report_urls_v2",
    "get_mws_report/",
)
mws_report_urls_schema_v2["operation_summary"] = "Retrieve an MWS report"
mws_report_urls_schema_v2["operation_description"] = """
Retrieves the URL for a formatted micro-watershed PDF/HTML report intended for
domain experts and planners (for visual review, sharing, or printing).

The stats file and MWS layer must already exist.

**When to use:** Only use this endpoint when you need a human-readable expert
report to read, print, or share. Do not use it to fetch or parse underlying
numbers — for actual data and analysis (especially from scripts or LLM/MCP
agents), use the tabular APIs (``get_mws_kyl_indicators``, ``get_mws_data``,
``get_tehsil_data``, ``get_state_summary``) instead.

**Returns**
``{status, error_message, data}`` with ``report.Mws_report_url`` and
``report_field_hints``.

**Related**
Retrieve a micro-watershed ID · Retrieve KYL indicators · List tehsil datasets
"""
_set_json_example(
    mws_report_urls_schema_v2,
    200,
    success_example(REPORT_V2_EXAMPLE),
    "Success - MWS report URL in the v2 envelope",
)
mws_geometries_schema_v2 = v2_schema_from(
    mws_geometries_schema,
    "get_mws_geometries_v2",
    "get_mws_geometries/",
)
mws_geometries_schema_v2["operation_summary"] = "List MWS geometries"
mws_geometries_schema_v2["operation_description"] = """
Lists micro-watershed polygons for a tehsil.

Omit ``mws_id`` for every MWS; pass ``mws_id`` for one feature.
A tehsil includes all overlapping MWSes, so boundary MWSes appear in adjacent
tehsils as well; de-duplicate by ``uid`` when analysing beyond a single tehsil.

**When to use:** Only call this when polygon coordinates are strictly needed
(for example, plotting on a map or opening in QGIS). Do not fetch MWS
geometries to list watersheds, compute areas, or join with villages/waterbodies —
the regular tabular APIs (``get_tehsil_data`` with ``mws``,
``mws_intersect_villages``, ``mws_intersect_swb``, ``list_tehsils``,
``get_state_summary``, and ``get_mwsid_by_latlon``) already provide IDs, areas,
and relational links directly.

**Returns**
``{status, error_message, request, data}``. Without ``mws_id``, ``data`` is a
FeatureCollection. With ``mws_id``, ``data`` has ``mws_geometry``.
Save ``data`` to open it in QGIS.

**Related**
Retrieve a micro-watershed ID · List tehsil datasets · List village geometries
"""
_set_json_example(
    mws_geometries_schema_v2,
    200,
    success_example(MWS_FC_EXAMPLE),
    "Success - MWS FeatureCollection in the v2 envelope",
)
village_geometries_schema_v2 = v2_schema_from(
    village_geometries_schema,
    "get_village_geometries_v2",
    "get_village_geometries/",
)
village_geometries_schema_v2["operation_summary"] = "List village geometries"
village_geometries_schema_v2["operation_description"] = """
Lists village / panchayat polygons for a tehsil.

Optional ``village_id`` keeps a single feature.

**When to use:** Only call this when village polygon coordinates are strictly
needed (e.g. map rendering or QGIS). Do not fetch village geometries just to
get village names, Gram Panchayat mappings, or MWS-to-village links — use
``get_tehsil_data`` with ``data=village_gp,mws_intersect_villages`` instead.

**Returns**
``{status, error_message, request, data}``. ``data`` is a FeatureCollection.
Save ``data`` to open it in QGIS.

**Related**
List tehsil datasets · List MWS geometries · List app-enabled locations
"""
_set_json_example(
    village_geometries_schema_v2,
    200,
    success_example(VILLAGE_FC_EXAMPLE),
    "Success - village FeatureCollection in the v2 envelope",
)
generate_active_locations_schema_v2 = v2_schema_from(
    generate_active_locations_schema,
    "get_active_locations_v2",
    "get_active_locations/",
)
generate_active_locations_schema_v2["operation_summary"] = "List app-enabled locations"
generate_active_locations_schema_v2["operation_description"] = """
Lists app-enabled tehsils where data is enabled on the CoRE Stack app / Know
Your Landscape (KYL) interface.

**Not a dataset coverage list:** CoRE Stack also has generated datasets for
Pan-India tehsils beyond the locations listed here. Do not treat this endpoint
as a coverage list or restrict other dataset queries to the locations returned
here.

Filter with optional ``state``, ``district``, and ``tehsil`` (alias ``block``).
Use Retrieve admin details (by lat/lon) or SOI state, district, and tehsil
names to query any Pan-India tehsil directly. To request a location to be
enabled on the app, submit the
[Geospatial Data Request Form](https://docs.google.com/forms/d/e/1FAIpQLSesYshZg_HmNc0FgF-JSBye-AeN6mdyrhF2cjGmqLYeD7WgZA/viewform).

**Returns**
``{status, error_message, data}`` with ``locations`` (app-enabled only) and ``location_field_hints``.

**Related**
Retrieve admin details · List tehsil datasets
"""
generate_active_locations_schema_v2["manual_parameters"] = list(
    generate_active_locations_schema_v2["manual_parameters"]
) + [
    active_locations_state_filter_param,
    active_locations_district_filter_param,
    active_locations_tehsil_filter_param,
    active_locations_block_filter_param,
]
_set_json_example(
    generate_active_locations_schema_v2,
    200,
    success_example(ACTIVE_LOCATIONS_V2_EXAMPLE),
    "Success - app-enabled locations in the v2 envelope (not a dataset coverage list)",
)
_set_json_example(
    generate_active_locations_schema_v2,
    500,
    error_example(
        "Internal server error while generating active locations",
        details="Error message details",
    ),
    "Internal Server Error",
)

list_tehsils_dataset_filter_param = openapi.Parameter(
    "dataset",
    openapi.IN_QUERY,
    description=(
        "Optional comma-separated dataset key(s) to restrict the returned "
        "``datasets`` boolean map (e.g. ``croppingintensity_annual,kyl_indicators``). "
        "Omit to return flags for all datasets."
    ),
    type=openapi.TYPE_STRING,
    required=False,
)

coverage_dataset_param = openapi.Parameter(
    "dataset",
    openapi.IN_QUERY,
    description=(
        "Canonical dataset key (or alias such as ``drought``) to check coverage for. "
        "Valid keys: " + ", ".join(COVERAGE_DATASET_KEYS) + "."
    ),
    type=openapi.TYPE_STRING,
    required=True,
)

LIST_TEHSILS_V2_EXAMPLE = {
    "state": "Punjab",
    "state_id": 32,
    "district_filter": None,
    "tehsil_count": 78,
    "tehsils": [
        {
            "tehsil_id": 4874,
            "tehsil": "Amritsar 1",
            "district_id": 456,
            "district": "Amritsar",
            "app_enabled": False,
            "mws_count": 62,
            "layer_count": 1,
            "datasets": {
                "croppingintensity_annual": True,
                "hydrological_annual": True,
                "nrega_annual": False,
                "kyl_indicators": True,
                "mws_geometries": True,
            },
        }
    ],
    "tehsil_field_hints": {
        "tehsil_id": "soi_tehsil_identifier",
        "tehsil": "exact_tehsil_name_for_dataset_routes",
        "district_id": "soi_district_identifier",
        "district": "exact_district_name_for_dataset_routes",
        "app_enabled": "enabled_in_core_stack_app_kyl_ui",
        "mws_count": "number_of_micro_watersheds_in_tehsil_overlap_included",
        "layer_count": "number_of_servable_geospatial_layers",
        "datasets": "boolean_availability_flag_per_dataset_key",
    },
}

DATASET_COVERAGE_STATE_V2_EXAMPLE = {
    "dataset": "croppingintensity_annual",
    "state": "Punjab",
    "state_id": 32,
    "district_filter": None,
    "total_tehsils": 78,
    "available_tehsils": 78,
    "missing_tehsils": 0,
    "coverage_pct": 100.0,
    "tehsils": [
        {
            "tehsil_id": 4874,
            "tehsil": "Amritsar 1",
            "district_id": 456,
            "district": "Amritsar",
            "available": True,
            "mws_count": 62,
        }
    ],
    "coverage_field_hints": {
        "dataset": "canonical_dataset_key",
        "total_tehsils": "total_soi_tehsils_in_scope",
        "available_tehsils": "tehsils_with_dataset_available",
        "missing_tehsils": "tehsils_without_dataset",
        "coverage_pct": "percentage_of_tehsils_with_dataset",
        "available": "boolean_dataset_availability_for_tehsil",
        "mws_count": "number_of_micro_watersheds_in_tehsil_overlap_included",
    },
}

list_tehsils_schema_v2 = {
    "method": "get",
    "operation_id": "list_tehsils_v2",
    "operation_summary": "List tehsils and dataset availability",
    "operation_description": """
Lists every Survey of India (SOI) tehsil in a state (optionally narrowed to a
single ``district``), along with its tehsil ID, micro-watershed count, servable
layer count, app/KYL-enabled flag, and a boolean availability flag for every
CoRE Stack dataset.

Use this endpoint to discover exact ``state``, ``district``, and ``tehsil``
names across Pan-India tehsils and cheaply check which datasets are generated
before fetching full dataset payloads.

Pass optional ``dataset=`` (comma-separated canonical keys) to limit the
``datasets`` map to specific datasets for an even smaller response.

**Boundary MWS overlap**
Each tehsil's ``mws_count`` includes boundary micro-watersheds that overlap
adjacent tehsils, so do not sum ``mws_count`` across tehsils to get a district
or state total.

**Returns**
``{status, error_message, data}`` with ``state``, ``state_id``,
``district_filter``, ``tehsil_count``, ``tehsils``, and ``tehsil_field_hints``.

**Related**
Check dataset coverage · List tehsil datasets · Retrieve admin details
""",
    "manual_parameters": [
        state_param,
        active_locations_district_filter_param,
        list_tehsils_dataset_filter_param,
        authorization_param,
    ],
    "responses": {
        200: openapi.Response(
            description="Success - tehsil inventory and dataset flags in the v2 envelope",
            examples={"application/json": success_example(LIST_TEHSILS_V2_EXAMPLE)},
        ),
        400: openapi.Response(
            description="Bad Request - Missing state or invalid parameter",
            examples={
                "application/json": error_example("'state' parameter is required.")
            },
        ),
        401: openapi.Response(description="Unauthorized - Invalid or missing API key"),
        404: openapi.Response(
            description="Not Found - Unknown state or district",
            examples={
                "application/json": error_example(
                    "Unknown state 'Punjb'. Accepted name: 'Punjab'."
                )
            },
        ),
        500: openapi.Response(
            description="Internal Server Error",
            examples={
                "application/json": error_example(
                    "Internal server error while listing tehsils",
                    details="Error message details",
                )
            },
        ),
    },
    "tags": ["Dataset APIs v2"],
}

dataset_coverage_schema_v2 = {
    "method": "get",
    "operation_id": "get_dataset_coverage_v2",
    "operation_summary": "Check dataset coverage",
    "operation_description": """
Cheaply checks whether a CoRE Stack dataset is available without downloading
dataset payloads or full layer catalogs.

- Pass ``dataset`` and ``state`` (plus optional ``district``) to get per-tehsil
  ``available`` booleans, ``mws_count``, and coverage totals.
- Pass only ``dataset`` (omit ``state``) to get a Pan-India per-state coverage
  summary.

Accepts any canonical ``get_tehsil_data`` sheet key (or alias such as
``drought``) as well as ``kyl_indicators``, ``waterbodies``,
``fortnight_hydrology``, ``mws_geometries``, ``village_geometries``, and
``generated_layers``.

**Boundary MWS overlap**
Per-tehsil ``mws_count`` includes boundary micro-watersheds that overlap
adjacent tehsils; do not sum ``mws_count`` across multiple tehsils.

**Returns**
``{status, error_message, data}`` with coverage totals and either ``tehsils``
(when ``state`` is given) or ``states`` (Pan-India summary).

**Related**
List tehsils and dataset availability · List tehsil datasets
""",
    "manual_parameters": [
        coverage_dataset_param,
        active_locations_state_filter_param,
        active_locations_district_filter_param,
        authorization_param,
    ],
    "responses": {
        200: openapi.Response(
            description="Success - dataset coverage summary in the v2 envelope",
            examples={
                "application/json": success_example(DATASET_COVERAGE_STATE_V2_EXAMPLE)
            },
        ),
        400: openapi.Response(
            description="Bad Request - Missing or unknown dataset key",
            examples={
                "application/json": error_example(
                    "'dataset' parameter is required."
                )
            },
        ),
        401: openapi.Response(description="Unauthorized - Invalid or missing API key"),
        404: openapi.Response(
            description="Not Found - Unknown state or district",
            examples={
                "application/json": error_example(
                    "Unknown state 'Punjb'. Accepted name: 'Punjab'."
                )
            },
        ),
        500: openapi.Response(
            description="Internal Server Error",
            examples={
                "application/json": error_example(
                    "Internal server error while checking dataset coverage",
                    details="Error message details",
                )
            },
        ),
    },
    "tags": ["Dataset APIs v2"],
}

state_summary_dataset_param = openapi.Parameter(
    "dataset",
    openapi.IN_QUERY,
    description=(
        "Single canonical tehsil dataset name (or alias such as ``drought``) "
        "to aggregate per tehsil across the state (e.g. ``croppingdrought_kharif``, "
        "``hydrological_annual``, ``croppingintensity_annual``)."
    ),
    type=openapi.TYPE_STRING,
    required=True,
)

STATE_SUMMARY_V2_EXAMPLE = {
    "state": "Punjab",
    "state_id": 32,
    "district_filter": None,
    "dataset": "croppingdrought_kharif",
    "tehsil_count": 78,
    "tehsils_with_data": 78,
    "tehsils_missing_data": 0,
    "time": ["2020", "2021", "2022", "2023", "2024", "2025"],
    "units": {
        "time": "agricultural_year",
        "mild": "weeks",
        "moderate": "weeks",
        "severe": "weeks",
    },
    "aggregation_methods": {
        "mild": "area_weighted_mean",
        "moderate": "area_weighted_mean",
        "severe": "area_weighted_mean",
    },
    "tehsils": [
        {
            "tehsil_id": 4874,
            "tehsil": "Amritsar 1",
            "district_id": 456,
            "district": "Amritsar",
            "mws_count": 62,
            "total_mws_area_ha": 52130.4,
            "annual": {
                "mild": [0.52, 1.18, 0.0, 0.34, 0.0, 0.12],
                "moderate": [0.0, 0.21, 0.0, 0.0, 0.0, 0.0],
                "severe": [0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
            },
        }
    ],
    "missing_tehsils": [],
    "notes": [
        "Values are aggregated per tehsil from its overlapping micro-watersheds (see aggregation_methods). Because boundary micro-watersheds overlap adjacent tehsils, do not sum tehsil totals directly across multiple tehsils without de-duplicating MWS UIDs."
    ],
    "summary_field_hints": {
        "tehsil_id": "soi_tehsil_identifier",
        "tehsil": "exact_soi_tehsil_name",
        "district_id": "soi_district_identifier",
        "district": "exact_soi_district_name",
        "mws_count": "number_of_overlapping_micro_watersheds_aggregated",
        "total_mws_area_ha": "sum_of_overlapping_mws_areas_in_tehsil_ha",
        "time": "shared_annual_time_axis_when_identical_across_tehsils",
        "units": "unit_for_each_aggregated_field",
        "aggregation_methods": "aggregation_rule_applied_per_field",
    },
}

state_summary_schema_v2 = {
    "method": "get",
    "operation_id": "get_state_summary_v2",
    "operation_summary": "Retrieve state summary",
    "operation_description": """
Returns one server-side aggregated row per tehsil across an entire ``state``
(optionally narrowed to a single ``district``) for one tehsil ``dataset``.

Watershed values are aggregated per tehsil using MWS area weights from each
tehsil's ``mws`` sheet (``area_weighted_mean`` for intensive metrics such as
``mm``, ``%``, ``weeks``, ``ratio``; ``sum`` for areas and counts; ``min``/``max``
for extremes; ``area_weighted_mode`` for categorical values). The exact rule
applied to each field is returned in ``data.aggregation_methods``.

Filter with optional ``fields=`` (comma-separated) and ``years=`` (e.g.
``2020-2025``, ``2022,2024``, or ``latest``). Shared ``time``, ``units``, and
``aggregation_methods`` are hoisted once at the top level. Any tehsil lacking
the dataset is listed explicitly in ``data.missing_tehsils``.

**Boundary MWS overlap**
Each tehsil aggregates all overlapping micro-watersheds (MWSes), so boundary
MWSes appear in adjacent tehsils as well. Do not sum per-tehsil totals
(such as ``mws_count``, ``total_mws_area_ha``, or area/count sums) across
multiple tehsils without de-duplicating MWSes by ``uid`` / ``mws_id``.

**Returns**
``{status, error_message, request, data}`` with ``tehsils`` (one aggregated row
per tehsil), ``missing_tehsils``, ``units``, ``aggregation_methods``, hoisted
``time`` (for annual sheets), and optional ``field_metadata`` (field
definitions, formulas, and class legends when applicable).

**Related**
List tehsils and dataset availability · List tehsil datasets · Check dataset coverage
""",
    "manual_parameters": [
        state_param,
        state_summary_dataset_param,
        active_locations_district_filter_param,
        tehsil_fields_filter_param,
        tehsil_years_filter_param,
        authorization_param,
    ],
    "responses": {
        200: openapi.Response(
            description="Success - per-tehsil aggregated state summary in the v2 envelope",
            examples={"application/json": success_example(STATE_SUMMARY_V2_EXAMPLE)},
        ),
        400: openapi.Response(
            description="Bad Request - Missing/invalid state, dataset, fields, or years",
            examples={
                "application/json": error_example(
                    "'state' and 'dataset' parameters are required."
                )
            },
        ),
        401: openapi.Response(description="Unauthorized - Invalid or missing API key"),
        404: openapi.Response(
            description="Not Found - Unknown state or district",
            examples={
                "application/json": error_example(
                    "Unknown state 'Punjb'. Accepted name: 'Punjab'."
                )
            },
        ),
        500: openapi.Response(
            description="Internal Server Error",
            examples={
                "application/json": error_example(
                    "Internal server error while building state summary",
                    details="Error message details",
                )
            },
        ),
    },
    "tags": ["Dataset APIs v2"],
}

basin_optional_param = openapi.Parameter(
    "basin",
    openapi.IN_QUERY,
    description=(
        "River basin name or India-WRIS code (e.g. ``Ganga``, ``Godavari``, "
        "``2A``, ``03``). Minor typos and common spelling aliases (e.g. "
        "``Ganges``, ``Kaveri``, ``Godavri``) are fuzzy-matched automatically; "
        "ambiguous names return ranked suggestions."
    ),
    type=openapi.TYPE_STRING,
    required=False,
)

sub_basin_optional_param = openapi.Parameter(
    "sub_basin",
    openapi.IN_QUERY,
    description=(
        "River sub-basin name or India-WRIS code (e.g. ``Yamuna Upper``, "
        "``Indravati``, ``YAU``, ``IND``). Can be passed alone without "
        "``basin`` (the parent basin is resolved automatically). Minor typos "
        "are fuzzy-matched; ambiguous names (such as ``Yamuna``) return all "
        "matching sub-basins."
    ),
    type=openapi.TYPE_STRING,
    required=False,
)

include_sub_basins_param = openapi.Parameter(
    "include_sub_basins",
    openapi.IN_QUERY,
    description="Set ``false`` to return basin-level totals without nested ``sub_basins`` (default ``true``).",
    type=openapi.TYPE_BOOLEAN,
    required=False,
)

basin_include_datasets_param = openapi.Parameter(
    "include_datasets",
    openapi.IN_QUERY,
    description=(
        "Set ``true`` to include per-tehsil boolean availability flags for all "
        "CoRE Stack datasets (default ``false`` to keep large basin responses compact; "
        "passing ``dataset=`` always returns flags for the requested datasets)."
    ),
    type=openapi.TYPE_BOOLEAN,
    required=False,
)

basin_include_mws_param = openapi.Parameter(
    "include_mws",
    openapi.IN_QUERY,
    description=(
        "Set ``true`` to include deduplicated micro-watershed records (``mws_id``, "
        "``watershed_code``, ``area_in_ha``, ``sub_basin_code``, ``tehsil_paths``) "
        "paginated with ``limit`` (default 500, max 5000) and ``offset``."
    ),
    type=openapi.TYPE_BOOLEAN,
    required=False,
)

basin_mws_limit_param = openapi.Parameter(
    "limit",
    openapi.IN_QUERY,
    description="Max micro-watershed rows returned when ``include_mws=true`` (default 500, max 5000).",
    type=openapi.TYPE_INTEGER,
    required=False,
)

basin_mws_offset_param = openapi.Parameter(
    "offset",
    openapi.IN_QUERY,
    description="0-based offset for paginating ``mws`` when ``include_mws=true``.",
    type=openapi.TYPE_INTEGER,
    required=False,
)

LIST_BASINS_V2_EXAMPLE = {
    "basin_count": 1,
    "sub_basin_count": 8,
    "match_info": {
        "basin": {
            "query": "Godavri",
            "matched_name": "Godavari",
            "matched_code": "03",
            "match_type": "fuzzy",
            "score": 0.933,
        }
    },
    "basins": [
        {
            "basin_code": "03",
            "basin_name": "Godavari",
            "sub_basin_count": 8,
            "tehsil_count": 214,
            "unique_mws_count": 8742,
            "total_area_ha": 31281200.5,
            "states": [
                "Andhra Pradesh",
                "Chhattisgarh",
                "Karnataka",
                "Madhya Pradesh",
                "Maharashtra",
                "Odisha",
                "Telangana",
            ],
            "sub_basins": [
                {
                    "sub_basin_code": "IND",
                    "sub_basin_name": "Indravati",
                    "tehsil_count": 41,
                    "unique_mws_count": 1204,
                    "total_area_ha": 4062500.2,
                    "states": ["Chhattisgarh", "Maharashtra", "Odisha"],
                }
            ],
        }
    ],
    "basin_field_hints": {
        "basin_code": "india_wris_river_basin_code",
        "basin_name": "canonical_india_wris_river_basin_name",
        "sub_basin_code": "india_wris_sub_basin_code",
        "sub_basin_name": "canonical_india_wris_sub_basin_name",
        "sub_basin_count": "number_of_sub_basins_in_basin",
        "tehsil_count": "number_of_overlapping_tehsils_in_scope",
        "unique_mws_count": "deduplicated_micro_watershed_count_in_scope",
        "total_area_ha": "deduplicated_mws_area_sum_in_hectares",
        "states": "states_spanned_by_basin_or_sub_basin",
    },
}

LIST_BASIN_TEHSILS_V2_EXAMPLE = {
    "basin_code": "03",
    "basin_name": "Godavari",
    "sub_basin_code": "IND",
    "sub_basin_name": "Indravati",
    "match_info": {
        "sub_basin": {
            "query": "Indravti",
            "matched_name": "Indravati",
            "matched_code": "IND",
            "match_type": "fuzzy",
            "score": 0.941,
        },
        "basin": {
            "query": None,
            "matched_name": "Godavari",
            "matched_code": "03",
            "match_type": "inferred_from_sub_basin",
            "score": 1.0,
        },
    },
    "state_filter": None,
    "district_filter": None,
    "states": ["Chhattisgarh", "Maharashtra", "Odisha"],
    "sub_basins": [
        {
            "sub_basin_code": "IND",
            "sub_basin_name": "Indravati",
            "unique_mws_count": 1204,
            "total_area_ha": 4062500.2,
        }
    ],
    "tehsil_count": 41,
    "unique_mws_count": 1204,
    "total_area_ha": 4062500.2,
    "tehsils": [
        {
            "state_id": 7,
            "state": "Chhattisgarh",
            "district_id": 112,
            "district": "Bastar",
            "tehsil_id": 1450,
            "tehsil": "Jagdalpur",
            "app_enabled": True,
            "mws_count_in_basin": 34,
            "total_tehsil_mws_count": 34,
            "mws_share_pct": 100.0,
            "area_in_basin_ha": 102450.5,
            "sub_basin_codes": ["IND"],
        }
    ],
    "notes": [
        "A tehsil can span multiple basins or sub-basins, and boundary micro-watersheds (MWSes) overlap adjacent tehsils. Use 'unique_mws_count' for the deduplicated basin/sub-basin total, and pass specific MWS UIDs (via 'mws_id=' on get_tehsil_data) when querying partially overlapping tehsils."
    ],
}

basin_include_tehsils_param = openapi.Parameter(
    "include_tehsils",
    openapi.IN_QUERY,
    description=(
        "Set ``false`` to return only the basin/sub-basin summary profile "
        "(states, sub_basins, tehsil_count, unique_mws_count, total_area_ha) "
        "without the full ``tehsils`` array (default ``true``)."
    ),
    type=openapi.TYPE_BOOLEAN,
    required=False,
)

list_basins_schema_v2 = {
    "method": "get",
    "operation_id": "list_basins_v2",
    "operation_summary": "List all India-WRIS river basins and sub-basins",
    "operation_description": """
Pure discovery catalog listing all India-WRIS river basins and (by default)
their sub-basins with canonical names, India-WRIS codes (``basin_code``,
``sub_basin_code``), overlapping tehsil counts, deduplicated micro-watershed
counts, total areas, and states spanned.

Set ``include_sub_basins=false`` to list only top-level basins. To inspect a
specific basin or sub-basin in detail (including overlapping SOI tehsils,
dataset availability flags, and optional MWS IDs), call ``describe_basin``.

**Returns**
``{status, error_message, request, data}`` with ``basin_count``,
``sub_basin_count``, ``basins``, and ``basin_field_hints``.

**Related**
Describe a river basin or sub-basin · List tehsils and dataset availability
""",
    "manual_parameters": [
        include_sub_basins_param,
        authorization_param,
    ],
    "responses": {
        200: openapi.Response(
            description="Success - river basin and sub-basin catalog in the v2 envelope",
            examples={"application/json": success_example(LIST_BASINS_V2_EXAMPLE)},
        ),
        401: openapi.Response(description="Unauthorized - Invalid or missing API key"),
        503: openapi.Response(
            description="Service Unavailable - Precomputed basin GeoPackage index not built yet",
        ),
    },
    "tags": ["Dataset APIs v2"],
}

describe_basin_schema_v2 = {
    "method": "get",
    "operation_id": "describe_basin_v2",
    "operation_summary": "Describe a river basin or sub-basin (tehsils, MWSes, coverage)",
    "operation_description": """
Describes an India-WRIS river ``basin`` and/or ``sub_basin`` with its canonical
metadata, sub-basins, states spanned, deduplicated micro-watershed count &
area, overlapping SOI tehsils (exact ``state``, ``district``, ``tehsil`` names
ready for dataset routes), per-tehsil in-basin MWS counts & share %, optional
dataset availability flags, and optional paginated deduplicated micro-watershed
IDs.

**Fuzzy matching & sub-basin-only lookup**
- Accepts canonical names, India-WRIS codes (e.g. ``2A``, ``IND``), common
  aliases (``Ganges`` -> ``Ganga``, ``Kaveri`` -> ``Cauvery``), and minor
  misspellings (``Godavri`` -> ``Godavari``). Always check ``data.match_info``
  to confirm fuzzy resolutions.
- Ambiguous names (e.g. ``sub_basin=Yamuna`` matching Upper/Middle/Lower)
  return ``404`` with ranked candidate suggestions rather than guessing.
- You can pass ``sub_basin`` without ``basin``; the parent basin is resolved
  automatically.

**Filtering & response size controls**
- Set ``include_tehsils=false`` to return only the compact basin/sub-basin
  profile without the tehsils list.
- Narrow results with optional ``state=`` and ``district=``.
- Pass ``dataset=`` (comma-separated canonical keys, e.g.
  ``croppingintensity_annual,hydrological_annual``) to include per-tehsil
  dataset availability flags, or ``include_datasets=true`` for all datasets.
- Pass ``include_mws=true`` (with optional ``limit`` / ``offset``, default
  500) to include deduplicated micro-watershed IDs and their overlapping
  tehsil paths.

**Returns**
``{status, error_message, request, data}`` with matched basin/sub-basin
metadata, ``match_info``, ``sub_basins``, ``unique_mws_count``,
``total_area_ha``, ``tehsils`` (when ``include_tehsils=true``), optional
paginated ``mws`` + ``mws_pagination``, and ``basin_tehsil_field_hints``.

**Related**
List all India-WRIS river basins and sub-basins · List tehsils and dataset availability · List tehsil datasets
""",
    "manual_parameters": [
        basin_optional_param,
        sub_basin_optional_param,
        basin_include_tehsils_param,
        active_locations_state_filter_param,
        active_locations_district_filter_param,
        list_tehsils_dataset_filter_param,
        basin_include_datasets_param,
        basin_include_mws_param,
        basin_mws_limit_param,
        basin_mws_offset_param,
        authorization_param,
    ],
    "responses": {
        200: openapi.Response(
            description="Success - basin/sub-basin details, overlapping tehsils, and optional MWS list",
            examples={"application/json": success_example(LIST_BASIN_TEHSILS_V2_EXAMPLE)},
        ),
        400: openapi.Response(
            description="Bad Request - Missing basin/sub_basin or invalid parameter",
            examples={
                "application/json": error_example(
                    "At least one of 'basin' or 'sub_basin' parameter is required."
                )
            },
        ),
        401: openapi.Response(description="Unauthorized - Invalid or missing API key"),
        404: openapi.Response(
            description="Not Found - Unknown or ambiguous basin/sub-basin/state/district",
            examples={
                "application/json": error_example(
                    "Ambiguous sub_basin 'Yamuna'. Did you mean one of: 'Yamuna Lower' (YAL, basin: Ganga), 'Yamuna Middle' (YAM, basin: Ganga), 'Yamuna Upper' (YAU, basin: Ganga)?"
                )
            },
        ),
        503: openapi.Response(
            description="Service Unavailable - Precomputed basin GeoPackage index not built yet",
        ),
    },
    "tags": ["Dataset APIs v2"],
}

BATCH_POINTS_REQUEST_SCHEMA = openapi.Schema(
    type=openapi.TYPE_OBJECT,
    required=["points"],
    properties={
        "points": openapi.Schema(
            type=openapi.TYPE_ARRAY,
            description=(
                "List of 1 to 500 coordinate objects with ``latitude`` & ``longitude`` "
                "(or ``lat`` & ``lon``) and optional caller ``id`` echoed in results."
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
    },
)

batch_admin_by_latlon_schema_v2 = {
    "method": "post",
    "operation_id": "batch_get_admin_details_by_latlon_v2",
    "operation_summary": "Batch retrieve admin details (up to 500 points)",
    "operation_description": """
Resolves up to **500** ``(latitude, longitude)`` coordinates in one ``POST``
request to canonical SOI ``State``, ``District``, and ``Tehsil`` names.

Uses a cached local SOI ``STRtree`` (with batched GeoServer WFS ``MULTIPOINT``
fallback) and returns ordered per-point results with partial error isolation.
""",
    "request_body": BATCH_POINTS_REQUEST_SCHEMA,
    "manual_parameters": [authorization_param],
    "responses": {
        200: openapi.Response(description="Success - ordered batch admin results in the v2 envelope"),
        400: openapi.Response(description="Bad Request - Missing/empty points or > 500 points"),
        401: openapi.Response(description="Unauthorized - Invalid or missing API key"),
        500: openapi.Response(description="Internal Server Error"),
    },
    "tags": ["Dataset APIs v2"],
}

batch_mws_by_latlon_schema_v2 = {
    "method": "post",
    "operation_id": "batch_get_mwsid_by_latlon_v2",
    "operation_summary": "Batch retrieve micro-watershed IDs and basins (up to 500 points)",
    "operation_description": """
Resolves up to **500** ``(latitude, longitude)`` coordinates in one ``POST``
request to their containing micro-watershed ID (``mws_id``), ``watershed_code``,
India-WRIS ``basin`` / ``sub_basin``, and SOI ``admin_details``.

Prioritizes the local Pan-India MWS FlatGeobuf (``Microwatershed_v2_with_details.fgb``)
with cached ``STRtree`` lookups and returns ordered per-point results with
partial error isolation.
""",
    "request_body": BATCH_POINTS_REQUEST_SCHEMA,
    "manual_parameters": [authorization_param],
    "responses": {
        200: openapi.Response(description="Success - ordered batch MWS results in the v2 envelope"),
        400: openapi.Response(description="Bad Request - Missing/empty points or > 500 points"),
        401: openapi.Response(description="Unauthorized - Invalid or missing API key"),
        500: openapi.Response(description="Internal Server Error"),
    },
    "tags": ["Dataset APIs v2"],
}

VILLAGE_BY_LATLON_V2_EXAMPLE = {
    "village_details": {
        "State": "Rajasthan",
        "District": "Bhilwara",
        "Tehsil": "Mandalgarh",
        "village_id": "97412",
        "village_name": "Kachhola",
    },
    "village_field_hints": {
        "State": "state_name",
        "District": "district_name",
        "Tehsil": "tehsil_or_block_name",
        "village_id": "village_identifier_for_geometry_and_dataset_routes",
        "village_name": "village_name",
    },
}

village_by_latlon_schema_v2 = {
    "method": "get",
    "operation_id": "get_villageid_by_latlon_v2",
    "operation_summary": "Retrieve a village ID and name (by lat/lon)",
    "operation_description": """
Resolves a ``(latitude, longitude)`` coordinate to its containing village
identifier (``village_id``), ``village_name``, and SOI ``State``, ``District``,
and ``Tehsil``.

Use ``POST`` on this same route to batch-resolve up to **500** coordinates in
one request.

**Returns**
``{status, error_message, request, data}`` with ``village_details`` and
``village_field_hints``.

**Related**
List village geometries · Retrieve admin details · Retrieve a micro-watershed ID
""",
    "manual_parameters": [latitude_param, longitude_param, authorization_param],
    "responses": {
        200: openapi.Response(
            description="Success - village ID and admin details in the v2 envelope",
            examples={"application/json": success_example(VILLAGE_BY_LATLON_V2_EXAMPLE)},
        ),
        400: openapi.Response(description="Bad Request - Missing or invalid latitude/longitude"),
        401: openapi.Response(description="Unauthorized - Invalid or missing API key"),
        404: openapi.Response(description="Not Found - Outside SOI boundary or village layer unavailable"),
        500: openapi.Response(description="Internal Server Error"),
    },
    "tags": ["Dataset APIs v2"],
}

batch_village_by_latlon_schema_v2 = {
    "method": "post",
    "operation_id": "batch_get_villageid_by_latlon_v2",
    "operation_summary": "Batch retrieve village IDs and names (up to 500 points)",
    "operation_description": """
Resolves up to **500** ``(latitude, longitude)`` coordinates in one ``POST``
request to their containing ``village_id``, ``village_name``, and SOI
``admin_details``.

Groups valid points by tehsil and loads each tehsil's village boundary layer
**once** (GeoServer ``panchayat_boundaries`` with LC ``local_layer_serving``
fallback) into an LRU-cached ``STRtree``, returning ordered per-point results
with partial error isolation.
""",
    "request_body": BATCH_POINTS_REQUEST_SCHEMA,
    "manual_parameters": [authorization_param],
    "responses": {
        200: openapi.Response(description="Success - ordered batch village results in the v2 envelope"),
        400: openapi.Response(description="Bad Request - Missing/empty points or > 500 points"),
        401: openapi.Response(description="Unauthorized - Invalid or missing API key"),
        500: openapi.Response(description="Internal Server Error"),
    },
    "tags": ["Dataset APIs v2"],
}

# ---------------------------------------------------------------------------
# Spatial Location Codes (Open Location Code / Plus Code + DIGIPIN) v2
# ---------------------------------------------------------------------------

location_code_query_param = openapi.Parameter(
    "code",
    openapi.IN_QUERY,
    description=(
        "Location code string: full Open Location Code / Plus Code (e.g. '7JWV439J+26'), "
        "padded coarse OLC ('7JWV4300+'), locality-anchored short OLC ('439J+26, Mandalgarh, Rajasthan'), "
        "DIGIPIN at any level 1..10 ('4T396F42L7' or '4T3 96F4 2L7'), or CoRE Stack handle "
        "('CS-MWS:12_1001@7JWV439J+26')."
    ),
    type=openapi.TYPE_STRING,
    required=False,
)

entity_type_param = openapi.Parameter(
    "entity_type",
    openapi.IN_QUERY,
    description="Named entity type to encode: state, district, tehsil, mws, village, waterbody, or zoi.",
    type=openapi.TYPE_STRING,
    required=False,
)

entity_id_param = openapi.Parameter(
    "entity_id",
    openapi.IN_QUERY,
    description="Identifier for entity_type (e.g. MWS UID, village_id, or waterbody UID).",
    type=openapi.TYPE_STRING,
    required=False,
)

olc_resolutions_param = openapi.Parameter(
    "olc_resolutions",
    openapi.IN_QUERY,
    description="Comma-separated OLC resolutions to compute (2,4,6,8,10,11).",
    type=openapi.TYPE_STRING,
    required=False,
)

digipin_levels_param = openapi.Parameter(
    "digipin_levels",
    openapi.IN_QUERY,
    description="Comma-separated DIGIPIN levels to compute (1..10).",
    type=openapi.TYPE_STRING,
    required=False,
)

adaptive_cover_param = openapi.Parameter(
    "adaptive",
    openapi.IN_QUERY,
    description="Include adaptive multi-resolution weighted quadtree polygon cover (default true).",
    type=openapi.TYPE_BOOLEAN,
    required=False,
)

max_cells_param = openapi.Parameter(
    "max_cells",
    openapi.IN_QUERY,
    description="Maximum weighted cells per resolution/adaptive cover (default 64, max 500).",
    type=openapi.TYPE_INTEGER,
    required=False,
)

location_codes_schema_v2 = {
    "method": "get",
    "operation_id": "get_location_codes_v2",
    "operation_summary": "Encode coordinates or CoRE Stack entities into multi-resolution OLC & DIGIPIN codes",
    "operation_description": """
Encodes a coordinate (``latitude`` & ``longitude``), an existing location ``code``,
or a named CoRE Stack entity (``entity_type`` = ``state|district|tehsil|mws|village|waterbody|zoi``)
into Open Location Codes (Plus Codes, lengths 2..15), official India Post DIGIPINs
(levels 1..10), locality-anchored pasteable strings, CoRE Stack entity handles,
and ordered, area-weighted multi-resolution polygon coverage cells.
""",
    "manual_parameters": [
        latitude_param,
        longitude_param,
        location_code_query_param,
        entity_type_param,
        entity_id_param,
        active_locations_state_filter_param,
        active_locations_district_filter_param,
        olc_resolutions_param,
        digipin_levels_param,
        adaptive_cover_param,
        max_cells_param,
        authorization_param,
    ],
    "responses": {
        200: openapi.Response(description="Success - multi-resolution OLC & DIGIPIN bundle"),
        400: openapi.Response(description="Bad Request - Invalid parameters"),
        401: openapi.Response(description="Unauthorized - Invalid or missing API key"),
        404: openapi.Response(description="Not Found - Entity geometry unavailable"),
    },
    "tags": ["Location Code APIs v2"],
}

batch_location_codes_schema_v2 = {
    "method": "post",
    "operation_id": "batch_location_codes_v2",
    "operation_summary": "Batch encode coordinates, codes, or GeoJSON geometries (up to 500 items)",
    "operation_description": """
Batch-encodes up to **500** coordinate points, existing codes, or GeoJSON
Polygon/MultiPolygon geometries into multi-resolution OLC (Plus Code) and
DIGIPIN bundles with area-weighted, deterministically ordered cells.
""",
    "manual_parameters": [authorization_param],
    "responses": {
        200: openapi.Response(description="Success - ordered batch location code results"),
        400: openapi.Response(description="Bad Request - Missing/empty items or > 500 items"),
        401: openapi.Response(description="Unauthorized - Invalid or missing API key"),
    },
    "tags": ["Location Code APIs v2"],
}

resolve_location_code_schema_v2 = {
    "method": "get",
    "operation_id": "resolve_location_code_v2",
    "operation_summary": "Resolve any OLC, short locality Plus Code, DIGIPIN, or CoRE Stack handle to entities",
    "operation_description": """
Universally decodes an Open Location Code (full or padded coarse), locality-shortened
Plus Code (resolved offline against CoRE Stack SOI boundaries), DIGIPIN (any level 1..10,
continuous or 3-4-3 spaced), CoRE Stack handle (``CS-MWS:...``), or ``lat, lon`` string
into its cell center, bounding box, SOI admin details, containing/intersecting
micro-watersheds and villages (weighted by overlap for coarse codes), nearest
waterbodies, and ready-to-use CoRE Stack API / STAC / Explorer query parameters.
""",
    "manual_parameters": [
        location_code_query_param,
        authorization_param,
    ],
    "responses": {
        200: openapi.Response(description="Success - decoded code and resolved CoRE Stack entities"),
        400: openapi.Response(description="Bad Request - Missing or invalid location code"),
        401: openapi.Response(description="Unauthorized - Invalid or missing API key"),
    },
    "tags": ["Location Code APIs v2"],
}

batch_resolve_location_code_schema_v2 = {
    "method": "post",
    "operation_id": "batch_resolve_location_code_v2",
    "operation_summary": "Batch resolve up to 500 OLC, DIGIPIN, or CoRE Stack codes",
    "operation_description": """
Batch-resolves up to **500** OLCs, locality short Plus Codes, DIGIPINs, or
CoRE Stack handles in a single ``POST`` request.
""",
    "manual_parameters": [authorization_param],
    "responses": {
        200: openapi.Response(description="Success - ordered batch resolved location code results"),
        400: openapi.Response(description="Bad Request - Missing/empty codes or > 500 codes"),
        401: openapi.Response(description="Unauthorized - Invalid or missing API key"),
    },
    "tags": ["Location Code APIs v2"],
}

precompute_recommendations_schema_v2 = {
    "method": "get",
    "operation_id": "get_precompute_recommendations_v2",
    "operation_summary": "List geographies demanded by users that need or triggered precomputation",
    "operation_description": """
Returns the demand-driven auto-precompute queue ordered by request count and
earliest demand timestamp, highlighting geographies where users queried
unprecomputed location codes or CoRE Stack datasets so backend workers can
prepare them within 24 hours.
""",
    "manual_parameters": [
        active_locations_state_filter_param,
        authorization_param,
    ],
    "responses": {
        200: openapi.Response(description="Success - ranked precompute demand recommendations"),
        401: openapi.Response(description="Unauthorized - Invalid or missing API key"),
    },
    "tags": ["Location Code APIs v2"],
}

# Expose optional `code` query parameter on existing v2 lat/lon endpoints in Swagger/ReDoc
for _latlon_schema in (
    admin_by_latlon_schema_v2,
    mws_by_latlon_schema_v2,
    village_by_latlon_schema_v2,
):
    _latlon_schema["manual_parameters"] = list(
        _latlon_schema.get("manual_parameters") or []
    ) + [location_code_query_param]

include_data_query_param = openapi.Parameter(
    "include_data",
    openapi.IN_QUERY,
    description=(
        "Optional boolean (default false): when true, attaches the full one-call "
        "Place Dossier (KYL indicators, precomputed MWS/tehsil datasets, and governance metadata)."
    ),
    type=openapi.TYPE_BOOLEAN,
    required=False,
)

resolve_location_code_schema_v2["manual_parameters"] = list(
    resolve_location_code_schema_v2["manual_parameters"]
) + [include_data_query_param]

dossier_datasets_param = openapi.Parameter(
    "datasets",
    openapi.IN_QUERY,
    description=(
        "Comma-separated tehsil dataset keys to include (default 'all', or 'none' to skip; "
        "alias 'data' also accepted). See /api/v2/data_catalog/ for all dataset keys."
    ),
    type=openapi.TYPE_STRING,
    required=False,
)

dossier_output_format_param = openapi.Parameter(
    "output_format",
    openapi.IN_QUERY,
    description="Output format: 'json' (default) or 'csv' (tidy spreadsheet-ready CSV attachment).",
    type=openapi.TYPE_STRING,
    enum=["json", "csv"],
    required=False,
)

dossier_years_param = openapi.Parameter(
    "years",
    openapi.IN_QUERY,
    description="Optional year filter for annual sheets (e.g. 'latest', '2020-2024', or '2022,2024').",
    type=openapi.TYPE_STRING,
    required=False,
)

dossier_summary_param = openapi.Parameter(
    "summary",
    openapi.IN_QUERY,
    description="Dataset aggregation scope: 'auto' (MWS row when resolved, else tehsil summary), 'mws', or 'tehsil'.",
    type=openapi.TYPE_STRING,
    enum=["auto", "mws", "tehsil"],
    required=False,
)

dossier_include_fortnight_param = openapi.Parameter(
    "include_fortnight",
    openapi.IN_QUERY,
    description="Optional boolean (default false): include 14-day MWS hydrology time series.",
    type=openapi.TYPE_BOOLEAN,
    required=False,
)

dossier_include_coverage_param = openapi.Parameter(
    "include_coverage",
    openapi.IN_QUERY,
    description="Optional boolean (default false): include full weighted multi-resolution polygon grid coverage.",
    type=openapi.TYPE_BOOLEAN,
    required=False,
)

dossier_q_param = openapi.Parameter(
    "q",
    openapi.IN_QUERY,
    description=(
        "Universal fuzzy query: any place name, typo, state, district, tehsil, GP, "
        "village, PIN code, shrid2, mws_id, OLC/Plus Code, short Plus Code + locality, "
        "DIGIPIN, CS-* handle, or 'lat, lon'."
    ),
    type=openapi.TYPE_STRING,
    required=False,
)

place_dossier_schema_v2 = {
    "method": "get",
    "operation_id": "get_place_dossier_v2",
    "operation_summary": "Retrieve a complete one-call CoRE Stack Place Dossier (JSON or CSV)",
    "operation_description": """
Low-cost, single-call CoRE Stack dossier endpoint. Pass **any** location input —
a free-text fuzzy place name or ``q`` query (typo, alias, village, GP, tehsil, district, state, PIN code, ``shrid2``, ``mws_id``),
an India Post **DIGIPIN** (e.g. ``39J 49LL 8T4``), an **Open Location Code (Plus Code)**
(full or locality-shortened like ``439J+26, Mandalgarh, Rajasthan``), a **CoRE Stack handle**
(``CS-MWS:12_1001@...``), ``latitude`` & ``longitude``, or partial/full ``state`` / ``district`` / ``tehsil`` — and receive in **one authenticated request**:

- Multi-resolution OLC & DIGIPIN codes, map-pasteable locality string, and ``CS-*`` handle
- SOI Admin hierarchy, India-WRIS river basin, Micro-Watershed, Village, and nearest Waterbodies
- Single-row KYL ecological/hydrological/socio-economic indicators with units & legends
- Precomputed tehsil datasets filtered to the resolved MWS (or area-weighted tehsil rollup)
- Landscape Explorer deep link, report/layer endpoints, and CoRE Stack CC-BY-SA 4.0 & community governance notices

Pass ``output_format=csv`` to download a clean tidy CSV table directly for Excel, R, or pandas.
Ungenerated geographies gracefully return resolved location codes & admin details while queuing
background precomputation automatically.
""",
    "manual_parameters": [
        dossier_q_param,
        location_code_query_param,
        latitude_param,
        longitude_param,
        active_locations_state_filter_param,
        active_locations_district_filter_param,
        dossier_datasets_param,
        dossier_years_param,
        dossier_summary_param,
        dossier_output_format_param,
        dossier_include_fortnight_param,
        dossier_include_coverage_param,
        authorization_param,
    ],
    "responses": {
        200: openapi.Response(description="Success - Complete Place Dossier (JSON envelope or tidy CSV)"),
        400: openapi.Response(description="Bad Request - Missing/invalid location or filter parameter"),
        401: openapi.Response(description="Unauthorized - Invalid or missing API key"),
    },
    "tags": ["Location Code APIs v2"],
}

batch_place_dossier_schema_v2 = {
    "method": "post",
    "operation_id": "batch_place_dossier_v2",
    "operation_summary": "Batch retrieve one-call Place Dossiers (up to 50 places)",
    "operation_description": """
Accepts either a single dossier query JSON object or ``{"items": [...]}`` (up to **50**
DIGIPINs, Plus Codes, CoRE Stack handles, coordinate objects, or admin entity objects)
and returns ordered Place Dossiers with partial error isolation.
""",
    "manual_parameters": [authorization_param],
    "responses": {
        200: openapi.Response(description="Success - Single or batched Place Dossiers"),
        400: openapi.Response(description="Bad Request - Invalid body or > 50 items"),
        401: openapi.Response(description="Unauthorized - Invalid or missing API key"),
    },
    "tags": ["Location Code APIs v2"],
}

catalog_dataset_param = openapi.Parameter(
    "dataset",
    openapi.IN_QUERY,
    description="Optional comma-separated dataset keys to inspect full variable definitions and units.",
    type=openapi.TYPE_STRING,
    required=False,
)

catalog_search_param = openapi.Parameter(
    "search",
    openapi.IN_QUERY,
    description="Optional case-insensitive fuzzy keyword search across dataset names, variable names, descriptions, and units.",
    type=openapi.TYPE_STRING,
    required=False,
)

catalog_detail_param = openapi.Parameter(
    "detail",
    openapi.IN_QUERY,
    description="'summary' (default compact index) or 'full' (include all variable definitions).",
    type=openapi.TYPE_STRING,
    enum=["summary", "full"],
    required=False,
)

data_catalog_schema_v2 = {
    "method": "get",
    "operation_id": "get_data_catalog_v2",
    "operation_summary": "Browse and search CoRE Stack's dataset, variable, and unit data dictionary",
    "operation_description": """
Self-describing catalog exposing every CoRE Stack tehsil dataset, KYL indicator,
waterbody metric, variable description, and unit from ``public_api/data_dictionary/``.
Returns a compact summary index by default; pass ``dataset=...`` or ``search=...``
to fetch exact variable metadata on demand without loading large tool schemas.
""",
    "manual_parameters": [
        catalog_dataset_param,
        catalog_search_param,
        catalog_detail_param,
        authorization_param,
    ],
    "responses": {
        200: openapi.Response(description="Success - CoRE Stack dataset and variable catalog"),
        401: openapi.Response(description="Unauthorized - Invalid or missing API key"),
    },
    "tags": ["Location Code APIs v2"],
}

search_q_param = openapi.Parameter(
    "q",
    openapi.IN_QUERY,
    description=(
        "Universal query across India: place name/typo/alias, PIN code, shrid2, mws_id, "
        "OLC/Plus Code, short Plus Code + locality, DIGIPIN, CS-* handle, lat/lon, "
        "spatial phrase ('schools within 5 km of Mandalgarh'), or dataset intent ('PM2.5 in Ananthapur')."
    ),
    type=openapi.TYPE_STRING,
    required=False,
)
search_types_param = openapi.Parameter(
    "types",
    openapi.IN_QUERY,
    description="Optional comma-separated entity types: state,district,tehsil,gram_panchayat,village,pincode,mws,waterbody,basin,sub_basin,facility,pipeline.",
    type=openapi.TYPE_STRING,
    required=False,
)
search_near_param = openapi.Parameter(
    "near",
    openapi.IN_QUERY,
    description="Optional spatial anchor place name or code for radial filtering/ranking.",
    type=openapi.TYPE_STRING,
    required=False,
)
search_radius_param = openapi.Parameter(
    "radius_km",
    openapi.IN_QUERY,
    description="Optional radial search radius in kilometers (default 10 km when 'near' or lat/lon given).",
    type=openapi.TYPE_NUMBER,
    required=False,
)
search_bbox_param = openapi.Parameter(
    "bbox",
    openapi.IN_QUERY,
    description="Optional bounding box filter: minx,miny,maxx,maxy (WGS84).",
    type=openapi.TYPE_STRING,
    required=False,
)
search_limit_param = openapi.Parameter(
    "limit",
    openapi.IN_QUERY,
    description="Maximum results to return (1..100, default 15).",
    type=openapi.TYPE_INTEGER,
    required=False,
)

search_schema_v2 = {
    "method": "get",
    "operation_id": "search_v2",
    "operation_summary": "Pan-India fuzzy, phonetic, alias, location-code, ID, and geospatial search",
    "operation_description": """
Unified Pan-India search across 940k+ administrative units (states, districts, tehsils, Gram Panchayats,
villages, urban SHRID2s), river basins, PIN codes, micro-watersheds, waterbodies, facilities, and CoRE Stack / SHRUG pipelines.
Publicly accessible for Landscape Explorer / GeoLibre interactive map clients with optional ``X-API-Key`` attribution.
""",
    "manual_parameters": [
        search_q_param,
        search_types_param,
        active_locations_state_filter_param,
        active_locations_district_filter_param,
        search_near_param,
        search_radius_param,
        search_bbox_param,
        openapi.Parameter(
            "view_bbox",
            openapi.IN_QUERY,
            description="Soft active map viewport bounds [min_lon,min_lat,max_lon,max_lat] used for R-tree local recall, zoom-adaptive ranking, and in_view tagging.",
            type=openapi.TYPE_STRING,
            required=False,
        ),
        openapi.Parameter(
            "bias_lat",
            openapi.IN_QUERY,
            description="Viewport center latitude used for spatial proximity ranking and deictic/category viewport queries.",
            type=openapi.TYPE_NUMBER,
            required=False,
        ),
        openapi.Parameter(
            "bias_lon",
            openapi.IN_QUERY,
            description="Viewport center longitude used for spatial proximity ranking and deictic/category viewport queries.",
            type=openapi.TYPE_NUMBER,
            required=False,
        ),
        openapi.Parameter(
            "zoom",
            openapi.IN_QUERY,
            description="Current map zoom level used to scale viewport spatial boost and nearby search radius.",
            type=openapi.TYPE_NUMBER,
            required=False,
        ),
        openapi.Parameter(
            "search_scope",
            openapi.IN_QUERY,
            description="Viewport scoping mode: 'auto' (smart map + pan-India default), 'view' (strictly in map view), 'nearby' (map view + cross-border surrounding halo), or 'india' (unbiased pan-India).",
            type=openapi.TYPE_STRING,
            enum=["auto", "view", "nearby", "india"],
            required=False,
        ),
        openapi.Parameter(
            "soft_scope",
            openapi.IN_QUERY,
            description="When true, passive state/district/tehsil context acts as a gentle boost without penalizing cross-border nearby places.",
            type=openapi.TYPE_BOOLEAN,
            required=False,
        ),
        search_limit_param,
    ],
    "responses": {
        200: openapi.Response(description="Success - Ranked search results, nearby entities, and pipeline matches"),
        400: openapi.Response(description="Bad Request - Invalid coordinates, bbox, or limit"),
    },
    "tags": ["Location Code APIs v2"],
}

search_post_schema_v2 = {
    "method": "post",
    "operation_id": "search_post_v2",
    "operation_summary": "Pan-India universal search via JSON POST body",
    "operation_description": search_schema_v2["operation_description"],
    "responses": search_schema_v2["responses"],
    "tags": ["Location Code APIs v2"],
}

nearby_schema_v2 = {
    "method": "get",
    "operation_id": "nearby_v2",
    "operation_summary": "Find villages, GPs, MWS, waterbodies, PIN codes, and facilities near any point",
    "operation_description": "Returns CoRE Stack entities within ``radius_km`` of ``lat,lon`` (or a resolved ``code`` / ``q`` / ``near`` anchor), ordered by geodesic distance.",
    "manual_parameters": [
        openapi.Parameter("lat", openapi.IN_QUERY, description="Latitude (-90..90)", type=openapi.TYPE_NUMBER, required=False),
        openapi.Parameter("lon", openapi.IN_QUERY, description="Longitude (-180..180)", type=openapi.TYPE_NUMBER, required=False),
        search_radius_param,
        search_q_param,
        search_types_param,
        search_limit_param,
    ],
    "responses": {
        200: openapi.Response(description="Success - Ranked nearby CoRE Stack entities"),
        400: openapi.Response(description="Bad Request - Missing/invalid coordinates or anchor"),
    },
    "tags": ["Location Code APIs v2"],
}

nearby_post_schema_v2 = {
    "method": "post",
    "operation_id": "nearby_post_v2",
    "operation_summary": "Find nearby CoRE Stack entities via JSON POST body",
    "operation_description": nearby_schema_v2["operation_description"],
    "responses": nearby_schema_v2["responses"],
    "tags": ["Location Code APIs v2"],
}
