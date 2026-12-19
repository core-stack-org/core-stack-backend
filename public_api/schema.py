from drf_yasg.generators import OpenAPISchemaGenerator


PUBLIC_API_TAGS = [
    {
        "name": "Auth APIs",
        "description": (
            "Create a session, then create an API key. Login returns a JWT. "
            "Generate API Key returns the `X-API-Key` used on Dataset and "
            "Waterbody routes."
        ),
    },
    {
        "name": "Dataset APIs v1",
        "description": (
            "Raw JSON for existing integrations. Geometry routes return a "
            "FeatureCollection. Errors are `{\"error\": \"...\"}`."
        ),
    },
    {
        "name": "Dataset APIs v2",
        "description": (
            "Same resources under `/api/v2/`, wrapped as "
            "`{status, error_message, request, data}` (where `request` echoes "
            "the sanitized query parameters). Filter or aggregate tehsil sheets "
            "with `data=`, `summary=tehsil`, `fields=`, `years=`, `mws_id=`, "
            "`limit=`/`offset=`, and `compact=true`; discover Pan-India tehsils, "
            "coverage, and state-wide rollups with `list_tehsils`, "
            "`get_dataset_coverage`, and `get_state_summary`; discover river "
            "basins, sub-basins, and their overlapping tehsils/MWSes with "
            "`list_basins` and `describe_basin`; resolve single or batched "
            "(POST, up to 500 points) lat/lon coordinates per entity via "
            "`get_admin_details_by_latlon`, `get_mwsid_by_latlon`, "
            "`get_villageid_by_latlon`, and `get_waterbodies_by_latlon`; "
            "filter app-enabled "
            "locations with `state`, `district`, or `tehsil`. Prefer regular "
            "tabular/summary routes over `get_*_geometries` and "
            "`get_generated_layer_urls` unless polygons or raw GIS layers are "
            "strictly required."
        ),
    },
    {
        "name": "Waterbody APIs v1",
        "description": (
            "Remotely sensed surface waterbodies for a tehsil (optionally "
            "filtered by waterbody UID(s))."
        ),
    },
    {
        "name": "Waterbody APIs v2",
        "description": (
            "Same waterbody resources under `/api/v2/`, wrapped as "
            "`{status, error_message, data}` with field units."
        ),
    },
    {
        "name": "Location Code APIs v2",
        "description": (
            "Open Location Codes (Plus Codes), official India Post DIGIPINs, "
            "CoRE Stack entity handles (`CS-MWS:...`), multi-resolution "
            "area-weighted polygon coverage, one-call place dossiers "
            "(`place_dossier` with JSON or CSV export), self-describing "
            "`data_catalog`, and demand-driven `precompute_recommendations`."
        ),
    },
]

_ALLOWED_TAGS = {tag["name"] for tag in PUBLIC_API_TAGS}


def _operation_tags(operation):
    if operation is None:
        return []
    if isinstance(operation, dict):
        return operation.get("tags") or []
    return getattr(operation, "tags", None) or []


class PublicAPISchemaGenerator(OpenAPISchemaGenerator):
    """Keep ReDoc limited to Auth plus the four public API groups."""

    def get_schema(self, request=None, public=False):
        schema = super().get_schema(request=request, public=public)
        paths = schema.get("paths") or {}
        filtered = {}
        for path, operations in paths.items():
            if not isinstance(operations, dict):
                continue
            kept = {}
            for method, operation in operations.items():
                if str(method).startswith("x-"):
                    kept[method] = operation
                    continue
                if any(tag in _ALLOWED_TAGS for tag in _operation_tags(operation)):
                    kept[method] = operation
            if any(not str(method).startswith("x-") for method in kept):
                filtered[path] = kept
        schema["paths"] = filtered
        schema["tags"] = list(PUBLIC_API_TAGS)
        return schema
