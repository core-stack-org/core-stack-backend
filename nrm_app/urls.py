"""
URL configuration for nrm_app project.

The `urlpatterns` list routes URLs to views. For more information please see:
    https://docs.djangoproject.com/en/4.2/topics/http/urls/
Examples:
Function views
    1. Add an import:  from my_app import views
    2. Add a URL to urlpatterns:  path('', views.home, name='home')
Class-based views
    1. Add an import:  from other_app.views import Home
    2. Add a URL to urlpatterns:  path('', Home.as_view(), name='home')
Including another URLconf
    1. Import the include() function: from django.urls import include, path
    2. Add a URL to urlpatterns:  path('blog/', include('blog.urls'))
"""

from django.contrib import admin
from django.urls import path, include
from rest_framework import permissions
from drf_yasg.views import get_schema_view
from drf_yasg import openapi
from bot_interface.api import whatsapp_webhook
from public_api.llms_txt import llms_txt_view
from public_api.schema import PublicAPISchemaGenerator


_PUBLIC_API_REDOC_DESCRIPTION = """
The Core Stack API is organized around REST. It uses predictable URLs, query parameters or JSON bodies, JSON responses, and standard HTTP status codes.

# Authentication

Authenticate Dataset and Waterbody requests with an API key:

```
X-API-Key: <your-api-key>
```

1. `POST /api/v1/auth/login/` with `username` and `password` — returns a JWT `access` token.
2. `POST /api/v1/generate_api_key/` with `Authorization: Bearer <access>` — returns `data.api_key`.
3. Send that key as `X-API-Key` on every subsequent request.

You can also create a key at [dashboard.core-stack.org](https://dashboard.core-stack.org/).

# Base URL

`https://geoserver.core-stack.org`

| Version | Prefix | Response | Use |
| --- | --- | --- | --- |
| **v1** | `/api/v1/` | Raw JSON. Errors: `{"error": "..."}`. | Existing integrations |
| **v2** | `/api/v2/` | `{status, error_message, request, data}` | New integrations |

v2 tehsil sheets accept `data=croppingdrought_kharif,stream_order`, plus optional `summary=tehsil` (area-weighted tehsil rollup), `fields=`, `years=` (e.g. `2020-2024`, `2022,2024`, or `latest`), `mws_id=`, `limit=` / `offset=` (lockstep multi-dataset paging), and `compact=true` (omits duplicate per-row unit dicts and hoists shared `annual.time` into `tehsil_time`). Use `get_state_summary` for one area-weighted row per tehsil across an entire state. v2 app-enabled locations (`get_active_locations`) accept optional `state`, `district`, and `tehsil`. Geometry `data` is a GeoJSON FeatureCollection you can open in QGIS.

# First request

0. **Universal Pan-India Search & Spatial Discovery** (`search`, `nearby`) — `GET/POST /api/v2/search/` and `/api/v2/nearby/` (`AllowAny`, optional `X-API-Key`) resolve any Indian place or spelling variant (`Ananthapur`, `Kurseong`, `Bandipora`, `Mandlgarh`), DIGIPIN, Plus Code (OLC), `CS-*` handle, `lat,lon`, `shrid2`, 6-digit PIN code, Gram Panchayat, village, river basin, facility, or spatial phrase (`"schools within 5 km of Mandalgarh"`), plus CoRE Stack datasets/pipelines (`"PM2.5 in Ananthapur"`).
1. **List tehsils and dataset availability** (`list_tehsils`) — list every SOI tehsil in a state (or district) with its ID, micro-watershed count, and boolean availability flags for every dataset.
2. **List and describe river basins** (`list_basins`, `describe_basin`) — list all India-WRIS river basins and sub-basins, or describe any basin/sub-basin (with fuzzy name matching) including its overlapping SOI tehsils, dataset availability, and optional deduplicated micro-watersheds.
3. **Retrieve state summary** (`get_state_summary`) — fetch one server-side area-weighted aggregated row per tehsil across a whole state (or district) for one dataset, with optional `fields=` and `years=`.
3. **Check dataset coverage** (`get_dataset_coverage`) — cheaply check whether a specific dataset exists across a state's tehsils or Pan-India without downloading dataset payloads.
4. **Resolve coordinates or location codes by entity** (`get_admin_details_by_latlon`, `get_mwsid_by_latlon`, `get_villageid_by_latlon`, `get_waterbodies_by_latlon`) — use `GET` with `latitude`/`longitude` or a location `code` (Open Location Code / Plus Code, locality short Plus Code, or DIGIPIN) for a single point, or `POST` with `{"points": [...]}` (up to 500 points/codes per call) for batch resolution.
5. **One-call Place Dossier & Data Catalog** (`place_dossier`, `data_catalog`, `/llms.txt`) — pass **any** free-text place/fuzzy query (`q=`), DIGIPIN, Open Location Code (Plus Code), CoRE Stack handle (`CS-MWS:...`), lat/lon, or full/partial `state`/`district`/`tehsil` to `place_dossier` and get everything (codes, Admin, Basin, MWS, Village, Waterbodies, KYL & multilevel socio-environmental indicators, filtered datasets, Explorer links, and governance metadata) in **one request** as JSON or tidy CSV (`output_format=csv`) — no multi-turn MCP loop required. Browse all variable definitions and units with fuzzy/synonym `data_catalog` (`?search=`) or read the compact guide at `/llms.txt`.
6. **Encode and resolve Open Location Codes (Plus Codes) & DIGIPIN** (`location_codes`, `resolve_location_code`, `precompute_recommendations`) — encode coordinates or polygons (`state`, `district`, `tehsil`, `mws`, `village`, `waterbody`, `zoi`) into multi-resolution ordered & area-weighted OLC and DIGIPIN cells, locality-pasteable strings, and queryable CoRE Stack entity handles (`CS-MWS:...`), or resolve any code back to matching CoRE Stack entities and STAC/Explorer query templates (pass `include_data=true` to include the full dossier). Geographies accessed before precomputation are automatically queued for background precomputation.
6. **List tehsil datasets** or **List MWS geometries** — query any Pan-India tehsil with pre-generated data using those place names (pass `summary=tehsil` for tehsil-level rollups; pass `include_codes=true` on geometry routes for full multi-resolution OLC & DIGIPIN polygon coverage).
7. **List app-enabled locations** (`get_active_locations`) — optional list of tehsils enabled on the CoRE Stack app / Know Your Landscape (KYL) interface (**not** a dataset coverage list; Pan-India tehsils beyond this list also have generated data).

# Prefer tabular APIs over geometries, layers, and reports

Use the regular tabular and summary APIs (`list_tehsils`, `get_state_summary`, `get_dataset_coverage`, `get_tehsil_data`, `get_mws_data`, `get_mws_kyl_indicators`, `get_waterbodies_data_by_admin`, `get_waterbodies_by_latlon`, `get_admin_details_by_latlon`, `get_mwsid_by_latlon`) whenever possible — **do not** fetch geometries (`get_mws_geometries`, `get_village_geometries`, `get_waterbody_geometries`) or download raw GIS layers (`get_generated_layer_urls`) to run spatial operations unless actual map rendering or custom geometry computation is strictly necessary. Likewise, `get_mws_report` returns a human-readable HTML/PDF report for domain experts; use the tabular APIs above for actual data.

The regular APIs already expose village names, tehsil/district/state names, pre-computed areas and indicators, and relational links between micro-watersheds, villages/Gram Panchayats (`mws_intersect_villages`, `village_gp`), and waterbodies (`mws_intersect_swb`, `MWS_UID` on waterbody records). LLM/MCP agents in particular should stay on the regular tabular/summary endpoints unless the user explicitly asks for polygons, GIS files, or map visualization.

# Multi-tehsil analysis & overlapping MWS boundaries

A tehsil includes **all overlapping micro-watersheds (MWSes)**, so MWSes that straddle a tehsil boundary appear in adjacent tehsils as well. When aggregating or analysing data beyond a single tehsil (for example, at district or state scale), **de-duplicate overlapping MWSes using their unique MWS ID (`uid` / `mws_id`)**.

To request a new tehsil, use the [Geospatial Data Request Form](https://docs.google.com/forms/d/e/1FAIpQLSesYshZg_HmNc0FgF-JSBye-AeN6mdyrhF2cjGmqLYeD7WgZA/viewform).
"""

schema_view = get_schema_view(
    openapi.Info(
        title="CoRE Stack APIs",
        default_version="public",
        description=_PUBLIC_API_REDOC_DESCRIPTION,
        terms_of_service="",
        contact=openapi.Contact(email="support@core-stack.org"),
        license=openapi.License(name="CC BY 4.0"),
    ),
    public=True,
    permission_classes=(permissions.AllowAny,),
    generator_class=PublicAPISchemaGenerator,
)

urlpatterns = [
    path("admin/", admin.site.urls),
    path("api/v1/", include("geoadmin.urls")),
    path("api/v1/", include("computing.urls")),
    path("api/v1/", include("plans.urls")),
    path("api/v1/", include("dpr.urls")),
    path("api/v1/", include("stats_generator.urls")),
    path("api/v1/", include("organization.urls")),
    path("api/v1/", include("users.urls")),
    path("api/v1/", include("projects.urls")),
    path("api/v1/", include("plantations.urls")),
    path("api/v1/", include("public_api.urls")),
    path("api/v2/", include("public_api.urls_v2")),
    path("api/v1/", include("gee_computing.urls")),
    path("api/v1/", include("community_engagement.urls")),
    path("api/v1/", include("bot_interface.urls"), name="whatsapp_webhook"),
    path("api/v1/", include("waterrejuvenation.urls")),
    path("api/v2/", include("waterrejuvenation.urls_v2")),
    path("api/v1/", include("moderation.urls")),
    # Status page
    path("status/", include("status_monitor.urls")),
    # Public low-token / zero-MCP discovery guide
    path("llms.txt", llms_txt_view, name="llms-txt"),
    path("api/v2/llms.txt", llms_txt_view, name="llms-txt-v2"),
    # Swagger Doc
    path(
        "swagger<format>/", schema_view.without_ui(cache_timeout=0), name="schema-json"
    ),
    path(
        "swagger/",
        schema_view.with_ui("swagger", cache_timeout=0),
        name="schema-swagger-ui",
    ),
    path("redoc/", schema_view.with_ui("redoc", cache_timeout=0), name="schema-redoc"),
    path("", schema_view.with_ui("redoc", cache_timeout=0), name="schema-redoc"),
]
