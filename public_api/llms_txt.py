"""
Public plain-text `/llms.txt` endpoint for CoRE Stack.

Provides a compact (~3 KB) Markdown guide so developers, researchers, scripts,
spreadsheets, and coding assistants can fetch everything CoRE Stack offers in
1-2 deterministic HTTP requests using DIGIPIN, Open Location Codes (Plus Codes),
CoRE Stack handles, `place_dossier`, and `data_catalog` — without requiring a
heavy, token-expensive stateful MCP server — while preserving `X-API-Key`
attribution, demand-driven precomputation, and community data governance.
"""

from django.http import HttpResponse


LLMS_TXT_CONTENT = """# CoRE Stack Public API — Direct Low-Cost Data Access Guide

> CoRE Stack (https://core-stack.org) is a collaborative digital public good for
> natural resource management (NRM) and socio-ecological planning across India.
> You do **not** need a stateful MCP server or multi-turn LLM tool loop to pull
> complete CoRE Stack intelligence. Almost every workflow takes **1-2 direct HTTP calls**.

## Base URL & Authentication

- Base URL: `https://geoserver.core-stack.org`
- Header required on `/api/v2/*`: `X-API-Key: <your-api-key>`
- Get a key at `https://dashboard.core-stack.org/` or via `POST /api/v1/auth/login/` -> `POST /api/v1/generate_api_key/`.
- Interactive docs: `/redoc/` and `/swagger.json`

## 1-Call Pattern: Everything for Any Location (`place_dossier`)

Pass **any** single identifier people actually use in the field:
- India Post **DIGIPIN** (e.g. `39J 49LL 8T4` or coarse prefix `39J49`)
- **Open Location Code (Plus Code)** — full (`7JWVJ6F7+46`) or locality-shortened (`439J+26, Mandalgarh, Rajasthan`)
- **CoRE Stack Entity Handle** (`CS-MWS:12_1001@7JWV439J+26`, `CS-VIL:...`, `CS-TEH:...`)
- Raw coordinates (`latitude=...&longitude=...`)
- Any free-text place/fuzzy query (`q=Mandlgarh, Bhilwara`, `q=Ananthapur`, `q=Kurseong`, village, GP, 6-digit PIN `110001`, or `shrid2`)
- Full or partial admin / entity names (`state=...&district=...&tehsil=...&mws_id=...`)

### Examples (curl)

```bash
# 0. Universal Pan-India search (no API key required; optional X-API-Key attribution)
curl "https://geoserver.core-stack.org/api/v2/search/?q=schools+within+5+km+of+Mandalgarh"

# 1. Full JSON dossier for a DIGIPIN (Admin, Basin, MWS, Village, Waterbodies, KYL, Datasets, Links)
curl -H "X-API-Key: $CORESTACK_API_KEY" \\
  "https://geoserver.core-stack.org/api/v2/place_dossier/?code=39J+49LL+8T4&years=latest"

# 2. Direct spreadsheet-ready tidy CSV download (open straight in Excel, R, or pandas)
curl -H "X-API-Key: $CORESTACK_API_KEY" \\
  "https://geoserver.core-stack.org/api/v2/place_dossier/?code=439J%2B26,+Mandalgarh,+Rajasthan&output_format=csv" \\
  -o place_dossier.csv

# 3. Batch up to 50 places in one POST call
curl -X POST -H "X-API-Key: $CORESTACK_API_KEY" -H "Content-Type: application/json" \\
  -d '{"years":"latest","items":["39J 49LL 8T4",{"state":"Rajasthan","district":"Bhilwara","tehsil":"Mandalgarh"}]}' \\
  "https://geoserver.core-stack.org/api/v2/place_dossier/"
```

### Zero-Dependency Python CLI

If you have the CoRE Stack repo (pure Python stdlib, no extra installs needed):

```bash
python -m utilities.corestack_cli encode --lat 28.622788 --lon 77.213033
python -m utilities.corestack_cli search "Ananthapur"
python -m utilities.corestack_cli dossier "39J 49LL 8T4" --years latest --out dossier.json
python -m utilities.corestack_cli dossier "Mandlgarh, Bhilwara" --format csv --out place.csv
python -m utilities.corestack_cli catalog --search drought
```

## Key Public API v2 Endpoints

- `GET/POST /api/v2/search/` & `GET/POST /api/v2/nearby/` — Pan-India Indic fuzzy, phonetic, alias, OLC/DIGIPIN/CS-*, coordinate, `shrid2`, PIN, waterbody, facility, and pipeline search (`AllowAny`, optional `X-API-Key`).
- `GET/POST /api/v2/place_dossier/` — Complete single-call place bundle (JSON or `output_format=csv`), accepting `q=`, `code=`, `latitude`/`longitude`, or full/partial `state`/`district`/`tehsil`/`mws_id`, with `datasets=`, `fields=`, `years=`, `summary=auto|mws|tehsil`, `include_fortnight=true`, `include_coverage=true`.
- `GET /api/v2/data_catalog/` — Self-describing dataset, variable, and unit catalog (compact summary by default; filter with `?dataset=...` or fuzzy/synonym `?search=...`).
- `GET/POST /api/v2/resolve_location_code/` — Decode any OLC, short Plus Code + locality, DIGIPIN (levels 1..10), or `CS-*` handle into entities, coarse-cell overlap weights, and query links (pass `include_data=true` to attach dossier).
- `GET/POST /api/v2/location_codes/` — Encode points, named entities (`state|district|tehsil|mws|village|waterbody|zoi`), or GeoJSON polygons into ordered, area-weighted multi-resolution OLC & DIGIPIN cells.
- `GET /api/v2/list_tehsils/` — List Pan-India SOI tehsils, MWS counts, and dataset availability flags.
- `GET /api/v2/get_state_summary/` — One area-weighted row per tehsil across an entire state or district.
- `GET /api/v2/get_tehsil_data/` — Tabular tehsil sheets (`data=`, `summary=tehsil`, `mws_id=`, `fields=`, `years=`, `compact=true`).
- `GET /api/v2/list_basins/` & `GET /api/v2/describe_basin/` — India-WRIS river basins and sub-basins.
- `GET /api/v2/precompute_recommendations/` — Geographies automatically queued for background precomputation when queried before generation.

## Live Pan-India Multilevel Socio-Environmental Layers (Zoom-Aware)

Six multilevel datasets (compiled from primary scientific sources via SHRUG v2.2) are included automatically in `/api/v2/place_dossier/` under `multilevel_indicators` (JSON & CSV, toggle via `include_multilevel=true|false`), cataloged in `/api/v2/data_catalog/`, and available as on-demand multilevel GeoPackages across `country`, `state`, `district`, `tehsil`/`block`, `gp`, `mws`, `village`, `bbox`, `zoom`, `DIGIPIN`, or `OLC/Plus Code`:

- `POST /api/v1/generate_pm25/` — Annual surface PM2.5 (`1998-2020`, `ug/m3`), NAAQS/WHO exceedances, and trends.
- `POST /api/v1/generate_rwi/` — 2021 Relative Wealth Index (`dimensionless`) and 30 m HRSL population density (`persons/km2`).
- `POST /api/v1/generate_viirs_nightlights/` — Annual VIIRS night-time lights (`2012-2023`, `nW/cm2/sr`).
- `POST /api/v1/generate_vcf_forest/` — MODIS VCF 250 m historical tree canopy cover (`2001-2020`, `percent`).
- `POST /api/v1/generate_secc_consumption/` — SECC 2012 rural and urban consumption (`INR/year`) and Tendulkar poverty rates.
- `POST /api/v1/generate_economic_census/` — Sixth Economic Census (`2013`) non-farm firms, workers, and female ownership shares.
- `POST /api/v1/generate_abp_block_scorecard/` — NITI Aayog Aspirational Blocks Programme (ABP) 513-block KPI scorecard & Antyodaya-style MiniBatchKMeans clusters across 11 sub-categories, 5 themes, and 4 archetypes (sparse: Aspirational Blocks only).
- `POST /api/v1/generate_abp_block_trajectory/` — ABP 14-quarter progress (`2023-2026`), 13-quarter Composite Scores, 12-quarter Delta Ranks & Zones, OLS slopes, and momentum clusters (sparse: Aspirational Blocks only).
- `POST /api/v1/generate_abp_district_profile/` — Pan-India 765-district NITI Aayog development profile (PMJAY, NFHS-5, RHS, UDISE+, SBM, JJM, CGWB, Mission Antyodaya), 112 Aspirational District flags, and MiniBatchKMeans clusters.

All nine endpoints keep full detail by default (`detail_level="full"`) and support runtime trimming via `detail_level="compact"`, `years`, `quarters`, `theme`, `only_aspirational`, `stats`, `categories`, `sector`, `include_error_metrics`, `include_industry_breakdown`, and `include_location_codes=true`.

## Important Rules & Data Governance

1. **Prefer tabular & dossier endpoints** (`place_dossier`, `get_tehsil_data`, `get_state_summary`, `list_tehsils`) over raw geometry downloads (`get_*_geometries`, `get_generated_layer_urls`) unless map rendering or custom GIS polygons are explicitly needed.
2. **Multi-tehsil MWS overlap**: A tehsil includes all overlapping micro-watersheds. When aggregating across multiple tehsils (district/state analysis), always de-duplicate by unique `uid` / `mws_id`.
3. **Licensing & community ownership**:
   - Secondary datasets are openly published under **CC-BY-SA 4.0**; CoRE Stack software is **AGPL-3.0**.
   - Primary community datasets (Commons Connect resource mapping and NRM demands) belong to the respective **village Gram Sabha / community**; respect community consent, usage restrictions, and facilitator/steward acknowledgement.
4. **Demand-driven coverage**: Querying an ungenerated geography via `place_dossier` or dataset routes still returns resolved location codes & admin details and automatically records demand so CoRE Stack workers can precompute it.
"""


def llms_txt_view(request):
    """Serve CoRE Stack's compact public `/llms.txt` guide."""
    if request.method not in ("GET", "HEAD"):
        return HttpResponse("Method not allowed.", status=405, content_type="text/plain; charset=utf-8")
    resp = HttpResponse(LLMS_TXT_CONTENT, content_type="text/plain; charset=utf-8")
    resp["Cache-Control"] = "public, max-age=3600"
    return resp
