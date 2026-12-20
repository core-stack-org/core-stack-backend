# Pan-India Fuzzy Geospatial Search Architecture and Reference

CoRE Stack provides a unified, offline-first Pan-India fuzzy, phonetic, alias, location-code, ID, and geospatial search engine backed by SQLite FTS5, an R-tree spatial index, and Indic phonetic normalization. Every query resolves deterministically with zero runtime LLM cost and `<15 ms` average warm-cache latency.

## 1. Architecture and Data Budget

The search index lives at `data/base_resources/search/cs_pan_india_fuzzy_gazetteer.sqlite` (resolved through [utilities/fuzzy_search/gazetteer.py](../../utilities/fuzzy_search/gazetteer.py)) and ships with an automatic in-memory and GPKG fallback when the SQLite file is absent.

| Metric | Value | Notes |
| :--- | :---: | :--- |
| Indexed entities (`entities`) | `1,067,868` | States (`36`), districts (`735`), tehsils (`4,660`), GPs (`255,500`), villages (`659,586`), named waterbodies (`123,521`, 100% indexed with OLC & DIGIPIN), PIN codes (`23,623`), basins (`24`), sub-basins (`97`), MWS (`20`), pipelines (`66`). |
| ID lookup keys (`entity_id_lookup`) | `2,753,182+` | `shrid2`, census village/GP/tehsil/district codes, `mws_id`, `pincode`, `waterbody_id`, and `CS-*` keys. |
| Urban SHRID2 entries | `29,180` | Urban towns/wards indexed alongside `630,406` rural `cs_admin_standard.gpkg` polygons. |
| Average warm-cache latency | `~14.5 ms` | Sub-20 ms FTS5 + R-tree + RapidFuzz scoring with zero external network calls or LLM tokens. |

### Core Modules (`utilities/fuzzy_search/`)

| Module | Responsibility |
| :--- | :--- |
| [utilities/fuzzy_search/normalizer.py](../../utilities/fuzzy_search/normalizer.py) | Unicode-to-ASCII folding (`to_ascii`), census suffix stripping (`(CT)`, `(M Corp)`), bidirectional state/place alias expansion (`INDIA_PLACE_ALIASES`, `STATE_ALIAS_GROUPS`), Indic phonetic folding (`fold_indic_phonetic`), ordinal extraction (`extract_numeric_tokens`), and generic-toponym blocking (`is_generic_toponym`). |
| [utilities/fuzzy_search/query_parser.py](../../utilities/fuzzy_search/query_parser.py) | Classifies free-text queries into `coordinates`, `location_code`, `domain_id`, `spatial_phrase`, `pipeline_intent`, or hierarchical `text` (`parse_universal_query`). |
| [utilities/fuzzy_search/scorer.py](../../utilities/fuzzy_search/scorer.py) | Computes hybrid lexical + phonetic + hierarchy + spatial scores (`score_string_similarity`, `score_hybrid_candidate`), enforces ordinal conflict and short-string guards, and assigns confidence/margins (`assign_confidence_and_margins`). |
| [utilities/fuzzy_search/gazetteer.py](../../utilities/fuzzy_search/gazetteer.py) | Loads small admin/basin/pipeline tiers in memory, queries `entities_fts` and `entities_rtree` for large tables, supports runtime MWS/waterbody overlay registration (`register_runtime_entities`), and falls back cleanly when the SQLite file is absent. |
| [utilities/fuzzy_search/engine.py](../../utilities/fuzzy_search/engine.py) | Orchestrates `search_anything`, `search_nearby`, and `resolve_admin_hierarchy_fuzzy`, attaching location codes, nearby context, and pipeline intents. |
| [utilities/fuzzy_search/__init__.py](../../utilities/fuzzy_search/__init__.py) | Public Python package exports. |

## 2. Supported Query Modalities

1. **Names, Indic Transliterations, and Historical Aliases**:
   - Resolves spelling variations and historical renames in both directions: `Anantapur` -> `ANANTHAPUR`, `Kurseong` -> `Karsiyang`, `Bandipora` -> `BANDIPURA`, `Ahmednagar` -> `AHAMADNAGAR`, `Orissa` -> `Odisha`, `Bhim Bujurg` -> `Bhim Buzurg`.
   - **Ordinal Guard**: Numeric and Roman-numeral ordinals are extracted and protected so `Amritsar 1` and `Amritsar 2` (or `Ward 3` and `Ward 8`) never cross-match.
   - **Generic Toponym Blocking**: Non-distinct labels (`RF`, `Reserved Forest`, `Uninhabited`, `River`, `7 Q`) are blocked from fuzzy matching.
2. **Open Location Codes (OLC / Plus Codes)**:
   - Full 10–11 character Plus Codes (`7JWVJ6F7+46`) and short Plus Codes paired with a fuzzy locality (`"439J+26, Mandlgarh"` -> `7JQQ439J+26`).
3. **India Post DIGIPIN (Levels 1–10)**:
   - Supports coarse cells (`DIGIPIN: 3`, `DIGIPIN: 39J49`, levels 1–8 with `is_coarse=true`) and high-precision cells (`levels 9–10`, e.g., `39J-49L-L8T4` and `33L-2PM-2J5F`, ~3.8 m at L10).
4. **CoRE Stack Entity Handles (`CS-*`)**:
   - Resolves handles such as `CS-MWS:12_312558@7MP964CX+WJ` directly to the indexed entity and its spatial anchor.
5. **Coordinates and Automatic `lon,lat` Swap Detection**:
   - Accepts decimal pairs (`28.622788, 77.213033`), DMS (`24°16'48"N 87°15'00"E`), `geo:` URIs, and map URLs.
   - Detects swapped India `lon,lat` pairs (e.g., `77.213033, 28.622788`) and normalizes them with `parsed_query.swapped_lon_lat = True`.
6. **Domain IDs and PIN Codes**:
   - Matches `shrid2` (`11-01-001-00001-000001`), `mws_id` (`12_312558`), 3-part SWB waterbody UIDs (`12_100174_101`), MMI Water Bodies Census IDs (`1/02/001/000001/000008/006`), space-separated IDs (`mws 12_312558`, `waterbody 9781770`), 6-digit Indian PIN codes (`110001`), and prefixed IDs (`pin:110001`, `mws:12_312558`, `shrid2:...`, `gp:...`, `wb:...`, `CS-WB:...`).
7. **Inline Radial Spatial Phrases & Active Map-View / Nearby Surroundings Discovery**:
   - Parses `"villages near 33L-2PM-2J5F"`, `"schools within 5 km of Mandalgarh"`, and `"within 10 km of 33L-2PM-2J5F"` into R-tree radial filters with haversine distance ranking.
   - **Map-View & Cross-Border Surroundings Search**: `/api/v2/search/` accepts `view_bbox`, `bias_lat`, `bias_lon`, `zoom`, `search_scope` (`auto` | `view` | `nearby` | `india`), and `soft_scope=true`:
     - Unions `entities_rtree` and `rtree_facilities_geom` candidates around the active viewport so common village/waterbody/facility names inside or near the map view always achieve `100%` local recall regardless of the global FTS candidate cap.
     - Scales spatial boost dynamically with `zoom`, tags results with `match_meta.in_view`, and (when `soft_scope=true`) avoids `-30/-60` admin conflict penalties or hard `state_key` locks across neighboring tehsil/district/state boundaries while still enforcing strict hierarchy whenever typed inline (`"Rampur, Dumka"`).
     - Resolves deictic phrases (`"schools near here"`, `"waterbodies in map view"`, `"aas paas"`) and bare category queries (`"schools"`, `"PHC"`, `"anganwadi"`, `"waterbodies"`, `"villages"`, `"mws"`) directly against the active viewport center & surroundings.
   - **Static & Runtime MWS + Waterbody OLC/DIGIPIN Indexing**:
     - Every indexed waterbody (`123,521+` MMI Water Bodies Census + local SWB polygons) and MWS carries a strictly interior anchor 10-char Plus Code (`olc`) and L10 India Post `digipin`, backed by partial SQLite B-tree indexes (`idx_entities_olc`, `idx_entities_digipin`) for sub-millisecond exact and coarse-prefix code lookup (`PanIndiaGazetteer.lookup_by_location_code`).
     - `PanIndiaGazetteer.register_runtime_entities` deduplicates by `(entity_type, entity_id)`, auto-populates `olc` and `digipin`, and indexes both into runtime OLC/DIGIPIN maps; both `get_mws_geometries_data` and `get_waterbody_geometries_data` (`layer="waterbody"`) automatically register fetched tehsil polygons into the runtime gazetteer, and `resolve_location_code_full` returns `intersecting_waterbodies` alongside `intersecting_mws` and `intersecting_villages` for coarse cells.
8. **Datasets and Multilevel Pipeline Intents**:
   - Recognizes dataset phrases such as `"PM2.5 in Ananthapur"`, `"nightlights in Bandipora"`, `"air pollution"`, and `"wealth"` alongside matching locations.

## 3. Backend API Endpoints and Pipeline Integration

| Endpoint | Methods | Auth | Purpose |
| :--- | :--- | :--- | :--- |
| `/api/v2/search/` (alias `/api/v1/search/`) | `GET`, `POST` | `AllowAny` + optional `X-API-Key` | Universal search across places, codes, IDs, facilities, and datasets ([search_v2](../../public_api/api.py)). |
| `/api/v2/nearby/` | `GET`, `POST` | `AllowAny` + optional `X-API-Key` | Radial search around `lat`/`lon`, DIGIPIN/OLC `near` anchor, or fuzzy place name, with optional `q=` filter ([nearby_v2](../../public_api/api.py)). |
| `/api/v2/place_dossier/` | `GET`, `POST` | `API_key` | One-call Place Dossier accepting fuzzy `q=`, partial admin params (e.g., `district=Bandipora`), DIGIPIN, OLC, or `CS-*` handles ([place_dossier_v2](../../public_api/api.py)). |
| `/api/v2/data_catalog/` | `GET` | `API_key` | Fuzzy and synonym catalog search (`?search=air+pollution`, `?search=nightlights`, `?search=wealth`) surfacing multilevel socio-environmental and CoRE Stack datasets ([data_catalog_v2](../../public_api/api.py)). |
| `/api/v1/generate_<pipeline>/` | `POST` | Standard computing auth | All 9 multilevel pipelines (`generate_pm25`, `generate_rwi`, `generate_viirs_nightlights`, `generate_vcf_forest`, `generate_secc_consumption`, `generate_economic_census`, `generate_abp_block_scorecard`, `generate_abp_block_trajectory`, `generate_abp_district_profile`) accept fuzzy admin names, omitted `state_name`, `q=`, DIGIPIN/OLC, and `near=`/`radius_km=` radial scopes, recording `scope_resolution` provenance in both the API response and `run_metadata.json`. |

### Demand-Queue Typo Protection and SOI Resolution

- `_get_soi_by_name` in [public_api/views.py](../../public_api/views.py) applies Indic phonetic + alias auto-resolution on high-confidence matches while raising `DoesNotExist` with ranked suggestions (`_format_unknown_soi_error`) on ambiguous or invalid names.
- `_normalize_geo_params` and `canonicalize_soi_admin_params` ([public_api/location_code_service.py](../../public_api/location_code_service.py)) validate admin inputs before `record_geography_demand` is invoked across v2 tehsil (`generate_tehsil_data_v2`), MWS (`get_mws_geometries_v2`), and waterbody (`get_waterbodies_by_admin_and_uid_v2`) endpoints. Invalid or misspelled geographies return HTTP `404` (`code="UNKNOWN_LOCATION"`) with ranked `suggestions` and never pollute the precompute demand queue.

## 4. Zero-Dependency CLI (`utilities.corestack_cli`)

Run pan-India search against the live API or completely offline against the local SQLite gazetteer via [utilities/corestack_cli.py](../../utilities/corestack_cli.py):

```bash
# Offline local gazetteer search
python -m utilities.corestack_cli search --offline "Kurseong" --types tehsil
python -m utilities.corestack_cli search --offline "within 10 km of 33L-2PM-2J5F" --limit 5

# Remote API v2 search
python -m utilities.corestack_cli search "schools within 5 km of Mandalgarh"
```

## 5. Landscape Explorer Omnibox and GeoLibre Integration

- **Landscape Explorer Omnibox**: `src/components/kyl_location.jsx` and `src/utils/fuzzySearch.js` combine local `statesData` / tehsil entity fuzzy indexing with an AbortController-safe, 64-entry LRU-cached `/api/v2/search/` client (`resolveApiRoot`).
- **9 Multilevel GeoLibre Catalog Layers**: `src/components/geolibre/geolibreProject.js` registers the 6 socio-environmental layers (`pm25`, `rwi`, `viirs_nightlights`, `vcf_forest`, `secc_consumption`, `economic_census`) and 3 Aspirational Blocks Programme layers (`abp_block_scorecard`, `abp_block_trajectory`, `abp_district_profile`) with lazy WFS loading and `/api/v1/generate_<pipeline>/` fallback.
- **GeoLibre Native Search and `focusLocation` Bridge**: GeoLibre implements native spatial code parsing (`packages/core/src/location-codes.ts`) and Damerau-Levenshtein + phonetic ranking (`packages/core/src/fuzzy-match.ts`). Selecting an omnibox result invokes `focusLocation` in `src/components/geolibre/geolibreReadiness.js`, forwarding `{ lat, lon, zoom, bbox, geojson, label }` to GeoLibre's scripting API (`apps/geolibre-desktop/src/lib/scripting/scriptingApi.ts`).

## 6. Building and Verifying the Gazetteer

Rebuild and verify the Pan-India SQLite gazetteer from local base resources using [utilities/scripts/build_pan_india_fuzzy_gazetteer.py](../../utilities/scripts/build_pan_india_fuzzy_gazetteer.py):

```bash
python utilities/scripts/build_pan_india_fuzzy_gazetteer.py --verify
```

Run the backend unit and API test suites (no PostgreSQL required):

```bash
python -m unittest \
  utilities/fuzzy_search/tests.py \
  computing/misc/tests/test_fuzzy_geospatial_search.py \
  public_api/test_fuzzy_search_api.py \
  computing/misc/tests/test_multilevel_core_helpers.py \
  computing/misc/tests/test_multilevel_api_40plus.py \
  computing/misc/tests/test_abp_pipelines.py \
  utilities/location_codes/test_engine.py
```

## 7. How to Test Everything Locally (100% Offline)

### A. One-Command Strict-Offline Verification Matrix (50+ Everyday Inputs)

Blocks all non-loopback outbound sockets and verifies 9 Indian Unicode scripts & digits, postal/revenue addresses, spaced PIN codes, coordinates, map links, DIGIPIN, OLC, `CS-*`, geodesic directional offsets, local facilities, WhatsApp text location resolution, DRF APIs, and multilevel + ABP pipeline execution:

```bash
python utilities/scripts/test_everything_local.py --all --offline-strict
```

### B. Interactive Terminal Playground (Try Any Location Format)

```bash
python utilities/scripts/test_everything_local.py --interactive --offline-strict
```

Inside the playground, try typing:
- `मासलिया, दुमका` (Hindi Devanagari), `અમદાવાદ` (Gujarati), `দার্জিলিং` (Bengali), `மதுரை` (Tamil), `ಬೆಂಗಳೂರು` (Kannada)
- `Vill - Masaliya, PO - Masalia, Dist - Dumka, JH - 814 141`
- `24.28 N, 87.25 E`, `lat 24.28 lon 87.25`, `87.25, 24.28`
- `39J.49LL.8T4`, `439J+26, Mandlgarh`, `CS-MWS:12_312558@7MP964CX+WJ`
- `5 km north of Masalia`, `PHC Masalia`, `PM2.5 in Ananthapur`

### C. Full Local Browser Stack (Backend `:8000` + GeoLibre `:5173` + Landscape Explorer `:3000`)

Run in three terminals for a 100% local end-to-end UI test:

```bash
# Terminal 1: Backend API in local mode (from core-stack-backend root; no cloud creds or RabbitMQ needed)
CORESTACK_LOCAL_MODE=1 CORESTACK_LOCAL_SQLITE=1 \
  python manage.py runserver 127.0.0.1:8000

# Terminal 2: GeoLibre web app configured to query local CoRE Stack gazetteer
cd ../GeoLibre
VITE_GEOCODER_PROVIDER=corestack VITE_GEOCODER_BASE_URL=http://127.0.0.1:8000 \
  npm run dev

# Terminal 3: Landscape Explorer wired to local Backend + local GeoLibre (no Google Places)
cd ../landscape-explorer
REACT_APP_LOCAL_ONLY=true \
REACT_APP_ENABLE_GOOGLE_PLACES=false \
REACT_APP_API_URL=http://127.0.0.1:8000/api/v1 \
REACT_APP_GEOLIBRE_URL=http://127.0.0.1:5173/ \
  npm start
```

### D. Full Frontend & GeoLibre Automated Test Suites

```bash
# Landscape Explorer (31 active suites, 354 tests + production build)
cd ../landscape-explorer
CI=true npm test -- --watchAll=false --testPathIgnorePatterns='GeoLibreTour\.test\.jsx'
DISABLE_ESLINT_PLUGIN=true npm run build

# GeoLibre (core build + fast typecheck + 10,113 frontend tests)
cd ../GeoLibre
npm run build -w @geolibre/core && npm run typecheck:fast && npm run test:frontend
```
