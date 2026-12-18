# Cross-Stack Review & Agent Assessment Guide — Pan-India Fuzzy Geospatial Search, Multilevel SHRUG v2.2 Pipelines, Local-First Operation, and Local 3D Watersheds

**Prepared for**: Prof. Aaditeshwar Seth (`@aaditeshwar`) and CoRE Stack maintainers  
**Purpose**: Give a complete, transparent, verifiable inventory of every change across all three repositories (`core-stack-backend`, `landscape-explorer`, and `GeoLibre`) so you can assess everything directly or hand this guide straight to your own AI coding agents for an independent audit before anything is merged.

> **Merge Gate**: All pull requests are opened as **Draft PRs** from forks targeting `dev` (`core-stack-backend`) and `development` (`landscape-explorer`), with `GeoLibre` pushed only to a fork review branch (not upstream `opengeos/GeoLibre`). **Nothing merges without explicit review and approval from `@aaditeshwar`.**

---

## 1. Executive Summary (What Changed & Why)

Field partners, Gram Sabha members, WhatsApp bot users, and researchers rarely type exact Survey of India slugs (e.g., `ANANTHAPUR`, `AHAMADNAGAR`, `Karsiyang`, `BANDIPURA`). They use everyday Indian formats—regional scripts, messy rural postal addresses (`Vill/PO/PS/Teh/Dist/PIN`), DIGIPIN, Plus Codes, pasted coordinates, map links, or MWS IDs.

Previously:
- Backend pipelines and `public_api` relied on exact slug matching (and v2 routes logged typos directly into `GeographyPrecomputeRequest`).
- Landscape Explorer and GeoLibre depended on external geocoders (`Google Places` / public `Nominatim`) and lacked pan-India fuzzy + spatial search, DIGIPIN/OLC search, and the 6 new multilevel SHRUG v2.2 layers.
- `computing/forge3d_local/` required exact lowercase STAC slugs and remote STAC traversal.

This cross-stack change introduces a **single, deterministic, 100% local, zero-runtime-LLM-cost Pan-India fuzzy + geospatial search engine** backed by a read-only SQLite `FTS5` (trigram) + `R-tree` + Indic-phonetic index (`908.78 MB` on disk, **`1,067,868` indexed entities**, **`14.97 ms` warm average query latency**, zero paid API or LLM token cost), wired uniformly across:

1. **All 6 new multilevel SHRUG v2.2 pipelines** (`pm25`, `rwi`, `viirs_nightlights`, `vcf_forest`, `secc_consumption`, `economic_census` — kept untouched inside their strict `200–400` line budget) and legacy tabular pipelines (`antyodaya`, `livestocks`, `facilities`).
2. **All CoRE Stack Django apps**: `public_api` v1/v2, `waterrejuvenation`, `dpr`, `stats_generator`, `geoadmin`, all 5 `computing` STAC routes, `plans`, `community_engagement`, `bot_interface` (WhatsApp free-text location resolution), and `computing/forge3d_local/` (offline 3D watershed scene resolution + SHRUG 3D overlays).
3. **Landscape Explorer** (`landscape-explorer` stacked branch `feat/fuzzy-geospatial-search` off `feat/deep-links`): local-first defaults (`corestack` geocoder instead of public `Nominatim`, external Places opt-in only), unified omnibox, 9-script Indic/postal/code parity, deep links (`?code=`, `?olc=`, `?digipin=`, `?q=`), `<LocationCodeBadge>` in active right-sidebar tabs, fuzzy filters/tables, and all 6 SHRUG v2.2 layers in the GeoLibre catalog.
4. **GeoLibre** (`GeoLibre` fork branch `feat/corestack-fuzzy-local-search`): native OLC/DIGIPIN/`CS-*`/Indic/postal/geodesic parsing, `corestack` v2 envelope unwrapping, `"none"` strict-offline geocoding provider + `localOnly` guard, fuzzy feature/layer/attribute search, and 2D/3D Globe/Terrain/Cesium `focusLocation` camera framing + local `cog-dem://` GeoTIFF terrain validation.

---

## 2. Complete Cross-Repo Scope & File Inventory

### A. `core-stack-backend` (`feat/shrug-multilevel-pipelines` -> Draft PR against `dev`)
Includes the prior 6 SHRUG v2.2 + location-codes commits on this branch plus 4 new logical commits:

1. **Core Fuzzy + Geospatial Engine**:
   - `utilities/fuzzy_search/normalizer.py` — Zero-dependency 9-script ISCII Indic Abugida & digit transliterator (Devanagari, Bengali, Gurmukhi, Gujarati, Odia, Tamil, Telugu, Kannada, Malayalam), census/admin suffix stripping, bidirectional pan-India alias & state-split groups, Indic phonetic folding, ordinal extraction (`Amritsar 1` vs `Amritsar 2` guard), and generic-toponym blocking.
   - `utilities/fuzzy_search/query_parser.py` — Multi-modal deterministic parser: decimal `lat,lon`, India `lon,lat` swap detection, suffix/prefix cardinal (`24.28 N, 87.25 E`, `N 24.28 E 87.25`), labeled (`lat X lon Y`, `Location: lat, lon`), DMS/DDM, `geo:`/OpenStreetMap/map URLs (plus safe offline warning for non-coordinate short URLs), full & short OLC, DIGIPIN L1–L10 (incl. dotted `39J.49LL.8T4`), `CS-*` handles, `shrid2`, `mws_id`, spaced/plain 6-digit PINs, Indian postal/revenue addresses, all 36 State & UT abbreviations, radial phrases, and spherical forward geodesic offsets (`"5 km north of Masalia"`).
   - `utilities/fuzzy_search/scorer.py` — `rapidfuzz` (with stdlib `difflib` fallback) hybrid lexical + phonetic + hierarchy + geodesic spatial scorer with edit-distance caps, ordinal guard, and runner-up margin gating.
   - `utilities/fuzzy_search/gazetteer.py` & `utilities/scripts/build_pan_india_fuzzy_gazetteer.py` — Builds and queries `data/base_resources/search/cs_pan_india_fuzzy_gazetteer.sqlite` (`1,067,868` entities: 36 states, 735 districts with NFHS-6 + historical aliases, 4,660 tehsils, 255,500 GPs, 659,586 villages/`shrid2`, 123,521 named geolocated MMI Census waterbodies, 23,623 PIN codes + post office names, 24 basins, 97 sub-basins, 66 pipelines, plus on-demand `cs_pan_india_facilities.gpkg` R-tree facility lookup and in-memory fallback when the SQLite sidecar is absent).
   - `utilities/fuzzy_search/engine.py`, `utilities/fuzzy_search/__init__.py`, `utilities/fuzzy_search/tests.py`.
   - `utilities/location_codes/digipin.py` (dotted DIGIPIN tolerance) & `installation/environment.yml` (`rapidfuzz>=3.0.0`, `unidecode`).

2. **Pipeline, API, Local-Mode, & Whole-Stack App Wiring**:
   - `utilities/pipelines/{admin,multilevel,schema,tabular_runner}.py` — Exact-first + high-confidence fuzzy scope resolution, omitted `state_name` inference, `q=`/`pincode=`/`near=`/`radius_km=` support, fuzzy `gp_name`, and `scope_resolution` provenance in API responses & `run_metadata.json`. **Zero changes to `computing/misc/<pkg>/{indicators.py,pipeline.py}`.**
   - `nrm_app/settings.py`, `utilities/auth_check_decorator.py`, `computing/local_compute_helper.py` — Opt-in `CORESTACK_LOCAL_MODE=1` (defaults OFF in production; see Security Checklist below).
   - `public_api/{api,views,urls,urls_v2,location_code_service,place_dossier,llms_txt,swagger_schemas,tests}.py`, `nrm_app/urls.py`, `waterrejuvenation/api.py`, `utilities/corestack_cli.py` — Added `GET/POST /api/v2/search/`, `GET/POST /api/v2/nearby/`, `/api/v1/search/`, local-first GPKG point-in-polygon lookup in `get_location_info_by_lat_lon`, fuzzy `place_dossier/?q=` & `data_catalog/?search=`, CLI `search --offline`, and demand-queue typo protection.
   - `computing/{api,urls}.py` (all 5 STAC routes + legacy computing admin canonicalization + duplicate URL cleanup), `dpr/{api,tehsil_report}.py`, `stats_generator/api.py`, `geoadmin/api.py`, `plans/{api,serializers,views}.py`, `community_engagement/{api,utils}.py` (fixes missing `block_obj` filter), `bot_interface/{helper,utils,interface/whatsapp}.py` (local WhatsApp text-as-location resolution).

3. **Local 3D Watershed Pipeline (`computing/forge3d_local/`)**:
   - `computing/forge3d_local/{resolver,_local,__main__,sources,prepare,presentation,tests}.py` and `README.md` — Offline fuzzy/Indic/code/MWS `resolve` CLI subcommand, local UTM EPSG & bounds calculation, `--offline` strict local discovery, and draping of all 6 SHRUG v2.2 vector `.gpkg` overlays onto 3D terrain.

4. **Verification Harness & Documentation**:
   - `utilities/scripts/test_everything_local.py` — 57-case strict-offline socket-blocked verification matrix (`--all --offline-strict`) + interactive terminal playground (`--interactive`).
   - `computing/misc/tests/test_fuzzy_geospatial_search.py`, `public_api/test_fuzzy_search_api.py`.
   - `docs/fuzzy_search/PAN_INDIA_FUZZY_GEOSPATIAL_SEARCH.md`, `docs/fuzzy_search/REVIEW_GUIDE_FOR_AADITESHWAR.md`, linked from `docs/shrug_pipelines/OVERVIEW_AND_ARCHITECTURE.md`.

### B. `landscape-explorer` (Stacked branch `feat/fuzzy-geospatial-search` off `feat/deep-links` -> Draft PR against `development`)
- **Leaves existing PR `#509` (`feat/deep-links`) untouched.**
- Core utilities: `src/utils/{locationCodes,fuzzySearch}.js` (+ tests), `src/components/LocationCodeBadge.jsx` (+ test).
- GeoLibre catalog: `src/config/{geolibreLayers.js,geolibreCatalog.json}`, `src/components/geolibre/{geolibreProject.js,GeoLibreFrame.jsx,geolibreReadiness.js,README.md}` — adds all 6 SHRUG v2.2 WFS layers with styles, legends, and multilevel fallback, and switches default geocoder from `"nominatim"` to local `"corestack"`.
- Local-first & everyday UI surfaces: `src/components/{kyl_location.jsx,kyl_mapContainer.jsx,kyl_leftSidebar.jsx,kyl_rightSidebar.jsx,landing_navbar.jsx,tableView.jsx}`, `src/components/buttons/select_button.jsx`, active `src/components/rightSidebar/*`, `src/deepLinks/*`, `src/pages/{LandscapeExplorer.jsx,PlansPage.jsx,kyl_dashboard.jsx}`, `src/store/useGlobalWaterData.jsx`, `.env.example`.

### C. `GeoLibre` (Fork review branch `feat/corestack-fuzzy-local-search` off `main`, NOT submitted upstream yet)
- `@geolibre/core`: `packages/core/src/{location-codes,fuzzy-match,indic-input,coordinate-input,local-only,geocoding,types,project,credentials,index}.ts`.
- `@geolibre/map` 3D/spatial framing: `packages/map/src/{search-focus,use-project-terrain,cesium-engine,gl-search-result,map-controller,map-engine,CesiumCanvas,MapCanvas,index}.ts`.
- Desktop app & tests: `apps/geolibre-desktop/vite.config.ts`, `apps/geolibre-desktop/src/components/{panels/LayerPanelPlaceSearch.tsx,panels/ViewerLayerPanel.tsx,panels/AttributeTable.tsx,layout/SettingsDialog.tsx}`, `apps/geolibre-desktop/src/lib/{feature-search,layer-search,attribute-filter,coordinate-url,coordinates,scripting/scriptingApi}.ts`, `apps/geolibre-desktop/src/hooks/{useCommandBridge,useRuntimeEnvironmentVariables}.ts`, `tests/{fuzzy-and-location-codes,geocoding}.test.ts`.

---

## 3. Explicit Security, Policy, & Architecture Decisions for `@aaditeshwar`

Please explicitly review these five policy/architecture choices before approving merge:

1. **`CORESTACK_LOCAL_MODE=1` Loopback Dev Mode (`nrm_app/settings.py`, `utilities/auth_check_decorator.py`)**:
   - **Behavior**: Strictly OFF by default (`False` unless `CORESTACK_LOCAL_MODE=1` is explicitly set in the environment). When OFF, production authentication, PostgreSQL config, and Celery settings are **100% unchanged**. When ON, loopback requests (`127.0.0.1`/`::1`) can run local read/compute endpoints without cloud credentials or RabbitMQ.
   - **Decision for you**: Confirm whether you want `CORESTACK_LOCAL_MODE` kept for local developer onboarding / air-gapped field laptops, or gated additionally behind `DEBUG=True`.
2. **Auth Policy on `GET/POST /api/v2/search/` and `/api/v2/nearby/` (`public_api/api.py`)**:
   - **Behavior**: Currently `AllowAny` with optional `X-API-Key` attribution so Landscape Explorer and GeoLibre browsers can autocomplete pan-India places without embedding a secret key in frontend JS (while partner API keys are still recorded if provided).
   - **Decision for you**: Confirm whether public read + rate limiting is desired, or if `/api/v2/search/` should require `X-API-Key` / origin allowlisting in production.
3. **Demand-Queue Typo Protection (`public_api/api.py`, `public_api/location_code_service.py`, `waterrejuvenation/api.py`)**:
   - **Behavior**: Admin parameters are validated/canonicalized before `record_geography_demand()` is called, so nonsense typos return HTTP `404` (`UNKNOWN_LOCATION`) with ranked fuzzy suggestions instead of polluting `GeographyPrecomputeRequest`.
4. **Local-First Point-in-Polygon Lookup (`public_api/views.py:get_location_info_by_lat_lon`)**:
   - **Behavior**: Checks local `cs_admin_standard.gpkg` R-tree (`~1.5 ms`) before falling back to remote GeoServer WFS. Confirm that `cs_admin_standard.gpkg` on production stays synced with SOI admin boundaries (or gate via an explicit setting if GeoServer WFS should remain primary on prod).
5. **Scope of `computing/forge3d_local/`**:
   - **Behavior**: Included as its own clean commit on `core-stack-backend`. If you prefer `forge3d_local` to be reviewed in a separate PR, that single commit can be cherry-picked out cleanly without affecting any fuzzy search or SHRUG pipeline code.

---

## 4. Known Gaps & Staging Prerequisites (Full Transparency)

1. **Pan-India Operational MWS Polygons**: On the dev machine, `data/base_layers/tehsil_mws/` and `Microwatershed_v2_with_details.fgb` are absent (only Masalia's 20 demo MWSes were present locally). On the production/compute host, running `python utilities/scripts/build_pan_india_fuzzy_gazetteer.py` once will automatically ingest all pan-India MWS polygons and surface waterbodies into the same SQLite sidecar (`data/` is gitignored; the 908 MB SQLite artifact is built on disk, not committed to git).
2. **PostgreSQL DB-Backed Django `TestCase` Subclasses**: Local PostgreSQL (`127.0.0.1:5432`) was stopped during dev testing; all 81 non-DB `unittest`/DRF tests passed, and DB-backed `TestCase` classes in `public_api/tests.py` and `public_api/test_location_codes.py` should be executed once in staging/CI with PostgreSQL running.
3. **Dependencies**: `rapidfuzz>=3.0.0` and `unidecode` were added to `installation/environment.yml` (all new search code also degrades cleanly to stdlib fallbacks if either package is missing).
4. **Pre-existing Frontend Artifacts Left Untouched**: `landscape-explorer`'s orphaned `src/components/geolibre/GeoLibreTour.test.jsx` (references removed `./GeoLibreTour`) and CRA's `eslint-config-react-app/jest` `jest/globals` error pre-dated our work and were intentionally left untouched.

---

## 5. How Prof. Seth Can Verify Everything Personally (3 Minutes)

```bash
# 1. Strict-offline 57-case verification matrix (blocks all non-loopback sockets!)
cd /home/kamit/core-stack/core-stack-backend
/mnt/d/corestack_shrug_data/.venv/bin/python utilities/scripts/test_everything_local.py --all --offline-strict

# 2. Interactive playground (try Hindi/Gujarati/Tamil, postal addresses, DIGIPIN, OLC, coords, :3d)
/mnt/d/corestack_shrug_data/.venv/bin/python utilities/scripts/test_everything_local.py --interactive --offline-strict

# 3. Full backend unittest suite (81 tests: fuzzy, API, 53-location SHRUG suite, 200-400 line budget, forge3d_local, brand invariants)
/mnt/d/corestack_shrug_data/.venv/bin/python -m unittest \
  utilities/fuzzy_search/tests.py \
  computing/misc/tests/test_fuzzy_geospatial_search.py \
  public_api/test_fuzzy_search_api.py \
  computing/misc/tests/test_shrug_core_helpers.py \
  computing/misc/tests/test_shrug_multilevel_api_40plus.py \
  computing/forge3d_local/tests.py \
  utilities/location_codes/test_engine.py

# 4. Landscape Explorer tests & production build (354 tests across 31 suites)
cd /home/kamit/core-stack/landscape-explorer-deep-links
CI=true npm test -- --watchAll=false --testPathIgnorePatterns='GeoLibreTour\.test\.jsx'
DISABLE_ESLINT_PLUGIN=true npm run build

# 5. GeoLibre core build, TypeScript check, & full test suite (10,113 tests)
cd /home/kamit/core-stack/GeoLibre
npm run build -w @geolibre/core && npm run typecheck:fast && npm run test:frontend
```

---

## 6. Copy-Pasteable Audit Prompt for Prof. Seth's Own AI Agents

You can hand the prompt below directly to any coding agent to run an independent, adversarial review of these branches:

```text
You are conducting an independent technical, security, and maintainability audit for Prof. Aaditeshwar Seth (@aaditeshwar) before merging CoRE Stack's Pan-India Fuzzy + Geospatial Search, SHRUG v2.2, Local-First, and Local 3D branches.

Start by reading `docs/fuzzy_search/REVIEW_GUIDE_FOR_AADITESHWAR.md` and `docs/fuzzy_search/PAN_INDIA_FUZZY_GEOSPATIAL_SEARCH.md`, then inspect the full git diff against `origin/dev` (backend), `origin/development` (landscape-explorer), and `origin/main` (GeoLibre).

Please audit and report candidly (with file paths and line numbers) on:
1. Security & Auth: Verify `CORESTACK_LOCAL_MODE` defaults strictly OFF in production (`nrm_app/settings.py`, `utilities/auth_check_decorator.py`), check loopback-only checks against header spoofing (`X-Forwarded-For`), check SQL parameterization in `utilities/fuzzy_search/gazetteer.py` (FTS5 / R-tree / B-tree queries against SQL injection), check URL/SSRF safety in GeoLibre `packages/core/src/local-only.ts` & `geocoding.ts`, and evaluate `AllowAny` vs `X-API-Key` on `/api/v2/search/` and `/api/v2/nearby/`.
2. Scientific & Resolution Correctness: Test edge cases for false positives (homonymous villages across states, ordinal collisions like `Amritsar 1` vs `Amritsar 2`, short 3-letter names, generic `RF`/`Forest` polygons, swapped `lon,lat` vs valid coordinates, DIGIPIN L1-L10 bounds, geodesic directional offset accuracy, and SHRUG double-counting/area-weighting).
3. Backwards Compatibility & Regressions: Verify existing API response contracts, `computing/misc/<pkg>/{indicators.py,pipeline.py}` 200-400 line budget, demand-queue typo guard, and zero unintended external network calls when running local-only.
4. Verification: Run `test_everything_local.py --all --offline-strict`, the backend unittest suites (plus DB-backed `public_api/tests.py` & `public_api/test_location_codes.py` if PostgreSQL is available), Landscape Explorer Jest tests, and GeoLibre `typecheck:fast` + `test:frontend`.
5. Conclude with a concise Go / Conditional-Go / No-Go recommendation listing any blocking fixes, suggested simplifications, and policy decisions for @aaditeshwar.
```
