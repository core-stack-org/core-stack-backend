# CoRE Stack Multilevel Pipelines: Overview and Architecture

This guide explains the **9 local-first multilevel pipelines** in `core-stack-backend` — **6 socio-environmental pipelines** (`pm25`, `rwi`, `viirs_nightlights`, `vcf_forest`, `secc_consumption`, `economic_census`, compiled from primary scientific datasets via Development Data Lab SHRUG v2.2) and **3 Aspirational Blocks Programme (ABP) pipelines** (`abp_block_scorecard`, `abp_block_trajectory`, `abp_district_profile`, built from NITI Aayog's Champions of Change datasets).

Every pipeline runs locally on demand at any geographic level — from all-India state maps down to individual villages, Gram Panchayats, and micro-watersheds — without waiting for bulk Earth Engine precomputation.

## Document Map (14 Markdown Files Total)

| Document | Purpose |
| :--- | :--- |
| [OVERVIEW_AND_ARCHITECTURE.md](OVERVIEW_AND_ARCHITECTURE.md) | Architecture, code budget, storage layout, and file map (this page). |
| [CROSSWALK_AND_MULTILEVEL_METHODOLOGY.md](CROSSWALK_AND_MULTILEVEL_METHODOLOGY.md) | 4-tier admin-to-SHRID2 matching, exact LGD ABP village matching, double-counting guards, and zoom logic. |
| [API_AND_PARAMETER_REFERENCE.md](API_AND_PARAMETER_REFERENCE.md) | All 9 `POST` API endpoints, geographic levels, live map `zoom` rules, and filter parameters. |
| [DEPLOYMENT_AND_VERIFICATION.md](DEPLOYMENT_AND_VERIFICATION.md) | Local/production storage setup, 9-layer STAC registration, and automated verification commands. |
| [PM2.5 Pipeline README](../../computing/misc/pm25/README.md) | Ground-level PM2.5 air pollution (`1998-2020`, `ug/m3`). |
| [RWI Pipeline README](../../computing/misc/rwi/README.md) | Relative Wealth Index and 2021 HRSL satellite population (`dimensionless`, `persons/km2`). |
| [VIIRS Night Lights README](../../computing/misc/viirs_nightlights/README.md) | VIIRS annual night-time lights radiance (`2012-2023`, `nW/cm2/sr`). |
| [VCF Forest Cover README](../../computing/misc/vcf_forest/README.md) | MODIS VCF historical tree canopy cover (`2001-2020`, `percent`). |
| [SECC Consumption README](../../computing/misc/secc_consumption/README.md) | SECC 2012 rural and urban consumption and poverty (`INR/year`, `percent`). |
| [Economic Census README](../../computing/misc/economic_census/README.md) | Sixth Economic Census 2013 non-farm enterprises and workers (`count`, `percent`). |
| [ABP Block Scorecard README](../../computing/misc/abp_block_scorecard/README.md) | NITI Aayog ABP 513-block scorecard, 38+1 KPIs, 5 theme clusters, and 4 archetypes. |
| [ABP Block Trajectory README](../../computing/misc/abp_block_trajectory/README.md) | 14-quarter ABP progress (`2023-2026`), Composite Scores, Delta Ranks, and momentum clusters. |
| [ABP District Profile README](../../computing/misc/abp_district_profile/README.md) | Pan-India 765-district multi-ministry profile, 112 Aspirational District flags, and clusters. |
| [PAN_INDIA_FUZZY_GEOSPATIAL_SEARCH.md](../fuzzy_search/PAN_INDIA_FUZZY_GEOSPATIAL_SEARCH.md) | Pan-India offline fuzzy, phonetic, map-view, location-code, and radial geospatial search. |

## Core Design Principles

1. **Strictly additive — no existing pipelines touched**: Everything extends `utilities/pipelines/` and appends to existing registries. Existing `antyodaya`, `livestocks`, `facilities`, and GEE pipelines remain unchanged.
2. **Readable, self-contained pipeline modules**: Each pipeline separates domain formulas, checks, and units (`indicators.py`) from wiring, Celery tasks, and CLI (`pipeline.py`), while shared I/O, spatial indexing, aggregation, caching, and publishing live in `utilities/pipelines/`. All 6 socio-environmental pipelines stay strictly within `200-400` combined lines.
3. **Full data by default, easy trimming at runtime**: Indexed SQLite sidecars keep every year, statistic, and category. Callers get full detail by default (`detail_level="full"`) and can pass `detail_level="compact"`, `years`, `stats`, `categories`, `sector`, `theme`, `quarters`, or `only_aspirational` to trim responses on the fly.
4. **Live multilevel & universal location-code queries**: Every pipeline works across `country`, `state`, `district`, `tehsil`/`block`, `gp`, `mws`, `village`, `bbox`, `lat`/`lon`, `shrid2`, Open Location Codes (Plus Codes), India Post DIGIPIN, and CoRE Stack `CS-*` handles — plus automatic web-map `zoom` scaling (`<=6` state down to `>=13` village).
5. **Complete, honest coverage and STAC metadata**: Uncoded villages are recovered cleanly through spatial + name matching instead of being quietly dropped, sparse Aspirational Block layers clearly mark non-aspirational areas as `NOT_ASPIRATIONAL_BLOCK` rather than imputing fake numbers, and all 873 columns across the 9 layers ship with human-readable aliases, descriptions, and verified physical units (`0` unknown units).
6. **One-call access via Public API v2**: All 9 datasets feed directly into `GET/POST /api/v2/place_dossier/` (JSON and spreadsheet-ready CSV), `GET /api/v2/data_catalog/`, and `/llms.txt`.
7. **Portable `/data/*` storage contract**: Tracked code always points to `data/base_resources/multilevel/...` and `data/base_resources/abp/...`. On machines with limited disk space, [data_paths.py](../../utilities/pipelines/data_paths.py) supports a gitignored `data/.local_storage_map.json` (or symlink) to an external drive, with automatic fallback to legacy `data/base_resources/shrug/` filenames if present.

## Pipeline Inventory

### A. Socio-Environmental Multilevel Pipelines (6)

| Pipeline | Directory | `indicators.py` | `pipeline.py` | Combined Lines | API Endpoint (`POST`) |
| :--- | :--- | :---: | :---: | :---: | :--- |
| `pm25` | [computing/misc/pm25/](../../computing/misc/pm25/) | [172](../../computing/misc/pm25/indicators.py) | [84](../../computing/misc/pm25/pipeline.py) | `256` | `/api/v1/generate_pm25/` |
| `rwi` | [computing/misc/rwi/](../../computing/misc/rwi/) | [127](../../computing/misc/rwi/indicators.py) | [87](../../computing/misc/rwi/pipeline.py) | `214` | `/api/v1/generate_rwi/` |
| `viirs_nightlights` | [computing/misc/viirs_nightlights/](../../computing/misc/viirs_nightlights/) | [192](../../computing/misc/viirs_nightlights/indicators.py) | [87](../../computing/misc/viirs_nightlights/pipeline.py) | `279` | `/api/v1/generate_viirs_nightlights/` |
| `vcf_forest` | [computing/misc/vcf_forest/](../../computing/misc/vcf_forest/) | [176](../../computing/misc/vcf_forest/indicators.py) | [87](../../computing/misc/vcf_forest/pipeline.py) | `263` | `/api/v1/generate_vcf_forest/` |
| `secc_consumption` | [computing/misc/secc_consumption/](../../computing/misc/secc_consumption/) | [148](../../computing/misc/secc_consumption/indicators.py) | [87](../../computing/misc/secc_consumption/pipeline.py) | `235` | `/api/v1/generate_secc_consumption/` |
| `economic_census` | [computing/misc/economic_census/](../../computing/misc/economic_census/) | [146](../../computing/misc/economic_census/indicators.py) | [87](../../computing/misc/economic_census/pipeline.py) | `233` | `/api/v1/generate_economic_census/` |

### B. Aspirational Blocks Programme (ABP) Multilevel Pipelines (3)

| Pipeline | Directory | Runner Module | Coverage | API Endpoint (`POST`) |
| :--- | :--- | :--- | :--- | :--- |
| `abp_block_scorecard` | [computing/misc/abp_block_scorecard/](../../computing/misc/abp_block_scorecard/) | [abp_multilevel.py](../../utilities/pipelines/abp_multilevel.py) | 513 Aspirational Blocks (`495` matched to `54,661` exact LGD villages) | `/api/v1/generate_abp_block_scorecard/` |
| `abp_block_trajectory` | [computing/misc/abp_block_trajectory/](../../computing/misc/abp_block_trajectory/) | [abp_multilevel.py](../../utilities/pipelines/abp_multilevel.py) | 14 quarters (`Mar 2023` – `Jun 2026`), 13 Composite Scores, 12 Delta Ranks | `/api/v1/generate_abp_block_trajectory/` |
| `abp_district_profile` | [computing/misc/abp_district_profile/](../../computing/misc/abp_district_profile/) | [abp_multilevel.py](../../utilities/pipelines/abp_multilevel.py) | Pan-India 765 districts (`660/660 = 100%` matched in CoRE Stack admin) | `/api/v1/generate_abp_district_profile/` |

## End-to-End Runtime Data Flow

```text
HTTP POST / CLI / Celery Task
   |
   v
multilevel_api_request_payload()           [utilities/pipelines/tabular_runner.py]
   |  Normalizes scope, zoom, granularity, options, fuzzy/code inputs, and publish flags
   v
select_multilevel_scope()                  [utilities/pipelines/multilevel.py]
   |  - State/District/Tehsil -> pre-dissolved boundary cache
   |  - GP -> shrid_keys.sqlite gp_village_crosswalk
   |  - MWS -> exact EPSG:7755 polygon intersection area weights
   |  - Village / BBox / Lat-Lon / OLC / DIGIPIN -> SQLite R-tree indexed read
   v
aggregate_to_units() or run_abp_pipeline() [utilities/pipelines/multilevel.py, abp_multilevel.py]
   |  - Socio-environmental: native pc11dist_wide + 4-tier SHRID2 crosswalk (extensive_w <= 1.0)
   |  - ABP: exact LGD village-block crosswalk (zero leakage to sibling blocks) or pan-India district join
   v
derive_*_indicators()                      [computing/misc/<pipeline>/indicators.py]
   |  Computes summaries, Antyodaya-style MiniBatchKMeans clusters (ABP), filters, range checks
   v
OutputBundle + STAC / GeoServer / DB       [utilities/pipelines/tabular_runner.py, abp_multilevel.py]
   Writes .gpkg, run_metadata.json, README.md, links.json (and optional WFS/DB sync)
```

## Shared Core Modules and Wiring Links

- **Path resolver**: [utilities/pipelines/data_paths.py](../../utilities/pipelines/data_paths.py)
- **4-tier admin-to-SHRID2 crosswalk**: [utilities/pipelines/admin_crosswalk.py](../../utilities/pipelines/admin_crosswalk.py)
- **Multilevel scope resolver and weighted aggregator**: [utilities/pipelines/multilevel.py](../../utilities/pipelines/multilevel.py)
- **Shared socio-environmental pipeline runner, caching, and CLI**: [utilities/pipelines/tabular_runner.py](../../utilities/pipelines/tabular_runner.py)
- **Shared ABP multilevel runner and LGD/district join engine**: [utilities/pipelines/abp_multilevel.py](../../utilities/pipelines/abp_multilevel.py)
- **Package exports**: [utilities/pipelines/__init__.py](../../utilities/pipelines/__init__.py)
- **Base resource builders**: [utilities/scripts/prepare_multilevel_base_resources.py](../../utilities/scripts/prepare_multilevel_base_resources.py), [utilities/scripts/download_abp_datasets.py](../../utilities/scripts/download_abp_datasets.py), [utilities/scripts/prepare_abp_base_resources.py](../../utilities/scripts/prepare_abp_base_resources.py)
- **STAC metadata and unit registrar (all 9 layers, 873 columns)**: [utilities/scripts/register_multilevel_stac_metadata.py](../../utilities/scripts/register_multilevel_stac_metadata.py)
- **API & URL routing**: [computing/api.py](../../computing/api.py), [computing/urls.py](../../computing/urls.py)
- **Pan-India Fuzzy & Geospatial Search**: [utilities/fuzzy_search/](../../utilities/fuzzy_search/), [docs/fuzzy_search/PAN_INDIA_FUZZY_GEOSPATIAL_SEARCH.md](../fuzzy_search/PAN_INDIA_FUZZY_GEOSPATIAL_SEARCH.md), [utilities/scripts/build_pan_india_fuzzy_gazetteer.py](../../utilities/scripts/build_pan_india_fuzzy_gazetteer.py)
- **Universal Location Codes & One-Call Dossier**: [utilities/location_codes/](../../utilities/location_codes/), [public_api/place_dossier.py](../../public_api/place_dossier.py), [public_api/llms_txt.py](../../public_api/llms_txt.py), [utilities/corestack_cli.py](../../utilities/corestack_cli.py)
- **Config & registries**: [computing/config.yaml](../../computing/config.yaml), [computing/config_loader.py](../../computing/config_loader.py), [computing/bulk_layer_generation.py](../../computing/bulk_layer_generation.py), [computing/layer_dependency/layer_generation_in_order.py](../../computing/layer_dependency/layer_generation_in_order.py), [computing/dags/build_local_layer_dags.py](../../computing/dags/build_local_layer_dags.py), [computing/pending_geoserver_sync.py](../../computing/pending_geoserver_sync.py), [computing/geoserver_cleanup.py](../../computing/geoserver_cleanup.py), [computing/pan_india_stac.py](../../computing/pan_india_stac.py), [utilities/constants.py](../../utilities/constants.py)
