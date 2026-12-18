# CoRE Stack Multilevel SHRUG v2.2 Pipelines: Architecture and Review Guide

This guide explains the six new local-first, multilevel SHRUG v2.2 ("Pakora") pipelines added to `core-stack-backend`. Every file in this guide uses Simplified Technical English (`ASD-STE100`) and links directly to the working source code.

## Document Map (11 Markdown Files Total)

| Document | Purpose |
| :--- | :--- |
| [OVERVIEW_AND_ARCHITECTURE.md](OVERVIEW_AND_ARCHITECTURE.md) | System design, code budget, storage contract, and review index (this file). |
| [CROSSWALK_AND_MULTILEVEL_METHODOLOGY.md](CROSSWALK_AND_MULTILEVEL_METHODOLOGY.md) | 4-tier ID + spatial + toponym matching math, double-counting guards, and zoom logic. |
| [API_AND_PARAMETER_REFERENCE.md](API_AND_PARAMETER_REFERENCE.md) | All 6 `POST` API endpoints, geographic levels, live `zoom` rules, and filter parameters. |
| [DEPLOYMENT_AND_VERIFICATION.md](DEPLOYMENT_AND_VERIFICATION.md) | One-step local/production data setup, STAC metadata build, and 52-location test suite. |
| [PM2.5 Pipeline README](../../computing/misc/pm25/README.md) | Ground-level PM2.5 air pollution (`1998-2020`, `ug/m3`). |
| [RWI Pipeline README](../../computing/misc/rwi/README.md) | Relative Wealth Index and 2021 HRSL satellite population (`dimensionless`, `persons/km2`). |
| [VIIRS Night Lights README](../../computing/misc/viirs_nightlights/README.md) | VIIRS annual night-time lights radiance (`2012-2023`, `nW/cm2/sr`). |
| [VCF Forest Cover README](../../computing/misc/vcf_forest/README.md) | MODIS VCF historical tree canopy cover (`2001-2020`, `percent`). |
| [SECC Consumption README](../../computing/misc/secc_consumption/README.md) | SECC 2012 rural and urban consumption and poverty (`INR/year`, `percent`). |
| [Economic Census README](../../computing/misc/economic_census/README.md) | Sixth Economic Census 2013 non-farm enterprises and workers (`count`, `percent`). |
| [PAN_INDIA_FUZZY_GEOSPATIAL_SEARCH.md](../fuzzy_search/PAN_INDIA_FUZZY_GEOSPATIAL_SEARCH.md) | Pan-India Indic fuzzy, phonetic, alias, location-code, ID, and radial geospatial search architecture. |

## Core Design Principles

1. **Zero removals from existing CoRE Stack code**: Every change extends `utilities/pipelines` and appends to existing registries. Existing `antyodaya`, `livestocks`, and `facilities` pipelines stay unchanged.
2. **Small, human-explainable pipeline files (`200-400` lines)**: Every new pipeline splits cleanly into two small Python files — `indicators.py` (formulas, filters, range checks, units) and `pipeline.py` (config binding, Celery task, CLI). Shared I/O, multilevel spatial indexing, aggregation, caching, metadata, and publishing live in `utilities/pipelines/`.
3. **Full SHRUG detail by default, optional runtime reduction**: Wide indexed SQLite sidecars retain every year, statistic, and category. Callers get full detail by default (`detail_level="full"`), or pass `detail_level="compact"`, `years`, `stats`, `categories`, `sector`, `include_error_metrics`, or `include_industry_breakdown` to reduce columns at runtime without recomputing base tables.
4. **Live contextual multilevel & universal location-code execution**: Every pipeline runs on demand across `country`, `state`, `district`, `tehsil`/`block`, `gp`, `mws`, `village`, `bbox`, `lat`/`lon`, `shrid2`, **Open Location Codes (OLC / Plus Codes)**, **India Post DIGIPIN**, and **CoRE Stack entity handles (`CS-*`)**, plus live web-map `zoom` levels (`<=6` state down to `>=13` village).
5. **Unified Zero-MCP Public API v2 Integration**: All six SHRUG v2.2 datasets are automatically included inside CoRE Stack's one-call `GET/POST /api/v2/place_dossier/` (JSON and spreadsheet-ready `output_format=csv`), self-described in `GET /api/v2/data_catalog/`, and documented in `/llms.txt` — giving NGOs, students, and researchers pan-India coverage without costly MCP loops.
6. **Portable `/data/*` storage contract**: Tracked code always points to `data/base_resources/shrug/...` and `{DATA_DIR}/layers/...`. On low-storage machines, [data_paths.py](../../utilities/pipelines/data_paths.py) resolves gitignored local redirects (`data/.local_storage_map.json` or symlink) to external drives. On production servers, copy the `shrug/` folder directly into `data/base_resources/shrug/` with zero code changes.

## Pipeline Inventory and Code Budget

| Pipeline | Directory | `indicators.py` | `pipeline.py` | Combined Lines | API Endpoint (`POST`) |
| :--- | :--- | :---: | :---: | :---: | :--- |
| `pm25` | [computing/misc/pm25/](../../computing/misc/pm25/) | [172](../../computing/misc/pm25/indicators.py) | [84](../../computing/misc/pm25/pipeline.py) | `256` | `/api/v1/generate_pm25/` |
| `rwi` | [computing/misc/rwi/](../../computing/misc/rwi/) | [127](../../computing/misc/rwi/indicators.py) | [87](../../computing/misc/rwi/pipeline.py) | `214` | `/api/v1/generate_rwi/` |
| `viirs_nightlights` | [computing/misc/viirs_nightlights/](../../computing/misc/viirs_nightlights/) | [192](../../computing/misc/viirs_nightlights/indicators.py) | [87](../../computing/misc/viirs_nightlights/pipeline.py) | `279` | `/api/v1/generate_viirs_nightlights/` |
| `vcf_forest` | [computing/misc/vcf_forest/](../../computing/misc/vcf_forest/) | [176](../../computing/misc/vcf_forest/indicators.py) | [87](../../computing/misc/vcf_forest/pipeline.py) | `263` | `/api/v1/generate_vcf_forest/` |
| `secc_consumption` | [computing/misc/secc_consumption/](../../computing/misc/secc_consumption/) | [148](../../computing/misc/secc_consumption/indicators.py) | [87](../../computing/misc/secc_consumption/pipeline.py) | `235` | `/api/v1/generate_secc_consumption/` |
| `economic_census` | [computing/misc/economic_census/](../../computing/misc/economic_census/) | [146](../../computing/misc/economic_census/indicators.py) | [87](../../computing/misc/economic_census/pipeline.py) | `233` | `/api/v1/generate_economic_census/` |

## End-to-End Runtime Data Flow

```text
HTTP POST / CLI / Celery Task
   |
   v
multilevel_api_request_payload()           [utilities/pipelines/tabular_runner.py]
   |  Normalizes scope, zoom, granularity, options, and publish flags
   v
select_multilevel_scope()                  [utilities/pipelines/multilevel.py]
   |  - State/District/Tehsil -> pre-dissolved cache + native pc11dist_wide links
   |  - GP -> shrug_keys.sqlite gp_village_crosswalk
   |  - MWS -> exact EPSG:7755 polygon intersection area weights
   |  - Village / BBox / Lat-Lon / SHRID2 -> SQLite R-tree indexed read
   v
aggregate_shrug_to_units()                 [utilities/pipelines/multilevel.py]
   |  - Native pc11dist_wide for coded state and unsplit district units
   |  - 4-tier crosswalk (cs_admin_shrid_crosswalk.sqlite) -> shrid_wide
   |  - Vectorized weighted_mean / sum (extensive_w <= 1.0) / min / max
   v
derive_*_indicators()                      [computing/misc/<pipeline>/indicators.py]
   |  Computes summary indicators, applies optional filters, checks numeric bounds
   v
OutputBundle + STAC / GeoServer / DB       [utilities/pipelines/tabular_runner.py]
   Writes .gpkg, run_metadata.json, README.md, links.json (and optional WFS/DB sync)
```

## Shared Core Modules and Wiring Links

- **Path resolver**: [utilities/pipelines/data_paths.py](../../utilities/pipelines/data_paths.py)
- **4-tier SHRUG crosswalk builder and query layer**: [utilities/pipelines/shrug_crosswalk.py](../../utilities/pipelines/shrug_crosswalk.py)
- **Multilevel scope resolver and weighted aggregator**: [utilities/pipelines/multilevel.py](../../utilities/pipelines/multilevel.py)
- **Shared SHRUG pipeline runner, caching, and CLI**: [utilities/pipelines/tabular_runner.py](../../utilities/pipelines/tabular_runner.py)
- **Package exports**: [utilities/pipelines/__init__.py](../../utilities/pipelines/__init__.py)
- **Base resource builder (archives -> SQLite sidecars)**: [utilities/scripts/prepare_shrug_base_resources.py](../../utilities/scripts/prepare_shrug_base_resources.py)
- **STAC metadata and unit registrar**: [utilities/scripts/register_shrug_stac_metadata.py](../../utilities/scripts/register_shrug_stac_metadata.py)
- **API & URL routing**: [computing/api.py](../../computing/api.py), [computing/urls.py](../../computing/urls.py)
- **Pan-India Fuzzy & Geospatial Search**: [utilities/fuzzy_search/](../../utilities/fuzzy_search/), [docs/fuzzy_search/PAN_INDIA_FUZZY_GEOSPATIAL_SEARCH.md](../fuzzy_search/PAN_INDIA_FUZZY_GEOSPATIAL_SEARCH.md), [utilities/scripts/build_pan_india_fuzzy_gazetteer.py](../../utilities/scripts/build_pan_india_fuzzy_gazetteer.py)
- **Universal Location Codes & Zero-MCP Dossier**: [utilities/location_codes/](../../utilities/location_codes/), [public_api/place_dossier.py](../../public_api/place_dossier.py), [public_api/llms_txt.py](../../public_api/llms_txt.py), [utilities/corestack_cli.py](../../utilities/corestack_cli.py)
- **Pan-India Indic Fuzzy & Geospatial Search**: [utilities/fuzzy_search/](../../utilities/fuzzy_search/__init__.py), [PAN_INDIA_FUZZY_GEOSPATIAL_SEARCH.md](../fuzzy_search/PAN_INDIA_FUZZY_GEOSPATIAL_SEARCH.md)
- **Config & registries**: [computing/config.yaml](../../computing/config.yaml), [computing/config_loader.py](../../computing/config_loader.py), [computing/bulk_layer_generation.py](../../computing/bulk_layer_generation.py), [computing/layer_dependency/layer_generation_in_order.py](../../computing/layer_dependency/layer_generation_in_order.py), [computing/dags/build_local_layer_dags.py](../../computing/dags/build_local_layer_dags.py), [computing/pending_geoserver_sync.py](../../computing/pending_geoserver_sync.py), [computing/geoserver_cleanup.py](../../computing/geoserver_cleanup.py), [computing/pan_india_stac.py](../../computing/pan_india_stac.py), [utilities/constants.py](../../utilities/constants.py)
