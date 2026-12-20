# Multilevel Pipeline API and Parameter Reference

This document lists all **9 DRF `POST` endpoints** (6 socio-environmental + 3 Aspirational Blocks Programme), how geographic scopes and map `zoom` work, optional filter parameters, and the output files written per run.

**Source code**: [computing/api.py](../../computing/api.py), [computing/urls.py](../../computing/urls.py), [utilities/pipelines/multilevel.py](../../utilities/pipelines/multilevel.py), [utilities/pipelines/tabular_runner.py](../../utilities/pipelines/tabular_runner.py), [utilities/pipelines/abp_multilevel.py](../../utilities/pipelines/abp_multilevel.py).

## 1. Endpoints

All 9 endpoints use `POST`, share `_dispatch_multilevel_api()` in [computing/api.py](../../computing/api.py), and respect `@sync_layer_generation_if_enabled`.

| Pipeline Key | URL Path | Celery Task (`queue="nrm"`) | Inline Sync Mode |
| :--- | :--- | :--- | :--- |
| `pm25` | `/api/v1/generate_pm25/` | `generate_pm25_layer_task` | Pass `"return_result": true` |
| `rwi` | `/api/v1/generate_rwi/` | `generate_rwi_layer_task` | Pass `"return_result": true` |
| `viirs_nightlights` | `/api/v1/generate_viirs_nightlights/` | `generate_viirs_nightlights_layer_task` | Pass `"return_result": true` |
| `vcf_forest` | `/api/v1/generate_vcf_forest/` | `generate_vcf_forest_layer_task` | Pass `"return_result": true` |
| `secc_consumption` | `/api/v1/generate_secc_consumption/` | `generate_secc_consumption_layer_task` | Pass `"return_result": true` |
| `economic_census` | `/api/v1/generate_economic_census/` | `generate_economic_census_layer_task` | Pass `"return_result": true` |
| `abp_block_scorecard` | `/api/v1/generate_abp_block_scorecard/` | `generate_abp_block_scorecard_layer_task` | Pass `"return_result": true` |
| `abp_block_trajectory` | `/api/v1/generate_abp_block_trajectory/` | `generate_abp_block_trajectory_layer_task` | Pass `"return_result": true` |
| `abp_district_profile` | `/api/v1/generate_abp_district_profile/` | `generate_abp_district_profile_layer_task` | Pass `"return_result": true` |

## 2. Geographic Scope Parameters

Both flat CoRE Stack payloads (`{"state": "...", "district": "...", "block": "..."}`) and structured payloads (`{"scope": {...}, "options": {...}, "publish": {...}}`) work across all 9 endpoints, including fuzzy names, omitted `state_name`, `q=`, DIGIPIN/OLC codes, and radial `near` + `radius_km`.

| Level | Required Scope Keys | Default Output Granularity (`granularity="auto"`, no `zoom`) |
| :--- | :--- | :--- |
| `country` | `level="country"` | `state` (`26` state polygons) |
| `state` | `level="state"`, `state` | `state` (single state polygon; use `granularity="children"` for districts) |
| `district` | `level="district"`, `state`, `district` | `district` (single district polygon; use `granularity="children"` for tehsils, or `"village"` for Jammu & Kashmir where `TEHSIL` is `NULL`) |
| `tehsil` / `block` | `state`, `district`, `block` (or `tehsil_name`) | `village` (matches existing CoRE Stack tehsil APIs) |
| `gp` | `level="gp"`, `gp_id` or `gp_name` (+ optional `state`/`district`/`block`) | `gp` (dissolved Gram Panchayat polygon; use `granularity="village"` for constituent villages) |
| `mws` | `level="mws"`, plus `mws_id`, `mws_path`, or inline GeoJSON `geometry` | `mws` (area-weighted microwatershed polygon) |
| `village` | `village_ids`, `shrid2` / `shrid2s`, `lat` + `lon`, or `code` / `digipin` / `olc` / `plus_code` | `village` (or `bbox` automatically for coarse OLC/DIGIPIN cells) |
| `bbox` | `bbox: [minx, miny, maxx, maxy]` | Automatic from `zoom` or bbox degree span |

## 3. Live Web-Map `zoom` and `granularity` Rules

Defined in [resolve_contextual_granularity()](../../utilities/pipelines/multilevel.py):

| Web-Map `zoom` | Auto Output Unit | Auto Simplification Tolerance (`EPSG:4326`) |
| :---: | :--- | :---: |
| `<= 6` | `state` | `0.02°` (~2.2 km) |
| `7 – 8` | `district` | `0.006°` (~660 m) |
| `9 – 10` | `tehsil` | `0.002°` (~220 m) |
| `11 – 12` | `gp` (or `mws` when `prefer_unit="mws"`) | `0.0005°` (~55 m) |
| `>= 13` | `village` | None (full boundary detail) |

- Pass `granularity="unit"`, `"children"`, `"state"`, `"district"`, `"tehsil"`, `"gp"`, `"mws"`, or `"village"` to override automatic zoom selection.
- Pass `simplify_tolerance=0` (or omit `zoom`) to keep unsimplified geometries.

## 4. Optional Filter and Quality Parameters

All 9 pipelines return full source detail by default (`detail_level="full"`). Callers can narrow responses on the fly:

| Parameter | Pipelines | Allowed Values (Default Bold) | Effect |
| :--- | :--- | :--- | :--- |
| `detail_level` | All 9 | **`"full"`**, `"compact"`, `"raw"` | `"full"` returns summary + detailed columns; `"compact"` returns headline summary & cluster columns; `"raw"` returns native source fields only. |
| `years` | `pm25`, `viirs_nightlights`, `vcf_forest` | **`"all"`**, `"latest"`, `"2016-2020"`, or `[2019, 2020]` | Limits annual series columns while keeping trend summaries intact. |
| `stats` | `pm25`, `viirs_nightlights`, `vcf_forest` | **`"all"`**, `"mean"`, or `["mean", "max"]` | Limits annual statistics (`mean`, `min`, `max`, plus `sum` for VIIRS). |
| `categories` | `viirs_nightlights` | **`"all"`**, `["median"]`, `["average_masked"]` | Selects median-masked composite, average-masked composite, or both. |
| `include_error_metrics` | `rwi` | **`true`**, `false` | Drops RWI prediction error columns when `false`. |
| `sector` | `secc_consumption` | **`"both"`**, `"rural"`, `"urban"` | Keeps rural-only, urban-only, or combined consumption and poverty fields. |
| `include_industry_breakdown` | `economic_census` | **`true`**, `false` | Drops SHRIC industry-code columns when `false`, keeping core firm/employment columns. |
| `theme` | `abp_block_scorecard` | **`"all"`**, `"health_nutrition"`, `"education"`, `"agriculture_water"`, `"basic_infrastructure"`, `"social_financial"` | Limits KPI columns to one NITI Aayog theme while keeping overall & archetype summaries. |
| `only_aspirational` | `abp_block_scorecard`, `abp_block_trajectory` | `true`, **`false`** | Drops `NOT_ASPIRATIONAL_BLOCK` rows when `true` (helpful for state/country ABP maps). |
| `quarters` | `abp_block_trajectory` | **`"all"`**, `"latest"`, `"2025-26"`, or `["2025-03", "2026-03"]` | Limits quarterly Composite Score, Delta, and Rank columns. |
| `include_kpi_deltas` | `abp_block_trajectory` | **`true`**, `false` | Includes or hides theme-wise FY KPI gain and YoY June-2026 delta columns. |
| `min_match_confidence` | Socio-env 6 | **`"LOW"`**, `"MEDIUM"`, `"HIGH"` | Filters SHRID2 crosswalk matches by minimum confidence tier. |
| `include_match_diagnostics` | All 9 | **`true`**, `false` | Includes or hides crosswalk provenance columns (`match_method`, `matched_villages`, `abp_matched_blocks`, etc.). |
| `include_location_codes` | All 9 | `true`, **`false`** | Attaches interior-anchor `olc_code`, `digipin_code`, and `digipin_display` columns to every output polygon. |
| `use_pregenerated` | All 9 | `true`, **`false`** | Reuses cached output bundle when input file signatures and request hash match. |
| `sync_to_geoserver` | All 9 | `true`, **`false`** | Publishes `.gpkg` layer to GeoServer WFS/WMS (disabled automatically if local sync guard is active). |
| `register_layers` | All 9 | **`true`**, `false` | Saves output metadata into CoRE Stack's `Layer` DB table (tehsil-level village scope). |

## 5. One-Call Access via `/api/v2/place_dossier/`

All 9 multilevel datasets (6 socio-environmental + 3 ABP) are automatically included in `GET/POST /api/v2/place_dossier/` under `multilevel_indicators` (filter with `multilevel_datasets=pm25,abp_block_scorecard`, export tidy CSV with `output_format=csv`) and listed in `GET /api/v2/data_catalog/` and `/llms.txt`.

## 6. Example Request Payloads

### Aspirational Block Scorecard (Compact)
```json
{
  "state": "ANDHRA PRADESH",
  "district": "EAST GODAVARI",
  "block": "MAREDUMILLI",
  "detail_level": "compact",
  "return_result": true
}
```

### State-Level ABP Trajectory (Aspirational Units Only, FY 2025-26)
```json
{
  "level": "state",
  "state": "JHARKHAND",
  "granularity": "district",
  "quarters": "2025-26",
  "only_aspirational": true,
  "detail_level": "compact",
  "return_result": true
}
```

### Pan-India District Development Profile (Country Zoom)
```json
{
  "level": "country",
  "zoom": 5,
  "detail_level": "compact",
  "return_result": true
}
```

### DIGIPIN or Short Plus Code Query with Location Codes Attached
```json
{
  "digipin": "33L PC45 3TL",
  "detail_level": "compact",
  "include_location_codes": true,
  "return_result": true
}
```

## 7. Output Bundle Written Per Run

Every run writes four files under `{DATA_DIR}/layers/<scope_path>/<directory_name>/`:

1. `<layer_name>.gpkg` — Valid `EPSG:4326` GeoPackage ready for QGIS, GeoServer, or PostGIS.
2. `<layer_name>.run_metadata.json` — Request hash, input signatures, timing, crosswalk audit, column descriptions + physical units, and validation notes.
3. `<layer_name>.README.md` — Per-run human-readable summary and data cautions.
4. `<layer_name>.links.json` — File paths and GeoServer WFS/WMS URLs (when synced).
