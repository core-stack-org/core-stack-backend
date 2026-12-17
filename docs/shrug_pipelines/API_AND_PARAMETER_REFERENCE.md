# Multilevel SHRUG API and Parameter Reference

This document specifies all six DRF `POST` endpoints, contextual geographic levels, live web-map `zoom` behavior, optional payload reduction parameters, and output files.

**Source code**: [computing/api.py](../../computing/api.py), [computing/urls.py](../../computing/urls.py), [utilities/pipelines/multilevel.py](../../utilities/pipelines/multilevel.py), [utilities/pipelines/tabular_runner.py](../../utilities/pipelines/tabular_runner.py).

## 1. Endpoints

All endpoints use `POST`, share `_dispatch_multilevel_shrug_api()` in [computing/api.py](../../computing/api.py), and respect `@sync_layer_generation_if_enabled`.

| Pipeline Key | URL Path | Celery Task (`queue="nrm"`) | Inline Sync Mode |
| :--- | :--- | :--- | :--- |
| `pm25` | `/api/v1/generate_pm25/` | `generate_pm25_layer_task` | Pass `"return_result": true` |
| `rwi` | `/api/v1/generate_rwi/` | `generate_rwi_layer_task` | Pass `"return_result": true` |
| `viirs_nightlights` | `/api/v1/generate_viirs_nightlights/` | `generate_viirs_nightlights_layer_task` | Pass `"return_result": true` |
| `vcf_forest` | `/api/v1/generate_vcf_forest/` | `generate_vcf_forest_layer_task` | Pass `"return_result": true` |
| `secc_consumption` | `/api/v1/generate_secc_consumption/` | `generate_secc_consumption_layer_task` | Pass `"return_result": true` |
| `economic_census` | `/api/v1/generate_economic_census/` | `generate_economic_census_layer_task` | Pass `"return_result": true` |

## 2. Geographic Scope Parameters

Both flat CoRE Stack payloads (`{"state": "...", "district": "...", "block": "..."}`) and structured multilevel payloads (`{"scope": {...}, "options": {...}, "publish": {...}}`) are supported.

| Level | Required Scope Keys | Default Output Granularity (`granularity="auto"`, no `zoom`) |
| :--- | :--- | :--- |
| `country` | `level="country"` | `state` (`26` state polygons) |
| `state` | `level="state"`, `state` | `state` (single state polygon; use `granularity="children"` for districts) |
| `district` | `level="district"`, `state`, `district` | `district` (single district polygon; use `granularity="children"` for tehsils, or `"village"` for Jammu & Kashmir where `TEHSIL` is `NULL`) |
| `tehsil` / `block` | `state`, `district`, `block` (or `tehsil_name`) | `village` (backward-compatible with existing CoRE Stack tehsil APIs) |
| `gp` | `level="gp"`, `gp_id` or `gp_name` (+ optional `state`/`district`/`block`) | `gp` (dissolved Gram Panchayat polygon; use `granularity="village"` for constituent villages) |
| `mws` | `level="mws"`, plus `mws_id`, `mws_path`, or inline GeoJSON `geometry` | `mws` (area-weighted microwatershed polygon) |
| `village` | `village_ids`, `shrid2` / `shrid2s`, `lat` + `lon`, or `code` / `digipin` / `olc` / `plus_code` | `village` (or `bbox` automatically for coarse OLC/DIGIPIN cells) |
| `bbox` | `bbox: [minx, miny, maxx, maxy]` | Automatic from `zoom` or bbox degree span |

## 3. Contextual Live Web-Map `zoom` and `granularity` Rules

Defined in [resolve_contextual_granularity()](../../utilities/pipelines/multilevel.py):

| Web-Map `zoom` | Auto Output Unit | Auto Simplification Tolerance (`EPSG:4326`) |
| :---: | :--- | :---: |
| `<= 6` | `state` | `0.02°` (~2.2 km) |
| `7 – 8` | `district` | `0.006°` (~660 m) |
| `9 – 10` | `tehsil` | `0.002°` (~220 m) |
| `11 – 12` | `gp` (or `mws` when `prefer_unit="mws"`) | `0.0005°` (~55 m) |
| `>= 13` | `village` | None (full boundary detail) |

- Pass `granularity="unit"`, `"children"`, `"state"`, `"district"`, `"tehsil"`, `"gp"`, `"mws"`, or `"village"` to override automatic zoom selection.
- Pass `simplify_tolerance=0` (or omit `zoom`) to disable geometry simplification.

## 4. Optional Payload Reduction and Quality Parameters

All pipelines keep full SHRUG detail by default (`detail_level="full"`). Callers can trim payloads on demand:

| Parameter | Pipelines | Allowed Values (Default Bold) | Effect |
| :--- | :--- | :--- | :--- |
| `detail_level` | All 6 | **`"full"`**, `"compact"`, `"raw"` | `"full"` emits summary + native columns; `"compact"` emits only concise human-readable summary columns; `"raw"` emits native SHRUG fields only. |
| `years` | `pm25`, `viirs_nightlights`, `vcf_forest` | **`"all"`**, `"latest"`, `"2016-2020"`, or `[2019, 2020]` | Restricts annual columns to selected years while keeping summary trend indicators intact. |
| `stats` | `pm25`, `viirs_nightlights`, `vcf_forest` | **`"all"`**, `"mean"`, or `["mean", "max"]` | Restricts annual statistics (`mean`, `min`, `max`, plus `sum` for VIIRS). |
| `categories` | `viirs_nightlights` | **`"all"`**, `["median"]`, `["average_masked"]` | Selects median-masked composite, average-masked composite, or both. |
| `include_error_metrics` | `rwi` | **`true`**, `false` | Drops RWI prediction error columns when `false`. |
| `sector` | `secc_consumption` | **`"both"`**, `"rural"`, `"urban"` | Keeps rural-only, urban-only, or combined consumption and poverty fields. |
| `include_industry_breakdown` | `economic_census` | **`true`**, `false` | Drops 100+ SHRIC industry-code columns when `false`, keeping core firm/employment columns. |
| `min_match_confidence` | All 6 | **`"LOW"`**, `"MEDIUM"`, `"HIGH"` | Filters crosswalk matches by minimum confidence tier. |
| `include_match_diagnostics` | All 6 | **`true`**, `false` | Includes or hides `primary_shrid2`, `shrug_match_method`, `shrug_match_confidence`, `shrug_matched_villages`, `shrug_total_villages`. |
| `include_location_codes` | All 6 | `true`, **`false`** | Attaches interior-anchor `olc_code`, `digipin_code`, and `digipin_display` columns to every output polygon. |
| `use_pregenerated` | All 6 | `true`, **`false`** | Reuses cached output bundle when input file signatures and request hash match. |
| `sync_to_geoserver` | All 6 | `true`, **`false`** | Publishes `.gpkg` layer to GeoServer WFS/WMS (disabled automatically if local sync guard is active). |
| `register_layers` | All 6 | **`true`**, `false` | Saves output metadata into CoRE Stack `Layer` DB table (tehsil-level village scope). |

## 5. One-Call Zero-MCP Access via `/api/v2/place_dossier/`

Every SHRUG v2.2 dataset is also returned automatically inside `GET/POST /api/v2/place_dossier/` under `shrug_indicators` (toggle with `include_shrug=true|false`, filter with `shrug_datasets=pm25,rwi`, export tidy Excel/pandas CSV with `output_format=csv`) and cataloged in `GET /api/v2/data_catalog/` and `/llms.txt`.

## 6. Example Request Payloads

### DIGIPIN or Short Plus Code Request with Location Codes Attached
```json
{
  "digipin": "33L PC45 3TL",
  "detail_level": "compact",
  "include_location_codes": true,
  "return_result": true
}
```

### Standard CoRE Stack Tehsil Request (Full Detail)
```json
{
  "state": "JHARKHAND",
  "district": "BOKARO",
  "block": "CHANDRAPURA",
  "return_result": true
}
```

### Live Map Zoom Request (Country View, Compact Payload)
```json
{
  "level": "country",
  "zoom": 5,
  "detail_level": "compact",
  "return_result": true
}
```

### Custom Microwatershed Polygon Request
```json
{
  "level": "mws",
  "mws_id": "mws_raj_ajmer",
  "geometry": {
    "type": "Polygon",
    "coordinates": [[[74.55, 26.35], [74.70, 26.35], [74.70, 26.50], [74.55, 26.50], [74.55, 26.35]]]
  },
  "detail_level": "compact",
  "return_result": true
}
```

## 7. Output Bundle Written Per Run

Every run writes four deterministic artifacts under `{DATA_DIR}/layers/<scope_path>/<directory_name>/`:

1. `<layer_name>.gpkg` — Valid `EPSG:4326` GeoPackage ready for QGIS, GeoServer, or PostGIS.
2. `<layer_name>.run_metadata.json` — Request hash, input signatures, timing breakdown, crosswalk match audit, column descriptions + physical units, and validation issues.
3. `<layer_name>.README.md` — Per-run human-readable summary and data cautions.
4. `<layer_name>.links.json` — Paths and GeoServer WFS/WMS URLs (when synced).
