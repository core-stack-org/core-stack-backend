# Deployment, Storage Setup, and Verification Runbook

This runbook gives the exact commands to set up and verify all **9 multilevel pipelines** (6 socio-environmental + 3 Aspirational Blocks Programme) on any local or production CoRE Stack machine.

**Source code**: [prepare_multilevel_base_resources.py](../../utilities/scripts/prepare_multilevel_base_resources.py), [download_abp_datasets.py](../../utilities/scripts/download_abp_datasets.py), [prepare_abp_base_resources.py](../../utilities/scripts/prepare_abp_base_resources.py), [register_multilevel_stac_metadata.py](../../utilities/scripts/register_multilevel_stac_metadata.py), [deploy_and_verify_multilevel_pipelines.py](../../utilities/scripts/deploy_and_verify_multilevel_pipelines.py), [test_multilevel_core_helpers.py](../../computing/misc/tests/test_multilevel_core_helpers.py), [test_multilevel_api_40plus.py](../../computing/misc/tests/test_multilevel_api_40plus.py), [test_abp_pipelines.py](../../computing/misc/tests/test_abp_pipelines.py).

## 1. Storage Layout (`~2.05 GB` Total Runtime Footprint)

Tracked code reads from `data/base_resources/multilevel/` (with transparent fallback to legacy `data/base_resources/shrug/` filenames if already present) and `data/base_resources/abp/`.

### A. `data/base_resources/multilevel/` (`~2.04 GB`)

| File | Size | Purpose |
| :--- | ---: | :--- |
| `shrid_keys.sqlite` | `312 MB` | Census 2011 keys, location names, allocation weights, and LGD GP-village links. |
| `pm25.sqlite` | `412 MB` | Wide PM2.5 tables (`1998-2020`: `shrid_wide`, `pc11subdist_wide`, `pc11dist_wide`). |
| `rwi.sqlite` | `87 MB` | Wide RWI + 2021 HRSL population tables (all 3 levels). |
| `viirs_nightlights.sqlite` | `456 MB` | Wide VIIRS night lights (`2012-2023`, `median` + `average_masked`, all 3 levels). |
| `vcf_forest.sqlite` | `195 MB` | Wide MODIS VCF tree canopy cover (`2001-2020`, all 3 levels). |
| `secc_consumption.sqlite` | `62 MB` | Wide SECC 2012 rural and urban consumption and poverty (all 3 levels). |
| `economic_census.sqlite` | `128 MB` | Wide Sixth Economic Census 2013 firms and employment (all 3 levels). |
| `cs_admin_shrid_crosswalk.sqlite` | `115 MB` | Precomputed 4-tier crosswalk (`630,406` rows; auto-rebuilds if `cs_admin_standard.gpkg` changes). |
| `cs_admin_multilevel_boundaries.gpkg` | `186 MB` | Pre-dissolved `states` (`26`), `districts` (`660`), and `tehsils` (`4,550`). |
| `cs_admin_shrid_crosswalk_audit.json` | `5 KB` | National and state-by-state crosswalk match audit JSON. |

### B. `data/base_resources/abp/` (`~10.6 MB`)

| File | Size | Purpose |
| :--- | ---: | :--- |
| `abp_block_scorecard.sqlite` | `644 KB` | 513 Aspirational Blocks scorecard (`Mar 2026` + `Jun 2026`), clusters, and archetypes. |
| `abp_block_trajectory.sqlite` | `2.9 MB` | 14-quarter ABP KPIs (`2023-2026`), 13 Composite Scores, 12 Delta Ranks, momentum clusters. |
| `abp_district_profile.sqlite` | `432 KB` | Pan-India 765-district multi-ministry profile, 112 AD flags, and clusters. |
| `cs_admin_abp_crosswalk.sqlite` | `6.2 MB` | Exact LGD village-to-ABP-block crosswalk (`54,661` villages) and 660/660 district crosswalk. |
| `cs_admin_abp_crosswalk_audit.json` | `1 KB` | ABP block and district crosswalk match audit JSON. |

### Option A: Copy Prebuilt Folders (Fastest — Under 1 Minute)
Copy `multilevel/` and `abp/` into `data/base_resources/`. On space-constrained machines, place them on another drive and point to them using a gitignored `data/.local_storage_map.json` (or symlink):
```json
{
  "data/base_resources/multilevel": "/mnt/external/multilevel"
}
```

### Option B: Rebuild From Raw Source Archives
```bash
# Socio-environmental datasets (from SHRUG v2.2 zips)
python utilities/scripts/prepare_multilevel_base_resources.py --raw-dir /path/to/raw_zips
python -c "from utilities.pipelines.admin_crosswalk import build_or_load_admin_shrid_crosswalk; build_or_load_admin_shrid_crosswalk()"
python -c "from utilities.pipelines.multilevel import build_multilevel_boundary_cache; build_multilevel_boundary_cache()"

# Aspirational Blocks Programme datasets (from NITI Aayog Champions of Change portal)
python utilities/scripts/download_abp_datasets.py
python utilities/scripts/prepare_abp_base_resources.py
```

## 2. Register STAC Metadata and Units (All 9 Layers, 873 Columns)

Run once after deploying code to update `data/units/stac_vector_column_descriptions.csv`, `data/STAC_specs/input/metadata/{layer_mapping,layer_descriptions,vector_column_descriptions}.csv`, and the 8-column STAC population CSV/TSV:
```bash
python utilities/scripts/register_multilevel_stac_metadata.py
```

## 3. Automated Verification

Run the single-command verifier (or individual suites):

```bash
# Single-command quick check (storage, line budgets, docs/links, STAC units, core helpers)
python utilities/scripts/deploy_and_verify_multilevel_pipelines.py --quick

# Full check (adds ABP end-to-end suite + 52-location pan-India multilevel API suite)
python utilities/scripts/deploy_and_verify_multilevel_pipelines.py
```

Individual test commands:
```bash
# 1. Core unit tests (path resolution, toponym normalizer, zoom logic, OLS trend)
python computing/misc/tests/test_multilevel_core_helpers.py -v

# 2. STAC unit schema verification (0 unknown units across all 873 registered columns)
python utilities/test_populate_stac_vector_units.py -v

# 3. Aspirational Blocks (ABP) end-to-end suite (crosswalk, clusters, zero-leakage, API, dossier)
python -m unittest computing/misc/tests/test_abp_pipelines.py -v

# 4. 52-location sparse multilevel API suite across all 26 states
python computing/misc/tests/test_multilevel_api_40plus.py
```

## 4. CLI Usage (Run Any Pipeline Without Starting Django)

```bash
python -m computing.misc.pm25 --state JHARKHAND --district BOKARO --block CHANDRAPURA --detail-level compact
python -m computing.misc.rwi --level district --state KERALA --district ALAPPUZHA
python -m computing.misc.viirs_nightlights --level country --zoom 5 --detail-level compact
python -m computing.misc.vcf_forest --level state --state SIKKIM --years 2016-2020
python -m computing.misc.secc_consumption --state RAJASTHAN --district AJMER --block AJMER --sector rural
python -m computing.misc.economic_census --state GUJARAT --district AHMADABAD --block AHMADABAD --detail-level compact
python -m computing.misc.abp_block_scorecard --state "ANDHRA PRADESH" --district "EAST GODAVARI" --block MAREDUMILLI --detail-level compact
python -m computing.misc.abp_block_trajectory --state JHARKHAND --granularity district --quarters 2025-26 --only-aspirational
python -m computing.misc.abp_district_profile --level state --state ODISHA --granularity district --detail-level compact
```

## 5. Staging & Production Rollout Checklist

1. Copy `data/base_resources/multilevel/` and `data/base_resources/abp/` onto the host (or configure `data/.local_storage_map.json`).
2. Run `python utilities/scripts/deploy_and_verify_multilevel_pipelines.py --register-stac` and confirm `READY`.
3. Run `python manage.py load_layer_mappings --dry-run` against the staging database to confirm all 9 STAC layer mappings validate cleanly before syncing to GeoServer.
