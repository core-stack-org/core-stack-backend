# Deployment, Storage Setup, and Verification Runbook

This runbook lists the exact commands to deploy the six multilevel SHRUG pipelines on any local or production CoRE Stack server and verify every layer before going live.

**Source code**: [prepare_shrug_base_resources.py](../../utilities/scripts/prepare_shrug_base_resources.py), [register_shrug_stac_metadata.py](../../utilities/scripts/register_shrug_stac_metadata.py), [test_shrug_core_helpers.py](../../computing/misc/tests/test_shrug_core_helpers.py), [test_shrug_multilevel_api_40plus.py](../../computing/misc/tests/test_shrug_multilevel_api_40plus.py).

## 1. Storage Layout (`2.0 GB` Total Runtime Footprint)

Tracked code always reads from `data/base_resources/shrug/`. Copy the built `shrug/` directory directly into `data/base_resources/shrug/` on the target server (zero code edits required):

| File inside `data/base_resources/shrug/` | Size | Purpose |
| :--- | ---: | :--- |
| `shrug_keys.sqlite` | `312 MB` | Census 2011 keys, location names, allocation weights, and LGD GP-village links. |
| `shrug_pm25.sqlite` | `412 MB` | Wide PM2.5 tables (`1998-2020`: `shrid_wide`, `pc11subdist_wide`, `pc11dist_wide`). |
| `shrug_rwi_pop.sqlite` | `87 MB` | Wide RWI + 2021 HRSL population tables (all 3 levels, clean `rwi_*` / `pop_2021_*` names). |
| `shrug_viirs_annual.sqlite` | `456 MB` | Wide VIIRS night lights (`2012-2023`, `median` + `average_masked`, all 3 levels). |
| `shrug_vcf.sqlite` | `195 MB` | Wide MODIS VCF tree canopy cover (`2001-2020`, all 3 levels). |
| `shrug_secc_cons.sqlite` | `62 MB` | Wide SECC 2012 rural and urban consumption and poverty (all 3 levels). |
| `shrug_ec13.sqlite` | `128 MB` | Wide Sixth Economic Census 2013 firms and employment (all 3 levels). |
| `cs_admin_shrid_crosswalk.sqlite` | `115 MB` | Precomputed 4-tier crosswalk (`630,406` rows, auto-rebuilds if `cs_admin_standard.gpkg` changes). |
| `cs_admin_multilevel_boundaries.gpkg` | `186 MB` | Pre-dissolved `states` (`26`), `districts` (`660`), and `tehsils` (`4,550`). |
| `cs_admin_shrid_crosswalk_audit.json` | `5 KB` | Full national and state-by-state match audit JSON. |

### Option A: Copy Prebuilt `shrug/` Directory (Fastest — Under 1 Minute)
Place the `shrug/` folder at `data/base_resources/shrug/`. On space-constrained machines, store it on an external drive and either symlink `data/base_resources/shrug` or add a gitignored `data/.local_storage_map.json`:
```json
{
  "data/base_resources/shrug": "/mnt/external/shrug"
}
```

### Option B: Rebuild From Upstream SHRUG v2.2 Archives From Scratch
```bash
python utilities/scripts/prepare_shrug_base_resources.py --raw-dir /path/to/raw_zips
python -c "from utilities.pipelines.shrug_crosswalk import build_admin_shrid_crosswalk; build_admin_shrid_crosswalk()"
python -c "from utilities.pipelines.multilevel import build_multilevel_boundary_cache; build_multilevel_boundary_cache()"
```

## 2. Register STAC Metadata and Units

Run once after deploying code to update `data/units/stac_vector_column_descriptions.csv` and `data/STAC_specs/input/metadata/{layer_mapping,layer_descriptions,vector_column_descriptions}.csv`:
```bash
python utilities/scripts/register_shrug_stac_metadata.py
```

## 3. Single-Command Verification Suite

Run all three test suites before enabling live production sync:

```bash
# 1. Core unit tests (path resolution, toponym normalizer, zoom logic, OLS trend) — ~0.01 s
python computing/misc/tests/test_shrug_core_helpers.py -v

# 2. STAC vector unit schema verification (0 unknown units on all 159 new SHRUG columns) — ~0.4 s
python utilities/test_populate_stac_vector_units.py -v

# 3. 52-location sparse multi-level API suite across all 26 states (~40 s total)
python computing/misc/tests/test_shrug_multilevel_api_40plus.py
```

### Verified Test Coverage Summary

- **52 sparse multi-level API calls** across all `26` states in `cs_admin_standard.gpkg`:
  - `25` sparse tehsils across `25` states + `1` Jammu & Kashmir district -> villages (`TEHSIL = NULL`).
  - `6` contextual live `zoom` + `bbox` calls (`zoom=5` country -> state, `zoom=8` -> district, `zoom=10` -> tehsil, `zoom=11` -> GP, `zoom=12` + `prefer_unit="mws"` -> MWS, `zoom=14` -> village).
  - `4` state and district calls (`unit` vs `children`).
  - `6` Gram Panchayat calls across `6` states (`gp` and `village` granularity).
  - `5` Microwatershed calls (`2` local MWS files + `3` custom GeoJSON polygons across Rajasthan, Kerala, Assam).
  - `5` single-village calls (`lat`/`lon` lookup + `4` previously uncoded `NULL village_id` polygons recovered by Tiers 2–3).
- **13 additional functional API checks**: `detail_level` (`full`/`compact`/`raw`), `years`, `stats`, `categories`, `include_error_metrics`, `sector`, `include_industry_breakdown`, cache hits (`use_pregenerated=True`), graceful empty-state handling (Kerala SECC 2012), mocked GeoServer WFS publish, mocked DB `Layer` registration, and `pan_india_stac.DISK_LAYER_SPECS` pattern checks.
- **Line-budget check**: Asserts `200 <= lines(indicators.py) + lines(pipeline.py) <= 400` for all 6 pipelines and verifies legacy `antyodaya`, `livestocks`, and `facilities` imports stay intact.

## 4. CLI Usage (Run Any Pipeline Without Starting Django HTTP Server)

```bash
python -m computing.misc.pm25 --state JHARKHAND --district BOKARO --block CHANDRAPURA --detail-level compact
python -m computing.misc.rwi --level district --state KERALA --district ALAPPUZHA
python -m computing.misc.viirs_nightlights --level country --zoom 5 --detail-level compact
python -m computing.misc.vcf_forest --level state --state SIKKIM --years 2016-2020
python -m computing.misc.secc_consumption --state RAJASTHAN --district AJMER --block AJMER --sector rural
python -m computing.misc.economic_census --state GUJARAT --district AHMADABAD --block AHMADABAD --detail-level compact
```

## 5. Pre-Push Approval Checklist

1. Confirm all 6 pipeline READMEs and methodology docs are reviewed and approved.
2. Confirm `git status` shows no unintended files staged.
3. Push `feat/shrug-multilevel-pipelines` to `amit` (`git push -u amit feat/shrug-multilevel-pipelines`) only after explicit sign-off.
4. Create the Pull Request into `core-stack-org/core-stack-backend:dev` and copy `data/base_resources/shrug/` to the target server.
