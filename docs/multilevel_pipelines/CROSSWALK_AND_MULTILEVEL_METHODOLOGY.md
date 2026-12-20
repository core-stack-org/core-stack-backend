# Crosswalk and Multilevel Aggregation Methodology

This document explains how CoRE Stack's administrative polygons (`cs_admin_standard.gpkg`, Gram Panchayats, and Microwatersheds) join to external village, block, and district tables without quietly dropping uncoded villages, double-counting totals, or leaking Aspirational Block scores onto non-aspirational neighbours.

**Source code**: [admin_crosswalk.py](../../utilities/pipelines/admin_crosswalk.py), [multilevel.py](../../utilities/pipelines/multilevel.py), [abp_multilevel.py](../../utilities/pipelines/abp_multilevel.py), [test_multilevel_core_helpers.py](../../computing/misc/tests/test_multilevel_core_helpers.py), [test_abp_pipelines.py](../../computing/misc/tests/test_abp_pipelines.py).

## 1. Why ID-Only Matching Drops Too Many Villages

In `cs_admin_standard.gpkg` (`630,406` rows across `26` states):

- `559,191` rows carry a valid Census 2011 `pc11_village_id` (`88.70%`).
- `71,215` rows (`~11.3%`) have `NULL` Census 2011 village codes (newly split villages, urban wards, outgrowths, hamlets, forests, and riverbeds).
- Some multi-village source units (`shrid2`) combine two or more Census 2011 villages. A naive join would count that `shrid2`'s population or firms twice when rolling up to a tehsil or district.

## 2. 4-Tier Admin-to-SHRID2 Crosswalk (`cs_admin_shrid_crosswalk.sqlite`)

[build_or_load_admin_shrid_crosswalk()](../../utilities/pipelines/admin_crosswalk.py) matches every polygon in `cs_admin_standard.gpkg` against open SHRID2 polygons (`shrid2_open.gpkg`) and `shrid_keys.sqlite` in four ordered tiers. All area and distance calculations use India's equal-area metric projection **`EPSG:7755`**.

| Tier | Method Key | Confidence | Rule |
| :---: | :--- | :---: | :--- |
| **1** | `exact_pc11_id` | `HIGH` | Direct Census 2011 `(state, district, subdistrict, village)` -> `shrid2` key lookup. |
| **2A** | `spatial_containment` | `HIGH` | `shapely.STRtree` intersection in `EPSG:7755` where one `shrid2` covers `>= 85%` of the polygon area (or IoU `>= 0.70`). |
| **2B** | `spatial_plus_name` | `HIGH` | Spatial overlap `>= 20%` combined with normalized Indian toponym similarity `>= 78` (`rapidfuzz`). |
| **3A** | `spatial_area_weighted` | `MEDIUM` | Multi-polygon overlap covering `>= 50%` of the polygon; stores exact per-`shrid2` area weights. |
| **3B** | `spatial_partial_overlap` | `LOW` | Partial overlap covering `15%–50%` when higher tiers do not trigger. |
| **4** | `name_plus_proximity` | `MEDIUM` | Same state + normalized name match `>= 88` within `5 km` (`EPSG:7755`). Generic labels (`forest`, `jangal`, `dpf`, `ahatmali`, `river`) are blocked via [is_generic_toponym()](../../utilities/pipelines/admin_crosswalk.py). |

### Verified Audit on Current `cs_admin_standard.gpkg`

| Metric | Count | Share |
| :--- | ---: | ---: |
| **Total admin rows** | `630,406` | `100.00%` |
| **Total matched rows** | `615,352` | **`97.61%`** |
| Tier 1 (`exact_pc11_id`) | `558,339` | `88.57%` |
| Tier 2A (`spatial_containment`) | `22,210` | `3.52%` |
| Tier 2B (`spatial_plus_name`) | `18,608` | `2.95%` |
| Tier 3A (`spatial_area_weighted`) | `11,405` | `1.81%` |
| Tier 3B (`spatial_partial_overlap`) | `4,208` | `0.67%` |
| Tier 4 (`name_plus_proximity`) | `582` | `0.09%` |
| Unmatched (protected forests `D.P.F.`/`Jangal`, riverbeds `Ahatmali`) | `15,054` | `2.39%` |
| **Match rate on coded populated villages** | `558,987 / 559,191` | **`99.96%`** |
| **Previously uncoded (`NULL` ID) polygons recovered** | `57,013` | — |
| **HIGH confidence matches** | `599,157` | **`95.04%`** |

The crosswalk records `cs_admin_standard.gpkg`'s file size and timestamp so it automatically rebuilds if CoRE Stack updates the boundary file.

## 3. Exact LGD Crosswalk and Domain Guards for Aspirational Blocks (ABP)

Revenue tehsils and development blocks do not always line up 1-to-1 — one revenue tehsil can contain both an Aspirational Block and non-aspirational sibling blocks. Joining ABP scores by tehsil name alone would falsely paint non-aspirational villages with Aspirational Block numbers.

To avoid that, [prepare_abp_base_resources.py](../../utilities/scripts/prepare_abp_base_resources.py) and [abp_multilevel.py](../../utilities/pipelines/abp_multilevel.py) build `cs_admin_abp_crosswalk.sqlite`:

1. **Exact village-level LGD block join (`495 / 513` Aspirational Blocks -> `54,661` exact admin villages)**:
   - Tier 1 (`tier1_lgd_village`): `481` blocks matched directly via LGD village-to-development-block mapping (`54,661` villages).
   - Tier 3 (`tier3_voronoi_tehsil` + `tier3_spatial_tehsil`): `14` remaining blocks inside CoRE Stack's 26 states resolved spatially.
   - `18` blocks lie in states/UTs outside `cs_admin_standard.gpkg`'s current 26-state footprint (`outside_cs_admin`), though all `513` blocks (including all `29` West Bengal blocks) stay stored in the SQLite sidecars.
2. **Sparse-coverage integrity (zero leakage)**:
   - Villages outside an Aspirational Block are explicitly tagged `NOT_ASPIRATIONAL_BLOCK` and never imputed.
   - Rollups (`district`, `state`) report `abp_matched_blocks`, `abp_aspirational_village_share_pct`, and `PARTIAL_ASPIRATIONAL_COVERAGE` when only part of the unit is aspirational.
3. **Pan-India 765-district profile (`660 / 660 = 100.0%` matched)**:
   - `649` matched via PC11/LGD codes, `8` via normalized district names, and `3` via historical/split district aliases.
4. **Domain-care fixes embedded directly in the pipelines**:
   - **April 1 fiscal-year reset guard (`abp_block_trajectory`)**: Cumulative annual screening indicators (Hypertension & Diabetes) reset to near-zero every April 1, causing Q1 June to drop ~46 percentage points vs Q4 March. Full-year gains therefore compare `March 2026` to `March 2023 Baseline` (or `March 2025` for the 13 newly added blocks), while `June 2026` is compared year-over-year against `June 2025`.
   - **NITI portal metadata bug fixes (`abp_district_profile`)**: All 6 UDISE+ school dropout indicators are properly inverted so `HIGH` `school_retention_equity_cat_cluster` actually means high retention (low dropout), and CGWB annual groundwater recharge is treated as volume (`ha-m`) instead of a negative percentage.
   - **Antyodaya-style `MiniBatchKMeans` clustering**: Polarity-aligned KPIs are grouped into sub-category clusters, 5 official NITI Aayog theme clusters (`30/30/20/15/5%` weights), overall clusters, and 4 actionable development/momentum/district archetypes. Ceiling-saturated indicators use 2-class clustering, and constant `pm_kisan_aepb_pct` is preserved raw without distorting cluster averages.

## 4. Double-Counting Prevention and Spatial Aggregation Math

[aggregate_to_units()](../../utilities/pipelines/multilevel.py) applies four exact aggregation rules:

1. **`weighted_mean`** (intensive rates and averages: PM2.5, RWI, VIIRS radiance, VCF `%` canopy, SECC per-capita consumption and poverty rates): weighted by pixel count or Census 2011 population.
2. **`sum`** (extensive totals: population, enterprises, workers, pixel counts): every village inside a multi-village `shrid2` gets its Census 2011 share (`extensive_weight <= 1.0`), and when villages aggregate up into a GP, MWS, tehsil, district, or state, per-`(unit_id, shrid2)` shares clip at `1.0` so a `shrid2` is never counted twice.
3. **`min`** and **`max`**: exact minimum or maximum across valid contributing rows.

## 5. Sub-Second Macro and MWS Rollups

- **Pre-dissolved boundary cache** (`cs_admin_multilevel_boundaries.gpkg`, `186 MB`): pre-stores dissolved `states` (`26`), `districts` (`660`), and `tehsils` (`4,550`) with SQLite indexes so country/state/district requests run in ~0.5 s instead of dissolving `630,406` villages on every call.
- **Split-district safety**: State rollups deduplicate `56` post-2011 split districts; district rollups fall back to exact `shrid_wide` aggregation for split and uncoded districts so each district gets its own true value.
- **Exact metric area before simplification**: `area_km2` is always calculated in `EPSG:7755` on unsimplified polygons before zoom-based Douglas-Peucker simplification + `shapely.make_valid()`.
- **Microwatershed (`mws`) exact area weighting**: intersects each MWS polygon against R-tree candidate admin villages in `EPSG:7755` using `intersection_area / total_intersection_area`.
