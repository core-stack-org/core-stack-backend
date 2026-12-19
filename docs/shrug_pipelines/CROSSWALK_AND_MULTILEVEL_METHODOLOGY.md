# 4-Tier SHRUG Crosswalk and Multilevel Aggregation Methodology

This document explains how CoRE Stack polygons (`cs_admin_standard.gpkg`, Gram Panchayats, and Microwatersheds) join to SHRUG v2.2 (`shrid2` and `pc11dist`) without losing uncoded villages or double-counting population and enterprise totals.

**Source code**: [shrug_crosswalk.py](../../utilities/pipelines/shrug_crosswalk.py), [multilevel.py](../../utilities/pipelines/multilevel.py), [test_shrug_core_helpers.py](../../computing/misc/tests/test_shrug_core_helpers.py).

## 1. Why ID-Only Matching Is Not Enough

In `cs_admin_standard.gpkg` (`630,406` rows across `26` states):

- `559,191` rows carry a valid Census 2011 `pc11_village_id` (`88.70%`).
- `71,215` rows have `NULL` Census 2011 village codes (newly split villages, urban wards, outgrowths, hamlets, uninhabited forests, and riverbeds).
- Some multi-village SHRUG units (`shrid2`) merge two or more Census 2011 villages. A naive join would count a single `shrid2` total twice when aggregating to a tehsil or district.

## 2. Authoritative 4-Tier Crosswalk (`cs_admin_shrid_crosswalk.sqlite`)

[build_admin_shrid_crosswalk()](../../utilities/pipelines/shrug_crosswalk.py) matches every polygon in `cs_admin_standard.gpkg` against SHRUG Open Polygons (`shrid2_open.gpkg`) and `shrug_keys.sqlite` in four ordered tiers. All area and distance calculations use India's equal-area metric projection **`EPSG:7755`**.

| Tier | Method Key | Confidence | Rule |
| :---: | :--- | :---: | :--- |
| **1** | `exact_pc11_id` | `HIGH` | Direct Census 2011 `(pc11_state_id, pc11_district_id, pc11_subdistrict_id, pc11_village_id)` -> `shrid2` lookup in `shrug_keys.sqlite`. |
| **2A** | `spatial_containment` | `HIGH` | `shapely.STRtree` intersection in `EPSG:7755` where one `shrid2` covers `>= 85%` of the admin polygon area (or IoU `>= 0.70`). |
| **2B** | `spatial_plus_name` | `HIGH` | `STRtree` spatial overlap `>= 20%` combined with normalized Indian toponym similarity `>= 78` (`rapidfuzz`). |
| **3A** | `spatial_area_weighted` | `MEDIUM` | `STRtree` multi-polygon overlap where intersecting `shrid2` units together cover `>= 50%` of the admin polygon; stores per-`shrid2` area weights. |
| **3B** | `spatial_partial_overlap` | `LOW` | Partial `STRtree` overlap covering `15%–50%` of the admin polygon when higher tiers do not trigger. |
| **4** | `name_plus_proximity` | `MEDIUM` | Same state + normalized Indian toponym match `>= 88` (`rapidfuzz`) within `5 km` centroid distance (`EPSG:7755`). Generic labels (`forest`, `jangal`, `dpf`, `ahatmali`, `river`, `uncharted`) are explicitly blocked from fuzzy matching via [is_generic_place_label()](../../utilities/pipelines/shrug_crosswalk.py). |

### Automatic Rebuild on Admin Upgrade

`cs_admin_shrid_crosswalk.sqlite` records the exact file size and modification timestamp (`admin_size`, `admin_mtime_ns`) of `cs_admin_standard.gpkg`. If CoRE Stack replaces `cs_admin_standard.gpkg` with a newer or improved boundary file, the crosswalk and pre-dissolved boundary cache detect the signature change and rebuild automatically.

### Verified Audit Results on Current `cs_admin_standard.gpkg`

Built in `217.13 s` across all `630,406` rows (`26` states):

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
| Unmatched (protected forests `D.P.F.` / `Jangal`, riverbeds `Ahatmali`, omitted by SHRUG) | `15,054` | `2.39%` |
| **Match rate on coded populated villages** | `558,987 / 559,191` | **`99.96%`** |
| **Uncoded (`NULL` ID) polygons recovered** | `57,013` | — |
| **HIGH confidence matches** | `599,157` | **`95.04%`** |

Every output layer exposes row-level provenance columns (`primary_shrid2`, `shrug_match_method`, `shrug_match_confidence`, `shrug_matched_villages`, `shrug_total_villages`), and callers can tighten the quality gate at runtime with `min_match_confidence="HIGH"` or `"MEDIUM"`.

## 3. Double-Counting Prevention and Spatial Aggregation Math

[aggregate_shrug_to_units()](../../utilities/pipelines/multilevel.py) classifies every SHRUG variable into one of four exact aggregation rules:

1. **`weighted_mean`** (intensive rates and averages: PM2.5 `ug/m3`, RWI z-score, VIIRS mean radiance, VCF `%` tree cover, SECC per-capita consumption and poverty rates):
   - Weighted by `effective_weight = weight_column * intensive_weight` (for example `pm25_num_cells`, `rwi_num_cells`, `viirs_num_cells`, `vcf_num_cells`, or `shrid_pc11_pca_tot_p`).
2. **`sum`** (extensive totals: population, enterprises, workers, raster pixel counts, VIIRS summed radiance):
   - Every village inside a multi-village `shrid2` receives its Census 2011 population/area share (`extensive_weight <= 1.0`).
   - When villages roll up into a GP, MWS, tehsil, district, or state, per-`(unit_id, shrid2)` extensive weights sum and clip at `1.0` (`unit_shrid["extensive_w"].clip(upper=1.0)`). A `shrid2` total is never counted more than once inside one output unit.
3. **`min`** and **`max`** (annual extrema): Exact minimum or maximum across valid contributing units.

## 4. Sub-Second Country, State, District, and MWS Rollups

- **Pre-dissolved boundary cache** (`cs_admin_multilevel_boundaries.gpkg`, `186 MB`): Stores dissolved `states` (`26`), `districts` (`660`), and `tehsils` (`4,550`) with SQLite key indexes so macro queries do not dissolve `630,406` village polygons on each API call.
- **Hybrid `pc11dist_wide` fast-path**:
  - For `state` granularity: rolls up directly from SHRUG's native `640`-row `pc11dist_wide` table, deduplicating post-2011 split districts (`56` shared PC11 district pairs) so state totals never double-count. The `11` uncoded districts nationwide (such as Mumbai City, Kolkata, Dima Hasao) fall back via R-tree bounding-box lookup to `shrid_wide`.
  - For `district` granularity: uses `pc11dist_wide` only for 1-to-1 unsplit districts; post-2011 split districts and uncoded districts automatically fall back to exact village-level `shrid_wide` aggregation so split districts receive distinct values.
- **Exact metric area before simplification**: In all four geometry code paths of [multilevel.py](../../utilities/pipelines/multilevel.py), `area_km2` is computed in `EPSG:7755` on **unsimplified** polygons first. When a live map supplies `zoom` or `simplify_tolerance`, `_fast_simplify()` runs Douglas-Peucker simplification followed by `shapely.make_valid()` so simplified geometries remain topologically valid in GeoPackage and GeoServer WFS/WMS.
- **Microwatershed (`mws`) exact area weighting**: Intersects each MWS polygon against R-tree candidate admin villages in `EPSG:7755` and computes `unit_area_weight = intersection_area / total_intersection_area`.
