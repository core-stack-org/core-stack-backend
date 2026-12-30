# Fortnightly Water Detection & Waterbody Vectorization (10 m)

## Contents

1. Purpose and scope
2. Summary of classifier evaluation results
3. Architecture & pipeline in `core-stack-backend`
4. Data & inputs
5. Method
6. Parameters
7. Evaluation
8. Findings
9. Optional spatial filtering (`layer` and `use_lulc_water_mask`)
10. Placement in the LULC hierarchy
11. Limitations
12. Usage in `core-stack-backend` (API, Celery tasks & Python)
13. Glossary

---

## 1. Purpose and scope

This module (`computing/fortnightly_water/`) detects surface water at **10 m resolution once every fortnight (14 days)** from Sentinel-1 SAR and Sentinel-2 optical imagery, cleans the temporal series across continuous hydrological years anchored at **`2017-07-01`**, caches annual GeoTIFFs locally via Google Cloud Storage (GCS), and aggregates **fortnightly wet area (hectares)** onto locally generated Surface Water Bodies (SWB) polygons.

The classifier answers a question annual land-cover maps do not: not only *where* water is, but **when**, fortnight by fortnight, through the monsoon. Each fortnight it uses Sentinel-1 radar and Sentinel-2 optical imagery together where the sky is clear, and falls back to Sentinel-1 radar alone where cloud hides the ground, so the monsoon months—when surface water changes fastest and optical imagery is blind—are still mapped.

---

## 2. Summary of classifier evaluation results

The classifier with temporal correction, benchmarked against Dynamic World and the IndiaSAT v3 LULC map on ground truth independent of the model's training data (Section 7.1; June 2023 to May 2024; three water assets and six land classes, each counted once). Precision here is balanced precision; plain precision and 95% intervals are in Section 7.2.

| | precision | recall | false water on land | F1 | recall, seasonal water | recall, perennial water | recall, small water (GT_BINARY) |
|---|---|---|---|---|---|---|---|
| **our model** | 0.87 | **0.79** | 11.6% | **0.83** | **0.78** | 0.83 | **0.77** |
| Dynamic World | 0.83 | 0.77 | 16.0% | 0.80 | 0.70 | **0.94** | 0.66 |
| IndiaSAT v3 map | **0.99** | 0.34 | **0.3%** | 0.51 | 0.39 | 0.48 | 0.17 |

- **More water than Dynamic World, with over a quarter less false water.** Recall 0.79 against 0.77, false water 11.6% against 16.0%, F1 0.83 against 0.80.
- **Best on small and seasonal water.** Recall 0.77 on `GT_BINARY`'s small ponds against Dynamic World's 0.66 and IndiaSAT's 0.17, and 0.78 on seasonal water against 0.70 and 0.39.
- **Cleaner in towns than Dynamic World.** False water on built-up land 6.5%, against Dynamic World's 10%, from Sentinel alone (Section 5.3).
- **Through the monsoon.** Where cloud hides optical imagery the model switches to radar alone (+0.18 F1 under monsoon cloud over an optical model with no fallback; Section 5.2).
- **Timing.** Every pixel gets a call every 14 days, giving both per-fortnight wet area on each waterbody polygon and pixel-level weeks of water.

---

## 3. Architecture & pipeline in `core-stack-backend`

Because Surface Water Bodies (`surface_waterbodies_{district}_{block}.gpkg`) are generated locally while Sentinel-1/Sentinel-2 classification runs on Google Earth Engine (GEE), the pipeline is split into two decoupled stages orchestrated by `common.py`:

```text
POST /api/v1/generate_fortnightly_water/
  └── common.run_fortnightly_water_pipeline(...)
        │
        ├── Stage 1: water.generate_fortnightly_water(...)   [GEE -> GCS -> Local .tif]
        │     -> Resolve continuous 364-day (26-fortnight) annual windows from 2017-07-01
        │     -> Skip years already cached locally on disk (unless overwrite=True)
        │     -> Resolve tehsil boundary (local tehsil MWS union, fallback to GEE MWS asset) or custom ROI
        │     -> Build 26 fortnights + 2 padding fortnights each side on GEE -> gap-fill & majority-of-3 -> trim pad
        │     -> Export missing annual GeoTIFFs to GCS (`sync_raster_to_gcs` -> gs://<BUCKET>/nrm_raster/...)
        │     -> Download (and auto-merge if GEE sharded tiles) to local disk & stamp band names (`f_YYYYMMDD_YYYYMMDD`)
        │
        └── Stage 2: water_vector_local.vectorise_fortnightly_water(...)   [Local .tif + Local SWB -> GPKG + GeoServer]
              -> (Skipped automatically on non-tehsil custom ROI runs without `swb_vector_path`)
              -> Load local SWB polygons (`surface_waterbodies_{district}_{block}.gpkg`)
              -> Compute latitude-aware wet area (ha) per waterbody for each fortnight (`YYYY-MM-DD` columns)
              -> Carry forward fortnight columns from other years already stored in the GPKG
              -> Write `fortnightly_water_{district}_{block}.gpkg`
              -> Save `Layer` row in Postgres (`Dataset="Fortnightly Water"`, `LayerType.VECTOR`)
              -> Queue vector publishing to GeoServer (`fortnightly_water` workspace)
```

### Package layout (`computing/fortnightly_water/`)

| File | Responsibility |
|---|---|
| `common.py` | Single combined Celery task (`run_fortnightly_water_pipeline`) invoked by `computing/api.py` and `layer_generation_in_order.py`. Runs Stage 1 first, then Stage 2 once local `.tif`s are ready. |
| `water.py` | Earth Engine fortnightly water classifier, continuous 2017 fortnight calendar, Pan-India LULC v4 masking helpers, and Stage 1 Celery task (`generate_fortnightly_water`) that exports annual GeoTIFFs to GCS and downloads them locally (no SWB dependency). |
| `water_vector_local.py` | Stage 2 Celery task (`vectorise_fortnightly_water`) and local raster-on-polygon aggregation (`vectorize_fortnightly_water_on_polygons`) onto SWB waterbody polygons, DB persistence, and GeoServer queueing. |
| `model.json` | Trained linear SVM weights: three sensor cases (`fusion`, `s1`, `s2`), each holding a `pixel` and a `neighbourhood` model (bands, folded-in scaling weights, intercept, and held-out scores). |

---

## 4. Data & inputs

### 4.1 Runtime inputs

| Dataset | Source / Asset ID | Role | Resolution |
|---|---|---|---|
| Sentinel-1 GRD | `COPERNICUS/S1_GRD` (IW mode, `VV` & `VH`) | GEE classifier input; sees through cloud | 10 m |
| Sentinel-2 SR | `COPERNICUS/S2_SR_HARMONIZED` (`B3, B4, B8, B8A, B11, SCL`) | GEE classifier input where sky is clear | 10 m |
| Pan-India LULC v4 *(optional)* | `projects/corestack-datasets/assets/datasets/lulc_v4/pan_india/lulc_v4_<y>_<y+1>` | Used when `use_lulc_water_mask=True` (3-year modal water mask) or `layer` in `("indiasat", "both")` (classes `2, 3, 4`) | 10 m |
| Dynamic World V1 *(optional)* | `GOOGLE/DYNAMICWORLD/V1` | Used when `layer` in `("dw", "both")` | 10 m |
| MERIT Hydro *(optional)* | `MERIT/Hydro/v1_0_1` (`hnd <= 20 m`) | Used with `layer != "none"` | ~90 m |
| ESA WorldCover *(optional)* | `ESA/WorldCover/v200/2021` (class `50`) | Used when `built_up_rule=True` | 10 m |
| Tehsil MWS ROI *(local)* | `{DATA_DIR}/base_layers/tehsil_mws/{state}/{district}/{block}/filtered_mws_{district}_{block}_uid.*` | Tehsil clip boundary for GEE export (falls back to GEE `filtered_mws` asset if absent locally) | Vector |
| Local SWB polygons *(Stage 2)* | `{DATA_DIR}/layers/{state}/{district}/{block}/surface_water_bodies/surface_waterbodies_{district}_{block}.gpkg` | Waterbody polygons onto which fortnightly wet area (`ha`) is aggregated | Vector |

### 4.2 Training labels

The classifier was trained on the seasonal water ground truth from the flood-mapping pipelines (`seasonal_water.geojson`): **dated** polygons of 205 water bodies across India, each outlined as water or not water on specific dates (876 polygons on 459 dates between 2016 and 2025, about four dates per body).

From these, 8,715 pixels from 198 bodies were sampled (3,951 water, 4,764 not water), each paired with the Sentinel features of its own date:
- **Interior pixels** of each polygon take the polygon's label (water, or not water on a dry date).
- **Ring pixels**, 15 to 45 m outside each water polygon on the same date, are labelled not water (banks, fields, and roads adjacent to water).

Bodies range from under 500 m² to several km², spanning 69.7°–91.6° E and 9.5°–31.3° N.

---

## 5. Method

### 5.1 Continuous fortnight calendar (`FORTNIGHT_EPOCH = 2017-07-01`)

To align strictly with `ndvi_timeseries` and fortnightly hydrology (`deltaG_fortnight`), time is partitioned into an unbroken chain of **14-day slots** anchored at **`2017-07-01`**, grouped into **26 fortnights (364 days) per hydrological year** (`year_fortnight_window(year)`):

| Hydrological `year` | `start_date` (inclusive) | `end_date` (inclusive) | Fortnight count | Raster suffix |
|---|---|---|---|---|
| `2017` | `2017-07-01` | `2018-06-29` | 26 × 14 = 364 days | `_2017_2018.tif` |
| `2018` | `2018-06-30` | `2019-06-28` | 26 × 14 = 364 days | `_2018_2019.tif` |
| ... | ... | ... | ... | ... |
| `2023` | `2023-06-24` | `2024-06-21` | 26 × 14 = 364 days | `_2023_2024.tif` |
| `2024` | `2024-06-22` | `2025-06-20` | 26 × 14 = 364 days | `_2024_2025.tif` |

- **Raster band names**: `f_YYYYMMDD_YYYYMMDD` (inclusive start and end dates, e.g. `f_20230624_20230707`), stamped into local GeoTIFF band descriptions on download.
- **Vector GPKG column names**: ISO start date `YYYY-MM-DD` of each fortnight (e.g. `2023-06-24`, `2023-07-08`, ...), matching `ndvi_timeseries` and `deltaG_fortnight`.
- **Sentinel-1 composite per slot**: Median `VV` and `VH` of IW-mode scenes within ±7 days of the slot centre.
- **Sentinel-2 composite per slot**: Median across scenes in the 14-day slot after masking `SCL` classes `1, 3, 8, 9, 10, 11` (saturated, cloud shadow, medium/high cloud, cirrus, snow). A pixel has a **clear optical look** if `B3`, `B8`, and `B11` survive masking.

**Derived indices per slot:**

| Band | Formula |
|---|---|
| `VV_VH_ratio` | `VV - VH` (in dB) |
| `NDWI` | `(B3 - B8) / (B3 + B8)` |
| `MNDWI` | `(B3 - B11) / (B3 + B11)` |
| `NDVI` | `(B8 - B4) / (B8 + B4)` |

### 5.2 Sensor choice: radar fallback under cloud

| Sentinel-1 pass | Clear Sentinel-2 look | Model used |
|---|---|---|
| Yes | Yes | `fusion`: radar + optical |
| Yes | No (cloud) | `s1`: radar only |
| No | Yes | `s2`: optical only |
| No | No | `255` (`NODATA`); filled during temporal correction |

Over Jalpaiguri district in 2024, clear optical coverage existed on 78% of district-fortnights overall, 57% in kharif, and 0.9% in early July. On held-out monsoon-cloud benchmarks (39% optical withheld):

| Variant | F1 | Precision | Recall |
|---|---|---|---|
| Optical-based model, no fallback | 0.67 | 0.85 | 0.55 |
| Radar only, always | 0.80 | 0.80 | 0.80 |
| **Per-fortnight sensor choice (ours)** | **0.84** | **0.83** | **0.86** |

### 5.3 The classifier

| Sensor case | Per-pixel bands | Added in neighbourhood model (3×3 / 10 m and 5×5 / 20 m means) |
|---|---|---|
| `fusion` | `VV, VH, VV_VH_ratio, B3, B4, B8, B8A, B11, NDWI, MNDWI, NDVI` | `VV, VH, NDWI, MNDWI` (`mean3_*`, `mean5_*`) |
| `s1` (radar only) | `VV, VH, VV_VH_ratio` | `VV, VH` (`mean3_*`, `mean5_*`) |
| `s2` (optical only) | `B3, B4, B8, B8A, B11, NDWI, MNDWI, NDVI` | `NDWI, MNDWI` (`mean3_*`, `mean5_*`) |

Each sensor case evaluates both a per-pixel linear SVM and a neighbourhood linear SVM (`LinearSVC`, `C = 1`, balanced class weights, scaling folded into `model.json`); a pixel is called water if **either** model scores `sum(w_i * band_i) + intercept > 0`.

| Model | F1, bodies held out | F1, unseen region & year | F1, ponds < 1,000 m² (unseen region & year) |
|---|---|---|---|
| `fusion` | 0.88 | 0.88 | 0.56 |
| `s2` (optical only) | 0.87 | 0.86 | 0.57 |
| `s1` (radar only) | 0.80 | 0.79 | 0.07 |

### 5.4 Temporal correction & padding across annual boundaries

Each annual 26-fortnight raster is built with **`PAD = 2` extra continuous fortnights on both sides** (30 slots total), corrected in one pass, and trimmed back to the 26 target fortnights so year boundaries have real temporal neighbours:

1. **Gap fill**: Unobserved slots (`255`) take the last seen state forward in time, then backward-fill any leading unobserved slots from the first observation. Pixels never observed across all 30 slots stay `255`.
2. **Majority of 3 (`WINDOW = 3`)**: Each slot takes the majority vote of itself and its immediate before/after neighbours—removing isolated 1-fortnight radar speckle and filling isolated 1-fortnight dry flicker inside a wet spell.

```text
classifier   0 0 1 0 0 · · 1 1 1 0 1 1 1 0 0
gap filled   0 0 1 0 0 0 0 1 1 1 0 1 1 1 0 0
corrected    0 0 0 0 0 0 0 1 1 1 1 1 1 1 0 0
```

| Correction window | Precision | Recall | False water | F1 | Recall, seasonal water |
|---|---|---|---|---|---|
| **Majority of 3 (`WINDOW = 3`)** | 0.87 | **0.79** | 11.6% | **0.831** | **0.78** |
| Majority of 5 | 0.93 | 0.75 | 5.9% | 0.830 | 0.74 |
| Majority of 7 | 0.95 | 0.73 | 3.6% | 0.825 | 0.70 |

### 5.5 Local SWB waterbody polygon vectorization (`water_vector_local.py`)

Once the annual 26-band `uint8` GeoTIFFs (`1` = wet, `0` = dry, `255` = never observed) are downloaded locally:
1. **Latitude-aware pixel areas**: Per-pixel area in hectares is computed on the WGS84 sphere (`compute_pixel_area_grid * 1e-4`), matching polygon geodesic areas (`pyproj.Geod(a=6378137, b=6378137)`).
2. **Sub-pixel pond handling**: Standard polygons use pixel-centre inclusion (`all_touched=False`). Tiny ponds or narrow channels that miss every 10 m pixel centre fall back to `all_touched=True` with pixel weights scaled/capped so total credited area never exceeds the waterbody polygon's own geodesic area.
3. **Chunked multi-band reads**: The enclosing tehsil window is read in memory-bounded band chunks (`MAX_CHUNK_BYTES = 256 MB`) and reused across all polygons.
4. **Incremental year merging**: If `fortnightly_water_{district}_{block}.gpkg` already exists on disk from earlier years, `merge_existing_fortnight_columns` carries forward existing `YYYY-MM-DD` columns (matched by `UID`/`uid`) and sorts all fortnight columns chronologically.

---

## 6. Parameters

| Parameter | Default | Meaning |
|---|---|---|
| `state`, `district`, `block` | `None` | Tehsil identifier (runs both Stage 1 raster download and Stage 2 SWB vectorization). |
| `roi`, `roi_path`, `bbox`, `boundary` | `None` | Custom non-tehsil ROI (GEE asset ID, `ee.FeatureCollection`, `ee.Geometry`, GeoJSON/GPKG file path, or `[W, S, E, N]` bbox). Runs Stage 1 only unless `swb_vector_path` is also provided. |
| `asset_suffix` | `<district>_<block>` | Output naming suffix for custom ROI runs. |
| `output_dir` | `None` | Optional local directory override (defaults to `{DATA_DIR}/layers/{state}/{district}/{block}/fortnightly_water/`). |
| `start_year`, `end_year` | `None` | Hydrological year range (`>= 2017`). Exports one 26-band GeoTIFF per year `y` in `start_year..end_year`. |
| `start_date`, `end_date` | `None` | Alternative ISO date bounds (`YYYY-MM-DD`, `>= 2017-07-01`), resolved into complete 364-day annual windows. |
| `use_lulc_water_mask` | `False` | When `True`, restricts GEE computation (with 30 m neighbourhood buffer) and output to the binary mode of the latest 3 Pan-India LULC v4 years up to `end_year` (Section 9.2). |
| `lulc_mask_years` | `None` | Optional explicit list of LULC v4 start years for `lulc_water_mask`. |
| `layer` | `"none"` | Optional spatial `"where"` filter: `"none"`, `"dw"`, `"indiasat"` (Pan-India LULC v4), or `"both"` (Section 9.1). |
| `built_up_rule` | `False` | When `True`, sets ESA WorldCover built-up pixels (class `50`) to dry (`0`). |
| `weeks_only` | `False` | When `True`, exports 2 bands/year (`water_weeks`, `observed_weeks`) and vectorizes observed-pixel area-weighted averages (`water_weeks_<yr>`, `observed_weeks_<yr>`). |
| `swb_vector_path` | `None` | Optional explicit path to waterbody polygons GPKG/GeoJSON (overrides `SWB_VECTOR_OUTPUT_DIR`). |
| `gee_account_id` | `None` | `GEEAccount` primary key used by `ee_initialize`. |
| `sync_to_db` | `True` | Save/update the vector `Layer` record in Postgres (tehsil runs). |
| `sync_to_geoserver` | `True` | Queue `fortnightly_water_{district}_{block}.gpkg` for GeoServer publishing. |
| `overwrite` | `False` | Re-export GCS rasters and overwrite local `.tif`s for the requested years (still preserving other years' columns in the GPKG). |

---

## 7. Evaluation

### 7.1 Ground truth

Points were sampled inside hand-labelled polygons from five Earth Engine assets, at most eight per polygon:

| Asset | Earth Engine ID | Polygons | Points: water | Points: land | Used for |
|---|---|---|---|---|---|
| `GTSeasonal` | `projects/ee-mtpictd/assets/GTSeasonal` | 16 | 122 | 0 | recall |
| `GTPerennial` | `projects/ee-mtpictd/assets/GTPerennial` | 13 | 90 | 0 | recall |
| `GT_BINARY` | `projects/ee-vatsal/assets/GT_BINARY_LATEST` | 288 | 581 | 584 | recall, false water |
| `FarmForest` | `projects/ee-indiasat/assets/Polygon_Groundtruth/FarmForest_Groundtruth` | 255 | 0 | 2,040 (farm 880, forest 1,160) | false water |
| `IndiaSat` | `projects/ee-indiasat/assets/IndiaSat` | 1,873 | 896 (not scored) | 13,822 (built-up 10,862, barren 2,208, greenery 752) | false water |

The water polygons of `IndiaSat` overlap the training bodies of Section 4.2 and are excluded from water recall scores, leaving **793 independent water points and 16,446 land points** scored over June 2023 – May 2024.

### 7.2 Metrics

- **Recall**: Share of water points called water in at least one fortnight after correction, averaged equally across the three water assets.
- **False water**: Share of land points called water, averaged equally across the six land classes (`built-up`, `barren`, `greenery`, `farm`, `forest`, `GT_BINARY` non-water).
- **Balanced precision & F1**: `precision = recall / (recall + false_water)`, and harmonic-mean `F1`.
- **Bootstrap 95% intervals** (2,000 polygon draws): Recall `0.79 [0.71, 0.86]`, false water `11.6% [10.1, 13.2]`, F1 `0.83 [0.78, 0.87]` vs Dynamic World F1 `0.80 [0.74, 0.84]`.

### 7.3 Results

Effect of temporal correction:

| Variant | Precision | Recall | False water on land | F1 |
|---|---|---|---|---|
| Classifier, no correction | 0.74 | 0.87 | 31.1% | 0.80 |
| **Classifier + correction** | **0.87** | **0.79** | **11.6%** | **0.83** |

False water by land class:

| | Built-up | Barren | Greenery | Farm | Forest | `GT_BINARY` non-water |
|---|---|---|---|---|---|---|
| **Our model** | **6.5%** | **8.6%** | **13.0%** | **18.9%** | **8.7%** | **14.0%** |
| Dynamic World | 10.0% | 8.6% | 28.7% | 24.3% | 9.7% | 14.6% |
| IndiaSAT v3 benchmark | 0.0% | 0.7% | 0.1% | 0.7% | 0.0% | 0.0% |

By setting:

| | False water, urban | False water, rural | False water, forest | Recall, rural | Recall, forest |
|---|---|---|---|---|---|
| **Our model** | **6.1%** | **10.4%** | 13.7% | **0.78** | **0.80** |
| Dynamic World | 9.4% | 17.6% | 9.7% | 0.73 | 0.56 |
| IndiaSAT v3 benchmark | 0.0% | 0.3% | 0.6% | 0.25 | 0.17 |

---

## 8. Findings

1. **Higher F1 than both baselines** (0.83 vs 0.80 Dynamic World and 0.51 IndiaSAT v3), finding more water with >25% less false water using Sentinel-1 and Sentinel-2 alone.
2. **Strongest on small and seasonal waterbodies** (`GT_BINARY` recall 0.77 vs 0.66 and 0.17; seasonal water recall 0.78 vs 0.70 and 0.39).
3. **Uninterrupted monsoon coverage** (+0.18 F1 under monsoon cloud from the radar fallback).
4. **Temporal correction cuts false water from 31.1% to 11.6%** without erasing short seasonal spells.
5. **Remaining false positives concentrate on monsoon-flooded farmland (18.9%) and radar shadow/vegetated slopes**, which can be tightened either by aggregating strictly within SWB waterbody polygons (Stage 2) or enabling the optional spatial filters below.

---

## 9. Optional spatial filtering (`layer` and `use_lulc_water_mask`)

### 9.1 `where_layer` (`layer="dw" | "indiasat" | "both"`)

When `layer != "none"`, pixels called water are retained only where Dynamic World and/or **Pan-India LULC v4** saw water during the target window or the `LOOKBACK_YEARS = 4` years prior, within `HAND_MAX = 20 m` height above the nearest stream (`MERIT/Hydro/v1_0_1`):

| Option | Datasets combined | Asset ID & water classes |
|---|---|---|
| `"dw"` | Dynamic World V1 | `GOOGLE/DYNAMICWORLD/V1` (`label == 0` in any scene) |
| `"indiasat"` | Pan-India LULC v4 | `projects/corestack-datasets/assets/datasets/lulc_v4/pan_india/lulc_v4_<y>_<y+1>` (`predicted_label` in `{2, 3, 4}`, checked via `is_gee_asset_exists`) |
| `"both"` | Dynamic World OR Pan-India LULC v4 | Union of both, gated by `MERIT HAND <= 20 m` |

*(Note: Historical ablation tables from initial development scored the `"indiasat"` filter with LULC v3—achieving 0.92 precision, 0.76 recall, 6.6% false water, 0.83 F1 for `layer="both"`; runtime code in `water.py` now uses Pan-India LULC v4.)*

### 9.2 Modal 3-year LULC v4 water mask (`use_lulc_water_mask=True`)

For faster GEE exports when only known LULC water pixels are needed (`use_lulc_water_mask=False` by default):
- Resolves the latest 3 available `lulc_v4_<y>_<y+1>` assets at or before `end_year` (`_latest_lulc_years(end_year, n=3)`—anchored to `end_year`, never `date.today()`).
- Remaps each year to binary water (`{2, 3, 4} -> 1`, else `0`) before computing `ee.Reducer.mode()` so multi-class land ties cannot average into false water classes.
- Buffers the mask by `NEIGHBOURHOOD_BUFFER_M = 30 m` before `reduceNeighborhood` (`3×3` / `5×5` means) and masks the final output bands to `water_mask`, tagging exported raster filenames with `_lulc_mask`.

---

## 10. Placement in the LULC hierarchy

Annual LULC water classes (`2` kharif, `3` kharif+rabi, `4` perennial) identify *where* surface water exists over a hydrological year; fortnightly water sits underneath as the intra-annual time series showing *when* each waterbody fills, holds water, and dries across the 26 fortnights of each year.

---

## 11. Limitations

- Evaluation ground-truth polygons are undated snapshots; a polygon labelled water may have been dry in a particular year.
- At 10 m spatial resolution and 14-day temporal steps, ponds under ~500 m² and flood pulses shorter than a fortnight are below sensor resolution (and radar alone under heavy cloud cannot resolve ponds under ~1,000 m²).
- On unmasked rasters (`layer="none"`, `use_lulc_water_mask=False`), flooded paddy fields during peak monsoon appear as wet pixels in the raw `.tif`; Stage 2 polygon vectorization naturally confines water-area reporting to mapped SWB waterbody footprints.
- Fortnight GPKG column names start with a digit (`YYYY-MM-DD`, matching `ndvi_timeseries` and `deltaG_fortnight`), which is valid in GeoPackage/GeoJSON/PostGIS; note that strict XML/GML WFS schemas sanitize leading-digit field names.

---

## 12. Usage in `core-stack-backend` (API, Celery tasks & Python)

### 12.1 REST API (`POST /api/v1/generate_fortnightly_water/`)

Single endpoint defined in `computing/api.py` (`fortnightly_water`) and `computing/urls.py`, dispatching `run_fortnightly_water_pipeline` on the `nrm` Celery queue.

**Tehsil request (runs GEE → GCS → local `.tif` download → local SWB vectorization → DB + GeoServer):**
```json
POST /api/v1/generate_fortnightly_water/
{
  "state": "jharkhand",
  "district": "dumka",
  "block": "masalia",
  "start_year": 2023,
  "end_year": 2024,
  "compute": "local",
  "layer": "none",
  "use_lulc_water_mask": false,
  "built_up_rule": false,
  "weeks_only": false,
  "overwrite": false,
  "gee_account_id": 7
}
```

**Custom ROI request (runs GEE → GCS → local `.tif` download only, unless `swb_vector_path` is passed):**
```json
POST /api/v1/generate_fortnightly_water/
{
  "bbox": [87.10, 24.15, 87.35, 24.35],
  "asset_suffix": "masalia_test_box",
  "start_year": 2023,
  "end_year": 2023,
  "gee_account_id": 7
}
```

### 12.2 Python / Django shell usage

**1. Full pipeline (Stage 1 + Stage 2 via `common.py`):**
```python
from computing.fortnightly_water import run_fortnightly_water_pipeline

run_fortnightly_water_pipeline(
    state="jharkhand",
    district="dumka",
    block="masalia",
    start_year=2023,
    end_year=2024,
    gee_account_id=7,
)
```

**2. Stage 1 standalone — generate & download annual `.tif` rasters only (no SWB required):**
```python
from computing.fortnightly_water import generate_fortnightly_water

# Tehsil rasters -> {DATA_DIR}/layers/jharkhand/dumka/masalia/fortnightly_water/*.tif
tif_paths = generate_fortnightly_water(
    state="jharkhand",
    district="dumka",
    block="masalia",
    start_year=2023,
    end_year=2024,
    gee_account_id=7,
)

# Custom ROI rasters -> /tmp/fw_custom/fortnightly_water_my_roi_2023_2024.tif
roi_tifs = generate_fortnightly_water(
    bbox=[87.10, 24.15, 87.35, 24.35],
    asset_suffix="my_roi",
    output_dir="/tmp/fw_custom",
    start_year=2023,
    end_year=2023,
    gee_account_id=7,
)
```

**3. Stage 2 standalone — vectorize already-downloaded local `.tif`s onto SWB polygons:**
```python
from computing.fortnightly_water import vectorise_fortnightly_water

# Vectorize specific years (or omit start_year/end_year to auto-discover all downloaded yearly .tifs)
vectorise_fortnightly_water(
    state="jharkhand",
    district="dumka",
    block="masalia",
    start_year=2023,
    end_year=2024,
)
```

### 12.3 Ordered layer generation (`layer_generation_in_order.py`)

Both `GEE_TASK_REGISTRY` and `LOCAL_TASK_REGISTRY` register `"generate_fortnightly_water"` and `"fortnightly_water"` pointing to `run_fortnightly_water_pipeline`. In `local_layer_map.json`, schedule it after `generate_swb` with `"pass_gee_account_id": true` and `"use_global_args": true`.

### 12.4 Outputs & storage layout

Under `{DATA_DIR}/layers/{state}/{district}/{block}/fortnightly_water/` (configured via `generate_fortnightly_water` in `computing/config.yaml`):

1. **Cached annual GeoTIFFs (local only, not pushed to GeoServer)**:
   - Filename: `fortnightly_water_{district}_{block}[_lulc_mask][_{layer}]_{yr}_{yr+1}.tif` (or `fortnightly_water_weeks_...` when `weeks_only=True`)
   - Grid: `10 m`, `EPSG:4326`, `uint8` (`1` = water, `0` = not water, `255` = never observed)
   - Band descriptions: 26 continuous fortnight labels (`f_YYYYMMDD_YYYYMMDD`)
2. **Vectorized SWB GeoPackage (saved to DB & pushed to GeoServer)**:
   - Filename: `fortnightly_water_{district}_{block}.gpkg`
   - GeoServer workspace / layer: `fortnightly_water:fortnightly_water_{district}_{block}`
   - Postgres `Dataset`: `"Fortnightly Water"` (`LayerType.VECTOR`)
   - Attributes: All input SWB polygon columns (`UID`, `MWS_UID`, `area_ored`, catchment/stream-order/census attributes, etc.) + chronological fortnight columns (`2017-07-01`, `2017-07-15`, ...) holding **wet surface area in hectares (`float`, rounded to 4 decimals = 1 m²)**.

---

## 13. Glossary

| Term | Meaning |
|---|---|
| `FORTNIGHT_EPOCH` | `2017-07-01`, the global anchor date for all continuous 14-day slots across hydrological years |
| Hydrological year (`year`) | A 364-day (26-fortnight) window starting at `2017-07-01 + 364 * (year - 2017)` days |
| Clear optical look | A pixel where Sentinel-2 `B3`, `B8`, and `B11` survive `SCL` cloud/shadow/snow masking in that fortnight |
| `fusion` / `s1` / `s2` | The three linear SVM sensor cases in `model.json`, selected per pixel and fortnight by data availability |
| Neighbourhood model | Companion linear SVM using `3×3` (10 m) and `5×5` (20 m) mean bands alongside per-pixel bands |
| Temporal correction | Forward/backward gap fill across `255` slots followed by a 3-fortnight majority filter (`PAD = 2` slots trimmed on each side) |
| SWB vectorization | Local aggregation of `pixel == 1` geodesic areas (ha) inside `surface_waterbodies_{district}_{block}.gpkg` polygons |
