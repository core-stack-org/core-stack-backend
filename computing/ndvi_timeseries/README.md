# AEZ-Wise Continuous Fortnightly NDVI Time-Series Pipeline

Scalable, decoupled two-part replacement for the legacy per-tehsil GEE vector pipeline (`computing/misc/ndvi_time_series.py`), built to scale NDVI time-series generation to **Pan-India (~6,500 tehsils, ~500,000 micro-watersheds)** with minimum compute time and storage.

The two parts are **completely independent** and triggered separately (with **zero GCS usage**):
- **Part 1 (`gee.py` + `hls_interpolated_ndvi.py`):** Generates AEZ-wise continuous fortnightly `int16` (`NDVI * 10,000`) rasters on Google Earth Engine and saves them as GEE Assets inside **year-wise** `ee.ImageCollection`s (`ndvi_2017_2018`, `ndvi_2018_2019`, ...).
- **Part 2 (`local.py`):** Triggered independently once the AEZ GeoTIFF(s) are placed locally — combines the local AEZ NDVI raster(s) with local 10 m `lulc_v4` rasters to generate tehsil-level MWS vector layers (`crop`, `tree`, `shrub`), update DB metadata, and publish to GeoServer.

---

## 1. Why the Legacy Pipeline Could Not Scale

Running `ndvi_time_series.py` at Pan-India scale hits three compounding bottlenecks on GEE:

1. **Per-tehsil task & asset explosion:** Every tehsil ran year-by-year sequentially on GEE, splitting tehsils with `>150` MWS into helper-account table exports (with 500-second sleep intervals), merging chunks via GEE table exports, running an `O(N_features * N_years)` GEE join across 3 separate class assets (`crop`, `tree`, `shrub`), and exporting GeoJSONs (~20-30 serial GEE tasks per tehsil -> ~150,000+ GEE tasks across India).
2. **`Computation timed out` on larger AOIs:** Passing a large multi-polygon `FeatureCollection` (`roi`) into `get_padded_ndvi_ts_image` forced GEE to union thousands of complex MWS polygon vertices on a single master node, clip 52 intermediate images to that multi-polygon, cast all 15 HLS spectral bands to float, and evaluate a 78-band (`26 dates * 3 LULC classes`) `reduceRegions` over a deep temporal regression + `+/-120`-day self-join graph.
3. **Redundant satellite & geometry work:** Neighboring tehsils repeatedly recomputed the same HLS/MODIS regression over overlapping satellite swaths and duplicated MWS polygon geometries across ~15+ intermediate and final GEE assets.

---

## 2. Decoupled Two-Part Flow

```text
================================================================================
PART 1 (GEE ONLY - Triggered First):
  computing/ndvi_timeseries/hls_interpolated_ndvi.py  (reusable HLS+MODIS NDVI)
  computing/ndvi_timeseries/gee.py                    (AEZ Asset orchestration)
================================================================================
  Inputs on GEE:
    - NASA/HLS/HLSL30/v002 + NASA/HLS/HLSS30/v002 (30 m optical NDVI)
    - MODIS/061/MOD13Q1 (250 m 16-day NDVI + SummaryQA)
    - Agro_Ecological_Zones (`ae_regcode`)
  Process per (AEZ, hydrological_year):
    - Continuous 14-day slots anchored at 2017-07-01 (+/- 4 padding fortnights)
    - 16-day HLS median + paired 16-day MODIS median -> per-pixel `linearFit()` gap-fill
    - +/- 120-day linear temporal interpolation -> trim padding slots
    - Quantize unmasked NDVI to `int16` (`round(clamp(NDVI, -1, 1) * 10000)`)
    - Clip to AEZ geometry, unmask outside/missing pixels to `-32768` (`NDVI_NODATA`)
    - `Export.image.toAsset` -> year-wise GEE `ee.ImageCollection`:
        `projects/<project>/assets/datasets/ndvi_timeseries_aez/ndvi_<y>_<y+1>/ndvi_AEZ_<aez>_<y>_<y+1>`

                  (Export/download AEZ GEE Asset(s) to local disk)
                                        |
                                        v

================================================================================
PART 2 (LOCAL ONLY - Triggered Separately): computing/ndvi_timeseries/local.py
  generate_tehsil_ndvi_vectors_local(...)
================================================================================
  Inputs on Local Disk (zero GEE / GCS calls):
    - Local AEZ NDVI GeoTIFF(s): `aez_rasters/AEZ_<aez>/ndvi_AEZ_<aez>_<y>_<y+1>.tif`
      (also auto-detects sharded GeoTIFFs `ndvi_AEZ_<aez>_<y>_<y+1>-*.tif` or `.vrt`)
    - Local Pan-India 10 m LULC v4: `base_layers/lulc/lulc_v4_<y>_<y+1>.tif`
    - Local Tehsil MWS polygons: `base_layers/tehsil_mws/<state>/<district>/<block>/...`
  Process per Tehsil:
    - Auto-detect all overlapping AEZ zones (handles multi-AEZ border tehsils)
    - Read only the tehsil's tight pixel window from AEZ NDVI + 10 m LULC v4
    - Sub-pixel 10 m -> 30 m fractional class weights for `crop`, `tree`, `shrub`
    - Single C/SciPy sparse CSR matrix multiply across all 26/27 fortnight bands (`/ 10000.0`)
    - Write 3 GeoPackages (`ndvi_timeseries_<district>_<block>_{crop|tree|shrub}.gpkg`)
    - Save Layer metadata in DB & queue/push to GeoServer (`ndvi_timeseries` workspace)
```

---

## 3. Key Design Decisions

### 3.1 AEZ-Wise, Year-Wise `ee.ImageCollection` Assets on GEE (Zero GCS)
- **~20 AEZs instead of ~6,500 tehsils:** Every pixel across India is regressed and interpolated **once** per hydrological year instead of hundreds of overlapping times.
- **Homogeneous year-wise `ee.ImageCollection`s (`ndvi_<y>_<y+1>`):** Because every AEZ image in `ndvi_2017_2018` shares the exact same 26/27 fortnight band names and `int16` dtype, each yearly collection is 100% band-homogeneous (matching `lulc_v4`) and can be `.mosaic()`ed directly in GEE.
- **Avoids GEE timeouts & multi-part bounding-box bloat:** `Export.image.toAsset` streams independent `256x256` pixel tiles without any vector `reduceRegions`. Using `aez_geom.simplify(500)` for `filterBounds` and `region=aez_geom` keeps disjoint/coastal AEZs (e.g., AEZ 18/19/20) tightly wrapped without pulling interior-India or ocean scenes.
- **Explicit `-32768` NoData inside the GEE Asset:** Outside-AEZ and missing pixels are unmasked to `-32768` before `toInt16()`, guaranteeing that however you later export the GEE asset to GeoTIFF (Drive / `geedim`), masked pixels never silently default to `0` (`NDVI = 0.0`). Use `load_aez_ndvi_collection(collection_id)` when mosaicking across AEZs inside GEE.

### 3.2 Continuous 14-Day Fortnightly Timeseries (`2017-07-01` Anchor)
- Rather than resetting to `YYYY-07-01` every year (which creates a 15- or 16-day jump across July 1), `fortnight_dates(year)` steps forward in **unbroken 14-day increments from `2017-07-01`** (`2017_2018` ends `2018-06-16` -> `2018_2019` starts `2018-06-30`, with a natural 27-slot leap adjustment in `2027_2028`).
- Matches `computing/mws/generate_hydrology_local.py` (`_build_periods`) day-for-day so `public_api/views.py` aligns fortnightly water balance (`deltaG_fortnight`) and NDVI on identical timestamps.
- Each yearly GEE asset fetches `+/- 4` extra 14-day slots (`+/- 56` days, reaching clear April/May pre-monsoon skies) before running `linearFit` and `+/- 120`-day interpolation, then trims back to the target year's dates so July monsoon frames have real `before` observations.

### 3.3 Unmasked `int16 x 10,000` Fixed-Point Quantization (3-4x Smaller Assets & Files)
- **Unmasked export (26 bands instead of 78):** Because Pan-India 10 m `lulc_v4_{y}_{y+1}.tif` already resides locally, LULC masking is NOT done on GEE. Storing one unmasked 26-band NDVI raster instead of 3 class-masked stacks cuts GEE asset quota and local disk footprint by **3x**, and allows the same AEZ assets to be reused for ZOI rings, panchayats, or farm boundaries.
- **Fixed-point `int16` scaling (`NDVI * 10,000`):** Float NDVI in `[-1.0, +1.0]` is stored as `int16` in `[-10000, +10000]` (`-32768` = `NoData`) and divided by `10000.0` locally — keeping **4 decimal places (`0.0001`)** (matching NASA's native `MOD13Q1`/`HLS` scale factor) at **3-4x smaller** compressed GeoTIFF size than `float32`.

### 3.4 Fast Local Sub-Pixel LULC Weighting & Sparse CSR Matrix Zonal Reduction
- **Zero polygon clipping loops:** `local.py` burns all tehsil MWS polygons onto the tehsil's 30 m pixel window in one C `rasterize` call (with an `all_touched=True` fallback for any sub-pixel polygon), projects 10 m LULC v4 classes (`crop`: `{8, 9, 10, 11}`, `tree`: `{6, 13}`, `shrub`: `{12}`) onto the 30 m grid via `Resampling.average` (exact `3x3` 10 m sub-pixel area fraction per 30 m NDVI pixel), and aggregates all 26/27 fortnight bands in one `scipy.sparse.csr_matrix` multiplication (`~2-3 seconds` per tehsil across 8 years).
- **Handles multi-AEZ border tehsils & sharded Drive GeoTIFFs out of the box:** `local.py` auto-detects all AEZ zones overlapping a tehsil (`>= 0.1%` area threshold) and natively reads single `.tif`, `.vrt`, or sharded `ndvi_AEZ_<aez>_<y>_<y+1>-*.tif` files without requiring any `.bands.json` sidecar.
- **Strict downstream schema compatibility:** Output GeoPackages contain strictly `["uid", *YYYY-MM-DD, "geometry"]` with explicit `float64` (`REAL`) date columns so `dpr`, `public_api`, and `stats_generator` (Mann-Kendall trend sheets) work unchanged.

---

## 4. Package Structure & Paths

```text
computing/ndvi_timeseries/
  __init__.py               # Lazy package exports (offline workers can import `local` without `ee`)
  common.py                 # Constants, continuous fortnight calendar, AEZ overlap helpers
  hls_interpolated_ndvi.py  # Reusable large-AOI-safe GEE HLS + MODIS gap-fill & interpolation
  gee.py                    # Part 1 (GEE Only): AEZ ee.ImageCollection asset orchestration
  local.py                  # Part 2 (Local Only): Local AEZ raster + LULC v4 -> tehsil MWS GeoPackages
  README.md                 # Architecture, design decisions, and usage guide
```

Default paths:
- **GEE Year-Wise `ee.ImageCollection`s:** `projects/<GEE_STORAGE_PROJECT>/assets/datasets/ndvi_timeseries_aez/ndvi_<y>_<y+1>/ndvi_AEZ_<aez>_<y>_<y+1>` (override parent folder via `base_folder_id=...`)
- **Expected Local AEZ Rasters:** `{DATA_DIR}/base_layers/on_demand/ndvi_timeseries/aez_rasters/AEZ_<aez>/ndvi_AEZ_<aez>_<y>_<y+1>.tif` (also searches sharded `ndvi_AEZ_<aez>_<y>_<y+1>-*.tif` or flat `raster_dir/`, or pass explicit `raster_paths=...`)
- **Local Tehsil Vector Outputs:** `{DATA_DIR}/layers/<state>/<district>/<block>/ndvi_timeseries_local/ndvi_timeseries_<district>_<block>_{crop|tree|shrub}.gpkg`
- **GeoServer Layers:** `ndvi_timeseries:ndvi_timeseries_<district>_<block>_{crop|tree|shrub}`

---

## 5. Usage

### Part 1 (GEE Only): Create AEZ NDVI Assets in Year-Wise `ee.ImageCollection`s
```python
from computing.ndvi_timeseries.gee import generate_aez_ndvi_rasters_on_gee

# Submit GEE Export.image.toAsset tasks (set wait_for_export=False to fire-and-forget)
res_gee = generate_aez_ndvi_rasters_on_gee(
    aez_no=2,                  # or aez_nos=[2, 6], all_aez=True, or (state, district, block)
    start_year=2017,
    end_year=2025,
    base_folder_id="projects/corestack-datasets/assets/datasets/ndvi_timeseries_aez",
    gee_account_id=4,
    wait_for_export=False,     # True waits via check_task_status until ingestion finishes
)
```

### Part 2 (Local Only, Triggered Separately): Generate Tehsil MWS Vector Layers
Once the exported AEZ GeoTIFF(s) are placed under `{DATA_DIR}/base_layers/on_demand/ndvi_timeseries/aez_rasters/` (or passed via `raster_dir` / `raster_paths`):

```python
from computing.ndvi_timeseries.local import generate_tehsil_ndvi_vectors_local

res_local = generate_tehsil_ndvi_vectors_local(
    state="maharashtra",
    district="pune",
    block="mulshi",
    start_year=2017,
    end_year=2024,
    sync_to_db=True,
    push_to_geoserver=True,
    async_geoserver=True,      # queues via Celery `geoserver` queue; False pushes inline
)
```
