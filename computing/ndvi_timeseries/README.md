# AEZ-Wise Continuous Fortnightly NDVI Time-Series Pipeline

Scalable, decoupled two-part replacement for the legacy per-tehsil GEE vector pipeline (`computing/misc/ndvi_time_series.py`), built to scale NDVI time-series generation to **Pan-India (~6,500 tehsils, ~500,000 micro-watersheds)** with minimum compute time and zero GEE Asset / GCS storage overhead.

The two parts are **completely independent** and triggered separately (with **zero GEE Asset storage** and **zero GCS usage**):
- **Part 1 (`gee.py` + `hls_interpolated_ndvi.py`):** Authenticates via browser-based OAuth (`ee.Authenticate()` + `ee.Initialize(project=...)`), computes AEZ-wise continuous fortnightly `int16` (`NDVI * 10,000`) rasters on Google Earth Engine, and exports them **directly to Google Drive** (`Export.image.toDrive`).
- **Part 2 (`local.py`):** Triggered independently once the Drive-exported AEZ GeoTIFF(s) (single or sharded) are downloaded locally — combines the local AEZ NDVI raster(s) with local 10 m `lulc_v4` rasters to generate tehsil-level MWS vector layers (`crop`, `tree`, `shrub`), update DB metadata, and publish to GeoServer.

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
PART 1 (GEE -> DIRECT DRIVE EXPORT):
  computing/ndvi_timeseries/hls_interpolated_ndvi.py  (reusable HLS+MODIS NDVI)
  computing/ndvi_timeseries/gee.py                    (AEZ Drive export)
================================================================================
  Auth:
    - Browser-based OAuth (`ee.Authenticate()` + `ee.Initialize(project=...)`),
      same pattern as `computing/et_downscale/et_downscale_AEZ.py` (service
      accounts cannot export directly to a user's Google Drive, and ~19 GB/year
      per AEZ exceeds manageable GEE Asset storage quota).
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
    - `Export.image.toDrive` -> Google Drive folder:
        `ndvi_timeseries_AEZ_<aez>/ndvi_AEZ_<aez>_<y>_<y+1>[-*].tif`

                (Download AEZ GeoTIFF shards from Drive to local disk)
                                        |
                                        v

================================================================================
PART 2 (LOCAL ONLY - Triggered Separately): computing/ndvi_timeseries/local.py
  generate_tehsil_ndvi_vectors_local(...)
================================================================================
  Inputs on Local Disk (zero GEE / GCS calls):
    - Local AEZ NDVI GeoTIFF(s): `aez_rasters/AEZ_<aez>/` or
      `aez_rasters/ndvi_timeseries_AEZ_<aez>/` (auto-detects sharded Drive
      GeoTIFFs `ndvi_AEZ_<aez>_<y>_<y+1>-*.tif`, single `.tif`, or `.vrt`)
    - Local Pan-India 10 m LULC v4: `base_layers/lulc/lulc_v4_<y>_<y+1>.tif`
    - Local Tehsil MWS polygons: `base_layers/tehsil_mws/<state>/<district>/<block>/...`
  Process per Tehsil:
    - Auto-detect all overlapping AEZ zones (handles multi-AEZ border tehsils)
    - Read only the tehsil's tight pixel window from matching AEZ shard(s) + 10 m LULC v4
    - Sub-pixel 10 m -> 30 m fractional class weights for `crop`, `tree`, `shrub`
    - Single C/SciPy sparse CSR matrix multiply across all 26/27 fortnight bands (`/ 10000.0`)
    - Write 3 GeoPackages (`ndvi_timeseries_<district>_<block>_{crop|tree|shrub}.gpkg`)
    - Save Layer metadata in DB & queue/push to GeoServer (`ndvi_timeseries` workspace)
```

---

## 3. Key Design Decisions

### 3.1 AEZ-Wise Direct Google Drive Export via Browser Auth (Zero GEE Asset Quota & Zero GCS)
- **~20 AEZs instead of ~6,500 tehsils:** Every pixel across India is regressed and interpolated **once** per hydrological year instead of hundreds of overlapping times.
- **Direct `Export.image.toDrive` instead of intermediate GEE Assets:** Each AEZ x year raster is ~19 GB (~170 GB across 9 years for a single AEZ), which quickly exhausts GEE Asset storage quota. Because GEE service accounts cannot write directly to a user's Google Drive, `gee.py` uses browser-based OAuth (`initialize_gee_and_drive(project_name)`), matching `computing/et_downscale/et_downscale_AEZ.py`.
- **Avoids GEE timeouts & multi-part bounding-box bloat:** `Export.image.toDrive` streams independent pixel tiles without any vector `reduceRegions`. Using `aez_geom.simplify(500)` for `filterBounds` and `region=aez_geom` keeps disjoint/coastal AEZs tightly wrapped without pulling interior-India or ocean scenes.
- **Explicit `-32768` NoData inside every GeoTIFF shard:** Outside-AEZ and missing pixels are unmasked to `-32768` (`sameFootprint=False`) before `toInt16()` and written with `formatOptions={"noData": -32768}`, guaranteeing masked pixels never default to `0` (`NDVI = 0.0`).

### 3.2 Continuous 14-Day Fortnightly Timeseries (`2017-07-01` Anchor)
- Rather than resetting to `YYYY-07-01` every year (which creates a 15- or 16-day jump across July 1), `fortnight_dates(year)` steps forward in **unbroken 14-day increments from `2017-07-01`** (`2017_2018` ends `2018-06-16` -> `2018_2019` starts `2018-06-30`, with a natural 27-slot leap adjustment in `2027_2028`).
- Matches `computing/mws/generate_hydrology_local.py` (`_build_periods`) day-for-day so `public_api/views.py` aligns fortnightly water balance (`deltaG_fortnight`) and NDVI on identical timestamps.
- Each yearly GEE export fetches `+/- 4` extra 14-day slots (`+/- 56` days, reaching clear April/May pre-monsoon skies) before running `linearFit` and `+/- 120`-day interpolation, then trims back to the target year's dates so July monsoon frames have real `before` observations.

### 3.3 Unmasked `int16 x 10,000` Fixed-Point Quantization (3-4x Smaller Files)
- **Unmasked export (26 bands instead of 78):** Because Pan-India 10 m `lulc_v4_{y}_{y+1}.tif` already resides locally, LULC masking is NOT done on GEE. Exporting one unmasked 26-band NDVI raster instead of 3 class-masked stacks cuts Drive download volume and local disk footprint by **3x**, and allows the same AEZ rasters to be reused for ZOI rings, panchayats, or farm boundaries.
- **Fixed-point `int16` scaling (`NDVI * 10,000`):** Float NDVI in `[-1.0, +1.0]` is stored as `int16` in `[-10000, +10000]` (`-32768` = `NoData`) and divided by `10000.0` locally — keeping **4 decimal places (`0.0001`)** (matching NASA's native `MOD13Q1`/`HLS` scale factor) at **3-4x smaller** compressed GeoTIFF size than `float32`.

### 3.4 Fast Local Sub-Pixel LULC Weighting & Sparse CSR Matrix Zonal Reduction
- **Zero polygon clipping loops & zero shard merging required:** `local.py` reads sharded Drive GeoTIFFs directly (skipping non-intersecting shards in `O(1)` via header bounds), burns all tehsil MWS polygons onto the tehsil's 30 m pixel window in one C `rasterize` call (with an `all_touched=True` fallback for any sub-pixel polygon), projects 10 m LULC v4 classes (`crop`: `{8, 9, 10, 11}`, `tree`: `{6, 13}`, `shrub`: `{12}`) onto the 30 m grid via `Resampling.average` (exact `3x3` 10 m sub-pixel area fraction per 30 m NDVI pixel), and aggregates all 26/27 fortnight bands in one `scipy.sparse.csr_matrix` multiplication (`~2-3 seconds` per tehsil across 8-9 years).
- **Strict downstream schema compatibility:** Output GeoPackages contain strictly `["uid", *YYYY-MM-DD, "geometry"]` with explicit `float64` (`REAL`) date columns so `dpr`, `public_api`, and `stats_generator` (Mann-Kendall trend sheets) work unchanged.

---

## 4. Package Structure & Paths

```text
computing/ndvi_timeseries/
  __init__.py               # Lazy package exports (offline workers can import `local` without `ee`)
  common.py                 # Constants, continuous fortnight calendar, AEZ overlap helpers
  hls_interpolated_ndvi.py  # Reusable large-AOI-safe GEE HLS + MODIS gap-fill & interpolation
  gee.py                    # Part 1 (GEE -> Drive): Browser-auth AEZ GeoTIFF Drive export
  local.py                  # Part 2 (Local Only): Local AEZ shards + LULC v4 -> tehsil MWS GeoPackages
  README.md                 # Architecture, design decisions, and usage guide
```

Default paths:
- **Google Drive Export Folders:** `ndvi_timeseries_AEZ_<aez>/ndvi_AEZ_<aez>_<y>_<y+1>[-*].tif` (override via `drive_folder=...` or `drive_folder_prefix=...`)
- **Local AEZ Rasters:** `{NDVI_AEZ_RASTER_DIR}/AEZ_<aez>/` or `{NDVI_AEZ_RASTER_DIR}/ndvi_timeseries_AEZ_<aez>/` (or pass explicit `raster_dir=...` / `raster_paths=...`; sharded Drive GeoTIFFs work directly without merging)
- **Local Tehsil Vector Outputs:** `{NDVI_VECTOR_OUTPUT_DIR}/<state>/<district>/<block>/.../ndvi_timeseries_<district>_<block>_{crop|tree|shrub}.gpkg`
- **GeoServer Layers:** `ndvi_timeseries:ndvi_timeseries_<district>_<block>_{crop|tree|shrub}`

---

## 5. Usage

### Part 1 (GEE -> Google Drive): Export AEZ NDVI GeoTIFFs Directly to Drive
Run interactively from Python / IPython so browser OAuth (`ee.Authenticate()`) can access your Google Drive:

```python
from computing.ndvi_timeseries.gee import generate_aez_ndvi_rasters_on_gee

# Submits Export.image.toDrive tasks and returns immediately (wait_for_export=False)
res_gee = generate_aez_ndvi_rasters_on_gee(
    aez_no=2,                         # or aez_nos=[2, 6], all_aez=True, or (state, district, block)
    start_year=2017,
    end_year=2025,
    project_name="corestack-datasets",  # GEE project used to run the computation
    wait_for_export=False,            # True blocks via check_task_status until Drive exports finish
)
```

### Part 2 (Local Only, Triggered Separately): Generate Tehsil MWS Vector Layers
Download the Drive folder(s) into `NDVI_AEZ_RASTER_DIR` (no need to merge Drive GeoTIFF shards first), then run either via Python or the REST API (`/api/v1/generate_ndvi_timeseries/`):

```python
from computing.ndvi_timeseries.local import generate_tehsil_ndvi_vectors_local

res_local = generate_tehsil_ndvi_vectors_local(
    state="rajasthan",
    district="bikaner",
    block="kolayat",
    start_year=2017,
    end_year=2025,
    sync_to_db=True,
    push_to_geoserver=True,
    async_geoserver=True,      # queues via Celery `geoserver` queue; False pushes inline
)
```

Or via `POST /api/v1/generate_ndvi_timeseries/` (supports both `"compute": "local"` and `"compute": "gee"`):

```json
{
    "state": "rajasthan",
    "district": "bikaner",
    "block": "kolayat",
    "start_year": 2017,
    "end_year": 2025,
    "compute": "local",
    "sync_to_geoserver": true,
    "regenerate_all": false
}
```
