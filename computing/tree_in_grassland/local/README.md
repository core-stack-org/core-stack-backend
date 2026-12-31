# Local Pan-India Tree in Grassland Pipeline

Computes the pan-India Tree in Grassland micro-watershed (MWS) vector asset
locally at native 10 m LULC resolution from pan-India annual LULC GeoTIFFs and
MWS boundaries — with no Google Earth Engine dependency and no AEZ-boundary
splitting artifacts.

- **Full pan-India runs** write to
  `<DATA_DIR>/base_layers/tree_grassland/tree_in_grassland.gpkg` by default and
  plug directly into the existing tehsil clipper
  (`computing/tree_in_grassland/tree_in_grassland_local_compute.py`), which
  resolves the `.gpkg` sibling of `PAN_INDIA_TREE_IN_GRASSLAND` via
  `resolve_indexed_vector_path()` and propagates `start_year` / `end_year`
  provenance metadata from `gpkg_contents.description` into the tehsil layer DB
  record (`misc`).
- **AEZ-subset runs** (`aez_nos=[4]`, etc.) write to an AEZ-scoped sibling file
  by default (`tree_in_grassland_aez_4.gpkg`) so they never overwrite the
  canonical pan-India asset read by tehsil clipping.
- **Interrupted runs resume** (`resume=True`, the default): progress is saved
  every 25 tiles to a hidden `.<output name>.ckpt.npz` next to the output, so
  calling the API or function again after a worker restart continues where it
  stopped. The checkpoint records run settings and input-file fingerprints, is
  discarded automatically when either changes, and is deleted after a
  successful write. Pass `resume=false` to start from scratch. Runs that also
  write a validation raster are not checkpointed.

## Methodology & Accuracy

- **Native 10 m LULC resolution**: reads level-0 pixels directly without
  downsampling, preserving isolated trees and small tree clumps in shrubland.
- **Exact WGS84 ellipsoidal 100 m circle**: meridional (`M(phi)`) and parallel
  (`N(phi) * cos(phi)`) pixel spacing are computed on the raster's datum
  ellipsoid at every row latitude (matching GeographicLib geodesic distances to
  sub-millimetre precision) and grouped into exact row-latitude kernel bands so
  results are 100% invariant to `tile_size`.
- **Exact WGS84 ellipsoidal pixel areas**: row areas use exact authalic zone
  areas on the raster's datum ellipsoid (within 0.001 ppm of GeographicLib and
  EPSG:6933).
- **Analytically exact MWS boundary coverage**: active pixels straddling an MWS
  boundary (exterior or hole rings) are weighted by their exact rectangular
  intersection area (`clip_by_rect`), eliminating sub-pixel quantization error
  while evaluating overlapping MWS independently and keeping tile seams exact.
- **Complete transition accounting**: both classes `6` (`TREES`) and `13`
  (`PLANTATION`) form `tree_mask` and map into
  `tree_in_tree_in_shrub_to_trees_area_in_ha`, so all 8 destination columns
  partition `tree_loss` across every valid LULC class (`1..13`).
- **Continuous pan-India neighbourhood**: evaluates `2 * radius + 2` tile halos
  across the full raster without truncating outside MWS boundaries.

## Modules

- `context.py`: Pure NumPy/SciPy spatial & temporal context engine, exact
  datum-ellipsoid row-latitude kernel banding, exact ellipsoidal pixel areas,
  3-year modal aggregation (`mode_three`), analytically exact per-MWS boundary
  weighting (13 metrics in hectares), and optional 5-band validation raster
  builder.
- `pan_india.py`: Tiled pan-India pipeline (`generate_pan_india_tree_in_grassland`)
  and request preflight planner (`plan_pan_india_run`), with `2 * radius + 2`
  halo padding, `OVERVIEW_LEVEL="NONE"` level-0 reads, worker-only 128 MiB GDAL
  block cache initialization, `STRtree` MWS indexing, daemonic-worker prefork
  fallback safety, input-fingerprinted `.npz` checkpoints, and atomic
  single-layer GPKG/FGB/GeoJSON output.
- `tasks.py`: Self-contained Celery task
  (`generate_pan_india_tree_in_grassland_task`), registered in
  `computing/tasks.py` for heavy-worker execution.
- `test_tree_in_grassland_local.py`: Unit and integration tests.

## Usage

REST API (queues on `celery-heavy`):

```http
POST /api/v1/pan-india/tree_in_grassland/
Content-Type: application/json

{
  "start_year": 2017,
  "end_year": 2024,
  "workers": 8,
  "overwrite": true,
  "resume": true
}
```

Direct Python / Django shell call:

```python
from computing.tree_in_grassland.local import generate_pan_india_tree_in_grassland

generate_pan_india_tree_in_grassland(
    start_year=2017,
    end_year=2024,
    workers=8,
)
```

Queue directly via Celery:

```python
from computing.tree_in_grassland.local.tasks import (
    generate_pan_india_tree_in_grassland_task,
)

generate_pan_india_tree_in_grassland_task.apply_async(
    kwargs={
        "start_year": 2017,
        "end_year": 2024,
        "workers": 8,
    },
    queue="heavy",
)
```
