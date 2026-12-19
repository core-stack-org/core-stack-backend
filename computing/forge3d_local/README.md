# Local forge3D watershed products

Generate four products from CoRE Stack **local files**:

1. A terrain landscape with the last supplied land-cover period, watershed, drainage, waterbody, village and asset overlays, plus separate relief and north-up views.
2. High-resolution report illustrations, a standalone HTML report, and an embeddable report fragment.
3. Fixed-camera land-cover and seasonal-water comparisons across 2–6 supplied periods.
4. A captioned camera flyover with MP4, SRT, script and three inspection frames.

The component runs independently of Django/Earth Engine. Nothing is published.
Each invocation writes a new timestamped folder and never overwrites sources or
previous outputs. `manifest.json` is marked `complete` only after every requested
product and the encoded video have passed validation; failures remain `failed`.

## Resolve and render locally

Run from the repository root. Resolution and grid preparation work on CPU.
Rendering requires the optional renderer in `requirements.txt` and a physical
GPU. Flyovers also need `ffmpeg` and `ffprobe`.

```bash
python -m computing.forge3d_local resolve --q 'Masalia Dumka' --offline --json --out scene.yaml
python -m computing.forge3d_local run --config scene.yaml --offline
python -m computing.forge3d_local run --mws-id 12_359307 --offline
python -m computing.forge3d_local demo --q 'मासलिया' --destination sample --offline --download-only
```

All three commands accept fuzzy `--state`, `--district`, `--block`, field text
such as `--q 'Vill Masalia Dist Dumka 814141'`, `--lat` with `--lon`, compass
coordinates, `--mws-id`, or `--code` with OLC, DIGIPIN levels 1–10 or a
`CS-*` handle. Give a short Plus Code a locality (`'44QC+F3, Masalia'`) or
reference coordinates. Coarse codes resolve at the cell centre.

`resolve` uses the local gazetteer, inventories matching `data/forge3d` samples,
configured block layers, admin boundaries and SHRUG files, and reports WGS84
bounds, centre codes and metric UTM EPSG. A result with `ready: false` lists
missing inputs in `issues` and cannot be rendered. A ready YAML references
local files by absolute path. `run` uses local inputs only.

`demo` reuses matching inputs first. With `--offline` it refuses downloads.
Otherwise a missing scene, explicit `--bbox W S E N` or different `--years FIRST LAST`
can trigger a bounded STAC and GeoServer download. The default sample is
Masalia with 2017 and 2023 land cover. Downloaded 512×512 rasters are for display.

## SHRUG v2.2 overlays

Choose a file from `local_files.shrug` for `pm25`, `rwi`, `viirs_nightlights`,
`vcf_forest`, `secc_consumption` or `economic_census`. Add an entry to
`layers` with the actual GeoPackage layer, attribute and complete tier palette.
For example, the local Chandrapura sample has one observed tier.

```yaml
- id: pm25
  label: PM2.5 risk
  path: pm25_bokaro_chandrapura.gpkg
  layer: pm25_bokaro_chandrapura
  style: choropleth
  field: pm25_risk_tier
  palette:
    SEVERE: {label: Severe, color: '#aa1133'}
```

For numeric classes set `field: pm25_latest_mean`, add `breaks: [40]` and
supply two palette entries in ascending interval order, labelled “≤ 40” and
“> 40”. Each break belongs to the lower interval. Nulls and optional `nodata`
leave the underlying texture visible. Place fills before lines and markers.
Context layers share the north-up terrain grid and legend. Comparison views
retain the original land-cover classes and water masks.

## Local manifest

Copy `scene.example.yaml` and edit the explicit file paths, watershed identifier,
palette and period labels. Paths resolve relative to the YAML, including
`output_root`. `GeoTIFF`, GeoJSON, GPKG (with optional `layer`) and other
Fiona-readable local vectors are accepted. No column-name guessing or source
class remapping occurs. `roi.field` and `roi.value` select one watershed from a
multi-feature local file; omitting them renders the supplied polygon union.

`dem.kind: elevation` and `dem.units: m` are mandatory. The existing
`terrain_raster_fabdam_pan_india.tif` contains terrain classes and must not be
used as elevation. Supply an actual DEM, e.g. the local `dem` base layer or
the `dem` GeoServer coverage. The geographic ROI selects its local UTM zone.
Height and horizontal distances therefore share metre units.

Vector styles include `choropleth`, `boundary`, `line`, `polygon` and `point`. Polygon village
boundaries remain polygons; recorded NREGA points remain point locations.
Line widths and point symbols are buffered in metric coordinates before
rasterization, so they follow the same terrain UV grid. They are display
symbols, not the physical width or footprint of a stream/asset. These raster
overlays provide a bounded, accurately draped alternative to unsupported
screen-space vector composition in the native 3D `MapScene` path.

Every period supplies an explicit integer class palette and `water_classes`.
For CoRE Stack LULC Level 3, classes 2, 3 and 4 represent water detected in
Kharif; Kharif and Rabi; and Kharif, Rabi and Zaid. The comparison shows these
source categories, not modelled floodwater or water depth. The mapped
waterbody vector layer supplies separate landscape context. A source's
declared nodata/masks and non-finite cells are respected. Nearest-neighbour
sampling preserves categorical IDs. Colors/labels and water classes must be
identical in every period. Comparisons use the intersection of valid cells
across periods; unavailable cells are grey instead of appearing as change.

## Pipeline integration and output bundle

```python
from computing.forge3d_local.pipeline import run_pipeline

run_dir = run_pipeline("/absolute/path/to/local_scene.yaml")
# report_overview.png and comparison figures can be consumed by existing reports.
# report_fragment.html uses relative image links; copy it with the complete bundle.
```

This callable is suitable for an existing local orchestrator/job worker. Use
one GPU job at a time on shared hardware; the renderer reuses one session,
material set and environment map within a run. Run it after DEM/LULC/vector
generation. Generated assets live under the configured output root and the
sample data under ignored `data/forge3d/`; code is in `computing/forge3d_local`.

| Output | Use |
| --- | --- |
| `watershed_view.png`, `watershed_plan.png` | Landscape interpretation and north-up lookup |
| `terrain_relief.png` | Relief with context layers, without the land-cover underlay |
| `report_overview.png` | High-resolution illustration with legend and source note |
| `lulc_<period>.png`, `lulc_comparison.png` | Consistent year/season comparison |
| `water_<period>.png`, `water_comparison.png` | Seasonal-water categories in each period |
| `flyover.mp4`, `.srt`, `_script.txt` | Camera orientation explainer; embedded captions |
| `flyover_frames/`, `flyover_metadata.json` | Visual inspection frames and encoder evidence |
| `report.html`, `report_fragment.html` | Responsive local report / embedding component |
| `manifest.json`, `grid.json`, `scene.resolved.yaml` | Sources, hashes, settings, GPU and timings |
| `prepared.npz` | Reprojected display arrays and layer masks |

The HTML report links the source ledger and includes feature counts from
source geometries intersecting the selected watershed. Counts do not infer
completion status, unique works, people or intervention effectiveness.

## Visual and scientific contract

The analytical job is spatial interpretation and period comparison. Actual
elevation is the substrate; upstream measured/classified layers are the
evidence. forge3D owns the 3D camera and shaded terrain. Rasterio/GeoPandas
own source alignment and overlay rasterization. Pillow owns report furniture
and a north-up companion. FFmpeg owns MP4 encoding. The HTML report scales
figures to mobile width, keeps legends/source notes visible and uses a
user-controlled video; stills provide a motion-free alternative.

| Visual layer | Encoding and local specialist QA |
| --- | --- |
| Terrain + context | Metric UTM heights, fixed source colors, explicit exaggeration; validate overlay locations against north-up plan |
| Report figure | Shared legend, source note, metric plan scale only; inspect exported PNG for clipped text |
| Period comparison | Shared terrain/camera/lighting/palette/mask; assert integer classes and stable legend semantics |
| Camera flyover | Camera movement only; inspect start/middle/end and verify actual frame count, duration and dimensions |

The geospatial/cartographic specialist pass was done locally. There is no
live UI state or hosted map replacement. Shading and tone mapping can change
rendered RGB; the legend and north-up plan preserve the unlit source palette.
The display grid is not suitable for deriving native-resolution class areas,
watershed delineation, flow routing, flood prediction or suitability scores.
Vertical exaggeration is always printed. A perspective image has no uniform
map scale, so its companion plan carries the scale bar and north arrow.

## Verification

```bash
conda run -n corestackenv python -m unittest computing.forge3d_local.tests -v
CORESTACK_FORGE3D_GPU_TEST=1 conda run --no-capture-output -n corestackenv \
  python -m unittest computing.forge3d_local.tests -v
```

Tests cover geographic alignment, category integrity, missing-data semantics,
complete elevation coverage, source immutability and legend consistency. The
opt-in native GPU fixture uses asymmetric cardinal colors to detect mirrored
or misaligned north-up output. Real-data acceptance additionally requires
running the full command and inspecting report figures and video frames.
See `ACCEPTANCE.md` for the actual sample and verification evidence.
