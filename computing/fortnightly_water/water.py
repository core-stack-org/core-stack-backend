"""Fortnightly water at 10 m from Sentinel-1 and Sentinel-2, for any area and any date range.

Every 10 m pixel is called water or not water once a fortnight, then the series is cleaned over the whole
range. Everything runs inside Google Earth Engine; only the finished GeoTIFF comes back.

  slots        14-day slots from the start date (a leftover under a week joins the last one), plus two
               extra slots each side so the ends get cleaned with real neighbours
  per slot     median Sentinel-1 VV and VH within 7 days of the slot centre, and the median of the
               slot's cloud-masked Sentinel-2 scenes
  sensor       radar + a clear optical look -> fusion model, radar only (cloud) -> radar model,
               optical only (no radar pass) -> optical model, neither -> no data (255)
  models       each case has a per-pixel and a neighbourhood linear model (model.json); water if either
               says so. Linear, so it runs as band arithmetic: sum(w * band) + b > 0
  correction   unseen slots take the last seen state, then each slot takes the majority of itself and its
               two neighbours: a lone wet fortnight goes, a lone dry one inside a wet spell is filled
  layer        optional: keep water only where Dynamic World or IndiaSAT saw water in the range or the 4
               years before, on pixels within 20 m of their nearest stream (MERIT HAND)
  output       one band per fortnight (1 water, 0 not, 255 never observed), or weeks of water

    generate_fortnightly_water(
        state="west bengal",
        district="jalpaiguri",
        block="mal",
        start_year=2023,
        end_year=2023,
        gee_account_id=1,
    )

Method, evaluation and every option: README.md.
"""

import json
import os
import time
from datetime import date, timedelta
from pathlib import Path

import ee
from computing.models import Dataset, LayerType
from computing.utils import save_layer_info_to_db, update_layer_sync_status
from gee_computing.models import GEEAccount
from nrm_app.celery import app
from utilities.constants import (
    AEZ,
    GEE_PATHS,
    LulcClass,
    PAN_INDIA_LULC_V4_DATASET,
)
from utilities.gee_utils import (
    check_task_status,
    ee_initialize,
    export_raster_asset_to_gee,
    gcs_file_exists,
    get_gee_dir_path,
    is_gee_asset_exists,
    make_asset_public,
    sync_raster_gcs_to_geoserver,
    sync_raster_to_gcs,
    valid_gee_text,
)

DATASET_NAME = "Fortnightly Water"
GEOSERVER_WORKSPACE = "fortnightly_water"
GEOSERVER_STYLE = "fortnightly_water_style"
SCALE = 10

MODEL = Path(__file__).resolve().parent / "model.json"
LEN = 14  # days in a slot
PAD = 2  # slots built either side of the range, then dropped
WINDOW = 3  # slots in the majority vote
NODATA = 255
S1_DAYS = 7  # Sentinel-1 scenes within this many days of the slot centre
BAD_SCL = [
    1,
    3,
    8,
    9,
    10,
    11,
]  # Sentinel-2 scene classes masked out: saturated, shadow, cloud, cirrus, snow
OPTICAL = ["B3", "B4", "B8", "B8A", "B11"]

# the optional "where" layer
DW = "GOOGLE/DYNAMICWORLD/V1"
INDIASAT = "projects/corestack-datasets/assets/datasets/LULC_v3_river_basin/pan_india_lulc_v3_{}_{}"
INDIASAT_WATER = (2, 3, 4)
INDIASAT_YEARS = range(
    2017, 2025
)  # IndiaSAT v3 maps on Earth Engine, 2017-18 to 2024-25
LOOKBACK_YEARS = 4
HAND_MAX = 20  # metres above the nearest stream
LAYERS = ("none", "dw", "indiasat", "both")

WORLDCOVER = (
    "ESA/WorldCover/v200/2021"  # only for the optional built-up rule (class 50)
)
GAUL = "FAO/GAUL/2015/level2"  # district boundaries
SMALL_KM2 = 25  # below this the GeoTIFF downloads straight away

LULC_START_YEAR = 2017
LULC_MASK_YEARS_COUNT = 3
LULC_WATER_CLASSES = (
    int(LulcClass.KHARIF_WATER),
    int(LulcClass.KHARIF_RABI_WATER),
    int(LulcClass.KHARIF_RABI_ZAID_WATER),
)
NEIGHBOURHOOD_BUFFER_M = 30  # covers the 20 m (5x5) kernel in with_means with grid-shift margin


# ----------------------------- setup -----------------------------
def ee_init(project=None):
    """Earth Engine on EE_PROJECT (or `project`). A service account key in EE_SERVICE_ACCOUNT_KEY is used
    if set, otherwise the credentials from `earthengine authenticate`."""
    project = project or os.getenv("EE_PROJECT")
    key = os.getenv("EE_SERVICE_ACCOUNT_KEY")
    if key and os.path.exists(key):
        creds = ee.ServiceAccountCredentials(json.load(open(key))["client_email"], key)
        ee.Initialize(creds, project=project)
    else:
        ee.Initialize(project=project)
    return ee


def load_model(path=MODEL):
    return json.loads(Path(path).read_text())


def district(ee, name, state=None):
    """A district boundary from FAO GAUL by name. A name used in two states needs `state`."""
    fc = (
        ee.FeatureCollection(GAUL)
        .filter(ee.Filter.eq("ADM0_NAME", "India"))
        .filter(ee.Filter.eq("ADM2_NAME", name))
    )
    if state:
        fc = fc.filter(ee.Filter.eq("ADM1_NAME", state))
    states = sorted(set(fc.aggregate_array("ADM1_NAME").getInfo()))
    if not states:
        raise ValueError(
            f"no district called {name!r}" + (f" in {state}" if state else "")
        )
    if len(states) > 1:
        raise ValueError(f"{name!r} is a district in {', '.join(states)}; pass state")
    return fc.geometry()


def boundary(ee, path):
    """A local GeoJSON / shapefile boundary, dissolved and flattened to 2-D (needs geopandas)."""
    import geopandas as gpd
    import shapely

    g = gpd.read_file(path)
    g = g.set_crs(4326) if g.crs is None else g.to_crs(4326)
    shape = shapely.force_2d(g.union_all()).buffer(0)
    if shape.is_empty:
        raise ValueError(f"{path} has no usable polygon in it")
    return ee.Geometry(shape.__geo_interface__)


# ----------------------------- slots -----------------------------
def _d(x):
    return x if isinstance(x, date) else date.fromisoformat(str(x)[:10])


def slots(start, end):
    """(start, end, centre) per 14-day slot, end exclusive, covering start..end (both included)."""
    start, stop = _d(start), _d(end) + timedelta(days=1)
    out, s = [], start
    while s < stop:
        e = min(s + timedelta(days=LEN), stop)
        if (stop - e).days < 7:  # a leftover under a week joins this slot
            e = stop
        out.append((s, e, s + (e - s) / 2))
        s = e
    return out


def padded(start, end, pad=PAD):
    asked = slots(start, end)
    first, last = asked[0][0], asked[-1][1]
    before = [
        (first - timedelta(days=LEN * k), first - timedelta(days=LEN * (k - 1)))
        for k in range(pad, 0, -1)
    ]
    after = [
        (last + timedelta(days=LEN * k), last + timedelta(days=LEN * (k + 1)))
        for k in range(pad)
    ]
    return (
        [(s, e, s + (e - s) / 2) for s, e in before]
        + asked
        + [(s, e, s + (e - s) / 2) for s, e in after]
    )


def label(s, e):
    """'f_20231101_20231114': the dates are in the band name."""
    return f"f_{s:%Y%m%d}_{(e - timedelta(days=1)):%Y%m%d}"


# ----------------------------- one fortnight -----------------------------
def _empty(ee, names):
    """A fully masked image with these bands, so a slot with no scene still has them."""
    return ee.Image.constant([0] * len(names)).rename(names).updateMask(ee.Image(0))


def _base_collections(ee, region, all_slots):
    """Pre-filter Sentinel-1 and Sentinel-2 collections once over region.bounds() and the outer date span."""
    bounds = region.bounds(1)
    s1_start = ee.Date(str(all_slots[0][2])).advance(-(S1_DAYS + 1), "day")
    s1_end = ee.Date(str(all_slots[-1][2])).advance(S1_DAYS + 1, "day")
    s1_col = (
        ee.ImageCollection("COPERNICUS/S1_GRD")
        .filterBounds(bounds)
        .filterDate(s1_start, s1_end)
        .filter(ee.Filter.eq("instrumentMode", "IW"))
        .filter(ee.Filter.listContains("transmitterReceiverPolarisation", "VV"))
        .filter(ee.Filter.listContains("transmitterReceiverPolarisation", "VH"))
        .select(["VV", "VH"])
    )

    s2_start = str(all_slots[0][0])
    s2_end = str(all_slots[-1][1])
    s2_col = (
        ee.ImageCollection("COPERNICUS/S2_SR_HARMONIZED")
        .filterBounds(bounds)
        .filterDate(s2_start, s2_end)
    )
    return s1_col, s2_col


def features(ee, region, start, end, centre, s1_col=None, s2_col=None):
    """The slot's bands, plus where it has a clear optical look and where it has radar."""
    if s1_col is None:
        s1_col = (
            ee.ImageCollection("COPERNICUS/S1_GRD")
            .filterBounds(region)
            .filter(ee.Filter.eq("instrumentMode", "IW"))
            .filter(ee.Filter.listContains("transmitterReceiverPolarisation", "VV"))
            .filter(ee.Filter.listContains("transmitterReceiverPolarisation", "VH"))
            .select(["VV", "VH"])
        )
    s1 = (
        s1_col.filterDate(
            ee.Date(str(centre)).advance(-S1_DAYS, "day"),
            ee.Date(str(centre)).advance(S1_DAYS, "day"),
        )
        .merge(ee.ImageCollection([_empty(ee, ["VV", "VH"])]))
        .median()
    )

    def clear(img):
        ok = img.select("SCL").remap(BAD_SCL, [0] * len(BAD_SCL), 1)
        return img.select(OPTICAL).updateMask(ok)

    if s2_col is None:
        s2_col = ee.ImageCollection("COPERNICUS/S2_SR_HARMONIZED").filterBounds(region)
    opt = (
        s2_col.filterDate(str(start), str(end))
        .map(clear)
        .merge(ee.ImageCollection([_empty(ee, OPTICAL)]))
        .median()
    )
    b3, b4, b8, b11 = (opt.select(b) for b in ("B3", "B4", "B8", "B11"))
    nd = lambda a, b, n: a.subtract(b).divide(a.add(b).add(1e-6)).rename(n)
    vv, vh = s1.select("VV"), s1.select("VH")
    img = (
        vv.rename("VV")
        .addBands(vh.rename("VH"))
        .addBands(vv.subtract(vh).rename("VV_VH_ratio"))
        .addBands(nd(b3, b8, "NDWI"))
        .addBands(nd(b3, b11, "MNDWI"))
        .addBands(nd(b8, b4, "NDVI"))
        .addBands(opt.select(OPTICAL))
    )
    return img, b3.mask().And(b8.mask()).And(b11.mask()), vv.mask().And(vh.mask())


def with_means(ee, img, bands):
    """Add the neighbourhood bands a model reads: mean3_X / mean5_X = band X averaged over the 3x3 / 5x5
    window. Taken on the masked image, so cloud and missing passes drop out of the average.
    """
    for k, radius in ((3, 10), (5, 20)):
        src = sorted({b.split("_", 1)[1] for b in bands if b.startswith(f"mean{k}_")})
        if src:
            m = img.select(src).reduceNeighborhood(
                ee.Reducer.mean(), ee.Kernel.square(radius, "meters")
            )
            img = img.addBands(m.rename([f"mean{k}_{c}" for c in src]))
    return img


def _twins(entry):
    """A sensor case holds a pixel model and a neighbourhood model."""
    if "_twins" in entry:
        return entry["_twins"]
    return [entry[k] for k in ("pixel", "neighbourhood") if k in entry] or [entry]


def _prepare_model(ee, model):
    """Attach pre-built constant weight images per linear model without mutating `model`."""
    prepared = {}
    needed_bands = set()
    for case in ("fusion", "s1", "s2"):
        twins = []
        for m in _twins(model[case]):
            bands = list(m["bands"])
            weights = list(m["weights"])
            needed_bands.update(bands)
            twins.append(
                {
                    "bands": bands,
                    "weights": weights,
                    "intercept": m["intercept"],
                    "_weights_img": ee.Image.constant(weights),
                }
            )
        prepared[case] = {"_twins": twins}
    return prepared, needed_bands


def _water(img, entry, ee_mod=ee):
    """Water if either of the case's linear models says so (vectorized dot product)."""
    out = None
    for m in _twins(entry):
        weights_img = m.get("_weights_img")
        if weights_img is None:
            weights_img = ee_mod.Image.constant(m["weights"])
        score = (
            img.select(m["bands"])
            .multiply(weights_img)
            .reduce(ee_mod.Reducer.sum())
        )
        v = score.add(m["intercept"]).gt(0)
        out = v if out is None else out.Or(v)
    return out


def water_band(
    ee,
    region,
    slot,
    model,
    built_up_rule=False,
    mask=None,
    feature_mask=None,
    s1_col=None,
    s2_col=None,
    needed_bands=None,
    built_up_mask=None,
):
    """One fortnight: 1 water, 0 not, 255 nothing to go on."""
    img, has_opt, has_sar = features(
        ee, region, *slot, s1_col=s1_col, s2_col=s2_col
    )
    if feature_mask is not None:
        img = img.updateMask(feature_mask)
    if needed_bands is None:
        needed_bands = {
            b
            for case in ("fusion", "s1", "s2")
            for m in _twins(model[case])
            for b in m["bands"]
        }
    img = with_means(ee, img, needed_bands)
    opt, sar, filled = has_opt.unmask(0), has_sar.unmask(0), img.unmask(0)
    verdict = (
        _water(filled, model["fusion"], ee_mod=ee)
        .where(sar.And(opt.Not()), _water(filled, model["s1"], ee_mod=ee))
        .where(opt.And(sar.Not()), _water(filled, model["s2"], ee_mod=ee))
    )
    if (
        built_up_rule
    ):  # optional: WorldCover built-up is never water (cleaner towns, one more input)
        if built_up_mask is None:
            built_up_mask = ee.Image(WORLDCOVER).select("Map").eq(50).unmask(0)
        verdict = verdict.where(built_up_mask, 0)
    out = verdict.where(sar.Not().And(opt.Not()), NODATA).toUint8()
    return out.updateMask(mask) if mask is not None else out


# ----------------------------- the series -----------------------------
def correct(bands, window=WINDOW):
    """Temporal correction: unseen slots take the last seen state (the first one before any sighting),
    then a `window` majority. Pixels never seen stay 255."""
    seen = [b.neq(NODATA) for b in bands]
    fwd, prev = [], None
    for b, ok in zip(bands, seen):
        prev = b if prev is None else b.where(ok.Not(), prev)
        fwd.append(prev)
    filled, nxt = [None] * len(fwd), None
    for t in range(len(fwd) - 1, -1, -1):
        nxt = fwd[t] if nxt is None else fwd[t].where(fwd[t].eq(NODATA), nxt)
        filled[t] = nxt
    never = filled[0].eq(NODATA)
    wet = [f.eq(1) for f in filled]
    h, out = window // 2, []
    for t in range(len(wet)):
        win = [wet[min(max(k, 0), len(wet) - 1)] for k in range(t - h, t + h + 1)]
        votes = win[0]
        for w in win[1:]:
            votes = votes.add(w)
        out.append(votes.gt(h).toUint8().where(never, NODATA))
    return out


def _latest_lulc_years(end_year, n=LULC_MASK_YEARS_COUNT):
    """Return the latest `n` available Pan-India LULC v4 agricultural start-years up to `end_year`."""
    if end_year is None:
        raise ValueError(
            "end_year is required to resolve the latest LULC water-mask years."
        )
    upper = int(end_year)
    found = []
    for y in range(upper, LULC_START_YEAR - 1, -1):
        asset_id = f"{PAN_INDIA_LULC_V4_DATASET}{y}_{y + 1}"
        if is_gee_asset_exists(asset_id):
            found.append(y)
            if len(found) == n:
                break
    if not found:
        raise ValueError(
            f"No Pan-India LULC v4 assets found at or before {upper}_{upper + 1} "
            f"under {PAN_INDIA_LULC_V4_DATASET}<year>_<year+1>."
        )
    return sorted(found)


def lulc_water_mask(
    ee, region=None, end_year=None, years=None, n_years=LULC_MASK_YEARS_COUNT
):
    """Self-masked binary water mask from the mode of the latest `n_years` Pan-India LULC v4 maps up to `end_year`.

    Each year is remapped to binary water (classes 2, 3, 4 -> 1, else 0) before taking
    the mode across years so multi-class ties cannot average into false water classes.
    """
    selected_years = (
        sorted(int(y) for y in years)
        if years is not None
        else _latest_lulc_years(end_year=end_year, n=n_years)
    )
    print(
        "Using Pan-India LULC v4 years for water mask:",
        [f"{y}_{y + 1}" for y in selected_years],
    )
    first_proj = (
        ee.Image(
            f"{PAN_INDIA_LULC_V4_DATASET}{selected_years[0]}_{selected_years[0] + 1}"
        )
        .select("predicted_label")
        .projection()
    )
    water_classes = list(LULC_WATER_CLASSES)
    water_ones = [1] * len(water_classes)
    yearly_binary = [
        ee.Image(f"{PAN_INDIA_LULC_V4_DATASET}{y}_{y + 1}")
        .select("predicted_label")
        .unmask(0)
        .remap(water_classes, water_ones, 0)
        .toByte()
        .rename("water_mask")
        for y in selected_years
    ]
    mode_img = (
        ee.ImageCollection(yearly_binary)
        .reduce(ee.Reducer.mode())
        .setDefaultProjection(first_proj)
        .eq(1)
    )
    if region is not None:
        mode_img = mode_img.clip(region)
    return mode_img.selfMask(), selected_years


def where_layer(ee, start, end, layer="both", region=None):
    """Where water may be: Dynamic World water in any scene and/or IndiaSAT water, over the range and the
    4 years before it, and no more than 20 m above the nearest stream."""
    start, end = _d(start), _d(end)
    first = date(
        start.year - LOOKBACK_YEARS,
        start.month,
        min(start.day, 28 if start.month == 2 else 31),
    )
    parts = []
    if layer in ("dw", "both"):
        dw_col = ee.ImageCollection(DW)
        if region is not None:
            dw_col = dw_col.filterBounds(region)
        parts.append(
            dw_col.filterDate(str(first), str(end + timedelta(days=1)))
            .select("label")
            .map(lambda i: i.eq(0).toByte().rename("where"))
            .merge(ee.ImageCollection([ee.Image.constant(0).toByte().rename("where")]))
            .max()
        )
    if layer in ("indiasat", "both"):
        years = [
            y
            for y in INDIASAT_YEARS
            if date(y, 7, 1) <= end and date(y + 1, 7, 1) > first
        ]
        parts += [
            ee.Image(INDIASAT.format(y, y + 1))
            .select("predicted_label")
            .remap(list(INDIASAT_WATER), [1] * len(INDIASAT_WATER), 0)
            .unmask(0)
            .toByte()
            .rename("where")
            for y in years
        ]
    mask = ee.ImageCollection(parts).max()
    return mask.And(
        ee.Image("MERIT/Hydro/v1_0_1").select("hnd").unmask(0).lte(HAND_MAX)
    )


def water(
    ee,
    region,
    start,
    end,
    layer="none",
    model=None,
    window=WINDOW,
    built_up_rule=False,
    water_mask=None,
):
    """The fortnight stack for one region and range: one band per asked slot, named by its dates.
    window=None skips the correction. `water_mask` restricts computation and output to masked water pixels."""
    raw_model = model or load_model()
    prepared_model, needed_bands = _prepare_model(ee, raw_model)
    pad = PAD if window else 0
    all_slots = padded(start, end, pad)
    s1_col, s2_col = _base_collections(ee, region, all_slots)
    built_up_mask = (
        ee.Image(WORLDCOVER).select("Map").eq(50).unmask(0)
        if built_up_rule
        else None
    )
    feature_mask = (
        water_mask.unmask(0)
        .focal_max(
            radius=NEIGHBOURHOOD_BUFFER_M,
            kernelType="square",
            units="meters",
        )
        .selfMask()
        if water_mask is not None
        else None
    )
    raw = [
        water_band(
            ee,
            region,
            sl,
            prepared_model,
            built_up_rule=built_up_rule,
            mask=water_mask,
            feature_mask=feature_mask,
            s1_col=s1_col,
            s2_col=s2_col,
            needed_bands=needed_bands,
            built_up_mask=built_up_mask,
        )
        for sl in all_slots
    ]
    bands = correct(raw, window) if window else raw
    bands = bands[pad : len(bands) - pad] if pad else bands
    if layer != "none":
        where = where_layer(ee, start, end, layer, region=region)
        bands = [b.where(where.Not().And(b.neq(NODATA)), 0) for b in bands]
    stack = ee.Image.cat(
        [b.rename(label(s, e)) for b, (s, e, _) in zip(bands, slots(start, end))]
    )
    if water_mask is not None:
        stack = stack.updateMask(water_mask)
    return stack.clip(region)


def weeks_of_water(stack):
    """Weeks of water (2 per wet fortnight) and weeks observed, per pixel."""
    stack = stack.select("f.*")
    mask = stack.select(0).mask()
    return (
        stack.eq(1)
        .reduce("sum")
        .multiply(2)
        .rename("water_weeks")
        .addBands(stack.neq(NODATA).reduce("sum").multiply(2).rename("observed_weeks"))
        .toUint8()
        .updateMask(mask)
    )


def sample_weeks(stack, region, n=3000, seed=0, per_request=4):
    """A quick look without an export: weeks of water at `n` random pixels, a few fortnights per request
    (all 26 at once is too much for an interactive Earth Engine call)."""
    names = [b for b in stack.bandNames().getInfo() if b.startswith("f")]
    wet, seen = {}, {}
    for k in range(0, len(names), per_request):
        part = names[k : k + per_request]
        for f in (
            stack.select(part)
            .sample(region=region, scale=10, numPixels=n, seed=seed, geometries=True)
            .getInfo()["features"]
        ):
            key = tuple(f["geometry"]["coordinates"])
            vals = [f["properties"].get(b) for b in part]
            wet[key] = wet.get(key, 0) + 2 * sum(v == 1 for v in vals)
            seen[key] = seen.get(key, 0) + 2 * sum(v in (0, 1) for v in vals)
    return list(wet.values()), list(seen.values())


# ----------------------------- output -----------------------------
def save(ee, img, region, name, drive=False, folder="corestack_water"):
    """A GeoTIFF: downloaded here for small areas, an Earth Engine export to Google Drive for big ones.
    Either way `<name>_bands.txt` lists the bands in order (a Drive export drops their names).
    """
    bands = img.bandNames().getInfo()
    Path(f"{name}_bands.txt").write_text("\n".join(bands) + "\n")
    km2 = region.area(1).getInfo() / 1e6
    if drive or km2 > SMALL_KM2:
        # task = ee.batch.Export.image.toDrive(
        #     image=img,
        #     description=name,
        #     folder=folder,
        #     fileNamePrefix=name,
        #     region=region,
        #     scale=10,
        #     crs="EPSG:4326",
        #     maxPixels=1e13,
        # )
        task = ee.batch.Export.image.toAsset(
            image=img,
            description=name,
            assetId=f"projects/corestack-datasets-alpha/assets/fortnightly_water/{name}",
            region=region,
            scale=10,
            crs="EPSG:4326",
            maxPixels=1e13,
        )
        task.start()
        print(
            f"{km2:.0f} km2: Asset export started ({task.id}) into {folder}/{name}.tif; see the Earth Engine Tasks tab"
        )
        return task.id
    import requests

    url = img.getDownloadURL(
        {"region": region, "scale": 10, "crs": "EPSG:4326", "format": "GEO_TIFF"}
    )
    Path(f"{name}.tif").write_bytes(requests.get(url, timeout=900).content)
    try:  # put the band names into the file too, when rasterio is around
        import rasterio

        with rasterio.open(f"{name}.tif", "r+") as dst:
            for i, b in enumerate(bands, start=1):
                dst.set_band_description(i, b)
    except ImportError:
        pass
    print(f"wrote {name}.tif ({km2:.1f} km2, {len(bands)} bands)")
    return Path(f"{name}.tif")


_district_geometry = district
_boundary_geometry = boundary


def _resolve_time_window(
    start_date=None,
    end_date=None,
    start_year=None,
    end_year=None,
):
    """Normalize explicit dates or hydrological years (Jul 1 -> Jun 30) to ISO dates."""
    if start_date is None and start_year is not None:
        start_date = f"{int(start_year)}-07-01"
    if end_date is None and end_year is not None:
        end_date = f"{int(end_year) + 1}-06-30"
    elif end_date is None and start_year is not None:
        end_date = f"{int(start_year) + 1}-06-30"

    if not start_date or not end_date:
        raise ValueError(
            "Provide start_date and end_date (YYYY-MM-DD), or start_year and end_year."
        )

    s = _d(start_date)
    e = _d(end_date)
    if s > e:
        raise ValueError("start_date must be less than or equal to end_date.")

    resolved_start_year = (
        int(start_year)
        if start_year is not None
        else (s.year if s.month >= 7 else s.year - 1)
    )
    resolved_end_year = (
        int(end_year)
        if end_year is not None
        else (e.year if e.month >= 7 else e.year - 1)
    )
    return s.isoformat(), e.isoformat(), resolved_start_year, resolved_end_year


def _add_one_year(d):
    """Same calendar month/day one year later (Feb 29 -> Feb 28 on non-leap years)."""
    try:
        return d.replace(year=d.year + 1)
    except ValueError:
        return d.replace(year=d.year + 1, day=28)


def _year_label_for_window(s, e):
    """Hydrological start-year labels (Jul -> Jun) for a date window."""
    sy = s.year if s.month >= 7 else s.year - 1
    ey = e.year if e.month >= 7 else e.year - 1
    return sy, max(sy, ey)


def _split_time_windows(
    start_date=None,
    end_date=None,
    start_year=None,
    end_year=None,
    per_year=True,
):
    """Resolve and optionally split a requested range into ~1-year windows.

    Splitting multi-year requests into ~26-fortnight yearly assets (each still padded
    with `PAD` fortnights on both ends across year seams) avoids coupling hundreds of
    fortnights into a single deep GEE DAG and allows yearly tasks to run in parallel.
    """
    has_explicit_dates = bool(start_date or end_date)
    start_str, end_str, resolved_start_year, resolved_end_year = _resolve_time_window(
        start_date=start_date,
        end_date=end_date,
        start_year=start_year,
        end_year=end_year,
    )

    if not per_year:
        return (
            [(start_str, end_str, resolved_start_year, resolved_end_year)],
            resolved_start_year,
            resolved_end_year,
        )

    if not has_explicit_dates:
        windows = [
            (f"{y}-07-01", f"{y + 1}-06-30", y, y)
            for y in range(resolved_start_year, resolved_end_year + 1)
        ]
        return windows, resolved_start_year, resolved_end_year

    s = _d(start_str)
    final_e = _d(end_str)
    if (final_e - s).days <= 370:
        return (
            [(start_str, end_str, resolved_start_year, resolved_end_year)],
            resolved_start_year,
            resolved_end_year,
        )

    windows = []
    cur_s = s
    while cur_s <= final_e:
        next_s = _add_one_year(cur_s)
        cur_e = min(next_s - timedelta(days=1), final_e)
        if (final_e - cur_e).days <= 45:
            cur_e = final_e
        sy, ey = _year_label_for_window(cur_s, cur_e)
        windows.append((cur_s.isoformat(), cur_e.isoformat(), sy, ey))
        cur_s = cur_e + timedelta(days=1)

    return windows, resolved_start_year, resolved_end_year


def _ensure_dataset(dataset_name=DATASET_NAME, workspace=GEOSERVER_WORKSPACE):
    try:
        Dataset.objects.get_or_create(
            name=dataset_name,
            defaults={
                "layer_type": LayerType.RASTER,
                "workspace": workspace,
                "style_name": GEOSERVER_STYLE,
                "is_active": True,
            },
        )
    except Exception:
        pass


def fortnightly_water_for_AEZ(
    aez_no,
    start_year=None,
    end_year=None,
    start_date=None,
    end_date=None,
    layer="none",
    weeks_only=False,
    built_up_rule=False,
    use_lulc_water_mask=True,
    lulc_mask_years=None,
    per_year=True,
    gee_account_id=7,
    overwrite=False,
    wait_for_export=True,
):
    """Run the fortnightly water GEE export for an Agro-Ecological Zone (GEE asset only)."""
    ee_initialize(gee_account_id)

    aez_fc = ee.FeatureCollection(AEZ).filter(ee.Filter.eq("ae_regcode", aez_no))
    return generate_fortnightly_water(
        roi=aez_fc,
        asset_suffix=f"AEZ_{aez_no}",
        asset_folder_list=["fortnightly_water"],
        start_year=start_year,
        end_year=end_year,
        start_date=start_date,
        end_date=end_date,
        layer=layer,
        weeks_only=weeks_only,
        built_up_rule=built_up_rule,
        use_lulc_water_mask=use_lulc_water_mask,
        lulc_mask_years=lulc_mask_years,
        per_year=per_year,
        app_type="fortnightly_water",
        gee_account_id=gee_account_id,
        sync_to_db=False,
        sync_to_geoserver=False,
        overwrite=overwrite,
        wait_for_export=wait_for_export,
    )


@app.task(bind=True)
def generate_fortnightly_water(
    self,
    state=None,
    district=None,
    block=None,
    roi=None,
    roi_path=None,
    bbox=None,
    boundary=None,
    asset_suffix=None,
    asset_folder_list=None,
    start_year=None,
    end_year=None,
    start_date=None,
    end_date=None,
    start=None,
    end=None,
    layer="none",
    model=MODEL,
    weeks_only=False,
    built_up_rule=False,
    use_lulc_water_mask=True,
    lulc_mask_years=None,
    per_year=True,
    app_type="MWS",
    gee_account_id=None,
    sync_to_db=True,
    sync_to_geoserver=True,
    overwrite=False,
    wait_for_export=True,
):
    """Generate fortnightly water raster(s) at 10 m on GEE and sync to DB, GCS, and GeoServer."""
    if layer not in LAYERS:
        raise ValueError(f"Invalid layer {layer!r}; choose from {LAYERS}.")

    windows, _overall_start_year, overall_end_year = _split_time_windows(
        start_date=start_date or start,
        end_date=end_date or end,
        start_year=start_year,
        end_year=end_year,
        per_year=per_year,
    )

    ee_initialize(gee_account_id)

    if state and district and block:
        asset_suffix = (
            f"{valid_gee_text(district.lower())}_{valid_gee_text(block.lower())}"
        )
        asset_folder_list = [state, district, block]
        roi_fc = ee.FeatureCollection(
            get_gee_dir_path(
                asset_folder_list,
                asset_path=GEE_PATHS[app_type]["GEE_ASSET_PATH"],
            )
            + f"filtered_mws_{asset_suffix}_uid"
        )
        region_geom = roi_fc.geometry()
    else:
        custom_roi = roi if roi is not None else roi_path
        if custom_roi is not None:
            if isinstance(custom_roi, str):
                region_geom = ee.FeatureCollection(custom_roi).geometry()
            elif isinstance(custom_roi, ee.FeatureCollection):
                region_geom = custom_roi.geometry()
            else:
                region_geom = custom_roi
        elif bbox is not None:
            region_geom = ee.Geometry.Rectangle(list(bbox))
        elif boundary is not None:
            region_geom = _boundary_geometry(ee, boundary)
        elif district is not None:
            region_geom = _district_geometry(ee, district, state)
        else:
            raise ValueError(
                "Provide (state, district, block) or one of roi, roi_path, bbox, boundary, or district."
            )

        asset_suffix = valid_gee_text(str(asset_suffix or district or "custom").lower())
        asset_folder_list = asset_folder_list or ["fortnightly_water"]

    if app_type in GEE_PATHS:
        asset_path = GEE_PATHS[app_type]["GEE_ASSET_PATH"]
    else:
        gee_obj = GEEAccount.objects.get(pk=gee_account_id)
        asset_path = f"projects/{gee_obj.name}/assets/"

    base_dir_path = get_gee_dir_path(asset_folder_list, asset_path=asset_path)
    prefix = "fortnightly_water_weeks" if weeks_only else "fortnightly_water"
    mask_tag = "_lulc_mask" if use_lulc_water_mask else ""
    layer_tag = f"_{layer}" if layer != "none" else ""

    window_specs = []
    for w_start, w_end, w_sy, w_ey in windows:
        start_tag = w_start.replace("-", "")
        end_tag = w_end.replace("-", "")
        description = (
            f"{prefix}_{asset_suffix}{mask_tag}{layer_tag}_{start_tag}_{end_tag}"
        )
        asset_id = base_dir_path + description
        band_names = (
            ["water_weeks", "observed_weeks"]
            if weeks_only
            else [label(s, e) for s, e, _ in slots(w_start, w_end)]
        )
        asset_exists = is_gee_asset_exists(asset_id)
        if asset_exists and overwrite:
            ee.data.deleteAsset(asset_id)
            time.sleep(2)
            asset_exists = False
        window_specs.append(
            {
                "start_date": w_start,
                "end_date": w_end,
                "start_year": w_sy,
                "end_year": w_ey,
                "description": description,
                "layer_name": description,
                "asset_id": asset_id,
                "band_names": band_names,
                "needs_export": not asset_exists,
            }
        )

    mask_years_used = []
    gee_export_tasks = []
    if any(spec["needs_export"] for spec in window_specs):
        mask_img = None
        if use_lulc_water_mask:
            mask_img, mask_years_used = lulc_water_mask(
                ee,
                region=region_geom,
                end_year=overall_end_year,
                years=lulc_mask_years,
            )

        loaded_model = model if isinstance(model, dict) else load_model(model or MODEL)
        for spec in window_specs:
            if not spec["needs_export"]:
                continue
            print(f"Fortnightly Water export starting: asset_id={spec['asset_id']}")
            img = water(
                ee,
                region_geom,
                spec["start_date"],
                spec["end_date"],
                layer=layer,
                model=loaded_model,
                built_up_rule=built_up_rule,
                water_mask=mask_img,
            )
            if weeks_only:
                img = weeks_of_water(img)
            img = img.set(
                {
                    "start_date": spec["start_date"],
                    "end_date": spec["end_date"],
                    "layer": layer,
                    "weeks_only": int(bool(weeks_only)),
                    "built_up_rule": int(bool(built_up_rule)),
                    "use_lulc_water_mask": int(bool(use_lulc_water_mask)),
                    "lulc_mask_years": ",".join(
                        f"{y}_{y + 1}" for y in mask_years_used
                    ),
                    "band_names": ",".join(spec["band_names"]),
                }
            )

            task_id = export_raster_asset_to_gee(
                image=img,
                description=spec["description"],
                asset_id=spec["asset_id"],
                scale=SCALE,
                region=region_geom,
                crs="EPSG:4326",
            )
            spec["task_id"] = task_id
            if task_id:
                gee_export_tasks.append(task_id)

        if not wait_for_export and not sync_to_geoserver and not sync_to_db:
            asset_ids = [spec["asset_id"] for spec in window_specs]
            if len(window_specs) == 1:
                return window_specs[0].get("task_id"), asset_ids[0]
            return gee_export_tasks, asset_ids

        if gee_export_tasks:
            check_task_status(gee_export_tasks)
            print(
                f"Fortnightly Water exported {len(gee_export_tasks)} raster asset(s) to GEE."
            )

    return _sync_windows_to_db_and_geoserver(
        window_specs=window_specs,
        region_geom=region_geom,
        layer=layer,
        weeks_only=weeks_only,
        built_up_rule=built_up_rule,
        use_lulc_water_mask=use_lulc_water_mask,
        lulc_mask_years=mask_years_used,
        state=state,
        district=district,
        block=block,
        sync_to_db=sync_to_db,
        sync_to_geoserver=sync_to_geoserver,
        overwrite=overwrite,
    )


def _sync_windows_to_db_and_geoserver(
    window_specs,
    region_geom=None,
    layer="none",
    weeks_only=False,
    built_up_rule=False,
    use_lulc_water_mask=True,
    lulc_mask_years=None,
    state=None,
    district=None,
    block=None,
    sync_to_db=True,
    sync_to_geoserver=True,
    overwrite=False,
):
    """Persist yearly/window layer metadata in DB, batch-export GeoTIFFs to GCS, and publish to GeoServer."""
    ready_specs = []
    for spec in window_specs:
        if is_gee_asset_exists(spec["asset_id"]):
            ready_specs.append(spec)

    if len(ready_specs) != len(window_specs):
        return False

    if sync_to_db and state and district and block:
        _ensure_dataset()

    gcs_tasks = []
    for spec in ready_specs:
        asset_id = spec["asset_id"]
        layer_name = spec["layer_name"]
        make_asset_public(asset_id)

        layer_id = None
        if sync_to_db and state and district and block:
            layer_id = save_layer_info_to_db(
                state=state,
                district=district,
                block=block,
                layer_name=layer_name,
                asset_id=asset_id,
                dataset_name=DATASET_NAME,
                algorithm="sentinel1_sentinel2_linear_svc",
                algorithm_version="1.0",
                misc={
                    "start_year": spec["start_year"],
                    "end_year": spec["end_year"],
                    "start_date": spec["start_date"],
                    "end_date": spec["end_date"],
                    "layer": layer,
                    "weeks_only": bool(weeks_only),
                    "built_up_rule": bool(built_up_rule),
                    "use_lulc_water_mask": bool(use_lulc_water_mask),
                    "lulc_mask_years": [
                        f"{y}_{y + 1}" for y in (lulc_mask_years or [])
                    ],
                    "bands": spec["band_names"],
                },
                is_override=bool(overwrite),
            )
        spec["layer_id"] = layer_id

        if sync_to_geoserver and (overwrite or not gcs_file_exists(layer_name)):
            gcs_task_id = sync_raster_to_gcs(
                ee.Image(asset_id), SCALE, layer_name, region=region_geom
            )
            if gcs_task_id:
                gcs_tasks.append(gcs_task_id)

    if not sync_to_geoserver:
        asset_ids = [spec["asset_id"] for spec in ready_specs]
        return asset_ids[0] if len(asset_ids) == 1 else asset_ids

    if gcs_tasks:
        check_task_status(gcs_tasks)

    all_synced = True
    for spec in ready_specs:
        layer_name = spec["layer_name"]
        layer_id = spec.get("layer_id")
        res = sync_raster_gcs_to_geoserver(
            GEOSERVER_WORKSPACE,
            layer_name,
            layer_name,
            style_name=GEOSERVER_STYLE,
        )
        print(f"Fortnightly Water GeoServer sync response ({layer_name}): {res}")

        is_skipped = isinstance(res, dict) and res.get("skipped")
        if res and not is_skipped:
            if layer_id:
                update_layer_sync_status(layer_id=layer_id, sync_to_geoserver=True)
        elif not is_skipped:
            all_synced = False

    return all_synced
