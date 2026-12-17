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


def features(ee, region, start, end, centre):
    """The slot's bands, plus where it has a clear optical look and where it has radar."""
    s1 = (
        ee.ImageCollection("COPERNICUS/S1_GRD")
        .filterBounds(region)
        .filterDate(
            ee.Date(str(centre)).advance(-S1_DAYS, "day"),
            ee.Date(str(centre)).advance(S1_DAYS, "day"),
        )
        .filter(ee.Filter.eq("instrumentMode", "IW"))
        .filter(ee.Filter.listContains("transmitterReceiverPolarisation", "VV"))
        .filter(ee.Filter.listContains("transmitterReceiverPolarisation", "VH"))
        .select(["VV", "VH"])
        .merge(ee.ImageCollection([_empty(ee, ["VV", "VH"])]))
        .median()
    )

    def clear(img):
        ok = img.select("SCL").remap(BAD_SCL, [0] * len(BAD_SCL), 1)
        return img.select(OPTICAL).updateMask(ok)

    opt = (
        ee.ImageCollection("COPERNICUS/S2_SR_HARMONIZED")
        .filterBounds(region)
        .filterDate(str(start), str(end))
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
    return [entry[k] for k in ("pixel", "neighbourhood") if k in entry] or [entry]


def _water(img, entry):
    """Water if either of the case's linear models says so."""
    out = None
    for m in _twins(entry):
        score = None
        for band, w in zip(m["bands"], m["weights"]):
            term = img.select(band).multiply(w)
            score = term if score is None else score.add(term)
        v = score.add(m["intercept"]).gt(0)
        out = v if out is None else out.Or(v)
    return out


def water_band(
    ee, region, slot, model, built_up_rule=False, mask=None, feature_mask=None
):
    """One fortnight: 1 water, 0 not, 255 nothing to go on."""
    img, has_opt, has_sar = features(ee, region, *slot)
    if feature_mask is not None:
        img = img.updateMask(feature_mask)
    img = with_means(
        ee,
        img,
        {
            b
            for case in ("fusion", "s1", "s2")
            for m in _twins(model[case])
            for b in m["bands"]
        },
    )
    opt, sar, filled = has_opt.unmask(0), has_sar.unmask(0), img.unmask(0)
    verdict = (
        _water(filled, model["fusion"])
        .where(sar.And(opt.Not()), _water(filled, model["s1"]))
        .where(opt.And(sar.Not()), _water(filled, model["s2"]))
    )
    if (
        built_up_rule
    ):  # optional: WorldCover built-up is never water (cleaner towns, one more input)
        verdict = verdict.where(ee.Image(WORLDCOVER).select("Map").eq(50).unmask(0), 0)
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
    model = model or load_model()
    pad = PAD if window else 0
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
            model,
            built_up_rule=built_up_rule,
            mask=water_mask,
            feature_mask=feature_mask,
        )
        for sl in padded(start, end, pad)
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
    app_type="MWS",
    gee_account_id=None,
    sync_to_db=True,
    sync_to_geoserver=True,
    overwrite=False,
    wait_for_export=True,
):
    """Generate fortnightly water raster at 10 m on GEE and sync to DB, GCS, and GeoServer."""
    if layer not in LAYERS:
        raise ValueError(f"Invalid layer {layer!r}; choose from {LAYERS}.")

    start_str, end_str, resolved_start_year, resolved_end_year = _resolve_time_window(
        start_date=start_date or start,
        end_date=end_date or end,
        start_year=start_year,
        end_year=end_year,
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

    prefix = "fortnightly_water_weeks" if weeks_only else "fortnightly_water"
    mask_tag = "_lulc_mask" if use_lulc_water_mask else ""
    layer_tag = f"_{layer}" if layer != "none" else ""
    start_tag = start_str.replace("-", "")
    end_tag = end_str.replace("-", "")
    description = f"{prefix}_{asset_suffix}{mask_tag}{layer_tag}_{start_tag}_{end_tag}"
    layer_name = description
    asset_id = get_gee_dir_path(asset_folder_list, asset_path=asset_path) + description

    print(f"Fortnightly Water pipeline started: {asset_id=}")

    band_names = (
        ["water_weeks", "observed_weeks"]
        if weeks_only
        else [label(s, e) for s, e, _ in slots(start_str, end_str)]
    )

    asset_exists = is_gee_asset_exists(asset_id)
    if asset_exists and overwrite:
        ee.data.deleteAsset(asset_id)
        time.sleep(2)
        asset_exists = False

    mask_years_used = []
    if not asset_exists:
        mask_img = None
        if use_lulc_water_mask:
            mask_img, mask_years_used = lulc_water_mask(
                ee,
                region=region_geom,
                end_year=resolved_end_year,
                years=lulc_mask_years,
            )

        loaded_model = model if isinstance(model, dict) else load_model(model or MODEL)
        img = water(
            ee,
            region_geom,
            start_str,
            end_str,
            layer=layer,
            model=loaded_model,
            built_up_rule=built_up_rule,
            water_mask=mask_img,
        )
        if weeks_only:
            img = weeks_of_water(img)
        img = img.set(
            {
                "start_date": start_str,
                "end_date": end_str,
                "layer": layer,
                "weeks_only": int(bool(weeks_only)),
                "built_up_rule": int(bool(built_up_rule)),
                "use_lulc_water_mask": int(bool(use_lulc_water_mask)),
                "lulc_mask_years": ",".join(
                    f"{y}_{y + 1}" for y in mask_years_used
                ),
                "band_names": ",".join(band_names),
            }
        )

        task_id = export_raster_asset_to_gee(
            image=img,
            description=description,
            asset_id=asset_id,
            scale=SCALE,
            region=region_geom,
            crs="EPSG:4326",
        )
        if not wait_for_export and not sync_to_geoserver and not sync_to_db:
            return task_id, asset_id
        if task_id:
            check_task_status([task_id])
            print("Fortnightly Water raster exported to GEE.")

    return _save_to_db_and_sync_to_geoserver(
        layer_name=layer_name,
        asset_id=asset_id,
        region_geom=region_geom,
        start_year=resolved_start_year,
        end_year=resolved_end_year,
        start_date=start_str,
        end_date=end_str,
        layer=layer,
        weeks_only=weeks_only,
        built_up_rule=built_up_rule,
        use_lulc_water_mask=use_lulc_water_mask,
        lulc_mask_years=mask_years_used,
        band_names=band_names,
        state=state,
        district=district,
        block=block,
        sync_to_db=sync_to_db,
        sync_to_geoserver=sync_to_geoserver,
        overwrite=overwrite,
    )


def _save_to_db_and_sync_to_geoserver(
    layer_name,
    asset_id,
    region_geom=None,
    start_year=None,
    end_year=None,
    start_date=None,
    end_date=None,
    layer="none",
    weeks_only=False,
    built_up_rule=False,
    use_lulc_water_mask=True,
    lulc_mask_years=None,
    band_names=None,
    state=None,
    district=None,
    block=None,
    sync_to_db=True,
    sync_to_geoserver=True,
    overwrite=False,
):
    """Persist layer metadata in DB, export GeoTIFF to GCS, and publish to GeoServer."""
    if not is_gee_asset_exists(asset_id):
        return False

    make_asset_public(asset_id)

    layer_id = None
    if sync_to_db and state and district and block:
        _ensure_dataset()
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
                "start_year": start_year,
                "end_year": end_year,
                "start_date": start_date,
                "end_date": end_date,
                "layer": layer,
                "weeks_only": bool(weeks_only),
                "built_up_rule": bool(built_up_rule),
                "use_lulc_water_mask": bool(use_lulc_water_mask),
                "lulc_mask_years": [f"{y}_{y + 1}" for y in (lulc_mask_years or [])],
                "bands": band_names or [],
            },
            is_override=bool(overwrite),
        )

    if not sync_to_geoserver:
        return asset_id

    if overwrite or not gcs_file_exists(layer_name):
        gcs_task_id = sync_raster_to_gcs(
            ee.Image(asset_id), SCALE, layer_name, region=region_geom
        )
        if gcs_task_id:
            check_task_status([gcs_task_id])

    res = sync_raster_gcs_to_geoserver(
        GEOSERVER_WORKSPACE,
        layer_name,
        layer_name,
        style_name=GEOSERVER_STYLE,
    )
    print(f"Fortnightly Water GeoServer sync response: {res}")

    is_skipped = isinstance(res, dict) and res.get("skipped")
    if res and not is_skipped:
        if layer_id:
            update_layer_sync_status(layer_id=layer_id, sync_to_geoserver=True)
        return True
    if is_skipped:
        return True
    return False
