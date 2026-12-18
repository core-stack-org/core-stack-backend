"""
Reusable GEE HLS + MODIS gap-filled & temporally interpolated NDVI time-series.

Refactored, large-AOI-safe counterpart to `computing.misc.hls_interpolated_ndvi`:
  1. Preserves the exact scientific methodology:
     - 30 m optical NDVI from Harmonized Landsat (`HLSL30`) + Sentinel-2 (`HLSS30`)
       aggregated to 16-day medians at each target slot date.
     - Paired centered 16-day (`[-8d, +8d]`) 250 m MODIS (`MOD13Q1`) NDVI + `SummaryQA`.
     - Per-pixel linear regression (`NDVI_lsc = scale * NDVI_modis + offset`) to
       calibrate MODIS onto the 30 m HLS radiometric scale and gap-fill cloudy HLS
       slots using good (`QA=0`) and marginal (`QA=1`) MODIS observations.
     - Bidirectional `+/-120`-day linear temporal interpolation across remaining
       monsoon cloud gaps.
  2. Fixes GEE `Computation timed out` and edge-case failures on large ROIs / AEZs:
     - Computes only the single `NDVI` band on HLS scenes (preserving
       `system:time_start`) instead of casting all ~15 spectral bands to float
       and computing unused `NDWI`.
     - Pre-filters `MOD13Q1` once over `[fetch_start, fetch_end]` with a simplified
       filter geometry (`simplify_tolerance_m=500`) instead of re-querying global
       MODIS inside `.map()` for every slot, and guards empty 16-day windows with
       masked fallback images so `.median().rename(...)` never drops bands.
     - Uses `ee.Join.saveAll`, guards `t2 == t1` zero-division,
       interpolates only the NDVI band, trims cross-year padding slots *before*
       evaluating interpolation, and avoids clipping dozens of intermediate frames.

Can be reused for any `ee.Geometry`, `ee.Feature`, or `ee.FeatureCollection`
(AEZ, watershed, tehsil, ZOI, or custom polygon) and any list of `YYYY-MM-DD` dates.
"""

from __future__ import annotations

import datetime as dt
from typing import Optional, Sequence, Union

import ee

from computing.ndvi_timeseries.common import NDVI_SCALE
from utilities.constants import (
    HARMONIZED_LANDSAT_SENTINEL,
    NBAR_MSI,
    VEGETATION_INDEX_OF_16_DAY,
)

HLS_COMPOSITE_WINDOW_DAYS = 16
MODIS_HALF_WINDOW_DAYS = 8
INTERPOLATION_WINDOW_DAYS = 120
FILTER_SIMPLIFY_TOLERANCE_M = 500

EEGeometryLike = Union[ee.Geometry, ee.Feature, ee.FeatureCollection]


def _as_ee_geometry(roi: EEGeometryLike) -> ee.Geometry:
    """Accept an `ee.Geometry`, `ee.Feature`, or `ee.FeatureCollection` seamlessly."""
    if isinstance(roi, (ee.Feature, ee.FeatureCollection)):
        return roi.geometry()
    return roi


def mask_hls_fmask(img: ee.Image) -> ee.Image:
    """Optional HLS Fmask filter (bit 1=cloud, 2=adj cloud/shadow, 3=shadow, 4=snow/ice)."""
    fmask = img.select("Fmask")
    bad = (
        fmask.bitwiseAnd(1 << 1).neq(0)
        .Or(fmask.bitwiseAnd(1 << 2).neq(0))
        .Or(fmask.bitwiseAnd(1 << 3).neq(0))
        .Or(fmask.bitwiseAnd(1 << 4).neq(0))
    )
    return img.updateMask(bad.Not())


def get_hls_ndvi_collection(
    start_date: str,
    end_date: str,
    filter_geom: ee.Geometry,
    *,
    apply_fmask: bool = False,
) -> ee.ImageCollection:
    """
    Fetch merged 30 m `HLSL30` (`B5, B4`) + `HLSS30` (`B8, B4`) single-band `NDVI`
    over `[start_date, end_date)`.

    `normalizedDifference` drops image properties in GEE, so `system:time_start`
    is explicitly copied back for downstream `filterDate` compositing.
    """
    l30 = (
        ee.ImageCollection(HARMONIZED_LANDSAT_SENTINEL)
        .filterDate(start_date, end_date)
        .filterBounds(filter_geom)
    )
    s30 = (
        ee.ImageCollection(NBAR_MSI)
        .filterDate(start_date, end_date)
        .filterBounds(filter_geom)
    )
    if apply_fmask:
        l30 = l30.map(mask_hls_fmask)
        s30 = s30.map(mask_hls_fmask)

    l30_ndvi = l30.map(
        lambda i: ee.Image(
            i.normalizedDifference(["B5", "B4"])
            .rename("NDVI")
            .toFloat()
            .copyProperties(i, ["system:time_start"])
        )
    )
    s30_ndvi = s30.map(
        lambda i: ee.Image(
            i.normalizedDifference(["B8", "B4"])
            .rename("NDVI")
            .toFloat()
            .copyProperties(i, ["system:time_start"])
        )
    )
    return l30_ndvi.merge(s30_ndvi)


def get_modis_ndvi_collection(
    start_date: str,
    end_date: str,
    filter_geom: ee.Geometry,
) -> ee.ImageCollection:
    """
    Pre-filter 250 m 16-day `MOD13Q1` (`NDVI`, `SummaryQA`) once for the full run.

    Native `MOD13Q1` stores `NDVI` and `SummaryQA` as `Short` (`int16`); cast to
    `Float32` upfront so merging with masked fallback images is type-homogeneous.
    """
    return (
        ee.ImageCollection(VEGETATION_INDEX_OF_16_DAY)
        .filterDate(start_date, end_date)
        .filterBounds(filter_geom)
        .select(["NDVI", "SummaryQA"])
        .map(
            lambda i: ee.Image(
                i.toFloat().copyProperties(i, ["system:time_start"])
            )
        )
    )


def pair_hls_modis_dates(
    slot_dates: Sequence[str],
    hls_ic: ee.ImageCollection,
    modis_ic: ee.ImageCollection,
    *,
    hls_window_days: int = HLS_COMPOSITE_WINDOW_DAYS,
    modis_half_window_days: int = MODIS_HALF_WINDOW_DAYS,
) -> ee.ImageCollection:
    """
    At each `YYYY-MM-DD` in `slot_dates`, pair the `[d0, d0 + hls_window_days)`
    HLS median (`NDVI_lsc`) with the centered `[d0 - 8d, d0 + 8d)` MODIS median
    (`NDVI_modis`, `SummaryQA_modis`).

    Masked fallback images guarantee consistent band names even when a window
    has zero satellite passes.
    """
    empty_hls = (
        ee.Image.constant(0)
        .toFloat()
        .rename(["NDVI"])
        .updateMask(ee.Image.constant(0))
    )
    empty_modis = (
        ee.Image.constant([0, 0])
        .toFloat()
        .rename(["NDVI", "SummaryQA"])
        .updateMask(ee.Image.constant(0))
    )

    def _pair_slot(date_str):
        date_str = ee.String(date_str)
        d0 = ee.Date(date_str)
        lsc = (
            hls_ic.filterDate(d0, d0.advance(hls_window_days, "day"))
            .merge(ee.ImageCollection([empty_hls]))
            .median()
            .toFloat()
            .rename(["NDVI_lsc"])
        )
        modis = (
            modis_ic.filterDate(
                d0.advance(-modis_half_window_days, "day"),
                d0.advance(modis_half_window_days, "day"),
            )
            .merge(ee.ImageCollection([empty_modis]))
            .median()
            .toFloat()
            .rename(["NDVI_modis", "SummaryQA_modis"])
        )
        return ee.Image(
            lsc.addBands(modis)
            .set("system:time_start", d0.millis())
            .set("slot_date", date_str)
        )

    return ee.ImageCollection.fromImages(ee.List(list(slot_dates)).map(_pair_slot))


def combine_hls_modis_gapfill(paired_ic: ee.ImageCollection) -> ee.ImageCollection:
    """
    Fit per-pixel linear regression (`NDVI_lsc = scale * NDVI_modis + offset`)
    across the time series, fill missing HLS pixels with calibrated MODIS where
    MODIS `SummaryQA` is good (`0`) or marginal (`1`), mask out snow/cloud (`>= 2`),
    and attach valid pixel `timestamp` (ms) for temporal interpolation.
    """
    reg = paired_ic.select(["NDVI_modis", "NDVI_lsc"]).reduce(ee.Reducer.linearFit())
    scale_b, offset_b = reg.select("scale"), reg.select("offset")

    def _gapfill(image: ee.Image) -> ee.Image:
        image = ee.Image(image)
        lsc = image.select("NDVI_lsc")
        lsc_mask = lsc.mask()
        modis_fit = image.select("NDVI_modis").multiply(scale_b).add(offset_b)
        gapfilled = lsc.unmask(-1).where(lsc_mask.Not(), modis_fit)

        # MODIS SummaryQA: 0=good (0.8), 1=marginal (0.5), >=2=snow/cloud (0.2 -> masked)
        qc = image.select("SummaryQA_modis").round().unmask(3)
        w_m = (
            modis_fit.mask()
            .toFloat()
            .where(qc.eq(0), 0.8)
            .where(qc.eq(1), 0.5)
            .where(qc.gte(2), 0.2)
        )
        qa = gapfilled.mask().toFloat().where(lsc_mask.Not(), w_m)
        # `copyProperties` returns `ee.Element` in the Python SDK; cast back to `ee.Image`
        masked = ee.Image(
            gapfilled.toFloat()
            .addBands(qa.toFloat())
            .rename(["gapfilled_NDVI_lsc", "SummaryQA"])
            .updateMask(qa.neq(0.2))
            .copyProperties(image, ["system:time_start", "slot_date"])
        )
        ts = (
            masked.metadata("system:time_start")
            .toDouble()
            .rename("timestamp")
            .updateMask(masked.mask().select(0))
        )
        return masked.addBands(ts)

    return paired_ic.map(_gapfill)


def interpolate_ndvi_timeseries(
    gapfilled_ic: ee.ImageCollection,
    *,
    target_dates: Optional[Sequence[str]] = None,
    window_days: int = INTERPOLATION_WINDOW_DAYS,
) -> ee.ImageCollection:
    """
    Linearly interpolate remaining masked pixels across `+/- window_days`.

    If `target_dates` is supplied (e.g., trimming `+/- 4` cross-year padding
    fortnights), the `before`/`after` temporal joins still draw neighbors from
    the full padded `gapfilled_ic`, and padding slots are filtered out *before*
    evaluating pixel-level interpolation.

    Returns an `ee.ImageCollection` sorted by `system:time_start`, where each
    image has a single `Float32` band `"ndvi"` clamped to `[-1.0, 1.0]` and
    retains `"system:time_start"` and `"slot_date"`.
    """
    # In GEE `mosaic()`, the LAST image in the collection sits on top:
    #   - `after` is sorted descending, placing the closest future valid pixel on top.
    #   - `before` is sorted ascending, placing the closest past valid pixel on top.
    max_diff = ee.Filter.maxDifference(
        difference=int(window_days) * 86400 * 1000,
        leftField="system:time_start",
        rightField="system:time_start",
    )
    after_join = ee.Join.saveAll(
        matchesKey="after", ordering="system:time_start", ascending=False
    ).apply(
        primary=gapfilled_ic,
        secondary=gapfilled_ic,
        condition=ee.Filter.And(
            max_diff,
            ee.Filter.lessThanOrEquals(
                leftField="system:time_start", rightField="system:time_start"
            ),
        ),
    )
    both_joined = ee.Join.saveAll(
        matchesKey="before", ordering="system:time_start", ascending=True
    ).apply(
        primary=after_join,
        secondary=after_join,
        condition=ee.Filter.And(
            max_diff,
            ee.Filter.greaterThanOrEquals(
                leftField="system:time_start", rightField="system:time_start"
            ),
        ),
    )

    # Match `_gapfill` band types (`Float`, `Float`, `Double`) so `.mosaic()`
    # with `before` / `after` lists stays strictly type-homogeneous.
    empty_interp = (
        ee.Image.constant(0)
        .toFloat()
        .rename("gapfilled_NDVI_lsc")
        .addBands(ee.Image.constant(0).toFloat().rename("SummaryQA"))
        .addBands(ee.Image.constant(0).toDouble().rename("timestamp"))
        .updateMask(ee.Image.constant(0))
    )

    def _interpolate(img: ee.Image) -> ee.Image:
        img = ee.Image(img)
        before = (
            ee.ImageCollection([empty_interp])
            .merge(ee.ImageCollection.fromImages(ee.List(img.get("before"))))
            .mosaic()
        )
        after = (
            ee.ImageCollection([empty_interp])
            .merge(ee.ImageCollection.fromImages(ee.List(img.get("after"))))
            .mosaic()
        )
        t1, t2 = before.select("timestamp"), after.select("timestamp")
        t = ee.Image.constant(img.get("system:time_start")).toDouble()
        denom = t2.subtract(t1)
        ratio = t.subtract(t1).divide(denom.where(denom.eq(0), 1))

        b_ndvi = before.select("gapfilled_NDVI_lsc")
        a_ndvi = after.select("gapfilled_NDVI_lsc")
        interp = b_ndvi.add(a_ndvi.subtract(b_ndvi).multiply(ratio)).toFloat()
        fallback = ee.ImageCollection([b_ndvi, a_ndvi]).mosaic()

        filled = img.select("gapfilled_NDVI_lsc").unmask(interp).unmask(fallback)
        return ee.Image(
            filled.clamp(-1.0, 1.0)
            .toFloat()
            .rename("ndvi")
            .copyProperties(img, ["system:time_start", "slot_date"])
        )

    joined_ic = ee.ImageCollection(both_joined)
    if target_dates is not None:
        joined_ic = joined_ic.filter(
            ee.Filter.inList("slot_date", ee.List(list(target_dates)))
        )

    return joined_ic.sort("system:time_start").map(_interpolate)


def quantize_ndvi_to_int16(
    image: ee.Image,
    *,
    scale: int = NDVI_SCALE,
) -> ee.Image:
    """
    Convert a single-band or multi-band float NDVI `ee.Image` (`[-1.0, 1.0]`)
    to fixed-point `int16` (`round(clamp(NDVI, -1, 1) * scale)`), preserving
    band names, pixel masks, and image properties.
    """
    image = ee.Image(image)
    return ee.Image(
        image.clamp(-1.0, 1.0)
        .multiply(int(scale))
        .round()
        .toInt16()
        .copyProperties(image, image.propertyNames())
    )


def get_padded_ndvi_timeseries(
    slot_dates: Sequence[str],
    roi: EEGeometryLike,
    *,
    target_dates: Optional[Sequence[str]] = None,
    apply_hls_fmask: bool = False,
    simplify_tolerance_m: int = FILTER_SIMPLIFY_TOLERANCE_M,
    hls_window_days: int = HLS_COMPOSITE_WINDOW_DAYS,
    interpolation_window_days: int = INTERPOLATION_WINDOW_DAYS,
    clip_to_roi: bool = False,
) -> ee.ImageCollection:
    """
    High-level reusable entry point: build a gap-filled, temporally interpolated
    30 m NDVI `ee.ImageCollection` (`Float32` in `[-1.0, 1.0]`, band `"ndvi"`)
    for any `roi` (`ee.Geometry`, `ee.Feature`, or `ee.FeatureCollection`) and
    any list of `YYYY-MM-DD` `slot_dates`.

    Pass padded `slot_dates` alongside `target_dates` (the unpadded subset) so
    `linearFit` regression and `+/-120`-day temporal joins see cross-boundary
    observations before padding slots are trimmed. Keep `clip_to_roi=False`
    when stacking `.toBands()` so you clip only once on the final stacked image.
    """
    dates = [str(d) for d in slot_dates]
    if not dates:
        raise ValueError("slot_dates must contain at least one YYYY-MM-DD date.")

    parsed = [dt.date.fromisoformat(d) for d in dates]
    fetch_start = (
        min(parsed) - dt.timedelta(days=MODIS_HALF_WINDOW_DAYS)
    ).isoformat()
    fetch_end = (
        max(parsed)
        + dt.timedelta(days=max(int(hls_window_days), MODIS_HALF_WINDOW_DAYS) + MODIS_HALF_WINDOW_DAYS)
    ).isoformat()

    geom = _as_ee_geometry(roi)
    filter_geom = (
        geom.simplify(maxError=simplify_tolerance_m)
        if simplify_tolerance_m and simplify_tolerance_m > 0
        else geom
    )

    hls_ic = get_hls_ndvi_collection(
        fetch_start, fetch_end, filter_geom, apply_fmask=apply_hls_fmask
    )
    modis_ic = get_modis_ndvi_collection(fetch_start, fetch_end, filter_geom)
    paired_ic = pair_hls_modis_dates(
        dates, hls_ic, modis_ic, hls_window_days=hls_window_days
    )
    gapfilled_ic = combine_hls_modis_gapfill(paired_ic)
    interpolated_ic = interpolate_ndvi_timeseries(
        gapfilled_ic,
        target_dates=target_dates,
        window_days=interpolation_window_days,
    )

    if clip_to_roi:
        interpolated_ic = interpolated_ic.map(
            lambda img: ee.Image(
                ee.Image(img).clip(geom).copyProperties(img, img.propertyNames())
            )
        )
    return interpolated_ic
