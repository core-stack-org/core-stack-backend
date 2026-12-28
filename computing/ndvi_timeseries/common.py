"""
Shared constants, continuous fortnightly calendar, and AEZ helpers.

Kept strictly free of `ee` / Google Cloud imports so offline local-compute
workers can import `common` and `local` without Earth Engine credentials.
"""

from __future__ import annotations

import datetime as dt
import os
import re
import warnings
from pathlib import Path
from typing import Dict, List, Optional, Tuple, Union

import geopandas as gpd

from computing.config_loader import (
    AEZ_VECTOR_PATH,
    DATA_DIR,
    NDVI_BASE_LAYER_DIR,
    NDVI_TIMESERIES_OUTPUT_DIR,
    PRECOMPUTED_TEHSIL_WATERSHED_DIR,
)
from computing.local_compute_helper import (
    ensure_file_exists,
    read_validated_vector_file,
    resolve_indexed_vector_path,
)
from utilities.constants import LulcClass

# Database & GeoServer registration constants (match legacy ndvi_time_series.py)
DATASET_NAME = "NDVI Timeseries"
GEOSERVER_WORKSPACE = "ndvi_timeseries"
LOCAL_ALGORITHM = "LULC_v4"
LOCAL_ALGORITHM_VERSION = "local-2.0"

# Fixed-point int16 quantization:
# Raw float NDVI in [-1.0, +1.0] is multiplied by 10,000 and rounded to int16
# [-10000, +10000] on GEE (saving ~3-4x compressed size while keeping 0.0001
# 4-decimal precision). -32768 is reserved exclusively for masked / NoData pixels.
NDVI_SCALE = 10000
NDVI_NODATA = -32768
RASTER_SCALE_M = 30
RASTER_CRS = "EPSG:4326"

# Continuous fortnightly cadence anchored at 2017-07-01.
# Every hydrological year steps forward in unbroken 14-day increments from this
# anchor (never resetting on July 1), matching `generate_hydrology_local.py`
# so NDVI and fortnightly hydrology share identical date keys.
FORTNIGHT_ANCHOR_DATE = dt.date(2017, 7, 1)
FORTNIGHT_DAYS = 14

# Extra 14-day slots fetched before/after each hydrological year on GEE (+/- 56 days)
# so cross-year linearFit regression and +/-120-day temporal interpolation have
# real observations across the June/July monsoon boundary, then trimmed before export.
DEFAULT_PAD_FORTNIGHTS = 4

# Ignore <0.1% boundary-snapping slivers between digitized MWS and AEZ polygons
AEZ_MIN_OVERLAP_FRAC = 0.001

# LULC v4 vegetation class groupings (identical to legacy ndvi_time_series.py)
VEG_TYPES: Tuple[str, ...] = ("crop", "tree", "shrub")
VEG_CLASS_CODES: Dict[str, Tuple[int, ...]] = {
    "crop": (
        int(LulcClass.SINGLE_KHARIF),            # 8
        int(LulcClass.SINGLE_NON_KHARIF),        # 9
        int(LulcClass.DOUBLE_CROPPING),          # 10
        int(LulcClass.TRIPLE_ANNUAL_PERENNIAL),  # 11
    ),
    "tree": (
        int(LulcClass.TREES),                    # 6
        int(LulcClass.PLANTATION),               # 13
    ),
    "shrub": (
        int(LulcClass.SHRUBS_SCRUBS),            # 12
    ),
}

# Local directory layout under DATA_DIR (with env var and workstation HDD fallback)
_HDD_NDVI_BASE_DIR = Path("/storage/hdd20tb-01/ndvi")


def _resolve_default_ndvi_base_dir() -> Path:
    env_base = os.environ.get("NDVI_BASE_DIR", "").strip()
    if env_base:
        return Path(env_base).expanduser()
    cfg_aez_dir = NDVI_BASE_LAYER_DIR / "aez_rasters"
    if cfg_aez_dir.exists():
        return NDVI_BASE_LAYER_DIR
    if (_HDD_NDVI_BASE_DIR / "aez_rasters").exists():
        return _HDD_NDVI_BASE_DIR
    return NDVI_BASE_LAYER_DIR


def _resolve_default_ndvi_aez_raster_dir() -> Path:
    env_aez = os.environ.get("NDVI_AEZ_RASTER_DIR", "").strip()
    if env_aez:
        return Path(env_aez).expanduser()
    return _resolve_default_ndvi_base_dir() / "aez_rasters"


NDVI_BASE_DIR: Path = _resolve_default_ndvi_base_dir()
NDVI_AEZ_RASTER_DIR: Path = _resolve_default_ndvi_aez_raster_dir()
NDVI_VECTOR_OUTPUT_DIR: Path = NDVI_TIMESERIES_OUTPUT_DIR
DEFAULT_GEE_DRIVE_PROJECT = "corestack-datasets"
DEFAULT_DRIVE_FOLDER_PREFIX = "ndvi_timeseries_AEZ"
DEFAULT_TEHSIL_WATERSHED_DIR: Path = PRECOMPUTED_TEHSIL_WATERSHED_DIR


def slugify_gee_text(text: str) -> str:
    """Sanitize location/layer names identically to `utilities.gee_utils.valid_gee_text`."""
    cleaned = re.sub(r"[^a-zA-Z0-9 ,:;_-]", "", str(text))
    return cleaned.replace(" ", "_")


def year_key(year: int) -> str:
    """Format hydrological start year `2023` as `'2023_2024'`."""
    y = int(year)
    return f"{y}_{y + 1}"


def validate_year_range(
    start_year: int, end_year: Optional[int] = None
) -> Tuple[int, int]:
    """Validate hydrological year bounds (must start >= 2017 anchor year)."""
    if start_year is None:
        raise ValueError("start_year is required.")
    sy = int(start_year)
    ey = int(sy if end_year is None else end_year)
    if sy < FORTNIGHT_ANCHOR_DATE.year:
        raise ValueError(
            f"Continuous fortnightly NDVI starts from {FORTNIGHT_ANCHOR_DATE.year} "
            f"(anchor {FORTNIGHT_ANCHOR_DATE.isoformat()})."
        )
    if ey < sy:
        raise ValueError(f"end_year ({ey}) must be >= start_year ({sy}).")
    return sy, ey


def fortnight_dates(year: int) -> List[str]:
    """
    Return the unbroken 14-day fortnight start dates (YYYY-MM-DD) belonging to
    hydrological year `year`.

    A slot `[anchor + 14*k, anchor + 14*(k+1))` belongs to hydrological year `y`
    iff its end date `anchor + 14*(k+1)` falls in `(y-07-01, (y+1)-07-01]`.
    Closed-form integer division produces the exact same sequence (26 or 27 slots)
    as `computing.mws.generate_hydrology_local._build_periods`.
    """
    y = int(year)
    if y < FORTNIGHT_ANCHOR_DATE.year:
        raise ValueError(f"year must be >= {FORTNIGHT_ANCHOR_DATE.year}.")
    first_idx = max(0, (dt.date(y, 7, 1) - FORTNIGHT_ANCHOR_DATE).days // FORTNIGHT_DAYS)
    end_idx = (dt.date(y + 1, 7, 1) - FORTNIGHT_ANCHOR_DATE).days // FORTNIGHT_DAYS
    return [
        (FORTNIGHT_ANCHOR_DATE + dt.timedelta(days=FORTNIGHT_DAYS * k)).isoformat()
        for k in range(first_idx, end_idx)
    ]


def padded_fortnight_dates(
    year: int, pad_fortnights: int = DEFAULT_PAD_FORTNIGHTS
) -> Tuple[List[str], List[str]]:
    """
    Extend `year`'s continuous fortnight dates on both ends by `pad_fortnights`
    exact 14-day steps so `target` remains an exact aligned subset of `all_dates`.
    """
    target = fortnight_dates(year)
    pad = max(0, int(pad_fortnights))
    if pad == 0:
        return list(target), target

    first = dt.date.fromisoformat(target[0])
    last = dt.date.fromisoformat(target[-1])
    before = [
        (first - dt.timedelta(days=FORTNIGHT_DAYS * k)).isoformat()
        for k in range(pad, 0, -1)
    ]
    after = [
        (last + dt.timedelta(days=FORTNIGHT_DAYS * k)).isoformat()
        for k in range(1, pad + 1)
    ]
    return before + target + after, target


def aez_drive_folder_name(
    aez_no: int, prefix: str = DEFAULT_DRIVE_FOLDER_PREFIX
) -> str:
    """Default Google Drive folder name for one AEZ (`ndvi_timeseries_AEZ_2`)."""
    return f"{prefix}_{int(aez_no)}"


def aez_image_name(aez_no: int, year: int) -> str:
    """Canonical asset / file stem for one `(AEZ, hydrological_year)` raster."""
    return f"ndvi_AEZ_{int(aez_no)}_{year_key(year)}"


def local_aez_raster_path(
    aez_no: int,
    year: int,
    raster_dir: Union[str, Path] = NDVI_AEZ_RASTER_DIR,
) -> Path:
    """Expected local `.tif` path for `(aez_no, year)` (multi-shard downloads use `.vrt`)."""
    return Path(raster_dir) / f"AEZ_{int(aez_no)}" / f"{aez_image_name(aez_no, year)}.tif"


_AEZ_GDF_CACHE: Dict[Tuple[str, int], gpd.GeoDataFrame] = {}


def _load_cached_aez_gdf(aez_vector_path: Union[str, Path]) -> gpd.GeoDataFrame:
    """Cache the Pan-India AEZ boundary GeoDataFrame in memory across tehsil runs."""
    aez_path = resolve_indexed_vector_path(Path(aez_vector_path))
    ensure_file_exists(aez_path, "AEZ vector boundary")
    cache_key = (str(aez_path), aez_path.stat().st_mtime_ns)
    cached = _AEZ_GDF_CACHE.get(cache_key)
    if cached is None:
        cached = read_validated_vector_file(
            aez_path, f"AEZ vector has no valid geometries: {aez_path}"
        )
        _AEZ_GDF_CACHE.clear()
        _AEZ_GDF_CACHE[cache_key] = cached
    return cached


def resolve_overlapping_aez_codes(
    watersheds_gdf: gpd.GeoDataFrame,
    aez_vector_path: Union[str, Path] = AEZ_VECTOR_PATH,
    min_overlap_frac: float = AEZ_MIN_OVERLAP_FRAC,
) -> List[int]:
    """
    Find ALL `ae_regcode` zones genuinely overlapping `watersheds_gdf`, ordered
    from largest overlap area to smallest.

    Tehsils near AEZ boundaries often straddle 2 zones; returning all overlapping
    AEZ codes (while filtering <0.1% digitization slivers) ensures MWS polygons
    in minority zones get valid NDVI pixels rather than NoData.
    """
    aez_gdf = _load_cached_aez_gdf(aez_vector_path)

    study = watersheds_gdf[["geometry"]].copy()
    study = study.set_crs(RASTER_CRS) if study.crs is None else study
    if aez_gdf.crs and study.crs != aez_gdf.crs:
        study = study.to_crs(aez_gdf.crs)

    study_union = study.unary_union
    total_area = study_union.area
    if total_area <= 0:
        raise ValueError("Watershed study area has zero area; cannot resolve AEZ.")

    from shapely.geometry import box

    # Pre-filter AEZ polygons by bounding box before exact polygon intersection
    # (avoids GEOS warnings on distant complex Himalayan/island polygons & speeds up lookup 10x)
    bbox_geom = box(*study.total_bounds)
    candidates = aez_gdf[aez_gdf.geometry.intersects(bbox_geom)]
    if candidates.empty:
        raise ValueError("No AEZ polygon intersects the provided MWS geometries.")

    # Relative area ratios within one tehsil are unaffected by geographic degree units
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        overlaps = candidates.geometry.intersection(study_union).area

    significant = overlaps[(overlaps / total_area) >= min_overlap_frac]
    if significant.empty:
        significant = overlaps[overlaps > 0]
    if significant.empty:
        raise ValueError("No AEZ polygon intersects the provided MWS geometries.")

    codes: List[int] = []
    for idx in significant.sort_values(ascending=False).index:
        code = int(aez_gdf.loc[idx, "ae_regcode"])
        if code not in codes:
            codes.append(code)
    return codes
