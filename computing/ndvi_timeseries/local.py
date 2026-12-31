"""
Step 2 (Local): Tehsil-level MWS NDVI vector generation from local AEZ rasters.

Pure local compute (zero `ee` or GEE imports):
  1. Loads the tehsil's MWS polygons (`filtered_mws_{district}_{block}_uid`) and
     detects all overlapping AEZ zones (`ae_regcode`).
  2. For each hydrological year, opens only the tight pixel window covering the
     tehsil from the local AEZ `int16` (`NDVI * 10000`) GeoTIFF/VRT and local
     10 m `lulc_v4_{year}_{year+1}.tif`.
  3. Computes sub-pixel area fractions of `crop` ({8, 9, 10, 11}), `tree` ({6, 13}),
     and `shrub` ({12}) at 30 m and aggregates all fortnightly bands across all
     MWS polygons simultaneously using `scipy.sparse.csr_matrix` multiplication
     (dividing `int16` values back by `10000.0` to restore 4-decimal float NDVI).
  4. Writes the 3 GeoPackages (`ndvi_timeseries_{district}_{block}_{crop|tree|shrub}.gpkg`),
     saves DB metadata, and publishes/queues them to GeoServer (`ndvi_timeseries`).
"""

from __future__ import annotations

import json
import logging
import math
import os
import re
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Tuple, Union

import geopandas as gpd
import numpy as np
import pandas as pd
import rasterio
from rasterio.enums import Resampling
from rasterio.features import rasterize
from rasterio.warp import reproject, transform_bounds
from rasterio.windows import Window
from rasterio.windows import bounds as window_bounds
from rasterio.windows import from_bounds as window_from_bounds
from rasterio.windows import transform as window_transform
from scipy import sparse
from shapely.geometry import box

from computing.config_loader import (
    AEZ_VECTOR_PATH,
    DATA_DIR,
    LULC_BASE_DIR,
    LULC_VERSION,
)
from computing.local_compute_helper import (
    build_output_vector_path,
    ensure_file_exists,
    get_roi,
    push_local_vector_to_geoserver,
    queue_local_vector_for_geoserver,
    write_vector_output,
)
from computing.ndvi_timeseries.common import (
    DATASET_NAME,
    DEFAULT_DRIVE_FOLDER_PREFIX,
    DEFAULT_TEHSIL_WATERSHED_DIR,
    GEOSERVER_WORKSPACE,
    LOCAL_ALGORITHM,
    LOCAL_ALGORITHM_VERSION,
    NDVI_AEZ_RASTER_DIR,
    NDVI_NODATA,
    NDVI_SCALE,
    NDVI_VECTOR_OUTPUT_DIR,
    RASTER_CRS,
    VEG_CLASS_CODES,
    VEG_TYPES,
    aez_drive_folder_name,
    aez_image_name,
    fortnight_dates,
    local_aez_raster_path,
    resolve_overlapping_aez_codes,
    slugify_gee_text,
    validate_year_range,
    year_key,
)
from computing.utils import save_layer_info_to_db, update_layer_sync_status
from nrm_app.celery import app

logger = logging.getLogger(__name__)

_DATE_RE = re.compile(r"(\d{4}-\d{2}-\d{2})$")
_SHARD_COORD_RE = re.compile(
    r"^(.*?)-(\d{10})-(\d{10})(?:-\d+|\s*\(\d+\))?\.(?:tif|tiff)$",
    re.IGNORECASE,
)


def _dedupe_drive_shards(paths: Sequence[Path]) -> List[Path]:
    """
    Deduplicate GEE Drive shards if a browser/zip extractor left a suffixed copy
    (e.g. both `...-0000018432.tif` and `...-0000018432-062.tif`), preferring the
    canonical unsuffixed filename while keeping suffixed shards that have no twin.
    """
    chosen: Dict[Tuple[str, str, str], Path] = {}
    passthrough: List[Path] = []
    for p in sorted(paths):
        m = _SHARD_COORD_RE.match(p.name)
        if not m:
            passthrough.append(p)
            continue
        key = (str(p.parent), m.group(1).lower(), f"{m.group(2)}-{m.group(3)}")
        canonical_len = len(f"{m.group(1)}-{m.group(2)}-{m.group(3)}{p.suffix}")
        if key not in chosen or len(p.name) == canonical_len:
            chosen[key] = p
    return sorted([*passthrough, *chosen.values()])

# Precomputed 256-entry lookup table mapping uint8 LULC class ID -> (crop, tree, shrub)
# indicator in O(1) L1-cache array indexing without repeated `np.isin` scans.
_LULC_LUT = np.zeros((len(VEG_TYPES), 256), dtype=np.float32)
for _idx, _veg in enumerate(VEG_TYPES):
    _LULC_LUT[_idx, list(VEG_CLASS_CODES[_veg])] = 1.0


def _ensure_ndvi_dataset() -> None:
    """Ensure the `NDVI Timeseries` Dataset row exists before saving Layer metadata."""
    try:
        from computing.models import Dataset, LayerType

        Dataset.objects.get_or_create(
            name=DATASET_NAME,
            defaults={
                "layer_type": LayerType.VECTOR,
                "workspace": GEOSERVER_WORKSPACE,
                "style_name": None,
                "is_active": True,
            },
        )
    except Exception:
        pass


def _normalize_uid(gdf: gpd.GeoDataFrame) -> gpd.GeoDataFrame:
    """Standardize watershed identifier column to string `uid`."""
    out = gdf.copy()
    if "uid" in out.columns:
        out["uid"] = out["uid"].astype(str)
    elif "UID" in out.columns:
        out["uid"] = out["UID"].astype(str)
    else:
        out["uid"] = [f"feature_{i}" for i in range(len(out))]
    return out


def _resolve_aez_rasters_for_year(
    year: int,
    aez_codes: Sequence[int],
    raster_dir: Union[str, Path],
    raster_paths=None,
) -> List[Path]:
    """
    Locate local AEZ raster file(s) for `year` and `aez_codes`.

    Supports single `.tif` / `.vrt` files as well as multi-shard GeoTIFFs
    (`ndvi_AEZ_<aez>_<y>_<y+1>-*.tif`) exported from GEE to Drive / local disk,
    searching both `raster_dir/AEZ_<aez>/` and flat `raster_dir/`.
    """
    if raster_paths is not None:
        if isinstance(raster_paths, dict):
            raw = raster_paths.get(int(year)) or raster_paths.get(str(year)) or []
        elif isinstance(raster_paths, (str, Path)):
            raw = [raster_paths]
        else:
            raw = list(raster_paths)
        paths = [Path(p) for p in raw]
        for p in paths:
            ensure_file_exists(p, f"NDVI raster for {year_key(year)}")
        return paths

    root = Path(raster_dir)
    if not root.exists():
        raise FileNotFoundError(
            f"NDVI raster_dir does not exist on this machine: {root}"
        )

    found: List[Path] = []
    missing: List[int] = []

    for code in aez_codes:
        stem = aez_image_name(code, year)
        yk = year_key(year)
        aez_sub = root / f"AEZ_{int(code)}"
        drive_sub = root / aez_drive_folder_name(code, prefix=DEFAULT_DRIVE_FOLDER_PREFIX)
        matched_for_aez: List[Path] = []

        # 1. Fast exact path lookup (`AEZ_<n>/` or `ndvi_timeseries_AEZ_<n>/`)
        candidate_folders = (
            aez_sub,
            drive_sub,
            aez_sub / stem,
            drive_sub / stem,
            aez_sub / yk,
            drive_sub / yk,
            aez_sub / f"ndvi_{yk}",
            root / yk,
            root / f"ndvi_{yk}",
            root / stem,
            root,
        )
        for folder in candidate_folders:
            if not folder.is_dir():
                continue
            for ext in (".vrt", ".tif", ".tiff"):
                exact = folder / f"{stem}{ext}"
                if exact.is_file():
                    matched_for_aez = [exact]
                    break
            if matched_for_aez:
                break

            shards = [
                p
                for p in (
                    sorted(folder.glob(f"{stem}-*.tif"))
                    + sorted(folder.glob(f"{stem}-*.tiff"))
                )
                if not p.name.lower().endswith((".part.tif", ".part.tiff"))
            ]
            if shards:
                matched_for_aez = shards
                break

        # 2. Flexible recursive fallback across extracted Drive folders / alternate prefixes
        #    Supports both two-year (`ndvi_AEZ_2_2017_2018-*.tif`, `AEZ_2/ndvi_2017_2018/*.tif`)
        #    and single start-year (`ndvi_timeseries_aez_2_2017-*.tif`) naming conventions.
        if not matched_for_aez:
            aez_pat = re.compile(
                rf"(?<![a-z0-9])aez[_-]?0*{int(code)}(?!\d)", re.IGNORECASE
            )
            y = int(year)
            yr_pair_pat = re.compile(rf"(?<!\d){y}[_-]{y + 1}(?!\d)")
            yr_single_pat = re.compile(
                rf"(?<!{y - 1}_)(?<!{y - 1}-)(?<!\d){y}(?![_-]20\d{{2}}(?!\d))(?!\d)"
            )

            pair_vrts: List[Path] = []
            pair_tifs: List[Path] = []
            single_vrts: List[Path] = []
            single_tifs: List[Path] = []

            # Include `root.name` in matching so passing `raster_dir=.../AEZ_2` directly also works
            for p in sorted(root.rglob("*")):
                if not p.is_file():
                    continue
                low_name = p.name.lower()
                if low_name.endswith((".part.tif", ".part.tiff")):
                    continue
                if not low_name.endswith((".vrt", ".tif", ".tiff")):
                    continue
                rel_key = f"{root.name}/{p.relative_to(root).as_posix()}"
                if not aez_pat.search(rel_key):
                    continue

                if yr_pair_pat.search(rel_key):
                    (pair_vrts if low_name.endswith(".vrt") else pair_tifs).append(p)
                elif yr_single_pat.search(rel_key):
                    (single_vrts if low_name.endswith(".vrt") else single_tifs).append(p)

            if pair_vrts:
                matched_for_aez = pair_vrts
            elif pair_tifs:
                matched_for_aez = _dedupe_drive_shards(pair_tifs)
            elif single_vrts:
                matched_for_aez = single_vrts
            elif single_tifs:
                matched_for_aez = _dedupe_drive_shards(single_tifs)

        if matched_for_aez:
            found.extend(matched_for_aez)
        else:
            missing.append(int(code))

    if missing:
        expected = [
            str(local_aez_raster_path(c, year, raster_dir=raster_dir)) for c in missing
        ]
        sample_seen = [
            str(p.relative_to(root))
            for p in sorted(root.rglob("*.tif*"))[:5]
        ]
        seen_hint = (
            f" Sample .tif files seen under {root}: {sample_seen}"
            if sample_seen
            else f" No .tif files found anywhere under {root}."
        )
        raise FileNotFoundError(
            f"Missing local AEZ NDVI raster(s) for {year_key(year)}, AEZ {missing}. "
            f"Expected e.g.: {expected}.{seen_hint}"
        )
    return found


def _resolve_lulc_by_year(
    start_year: int,
    end_year: int,
    *,
    lulc_dir: Union[str, Path],
    lulc_version: str,
    lulc_paths=None,
    state: Optional[str] = None,
    district: Optional[str] = None,
    block: Optional[str] = None,
) -> Dict[int, Path]:
    """
    Resolve annual 10 m LULC GeoTIFF paths for `start_year..end_year`.

    Checks Pan-India `{lulc_dir}/lulc_{version}_{y}_{y+1}.tif` first, and if
    absent on a local dev machine for a `(state, district, block)` run, falls
    back to `{DATA_DIR}/layers/{state}/{district}/{block}/lulc/lulc_{version}_local/`
    tehsil LULC rasters.
    """
    if lulc_paths is not None:
        resolved: Dict[int, Path] = {}
        for idx, year in enumerate(range(start_year, end_year + 1)):
            if isinstance(lulc_paths, dict):
                p = lulc_paths.get(year) or lulc_paths.get(str(year))
            else:
                p = list(lulc_paths)[idx]
            if p is None:
                raise FileNotFoundError(f"Missing LULC path in lulc_paths for {year_key(year)}.")
            ensure_file_exists(p, f"LULC raster for {year_key(year)}")
            resolved[year] = Path(p)
        return resolved

    base_dir = Path(lulc_dir)
    s_slug = slugify_gee_text(state) if state else None
    d_slug = slugify_gee_text(district) if district else None
    b_slug = slugify_gee_text(block) if block else None

    out: Dict[int, Path] = {}
    for year in range(start_year, end_year + 1):
        pan_india_tif = base_dir / f"lulc_{lulc_version}_{year}_{year + 1}.tif"
        if pan_india_tif.is_file():
            out[year] = pan_india_tif
            continue

        if s_slug and d_slug and b_slug:
            tehsil_tif = (
                DATA_DIR
                / "layers"
                / s_slug
                / d_slug
                / b_slug
                / "lulc"
                / f"lulc_{lulc_version}_local"
                / f"{d_slug}_{b_slug}_{year}-07-01_{year + 1}-06-30_LULCmap_10m.tif"
            )
            if tehsil_tif.is_file():
                out[year] = tehsil_tif
                continue

        ensure_file_exists(pan_india_tif, f"LULC raster for {year}-{year + 1}")
    return out


def _raster_metadata(
    src: rasterio.DatasetReader, raster_path: Path, year: int
) -> Tuple[List[str], float, Optional[float]]:
    """
    Determine `(band_dates, ndvi_scale, nodata)` from `.bands.json` sidecar,
    GeoTIFF tags/descriptions, or deterministic continuous fortnightly dates.
    """
    sidecar = raster_path.with_suffix(raster_path.suffix + ".bands.json")
    dates: List[str] = []
    scale: Optional[float] = None
    nodata: Optional[float] = src.nodata

    if sidecar.is_file():
        meta = json.loads(sidecar.read_text(encoding="utf-8"))
        dates = list(meta.get("dates") or [])
        if meta.get("ndvi_scale") is not None:
            scale = float(meta["ndvi_scale"])
        if meta.get("nodata") is not None:
            nodata = float(meta["nodata"])

    tags = src.tags() or {}
    if not dates and tags.get("band_dates"):
        dates = [d.strip() for d in tags["band_dates"].split(",") if d.strip()]
    if not dates and any(src.descriptions):
        parsed = [
            m.group(1) for d in src.descriptions if (m := _DATE_RE.search(d or ""))
        ]
        if len(parsed) == src.count:
            dates = parsed
    if not dates:
        expected = fortnight_dates(year)
        if src.count != len(expected):
            raise ValueError(
                f"Cannot infer {src.count} band dates for {raster_path} (expected {len(expected)})."
            )
        dates = expected
    elif len(dates) != src.count:
        raise ValueError(
            f"Band dates ({len(dates)}) != band count ({src.count}) in {raster_path}."
        )

    is_int = np.issubdtype(np.dtype(src.dtypes[0]), np.integer)
    if scale is None:
        scale = (
            float(tags["ndvi_scale"])
            if tags.get("ndvi_scale")
            else (float(NDVI_SCALE) if is_int else 1.0)
        )
    if nodata is None:
        nodata = (
            float(tags["nodata"])
            if tags.get("nodata") is not None
            else (float(NDVI_NODATA) if is_int else None)
        )
    return dates, scale, nodata


def _aligned_window(
    bounds: Tuple[float, float, float, float],
    src: rasterio.DatasetReader,
    pad_px: int = 1,
) -> Optional[Window]:
    """Return integer-aligned pixel `Window` intersecting `bounds` with `src`, or `None`."""
    ix0, iy0 = max(bounds[0], src.bounds.left), max(bounds[1], src.bounds.bottom)
    ix1, iy1 = min(bounds[2], src.bounds.right), min(bounds[3], src.bounds.top)
    if ix0 >= ix1 or iy0 >= iy1:
        return None
    raw = window_from_bounds(ix0, iy0, ix1, iy1, transform=src.transform)
    c0 = max(0, int(math.floor(raw.col_off)) - pad_px)
    r0 = max(0, int(math.floor(raw.row_off)) - pad_px)
    c1 = min(src.width, int(math.ceil(raw.col_off + raw.width)) + pad_px)
    r1 = min(src.height, int(math.ceil(raw.row_off + raw.height)) + pad_px)
    return Window(c0, r0, c1 - c0, r1 - r0) if (c0 < c1 and r0 < r1) else None


def _lulc_weights_for_window(
    lulc_src: rasterio.DatasetReader,
    dst_crs,
    dst_tf,
    dst_shape: Tuple[int, int],
    dst_bounds: Tuple[float, float, float, float],
    resampling_mode: str,
) -> np.ndarray:
    """
    Read only the intersecting 10 m LULC v4 window and project `crop`, `tree`,
    and `shrub` masks onto the 30 m NDVI window grid `(3, H, W)` in one GDAL pass.

    - `resampling_mode="fractional"` (`Resampling.average`): computes the exact
      sub-pixel fraction `[0.0, 1.0]` of each 30 m NDVI pixel covered by each
      10 m LULC class (`3x3 = 9` 10 m pixels per 30 m pixel).
    - `resampling_mode="nearest"` (`Resampling.nearest`): binary `{0.0, 1.0}`
      point-sampling matching legacy GEE `reduceRegions(scale=30)`.
    """
    h, w = dst_shape
    dst_weights = np.zeros((len(VEG_TYPES), h, w), dtype=np.float32)
    s_crs = lulc_src.crs or RASTER_CRS
    d_crs = dst_crs or RASTER_CRS

    l_bounds = (
        transform_bounds(d_crs, s_crs, *dst_bounds, densify_pts=21)
        if s_crs != d_crs
        else dst_bounds
    )
    l_win = _aligned_window(l_bounds, lulc_src, pad_px=2)
    if l_win is None:
        return dst_weights

    raw = lulc_src.read(1, window=l_win)
    codes = np.clip(np.rint(np.where(np.isfinite(raw), raw, 0)).astype(np.int32), 0, 255)
    if lulc_src.nodata is not None and not np.isnan(lulc_src.nodata):
        nd = int(round(lulc_src.nodata))
        if 0 <= nd <= 255:
            codes[codes == nd] = 0

    reproject(
        source=_LULC_LUT[:, codes],
        destination=dst_weights,
        src_transform=window_transform(l_win, lulc_src.transform),
        src_crs=s_crs,
        dst_transform=dst_tf,
        dst_crs=d_crs,
        src_nodata=None,
        dst_nodata=0.0,
        resampling=(
            Resampling.average
            if resampling_mode == "fractional"
            else Resampling.nearest
        ),
    )
    return dst_weights


def compute_yearly_mws_ndvi(
    watersheds_gdf: gpd.GeoDataFrame,
    aez_raster_paths: Sequence[Union[str, Path]],
    lulc_raster_path: Union[str, Path],
    *,
    year: int,
    block_size: int = 2048,
    lulc_resampling: str = "fractional",
) -> Tuple[List[str], Dict[str, np.ndarray]]:
    """
    Compute area-weighted fortnightly MWS mean NDVI for `crop`, `tree`, and `shrub`
    over one hydrological `year`.

    Assumes `watersheds_gdf` forms a disjoint watershed partition (standard MWS
    polygons). Outside-AEZ pixels in each AEZ raster carry `NoData (-32768)`, so
    border MWS polygons straddling 2 AEZs accumulate valid pixels across both
    AEZ rasters seamlessly without double-counting.
    """
    if lulc_resampling not in ("fractional", "nearest"):
        raise ValueError("lulc_resampling must be 'fractional' or 'nearest'.")
    if watersheds_gdf.empty:
        d = fortnight_dates(year)
        return d, {v: np.empty((0, len(d)), dtype=np.float64) for v in VEG_TYPES}

    ensure_file_exists(lulc_raster_path, f"LULC raster for {year_key(year)}")
    n_mws = len(watersheds_gdf)
    canonical_dates: Optional[List[str]] = None
    sums: Dict[str, np.ndarray] = {}
    weights: Dict[str, np.ndarray] = {}

    def _accumulate_pixels(
        ndvi_src: rasterio.DatasetReader,
        lulc_src: rasterio.DatasetReader,
        win: Window,
        global_mws_ids: np.ndarray,
        flat_px: np.ndarray,
        n_bands: int,
        ndvi_scale: float,
        nodata: Optional[float],
    ) -> None:
        """Accumulate weighted NDVI sums and valid weights across all bands via CSR matrix."""
        tf = window_transform(win, ndvi_src.transform)
        bnds = window_bounds(win, ndvi_src.transform)
        lulc_w = _lulc_weights_for_window(
            lulc_src,
            ndvi_src.crs,
            tf,
            (int(win.height), int(win.width)),
            bnds,
            lulc_resampling,
        )
        if not np.any(lulc_w):
            return

        # Read `(n_bands, H, W)` and slice immediately to pixels inside MWS polygons.
        # For scaled int16 rasters (valid range [-10000, +10000]), also enforce range
        # bounds so `-32768` outside-AEZ / missing pixels are always rejected even if
        # a downloaded GeoTIFF lacks a `GDAL_NODATA` header tag.
        raw = ndvi_src.read(window=win).reshape(n_bands, -1)[:, flat_px]
        if np.issubdtype(raw.dtype, np.integer):
            valid = (raw >= -int(ndvi_scale)) & (raw <= int(ndvi_scale))
            if nodata is not None and not np.isnan(nodata):
                valid &= raw != int(round(nodata))
        else:
            valid = np.isfinite(raw) & (raw >= -1.0) & (raw <= 1.0)
            if nodata is not None and not np.isnan(nodata):
                valid &= raw != nodata

        valid_f = valid.astype(np.float64)
        # Restore float NDVI from int16 fixed-point representation (`/ 10000.0`)
        vals_f = np.where(valid, raw.astype(np.float64) / ndvi_scale, 0.0)

        for v_idx, v_name in enumerate(VEG_TYPES):
            w_sub = lulc_w[v_idx].ravel()[flat_px]
            active = np.flatnonzero(w_sub > 0.0)
            if active.size == 0:
                continue
            # Sparse `(n_mws, n_active_pixels)` operator aggregates all 26/27 bands in C
            w_csr = sparse.csr_matrix(
                (
                    w_sub[active].astype(np.float64),
                    (global_mws_ids[active], np.arange(active.size)),
                ),
                shape=(n_mws, active.size),
            )
            sums[v_name] += w_csr @ vals_f[:, active].T
            weights[v_name] += w_csr @ valid_f[:, active].T

    with rasterio.open(lulc_raster_path) as lulc_src:
        for r_path in aez_raster_paths:
            r_path = Path(r_path)
            with rasterio.open(r_path) as ndvi_src:
                dates, ndvi_scale, nodata = _raster_metadata(ndvi_src, r_path, year)
                n_bands = len(dates)

                if canonical_dates is None:
                    canonical_dates = dates
                    for veg in VEG_TYPES:
                        sums[veg] = np.zeros((n_mws, n_bands), dtype=np.float64)
                        weights[veg] = np.zeros((n_mws, n_bands), dtype=np.float64)
                elif dates != canonical_dates:
                    raise ValueError(f"Mismatched band dates in {r_path}.")

                gdf = (
                    watersheds_gdf.set_crs(RASTER_CRS)
                    if watersheds_gdf.crs is None
                    else watersheds_gdf
                )
                if ndvi_src.crs and gdf.crs != ndvi_src.crs:
                    gdf = gdf.to_crs(ndvi_src.crs)

                # Fast vector bbox pre-filter against this AEZ raster's extent
                gb = gdf.bounds
                hit_ids = np.flatnonzero(
                    (gb["maxx"].to_numpy() > ndvi_src.bounds.left)
                    & (gb["minx"].to_numpy() < ndvi_src.bounds.right)
                    & (gb["maxy"].to_numpy() > ndvi_src.bounds.bottom)
                    & (gb["miny"].to_numpy() < ndvi_src.bounds.top)
                )
                if hit_ids.size == 0:
                    continue

                sub_gdf = gdf.iloc[hit_ids]
                tight_win = _aligned_window(
                    tuple(sub_gdf.total_bounds), ndvi_src, pad_px=1
                )
                if tight_win is None:
                    continue

                sindex = sub_gdf.sindex
                geoms = sub_gdf.geometry.to_numpy()
                hit_center = np.zeros(len(sub_gdf), dtype=bool)

                r0_base = int(tight_win.row_off)
                r1_base = int(tight_win.row_off + tight_win.height)
                c0_base = int(tight_win.col_off)
                c1_base = int(tight_win.col_off + tight_win.width)

                # Pass 1: Center-rule rasterization over memory-bounded spatial blocks
                for r0 in range(r0_base, r1_base, block_size):
                    bh = min(block_size, r1_base - r0)
                    for c0 in range(c0_base, c1_base, block_size):
                        bw = min(block_size, c1_base - c0)
                        b_win = Window(c0, r0, bw, bh)
                        b_tf = window_transform(b_win, ndvi_src.transform)
                        b_bnds = window_bounds(b_win, ndvi_src.transform)

                        loc_hits = np.sort(
                            sindex.query(box(*b_bnds), predicate="intersects")
                        )
                        if loc_hits.size == 0:
                            continue

                        burned = rasterize(
                            (
                                (geoms[i], k)
                                for k, i in enumerate(loc_hits, start=1)
                                if geoms[i] is not None and not geoms[i].is_empty
                            ),
                            out_shape=(bh, bw),
                            transform=b_tf,
                            fill=0,
                            all_touched=False,
                            dtype=np.int32,
                        ).ravel()
                        in_px = np.flatnonzero(burned > 0)
                        if in_px.size == 0:
                            continue

                        matched_loc = loc_hits[burned[in_px] - 1]
                        hit_center[np.unique(matched_loc)] = True
                        _accumulate_pixels(
                            ndvi_src,
                            lulc_src,
                            b_win,
                            hit_ids[matched_loc],
                            in_px,
                            n_bands,
                            ndvi_scale,
                            nodata,
                        )

                # Pass 2: Fallback (`all_touched=True`) for tiny sub-pixel polygons
                # that missed every 30 m pixel center in Pass 1
                for loc_i in np.flatnonzero(~hit_center):
                    geom = geoms[loc_i]
                    if geom is None or geom.is_empty:
                        continue
                    cx, cy = geom.centroid.x, geom.centroid.y
                    if not (
                        ndvi_src.bounds.left <= cx <= ndvi_src.bounds.right
                        and ndvi_src.bounds.bottom <= cy <= ndvi_src.bounds.top
                    ):
                        continue
                    t_win = _aligned_window(geom.bounds, ndvi_src, pad_px=1)
                    if t_win is None:
                        continue
                    touched = rasterize(
                        [(geom, 1)],
                        out_shape=(int(t_win.height), int(t_win.width)),
                        transform=window_transform(t_win, ndvi_src.transform),
                        fill=0,
                        all_touched=True,
                        dtype=np.uint8,
                    ).ravel()
                    in_px = np.flatnonzero(touched > 0)
                    if in_px.size > 0:
                        _accumulate_pixels(
                            ndvi_src,
                            lulc_src,
                            t_win,
                            np.full(in_px.size, hit_ids[loc_i], dtype=np.int64),
                            in_px,
                            n_bands,
                            ndvi_scale,
                            nodata,
                        )

    if canonical_dates is None:
        canonical_dates = fortnight_dates(year)
        return canonical_dates, {
            v: np.full((n_mws, len(canonical_dates)), np.nan, dtype=np.float64)
            for v in VEG_TYPES
        }

    means: Dict[str, np.ndarray] = {}
    with np.errstate(divide="ignore", invalid="ignore"):
        for veg in VEG_TYPES:
            w = weights[veg]
            means[veg] = np.round(np.where(w > 0.0, sums[veg] / w, np.nan), 4)
    return canonical_dates, means


def _default_local_end_year(
    start_year: int,
    lulc_dir: Union[str, Path] = LULC_BASE_DIR,
    lulc_version: str = LULC_VERSION,
) -> int:
    """Discover the latest available local LULC hydrological start year (>= start_year)."""
    root = Path(lulc_dir)
    years: List[int] = []
    if root.is_dir():
        pat = re.compile(
            rf"^lulc_{re.escape(lulc_version)}_(\d{{4}})_(\d{{4}})\.tif$",
            re.IGNORECASE,
        )
        for p in root.iterdir():
            m = pat.match(p.name)
            if m and int(m.group(2)) == int(m.group(1)) + 1:
                years.append(int(m.group(1)))
    return max([y for y in years if y >= int(start_year)], default=int(start_year))


def check_local_ndvi_inputs(
    *,
    start_year: int,
    end_year: Optional[int] = None,
    state: Optional[str] = None,
    district: Optional[str] = None,
    block: Optional[str] = None,
    roi_path: Optional[Union[str, Path]] = None,
    asset_suffix: Optional[str] = None,
    aez_nos: Optional[Sequence[int]] = None,
    raster_dir: Optional[Union[str, Path]] = None,
    raster_paths=None,
    aez_vector_path: Union[str, Path] = AEZ_VECTOR_PATH,
    lulc_dir: Union[str, Path] = LULC_BASE_DIR,
    lulc_version: str = LULC_VERSION,
    lulc_paths=None,
    precomputed_roi_dir: Union[str, Path] = DEFAULT_TEHSIL_WATERSHED_DIR,
) -> dict:
    """
    Fast preflight check for `compute='local'` API calls: validates year range,
    resolves the tehsil/custom ROI, detects overlapping AEZs, and verifies that
    both local LULC v4 rasters and local AEZ NDVI GeoTIFF(s)/shards exist before
    queueing a Celery task.
    """
    sy, ey = validate_year_range(start_year, end_year)
    eff_raster_dir = NDVI_AEZ_RASTER_DIR if raster_dir is None else raster_dir
    if state and district and block:
        state, district, block = (
            str(state).strip().lower(),
            str(district).strip().lower(),
            str(block).strip().lower(),
        )

    suffix, watersheds_gdf = get_roi(
        asset_suffix,
        block,
        district,
        str(roi_path) if roi_path is not None else None,
        state,
        precomputed_roi_dir=precomputed_roi_dir,
    )
    suffix = slugify_gee_text(str(suffix).strip().lower())
    watersheds_gdf = (
        watersheds_gdf.set_crs(RASTER_CRS)
        if watersheds_gdf.crs is None
        else watersheds_gdf.to_crs(RASTER_CRS)
    )

    if aez_nos is not None:
        overlapping_aezs = [int(a) for a in aez_nos]
    elif raster_paths is not None:
        overlapping_aezs = []
    else:
        overlapping_aezs = resolve_overlapping_aez_codes(
            watersheds_gdf, aez_vector_path=aez_vector_path
        )

    _resolve_lulc_by_year(
        sy,
        ey,
        lulc_dir=lulc_dir,
        lulc_version=lulc_version,
        lulc_paths=lulc_paths,
        state=state,
        district=district,
        block=block,
    )
    for year in range(sy, ey + 1):
        _resolve_aez_rasters_for_year(
            year,
            overlapping_aezs,
            raster_dir=eff_raster_dir,
            raster_paths=raster_paths,
        )

    return {
        "asset_suffix": suffix,
        "aez_nos": overlapping_aezs,
        "start_year": sy,
        "end_year": ey,
    }


def generate_tehsil_ndvi_vectors_local(
    *,
    start_year: int,
    end_year: Optional[int] = None,
    state: Optional[str] = None,
    district: Optional[str] = None,
    block: Optional[str] = None,
    roi_path: Optional[Union[str, Path]] = None,
    asset_suffix: Optional[str] = None,
    aez_nos: Optional[Sequence[int]] = None,
    raster_dir: Optional[Union[str, Path]] = None,
    raster_paths=None,
    aez_vector_path: Union[str, Path] = AEZ_VECTOR_PATH,
    lulc_dir: Union[str, Path] = LULC_BASE_DIR,
    lulc_version: str = LULC_VERSION,
    lulc_paths=None,
    output_base_dir: Union[str, Path] = NDVI_VECTOR_OUTPUT_DIR,
    precomputed_roi_dir: Union[str, Path] = DEFAULT_TEHSIL_WATERSHED_DIR,
    lulc_resampling: str = "fractional",
    block_size: int = 2048,
    sync_to_db: bool = True,
    push_to_geoserver: bool = True,
    async_geoserver: bool = True,
) -> dict:
    """
    STEP 2: Cut tehsil-level MWS NDVI vector layers (`crop`, `tree`, `shrub`)
    locally from the exported AEZ NDVI raster(s) and local 10 m LULC v4 rasters.
    """
    sy, ey = validate_year_range(start_year, end_year)
    if raster_dir is None:
        raster_dir = NDVI_AEZ_RASTER_DIR
    if state and district and block:
        state, district, block = (
            str(state).strip().lower(),
            str(district).strip().lower(),
            str(block).strip().lower(),
        )

    suffix, watersheds_gdf = get_roi(
        asset_suffix,
        block,
        district,
        str(roi_path) if roi_path is not None else None,
        state,
        precomputed_roi_dir=precomputed_roi_dir,
    )
    suffix = slugify_gee_text(str(suffix).strip().lower())
    watersheds_gdf = (
        watersheds_gdf.set_crs(RASTER_CRS)
        if watersheds_gdf.crs is None
        else watersheds_gdf.to_crs(RASTER_CRS)
    )
    watersheds_gdf = _normalize_uid(watersheds_gdf)

    if aez_nos is not None:
        overlapping_aezs = [int(a) for a in aez_nos]
    elif raster_paths is not None:
        overlapping_aezs = []
    else:
        overlapping_aezs = resolve_overlapping_aez_codes(
            watersheds_gdf, aez_vector_path=aez_vector_path
        )

    lulc_by_year = _resolve_lulc_by_year(
        sy,
        ey,
        lulc_dir=lulc_dir,
        lulc_version=lulc_version,
        lulc_paths=lulc_paths,
        state=state,
        district=district,
        block=block,
    )

    yearly_frames: Dict[str, List[pd.DataFrame]] = {v: [] for v in VEG_TYPES}
    all_dates: List[str] = []

    for year in range(sy, ey + 1):
        aez_rasters = _resolve_aez_rasters_for_year(
            year, overlapping_aezs, raster_dir=raster_dir, raster_paths=raster_paths
        )
        dates, means = compute_yearly_mws_ndvi(
            watersheds_gdf,
            aez_rasters,
            lulc_by_year[year],
            year=year,
            block_size=block_size,
            lulc_resampling=lulc_resampling,
        )
        all_dates.extend(dates)
        for veg in VEG_TYPES:
            yearly_frames[veg].append(
                pd.DataFrame(means[veg], columns=dates, dtype="float64")
            )

    has_any_valid = any(
        bool(np.any(np.isfinite(df.to_numpy())))
        for frames in yearly_frames.values()
        for df in frames
    )
    if not has_any_valid and len(watersheds_gdf) > 0:
        actual_hint = ""
        try:
            actual_aezs = resolve_overlapping_aez_codes(
                watersheds_gdf, aez_vector_path=aez_vector_path
            )
            actual_hint = (
                f" This ROI actually belongs to AEZ {actual_aezs} "
                f"(was run with aez_nos={overlapping_aezs or 'custom raster_paths'})."
            )
        except Exception:
            pass
        raise ValueError(
            f"All extracted NDVI values for '{suffix}' are NULL across crop, tree, and shrub.{actual_hint} "
            "Pixels outside an AEZ's polygon boundary inside its rectangular GeoTIFF bounding box "
            "are NoData (-32768); verify that the local AEZ raster matches this tehsil's AEZ."
        )

    sorted_dates = sorted(set(all_dates))
    first_date = sorted_dates[0] if sorted_dates else f"{sy}-07-01"
    last_date = sorted_dates[-1] if sorted_dates else f"{ey + 1}-06-30"

    if sync_to_db and state and district and block:
        _ensure_ndvi_dataset()

    base_gdf = watersheds_gdf[["uid", "geometry"]].reset_index(drop=True)
    layers_out: Dict[str, dict] = {}

    for veg in VEG_TYPES:
        merged = pd.concat(yearly_frames[veg], axis=1)
        merged = merged.loc[:, ~merged.columns.duplicated(keep="last")]
        ordered = [d for d in sorted_dates if d in merged.columns]
        # Force explicit float64 dtype so all-NaN columns still write as SQL REAL in GPKG
        date_table = merged[ordered].astype("float64")

        # Keep strictly `["uid", *YYYY-MM-DD, "geometry"]`: `stats_generator`
        # treats every non-`UID` attribute column as an NDVI timestamp when
        # computing Mann-Kendall trend slopes.
        cls_gdf = gpd.GeoDataFrame(
            pd.concat([base_gdf[["uid"]], date_table], axis=1),
            geometry=base_gdf.geometry,
            crs=RASTER_CRS,
        )

        layer_name = f"ndvi_timeseries_{suffix}_{veg}"
        out_gpkg = build_output_vector_path(
            layer_name=layer_name,
            state=state,
            district=district,
            block=block,
            output_base_dir=output_base_dir,
            custom_subdir=suffix,
        )
        if out_gpkg.exists():
            out_gpkg.unlink()
        asset_id = write_vector_output(cls_gdf, out_gpkg, layer_name)

        layer_id = None
        if sync_to_db and state and district and block:
            layer_id = save_layer_info_to_db(
                state=state,
                district=district,
                block=block,
                layer_name=layer_name,
                asset_id=asset_id,
                dataset_name=DATASET_NAME,
                misc={
                    "start_date": first_date,
                    "end_date": last_date,
                    "start_year": sy,
                    "end_year": ey,
                    "aez_nos": overlapping_aezs,
                    "is_generated_locally": True,
                },
                algorithm=LOCAL_ALGORITHM,
                algorithm_version=LOCAL_ALGORITHM_VERSION,
            )

        geoserver_res = None
        if push_to_geoserver:
            gpkg_stem = os.path.splitext(asset_id)[0]
            if async_geoserver:
                geoserver_res = queue_local_vector_for_geoserver(
                    path=gpkg_stem,
                    workspace=GEOSERVER_WORKSPACE,
                    layer_name=layer_name,
                    file_type="gpkg",
                    layer_id=layer_id,
                )
                if (
                    isinstance(geoserver_res, dict)
                    and geoserver_res.get("status_code") == 202
                ):
                    logger.info(
                        "GeoServer upload queued for layer %s (skipped=%s)",
                        layer_name,
                        bool(geoserver_res.get("skipped")),
                    )
                else:
                    raise RuntimeError(
                        f"GeoServer queueing failed for {GEOSERVER_WORKSPACE}:{layer_name}: "
                        f"{geoserver_res}"
                    )
            else:
                geoserver_res = push_local_vector_to_geoserver(
                    path=gpkg_stem,
                    layer_name=layer_name,
                    workspace=GEOSERVER_WORKSPACE,
                    file_type="gpkg",
                )
                if not isinstance(geoserver_res, dict) or geoserver_res.get(
                    "status_code"
                ) not in (200, 201):
                    raise RuntimeError(
                        f"GeoServer upload failed for {GEOSERVER_WORKSPACE}:{layer_name}: "
                        f"{geoserver_res}"
                    )
                if not geoserver_res.get("skipped") and layer_id:
                    update_layer_sync_status(
                        layer_id=layer_id,
                        sync_to_geoserver=True,
                        is_stac_specs_generated=False,
                    )

        layers_out[veg] = {
            "layer_name": layer_name,
            "gpkg_path": asset_id,
            "layer_id": layer_id,
            "geoserver": geoserver_res,
        }

    return {
        "scope": "tehsil" if (state and district and block) else "custom_roi",
        "asset_suffix": suffix,
        "aez_nos": overlapping_aezs,
        "feature_count": len(base_gdf),
        "start_year": sy,
        "end_year": ey,
        "date_count": len(sorted_dates),
        "start_date": first_date,
        "end_date": last_date,
        "layers": layers_out,
    }


@app.task(bind=True)
def generate_tehsil_ndvi_vectors_local_task(
    self,
    state: Optional[str] = None,
    district: Optional[str] = None,
    block: Optional[str] = None,
    start_year: Optional[int] = 2017,
    end_year: Optional[int] = None,
    gee_account_id: Optional[int] = None,
    overwrite: bool = False,
    roi: Optional[Union[str, Path]] = None,
    roi_path: Optional[Union[str, Path]] = None,
    asset_suffix: Optional[str] = None,
    aez_nos: Optional[Sequence[int]] = None,
    raster_dir: Optional[Union[str, Path]] = None,
    **kwargs,
):
    """
    Celery task wrapper for Step 2 (`generate_tehsil_ndvi_vectors_local`).

    Accepts the standard positional/keyword `(state, district, block,
    start_year, end_year, gee_account_id, overwrite)` signature expected by
    `computing/api.py`, `layer_generation_in_order.py`, and
    `bulk_layer_generation.py`.
    """
    _ = (self, gee_account_id, overwrite)
    sy = 2017 if start_year is None else int(start_year)
    ey = _default_local_end_year(sy) if end_year is None else int(end_year)
    return generate_tehsil_ndvi_vectors_local(
        state=state,
        district=district,
        block=block,
        start_year=sy,
        end_year=ey,
        roi_path=roi_path if roi_path is not None else roi,
        asset_suffix=asset_suffix,
        aez_nos=aez_nos,
        raster_dir=raster_dir,
        **kwargs,
    )
