"""Local pan-India Tree in Grassland vector asset pipeline.

Computes per-micro-watershed tree-in-grassland context and transition metrics
locally at native LULC resolution from pan-India annual LULC GeoTIFFs and MWS
boundaries, producing a spatially indexed local vector asset (GPKG by default)
that ``computing/tree_in_grassland/tree_in_grassland_local_compute.py`` clips
into tehsil-level layers.
"""

from __future__ import annotations

import atexit
import collections
import datetime as dt
import json
import logging
import multiprocessing
import os
import sqlite3
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from typing import Sequence

import geopandas as gpd
import numpy as np
import pandas as pd
import rasterio
from affine import Affine
from rasterio.windows import Window, transform as window_transform
from shapely import from_wkb, to_wkb
from shapely.geometry import box
from shapely.strtree import STRtree

from computing.config_loader import (
    AEZ_VECTOR_PATH,
    LULC_BASE_DIR,
    LULC_VERSION,
    MICROWATERSHED_PATH,
    PAN_INDIA_TREE_IN_GRASSLAND,
)
from .context import (
    METRIC_COLUMNS,
    OUTPUT_COLUMNS,
    RADIUS_M,
    THRESHOLD,
    VALIDATION_BAND_NAMES,
    build_validation_bands,
    compute_mws_zonal_sums_for_tile,
    compute_pixel_area_grid,
    compute_tile_context_and_lulc,
    pixel_spacing_meters,
    required_halo_pixels,
    resolve_analysis_windows,
)

logger = logging.getLogger(__name__)

DEFAULT_TILE_SIZE: int = 2048
DEFAULT_WORKERS: int = min(8, os.cpu_count() or 1)
DEFAULT_VECTOR_LAYER_NAME: str = "tree_in_grassland"
CHECKPOINT_FLUSH_EVERY: int = 25
WORKER_GDAL_CACHEMAX_BYTES: int = 128 * 1024 * 1024  # 128 MiB per child worker

INDEXED_VECTOR_SUFFIXES: tuple[str, ...] = (".fgb", ".gpkg")
_OVERVIEW_SAFE_RASTER_SUFFIXES: tuple[str, ...] = (".tif", ".tiff", ".vrt")

_DRIVER_BY_SUFFIX: dict[str, str] = {
    ".gpkg": "GPKG",
    ".fgb": "FlatGeobuf",
    ".geojson": "GeoJSON",
    ".json": "GeoJSON",
}

# Per-worker cache of open read-only rasterio datasets (closed on exit).
_WORKER_DATASETS: dict[str, rasterio.DatasetReader] = {}


def _close_worker_datasets() -> None:
    for ds in list(_WORKER_DATASETS.values()):
        try:
            ds.close()
        except Exception:
            pass
    _WORKER_DATASETS.clear()


atexit.register(_close_worker_datasets)


def _init_tile_worker() -> None:
    """Initializer for spawned/forked tile worker child processes only.

    Clears any inherited open dataset handles and caps this child process's
    GDAL block cache to 128 MiB without altering the parent Django/Celery process.
    """
    _WORKER_DATASETS.clear()
    os.environ["GDAL_CACHEMAX"] = str(WORKER_GDAL_CACHEMAX_BYTES)
    try:
        from rasterio._env import set_gdal_config

        set_gdal_config("GDAL_CACHEMAX", WORKER_GDAL_CACHEMAX_BYTES)
    except Exception:
        pass


def _is_daemonic_worker_process() -> bool:
    """Detect whether the current process is daemonic (stdlib or Celery billiard)."""
    if multiprocessing.current_process().daemon:
        return True
    try:
        import billiard  # type: ignore[import-not-found]

        return bool(billiard.current_process().daemon)
    except Exception:
        return False


def _open_cached_raster(path: str) -> rasterio.DatasetReader:
    """Open a read-only raster at full resolution (ignoring internal overviews)."""
    ds = _WORKER_DATASETS.get(path)
    if ds is None or ds.closed:
        open_kwargs = (
            {"OVERVIEW_LEVEL": "NONE"}
            if Path(path).suffix.lower() in _OVERVIEW_SAFE_RASTER_SUFFIXES
            else {}
        )
        ds = rasterio.open(path, **open_kwargs)
        _WORKER_DATASETS[path] = ds
    return ds


def _ensure_file_exists(path: str | Path, label: str) -> None:
    p = Path(path)
    if not p.exists():
        raise FileNotFoundError(f"{label} not found: {p}")


def resolve_indexed_vector_path(
    path: str | Path,
    suffixes: tuple[str, ...] = INDEXED_VECTOR_SUFFIXES,
) -> Path:
    """Prefer a spatially indexed sibling (.fgb/.gpkg) of a vector file if present."""
    p = Path(path)
    for suffix in suffixes:
        candidate = p.with_suffix(suffix)
        if candidate.exists():
            return candidate
    return p


def _file_fingerprint(path: str | Path) -> dict[str, int | str]:
    """Deterministic file stamp (resolved path, byte size, mtime_ns)."""
    resolved = Path(path).resolve()
    st = resolved.stat()
    return {
        "path": str(resolved),
        "size": int(st.st_size),
        "mtime_ns": int(st.st_mtime_ns),
    }


def _validate_geometry(gdf: gpd.GeoDataFrame) -> gpd.GeoDataFrame:
    gdf = gdf[gdf.geometry.notna()].copy()
    if gdf.empty:
        return gdf
    invalid = ~gdf.is_valid
    if invalid.any():
        gdf.loc[invalid, "geometry"] = gdf.loc[invalid, "geometry"].buffer(0)
    return gdf[~gdf.geometry.is_empty].copy()


def _read_validated_vector_file(path: str | Path, empty_message: str) -> gpd.GeoDataFrame:
    gdf = _validate_geometry(gpd.read_file(path))
    if gdf.empty:
        raise ValueError(empty_message)
    return gdf


def _get_union_geometry(gdf: gpd.GeoDataFrame):
    if hasattr(gdf.geometry, "union_all"):
        return gdf.geometry.union_all()
    return gdf.geometry.unary_union


def _compute_watershed_areas_ha(gdf: gpd.GeoDataFrame) -> pd.Series:
    projected = gdf.to_crs("EPSG:6933")
    return projected.geometry.area / 10000.0


# ---------------------------------------------------------------------------
# Input discovery, preflight planning & validation
# ---------------------------------------------------------------------------


def _normalize_aez_nos(aez_nos: Sequence[int] | str | None) -> list[int] | None:
    """Normalize optional AEZ codes (sequence or comma-separated string) to sorted unique ints."""
    if aez_nos in (None, ""):
        return None
    if isinstance(aez_nos, str):
        parts = [p.strip() for p in aez_nos.split(",") if p.strip()]
        codes = sorted({int(p) for p in parts})
    else:
        codes = sorted({int(a) for a in aez_nos})
    return codes or None


def default_output_path(aez_nos: Sequence[int] | None = None) -> Path:
    """Default output path (.gpkg sibling of config, or AEZ-scoped file if ``aez_nos`` is set).

    Keeping AEZ subset runs in ``tree_in_grassland_aez_<code>.gpkg`` prevents an
    AEZ subset run from overwriting the canonical pan-India layer read by
    ``tree_in_grassland_local_compute.py``.
    """
    base_gpkg = PAN_INDIA_TREE_IN_GRASSLAND.with_suffix(".gpkg")
    codes = _normalize_aez_nos(aez_nos)
    if not codes:
        return base_gpkg
    tag = "_".join(str(c) for c in codes)
    return base_gpkg.with_name(f"{base_gpkg.stem}_aez_{tag}.gpkg")


def default_checkpoint_path(output_path: str | Path) -> Path:
    """Hidden resume checkpoint stored next to ``output_path`` (removed on success)."""
    out = Path(output_path)
    return out.with_name(f".{out.stem}.ckpt.npz")


def plan_pan_india_run(
    start_year,
    end_year,
    aez_nos=None,
    lulc_version: str | None = None,
    workers=None,
    overwrite: bool = True,
    resume: bool = True,
    lulc_dir: str | Path = LULC_BASE_DIR,
    mws_path: str | Path = MICROWATERSHED_PATH,
    aez_path: str | Path = AEZ_VECTOR_PATH,
) -> dict:
    """Validate API parameters and input files before queueing on Celery."""
    if start_year in (None, "") or end_year in (None, ""):
        raise ValueError("Both start_year and end_year are required.")
    s_year = int(start_year)
    e_year = int(end_year)

    resolved_workers = (
        int(workers) if workers not in (None, "") else DEFAULT_WORKERS
    )
    max_workers = os.cpu_count() or 1
    if not 1 <= resolved_workers <= max_workers:
        raise ValueError(f"workers must be between 1 and {max_workers}")

    aez_codes = _normalize_aez_nos(aez_nos)
    version = (
        str(lulc_version).strip().lower()
        if lulc_version not in (None, "")
        else LULC_VERSION
    )

    output_path = default_output_path(aez_nos=aez_codes)
    if output_path.exists() and not overwrite:
        raise ValueError(
            f"Output already exists at {output_path}; pass overwrite=true to replace it."
        )

    start_years, end_years, _ = resolve_lulc_inputs(
        start_year=s_year,
        end_year=e_year,
        lulc_dir=lulc_dir,
        lulc_version=version,
    )
    _ensure_file_exists(
        resolve_indexed_vector_path(mws_path), "Pan-India microwatershed vector"
    )
    if aez_codes:
        _ensure_file_exists(resolve_indexed_vector_path(aez_path), "AEZ vector")

    return {
        "task_kwargs": {
            "start_year": s_year,
            "end_year": e_year,
            "lulc_version": version,
            "aez_nos": aez_codes,
            "workers": resolved_workers,
            "overwrite": bool(overwrite),
            "resume": bool(resume),
        },
        "summary": {
            "scope": "aez" if aez_codes else "pan_india",
            "output_path": str(output_path),
            "start_years": start_years,
            "end_years": end_years,
            "lulc_version": version,
            "aez_nos": aez_codes,
            "workers": resolved_workers,
            "resume": bool(resume),
        },
    }


def resolve_lulc_inputs(
    start_year: int,
    end_year: int,
    lulc_dir: str | Path = LULC_BASE_DIR,
    lulc_version: str = LULC_VERSION,
) -> tuple[list[int], list[int], dict[int, Path]]:
    """Locate and validate only the unique yearly LULC rasters required."""
    start_years, end_years, unique_years = resolve_analysis_windows(
        start_year, end_year
    )
    lulc_dir = Path(lulc_dir)
    version = str(lulc_version).strip().lower()

    paths_by_year: dict[int, Path] = {}
    for year in unique_years:
        path = lulc_dir / f"lulc_{version}_{year}_{year + 1}.tif"
        _ensure_file_exists(path, f"LULC ({version}) raster for {year}-{year + 1}")
        paths_by_year[year] = path.resolve()

    _validate_same_grid(paths_by_year)
    return start_years, end_years, paths_by_year


def _validate_same_grid(paths_by_year: dict[int, Path]) -> None:
    ordered = sorted(paths_by_year.items())
    ref_year, ref_path = ordered[0]
    with rasterio.open(ref_path) as ref:
        if ref.crs is None:
            raise ValueError(f"LULC raster CRS is missing: {ref_path}")
        ref_spec = (ref.width, ref.height, ref.crs, ref.transform)

    for year, path in ordered[1:]:
        with rasterio.open(path) as src:
            spec = (src.width, src.height, src.crs, src.transform)
            if spec != ref_spec:
                raise ValueError(
                    f"LULC raster for {year} ({path.name}) does not match the grid "
                    f"(width, height, CRS, transform) of {ref_year} ({ref_path.name})."
                )


def _find_column_case_insensitive(columns: Sequence[str], target: str) -> str | None:
    target_lower = target.lower()
    for col in columns:
        if str(col).lower() == target_lower:
            return col
    return None


def load_mws_dataset(
    mws_path: str | Path = MICROWATERSHED_PATH,
    aez_nos: Sequence[int] | None = None,
    aez_path: str | Path = AEZ_VECTOR_PATH,
) -> tuple[gpd.GeoDataFrame, Path, Path | None]:
    """Load, validate, and deduplicate MWS polygons (optionally filtered by AEZ).

    Returns ``(mws_gdf, resolved_mws_path, resolved_aez_path)``.
    """
    resolved_mws = resolve_indexed_vector_path(mws_path)
    _ensure_file_exists(resolved_mws, "Pan-India microwatershed vector")

    logger.info("Loading MWS boundaries from %s ...", resolved_mws)
    mws_gdf = _read_validated_vector_file(
        resolved_mws,
        f"Microwatershed vector has no valid geometries: {resolved_mws}",
    )
    if mws_gdf.crs is None:
        logger.warning("MWS CRS is missing in %s; assuming EPSG:4326.", resolved_mws)
        mws_gdf = mws_gdf.set_crs("EPSG:4326")
    elif mws_gdf.crs.to_epsg() != 4326:
        mws_gdf = mws_gdf.to_crs("EPSG:4326")

    uid_col = _find_column_case_insensitive(mws_gdf.columns, "uid")
    if uid_col is None:
        raise ValueError(
            f"Microwatershed vector {resolved_mws} does not contain a 'uid' column."
        )
    if uid_col != "uid":
        mws_gdf = mws_gdf.rename(columns={uid_col: "uid"})

    mws_gdf["uid"] = mws_gdf["uid"].astype(str)
    dup_mask = mws_gdf["uid"].duplicated(keep="first")
    if dup_mask.any():
        logger.warning(
            "Dropping %d duplicate MWS uid rows from %s (keeping first).",
            int(dup_mask.sum()),
            resolved_mws,
        )
        mws_gdf = mws_gdf.loc[~dup_mask].copy()

    resolved_aez: Path | None = None
    aez_codes = _normalize_aez_nos(aez_nos)
    if aez_codes:
        resolved_aez = resolve_indexed_vector_path(aez_path)
        _ensure_file_exists(resolved_aez, "AEZ vector")
        aez_gdf = _read_validated_vector_file(
            resolved_aez, f"AEZ vector has no valid geometries: {resolved_aez}"
        )
        if aez_gdf.crs is None:
            aez_gdf = aez_gdf.set_crs("EPSG:4326")
        elif aez_gdf.crs != mws_gdf.crs:
            aez_gdf = aez_gdf.to_crs(mws_gdf.crs)

        aez_col = _find_column_case_insensitive(aez_gdf.columns, "ae_regcode")
        if aez_col is None:
            raise ValueError(
                f"AEZ vector {resolved_aez} does not contain an 'ae_regcode' column."
            )
        selected_aez = aez_gdf.loc[
            pd.to_numeric(aez_gdf[aez_col], errors="coerce").isin(aez_codes)
        ]
        if selected_aez.empty:
            raise ValueError(
                f"No AEZ polygons matched ae_regcode in {aez_codes} in {resolved_aez}."
            )
        aez_union = _get_union_geometry(selected_aez)
        # Exclude polygons that merely touch the outer AEZ boundary with zero interior overlap.
        overlaps_aez = mws_gdf.intersects(aez_union) & ~mws_gdf.touches(aez_union)
        mws_gdf = mws_gdf.loc[overlaps_aez].copy()
        if mws_gdf.empty:
            raise ValueError(
                f"No MWS polygons intersect AEZ code(s) {aez_codes}."
            )
        logger.info(
            "Filtered to %d unique MWS polygons intersecting AEZ %s.",
            len(mws_gdf),
            aez_codes,
        )

    # Preserve existing area_in_ha where valid, computing EPSG:6933 fallback for nulls.
    if "area_in_ha" in mws_gdf.columns:
        area_series = pd.to_numeric(mws_gdf["area_in_ha"], errors="coerce")
        missing_area = area_series.isna()
        if missing_area.any():
            computed = _compute_watershed_areas_ha(
                mws_gdf.loc[missing_area, ["geometry"]]
            )
            area_series = area_series.copy()
            area_series.loc[missing_area] = computed.values
        mws_gdf["area_in_ha"] = area_series.astype(np.float64)
    else:
        mws_gdf["area_in_ha"] = _compute_watershed_areas_ha(mws_gdf).astype(
            np.float64
        )

    mws_gdf = mws_gdf[["uid", "area_in_ha", "geometry"]].reset_index(drop=True)
    logger.info("Prepared %d unique MWS polygons.", len(mws_gdf))
    return mws_gdf, resolved_mws.resolve(), (resolved_aez.resolve() if resolved_aez else None)


# ---------------------------------------------------------------------------
# Tiled worker execution
# ---------------------------------------------------------------------------


def _read_padded_lulc_window(
    src: rasterio.DatasetReader,
    row0: int,
    col0: int,
    height: int,
    width: int,
) -> np.ndarray:
    """Read a native-resolution window (which may extend outside raster bounds) as uint8.

    Out-of-bounds halo pixels and nodata/NaN become 0.
    """
    out = np.zeros((height, width), dtype=np.uint8)

    r0 = max(row0, 0)
    c0 = max(col0, 0)
    r1 = min(row0 + height, src.height)
    c1 = min(col0 + width, src.width)
    if r0 >= r1 or c0 >= c1:
        return out

    data = src.read(1, window=Window(c0, r0, c1 - c0, r1 - r0))
    nodata = src.nodata
    if data.dtype == np.uint8:
        clean = (
            np.where(data == nodata, 0, data).astype(np.uint8, copy=False)
            if nodata not in (None, 0)
            else data
        )
    elif np.issubdtype(data.dtype, np.floating):
        missing = ~np.isfinite(data)
        if nodata is not None and not np.isnan(nodata):
            missing |= data == nodata
        clean = np.rint(np.where(missing, 0.0, data)).astype(np.int32, copy=False)
        clean = np.where((clean >= 0) & (clean <= 255), clean, 0).astype(np.uint8)
    else:
        if nodata is not None:
            data = np.where(data == nodata, 0, data)
        clean = np.where((data >= 0) & (data <= 255), data, 0).astype(np.uint8)

    dst_r0 = r0 - row0
    dst_c0 = c0 - col0
    out[dst_r0 : dst_r0 + (r1 - r0), dst_c0 : dst_c0 + (c1 - c0)] = clean
    return out


def _tile_required_halo(
    core_transform: Affine,
    core_h: int,
    crs: rasterio.crs.CRS,
    radius_m: float,
) -> tuple[int, int]:
    """Safe halo ``(halo_y, halo_x)`` covering the largest y- and x-kernels in the tile."""
    if not getattr(crs, "is_geographic", False):
        m_y, m_x = pixel_spacing_meters(core_transform, crs)
        return required_halo_pixels(m_y, m_x, radius_m=radius_m)

    # On an oblate ellipsoid:
    # - Meridional spacing m_y is smallest near the equator => largest ry.
    # - Parallel spacing m_x is smallest at the poleward edge => largest rx.
    lat_top = float(core_transform.f)
    lat_bot = float(core_transform.f + core_h * core_transform.e)
    straddles_equator = (lat_top <= 0.0 <= lat_bot) or (lat_bot <= 0.0 <= lat_top)
    min_abs_lat = (
        0.0
        if straddles_equator
        else max(0.0, min(abs(lat_top), abs(lat_bot)) - 0.5)
    )
    max_abs_lat = min(89.9, max(abs(lat_top), abs(lat_bot)) + 0.5)
    m_y_min, _ = pixel_spacing_meters(core_transform, crs, center_lat=min_abs_lat)
    _, m_x_min = pixel_spacing_meters(core_transform, crs, center_lat=max_abs_lat)
    return required_halo_pixels(m_y_min, m_x_min, radius_m=radius_m)


def _process_tile_job(job: dict) -> tuple[int, np.ndarray, np.ndarray, np.ndarray | None]:
    """Worker entrypoint: compute 13-metric MWS sums for one core tile."""
    tile_id: int = job["tile_id"]
    core_col: int = job["col"]
    core_row: int = job["row"]
    core_w: int = job["width"]
    core_h: int = job["height"]
    raster_transform = Affine(*job["raster_transform"])
    crs = rasterio.crs.CRS.from_wkt(job["crs_wkt"])
    paths_by_year: dict[int, str] = job["paths_by_year"]
    start_years: list[int] = job["start_years"]
    end_years: list[int] = job["end_years"]
    radius_m: float = job["radius_m"]
    threshold: float = job["threshold"]
    local_indices: np.ndarray = job["local_indices"]
    local_wkbs: list[bytes] = job["local_wkbs"]
    return_validation: bool = job["return_validation"]

    core_transform = window_transform(
        Window(core_col, core_row, core_w, core_h), raster_transform
    )
    halo_y, halo_x = _tile_required_halo(
        core_transform=core_transform,
        core_h=core_h,
        crs=crs,
        radius_m=radius_m,
    )

    pad_row = core_row - halo_y
    pad_col = core_col - halo_x
    pad_h = core_h + 2 * halo_y
    pad_w = core_w + 2 * halo_x
    pad_transform = window_transform(
        Window(pad_col, pad_row, pad_w, pad_h), raster_transform
    )
    core_slices = (slice(halo_y, halo_y + core_h), slice(halo_x, halo_x + core_w))

    lulc_by_year: dict[int, np.ndarray] = {}
    any_nonzero = False
    for year, path in paths_by_year.items():
        arr = _read_padded_lulc_window(
            _open_cached_raster(path),
            row0=pad_row,
            col0=pad_col,
            height=pad_h,
            width=pad_w,
        )
        if not any_nonzero and np.any(arr):
            any_nonzero = True
        lulc_by_year[year] = arr

    if not any_nonzero:
        empty_sums = np.zeros((len(local_indices), len(METRIC_COLUMNS)), dtype=np.float64)
        val_bands = (
            np.zeros((len(VALIDATION_BAND_NAMES), core_h, core_w), dtype=np.uint8)
            if return_validation
            else None
        )
        return tile_id, local_indices, empty_sums, val_bands

    lulc_start, lulc_end, context_start, context_end = compute_tile_context_and_lulc(
        lulc_by_year=lulc_by_year,
        start_years=start_years,
        end_years=end_years,
        pad_transform=pad_transform,
        crs=crs,
        core_slices=core_slices,
        radius_m=radius_m,
        threshold=threshold,
    )

    pixel_area_ha = (
        compute_pixel_area_grid(
            transform=core_transform,
            height=core_h,
            width=core_w,
            crs=crs,
        )
        * 0.0001
    )

    local_geoms = [from_wkb(wkb) for wkb in local_wkbs]
    tile_sums = compute_mws_zonal_sums_for_tile(
        geometries=local_geoms,
        core_transform=core_transform,
        pixel_area_ha=pixel_area_ha,
        lulc_start=lulc_start,
        lulc_end=lulc_end,
        context_start=context_start,
        context_end=context_end,
    )

    val_bands = (
        build_validation_bands(
            lulc_end=lulc_end,
            context_start=context_start,
            context_end=context_end,
        )
        if return_validation
        else None
    )
    return tile_id, local_indices, tile_sums, val_bands


# ---------------------------------------------------------------------------
# Checkpoint helpers (resumable long runs)
# ---------------------------------------------------------------------------


def _load_checkpoint(
    checkpoint_path: Path,
    expected_signature: dict,
    num_mws: int,
) -> tuple[set[int], np.ndarray]:
    if not checkpoint_path.exists():
        return set(), np.zeros((num_mws, len(METRIC_COLUMNS)), dtype=np.float64)

    with np.load(checkpoint_path, allow_pickle=False) as data:
        sig = json.loads(str(data["signature"].item()))
        if sig != expected_signature:
            logger.warning(
                "Checkpoint %s signature/input-file mismatch; discarding stale checkpoint.",
                checkpoint_path,
            )
            return set(), np.zeros((num_mws, len(METRIC_COLUMNS)), dtype=np.float64)
        totals = np.array(data["totals"], dtype=np.float64)
        if totals.shape != (num_mws, len(METRIC_COLUMNS)):
            logger.warning(
                "Checkpoint %s MWS count mismatch; starting fresh.", checkpoint_path
            )
            return set(), np.zeros((num_mws, len(METRIC_COLUMNS)), dtype=np.float64)
        done_tiles = set(int(t) for t in data["done_tiles"].tolist())
        logger.info(
            "Resumed checkpoint %s with %d completed tiles.",
            checkpoint_path,
            len(done_tiles),
        )
        return done_tiles, totals


def _save_checkpoint(
    checkpoint_path: Path,
    signature: dict,
    done_tiles: set[int],
    totals: np.ndarray,
) -> None:
    checkpoint_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = checkpoint_path.with_name(f".{checkpoint_path.name}.tmp")
    with open(tmp_path, "wb") as handle:
        np.savez(
            handle,
            signature=np.array(json.dumps(signature, sort_keys=True)),
            done_tiles=np.array(sorted(done_tiles), dtype=np.int64),
            totals=totals,
        )
    os.replace(tmp_path, checkpoint_path)


# ---------------------------------------------------------------------------
# Output writing & sibling hygiene
# ---------------------------------------------------------------------------


def _warn_shadowing_siblings(output_path: Path) -> None:
    """Warn if a higher-priority sibling would shadow output_path in local compute."""
    priority = (*INDEXED_VECTOR_SUFFIXES, ".geojson")
    out_suffix = output_path.suffix.lower()
    if out_suffix not in priority:
        return
    out_rank = priority.index(out_suffix)
    for higher_suffix in priority[:out_rank]:
        sibling = output_path.with_suffix(higher_suffix)
        if sibling.exists():
            logger.warning(
                "Higher-priority sibling %s exists next to %s. "
                "resolve_indexed_vector_path() prefers %s over %s — remove or "
                "regenerate %s so tehsil clipping reads the new pan-India asset.",
                sibling,
                output_path,
                higher_suffix,
                out_suffix,
                sibling.name,
            )


def write_pan_india_vector(
    mws_gdf: gpd.GeoDataFrame,
    totals: np.ndarray,
    output_path: Path,
    metadata: dict[str, str],
    layer_name: str = DEFAULT_VECTOR_LAYER_NAME,
) -> Path:
    """Atomically write the 15-column pan-India vector asset with spatial/uid indexes."""
    suffix = output_path.suffix.lower()
    driver = _DRIVER_BY_SUFFIX.get(suffix)
    if driver is None:
        raise ValueError(
            f"Unsupported output vector format '{suffix}' for {output_path}. "
            f"Supported: {sorted(_DRIVER_BY_SUFFIX)}."
        )

    out_gdf = mws_gdf[["uid", "area_in_ha", "geometry"]].copy()
    for col_idx, col_name in enumerate(METRIC_COLUMNS):
        out_gdf[col_name] = totals[:, col_idx].astype(np.float64)
    out_gdf = out_gdf[[*OUTPUT_COLUMNS, "geometry"]]

    output_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = output_path.with_name(f".{output_path.stem}.tmp{suffix}")
    if tmp_path.exists():
        tmp_path.unlink()

    try:
        write_kwargs = {"driver": driver}
        if driver == "GPKG":
            write_kwargs["layer"] = layer_name
        out_gdf.to_file(tmp_path, **write_kwargs)

        if driver == "GPKG":
            _finalize_gpkg(tmp_path, layer_name=layer_name, metadata=metadata)

        os.replace(tmp_path, output_path)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink()
        raise

    _warn_shadowing_siblings(output_path)
    logger.info(
        "Wrote pan-India Tree in Grassland vector (%d features): %s",
        len(out_gdf),
        output_path,
    )
    return output_path


def _finalize_gpkg(
    gpkg_path: Path,
    layer_name: str,
    metadata: dict[str, str],
) -> None:
    """Create a SQLite index on ``uid`` and store provenance in ``gpkg_contents``."""
    conn = sqlite3.connect(gpkg_path)
    try:
        conn.execute(
            f'CREATE INDEX IF NOT EXISTS "idx_{layer_name}_uid" '
            f'ON "{layer_name}" ("uid")'
        )
        conn.execute(
            "UPDATE gpkg_contents SET description = ? WHERE table_name = ?",
            (json.dumps(metadata, sort_keys=True), layer_name),
        )
        conn.commit()
    finally:
        conn.close()


def read_pan_india_metadata(
    gpkg_path: str | Path,
    layer_name: str = DEFAULT_VECTOR_LAYER_NAME,
) -> dict[str, str]:
    """Read provenance metadata from a locally generated pan-India GPKG (read-only)."""
    gpkg_path = Path(gpkg_path)
    if gpkg_path.suffix.lower() != ".gpkg" or not gpkg_path.is_file():
        return {}
    conn = None
    try:
        ro_uri = f"{gpkg_path.resolve().as_uri()}?mode=ro"
        conn = sqlite3.connect(ro_uri, uri=True)
        row = conn.execute(
            "SELECT description FROM gpkg_contents WHERE table_name = ?",
            (layer_name,),
        ).fetchone()
        if (not row or not row[0]) and layer_name:
            rows = conn.execute(
                "SELECT description FROM gpkg_contents "
                "WHERE description IS NOT NULL AND description != ''"
            ).fetchall()
            if len(rows) == 1:
                row = rows[0]
        if not row or not row[0]:
            return {}
        parsed = json.loads(row[0])
        return {str(k): str(v) for k, v in parsed.items()} if isinstance(parsed, dict) else {}
    except (sqlite3.Error, ValueError, TypeError, OSError):
        return {}
    finally:
        if conn is not None:
            conn.close()


# ---------------------------------------------------------------------------
# Main pipeline orchestrator
# ---------------------------------------------------------------------------


def generate_pan_india_tree_in_grassland(
    start_year: int,
    end_year: int,
    output_path: str | Path | None = None,
    mws_path: str | Path = MICROWATERSHED_PATH,
    lulc_dir: str | Path = LULC_BASE_DIR,
    lulc_version: str = LULC_VERSION,
    aez_nos: Sequence[int] | None = None,
    aez_path: str | Path = AEZ_VECTOR_PATH,
    radius_m: float = RADIUS_M,
    threshold: float = THRESHOLD,
    tile_size: int = DEFAULT_TILE_SIZE,
    workers: int = DEFAULT_WORKERS,
    overwrite: bool = True,
    checkpoint_path: str | Path | None = None,
    resume: bool = True,
    validation_raster_path: str | Path | None = None,
) -> dict:
    """Compute the pan-India (or AEZ-subset) Tree in Grassland vector asset locally.

    Runs at native LULC resolution using exact datum-ellipsoid 100 m circular
    neighbourhoods at every row latitude, exact ellipsoidal pixel areas,
    analytically exact MWS boundary-pixel intersection areas, and both trees
    (6) and plantation (13) counted in ``to_trees``.

    With ``resume=True`` (default) progress is checkpointed every
    ``CHECKPOINT_FLUSH_EVERY`` tiles to ``checkpoint_path`` (default: a hidden
    ``.<output>.ckpt.npz`` next to the output), so calling again after an
    interruption continues where it stopped. Runs that also write
    ``validation_raster_path`` are not checkpointed.
    """
    t0 = time.time()
    aez_codes = _normalize_aez_nos(aez_nos)
    out_path = (
        Path(output_path)
        if output_path is not None
        else default_output_path(aez_nos=aez_codes)
    )
    if out_path.exists() and not overwrite:
        raise FileExistsError(
            f"Output already exists: {out_path}. Pass overwrite=True to replace it."
        )

    if tile_size < 16:
        raise ValueError(f"tile_size must be >= 16; got {tile_size}.")
    if not (0.0 < float(radius_m) < float("inf")):
        raise ValueError(f"radius_m must be positive and finite; got {radius_m}.")
    if not (0.0 <= float(threshold) < 1.0):
        raise ValueError(f"threshold must be in [0, 1); got {threshold}.")
    workers = max(1, int(workers))
    if workers > 1 and _is_daemonic_worker_process():
        logger.warning(
            "Current process is daemonic (e.g. Celery prefork worker); "
            "falling back from workers=%d to workers=1 because daemonic "
            "processes cannot spawn child processes. Queue pan-India runs "
            "on the 'heavy' solo-pool worker for multi-process execution.",
            workers,
        )
        workers = 1

    start_years, end_years, paths_by_year = resolve_lulc_inputs(
        start_year=start_year,
        end_year=end_year,
        lulc_dir=lulc_dir,
        lulc_version=lulc_version,
    )
    mws_gdf, resolved_mws_path, resolved_aez_path = load_mws_dataset(
        mws_path=mws_path,
        aez_nos=aez_codes,
        aez_path=aez_path,
    )

    ref_path = paths_by_year[start_years[0]]
    with rasterio.open(ref_path) as ref_src:
        r_width, r_height = ref_src.width, ref_src.height
        r_transform, raster_crs = ref_src.transform, ref_src.crs
        mid_lat = (
            float(r_transform.f + 0.5 * r_height * r_transform.e)
            if raster_crs.is_geographic
            else None
        )
        native_scale_m = pixel_spacing_meters(
            r_transform, raster_crs, center_lat=mid_lat
        )[0]

    # Align working MWS geometries to the raster CRS for tiling & clipping,
    # while keeping original EPSG:4326 geometries on mws_gdf for output.
    if mws_gdf.crs != raster_crs:
        working_geoms = np.asarray(mws_gdf.to_crs(raster_crs).geometry.values, dtype=object)
    else:
        working_geoms = np.asarray(mws_gdf.geometry.values, dtype=object)

    tree = STRtree(working_geoms)
    str_paths_by_year = {int(y): str(p) for y, p in paths_by_year.items()}
    crs_wkt = raster_crs.to_wkt()
    r_transform_tuple = tuple(r_transform)[:6]

    # Build list of only the tiles that actually intersect at least one MWS.
    active_tiles: list[tuple[int, int, int, int, int, np.ndarray]] = []
    tile_counter = 0
    for row in range(0, r_height, tile_size):
        h = min(tile_size, r_height - row)
        for col in range(0, r_width, tile_size):
            w = min(tile_size, r_width - col)
            t_bounds = rasterio.windows.bounds(Window(col, row, w, h), r_transform)
            hit_indices = tree.query(box(*t_bounds), predicate="intersects")
            if len(hit_indices) == 0:
                continue
            active_tiles.append(
                (tile_counter, col, row, w, h, np.sort(np.asarray(hit_indices, dtype=np.int64)))
            )
            tile_counter += 1

    num_mws = len(mws_gdf)
    logger.info(
        "Tree in Grassland local run: years %d..%d (start=%s, end=%s), "
        "LULC=%s, grid=%dx%d (~%.1fm), MWS=%d, active_tiles=%d, tile_size=%d, workers=%d",
        start_year,
        end_year,
        start_years,
        end_years,
        lulc_version,
        r_width,
        r_height,
        native_scale_m,
        num_mws,
        len(active_tiles),
        tile_size,
        workers,
    )

    # Checkpoint/resume setup (includes fingerprints of every input file so
    # modified LULC or boundary files automatically invalidate stale checkpoints).
    ckpt_path: Path | None = None
    if validation_raster_path is not None:
        if checkpoint_path is not None or resume:
            logger.info(
                "Checkpointing disabled because validation_raster_path is set "
                "(validation tiles cannot be resumed)."
            )
    elif checkpoint_path is not None:
        ckpt_path = Path(checkpoint_path)
    elif resume:
        ckpt_path = default_checkpoint_path(out_path)
    else:
        stale_ckpt = default_checkpoint_path(out_path)
        if stale_ckpt.exists():
            logger.info("resume=False: removing earlier checkpoint %s", stale_ckpt)
            stale_ckpt.unlink()

    signature = {
        "start_year": int(start_year),
        "end_year": int(end_year),
        "lulc_version": str(lulc_version),
        "radius_m": float(radius_m),
        "threshold": float(threshold),
        "geometry_model": "datum_ellipsoid_exact_boundary_v2",
        "tile_size": int(tile_size),
        "aez_nos": aez_codes,
        "num_mws": num_mws,
        "active_tiles": len(active_tiles),
        "lulc_files": {
            str(y): _file_fingerprint(p) for y, p in sorted(paths_by_year.items())
        },
        "mws_file": _file_fingerprint(resolved_mws_path),
        "aez_file": _file_fingerprint(resolved_aez_path) if resolved_aez_path else None,
    }

    if ckpt_path is not None:
        done_tiles, totals = _load_checkpoint(ckpt_path, signature, num_mws)
    else:
        done_tiles = set()
        totals = np.zeros((num_mws, len(METRIC_COLUMNS)), dtype=np.float64)

    resumed_tiles = len(done_tiles)
    pending_tiles = [t for t in active_tiles if t[0] not in done_tiles]

    # Optional validation raster setup (cropped to active tiles' bounding box).
    val_dst = None
    val_tmp_path: Path | None = None
    val_col_off = 0
    val_row_off = 0
    if validation_raster_path is not None:
        val_out = Path(validation_raster_path)
        if val_out.exists() and not overwrite:
            raise FileExistsError(
                f"Validation raster already exists: {val_out}. Pass overwrite=True to replace it."
            )
        val_out.parent.mkdir(parents=True, exist_ok=True)
        val_tmp_path = val_out.with_name(f".{val_out.stem}.tmp{val_out.suffix}")
        if val_tmp_path.exists():
            val_tmp_path.unlink()

        if active_tiles:
            min_col = min(t[1] for t in active_tiles)
            min_row = min(t[2] for t in active_tiles)
            max_col = max(t[1] + t[3] for t in active_tiles)
            max_row = max(t[2] + t[4] for t in active_tiles)
        else:
            min_col, min_row, max_col, max_row = 0, 0, 1, 1

        val_col_off, val_row_off = min_col, min_row
        val_win = Window(min_col, min_row, max_col - min_col, max_row - min_row)
        val_profile = {
            "driver": "GTiff",
            "dtype": "uint8",
            "nodata": 0,
            "count": len(VALIDATION_BAND_NAMES),
            "width": int(val_win.width),
            "height": int(val_win.height),
            "crs": raster_crs,
            "transform": window_transform(val_win, r_transform),
            "tiled": True,
            "blockxsize": 512,
            "blockysize": 512,
            "compress": "DEFLATE",
            "BIGTIFF": "YES",
        }
        val_dst = rasterio.open(val_tmp_path, "w", **val_profile)
        for band_idx, band_name in enumerate(VALIDATION_BAND_NAMES, start=1):
            val_dst.set_band_description(band_idx, band_name)

    def _make_job(tile_tuple: tuple[int, int, int, int, int, np.ndarray]) -> dict:
        tid, col, row, w, h, indices = tile_tuple
        return {
            "tile_id": tid,
            "col": col,
            "row": row,
            "width": w,
            "height": h,
            "raster_transform": r_transform_tuple,
            "crs_wkt": crs_wkt,
            "paths_by_year": str_paths_by_year,
            "start_years": start_years,
            "end_years": end_years,
            "radius_m": float(radius_m),
            "threshold": float(threshold),
            "local_indices": indices,
            "local_wkbs": [to_wkb(working_geoms[i]) for i in indices],
            "return_validation": val_dst is not None,
        }

    tile_lookup = {t[0]: (t[1], t[2], t[3], t[4]) for t in active_tiles}
    total_pending = len(pending_tiles)
    log_every = max(1, total_pending // 50)
    processed_now = 0

    def _record_tile(tid, indices, tile_sums, val_bands) -> None:
        nonlocal processed_now
        totals[indices] += tile_sums
        done_tiles.add(tid)
        processed_now += 1
        if val_dst is not None and val_bands is not None:
            c, r, w, h = tile_lookup[tid]
            val_dst.write(
                val_bands,
                window=Window(c - val_col_off, r - val_row_off, w, h),
            )
        if ckpt_path is not None and processed_now % CHECKPOINT_FLUSH_EVERY == 0:
            _save_checkpoint(ckpt_path, signature, done_tiles, totals)
        if processed_now % log_every == 0 or processed_now == total_pending:
            _log_progress(processed_now, total_pending, len(done_tiles), len(active_tiles), t0)

    try:
        if workers <= 1:
            for tile_tuple in pending_tiles:
                _record_tile(*_process_tile_job(_make_job(tile_tuple)))
        else:
            with ProcessPoolExecutor(
                max_workers=workers,
                initializer=_init_tile_worker,
            ) as executor:
                pending_futures = collections.deque()
                for tile_tuple in pending_tiles:
                    pending_futures.append(
                        executor.submit(_process_tile_job, _make_job(tile_tuple))
                    )
                    if len(pending_futures) >= 2 * workers:
                        _record_tile(*pending_futures.popleft().result())
                while pending_futures:
                    _record_tile(*pending_futures.popleft().result())
    except BaseException:
        if val_dst is not None:
            val_dst.close()
        if val_tmp_path is not None and val_tmp_path.exists():
            val_tmp_path.unlink()
        if ckpt_path is not None and done_tiles:
            _save_checkpoint(ckpt_path, signature, done_tiles, totals)
        raise
    finally:
        _close_worker_datasets()

    if val_dst is not None and val_tmp_path is not None:
        val_dst.close()
        os.replace(val_tmp_path, Path(validation_raster_path))
        logger.info("Wrote validation raster: %s", validation_raster_path)

    metadata = {
        "start_year": str(int(start_year)),
        "end_year": str(int(end_year)),
        "start_years": json.dumps(start_years),
        "end_years": json.dumps(end_years),
        "lulc_version": str(lulc_version),
        "scale_m": f"{native_scale_m:.2f}",
        "radius_m": str(radius_m),
        "threshold": str(threshold),
        "aez_nos": json.dumps(aez_codes) if aez_codes else "all",
        "written_at": dt.datetime.now().isoformat(timespec="seconds"),
    }

    written_path = write_pan_india_vector(
        mws_gdf=mws_gdf,
        totals=totals,
        output_path=out_path,
        metadata=metadata,
    )

    if ckpt_path is not None and ckpt_path.exists():
        ckpt_path.unlink()

    elapsed_s = time.time() - t0
    logger.info(
        "Completed local Tree in Grassland pan-India run in %.1f s (%d MWS).",
        elapsed_s,
        num_mws,
    )
    return {
        "output_path": str(written_path),
        "validation_raster_path": str(validation_raster_path) if validation_raster_path else None,
        "feature_count": num_mws,
        "active_tiles": len(active_tiles),
        "start_year": int(start_year),
        "end_year": int(end_year),
        "lulc_version": str(lulc_version),
        "scale_m": round(native_scale_m, 2),
        "resumed_tiles": resumed_tiles,
        "elapsed_seconds": round(elapsed_s, 2),
    }


def _log_progress(
    done_now: int,
    total_now: int,
    done_all: int,
    total_all: int,
    t0: float,
) -> None:
    elapsed = time.time() - t0
    rate = done_now / elapsed if elapsed > 0 else 0.0
    remaining_min = ((total_now - done_now) / rate / 60.0) if rate > 0 else 0.0
    logger.info(
        "Tiles %d/%d (overall %d/%d), %.1f min elapsed, ~%.1f min left",
        done_now,
        total_now,
        done_all,
        total_all,
        elapsed / 60.0,
        remaining_min,
    )
