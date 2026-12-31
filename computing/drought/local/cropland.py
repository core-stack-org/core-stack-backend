"""Cropland stage: how much of each 500 m pixel is kharif crop, from the 10 m LULC v4
(temporally corrected).

Each 10 m LULC cell is counted in the 500 m pixel that contains its centre, so a
pixel's counts add up to its roughly 2,100 LULC cells. Per season this gives the
kharif-sown share of every pixel (classes 8, 10 and 11: single kharif, double and
triple crop). From the 2017-2024 seasons it gives:
  - the area-sown normal: the average kharif-sown share;
  - the cropland mask: pixels where kharif crop (8, 10 and 11 together) is the most
    common land category on that average, even if under half.
LULC v4 adds class 13, plantation, which is counted as tree (6).

Each file records the LULC files it was made from (tag "lulc"). A file made from other LULC
files - LULC v3, or a provisional year that has since been finalised - is made again, and the
classify and mws stages follow because their inputs are newer.

Files, under drought/<region>/<version>/cropland/:
  share_<year>.tif        kharif_cells, valid_cells, area_sown_pct (season vs the normal, %)
  normal_<a>_<b>.tif      kharif_share_x10000, cropland, top_other_class, top_other_share_x10000
"""

import logging
from collections.abc import Collection
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from typing import Any

import numpy as np
import numpy.typing as nptypes
import rasterio
from rasterio.transform import Affine
from rasterio.windows import Window
from rasterio.windows import transform as window_transform

from computing.drought.local.arrays import ScalarOrArray
from computing.drought.local.config import LULC_VERSION, SOWN_NORMAL_YEARS, Paths
from computing.drought.local.grid import EARTH_RADIUS, blocks, load_grid
from computing.drought.local.store import read_tags, write_stack

log = logging.getLogger(__name__)

KHARIF_CLASSES = (8, 10, 11)
N_CLASSES = 12
TREE: int
PLANTATION: int
TREE, PLANTATION = 6, 13  # LULC v4's plantation is counted as tree
OTHER_CLASSES: tuple[int, ...] = tuple(c for c in range(1, N_CLASSES + 1) if c not in KHARIF_CLASSES)
UINT16_NODATA = 65535
BLOCK_PX = 128  # 500 m pixels per block side: about 6,000 x 6,000 LULC cells
ROWS_PER_CHUNK = 512


def cropland_dir(paths: Paths) -> Path:
    return paths.version_dir / "cropland"


def share_file(paths: Paths, year: int) -> Path:
    return cropland_dir(paths) / f"share_{year}.tif"


def normal_file(paths: Paths) -> Path:
    a, b = SOWN_NORMAL_YEARS
    return cropland_dir(paths) / f"normal_{a}_{b}.tif"


def normal_years() -> list[int]:
    return list(range(SOWN_NORMAL_YEARS[0], SOWN_NORMAL_YEARS[1] + 1))


SOWN_NORMAL_YEARS_SET = set(normal_years())


# ---------------------------------------------------------------- which LULC a file was made from


def lulc_stamp(paths: Paths, year: int) -> str:
    """The year's LULC file and when it was written; changes when the file is replaced."""
    path = paths.lulc_file(year)
    return f"{path.name}@{path.stat().st_mtime_ns}"


def normal_stamp(paths: Paths) -> str:
    return ";".join(lulc_stamp(paths, y) for y in normal_years())


def _tag(path: Path, key: str) -> str | None:
    try:
        return read_tags(path).get(key)
    except Exception:  # missing or unreadable: not current
        return None


def normal_current(paths: Paths) -> bool:
    """The normal exists and was made from the current LULC of every normal year."""
    return normal_file(paths).is_file() and _tag(normal_file(paths), "lulc") == normal_stamp(paths)


def share_current(paths: Paths, year: int, stamp_of_normal: str) -> bool:
    """The season's share exists and was made from its current LULC and against the current normal."""
    path = share_file(paths, year)
    if not path.is_file():
        return False
    tags = read_tags(path)
    return tags.get("lulc") == lulc_stamp(paths, year) and tags.get("normal_lulc") == stamp_of_normal



# ---------------------------------------------------------------- counting


def lulc_classes(values: nptypes.ArrayLike) -> nptypes.NDArray[np.uint8]:
    """Class numbers 1-12 as uint8, plantation (13) counted as tree (6); anything else (NaN, 0,
    out of range) becomes 0. Float rasters are rounded first."""
    values = np.asarray(values)
    if values.dtype.kind == "f":
        values = np.where(np.isnan(values), 0, np.rint(values))
    values = values.astype(np.int64)
    values[values == PLANTATION] = TREE
    values[(values < 1) | (values > N_CLASSES)] = 0
    return values.astype(np.uint8)


def block_bounds_lonlat(transform: Affine, window: Window) -> tuple[float, float, float, float]:
    """Longitude/latitude box around a block of the sinusoidal grid, with a small margin."""
    cols = np.array([window.col_off, window.col_off + window.width])
    rows = np.linspace(window.row_off, window.row_off + window.height, 9)
    x = transform.c + cols * transform.a
    y = transform.f + rows * transform.e
    lat = y / EARTH_RADIUS  # radians
    lon = x[None, :] / (EARTH_RADIUS * np.cos(lat)[:, None])
    lon, lat = np.degrees(lon), np.degrees(lat)
    pad = 0.001
    return lon.min() - pad, lat.min() - pad, lon.max() + pad, lat.max() + pad


def count_block(lulc_path: str | Path, transform: Affine, window: Window) -> nptypes.NDArray[np.uint16]:
    """Counts of each LULC class (index 1-12; index 0 unused) in every 500 m pixel of the block,
    shape (13, rows, cols), uint16."""
    h, w = window.height, window.width
    counts = np.zeros((N_CLASSES + 1) * h * w, dtype=np.int64)
    west, south, east, north = block_bounds_lonlat(transform, window)
    with rasterio.open(lulc_path) as src:
        lt = src.transform
        c0 = max(int(np.floor((west - lt.c) / lt.a)), 0)
        c1 = min(int(np.ceil((east - lt.c) / lt.a)), src.width)
        r0 = max(int(np.floor((lt.f - north) / -lt.e)), 0)
        r1 = min(int(np.ceil((lt.f - south) / -lt.e)), src.height)
        if c0 >= c1 or r0 >= r1:
            return counts.reshape(N_CLASSES + 1, h, w).astype(np.uint16)
        lon = np.radians(lt.c + (np.arange(c0, c1) + 0.5) * lt.a)
        for start in range(r0, r1, ROWS_PER_CHUNK):
            stop = min(start + ROWS_PER_CHUNK, r1)
            classes = lulc_classes(src.read(1, window=Window(c0, start, c1 - c0, stop - start)))
            lat = np.radians(lt.f + (np.arange(start, stop) + 0.5) * lt.e)
            row = np.floor((transform.f - EARTH_RADIUS * lat) / -transform.e).astype(np.int64) - window.row_off
            x = EARTH_RADIUS * lon[None, :] * np.cos(lat)[:, None]
            col = np.floor((x - transform.c) / transform.a).astype(np.int64) - window.col_off
            row = np.broadcast_to(row[:, None], col.shape)
            keep = (classes > 0) & (row >= 0) & (row < h) & (col >= 0) & (col < w)
            key = (row[keep] * w + col[keep]) * (N_CLASSES + 1) + classes[keep]
            counts += np.bincount(key, minlength=counts.size)
    return counts.reshape(h, w, N_CLASSES + 1).transpose(2, 0, 1).astype(np.uint16)


def _block_job(args: tuple[dict[int, str], Affine, Window]) -> tuple[Window, dict[int, nptypes.NDArray[np.uint16]]]:
    lulc_paths, transform, window = args
    return window, {year: count_block(path, transform, window) for year, path in lulc_paths.items()}


# ---------------------------------------------------------------- normal and area sown


def kharif_and_valid(counts: nptypes.NDArray[Any]) -> tuple[nptypes.NDArray[np.int64], nptypes.NDArray[np.int64]]:
    kharif = counts[list(KHARIF_CLASSES)].sum(axis=0, dtype=np.int64)
    valid = counts[1:].sum(axis=0, dtype=np.int64)
    return kharif, valid


def normal_from_mean_shares(
    mean_shares: nptypes.NDArray[Any],
) -> tuple[nptypes.NDArray[Any], nptypes.NDArray[np.bool_], nptypes.NDArray[Any], nptypes.NDArray[Any]]:
    """mean_shares: (13, ...) average share of each class over the normal years.
    Returns kharif share, cropland flag, the largest other class and its share."""
    kharif = mean_shares[list(KHARIF_CLASSES)].sum(axis=0)
    others = mean_shares[list(OTHER_CLASSES)]
    top = others.argmax(axis=0)
    top_class = np.array(OTHER_CLASSES)[top]
    top_share = np.take_along_axis(others, top[None], axis=0)[0]
    cropland = (kharif > 0) & (kharif >= top_share)
    return kharif, cropland, top_class, top_share


def area_sown_pct(
    kharif: ScalarOrArray, valid: ScalarOrArray, normal_share: ScalarOrArray
) -> nptypes.NDArray[Any]:
    """This season's kharif-sown share as % of the normal share; NaN where undefined."""
    with np.errstate(divide="ignore", invalid="ignore"):
        share = np.where(valid > 0, kharif / valid, np.nan)
        return np.where(normal_share > 0, share / normal_share * 100, np.nan)


def _uint16(values: nptypes.ArrayLike, scale: float=1.0) -> nptypes.NDArray[np.uint16]:
    values = np.asarray(values, dtype=np.float64) * scale
    out = np.clip(np.round(np.nan_to_num(values, nan=0)), 0, UINT16_NODATA - 1)
    out[np.isnan(values)] = UINT16_NODATA
    return out.astype(np.uint16)


# ---------------------------------------------------------------- stage


def run(paths: Paths, seasons: Collection[int], region: Window, workers: int=8) -> list[int]:
    """Cropland stage for the region (a grid window) and seasons. Returns the seasons written."""
    grid = load_grid(paths)
    missing = [y for y in sorted(set(seasons) | set(normal_years())) if not paths.lulc_file(y).is_file()]
    if missing:
        raise FileNotFoundError("LULC not found: " + ", ".join(paths.lulc_file(y).name for y in missing))
    stamp_of_normal = normal_stamp(paths)
    have_normal = normal_current(paths)
    todo = [s for s in seasons if not share_current(paths, s, stamp_of_normal)]
    years = sorted(set(todo) | (set() if have_normal else set(normal_years())))
    if not years:
        return []
    if not have_normal and normal_file(paths).is_file():
        log.info("Cropland: the normal was made from other LULC files; making it again")

    h, w = region.height, region.width
    kharif = {y: np.zeros((h, w), np.uint16) for y in years}
    valid = {y: np.zeros((h, w), np.uint16) for y in years}
    share_sum = np.zeros((N_CLASSES + 1, h, w), np.float32) if not have_normal else None
    share_years = np.zeros((h, w), np.uint8) if not have_normal else None

    jobs = [({y: str(paths.lulc_file(y)) for y in years}, grid.transform, b) for b in blocks(grid, region, BLOCK_PX)]
    log.info("Cropland: %d blocks x %d LULC years with %d workers", len(jobs), len(years), workers)
    with ProcessPoolExecutor(max_workers=workers) as pool:
        for n, (b, per_year) in enumerate(pool.map(_block_job, jobs, chunksize=1), start=1):
            rs = slice(b.row_off - region.row_off, b.row_off - region.row_off + b.height)
            cs = slice(b.col_off - region.col_off, b.col_off - region.col_off + b.width)
            for year, counts in per_year.items():
                k, v = kharif_and_valid(counts)
                kharif[year][rs, cs], valid[year][rs, cs] = k, v
                if share_sum is not None and year in SOWN_NORMAL_YEARS_SET:
                    with np.errstate(divide="ignore", invalid="ignore"):
                        shares = np.where(v > 0, counts / np.maximum(v, 1), 0)
                    share_sum[:, rs, cs] += shares.astype(np.float32)
                    share_years[rs, cs] += (v > 0).astype(np.uint8)
            if n % 50 == 0 or n == len(jobs):
                log.info("Cropland: %d of %d blocks", n, len(jobs))

    rr, cc = slice(region.row_off, region.row_off + h), slice(region.col_off, region.col_off + w)
    inside = grid.mask[rr, cc]
    transform = window_transform(region, grid.transform)
    tags = {"normal_years": f"{SOWN_NORMAL_YEARS[0]}-{SOWN_NORMAL_YEARS[1]}",
            "kharif_classes": "8 10 11", "region": paths.region_key,
            "lulc_version": LULC_VERSION, "plantation": f"counted as tree ({TREE})"}

    if not have_normal:
        with np.errstate(divide="ignore", invalid="ignore"):
            mean_shares = np.where(share_years > 0, share_sum / np.maximum(share_years, 1), 0)
        normal, cropland, top_class, top_share = normal_from_mean_shares(mean_shares)
        bands = [_uint16(normal, 10000), cropland.astype(np.uint16), top_class.astype(np.uint16), _uint16(top_share, 10000)]
        data = np.stack(bands)
        data[:, ~inside | (share_years == 0)] = UINT16_NODATA
        write_stack(normal_file(paths), data, transform, grid.crs,
                    ["kharif_share_x10000", "cropland", "top_other_class", "top_other_share_x10000"],
                    UINT16_NODATA, {**tags, "lulc": stamp_of_normal})
        normal_share = normal.astype(np.float64)
        normal_share[~inside | (share_years == 0)] = np.nan
    else:
        with rasterio.open(normal_file(paths)) as src:
            raw = src.read(1).astype(np.float64)
        raw[raw == UINT16_NODATA] = np.nan
        normal_share = raw / 10000

    written: list[int] = []
    for year in years:
        if share_current(paths, year, stamp_of_normal):
            continue
        sown = area_sown_pct(kharif[year].astype(np.float64), valid[year].astype(np.float64), normal_share)
        data = np.stack([kharif[year], valid[year], _uint16(sown)])
        data[:, ~inside] = UINT16_NODATA
        write_stack(share_file(paths, year), data, transform, grid.crs,
                    ["kharif_cells", "valid_cells", "area_sown_pct"], UINT16_NODATA,
                    {**tags, "season": year, "lulc": lulc_stamp(paths, year), "normal_lulc": stamp_of_normal,
                     "lulc_status": paths.lulc_status(year) or "unknown"})
        written.append(year)
    return written
