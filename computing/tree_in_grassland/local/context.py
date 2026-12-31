"""Pure NumPy/SciPy spatial and temporal context engine for Tree in Grassland.

Implements pixel-level tree-in-shrub spatial context classification on exact
datum-ellipsoid 100 m circles, 3-year modal aggregation, transition metrics,
exact ellipsoidal pixel areas, and analytically exact per-MWS boundary-pixel
area accumulation without any Google Earth Engine dependency.
"""

from __future__ import annotations

import math
from functools import lru_cache
from typing import Mapping, Sequence

import numpy as np
import shapely
from affine import Affine
from pyproj import CRS as ProjCRS
from rasterio.features import rasterize
from rasterio.windows import Window, transform as window_transform
from scipy.signal import oaconvolve

# ---------------------------------------------------------------------------
# Algorithm & LULC v4 class constants (matches utilities.constants.LulcClass)
# ---------------------------------------------------------------------------

RADIUS_M: float = 100.0
THRESHOLD: float = 0.5  # strictly > 50% shrub fraction within RADIUS_M
_EXACT_BOUNDARY_STRIP_ROWS: int = 32

BUILT_CLASS: int = 1
KHARIF_WATER_CLASS: int = 2
KHARIF_RABI_WATER_CLASS: int = 3
KHARIF_RABI_ZAID_WATER_CLASS: int = 4
CROPS_CLASS: int = 5
TREE_CLASS: int = 6
BARREN_CLASS: int = 7
SINGLE_KHARIF_CLASS: int = 8
SINGLE_NON_KHARIF_CLASS: int = 9
DOUBLE_CROPPING_CLASS: int = 10
TRIPLE_CROPPING_CLASS: int = 11
SHRUB_CLASS: int = 12
PLANTATION_CLASS: int = 13

TREE_CLASSES: tuple[int, ...] = (TREE_CLASS, PLANTATION_CLASS)
CROP_CLASSES: tuple[int, ...] = (
    CROPS_CLASS,
    SINGLE_KHARIF_CLASS,
    SINGLE_NON_KHARIF_CLASS,
    DOUBLE_CROPPING_CLASS,
    TRIPLE_CROPPING_CLASS,
)

# Exact 13 metric columns matching stats_generator and public_api schemas.
METRIC_COLUMNS: tuple[str, ...] = (
    "shrubland_area_in_ha",
    "isolated_shrub_area_in_ha",
    "shrubs_trees_area_in_ha",
    "tree_in_shrubs_trees_area_in_ha",
    "tree_loss_in_tree_in_shrub_area_in_ha",
    "tree_in_tree_in_shrub_to_barren_area_in_ha",
    "tree_in_tree_in_shrub_to_built_area_in_ha",
    "tree_in_tree_in_shrub_to_kharif_water_area_in_ha",
    "tree_in_tree_in_shrub_to_kharif_rabi_water_area_in_ha",
    "tree_in_tree_in_shrub_to_kharif_rabi_zaid_water_area_in_ha",
    "tree_in_tree_in_shrub_to_crops_area_in_ha",
    "tree_in_tree_in_shrub_to_shrubs_area_in_ha",
    "tree_in_tree_in_shrub_to_trees_area_in_ha",
)

OUTPUT_COLUMNS: tuple[str, ...] = ("uid", "area_in_ha", *METRIC_COLUMNS)

VALIDATION_BAND_NAMES: tuple[str, ...] = (
    "start_context",
    "end_context",
    "end_lulc",
    "transition",
    "tree_loss",
)


def resolve_analysis_windows(
    start_year: int,
    end_year: int,
) -> tuple[list[int], list[int], list[int]]:
    """Return ``(start_years, end_years, unique_years)`` for the two 3-year windows.

        start_years = [start_year, start_year + 1, start_year + 2]
        end_years   = [end_year - 2, end_year - 1, end_year]
    """
    start_year = int(start_year)
    end_year = int(end_year)
    if end_year - start_year < 2:
        raise ValueError(
            f"Tree in Grassland requires at least 3 years (end_year - start_year >= 2); "
            f"got start_year={start_year}, end_year={end_year}."
        )
    start_years = [start_year, start_year + 1, start_year + 2]
    end_years = [end_year - 2, end_year - 1, end_year]
    unique_years = sorted(set(start_years) | set(end_years))
    return start_years, end_years, unique_years


@lru_cache(maxsize=8)
def _ellipsoid_params(crs_wkt: str) -> tuple[float, float]:
    """``(semi_major_m, eccentricity)`` of the CRS's datum ellipsoid (WGS84 for EPSG:4326)."""
    ellipsoid = ProjCRS.from_wkt(crs_wkt).ellipsoid
    a = float(ellipsoid.semi_major_metre)
    b = float(ellipsoid.semi_minor_metre)
    return a, math.sqrt(max(0.0, 1.0 - (b * b) / (a * a)))


def pixel_spacing_meters(
    transform,
    crs,
    center_lat: float | None = None,
) -> tuple[float, float]:
    """Return pixel spacing ``(m_per_px_y, m_per_px_x)`` in metres.

    For geographic CRSs (e.g., EPSG:4326), computes exact meridional
    (``M(phi)``) and parallel (``N(phi) * cos(phi)``) metres per pixel on the
    CRS's datum ellipsoid at ``center_lat`` (matching GeographicLib geodesic
    distances to sub-millimetre precision).
    """
    if crs is None:
        raise ValueError("Raster CRS is missing; cannot determine pixel spacing.")

    if getattr(crs, "is_geographic", False):
        if center_lat is None:
            raise ValueError("center_lat is required for a geographic CRS.")
        a, e = _ellipsoid_params(crs.to_wkt())
        e2 = e * e
        lat_rad = math.radians(float(center_lat))
        sin_lat = math.sin(lat_rad)
        cos_lat = max(math.cos(lat_rad), 1e-6)
        w = math.sqrt(max(1e-12, 1.0 - e2 * sin_lat * sin_lat))
        meridional_m_per_deg = (math.pi / 180.0) * a * (1.0 - e2) / (w * w * w)
        parallel_m_per_deg = (math.pi / 180.0) * a * cos_lat / w
        return (
            abs(float(transform.e)) * meridional_m_per_deg,
            abs(float(transform.a)) * parallel_m_per_deg,
        )

    return abs(float(transform.e)), abs(float(transform.a))


def kernel_radii_pixels(
    m_per_px_y: float,
    m_per_px_x: float,
    radius_m: float = RADIUS_M,
) -> tuple[int, int]:
    """Half-width in pixels ``(ry, rx)`` of a circle of ``radius_m`` metres."""
    if m_per_px_y <= 0 or m_per_px_x <= 0:
        raise ValueError(
            f"Pixel spacing must be positive; got ({m_per_px_y}, {m_per_px_x})."
        )
    ry = int(math.floor(radius_m / m_per_px_y + 1e-9))
    rx = int(math.floor(radius_m / m_per_px_x + 1e-9))
    return ry, rx


def required_halo_pixels(
    m_per_px_y: float,
    m_per_px_x: float,
    radius_m: float = RADIUS_M,
) -> tuple[int, int]:
    """Exact halo ``(halo_y, halo_x)`` needed for seam-free tiled computation.

    Two sequential ``radius_m`` neighbourhood passes run per year
    (``shrub_frac`` then ``focal_max`` of ``tree_in_shrub``), so a core pixel
    can depend on LULC pixels up to ``2 * radius_m`` away.
    """
    ry, rx = kernel_radii_pixels(m_per_px_y, m_per_px_x, radius_m=radius_m)
    return 2 * ry + 2, 2 * rx + 2


def build_circular_kernel(
    m_per_px_y: float,
    m_per_px_x: float,
    radius_m: float = RADIUS_M,
) -> np.ndarray:
    """Binary 2D circular disk kernel of radius ``radius_m`` metres."""
    ry, rx = kernel_radii_pixels(m_per_px_y, m_per_px_x, radius_m=radius_m)
    dy = np.arange(-ry, ry + 1, dtype=np.float64)[:, None] * m_per_px_y
    dx = np.arange(-rx, rx + 1, dtype=np.float64)[None, :] * m_per_px_x
    dist_sq = dy * dy + dx * dx
    return (dist_sq <= (radius_m * radius_m + 1e-9)).astype(np.uint8)


def _convolve_binary_counts(mask: np.ndarray, kernel: np.ndarray) -> np.ndarray:
    """Exact integer neighbour counts of boolean ``mask`` under binary ``kernel``."""
    conv_f = oaconvolve(
        mask.astype(np.float32, copy=False),
        kernel.astype(np.float32, copy=False),
        mode="same",
    )
    return np.rint(conv_f).astype(np.int32, copy=False)


def compute_tree_context(
    lulc: np.ndarray,
    m_per_px_y: float,
    m_per_px_x: float,
    radius_m: float = RADIUS_M,
    threshold: float = THRESHOLD,
) -> np.ndarray:
    """Classify each pixel into tree-shrub spatial context under uniform spacing.

    Values:
        0 = neither tree-in-shrub nor associated shrub
        1 = tree/plantation pixel embedded in shrubland (shrub fraction > threshold)
        2 = shrub pixel within ``radius_m`` of a class-1 tree pixel
    """
    lulc = np.asarray(lulc)
    tree_mask = (lulc == TREE_CLASS) | (lulc == PLANTATION_CLASS)
    shrub_mask = lulc == SHRUB_CLASS

    context = np.zeros(lulc.shape, dtype=np.uint8)
    if not (np.any(tree_mask) and np.any(shrub_mask)):
        return context

    kernel = build_circular_kernel(m_per_px_y, m_per_px_x, radius_m=radius_m)
    kernel_sum = int(kernel.sum())
    if kernel_sum <= 0:
        return context

    shrub_count = _convolve_binary_counts(shrub_mask, kernel)
    tree_in_shrub = tree_mask & (shrub_count > (threshold * kernel_sum + 1e-12))
    if not np.any(tree_in_shrub):
        return context

    context[tree_in_shrub] = 1

    near_tree = _convolve_binary_counts(tree_in_shrub, kernel) >= 1
    context[shrub_mask & near_tree] = 2
    return context


def _group_row_kernel_bands(
    row_lats: np.ndarray,
    abs_dy_deg: float,
    abs_dx_deg: float,
    crs,
    radius_m: float,
) -> list[tuple[int, int, np.ndarray]]:
    """Partition rows into contiguous bands sharing the exact same discrete kernel.

    Uses exact meridional and parallel curvature on the CRS's datum ellipsoid
    at each row's global latitude ``lat(r)``. Because each row's kernel depends
    solely on its global latitude, context classification is 100% invariant to
    ``tile_size`` and tile alignment across steep latitude gradients.
    """
    a, e = _ellipsoid_params(crs.to_wkt())
    e2 = e * e
    lat_rad = np.deg2rad(row_lats)
    sin_lat = np.sin(lat_rad)
    cos_lat = np.maximum(np.cos(lat_rad), 1e-6)
    w = np.sqrt(np.maximum(1e-12, 1.0 - e2 * sin_lat * sin_lat))

    deg_to_rad = math.pi / 180.0
    m_per_px_y = abs_dy_deg * deg_to_rad * a * (1.0 - e2) / (w * w * w)
    m_per_px_x = abs_dx_deg * deg_to_rad * a * cos_lat / w

    max_ry = int(math.floor(radius_m / float(m_per_px_y.min()) + 1e-9))
    dy_steps = np.arange(0, max_ry + 1, dtype=np.float64)[None, :]
    dy_m = m_per_px_y[:, None] * dy_steps
    r_sq = radius_m * radius_m + 1e-9
    inside_y = (dy_m * dy_m) <= r_sq
    rem_m = np.sqrt(np.maximum(0.0, r_sq - dy_m * dy_m))

    # Each row's discrete symmetric kernel is uniquely encoded by max integer dx
    # at each |dy| = 0..max_ry (-1 marks |dy| outside that row's ry).
    max_dx_per_dy = np.where(
        inside_y,
        np.floor(rem_m / m_per_px_x[:, None]).astype(np.int32),
        -1,
    )
    change_points = np.flatnonzero(
        np.any(max_dx_per_dy[1:] != max_dx_per_dy[:-1], axis=1)
    ) + 1
    starts = [0, *change_points.tolist()]
    stops = [*change_points.tolist(), len(row_lats)]

    bands: list[tuple[int, int, np.ndarray]] = []
    for r0, r1 in zip(starts, stops):
        # Construct the symmetric binary disk directly from max_dx_per_dy[r0]
        # so band-boundary detection and kernel construction cannot disagree by 1 ULP.
        row_max_dx = max_dx_per_dy[r0]
        valid_dy = np.flatnonzero(row_max_dx >= 0)
        if len(valid_dy) == 0:
            kernel = np.zeros((1, 1), dtype=np.uint8)
        else:
            ry = int(valid_dy[-1])
            rx = int(row_max_dx[: ry + 1].max())
            dy_abs = np.abs(np.arange(-ry, ry + 1, dtype=np.int32))
            dx_abs = np.abs(np.arange(-rx, rx + 1, dtype=np.int32))
            kernel = (dx_abs[None, :] <= row_max_dx[dy_abs][:, None]).astype(np.uint8)
        bands.append((r0, r1, kernel))
    return bands


def compute_padded_tree_context(
    padded_lulc: np.ndarray,
    pad_transform,
    crs,
    core_slices: tuple[slice, slice],
    radius_m: float = RADIUS_M,
    threshold: float = THRESHOLD,
) -> np.ndarray:
    """Compute core-tile tree context (values 0/1/2), 100% invariant to ``tile_size``.

    For projected CRSs, pixel spacing is uniform and a single pass runs over
    ``padded_lulc``. For geographic CRSs, rows are grouped into exact
    datum-ellipsoid row-latitude kernel bands (typically 1 band per tile, at
    most 2–3 across a kernel transition latitude).
    """
    row_slice, col_slice = core_slices
    core_h = row_slice.stop - row_slice.start
    core_w = col_slice.stop - col_slice.start

    if not getattr(crs, "is_geographic", False):
        m_y, m_x = pixel_spacing_meters(pad_transform, crs)
        full_ctx = compute_tree_context(
            padded_lulc,
            m_per_px_y=m_y,
            m_per_px_x=m_x,
            radius_m=radius_m,
            threshold=threshold,
        )
        return full_ctx[row_slice, col_slice]

    padded_lulc = np.asarray(padded_lulc)
    tree_mask = (padded_lulc == TREE_CLASS) | (padded_lulc == PLANTATION_CLASS)
    shrub_mask = padded_lulc == SHRUB_CLASS
    if not (np.any(tree_mask) and np.any(shrub_mask)):
        return np.zeros((core_h, core_w), dtype=np.uint8)

    pad_h = padded_lulc.shape[0]
    row_lats = float(pad_transform.f) + (
        np.arange(pad_h, dtype=np.float64) + 0.5
    ) * float(pad_transform.e)
    bands = _group_row_kernel_bands(
        row_lats=row_lats,
        abs_dy_deg=abs(float(pad_transform.e)),
        abs_dx_deg=abs(float(pad_transform.a)),
        crs=crs,
        radius_m=radius_m,
    )

    # Fast path (~90% of tiles): single discrete kernel across the entire padded tile.
    if len(bands) == 1:
        _, _, kernel = bands[0]
        kernel_sum = int(kernel.sum())
        if kernel_sum <= 0:
            return np.zeros((core_h, core_w), dtype=np.uint8)
        shrub_count = _convolve_binary_counts(shrub_mask, kernel)
        tree_in_shrub = tree_mask & (shrub_count > (threshold * kernel_sum + 1e-12))
        if not np.any(tree_in_shrub):
            return np.zeros((core_h, core_w), dtype=np.uint8)
        near_tree = _convolve_binary_counts(tree_in_shrub, kernel) >= 1
        ctx = np.zeros(padded_lulc.shape, dtype=np.uint8)
        ctx[tree_in_shrub] = 1
        ctx[shrub_mask & near_tree] = 2
        return ctx[row_slice, col_slice]

    # Multi-band path: evaluate Step 1 (tree_in_shrub) and Step 2 (near_tree)
    # on each row band with its exact datum-ellipsoid row-latitude kernel.
    tree_in_shrub = np.zeros(padded_lulc.shape, dtype=bool)
    for r0, r1, kernel in bands:
        kernel_sum = int(kernel.sum())
        if kernel_sum <= 0 or not np.any(tree_mask[r0:r1]):
            continue
        band_ry = kernel.shape[0] // 2
        sr0 = max(0, r0 - band_ry)
        sr1 = min(pad_h, r1 + band_ry)
        sub_counts = _convolve_binary_counts(shrub_mask[sr0:sr1], kernel)
        band_counts = sub_counts[r0 - sr0 : r1 - sr0]
        tree_in_shrub[r0:r1] = tree_mask[r0:r1] & (
            band_counts > (threshold * kernel_sum + 1e-12)
        )

    if not np.any(tree_in_shrub):
        return np.zeros((core_h, core_w), dtype=np.uint8)

    ctx = np.zeros(padded_lulc.shape, dtype=np.uint8)
    ctx[tree_in_shrub] = 1
    core_r0, core_r1 = row_slice.start, row_slice.stop
    for r0, r1, kernel in bands:
        br0 = max(r0, core_r0)
        br1 = min(r1, core_r1)
        if br0 >= br1 or not np.any(shrub_mask[br0:br1]):
            continue
        band_ry = kernel.shape[0] // 2
        sr0 = max(0, br0 - band_ry)
        sr1 = min(pad_h, br1 + band_ry)
        if not np.any(tree_in_shrub[sr0:sr1]):
            continue
        sub_near = _convolve_binary_counts(tree_in_shrub[sr0:sr1], kernel) >= 1
        band_near = sub_near[br0 - sr0 : br1 - sr0]
        ctx[br0:br1][shrub_mask[br0:br1] & band_near] = 2

    return ctx[row_slice, col_slice]


def mode_three(a: np.ndarray, b: np.ndarray, c: np.ndarray) -> np.ndarray:
    """Pixel-wise mode of three uint8 arrays with smallest-value tie-breaking.

    When 2 or 3 years agree, returns the majority value; when all 3 years carry
    distinct values, returns ``min(a, b, c)``.
    """
    a = np.asarray(a, dtype=np.uint8)
    b = np.asarray(b, dtype=np.uint8)
    c = np.asarray(c, dtype=np.uint8)

    out = np.minimum(np.minimum(a, b), c)
    out = np.where(b == c, b, out)
    out = np.where((a == b) | (a == c), a, out)
    return out


def compute_tile_context_and_lulc(
    lulc_by_year: Mapping[int, np.ndarray],
    start_years: Sequence[int],
    end_years: Sequence[int],
    pad_transform,
    crs,
    core_slices: tuple[slice, slice],
    radius_m: float = RADIUS_M,
    threshold: float = THRESHOLD,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """Compute core-tile ``(lulc_start, lulc_end, context_start, context_end)``.

    Each unique year in ``start_years | end_years`` has its spatial context
    computed only once on the padded tile before cropping to ``core_slices``.
    """
    row_slice, col_slice = core_slices
    unique_years = sorted(set(start_years) | set(end_years))

    context_core_by_year: dict[int, np.ndarray] = {}
    lulc_core_by_year: dict[int, np.ndarray] = {}
    for year in unique_years:
        padded_lulc = lulc_by_year[year]
        context_core_by_year[year] = compute_padded_tree_context(
            padded_lulc=padded_lulc,
            pad_transform=pad_transform,
            crs=crs,
            core_slices=core_slices,
            radius_m=radius_m,
            threshold=threshold,
        )
        lulc_core_by_year[year] = padded_lulc[row_slice, col_slice]

    lulc_start = mode_three(
        lulc_core_by_year[start_years[0]],
        lulc_core_by_year[start_years[1]],
        lulc_core_by_year[start_years[2]],
    )
    lulc_end = mode_three(
        lulc_core_by_year[end_years[0]],
        lulc_core_by_year[end_years[1]],
        lulc_core_by_year[end_years[2]],
    )
    context_start = mode_three(
        context_core_by_year[start_years[0]],
        context_core_by_year[start_years[1]],
        context_core_by_year[start_years[2]],
    )
    context_end = mode_three(
        context_core_by_year[end_years[0]],
        context_core_by_year[end_years[1]],
        context_core_by_year[end_years[2]],
    )
    return lulc_start, lulc_end, context_start, context_end


def _authalic_q(lat_deg: np.ndarray, e: float) -> np.ndarray:
    """Area function ``q(phi)``; ellipsoid zone area = a^2 (1 - e^2) / 2 * dLon * dq."""
    s = np.sin(np.deg2rad(lat_deg))
    if e < 1e-12:
        return 2.0 * s  # spherical datum
    es = e * s
    return s / (1.0 - es * es) + np.arctanh(es) / e


def compute_pixel_area_grid(transform, height: int, width: int, crs) -> np.ndarray:
    """Pixel area in m^2; exact areas on the datum ellipsoid for geographic CRSs.

    EPSG:4326 coordinates are defined on the WGS84 ellipsoid, so exact
    ellipsoidal zone areas give the true planimetric pixel area (matching
    GeographicLib geodesic areas to < 0.001 ppm).
    """
    if crs is None:
        raise ValueError("Raster CRS is missing; cannot compute pixel areas.")

    if getattr(crs, "is_geographic", False):
        a, e = _ellipsoid_params(crs.to_wkt())
        lon_width_radians = np.deg2rad(abs(transform.a))
        row_indices = np.arange(height, dtype=np.float64)
        lat_top = transform.f + (row_indices * transform.e)
        lat_bottom = lat_top + transform.e
        row_areas = (
            (a * a * (1.0 - e * e) / 2.0)
            * lon_width_radians
            * np.abs(_authalic_q(lat_top, e) - _authalic_q(lat_bottom, e))
        )
        return np.broadcast_to(row_areas[:, None], (height, width))

    pixel_area = abs(transform.a * transform.e)
    return np.full((height, width), pixel_area, dtype=np.float64)


def _is_valid_lulc(lulc: np.ndarray) -> np.ndarray:
    return (lulc >= BUILT_CLASS) & (lulc <= PLANTATION_CLASS)


def _is_crop(lulc: np.ndarray) -> np.ndarray:
    return (lulc == CROPS_CLASS) | (
        (lulc >= SINGLE_KHARIF_CLASS) & (lulc <= TRIPLE_CROPPING_CLASS)
    )


def _is_tree(lulc: np.ndarray) -> np.ndarray:
    return (lulc == TREE_CLASS) | (lulc == PLANTATION_CLASS)


def _safe_clip_rect(geom, xmin: float, ymin: float, xmax: float, ymax: float):
    """Fast rectangular clip with ``buffer(0)`` intersection fallback for degenerate rings."""
    try:
        return shapely.clip_by_rect(geom, xmin, ymin, xmax, ymax)
    except Exception:
        return geom.buffer(0).intersection(shapely.box(xmin, ymin, xmax, ymax))


def _exact_pixel_coverage(
    geom,
    out_shape: tuple[int, int],
    transform: Affine,
    rr_loc: np.ndarray,
    cc_loc: np.ndarray,
) -> np.ndarray:
    """Analytically exact covered fraction in ``[0, 1]`` at active pixels ``(rr_loc, cc_loc)``.

    Pixels at least one full pixel away from every exterior and interior (hole)
    ring of ``geom`` take ``1.0`` or ``0.0`` directly from a single 1x rasterize.
    Active pixels near the boundary are intersected analytically against each
    pixel rectangle (pre-clipped per 32-row strip for speed), eliminating
    sub-pixel quantization error while remaining 100% tile-seam invariant.
    """
    mh, mw = out_shape
    center = rasterize(
        [(geom, 1)],
        out_shape=(mh, mw),
        transform=transform,
        fill=0,
        dtype="uint8",
        all_touched=False,
    )
    cov = center[rr_loc, cc_loc].astype(np.float64)

    bnd = geom.boundary
    if bnd.is_empty:
        return cov

    bmask = (
        rasterize(
            [(bnd, 1)],
            out_shape=(mh, mw),
            transform=transform,
            fill=0,
            dtype="uint8",
            all_touched=True,
        )
        > 0
    )
    ring = bmask.copy()
    if mh > 1:
        ring[1:, :] |= bmask[:-1, :]
        ring[:-1, :] |= bmask[1:, :]
    ring2 = ring.copy()
    if mw > 1:
        ring2[:, 1:] |= ring[:, :-1]
        ring2[:, :-1] |= ring[:, 1:]

    on_ring = ring2[rr_loc, cc_loc]
    if not np.any(on_ring):
        return cov

    rb = rr_loc[on_ring]
    cb = cc_loc[on_ring]
    wx_min, wx_max = sorted((float(transform.c), float(transform.c + mw * transform.a)))
    px_area = abs(float(transform.a) * float(transform.e))
    inv_px = 1.0 / px_area
    ring_vals = np.zeros(len(rb), dtype=np.float64)

    for sr0 in range(0, mh, _EXACT_BOUNDARY_STRIP_ROWS):
        sr1 = min(mh, sr0 + _EXACT_BOUNDARY_STRIP_ROWS)
        sel = (rb >= sr0) & (rb < sr1)
        if not np.any(sel):
            continue
        sy_min, sy_max = sorted(
            (
                float(transform.f + sr0 * transform.e),
                float(transform.f + sr1 * transform.e),
            )
        )
        strip_geom = _safe_clip_rect(geom, wx_min, sy_min, wx_max, sy_max)
        if strip_geom.is_empty:
            continue

        r_s = rb[sel]
        c_s = cb[sel]
        x0 = transform.c + c_s * transform.a
        x1 = x0 + transform.a
        y0 = transform.f + r_s * transform.e
        y1 = y0 + transform.e
        xmin, xmax = np.minimum(x0, x1), np.maximum(x0, x1)
        ymin, ymax = np.minimum(y0, y1), np.maximum(y0, y1)

        boxes = shapely.box(xmin, ymin, xmax, ymax)
        shapely.prepare(strip_geom)
        inside_all = shapely.contains_properly(strip_geom, boxes)
        disjoint_all = shapely.disjoint(strip_geom, boxes)
        partial = ~(inside_all | disjoint_all)

        vals = np.zeros(len(r_s), dtype=np.float64)
        vals[inside_all] = 1.0
        for k in np.flatnonzero(partial):
            vals[k] = (
                _safe_clip_rect(
                    strip_geom,
                    float(xmin[k]),
                    float(ymin[k]),
                    float(xmax[k]),
                    float(ymax[k]),
                ).area
                * inv_px
            )
        ring_vals[sel] = np.clip(vals, 0.0, 1.0)

    cov[on_ring] = ring_vals
    return cov


def compute_mws_zonal_sums_for_tile(
    geometries: Sequence,
    core_transform: Affine,
    pixel_area_ha: np.ndarray,
    lulc_start: np.ndarray,
    lulc_end: np.ndarray,
    context_start: np.ndarray,
    context_end: np.ndarray,
) -> np.ndarray:
    """Accumulate all 13 metric areas (ha) independently for each MWS geometry.

    Each MWS is evaluated on its own active-cropped window with analytically
    exact boundary-pixel intersection areas, preventing overlapping MWS
    polygons from clobbering one another and keeping tile seams exact.
    """
    num_local = len(geometries)
    totals = np.zeros((num_local, len(METRIC_COLUMNS)), dtype=np.float64)
    if num_local == 0:
        return totals

    active_mask = (lulc_start == SHRUB_CLASS) | (context_start != 0)
    if not np.any(active_mask):
        return totals

    core_h, core_w = lulc_start.shape
    area_grid = np.broadcast_to(pixel_area_ha, (core_h, core_w))
    dx = float(core_transform.a)
    dy = float(core_transform.e)
    x0 = float(core_transform.c)
    y0 = float(core_transform.f)

    for idx, geom in enumerate(geometries):
        if geom is None or geom.is_empty:
            continue
        minx, miny, maxx, maxy = geom.bounds
        c0 = max(0, int(math.floor((minx - x0) / dx)))
        c1 = min(core_w, int(math.ceil((maxx - x0) / dx)))
        if dy < 0:
            r0 = max(0, int(math.floor((maxy - y0) / dy)))
            r1 = min(core_h, int(math.ceil((miny - y0) / dy)))
        else:
            r0 = max(0, int(math.floor((miny - y0) / dy)))
            r1 = min(core_h, int(math.ceil((maxy - y0) / dy)))
        if c0 >= c1 or r0 >= r1:
            continue

        local_active = active_mask[r0:r1, c0:c1]
        if not np.any(local_active):
            continue

        rr, cc = np.nonzero(local_active)
        ar0 = r0 + int(rr[0])
        ar1 = r0 + int(rr[-1]) + 1
        ac0 = c0 + int(cc.min())
        ac1 = c0 + int(cc.max()) + 1
        mh, mw = ar1 - ar0, ac1 - ac0

        sub_transform = window_transform(Window(ac0, ar0, mw, mh), core_transform)
        rr_loc = rr - (ar0 - r0)
        cc_loc = cc - (ac0 - c0)

        cov_vals = _exact_pixel_coverage(
            geom=geom,
            out_shape=(mh, mw),
            transform=sub_transform,
            rr_loc=rr_loc,
            cc_loc=cc_loc,
        )
        nz = cov_vals > 0.0
        if not np.any(nz):
            continue

        gr_idx = ar0 + rr_loc[nz]
        gc_idx = ac0 + cc_loc[nz]
        weights = cov_vals[nz] * area_grid[gr_idx, gc_idx]
        ls = lulc_start[gr_idx, gc_idx]
        le = lulc_end[gr_idx, gc_idx]
        cs = context_start[gr_idx, gc_idx]
        ce = context_end[gr_idx, gc_idx]

        row_out = totals[idx]
        shrubland = ls == SHRUB_CLASS
        if np.any(shrubland):
            row_out[0] = float(weights[shrubland].sum())
            iso = shrubland & (cs == 0)
            if np.any(iso):
                row_out[1] = float(weights[iso].sum())

        tree_in_shrub = cs == 1
        grassland = tree_in_shrub | (cs == 2)
        if np.any(grassland):
            row_out[2] = float(weights[grassland].sum())
        if not np.any(tree_in_shrub):
            continue

        row_out[3] = float(weights[tree_in_shrub].sum())
        # Require a valid observed end-period LULC class (1..13) so nodata/snow-masked
        # pixels (e.g. High Himalayas where lulc_end == 0) are not counted as tree loss.
        tree_loss = tree_in_shrub & (ce == 0) & _is_valid_lulc(le)
        if not np.any(tree_loss):
            continue

        loss_w = weights[tree_loss]
        loss_le = le[tree_loss]
        row_out[4] = float(loss_w.sum())
        row_out[5] = float(loss_w[loss_le == BARREN_CLASS].sum())
        row_out[6] = float(loss_w[loss_le == BUILT_CLASS].sum())
        row_out[7] = float(loss_w[loss_le == KHARIF_WATER_CLASS].sum())
        row_out[8] = float(loss_w[loss_le == KHARIF_RABI_WATER_CLASS].sum())
        row_out[9] = float(loss_w[loss_le == KHARIF_RABI_ZAID_WATER_CLASS].sum())
        row_out[10] = float(loss_w[_is_crop(loss_le)].sum())
        row_out[11] = float(loss_w[loss_le == SHRUB_CLASS].sum())
        row_out[12] = float(loss_w[_is_tree(loss_le)].sum())

    return totals


def build_validation_bands(
    lulc_end: np.ndarray,
    context_start: np.ndarray,
    context_end: np.ndarray,
) -> np.ndarray:
    """Build the 5-band uint8 validation raster stack.

    Bands:
        0: start_context (0, 1, 2)
        1: end_context   (0, 1, 2)
        2: end_lulc      (0..13)
        3: transition    (0 none, 1 barren, 2 built, 3 crops, 4 water, 5 shrub, 6 tree)
        4: tree_loss     (0 or 1)
    """
    tree_loss = (context_start == 1) & (context_end == 0) & _is_valid_lulc(lulc_end)
    transition = np.zeros(lulc_end.shape, dtype=np.uint8)
    if np.any(tree_loss):
        transition[tree_loss & (lulc_end == BARREN_CLASS)] = 1
        transition[tree_loss & (lulc_end == BUILT_CLASS)] = 2
        transition[tree_loss & _is_crop(lulc_end)] = 3
        transition[
            tree_loss
            & (
                (lulc_end == KHARIF_WATER_CLASS)
                | (lulc_end == KHARIF_RABI_WATER_CLASS)
                | (lulc_end == KHARIF_RABI_ZAID_WATER_CLASS)
            )
        ] = 4
        transition[tree_loss & (lulc_end == SHRUB_CLASS)] = 5
        transition[tree_loss & _is_tree(lulc_end)] = 6

    return np.stack(
        [
            context_start.astype(np.uint8, copy=False),
            context_end.astype(np.uint8, copy=False),
            lulc_end.astype(np.uint8, copy=False),
            transition,
            tree_loss.astype(np.uint8),
        ],
        axis=0,
    )
