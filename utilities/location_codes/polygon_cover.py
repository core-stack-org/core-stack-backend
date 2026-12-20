"""
Multi-resolution weighted polygon coverage for Open Location Codes and DIGIPIN.

Given any Polygon / MultiPolygon (MWS, Village, Tehsil, District, State, Basin,
Waterbody, ZOI, Plantation KML), computes:
- A strictly interior visual anchor point (centroid when covered, else pole of
  inaccessibility via shapely.ops.polylabel, else representative_point).
- Scale-matched natural coarse/fine resolutions from entity area in hectares.
- Fixed-resolution weighted grid cells (exact O(1) bbox index clamping,
  shapely.prepared fast containment, cos(lat) geodesic area weighting,
  deterministic ordering by weight desc, cell_fill desc, anchor priority, code).
- Adaptive multi-resolution quadtree coverage (best-first priority-queue
  refinement that preserves clean interior coarse cells while refining boundary
  cells within a bounded cell budget).
"""

from __future__ import annotations

import heapq
import math
from typing import Any

from .digipin import (
    DIGIPIN_GRID,
    MAX_LAT as DIGIPIN_MAX_LAT,
    MAX_LEVEL as DIGIPIN_MAX_LEVEL,
    MAX_LON as DIGIPIN_MAX_LON,
    MIN_LAT as DIGIPIN_MIN_LAT,
    MIN_LEVEL as DIGIPIN_MIN_LEVEL,
    MIN_LON as DIGIPIN_MIN_LON,
    common_enclosing_digipin,
    decode_digipin,
    encode_digipin,
    format_digipin_display,
    level_cell_size_deg,
)
from .olc import (
    ALPHABET as OLC_ALPHABET,
    GRID_COLUMNS as OLC_GRID_COLUMNS,
    GRID_ROWS as OLC_GRID_ROWS,
    LATITUDE_MAX as OLC_LAT_MAX,
    LONGITUDE_MAX as OLC_LON_MAX,
    PADDING_CHAR as OLC_PAD,
    PAIR_CODE_LENGTH as OLC_PAIR_CODE_LENGTH,
    SEPARATOR as OLC_SEP,
    SEPARATOR_POSITION as OLC_SEP_POS,
    cell_dimensions_deg as olc_cell_dimensions_deg,
    common_enclosing_olc,
    decode as decode_olc,
    encode as encode_olc,
)

_METERS_PER_DEG_LAT = 111_320.0
_SQM_PER_HA = 10_000.0
_OLC_STEP_SEQUENCE = (2, 4, 6, 8, 10, 11, 12)


def _import_shapely():
    from shapely.geometry import Point, Polygon, MultiPolygon, box, shape
    from shapely.ops import polylabel
    from shapely.prepared import prep

    return Point, Polygon, MultiPolygon, box, shape, polylabel, prep


def coerce_shapely_geometry(geom_or_geojson: Any):
    """Accept a Shapely geometry or GeoJSON dict (Feature or Geometry) and return a valid Shapely geometry."""
    _, _, _, _, shape, _, _ = _import_shapely()
    if geom_or_geojson is None:
        return None
    if isinstance(geom_or_geojson, dict):
        if geom_or_geojson.get("type") == "Feature":
            geom_or_geojson = geom_or_geojson.get("geometry")
        if not geom_or_geojson:
            return None
        geom = shape(geom_or_geojson)
    else:
        geom = geom_or_geojson

    if geom is None or geom.is_empty:
        return None
    if not geom.is_valid:
        try:
            geom = geom.buffer(0)
        except Exception:
            pass
    return geom if not geom.is_empty else None


def _cos_lat_scale_ha_per_deg2(ref_lat: float) -> float:
    """Approximate hectares per square degree around ``ref_lat``."""
    cos_lat = max(math.cos(math.radians(abs(float(ref_lat)))), 1e-6)
    sqm_per_deg2 = (_METERS_PER_DEG_LAT * _METERS_PER_DEG_LAT) * cos_lat
    return sqm_per_deg2 / _SQM_PER_HA


def approx_polygon_area_ha(geom) -> float:
    """Compute approximate equal-area hectares for a WGS84 Shapely polygon."""
    if geom is None or geom.is_empty:
        return 0.0
    minx, miny, maxx, maxy = geom.bounds
    mid_lat = (miny + maxy) * 0.5
    return max(0.0, float(geom.area) * _cos_lat_scale_ha_per_deg2(mid_lat))


def interior_anchor_point(geom) -> tuple[float, float, str]:
    """
    Return a strictly interior (latitude, longitude, method) anchor for ``geom``.

    Uses geometric centroid when the polygon covers its own centroid; otherwise
    computes the pole of inaccessibility (visual center) on the largest polygon
    component via ``shapely.ops.polylabel``, falling back to ``representative_point``.
    """
    _, Polygon, MultiPolygon, _, _, polylabel, _ = _import_shapely()

    if geom.geom_type == "Point":
        return float(geom.y), float(geom.x), "point"

    centroid = geom.centroid
    try:
        if geom.covers(centroid):
            return float(centroid.y), float(centroid.x), "centroid"
    except Exception:
        pass

    target_poly = None
    if isinstance(geom, Polygon):
        target_poly = geom
    elif isinstance(geom, MultiPolygon) and len(geom.geoms) > 0:
        target_poly = max(geom.geoms, key=lambda p: p.area)

    if target_poly is not None and target_poly.area > 0:
        minx, miny, maxx, maxy = target_poly.bounds
        tol = max(min(maxx - minx, maxy - miny) * 0.01, 1e-5)
        try:
            pole = polylabel(target_poly, tolerance=tol)
            if target_poly.covers(pole):
                return float(pole.y), float(pole.x), "polylabel"
        except Exception:
            pass

    rep = geom.representative_point()
    return float(rep.y), float(rep.x), "representative_point"


def natural_resolutions_for_area_ha(area_ha: float) -> dict[str, int]:
    """Select scale-appropriate coarse and fine OLC & DIGIPIN resolutions for an area in ha."""
    area = max(0.0, float(area_ha))
    if area < 0.1:
        return {"olc_coarse": 10, "olc_fine": 11, "digipin_coarse": 9, "digipin_fine": 10}
    if area < 15.0:
        return {"olc_coarse": 8, "olc_fine": 10, "digipin_coarse": 7, "digipin_fine": 8}
    if area < 400.0:
        return {"olc_coarse": 6, "olc_fine": 8, "digipin_coarse": 6, "digipin_fine": 7}
    if area < 3_000.0:
        return {"olc_coarse": 6, "olc_fine": 8, "digipin_coarse": 5, "digipin_fine": 6}
    if area < 200_000.0:
        return {"olc_coarse": 4, "olc_fine": 6, "digipin_coarse": 4, "digipin_fine": 5}
    if area < 2_000_000.0:
        return {"olc_coarse": 4, "olc_fine": 6, "digipin_coarse": 3, "digipin_fine": 4}
    return {"olc_coarse": 2, "olc_fine": 4, "digipin_coarse": 2, "digipin_fine": 3}


def enclosing_codes_for_geometry(geom) -> dict[str, str | None]:
    """Return instant O(1) enclosing single-cell OLC and DIGIPIN prefixes for ``geom``."""
    minx, miny, maxx, maxy = geom.bounds
    enc_olc = common_enclosing_olc(miny, minx, maxy, maxx)
    enc_dp = common_enclosing_digipin(miny, minx, maxy, maxx)
    return {
        "olc": enc_olc,
        "digipin": enc_dp,
        "digipin_display": format_digipin_display(enc_dp) if enc_dp else None,
    }


def _iter_digipin_bbox_cells(
    min_lon: float,
    min_lat: float,
    max_lon: float,
    max_lat: float,
    level: int,
    *,
    hard_cap: int = 4096,
):
    """Yield (code, south, west, north, east) for DIGIPIN cells overlapping the bbox at ``level``."""
    clip_min_lat = max(min_lat, DIGIPIN_MIN_LAT)
    clip_max_lat = min(max_lat, DIGIPIN_MAX_LAT)
    clip_min_lon = max(min_lon, DIGIPIN_MIN_LON)
    clip_max_lon = min(max_lon, DIGIPIN_MAX_LON)
    if clip_min_lat >= clip_max_lat or clip_min_lon >= clip_max_lon:
        return

    step = level_cell_size_deg(level)
    n_grid = 4**level

    lat_idx_min = max(0, min(n_grid - 1, math.floor((clip_min_lat - DIGIPIN_MIN_LAT) / step)))
    lat_idx_max = max(0, min(n_grid - 1, math.floor((clip_max_lat - DIGIPIN_MIN_LAT - 1e-12) / step)))
    lon_idx_min = max(0, min(n_grid - 1, math.floor((clip_min_lon - DIGIPIN_MIN_LON) / step)))
    lon_idx_max = max(0, min(n_grid - 1, math.floor((clip_max_lon - DIGIPIN_MIN_LON - 1e-12) / step)))

    total_grid = (lat_idx_max - lat_idx_min + 1) * (lon_idx_max - lon_idx_min + 1)
    if total_grid > hard_cap:
        raise ValueError(
            f"Requested DIGIPIN level {level} intersects {total_grid} bbox cells "
            f"(exceeds cap {hard_cap}); use a coarser level or adaptive cover."
        )

    for li in range(lat_idx_min, lat_idx_max + 1):
        south = DIGIPIN_MIN_LAT + li * step
        north = south + step
        mid_lat = (south + north) * 0.5
        for lj in range(lon_idx_min, lon_idx_max + 1):
            west = DIGIPIN_MIN_LON + lj * step
            east = west + step
            mid_lon = (west + east) * 0.5
            code = encode_digipin(mid_lat, mid_lon, level=level, strict=False)
            if code:
                yield code, south, west, north, east


def _iter_olc_bbox_cells(
    min_lon: float,
    min_lat: float,
    max_lon: float,
    max_lat: float,
    code_length: int,
    *,
    hard_cap: int = 4096,
):
    """Yield (code, south, west, north, east) for OLC cells overlapping the bbox at ``code_length``."""
    lat_step, lon_step = olc_cell_dimensions_deg(code_length)
    clip_min_lat = max(min_lat, -OLC_LAT_MAX)
    clip_max_lat = min(max_lat, OLC_LAT_MAX)
    clip_min_lon = max(min_lon, -OLC_LON_MAX)
    clip_max_lon = min(max_lon, OLC_LON_MAX)
    if clip_min_lat >= clip_max_lat or clip_min_lon >= clip_max_lon:
        return

    n_lat = int(round(180.0 / lat_step))
    n_lon = int(round(360.0 / lon_step))

    lat_idx_min = max(0, min(n_lat - 1, math.floor((clip_min_lat + OLC_LAT_MAX) / lat_step)))
    lat_idx_max = max(0, min(n_lat - 1, math.floor((clip_max_lat + OLC_LAT_MAX - 1e-12) / lat_step)))
    lon_idx_min = max(0, min(n_lon - 1, math.floor((clip_min_lon + OLC_LON_MAX) / lon_step)))
    lon_idx_max = max(0, min(n_lon - 1, math.floor((clip_max_lon + OLC_LON_MAX - 1e-12) / lon_step)))

    total_grid = (lat_idx_max - lat_idx_min + 1) * (lon_idx_max - lon_idx_min + 1)
    if total_grid > hard_cap:
        raise ValueError(
            f"Requested OLC resolution {code_length} intersects {total_grid} bbox cells "
            f"(exceeds cap {hard_cap}); use a coarser resolution or adaptive cover."
        )

    for li in range(lat_idx_min, lat_idx_max + 1):
        south = -OLC_LAT_MAX + li * lat_step
        north = min(OLC_LAT_MAX, south + lat_step)
        mid_lat = (south + north) * 0.5
        for lj in range(lon_idx_min, lon_idx_max + 1):
            west = -OLC_LON_MAX + lj * lon_step
            east = min(OLC_LON_MAX, west + lon_step)
            mid_lon = (west + east) * 0.5
            code = encode_olc(mid_lat, mid_lon, code_length=code_length)
            yield code, south, west, north, east


def _digipin_children_in_bbox(
    prefix: str,
    south: float,
    west: float,
    north: float,
    east: float,
    poly_bounds: tuple[float, float, float, float],
):
    """Yield only the 4x4 DIGIPIN child cells of ``prefix`` whose bounds overlap ``poly_bounds``."""
    p_minx, p_miny, p_maxx, p_maxy = poly_bounds
    lat_div = (north - south) / 4.0
    lon_div = (east - west) / 4.0

    r_from_south_min = max(0, math.floor((p_miny - south) / lat_div))
    r_from_south_max = min(3, math.floor((p_maxy - south - 1e-12) / lat_div))
    c_min = max(0, math.floor((p_minx - west) / lon_div))
    c_max = min(3, math.floor((p_maxx - west - 1e-12) / lon_div))

    for rs in range(r_from_south_min, r_from_south_max + 1):
        grid_row = 3 - rs
        c_south = south + rs * lat_div
        c_north = c_south + lat_div
        for col in range(c_min, c_max + 1):
            c_west = west + col * lon_div
            c_east = c_west + lon_div
            yield prefix + DIGIPIN_GRID[grid_row][col], c_south, c_west, c_north, c_east


def _olc_next_resolution(res: int) -> int | None:
    for nxt in _OLC_STEP_SEQUENCE:
        if nxt > res:
            return nxt
    return None


def _olc_children_in_bbox(
    code: str,
    res: int,
    south: float,
    west: float,
    north: float,
    east: float,
    poly_bounds: tuple[float, float, float, float],
):
    """Yield only OLC child cells at the next valid resolution whose bounds overlap ``poly_bounds``."""
    nxt_res = _olc_next_resolution(res)
    if nxt_res is None:
        return
    p_minx, p_miny, p_maxx, p_maxy = poly_bounds

    if nxt_res <= OLC_PAIR_CODE_LENGTH:
        # 20 x 20 pair subdivision
        rows, cols = 20, 20
        lat_div = (north - south) / rows
        lon_div = (east - west) / cols
        r_min = max(0, math.floor((p_miny - south) / lat_div))
        r_max = min(rows - 1, math.floor((p_maxy - south - 1e-12) / lat_div))
        c_min = max(0, math.floor((p_minx - west) / lon_div))
        c_max = min(cols - 1, math.floor((p_maxx - west - 1e-12) / lon_div))

        stripped = code.replace(OLC_SEP, "").replace(OLC_PAD, "")
        for r in range(r_min, r_max + 1):
            c_south = south + r * lat_div
            c_north = c_south + lat_div
            lat_ch = OLC_ALPHABET[r]
            for c in range(c_min, c_max + 1):
                c_west = west + c * lon_div
                c_east = c_west + lon_div
                lon_ch = OLC_ALPHABET[c]
                raw = stripped + lat_ch + lon_ch
                if nxt_res < OLC_SEP_POS:
                    child_code = raw + (OLC_PAD * (OLC_SEP_POS - nxt_res)) + OLC_SEP
                elif nxt_res == OLC_SEP_POS:
                    child_code = raw + OLC_SEP
                else:
                    child_code = raw[:OLC_SEP_POS] + OLC_SEP + raw[OLC_SEP_POS:]
                yield child_code, nxt_res, c_south, c_west, c_north, c_east
    else:
        # 5 x 4 sub-grid refinement beyond length 10
        lat_div = (north - south) / OLC_GRID_ROWS
        lon_div = (east - west) / OLC_GRID_COLUMNS
        r_min = max(0, math.floor((p_miny - south) / lat_div))
        r_max = min(OLC_GRID_ROWS - 1, math.floor((p_maxy - south - 1e-12) / lat_div))
        c_min = max(0, math.floor((p_minx - west) / lon_div))
        c_max = min(OLC_GRID_COLUMNS - 1, math.floor((p_maxx - west - 1e-12) / lon_div))

        for r in range(r_min, r_max + 1):
            c_south = south + r * lat_div
            c_north = c_south + lat_div
            for c in range(c_min, c_max + 1):
                c_west = west + c * lon_div
                c_east = c_west + lon_div
                ch = OLC_ALPHABET[r * OLC_GRID_COLUMNS + c]
                yield code + ch, nxt_res, c_south, c_west, c_north, c_east


def _score_cell_records(
    raw_cells: list[dict],
    total_poly_area_ha: float,
    anchor_lat: float,
    anchor_lon: float,
    max_cells: int,
) -> tuple[list[dict], int, float]:
    """Compute weights, deterministic sort order, cumulative weights, and truncate cleanly."""
    total_count = len(raw_cells)
    if total_count == 0:
        return [], 0, 0.0

    # Normalize weights against exact sum of cell intersection areas when positive
    # so partition-of-unity holds tightly even near the DIGIPIN outer box.
    total_inter_ha = sum(c["_inter_ha"] for c in raw_cells)
    denom = total_poly_area_ha if total_poly_area_ha > 0 else total_inter_ha
    if denom <= 0:
        denom = 1.0

    scored = []
    for c in raw_cells:
        weight = min(1.0, c["_inter_ha"] / denom)
        cell_fill = min(1.0, c["_inter_ha"] / c["_cell_ha"]) if c["_cell_ha"] > 0 else 0.0
        dlat = c["_mid_lat"] - anchor_lat
        dlon = c["_mid_lon"] - anchor_lon
        dist_sq = (dlat * dlat) + (dlon * dlon)
        scored.append(
            (
                -weight,
                -cell_fill,
                -int(c["contains_anchor"]),
                dist_sq,
                c["code"],
                {
                    "code": c["code"],
                    **(
                        {"display": c["display"]}
                        if "display" in c and c["display"] is not None
                        else {}
                    ),
                    "resolution": c["resolution"],
                    "weight": round(weight, 6),
                    "cell_fill": round(cell_fill, 6),
                    "intersection_area_ha": round(c["_inter_ha"], 4),
                    "contains_anchor": c["contains_anchor"],
                    "center": {
                        "latitude": round(c["_mid_lat"], 6),
                        "longitude": round(c["_mid_lon"], 6),
                    },
                    "bbox": [
                        round(c["_west"], 8),
                        round(c["_south"], 8),
                        round(c["_east"], 8),
                        round(c["_north"], 8),
                    ],
                },
                weight,
            )
        )

    scored.sort(key=lambda item: item[:5])
    selected = scored[: max(1, int(max_cells))]

    out: list[dict] = []
    cum = 0.0
    for item in selected:
        entry = item[5]
        cum = min(1.0, cum + item[6])
        entry["cumulative_weight"] = round(cum, 6)
        out.append(entry)

    return out, total_count, round(min(1.0, cum), 6)


def cover_polygon_fixed(
    geom,
    *,
    scheme: str,
    resolution: int,
    anchor_lat: float | None = None,
    anchor_lon: float | None = None,
    max_cells: int = 128,
    hard_cap: int = 4096,
) -> dict:
    """
    Cover a polygon at one fixed OLC length or DIGIPIN level, returning
    area-weighted, deterministically ordered cells.
    """
    Point, _, _, box, _, _, prep = _import_shapely()
    scheme_l = str(scheme).strip().lower()
    if scheme_l not in ("olc", "digipin"):
        raise ValueError("scheme must be 'olc' or 'digipin'.")

    geom = coerce_shapely_geometry(geom)
    if geom is None:
        return {
            "scheme": scheme_l,
            "resolution": int(resolution),
            "total_intersecting_cells": 0,
            "returned_cells": 0,
            "covered_weight": 0.0,
            "cells": [],
        }

    if anchor_lat is None or anchor_lon is None:
        anchor_lat, anchor_lon, _ = interior_anchor_point(geom)
    anchor_pt = Point(anchor_lon, anchor_lat)

    minx, miny, maxx, maxy = geom.bounds
    mid_lat_poly = (miny + maxy) * 0.5
    ha_scale = _cos_lat_scale_ha_per_deg2(mid_lat_poly)
    total_poly_area_ha = float(geom.area) * ha_scale
    prep_geom = prep(geom)

    if scheme_l == "digipin":
        cell_iter = _iter_digipin_bbox_cells(
            minx, miny, maxx, maxy, int(resolution), hard_cap=hard_cap
        )
    else:
        cell_iter = _iter_olc_bbox_cells(
            minx, miny, maxx, maxy, int(resolution), hard_cap=hard_cap
        )

    raw_cells: list[dict] = []
    for code, south, west, north, east in cell_iter:
        cell_poly = box(west, south, east, north)
        if not prep_geom.intersects(cell_poly):
            continue
        cell_mid_lat = (south + north) * 0.5
        cell_mid_lon = (west + east) * 0.5
        cell_ha_scale = _cos_lat_scale_ha_per_deg2(cell_mid_lat)
        cell_area_ha = float(cell_poly.area) * cell_ha_scale

        if prep_geom.contains(cell_poly):
            inter_ha = cell_area_ha
        else:
            inter = geom.intersection(cell_poly)
            if inter.is_empty:
                continue
            inter_ha = float(inter.area) * cell_ha_scale
            if inter_ha <= 0.0:
                continue

        contains_anchor = bool(
            (south <= anchor_pt.y <= north) and (west <= anchor_pt.x <= east)
        )
        raw_cells.append(
            {
                "code": code,
                "display": format_digipin_display(code) if scheme_l == "digipin" else None,
                "resolution": int(resolution),
                "contains_anchor": contains_anchor,
                "_inter_ha": inter_ha,
                "_cell_ha": cell_area_ha,
                "_south": south,
                "_west": west,
                "_north": north,
                "_east": east,
                "_mid_lat": cell_mid_lat,
                "_mid_lon": cell_mid_lon,
            }
        )

    cells, total_count, covered_weight = _score_cell_records(
        raw_cells, total_poly_area_ha, anchor_lat, anchor_lon, max_cells
    )
    return {
        "scheme": scheme_l,
        "resolution": int(resolution),
        "total_intersecting_cells": total_count,
        "returned_cells": len(cells),
        "covered_weight": covered_weight,
        "cells": cells,
    }


def cover_polygon_adaptive(
    geom,
    *,
    scheme: str,
    min_res: int | None = None,
    max_res: int | None = None,
    anchor_lat: float | None = None,
    anchor_lon: float | None = None,
    max_cells: int = 64,
) -> dict:
    """
    Best-first multi-resolution quadtree polygon cover.

    Locks strictly interior coarse cells without subdividing and refines the
    highest-error boundary cells first within ``max_cells`` budget.
    """
    Point, _, _, box, _, _, prep = _import_shapely()
    scheme_l = str(scheme).strip().lower()
    if scheme_l not in ("olc", "digipin"):
        raise ValueError("scheme must be 'olc' or 'digipin'.")

    geom = coerce_shapely_geometry(geom)
    if geom is None:
        return {
            "scheme": scheme_l,
            "mode": "adaptive",
            "min_resolution": min_res,
            "max_resolution": max_res,
            "total_intersecting_cells": 0,
            "returned_cells": 0,
            "covered_weight": 0.0,
            "cells": [],
        }

    area_ha = approx_polygon_area_ha(geom)
    nat = natural_resolutions_for_area_ha(area_ha)
    if scheme_l == "digipin":
        start_res = max(DIGIPIN_MIN_LEVEL, min(DIGIPIN_MAX_LEVEL, int(min_res or nat["digipin_coarse"])))
        end_res = max(start_res, min(DIGIPIN_MAX_LEVEL, int(max_res or min(DIGIPIN_MAX_LEVEL, start_res + 2))))
    else:
        start_res = int(min_res or nat["olc_coarse"])
        default_end = nat["olc_fine"]
        end_res = int(max_res or max(start_res, default_end))
        if end_res < start_res:
            end_res = start_res

    if anchor_lat is None or anchor_lon is None:
        anchor_lat, anchor_lon, _ = interior_anchor_point(geom)
    anchor_pt = Point(anchor_lon, anchor_lat)

    poly_bounds = geom.bounds
    minx, miny, maxx, maxy = poly_bounds
    mid_lat_poly = (miny + maxy) * 0.5
    total_poly_area_ha = float(geom.area) * _cos_lat_scale_ha_per_deg2(mid_lat_poly)
    prep_geom = prep(geom)
    budget = max(4, int(max_cells))

    # Pick a seed resolution whose bbox cell count fits comfortably under budget.
    seed_res = start_res
    while True:
        try:
            if scheme_l == "digipin":
                seed_list = list(
                    _iter_digipin_bbox_cells(
                        minx, miny, maxx, maxy, seed_res, hard_cap=max(budget * 4, 256)
                    )
                )
            else:
                seed_list = list(
                    _iter_olc_bbox_cells(
                        minx, miny, maxx, maxy, seed_res, hard_cap=max(budget * 4, 256)
                    )
                )
            break
        except ValueError:
            if scheme_l == "digipin" and seed_res > DIGIPIN_MIN_LEVEL:
                seed_res -= 1
            elif scheme_l == "olc" and seed_res > 2:
                prev_steps = [r for r in _OLC_STEP_SEQUENCE if r < seed_res]
                seed_res = prev_steps[-1] if prev_steps else 2
            else:
                seed_list = []
                break

    def _eval_node(code: str, res: int, south: float, west: float, north: float, east: float):
        cell_poly = box(west, south, east, north)
        if not prep_geom.intersects(cell_poly):
            return None
        mid_lat = (south + north) * 0.5
        mid_lon = (west + east) * 0.5
        scale = _cos_lat_scale_ha_per_deg2(mid_lat)
        cell_ha = float(cell_poly.area) * scale
        is_contained = bool(prep_geom.contains(cell_poly))
        if is_contained:
            inter_ha = cell_ha
        else:
            inter = geom.intersection(cell_poly)
            if inter.is_empty:
                return None
            inter_ha = float(inter.area) * scale
            if inter_ha <= 0.0:
                return None
        spill_ha = max(0.0, cell_ha - inter_ha)
        contains_anchor = bool((south <= anchor_pt.y <= north) and (west <= anchor_pt.x <= east))
        return {
            "code": code,
            "display": format_digipin_display(code) if scheme_l == "digipin" else None,
            "resolution": res,
            "contains_anchor": contains_anchor,
            "_inter_ha": inter_ha,
            "_cell_ha": cell_ha,
            "_spill_ha": spill_ha,
            "_contained": is_contained,
            "_south": south,
            "_west": west,
            "_north": north,
            "_east": east,
            "_mid_lat": mid_lat,
            "_mid_lon": mid_lon,
        }

    locked: list[dict] = []
    # Max-heap on exterior spill area (stored negated), tie-broken by counter.
    heap: list[tuple[float, int, dict]] = []
    counter = 0

    for code, south, west, north, east in seed_list:
        node = _eval_node(code, seed_res, south, west, north, east)
        if node is None:
            continue
        if node["_contained"] or seed_res >= end_res:
            locked.append(node)
        else:
            counter += 1
            heapq.heappush(heap, (-node["_spill_ha"], counter, node))

    while heap:
        neg_spill, _, parent = heapq.heappop(heap)
        p_res = parent["resolution"]
        if p_res >= end_res or -neg_spill <= 0.0:
            locked.append(parent)
            continue

        children_nodes: list[dict] = []
        if scheme_l == "digipin":
            next_res = p_res + 1
            for c_code, cs, cw, cn, ce in _digipin_children_in_bbox(
                parent["code"],
                parent["_south"],
                parent["_west"],
                parent["_north"],
                parent["_east"],
                poly_bounds,
            ):
                child = _eval_node(c_code, next_res, cs, cw, cn, ce)
                if child is not None:
                    children_nodes.append(child)
        else:
            for c_code, c_res, cs, cw, cn, ce in _olc_children_in_bbox(
                parent["code"],
                p_res,
                parent["_south"],
                parent["_west"],
                parent["_north"],
                parent["_east"],
                poly_bounds,
            ):
                child = _eval_node(c_code, c_res, cs, cw, cn, ce)
                if child is not None:
                    children_nodes.append(child)

        if not children_nodes:
            locked.append(parent)
            continue

        # Check whether expanding this boundary cell stays within budget.
        projected_total = len(locked) + len(heap) + len(children_nodes)
        if projected_total > budget:
            locked.append(parent)
            continue

        for child in children_nodes:
            if child["_contained"] or child["resolution"] >= end_res:
                locked.append(child)
            else:
                counter += 1
                heapq.heappush(heap, (-child["_spill_ha"], counter, child))

    all_nodes = locked + [item[2] for item in heap]
    cells, total_count, covered_weight = _score_cell_records(
        all_nodes, total_poly_area_ha, anchor_lat, anchor_lon, budget
    )
    resolutions_used = sorted({c["resolution"] for c in cells})
    return {
        "scheme": scheme_l,
        "mode": "adaptive",
        "min_resolution": seed_res,
        "max_resolution": end_res,
        "resolutions_used": resolutions_used,
        "total_intersecting_cells": total_count,
        "returned_cells": len(cells),
        "covered_weight": covered_weight,
        "cells": cells,
    }
