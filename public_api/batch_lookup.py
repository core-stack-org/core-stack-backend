"""
Batched lat/lon spatial lookup engine for CoRE Stack Public API v2.

Resolves up to 500 coordinates in a single POST request by:
1. Resolving SOI tehsil boundaries in bulk using a cached local ``STRtree``
   (with batched GeoServer WFS ``MULTIPOINT`` fallback when the local SOI file
   is unavailable).
2. Grouping valid points by ``(state, district, tehsil)``.
3. Loading each tehsil's MWS and/or waterbody polygon layer once into an
   in-memory LRU-cached ``shapely.STRtree`` so hundreds of points in the same
   tehsil resolve in milliseconds without hammering GeoServer.
"""

from collections import OrderedDict, defaultdict
import json
import math
import os
from pathlib import Path
import threading

from django.conf import settings
from shapely.geometry import Point, box, shape
from shapely.ops import nearest_points
from shapely.strtree import STRtree

from computing.config_loader import (
    PRECOMPUTED_TEHSIL_WATERSHED_DIR,
    SOI_TEHSIL_PATH,
)
from utilities.gee_utils import valid_gee_text
from utilities.openmeteo_format import BATCH_LATLON_FIELD_HINTS
from utilities.renderers import round_floats

from .basin_index import _normalize_code, load_india_wris_registry
from .views import (
    LayerNotPublished,
    UpstreamUnavailable,
    _resolve_pan_india_mws_fgb_path,
    wfs_get_features,
)

MAX_BATCH_POINTS = 500
DEFAULT_INCLUDE = ("admin", "mws")
VALID_INCLUDE_OPTIONS = ("admin", "mws", "basin", "waterbodies")
DEFAULT_WATERBODY_LIMIT = 5
MAX_WATERBODY_LIMIT = 50

_WFS_MULTIPOINT_CHUNK = 50
_MAX_MWS_TREE_CACHE = 128
_MAX_WB_TREE_CACHE = 64

_SOI_LOCK = threading.Lock()
_SOI_CACHE = None  # (path_str, mtime_ns, size, STRtree, geoms, records)

_MWS_LOCK = threading.Lock()
_MWS_TREE_CACHE: OrderedDict = OrderedDict()

_WB_LOCK = threading.Lock()
_WB_TREE_CACHE: OrderedDict = OrderedDict()

_REGISTRY_LOCK = threading.Lock()
_REGISTRY_LOOKUP = None  # {bacode: (basin_name, {sbcode: sub_basin_name})}


def clear_batch_lookup_caches():
    """Clear all in-memory spatial caches (primarily for tests)."""
    global _SOI_CACHE, _REGISTRY_LOOKUP
    with _SOI_LOCK:
        _SOI_CACHE = None
    with _MWS_LOCK:
        _MWS_TREE_CACHE.clear()
    with _WB_LOCK:
        _WB_TREE_CACHE.clear()
    with _REGISTRY_LOCK:
        _REGISTRY_LOOKUP = None


def _lru_get(cache: OrderedDict, lock: threading.Lock, key):
    with lock:
        val = cache.get(key)
        if val is not None:
            cache.move_to_end(key)
        return val


def _lru_set(cache: OrderedDict, lock: threading.Lock, key, val, max_size: int):
    with lock:
        cache[key] = val
        cache.move_to_end(key)
        while len(cache) > max_size:
            cache.popitem(last=False)


def _file_sig(path: str):
    try:
        st = os.stat(path)
        return (path, st.st_mtime_ns, st.st_size)
    except OSError:
        return None


def _get_basin_name_lookup() -> dict:
    global _REGISTRY_LOOKUP
    with _REGISTRY_LOCK:
        if _REGISTRY_LOOKUP is not None:
            return _REGISTRY_LOOKUP
        reg = load_india_wris_registry()
        lookup = {}
        for ba, b_meta in (reg.get("basins") or {}).items():
            sub_map = {
                sb: sb_meta.get("name") or f"Sub-Basin {sb}"
                for sb, sb_meta in (b_meta.get("sub_basins") or {}).items()
            }
            lookup[_normalize_code(ba)] = (b_meta.get("name") or f"Basin {ba}", sub_map)
        _REGISTRY_LOOKUP = lookup
        return lookup


def _basin_dict_from_codes(bacode, sbcode):
    ba = _normalize_code(bacode or "")
    sb = str(sbcode or "").strip().upper()
    if not ba and not sb:
        return None
    lookup = _get_basin_name_lookup()
    b_name, sub_map = lookup.get(ba, (f"Basin {ba}" if ba else None, {}))
    sb_name = sub_map.get(sb, f"Sub-Basin {sb}" if sb else None) if sb else None
    return {
        "basin_code": ba or None,
        "basin_name": b_name,
        "sub_basin_code": sb or None,
        "sub_basin_name": sb_name,
    }


# ---------------------------------------------------------------------------
# Input Parsing & Validation
# ---------------------------------------------------------------------------


def parse_batch_lookup_payload(body):
    """
    Validate and normalize the JSON request body for ``batch_lookup_by_latlon``.

    Returns ``(parsed_points, include_set, waterbody_limit)``.
    Raises ``ValueError`` on invalid top-level payload parameters.
    Per-point coordinate errors are preserved on the point entry so valid points
    in the same batch still resolve.
    """
    if not isinstance(body, dict):
        raise ValueError("Request body must be a JSON object.")

    raw_points = body.get("points")
    if not isinstance(raw_points, list) or len(raw_points) == 0:
        raise ValueError("'points' must be a non-empty list of coordinate objects.")
    if len(raw_points) > MAX_BATCH_POINTS:
        raise ValueError(
            f"Too many points ({len(raw_points)}). Maximum allowed per request is "
            f"{MAX_BATCH_POINTS}; split larger inputs into chunks of {MAX_BATCH_POINTS}."
        )

    raw_include = body.get("include")
    if raw_include is None:
        include_list = list(DEFAULT_INCLUDE)
    elif isinstance(raw_include, str):
        include_list = [tok.strip().lower() for tok in raw_include.split(",") if tok.strip()]
    elif isinstance(raw_include, list):
        include_list = [str(tok).strip().lower() for tok in raw_include if str(tok).strip()]
    else:
        raise ValueError(
            "'include' must be a list of strings from: "
            + ", ".join(VALID_INCLUDE_OPTIONS)
            + "."
        )

    if not include_list:
        include_list = list(DEFAULT_INCLUDE)

    invalid_inc = [x for x in include_list if x not in VALID_INCLUDE_OPTIONS]
    if invalid_inc:
        raise ValueError(
            "Invalid 'include' value(s): "
            + ", ".join(sorted(set(invalid_inc)))
            + ". Allowed values: "
            + ", ".join(VALID_INCLUDE_OPTIONS)
            + "."
        )
    include_set = set(include_list)

    wb_limit_raw = body.get("waterbody_limit", DEFAULT_WATERBODY_LIMIT)
    if wb_limit_raw is None or str(wb_limit_raw).strip() == "":
        wb_limit = DEFAULT_WATERBODY_LIMIT
    else:
        try:
            wb_limit = int(wb_limit_raw)
        except (TypeError, ValueError):
            raise ValueError(
                f"'waterbody_limit' must be an integer between 1 and {MAX_WATERBODY_LIMIT}."
            )
        if not (1 <= wb_limit <= MAX_WATERBODY_LIMIT):
            raise ValueError(
                f"'waterbody_limit' must be an integer between 1 and {MAX_WATERBODY_LIMIT}."
            )

    parsed_points = []
    for idx, item in enumerate(raw_points):
        if not isinstance(item, dict):
            parsed_points.append(
                {
                    "idx": idx,
                    "id": str(idx),
                    "latitude": None,
                    "longitude": None,
                    "error": "Point entry must be an object with 'latitude' and 'longitude'.",
                    "code": "INVALID_COORDINATES",
                }
            )
            continue

        point_id = item.get("id")
        point_id_out = str(idx) if point_id is None or str(point_id).strip() == "" else point_id

        lat_raw = item.get("latitude") if "latitude" in item else item.get("lat")
        lon_raw = item.get("longitude") if "longitude" in item else item.get("lon")
        if lat_raw is None or lon_raw is None:
            parsed_points.append(
                {
                    "idx": idx,
                    "id": point_id_out,
                    "latitude": lat_raw,
                    "longitude": lon_raw,
                    "error": "Both 'latitude' and 'longitude' are required.",
                    "code": "INVALID_COORDINATES",
                }
            )
            continue

        try:
            lat = float(lat_raw)
            lon = float(lon_raw)
        except (TypeError, ValueError):
            parsed_points.append(
                {
                    "idx": idx,
                    "id": point_id_out,
                    "latitude": lat_raw,
                    "longitude": lon_raw,
                    "error": "Latitude and longitude must be valid numbers.",
                    "code": "INVALID_COORDINATES",
                }
            )
            continue

        if not (math.isfinite(lat) and math.isfinite(lon) and -90.0 <= lat <= 90.0 and -180.0 <= lon <= 180.0):
            parsed_points.append(
                {
                    "idx": idx,
                    "id": point_id_out,
                    "latitude": lat,
                    "longitude": lon,
                    "error": "Latitude must be between -90 and 90, longitude between -180 and 180.",
                    "code": "INVALID_COORDINATES",
                }
            )
            continue

        parsed_points.append(
            {
                "idx": idx,
                "id": point_id_out,
                "latitude": lat,
                "longitude": lon,
                "error": None,
                "code": None,
            }
        )

    return parsed_points, include_set, wb_limit


# ---------------------------------------------------------------------------
# Stage 1: Bulk SOI Admin Boundary Resolution
# ---------------------------------------------------------------------------


def _resolve_local_soi_path():
    configured = getattr(settings, "SOI_TEHSIL_BATCH_PATH", None) or os.environ.get(
        "SOI_TEHSIL_BATCH_PATH"
    )
    if configured:
        return str(configured) if os.path.exists(str(configured)) else None

    base = Path(SOI_TEHSIL_PATH)
    # Prefer spatially indexed sibling (.fgb / .gpkg) if present alongside soi_tehsil.geojson
    for suffix in (".fgb", ".gpkg"):
        sib = base.with_suffix(suffix)
        if sib.exists():
            return str(sib)
    if base.exists():
        return str(base)
    return None


def _extract_admin_from_props(props: dict) -> dict:
    def _pick(*keys):
        for k in keys:
            val = props.get(k)
            if val is not None and str(val).strip():
                return str(val).strip()
        return ""

    return {
        "State": _pick("STATE", "state", "State", "state_name"),
        "District": _pick("District", "DISTRICT", "district", "district_name"),
        "Tehsil": _pick("TEHSIL", "Tehsil", "tehsil", "tehsil_name", "block", "block_name"),
    }


def _load_local_soi_index(soi_path: str):
    """Load SOI tehsil boundaries into a process-wide cached ``STRtree``."""
    global _SOI_CACHE
    sig = _file_sig(soi_path)
    if sig is None:
        return None

    with _SOI_LOCK:
        if _SOI_CACHE is not None and _SOI_CACHE[:3] == sig:
            return _SOI_CACHE[3:]

    geoms = []
    records = []

    try:
        import geopandas as gpd

        try:
            gdf = gpd.read_file(soi_path, engine="pyogrio")
        except Exception:
            gdf = gpd.read_file(soi_path)

        cols_lower = {c.lower(): c for c in gdf.columns if c != "geometry"}
        st_col = next((cols_lower[k] for k in ("state", "state_name") if k in cols_lower), None)
        dist_col = next((cols_lower[k] for k in ("district", "district_name") if k in cols_lower), None)
        teh_col = next((cols_lower[k] for k in ("tehsil", "tehsil_name", "block", "block_name") if k in cols_lower), None)

        for row in gdf.itertuples(index=False):
            geom = getattr(row, "geometry", None)
            if geom is None or geom.is_empty:
                continue
            geoms.append(geom)
            records.append(
                {
                    "State": str(getattr(row, st_col, "") or "").strip() if st_col else "",
                    "District": str(getattr(row, dist_col, "") or "").strip() if dist_col else "",
                    "Tehsil": str(getattr(row, teh_col, "") or "").strip() if teh_col else "",
                }
            )
    except Exception:
        # Pure-Python GeoJSON fallback
        with open(soi_path, "r", encoding="utf-8") as f:
            fc = json.load(f)
        for feat in (fc or {}).get("features", []):
            raw_geom = (feat or {}).get("geometry")
            if not raw_geom:
                continue
            try:
                geom = shape(raw_geom)
            except Exception:
                continue
            if geom.is_empty:
                continue
            geoms.append(geom)
            records.append(_extract_admin_from_props((feat or {}).get("properties") or {}))

    if not geoms:
        return None

    tree = STRtree(geoms)
    with _SOI_LOCK:
        _SOI_CACHE = (sig[0], sig[1], sig[2], tree, geoms, records)
    return tree, geoms, records


def _query_polygon_tree(tree: STRtree, geoms: list, records: list, pt: Point):
    """Return first matching record (preferring ``covers``, fallback ``intersects``)."""
    candidate_idxs = tree.query(pt)
    if len(candidate_idxs) == 0:
        return None

    fallback_rec = None
    for raw_idx in candidate_idxs:
        i = int(raw_idx)
        g = geoms[i]
        try:
            if g.covers(pt):
                return records[i]
            if fallback_rec is None and g.intersects(pt):
                fallback_rec = records[i]
        except Exception:
            continue
    return fallback_rec


def _resolve_admins_via_wfs(valid_points: list[dict]) -> dict:
    """
    Fallback: resolve SOI tehsils via batched GeoServer WFS ``MULTIPOINT`` queries.
    Returns ``{idx: (admin_dict_or_None, error_msg_or_None, error_code_or_None)}``.
    """
    out = {}
    for start in range(0, len(valid_points), _WFS_MULTIPOINT_CHUNK):
        chunk = valid_points[start : start + _WFS_MULTIPOINT_CHUNK]
        mp_coords = ", ".join(f"({p['longitude']} {p['latitude']})" for p in chunk)
        cql = f"INTERSECTS(geom,MULTIPOINT({mp_coords}))"
        try:
            fc = wfs_get_features(
                "pan_india_asset",
                "pan_india_asset:SOI_tehsil_pan_india_dataset",
                cql_filter=cql,
                timeout=30,
            )
        except LayerNotPublished:
            for p in chunk:
                out[p["idx"]] = (
                    None,
                    "SOI admin boundary layer is not available.",
                    "LAYER_NOT_PUBLISHED",
                )
            continue
        except UpstreamUnavailable:
            for p in chunk:
                out[p["idx"]] = (
                    None,
                    "Unable to reach GeoServer for admin boundary lookup.",
                    "UPSTREAM_UNAVAILABLE",
                )
            continue

        geoms = []
        records = []
        for feat in (fc or {}).get("features", []):
            raw_geom = (feat or {}).get("geometry")
            props = (feat or {}).get("properties") or {}
            if not raw_geom:
                continue
            try:
                g = shape(raw_geom)
            except Exception:
                continue
            if g.is_empty:
                continue
            geoms.append(g)
            records.append(_extract_admin_from_props(props))

        if not geoms:
            for p in chunk:
                out[p["idx"]] = (
                    None,
                    "Latitude and longitude is not in SOI boundary.",
                    "UNKNOWN_LOCATION",
                )
            continue

        tree = STRtree(geoms)
        for p in chunk:
            pt = Point(p["longitude"], p["latitude"])
            rec = _query_polygon_tree(tree, geoms, records, pt)
            if rec and rec.get("State") and rec.get("District") and rec.get("Tehsil"):
                out[p["idx"]] = (rec, None, None)
            else:
                out[p["idx"]] = (
                    None,
                    "Latitude and longitude is not in SOI boundary.",
                    "UNKNOWN_LOCATION",
                )
    return out


def resolve_admins_bulk(valid_points: list[dict], *, soi_path=None) -> dict:
    """
    Resolve SOI admin details for a list of valid points.
    Uses local cached ``STRtree`` when available; falls back to batched WFS.
    """
    if not valid_points:
        return {}

    local_path = soi_path if soi_path is not None else _resolve_local_soi_path()
    if local_path and os.path.exists(local_path):
        loaded = _load_local_soi_index(local_path)
        if loaded is not None:
            tree, geoms, records = loaded
            out = {}
            for p in valid_points:
                pt = Point(p["longitude"], p["latitude"])
                rec = _query_polygon_tree(tree, geoms, records, pt)
                if rec and rec.get("State") and rec.get("District") and rec.get("Tehsil"):
                    out[p["idx"]] = (dict(rec), None, None)
                else:
                    out[p["idx"]] = (
                        None,
                        "Latitude and longitude is not in SOI boundary.",
                        "UNKNOWN_LOCATION",
                    )
            return out

    return _resolve_admins_via_wfs(valid_points)


# ---------------------------------------------------------------------------
# Stage 2: Per-Tehsil MWS STRtree Lookup (LRU Cached)
# ---------------------------------------------------------------------------


def _build_mws_tree_from_fc(fc: dict):
    geoms = []
    records = []
    for feat in (fc or {}).get("features", []):
        raw_geom = (feat or {}).get("geometry")
        if not raw_geom:
            continue
        try:
            g = shape(raw_geom)
        except Exception:
            continue
        if g.is_empty:
            continue
        props = (feat or {}).get("properties") or {}
        uid = props.get("uid") or props.get("UID") or props.get("mws_id")
        if uid is None or not str(uid).strip():
            continue
        geoms.append(g)
        records.append(
            {
                "mws_id": str(uid).strip(),
                "watershed_code": str(props.get("wsconc") or props.get("watershed_code") or "").strip() or None,
                "bacode": props.get("bacode") or props.get("basin_code"),
                "sbcode": props.get("sbcode") or props.get("sub_basin_code"),
                "area_in_ha": props.get("area_in_ha"),
            }
        )
    if not geoms:
        return None
    return STRtree(geoms), geoms, records


def _get_tehsil_mws_tree(state_slug: str, district_slug: str, tehsil_slug: str):
    """
    Return ``(STRtree, geoms, records)`` for a tehsil's MWS polygons (LRU cached).
    Tries local ``tehsil_mws`` first, then GeoServer WFS ``mws:mws_<dist>_<tehsil>``.
    Returns ``None`` if neither is available.
    """
    local_path = (
        Path(PRECOMPUTED_TEHSIL_WATERSHED_DIR)
        / state_slug
        / district_slug
        / tehsil_slug
        / f"filtered_mws_{district_slug}_{tehsil_slug}_uid.geojson"
    )
    if local_path.exists():
        sig = _file_sig(str(local_path))
        cache_key = ("local_mws", sig)
        cached = _lru_get(_MWS_TREE_CACHE, _MWS_LOCK, cache_key)
        if cached is not None:
            return cached
        with open(local_path, "r", encoding="utf-8") as f:
            fc = json.load(f)
        built = _build_mws_tree_from_fc(fc)
        if built is not None:
            _lru_set(_MWS_TREE_CACHE, _MWS_LOCK, cache_key, built, _MAX_MWS_TREE_CACHE)
        return built

    # GeoServer WFS fallback (fetched once per tehsil, cached in LRU)
    cache_key = ("wfs_mws", state_slug, district_slug, tehsil_slug)
    cached = _lru_get(_MWS_TREE_CACHE, _MWS_LOCK, cache_key)
    if cached is not None:
        return cached

    layer_name = f"mws:mws_{district_slug}_{tehsil_slug}"
    fc = wfs_get_features("mws", layer_name, timeout=30)
    built = _build_mws_tree_from_fc(fc)
    if built is not None:
        _lru_set(_MWS_TREE_CACHE, _MWS_LOCK, cache_key, built, _MAX_MWS_TREE_CACHE)
    return built


def _lookup_mws_bucket_from_pan_india_fgb(bucket_points: list[dict]) -> dict:
    """
    Fallback when neither local ``tehsil_mws`` nor GeoServer WFS has the tehsil:
    read Pan-India MWS FGB once for the bucket's combined bounding box.
    """
    fgb_path = _resolve_pan_india_mws_fgb_path()
    if not fgb_path or not os.path.exists(fgb_path):
        raise FileNotFoundError(f"Pan-India MWS FGB not found at {fgb_path}")

    import geopandas as gpd

    lons = [p["longitude"] for p in bucket_points]
    lats = [p["latitude"] for p in bucket_points]
    bbox = (min(lons), min(lats), max(lons), max(lats))
    try:
        gdf = gpd.read_file(fgb_path, bbox=bbox, engine="pyogrio")
    except Exception:
        gdf = gpd.read_file(fgb_path, bbox=bbox)

    if gdf.empty:
        return {}

    geoms = []
    records = []
    for _, row in gdf.iterrows():
        geom = row.geometry
        if geom is None or geom.is_empty:
            continue
        uid = None
        for col in ("uid", "UID", "mws_id"):
            if col in row.index and row[col] is not None and str(row[col]).strip():
                uid = str(row[col]).strip()
                break
        if not uid:
            continue
        geoms.append(geom)
        records.append(
            {
                "mws_id": uid,
                "watershed_code": str(row.get("wsconc") or row.get("watershed_code") or "").strip() or None,
                "bacode": row.get("bacode") or row.get("basin_code"),
                "sbcode": row.get("sbcode") or row.get("sub_basin_code"),
                "area_in_ha": row.get("area_in_ha"),
            }
        )

    if not geoms:
        return {}

    tree = STRtree(geoms)
    out = {}
    for p in bucket_points:
        rec = _query_polygon_tree(tree, geoms, records, Point(p["longitude"], p["latitude"]))
        if rec is not None:
            out[p["idx"]] = rec
    return out


def resolve_mws_for_bucket(
    state_slug: str, district_slug: str, tehsil_slug: str, bucket_points: list[dict]
) -> dict:
    """
    Resolve MWS records for all points belonging to one tehsil.
    Returns ``{idx: (mws_record_or_None, error_msg_or_None, error_code_or_None)}``.
    """
    out = {}
    try:
        loaded = _get_tehsil_mws_tree(state_slug, district_slug, tehsil_slug)
    except LayerNotPublished:
        try:
            fgb_hits = _lookup_mws_bucket_from_pan_india_fgb(bucket_points)
        except Exception:
            for p in bucket_points:
                out[p["idx"]] = (
                    None,
                    "MWS layer is not published for the given lat lon location.",
                    "LAYER_NOT_PUBLISHED",
                )
            return out
        for p in bucket_points:
            rec = fgb_hits.get(p["idx"])
            if rec is not None:
                out[p["idx"]] = (rec, None, None)
            else:
                out[p["idx"]] = (
                    None,
                    "No MWS feature found for the given lat lon location.",
                    "MWS_NOT_FOUND",
                )
        return out
    except UpstreamUnavailable:
        for p in bucket_points:
            out[p["idx"]] = (
                None,
                "MWS GeoServer is temporarily unavailable.",
                "UPSTREAM_UNAVAILABLE",
            )
        return out

    if loaded is None:
        for p in bucket_points:
            out[p["idx"]] = (
                None,
                "No MWS feature found for the given lat lon location.",
                "MWS_NOT_FOUND",
            )
        return out

    tree, geoms, records = loaded
    for p in bucket_points:
        rec = _query_polygon_tree(tree, geoms, records, Point(p["longitude"], p["latitude"]))
        if rec is not None:
            out[p["idx"]] = (rec, None, None)
        else:
            out[p["idx"]] = (
                None,
                "No MWS feature found for the given lat lon location.",
                "MWS_NOT_FOUND",
            )
    return out


# ---------------------------------------------------------------------------
# Stage 3: Per-Tehsil Waterbody STRtree Lookup (LRU Cached)
# ---------------------------------------------------------------------------


def _get_tehsil_waterbody_tree(state_name: str, district_name: str, tehsil_name: str):
    """
    Load and LRU-cache ``(STRtree, geoms, records)`` for a tehsil's waterbodies.
    """
    from waterrejuvenation.utils import get_waterbody_geometries_data

    cache_key = (
        "wb",
        valid_gee_text(state_name.lower()),
        valid_gee_text(district_name.lower()),
        valid_gee_text(tehsil_name.lower()),
    )
    cached = _lru_get(_WB_TREE_CACHE, _WB_LOCK, cache_key)
    if cached is not None:
        return cached

    fc = get_waterbody_geometries_data(
        state=state_name,
        district=district_name,
        block=tehsil_name,
        layer="waterbody",
        max_features=10000,
    )

    geoms = []
    records = []
    for feat in (fc or {}).get("features", []):
        if not isinstance(feat, dict):
            continue
        raw_geom = feat.get("geometry")
        if not raw_geom:
            continue
        try:
            g = shape(raw_geom)
        except Exception:
            continue
        if g.is_empty:
            continue

        centroid = g.centroid
        props = feat.get("properties") or {}
        rec = {}
        if props.get("UID") is not None:
            rec["UID"] = props["UID"]
        if props.get("MWS_UID") is not None:
            rec["MWS_UID"] = props["MWS_UID"]
        if props.get("mws_uid_list") is not None:
            rec["mws_uid_list"] = props["mws_uid_list"]
        if props.get("waterbody_name") is not None:
            rec["waterbody_name"] = props["waterbody_name"]
        if props.get("area_ored") is not None:
            try:
                rec["area"] = round(float(props["area_ored"]), 2)
            except (TypeError, ValueError):
                rec["area"] = props["area_ored"]
        rec["latitude"] = round(float(centroid.y), 6)
        rec["longitude"] = round(float(centroid.x), 6)
        geoms.append(g)
        records.append(rec)

    built = (STRtree(geoms), geoms, records) if geoms else (None, [], [])
    _lru_set(_WB_TREE_CACHE, _WB_LOCK, cache_key, built, _MAX_WB_TREE_CACHE)
    return built


def _nearest_waterbodies_from_tree(
    tree: STRtree, geoms: list, records: list, lat: float, lon: float, limit: int
) -> list[dict]:
    """
    Find exact geodesic nearest ``limit`` waterbodies using ``STRtree`` pruning
    plus exact WGS84 ellipsoid distance (``pyproj.Geod.inv``).
    """
    if not geoms or tree is None:
        return []

    from waterrejuvenation.utils import _get_wgs84_geod

    query_pt = Point(lon, lat)
    geod = _get_wgs84_geod()

    def _geodesic_dist_m(geom) -> float:
        if geom.covers(query_pt):
            return 0.0
        _, nearest_pt = nearest_points(query_pt, geom)
        _, _, dist_m = geod.inv(lon, lat, float(nearest_pt.x), float(nearest_pt.y))
        return abs(float(dist_m))

    n_total = len(geoms)
    if n_total <= max(limit * 4, 30):
        candidate_indices = range(n_total)
    else:
        # Step 1: exact Euclidean-nearest seed via STRtree to establish a tight geodesic radius
        k_seed = min(max(limit * 4, 25), n_total)
        # Find nearest polygon first, then expand search box progressively until >= k_seed candidates
        nearest_idx = tree.nearest(query_pt)
        seed_indices = {int(nearest_idx)}
        # Include any polygons directly covering/intersecting the point
        for raw_i in tree.query(query_pt):
            seed_indices.add(int(raw_i))

        # Expand search box in degrees until we have enough candidates (or cover the tehsil)
        radius_deg = max(query_pt.distance(geoms[int(nearest_idx)]) * 1.5, 0.01)
        for _ in range(8):
            search_box = box(
                lon - radius_deg, lat - radius_deg, lon + radius_deg, lat + radius_deg
            )
            hits = tree.query(search_box)
            if len(hits) >= k_seed or radius_deg >= 5.0:
                for raw_i in hits:
                    seed_indices.add(int(raw_i))
                break
            radius_deg *= 2.0

        # Step 2: compute exact geodesic distance on seed set, then verify no polygon
        # outside the seed box could beat the limit-th exact geodesic distance.
        seed_scored = []
        for i in seed_indices:
            d_m = _geodesic_dist_m(geoms[i])
            seed_scored.append((d_m, i))
        seed_scored.sort(key=lambda x: x[0])

        if len(seed_scored) >= limit:
            kth_dist_m = seed_scored[limit - 1][0]
            # Conservative degree upper bound for geodesic distance at Indian latitudes
            # (1 deg lat ~ 110.5 km; 1 deg lon ~ 111.3 * cos(lat) km)
            cos_lat = max(math.cos(math.radians(abs(lat))), 0.2)
            dlat = (kth_dist_m / 110500.0) * 1.05 + 1e-5
            dlon = (kth_dist_m / (111000.0 * cos_lat)) * 1.05 + 1e-5
            verify_box = box(lon - dlon, lat - dlat, lon + dlon, lat + dlat)
            verify_hits = {int(raw_i) for raw_i in tree.query(verify_box)}
            candidate_indices = seed_indices | verify_hits
        else:
            candidate_indices = range(n_total)

    scored = []
    for i in candidate_indices:
        d_m = _geodesic_dist_m(geoms[i])
        rec = dict(records[i])
        rec["distance_m"] = round(d_m, 2)
        rec["distance_km"] = round(d_m / 1000.0, 2)
        scored.append((d_m, str(rec.get("UID") or ""), rec))

    scored.sort(key=lambda item: (item[0], item[1]))
    return [item[2] for item in scored[:limit]]


def resolve_waterbodies_for_bucket(
    state_name: str,
    district_name: str,
    tehsil_name: str,
    bucket_points: list[dict],
    *,
    limit: int = DEFAULT_WATERBODY_LIMIT,
) -> dict:
    """
    Resolve nearest waterbodies for all points belonging to one tehsil.
    Returns ``{idx: (waterbodies_list_or_None, error_msg_or_None, error_code_or_None)}``.
    """
    from waterrejuvenation.utils import (
        WaterbodyGeoServerError,
        WaterbodyLayerNotFoundError,
    )

    out = {}
    try:
        tree, geoms, records = _get_tehsil_waterbody_tree(
            state_name, district_name, tehsil_name
        )
    except WaterbodyLayerNotFoundError as exc:
        for p in bucket_points:
            out[p["idx"]] = (None, str(exc), "DATA_NOT_GENERATED")
        return out
    except WaterbodyGeoServerError:
        for p in bucket_points:
            out[p["idx"]] = (
                None,
                "Layer service is temporarily unavailable for waterbody data.",
                "UPSTREAM_UNAVAILABLE",
            )
        return out
    except FileNotFoundError:
        for p in bucket_points:
            out[p["idx"]] = (
                None,
                "Waterbody layer is not available for this location.",
                "DATA_NOT_GENERATED",
            )
        return out
    except Exception as exc:
        for p in bucket_points:
            out[p["idx"]] = (
                None,
                f"Unable to load waterbody layer: {exc}",
                "WATERBODY_LOOKUP_ERROR",
            )
        return out

    for p in bucket_points:
        wbs = _nearest_waterbodies_from_tree(
            tree, geoms, records, p["latitude"], p["longitude"], limit
        )
        out[p["idx"]] = (wbs, None, None)
    return out


# ---------------------------------------------------------------------------
# Main Batch Orchestrator
# ---------------------------------------------------------------------------


def execute_batch_latlon_lookup(
    body: dict,
    *,
    soi_path=None,
) -> dict:
    """
    Execute a unified batched lat/lon lookup for ``admin``, ``mws``, ``basin``,
    and/or ``waterbodies``.
    """
    parsed_points, include_set, wb_limit = parse_batch_lookup_payload(body)

    valid_points = [p for p in parsed_points if p["error"] is None]
    admin_results = resolve_admins_bulk(valid_points, soi_path=soi_path)

    # Group admin-resolved points by tehsil bucket
    tehsil_buckets = defaultdict(list)  # (st_slug, dist_slug, teh_slug) -> [(p, admin_dict)]
    tehsil_display_names = {}
    for p in valid_points:
        admin_dict, err_msg, err_code = admin_results.get(
            p["idx"],
            (None, "Latitude and longitude is not in SOI boundary.", "UNKNOWN_LOCATION"),
        )
        if admin_dict is None:
            p["error"] = err_msg
            p["code"] = err_code
            continue
        p["admin"] = admin_dict
        st_slug = valid_gee_text(admin_dict["State"].lower())
        dist_slug = valid_gee_text(admin_dict["District"].lower())
        teh_slug = valid_gee_text(admin_dict["Tehsil"].lower())
        bkey = (st_slug, dist_slug, teh_slug)
        tehsil_buckets[bkey].append(p)
        tehsil_display_names[bkey] = (
            admin_dict["State"],
            admin_dict["District"],
            admin_dict["Tehsil"],
        )

    need_mws = "mws" in include_set or "basin" in include_set
    need_wb = "waterbodies" in include_set

    mws_by_idx = {}
    wb_by_idx = {}

    for bkey, bucket_points in tehsil_buckets.items():
        st_slug, dist_slug, teh_slug = bkey
        if need_mws:
            mws_by_idx.update(
                resolve_mws_for_bucket(st_slug, dist_slug, teh_slug, bucket_points)
            )
        if need_wb:
            st_disp, dist_disp, teh_disp = tehsil_display_names[bkey]
            wb_by_idx.update(
                resolve_waterbodies_for_bucket(
                    st_disp, dist_disp, teh_disp, bucket_points, limit=wb_limit
                )
            )

    results_out = []
    resolved_count = 0
    error_count = 0
    wb_units_present = set()

    for p in parsed_points:
        idx = p["idx"]
        item = {
            "id": p["id"],
            "latitude": p["latitude"],
            "longitude": p["longitude"],
        }
        if p["error"] is not None:
            error_count += 1
            item["status"] = "error"
            item["code"] = p["code"]
            item["error"] = p["error"]
            results_out.append(item)
            continue

        partial_errors = {}
        if "admin" in include_set:
            item["admin"] = p["admin"]

        if need_mws:
            mws_rec, mws_err, mws_code = mws_by_idx.get(
                idx, (None, "No MWS feature found for the given lat lon location.", "MWS_NOT_FOUND")
            )
            if mws_rec is not None:
                if "mws" in include_set:
                    item["mws_id"] = mws_rec["mws_id"]
                    if mws_rec.get("watershed_code"):
                        item["watershed_code"] = mws_rec["watershed_code"]
                if "basin" in include_set:
                    item["basin"] = _basin_dict_from_codes(
                        mws_rec.get("bacode"), mws_rec.get("sbcode")
                    )
            else:
                if "mws" in include_set:
                    item["mws_id"] = None
                    partial_errors["mws"] = {"code": mws_code, "error": mws_err}
                if "basin" in include_set:
                    item["basin"] = None
                    partial_errors["basin"] = {"code": mws_code, "error": mws_err}

        if need_wb:
            wb_list, wb_err, wb_code = wb_by_idx.get(
                idx, (None, "Waterbody layer is not available for this location.", "LAYER_NOT_PUBLISHED")
            )
            if wb_list is not None:
                item["waterbodies"] = wb_list
                for wb in wb_list:
                    wb_units_present.update(wb.keys())
            else:
                item["waterbodies"] = None
                partial_errors["waterbodies"] = {"code": wb_code, "error": wb_err}

        if partial_errors:
            item["status"] = "partial"
            item["errors"] = partial_errors
        else:
            item["status"] = "ok"
        resolved_count += 1
        results_out.append(item)

    payload = {
        "total_points": len(parsed_points),
        "resolved_count": resolved_count,
        "error_count": error_count,
        "tehsils_touched": len(tehsil_buckets),
        "include": [k for k in VALID_INCLUDE_OPTIONS if k in include_set],
        "results": results_out,
        "batch_field_hints": dict(BATCH_LATLON_FIELD_HINTS),
    }

    if need_wb and wb_units_present:
        wb_units = {}
        if "area" in wb_units_present:
            wb_units["area"] = "ha"
        if "distance_m" in wb_units_present:
            wb_units["distance_m"] = "m"
        if "distance_km" in wb_units_present:
            wb_units["distance_km"] = "km"
        if "latitude" in wb_units_present:
            wb_units["latitude"] = "degrees"
        if "longitude" in wb_units_present:
            wb_units["longitude"] = "degrees"
        if wb_units:
            payload["waterbody_units"] = wb_units

    return round_floats(payload, precision=6)
