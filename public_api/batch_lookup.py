"""
Shared per-entity lat/lon spatial lookup engine for CoRE Stack Public API v2.

Powers ``GET`` (single-point) and ``POST`` (batch, up to 500 points) lookups on
each entity's own endpoint:
- ``get_admin_details_by_latlon`` (SOI State, District, Tehsil)
- ``get_mwsid_by_latlon`` (MWS UID, watershed_code, India-WRIS basin/sub-basin)
- ``get_villageid_by_latlon`` (village_id, village_name)
- ``get_waterbodies_by_latlon`` (nearest surface waterbodies + geodesic distances)

Key optimizations:
1. Bulk SOI tehsil resolution via a cached local ``STRtree`` (auto-preferring
   sibling ``.fgb`` / ``.gpkg`` if present, else ``soi_tehsil.geojson``, else
   batched GeoServer WFS ``MULTIPOINT`` queries) with canonicalized state names.
2. Grouping valid points by ``(state, district, tehsil)`` so each tehsil's
   polygons are loaded at most once.
3. Local Pan-India MWS FlatGeobuf (``Microwatershed_v2_with_details.fgb``)
   prioritized by default on EC2 (0 GeoServer calls, avoids same-name district
   collisions across states), with GeoServer WFS and LC ``local_layer_serving``
   fallbacks.
4. In-memory LRU-cached ``shapely.STRtree`` indexes for per-tehsil MWS,
   village, and waterbody polygon layers.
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
from utilities.openmeteo_format import (
    BATCH_ADMIN_LATLON_FIELD_HINTS,
    BATCH_MWS_LATLON_FIELD_HINTS,
    BATCH_VILLAGE_LATLON_FIELD_HINTS,
    BATCH_WATERBODY_LATLON_FIELD_HINTS,
    VILLAGE_BY_LATLON_FIELD_HINTS,
)
from utilities.renderers import round_floats

from .basin_index import _normalize_code, load_india_wris_registry
from .views import (
    LayerNotPublished,
    UpstreamUnavailable,
    _fetch_local_mws_geometries,
    _resolve_pan_india_mws_fgb_path,
    _village_feature_id,
    canonicalize_soi_state_name,
    get_location_info_by_lat_lon,
    get_village_geometries_data,
    wfs_get_features,
)

MAX_BATCH_POINTS = 500
DEFAULT_WATERBODY_LIMIT = 5
MAX_WATERBODY_LIMIT = 50

_WFS_MULTIPOINT_CHUNK = 50
_MAX_MWS_TREE_CACHE = 128
_MAX_VILLAGE_TREE_CACHE = 64
_MAX_WB_TREE_CACHE = 64

_SOI_LOCK = threading.Lock()
_SOI_CACHE = None  # (path_str, mtime_ns, size, STRtree, geoms, records)

_MWS_LOCK = threading.Lock()
_MWS_TREE_CACHE: OrderedDict = OrderedDict()

_VILLAGE_LOCK = threading.Lock()
_VILLAGE_TREE_CACHE: OrderedDict = OrderedDict()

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
    with _VILLAGE_LOCK:
        _VILLAGE_TREE_CACHE.clear()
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


def parse_batch_points(body, *, soi_path=None) -> list[dict]:
    """
    Validate the ``points`` array from a batch ``POST`` JSON body.

    Each item may provide ``latitude`` & ``longitude`` (or ``lat`` & ``lon``) OR
    a location ``code`` / ``olc`` / ``plus_code`` / ``digipin``.
    Raises ``ValueError`` if ``body`` is not a dict, ``points`` is missing/empty,
    or ``len(points) > MAX_BATCH_POINTS``. Per-point coordinate errors are stored
    on the point dict so valid points in the same batch still resolve.
    """
    from .location_code_service import resolve_request_coordinates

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

    parsed_points = []
    for idx, item in enumerate(raw_points):
        if not isinstance(item, dict):
            parsed_points.append(
                {
                    "idx": idx,
                    "id": str(idx),
                    "latitude": None,
                    "longitude": None,
                    "error": "Point entry must be an object with 'latitude'/'longitude' or a location 'code'.",
                    "code": "INVALID_COORDINATES",
                }
            )
            continue

        point_id = item.get("id")
        point_id_out = str(idx) if point_id is None or str(point_id).strip() == "" else point_id

        lat, lon, parsed_code, err_msg, err_code = resolve_request_coordinates(
            item, soi_path=soi_path
        )
        if err_msg is not None:
            lat_raw = item.get("latitude") if "latitude" in item else item.get("lat")
            lon_raw = item.get("longitude") if "longitude" in item else item.get("lon")
            parsed_points.append(
                {
                    "idx": idx,
                    "id": point_id_out,
                    "latitude": lat_raw,
                    "longitude": lon_raw,
                    "error": err_msg,
                    "code": "INVALID_COORDINATES" if err_code == "MISSING_COORDINATES" else err_code,
                }
            )
            continue

        parsed_points.append(
            {
                "idx": idx,
                "id": point_id_out,
                "latitude": lat,
                "longitude": lon,
                "parsed_code": parsed_code,
                "error": None,
                "code": None,
            }
        )

    return parsed_points


def _parse_waterbody_limit(body: dict) -> int:
    wb_limit_raw = (
        body.get("limit") if "limit" in body else body.get("waterbody_limit", DEFAULT_WATERBODY_LIMIT)
    )
    if wb_limit_raw is None or str(wb_limit_raw).strip() == "":
        return DEFAULT_WATERBODY_LIMIT
    try:
        wb_limit = int(wb_limit_raw)
    except (TypeError, ValueError):
        raise ValueError(
            f"'limit' must be an integer between 1 and {MAX_WATERBODY_LIMIT}."
        )
    if not (1 <= wb_limit <= MAX_WATERBODY_LIMIT):
        raise ValueError(
            f"'limit' must be an integer between 1 and {MAX_WATERBODY_LIMIT}."
        )
    return wb_limit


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
        "State": canonicalize_soi_state_name(_pick("STATE", "state", "State", "state_name")),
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
                    "State": canonicalize_soi_state_name(getattr(row, st_col, "")) if st_col else "",
                    "District": str(getattr(row, dist_col, "") or "").strip() if dist_col else "",
                    "Tehsil": str(getattr(row, teh_col, "") or "").strip() if teh_col else "",
                }
            )
    except Exception:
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
    """Fallback: resolve SOI tehsils via batched GeoServer WFS ``MULTIPOINT`` queries."""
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


def _bucket_points_by_tehsil(parsed_points: list[dict], *, soi_path=None):
    """Resolve admins for valid points and group them by ``(state_slug, dist_slug, tehsil_slug)``."""
    valid_points = [p for p in parsed_points if p["error"] is None]
    admin_results = resolve_admins_bulk(valid_points, soi_path=soi_path)

    tehsil_buckets = defaultdict(list)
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
    return tehsil_buckets, tehsil_display_names


# ---------------------------------------------------------------------------
# Stage 2: MWS Spatial Lookup (Pan-India FGB by Default on EC2)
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


def _get_local_tehsil_mws_tree(state_slug: str, district_slug: str, tehsil_slug: str):
    """Return LRU-cached ``(STRtree, geoms, records)`` if local ``tehsil_mws`` file exists."""
    local_path = (
        Path(PRECOMPUTED_TEHSIL_WATERSHED_DIR)
        / state_slug
        / district_slug
        / tehsil_slug
        / f"filtered_mws_{district_slug}_{tehsil_slug}_uid.geojson"
    )
    if not local_path.exists():
        return None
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


def _lookup_mws_bucket_from_pan_india_fgb(bucket_points: list[dict]) -> dict | None:
    """
    Read Pan-India MWS FlatGeobuf once for the bucket's combined bounding box.
    Returns ``{idx: mws_record}`` when the FGB exists, or ``None`` if absent.
    """
    fgb_path = _resolve_pan_india_mws_fgb_path()
    if not fgb_path or not os.path.exists(fgb_path):
        return None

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


def _get_remote_tehsil_mws_tree(state_slug: str, district_slug: str, tehsil_slug: str):
    """Fallback when neither local ``tehsil_mws`` nor Pan-India FGB is present on disk."""
    cache_key = ("wfs_mws", state_slug, district_slug, tehsil_slug)
    cached = _lru_get(_MWS_TREE_CACHE, _MWS_LOCK, cache_key)
    if cached is not None:
        return cached

    layer_name = f"mws:mws_{district_slug}_{tehsil_slug}"
    try:
        fc = wfs_get_features("mws", layer_name, timeout=30)
    except LayerNotPublished:
        try:
            fc = _fetch_local_mws_geometries(state_slug, district_slug, tehsil_slug)
        except Exception:
            raise LayerNotPublished(f"MWS layer not available: {layer_name}")

    built = _build_mws_tree_from_fc(fc)
    if built is not None:
        _lru_set(_MWS_TREE_CACHE, _MWS_LOCK, cache_key, built, _MAX_MWS_TREE_CACHE)
    return built


def resolve_mws_for_bucket(
    state_slug: str, district_slug: str, tehsil_slug: str, bucket_points: list[dict]
) -> dict:
    """
    Resolve MWS records for all points belonging to one tehsil.

    Lookup priority:
    1. Local ``tehsil_mws`` GeoJSON (if present on disk — e.g. LC / local dev).
    2. Local Pan-India ``Microwatershed_v2_with_details.fgb`` (default on EC2:
       0 GeoServer calls, avoids same-name district collisions across states).
    3. GeoServer WFS ``mws:mws_<dist>_<tehsil>`` -> LC signed ``local_layer_serving``.
    """
    out = {}

    # 1. Local per-tehsil MWS GeoJSON (LRU-cached STRtree)
    local_loaded = _get_local_tehsil_mws_tree(state_slug, district_slug, tehsil_slug)
    if local_loaded is not None:
        tree, geoms, records = local_loaded
        for p in bucket_points:
            rec = _query_polygon_tree(tree, geoms, records, Point(p["longitude"], p["latitude"]))
            if rec is not None:
                out[p["idx"]] = (rec, None, None)
            else:
                out[p["idx"]] = (None, "No MWS feature found for the given lat lon location.", "MWS_NOT_FOUND")
        return out

    # 2. Local Pan-India MWS FlatGeobuf (preferred default on EC2)
    try:
        fgb_hits = _lookup_mws_bucket_from_pan_india_fgb(bucket_points)
    except Exception:
        fgb_hits = None

    if fgb_hits is not None:
        for p in bucket_points:
            rec = fgb_hits.get(p["idx"])
            if rec is not None:
                out[p["idx"]] = (rec, None, None)
            else:
                out[p["idx"]] = (None, "No MWS feature found for the given lat lon location.", "MWS_NOT_FOUND")
        return out

    # 3. Fallback: GeoServer WFS -> LC local_layer_serving
    try:
        loaded = _get_remote_tehsil_mws_tree(state_slug, district_slug, tehsil_slug)
    except LayerNotPublished:
        for p in bucket_points:
            out[p["idx"]] = (None, "MWS layer is not published for the given lat lon location.", "LAYER_NOT_PUBLISHED")
        return out
    except UpstreamUnavailable:
        for p in bucket_points:
            out[p["idx"]] = (None, "MWS GeoServer is temporarily unavailable.", "UPSTREAM_UNAVAILABLE")
        return out

    if loaded is None:
        for p in bucket_points:
            out[p["idx"]] = (None, "No MWS feature found for the given lat lon location.", "MWS_NOT_FOUND")
        return out

    tree, geoms, records = loaded
    for p in bucket_points:
        rec = _query_polygon_tree(tree, geoms, records, Point(p["longitude"], p["latitude"]))
        if rec is not None:
            out[p["idx"]] = (rec, None, None)
        else:
            out[p["idx"]] = (None, "No MWS feature found for the given lat lon location.", "MWS_NOT_FOUND")
    return out


# ---------------------------------------------------------------------------
# Stage 3: Per-Tehsil Village STRtree Lookup (LRU Cached)
# ---------------------------------------------------------------------------


def _extract_village_name(props: dict):
    for key in ("vill_name", "VILL_NAME", "village_name", "VILLAGE_NAME", "village", "name", "NAME"):
        val = props.get(key)
        if val is not None and str(val).strip():
            return str(val).strip()
    return None


def _get_tehsil_village_tree(state_slug: str, district_slug: str, tehsil_slug: str):
    """
    Load and LRU-cache ``(STRtree, geoms, records)`` for a tehsil's village
    boundaries via ``get_village_geometries_data`` (GeoServer WFS + LC
    ``local_layer_serving`` fallback).
    """
    cache_key = ("village", state_slug, district_slug, tehsil_slug)
    cached = _lru_get(_VILLAGE_TREE_CACHE, _VILLAGE_LOCK, cache_key)
    if cached is not None:
        return cached

    ok, payload = get_village_geometries_data(state_slug, district_slug, tehsil_slug)
    if not ok:
        raise FileNotFoundError(str(payload))

    geoms = []
    records = []
    for feat in (payload or {}).get("features", []):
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
        props = feat.get("properties") or {}
        vill_id = _village_feature_id(feat)
        vill_name = _extract_village_name(props)
        if vill_id is None and vill_name is None:
            continue
        geoms.append(g)
        records.append(
            {
                "village_id": vill_id,
                "village_name": vill_name,
            }
        )

    built = (STRtree(geoms), geoms, records) if geoms else (None, [], [])
    _lru_set(_VILLAGE_TREE_CACHE, _VILLAGE_LOCK, cache_key, built, _MAX_VILLAGE_TREE_CACHE)
    return built


def resolve_village_for_bucket(
    state_slug: str, district_slug: str, tehsil_slug: str, bucket_points: list[dict]
) -> dict:
    """Resolve village_id & village_name for all points belonging to one tehsil."""
    out = {}
    try:
        tree, geoms, records = _get_tehsil_village_tree(state_slug, district_slug, tehsil_slug)
    except FileNotFoundError as exc:
        msg = str(exc) or "Village boundary layer is not available for this tehsil."
        code = "UPSTREAM_UNAVAILABLE" if "unavailable" in msg.lower() else "LAYER_NOT_PUBLISHED"
        for p in bucket_points:
            out[p["idx"]] = (None, msg, code)
        return out

    if tree is None or not geoms:
        for p in bucket_points:
            out[p["idx"]] = (
                None,
                "No village feature found for the given lat lon location.",
                "VILLAGE_NOT_FOUND",
            )
        return out

    for p in bucket_points:
        rec = _query_polygon_tree(tree, geoms, records, Point(p["longitude"], p["latitude"]))
        if rec is not None:
            out[p["idx"]] = (rec, None, None)
        else:
            out[p["idx"]] = (
                None,
                "No village feature found for the given lat lon location.",
                "VILLAGE_NOT_FOUND",
            )
    return out


def lookup_village_by_latlon(lat: float, lon: float) -> tuple[dict | None, str | None, str | None, int]:
    """
    Single-point village lookup for ``GET /api/v2/get_villageid_by_latlon/``.
    Returns ``(result_dict, error_message, error_code, http_status)``.
    """
    admin_info = get_location_info_by_lat_lon(lat, lon)
    if hasattr(admin_info, "status_code"):
        err_data = admin_info.data if hasattr(admin_info, "data") else {}
        return (
            None,
            err_data.get("error") or "Unable to resolve admin boundary.",
            err_data.get("code") or "UNKNOWN_LOCATION",
            admin_info.status_code,
        )

    st_slug = valid_gee_text((admin_info.get("State") or "").lower())
    dist_slug = valid_gee_text((admin_info.get("District") or "").lower())
    teh_slug = valid_gee_text((admin_info.get("Tehsil") or "").lower())
    pt = {"idx": 0, "latitude": lat, "longitude": lon}
    res_map = resolve_village_for_bucket(st_slug, dist_slug, teh_slug, [pt])
    rec, err_msg, err_code = res_map[0]
    if rec is None:
        http_code = 502 if err_code == "UPSTREAM_UNAVAILABLE" else 404
        return None, err_msg, err_code, http_code

    from .location_code_service import build_point_codes_with_admin

    return (
        {
            "village_details": {
                "State": admin_info.get("State", ""),
                "District": admin_info.get("District", ""),
                "Tehsil": admin_info.get("Tehsil", ""),
                "village_id": rec["village_id"],
                "village_name": rec["village_name"],
                "location_codes": build_point_codes_with_admin(
                    lat,
                    lon,
                    admin_details=admin_info,
                    entity_type="village",
                    entity_id=rec["village_id"],
                    entity_name=rec["village_name"],
                    village=rec["village_name"],
                ),
            },
            "village_field_hints": dict(VILLAGE_BY_LATLON_FIELD_HINTS),
        },
        None,
        None,
        200,
    )


# ---------------------------------------------------------------------------
# Stage 4: Per-Tehsil Waterbody STRtree Lookup (LRU Cached)
# ---------------------------------------------------------------------------


def _get_tehsil_waterbody_tree(state_name: str, district_name: str, tehsil_name: str):
    """Load and LRU-cache ``(STRtree, geoms, records)`` for a tehsil's waterbodies."""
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
    """Find exact WGS84 geodesic nearest ``limit`` waterbodies using ``STRtree`` pruning."""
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
        k_seed = min(max(limit * 4, 25), n_total)
        nearest_idx = tree.nearest(query_pt)
        seed_indices = {int(nearest_idx)}
        for raw_i in tree.query(query_pt):
            seed_indices.add(int(raw_i))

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

        seed_scored = []
        for i in seed_indices:
            d_m = _geodesic_dist_m(geoms[i])
            seed_scored.append((d_m, i))
        seed_scored.sort(key=lambda x: x[0])

        if len(seed_scored) >= limit:
            kth_dist_m = seed_scored[limit - 1][0]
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
    """Resolve nearest waterbodies for all points belonging to one tehsil."""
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
# Per-Entity Batch Orchestrators (POST up to 500 points)
# ---------------------------------------------------------------------------


def batch_lookup_admin_by_latlon(body: dict, *, soi_path=None) -> dict:
    """Batch resolve SOI State/District/Tehsil for up to 500 coordinates or codes."""
    from .location_code_service import build_point_codes_with_admin

    parsed_points = parse_batch_points(body, soi_path=soi_path)
    tehsil_buckets, _ = _bucket_points_by_tehsil(parsed_points, soi_path=soi_path)

    results = []
    resolved_count = 0
    error_count = 0
    for p in parsed_points:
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
        else:
            resolved_count += 1
            item["status"] = "ok"
            item["admin_details"] = p["admin"]
            item["location_codes"] = build_point_codes_with_admin(
                p["latitude"],
                p["longitude"],
                admin_details=p["admin"],
                soi_path=soi_path,
            )
        results.append(item)

    return round_floats(
        {
            "total_points": len(parsed_points),
            "resolved_count": resolved_count,
            "error_count": error_count,
            "tehsils_touched": len(tehsil_buckets),
            "results": results,
            "batch_field_hints": dict(BATCH_ADMIN_LATLON_FIELD_HINTS),
        },
        precision=6,
    )


def batch_lookup_mws_by_latlon(body: dict, *, soi_path=None) -> dict:
    """Batch resolve MWS UID (+ watershed_code, basin/sub-basin, admin, codes) for up to 500 points."""
    from .location_code_service import build_point_codes_with_admin

    parsed_points = parse_batch_points(body, soi_path=soi_path)
    tehsil_buckets, _ = _bucket_points_by_tehsil(parsed_points, soi_path=soi_path)

    mws_by_idx = {}
    for (st_slug, dist_slug, teh_slug), bucket_points in tehsil_buckets.items():
        mws_by_idx.update(
            resolve_mws_for_bucket(st_slug, dist_slug, teh_slug, bucket_points)
        )

    results = []
    resolved_count = 0
    error_count = 0
    for p in parsed_points:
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
            results.append(item)
            continue

        mws_rec, mws_err, mws_code = mws_by_idx.get(
            p["idx"],
            (None, "No MWS feature found for the given lat lon location.", "MWS_NOT_FOUND"),
        )
        if mws_rec is not None:
            resolved_count += 1
            item["status"] = "ok"
            item["admin_details"] = p["admin"]
            item["mws_id"] = mws_rec["mws_id"]
            if mws_rec.get("watershed_code"):
                item["watershed_code"] = mws_rec["watershed_code"]
            basin = _basin_dict_from_codes(mws_rec.get("bacode"), mws_rec.get("sbcode"))
            if basin is not None:
                item["basin"] = basin
            item["location_codes"] = build_point_codes_with_admin(
                p["latitude"],
                p["longitude"],
                admin_details=p["admin"],
                entity_type="mws",
                entity_id=mws_rec["mws_id"],
                soi_path=soi_path,
            )
        else:
            error_count += 1
            item["status"] = "error"
            item["admin_details"] = p["admin"]
            item["mws_id"] = None
            item["code"] = mws_code
            item["error"] = mws_err
        results.append(item)

    return round_floats(
        {
            "total_points": len(parsed_points),
            "resolved_count": resolved_count,
            "error_count": error_count,
            "tehsils_touched": len(tehsil_buckets),
            "results": results,
            "batch_field_hints": dict(BATCH_MWS_LATLON_FIELD_HINTS),
        },
        precision=6,
    )


def batch_lookup_village_by_latlon(body: dict, *, soi_path=None) -> dict:
    """Batch resolve village_id & village_name (+ admin, codes) for up to 500 points."""
    from .location_code_service import build_point_codes_with_admin

    parsed_points = parse_batch_points(body, soi_path=soi_path)
    tehsil_buckets, _ = _bucket_points_by_tehsil(parsed_points, soi_path=soi_path)

    village_by_idx = {}
    for (st_slug, dist_slug, teh_slug), bucket_points in tehsil_buckets.items():
        village_by_idx.update(
            resolve_village_for_bucket(st_slug, dist_slug, teh_slug, bucket_points)
        )

    results = []
    resolved_count = 0
    error_count = 0
    for p in parsed_points:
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
            results.append(item)
            continue

        v_rec, v_err, v_code = village_by_idx.get(
            p["idx"],
            (None, "No village feature found for the given lat lon location.", "VILLAGE_NOT_FOUND"),
        )
        if v_rec is not None:
            resolved_count += 1
            item["status"] = "ok"
            item["admin_details"] = p["admin"]
            item["village_id"] = v_rec["village_id"]
            item["village_name"] = v_rec["village_name"]
            item["location_codes"] = build_point_codes_with_admin(
                p["latitude"],
                p["longitude"],
                admin_details=p["admin"],
                entity_type="village",
                entity_id=v_rec["village_id"],
                entity_name=v_rec["village_name"],
                village=v_rec["village_name"],
                soi_path=soi_path,
            )
        else:
            error_count += 1
            item["status"] = "error"
            item["admin_details"] = p["admin"]
            item["village_id"] = None
            item["village_name"] = None
            item["code"] = v_code
            item["error"] = v_err
        results.append(item)

    return round_floats(
        {
            "total_points": len(parsed_points),
            "resolved_count": resolved_count,
            "error_count": error_count,
            "tehsils_touched": len(tehsil_buckets),
            "results": results,
            "batch_field_hints": dict(BATCH_VILLAGE_LATLON_FIELD_HINTS),
        },
        precision=6,
    )


def batch_lookup_waterbodies_by_latlon(body: dict, *, soi_path=None) -> dict:
    """Batch resolve nearest surface waterbodies (+ geodesic distances & codes) for up to 500 points."""
    from .location_code_service import build_point_codes_with_admin

    parsed_points = parse_batch_points(body, soi_path=soi_path)
    wb_limit = _parse_waterbody_limit(body)
    tehsil_buckets, tehsil_display_names = _bucket_points_by_tehsil(
        parsed_points, soi_path=soi_path
    )

    wb_by_idx = {}
    for bkey, bucket_points in tehsil_buckets.items():
        st_disp, dist_disp, teh_disp = tehsil_display_names[bkey]
        wb_by_idx.update(
            resolve_waterbodies_for_bucket(
                st_disp, dist_disp, teh_disp, bucket_points, limit=wb_limit
            )
        )

    results = []
    resolved_count = 0
    error_count = 0
    wb_units_present = set()

    for p in parsed_points:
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
            results.append(item)
            continue

        wb_list, wb_err, wb_code = wb_by_idx.get(
            p["idx"],
            (None, "Waterbody layer is not available for this location.", "DATA_NOT_GENERATED"),
        )
        if wb_list is not None:
            resolved_count += 1
            item["status"] = "ok"
            item["location"] = p["admin"]
            enriched_wbs = []
            for wb in wb_list:
                wb_copy = dict(wb)
                wb_units_present.update(wb_copy.keys())
                if wb_copy.get("latitude") is not None and wb_copy.get("longitude") is not None:
                    wb_copy["location_codes"] = build_point_codes_with_admin(
                        wb_copy["latitude"],
                        wb_copy["longitude"],
                        admin_details=p["admin"],
                        entity_type="waterbody",
                        entity_id=wb_copy.get("UID"),
                        entity_name=wb_copy.get("waterbody_name"),
                        soi_path=soi_path,
                    )
                enriched_wbs.append(wb_copy)
            item["waterbodies"] = enriched_wbs
            item["location_codes"] = build_point_codes_with_admin(
                p["latitude"],
                p["longitude"],
                admin_details=p["admin"],
                soi_path=soi_path,
            )
        else:
            error_count += 1
            item["status"] = "error"
            item["location"] = p["admin"]
            item["waterbodies"] = None
            item["code"] = wb_code
            item["error"] = wb_err
        results.append(item)

    payload = {
        "total_points": len(parsed_points),
        "resolved_count": resolved_count,
        "error_count": error_count,
        "tehsils_touched": len(tehsil_buckets),
        "limit": wb_limit,
        "results": results,
        "batch_field_hints": dict(BATCH_WATERBODY_LATLON_FIELD_HINTS),
    }

    if wb_units_present:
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
