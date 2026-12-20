"""
CoRE Stack Spatial Location Code Service (OLC + DIGIPIN).

Provides:
- Offline SOI locality reference lookup (State / District / Tehsil centroids)
  for locality-shortened Open Location Codes ('439J+26, Mandalgarh, Rajasthan').
- Dual-layer write-through persistence (in-memory LRU + atomic disk index under
  '{DATA_DIR}/location_codes_index/' + PostgreSQL SpatialEntityCodeIndex when DB
  writes are permitted).
- Demand-driven auto-precompute queue (GeographyPrecomputeRequest + disk
  demand_queue.json) so geographies queried without precomputed data are tracked,
  recommended, and precomputed automatically within 24 hours.
- Unified coordinate/code parsing for GET & POST API endpoints.
- Multi-resolution weighted polygon coverage & universal code resolution
  (including coarse-cell bounding-box intersection against MWS and Villages).
"""

from __future__ import annotations

from collections import OrderedDict
from datetime import datetime, timezone as dt_timezone
import difflib
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import tempfile
import threading
from typing import Any

from django.conf import settings
from shapely import wkb as shapely_wkb
from shapely.geometry import Point, box, shape
from shapely.ops import unary_union

from computing.config_loader import DATA_DIR
from utilities.gee_utils import valid_gee_text
from utilities.location_codes import (
    ResolvedCodeInput,
    approx_polygon_area_ha,
    build_point_location_codes,
    build_polygon_location_codes,
    coerce_shapely_geometry,
    interior_anchor_point,
    parse_location_code_input,
)
from utilities.renderers import round_floats

_INDEX_LRU_MAX = 256
_INDEX_LOCK = threading.Lock()
_INDEX_LRU: OrderedDict = OrderedDict()

_LOCALITY_LOCK = threading.Lock()
_LOCALITY_CACHE = None  # (soi_sig, exact_map, slug_map, all_keys)

_DEMAND_LOCK = threading.Lock()


def clear_location_code_caches():
    """Clear in-memory location-code and locality caches (primarily for tests)."""
    global _LOCALITY_CACHE
    with _INDEX_LOCK:
        _INDEX_LRU.clear()
    with _LOCALITY_LOCK:
        _LOCALITY_CACHE = None


def _location_code_index_root() -> Path:
    configured = getattr(settings, "LOCATION_CODES_INDEX_DIR", None) or os.environ.get(
        "LOCATION_CODES_INDEX_DIR"
    )
    if configured:
        return Path(str(configured))
    return Path(str(DATA_DIR)) / "location_codes_index"


def _atomic_write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=".lc_", suffix=".json", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, ensure_ascii=False, separators=(",", ":"))
        os.replace(tmp_name, path)
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def _slug(val: str | None) -> str:
    txt = str(val or "").strip()
    return valid_gee_text(txt.lower()) if txt else ""


def _lru_get(key):
    with _INDEX_LOCK:
        val = _INDEX_LRU.get(key)
        if val is not None:
            _INDEX_LRU.move_to_end(key)
        return val


def _lru_set(key, val):
    with _INDEX_LOCK:
        _INDEX_LRU[key] = val
        _INDEX_LRU.move_to_end(key)
        while len(_INDEX_LRU) > _INDEX_LRU_MAX:
            _INDEX_LRU.popitem(last=False)


# ---------------------------------------------------------------------------
# Offline Pan-India GeoPackage (cs_admin_standard.gpkg) R-tree Fallback
# ---------------------------------------------------------------------------


def _resolve_cs_admin_gpkg_path() -> str | None:
    """Locate pan-India cs_admin_standard.gpkg if available locally."""
    configured = getattr(settings, "CS_ADMIN_STANDARD_GPKG_PATH", None)
    if configured is None:
        configured = os.environ.get("CS_ADMIN_STANDARD_GPKG_PATH")
    if configured is not None:
        cfg_str = str(configured).strip()
        if not cfg_str:
            return None
        return cfg_str if os.path.exists(cfg_str) else None

    from computing.config_loader import PROJECT_ROOT

    candidates = (
        Path(str(DATA_DIR)) / "admin-boundary" / "cs_admin_standard.gpkg",
        Path(str(DATA_DIR)) / "base_resources" / "cs_admin_standard.gpkg",
        Path(str(PROJECT_ROOT)) / "data" / "admin-boundary" / "cs_admin_standard.gpkg",
        Path(str(PROJECT_ROOT)) / "data" / "base_resources" / "cs_admin_standard.gpkg",
    )
    for cand in candidates:
        if cand.exists():
            return str(cand)
    return None


def _parse_gpkg_wkb(blob: bytes | memoryview):
    """Parse a GeoPackage binary geometry blob (GP header + ISO WKB) into Shapely."""
    raw = bytes(blob)
    if len(raw) >= 8 and raw[:2] == b"GP":
        flags = raw[3]
        env_ind = (flags >> 1) & 0x07
        env_sizes = {0: 0, 1: 32, 2: 48, 3: 48, 4: 64}
        offset = 8 + env_sizes.get(env_ind, 0)
        return shapely_wkb.loads(raw[offset:])
    return shapely_wkb.loads(raw)


def _display_admin_name(raw: Any) -> str:
    txt = str(raw or "").strip()
    if not txt:
        return ""
    if txt.isupper() or txt.islower():
        return txt.title()
    return txt


def _lookup_point_in_cs_admin_gpkg(
    lat: float,
    lon: float,
    *,
    gpkg_path: str | None = None,
) -> dict | None:
    """
    Fast (~1.5 ms) offline point-in-village & admin lookup against
    ``cs_admin_standard.gpkg`` using SQLite's ``rtree_cs_admin_standard_geom``
    spatial index with zero bulk RAM footprint.
    """
    from .views import canonicalize_soi_state_name

    path = gpkg_path if gpkg_path is not None else _resolve_cs_admin_gpkg_path()
    if not path or not os.path.exists(path):
        return None

    try:
        conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=2.0)
    except Exception:
        return None

    try:
        rows = conn.execute(
            """
            SELECT s.state_name, s.district_name, s.TEHSIL, s.village_id, s.NAME, s.geom
            FROM rtree_cs_admin_standard_geom r
            JOIN cs_admin_standard s ON s.fid = r.id
            WHERE r.minx <= ? AND r.maxx >= ? AND r.miny <= ? AND r.maxy >= ?
            LIMIT 25
            """,
            (float(lon), float(lon), float(lat), float(lat)),
        ).fetchall()
    except Exception:
        return None
    finally:
        conn.close()

    if not rows:
        return None

    pt = Point(float(lon), float(lat))
    for st, dist, teh, vid, vname, gblob in rows:
        if not gblob:
            continue
        try:
            geom = _parse_gpkg_wkb(gblob)
            if geom is not None and geom.covers(pt):
                state_name = canonicalize_soi_state_name(_display_admin_name(st))
                dist_name = _display_admin_name(dist)
                teh_name = _display_admin_name(teh)
                vill_name = _display_admin_name(vname)
                return {
                    "State": state_name,
                    "District": dist_name,
                    "Tehsil": teh_name,
                    "village_id": str(vid).strip() if vid is not None else None,
                    "village_name": vill_name or None,
                    "source": "cs_admin_standard_gpkg",
                }
        except Exception:
            continue
    return None


def _load_or_build_gpkg_locality_rows(gpkg_path: str) -> tuple[Any, list[tuple[str, str, str, float, float]]] | None:
    """Load or build & atomically cache tehsil centroids from cs_admin_standard.gpkg."""
    from .batch_lookup import _file_sig
    from .views import canonicalize_soi_state_name

    sig = _file_sig(gpkg_path)
    if sig is None:
        return None

    cache_path = _location_code_index_root() / "soi_locality_centroids.json"
    sig_meta = {"path": str(sig[0]), "mtime_ns": int(sig[1]), "size": int(sig[2])}
    if cache_path.exists():
        try:
            raw = json.loads(cache_path.read_text(encoding="utf-8"))
            if isinstance(raw, dict) and raw.get("source") == sig_meta and isinstance(raw.get("rows"), list):
                rows = [
                    (str(r[0]), str(r[1]), str(r[2]), float(r[3]), float(r[4]))
                    for r in raw["rows"]
                    if isinstance(r, (list, tuple)) and len(r) == 5
                ]
                return ("gpkg", sig), rows
        except Exception:
            pass

    try:
        conn = sqlite3.connect(f"file:{gpkg_path}?mode=ro", uri=True, timeout=5.0)
    except Exception:
        return None

    try:
        raw_rows = conn.execute(
            """
            SELECT s.state_name, s.district_name, s.TEHSIL,
                   AVG((r.miny + r.maxy) * 0.5) AS lat,
                   AVG((r.minx + r.maxx) * 0.5) AS lon
            FROM cs_admin_standard s
            JOIN rtree_cs_admin_standard_geom r ON s.fid = r.id
            WHERE s.state_name IS NOT NULL AND s.district_name IS NOT NULL AND s.TEHSIL IS NOT NULL
            GROUP BY s.state_name, s.district_name, s.TEHSIL
            """
        ).fetchall()
    except Exception:
        return None
    finally:
        conn.close()

    rows: list[tuple[str, str, str, float, float]] = []
    for st, dist, teh, lat, lon in raw_rows:
        st_c = canonicalize_soi_state_name(_display_admin_name(st))
        dist_c = _display_admin_name(dist)
        teh_c = _display_admin_name(teh)
        if not (st_c and dist_c and teh_c):
            continue
        try:
            f_lat, f_lon = float(lat), float(lon)
        except (TypeError, ValueError):
            continue
        if math.isfinite(f_lat) and math.isfinite(f_lon):
            rows.append((st_c, dist_c, teh_c, round(f_lat, 6), round(f_lon, 6)))

    try:
        _atomic_write_json(cache_path, {"source": sig_meta, "rows": rows})
    except Exception:
        pass
    return ("gpkg", sig), rows


def _populate_locality_maps(
    rows: list[tuple[str, str, str, float, float]]
) -> tuple[dict[str, tuple[float, float, str]], dict[str, tuple[float, float, str]], list[str]]:
    exact_map: dict[str, tuple[float, float, str]] = {}
    slug_map: dict[str, tuple[float, float, str]] = {}
    district_accum: dict[tuple[str, str], list[tuple[float, float, str, str]]] = {}
    state_accum: dict[str, list[tuple[float, float, str]]] = {}

    for st, dist, teh, lat, lon in rows:
        label_ts = f"{teh}, {st}"
        label_tds = f"{teh}, {dist}, {st}"
        entry = (lat, lon, label_ts)

        for key in (
            label_tds.lower(),
            label_ts.lower(),
            f"{teh}, {dist}".lower(),
        ):
            exact_map.setdefault(key, entry)
        exact_map.setdefault(teh.lower(), entry)

        st_s, dist_s, teh_s = _slug(st), _slug(dist), _slug(teh)
        slug_map.setdefault(f"{teh_s}|{dist_s}|{st_s}", entry)
        slug_map.setdefault(f"{teh_s}|{st_s}", entry)
        slug_map.setdefault(f"{teh_s}|{dist_s}", entry)
        slug_map.setdefault(teh_s, entry)

        district_accum.setdefault((dist_s, st_s), []).append((lat, lon, dist, st))
        state_accum.setdefault(st_s, []).append((lat, lon, st))

    for (dist_s, st_s), pts in district_accum.items():
        avg_lat = sum(p[0] for p in pts) / len(pts)
        avg_lon = sum(p[1] for p in pts) / len(pts)
        dist_disp, st_disp = pts[0][2], pts[0][3]
        entry = (avg_lat, avg_lon, f"{dist_disp}, {st_disp}")
        exact_map.setdefault(f"{dist_disp}, {st_disp}".lower(), entry)
        exact_map.setdefault(dist_disp.lower(), entry)
        slug_map.setdefault(f"{dist_s}|{st_s}", entry)
        slug_map.setdefault(dist_s, entry)

    for st_s, pts in state_accum.items():
        avg_lat = sum(p[0] for p in pts) / len(pts)
        avg_lon = sum(p[1] for p in pts) / len(pts)
        st_disp = pts[0][2]
        entry = (avg_lat, avg_lon, st_disp)
        exact_map.setdefault(st_disp.lower(), entry)
        slug_map.setdefault(st_s, entry)

    return exact_map, slug_map, list(exact_map.keys())


# ---------------------------------------------------------------------------
# Offline SOI Locality Reference & Admin Geometry Lookup
# ---------------------------------------------------------------------------


def _build_locality_index(*, soi_path: str | None = None):
    """Build and cache offline (lat, lon, label) lookup for SOI States, Districts, and Tehsils."""
    global _LOCALITY_CACHE
    from .batch_lookup import _file_sig, _load_local_soi_index, _resolve_local_soi_path

    path = soi_path if soi_path is not None else _resolve_local_soi_path()
    if path and os.path.exists(path):
        sig = ("soi", _file_sig(path))
        with _LOCALITY_LOCK:
            if _LOCALITY_CACHE is not None and _LOCALITY_CACHE[0] == sig:
                return _LOCALITY_CACHE[1:]

        loaded = _load_local_soi_index(path)
        if loaded is not None:
            _, geoms, records = loaded
            rows: list[tuple[str, str, str, float, float]] = []
            for geom, rec in zip(geoms, records):
                st = (rec.get("State") or "").strip()
                dist = (rec.get("District") or "").strip()
                teh = (rec.get("Tehsil") or "").strip()
                if not (st and dist and teh):
                    continue
                try:
                    c = geom.centroid
                    rows.append((st, dist, teh, float(c.y), float(c.x)))
                except Exception:
                    continue
            exact_map, slug_map, all_keys = _populate_locality_maps(rows)
            with _LOCALITY_LOCK:
                _LOCALITY_CACHE = (sig, exact_map, slug_map, all_keys)
            return exact_map, slug_map, all_keys

    # Fallback: pan-India cs_admin_standard.gpkg SQLite R-tree centroids (cached to JSON)
    if soi_path is not None:
        return None
    gpkg_path = _resolve_cs_admin_gpkg_path()
    if not gpkg_path:
        return None
    gpkg_sig = ("gpkg", _file_sig(gpkg_path))
    with _LOCALITY_LOCK:
        if _LOCALITY_CACHE is not None and _LOCALITY_CACHE[0] == gpkg_sig:
            return _LOCALITY_CACHE[1:]
    loaded_gpkg = _load_or_build_gpkg_locality_rows(gpkg_path)
    if loaded_gpkg is None:
        return None
    sig, rows = loaded_gpkg
    exact_map, slug_map, all_keys = _populate_locality_maps(rows)
    with _LOCALITY_LOCK:
        _LOCALITY_CACHE = (sig, exact_map, slug_map, all_keys)
    return exact_map, slug_map, all_keys


def canonicalize_soi_admin_params(
    state: str | None = None,
    district: str | None = None,
    tehsil: str | None = None,
) -> tuple[str | None, str | None, str | None, bool, dict | None, list[dict]]:
    """
    Canonicalize & infer (state, district, tehsil) against SOI boundaries BEFORE
    filesystem/WFS lookups and BEFORE record_geography_demand().

    Returns ``(state_slug, district_slug, tehsil_slug, verified, resolution_meta, suggestions)``.
    """
    from utilities.gee_utils import valid_gee_text

    st_raw = str(state).strip() if state and str(state).strip() else None
    dt_raw = str(district).strip() if district and str(district).strip() else None
    th_raw = str(tehsil).strip() if tehsil and str(tehsil).strip() else None
    if not (st_raw or dt_raw or th_raw):
        return None, None, None, False, None, []

    raw_st_slug = valid_gee_text(st_raw.lower()) if st_raw else None
    raw_dt_slug = valid_gee_text(dt_raw.lower()) if dt_raw else None
    raw_th_slug = valid_gee_text(th_raw.lower()) if th_raw else None

    try:
        from utilities.fuzzy_search import resolve_admin_hierarchy_fuzzy

        res = resolve_admin_hierarchy_fuzzy(
            state=st_raw,
            district=dt_raw,
            tehsil=th_raw,
            source="soi",
        )
    except Exception:
        return raw_st_slug, raw_dt_slug, raw_th_slug, False, None, []

    if not res.get("resolved"):
        return raw_st_slug, raw_dt_slug, raw_th_slug, False, None, list(res.get("suggestions") or [])

    canon_st = res.get("soi_state") or res.get("state") or st_raw
    canon_dt = res.get("soi_district") or res.get("district") or dt_raw
    canon_th = res.get("soi_tehsil") or res.get("tehsil") or th_raw

    def _compact(val: str | None) -> str:
        return re.sub(r"[^a-z0-9]+", "", str(val or "").lower())

    # Preserve caller's word spacing when letters already match canonical (e.g. 'Sant Kabir Nagar' vs 'SANTKABIRNAGAR')
    use_st = st_raw if (st_raw and canon_st and _compact(st_raw) == _compact(canon_st)) else canon_st
    use_dt = dt_raw if (dt_raw and canon_dt and _compact(dt_raw) == _compact(canon_dt)) else canon_dt
    use_th = th_raw if (th_raw and canon_th and _compact(th_raw) == _compact(canon_th)) else canon_th

    st_slug = valid_gee_text(str(use_st).lower()) if use_st else raw_st_slug
    dt_slug = valid_gee_text(str(use_dt).lower()) if use_dt else raw_dt_slug
    th_slug = valid_gee_text(str(use_th).lower()) if use_th else raw_th_slug

    changed = (
        (st_slug != raw_st_slug)
        or (dt_slug != raw_dt_slug)
        or (th_slug != raw_th_slug)
    )
    meta = (
        {
            "requested": {"state": st_raw, "district": dt_raw, "tehsil": th_raw},
            "canonical": {"state": use_st, "district": use_dt, "tehsil": use_th},
            "canonical_slugs": {"state": st_slug, "district": dt_slug, "tehsil": th_slug},
            "method": res.get("method"),
            "confidence": res.get("confidence"),
        }
        if changed
        else None
    )
    return st_slug, dt_slug, th_slug, True, meta, []


def resolve_locality_reference(
    locality_text: str,
    *,
    soi_path: str | None = None,
) -> tuple[float, float, str] | None:
    """
    Resolve a human place phrase (e.g. 'Mandalgarh, Rajasthan', 'Anantapur, AP',
    'Kurseong', '110001', 'Bhim Bujurg, Bhagalpur', or 'CS-MWS:12_1001') offline
    to ``(ref_lat, ref_lon, label)``.
    """
    raw = str(locality_text or "").strip()
    if not raw:
        return None

    built = _build_locality_index(soi_path=soi_path)
    exact_map, slug_map, all_keys = built if built is not None else ({}, {}, [])

    lower = raw.lower()
    if lower in exact_map:
        return exact_map[lower]

    parts = [p.strip() for p in raw.split(",") if p.strip()]
    # Strip trailing 'india' if user pasted a full country suffix.
    if len(parts) > 1 and parts[-1].lower() == "india":
        parts = parts[:-1]

    joined_lower = ", ".join(parts).lower()
    if joined_lower in exact_map:
        return exact_map[joined_lower]

    slug_key = "|".join(_slug(p) for p in parts if _slug(p))
    if slug_key in slug_map:
        return slug_map[slug_key]

    # Pan-India fuzzy search BEFORE discarding leading village/tehsil tokens,
    # so inputs like 'Bhim Bujurg, Bhagalpur' or 'Kurseong' resolve to the specific
    # village/tehsil rather than falling back to the whole parent district.
    if soi_path is None:
        try:
            from utilities.fuzzy_search import search_anything

            res = search_anything(
                raw,
                limit=5,
                include_codes=False,
                include_nearby=False,
            )
            cands = [
                r
                for r in (res.get("results") or [])
                if r.get("entity_type") in {"tehsil", "district", "state", "gram_panchayat", "village", "pincode", "mws", "waterbody"}
            ]
            for cand in cands:
                mm = cand.get("match_meta") or {}
                c = cand.get("centroid")
                if not c or c.get("lat") is None or c.get("lon") is None:
                    continue
                if mm.get("confidence") in {"exact", "high"} or mm.get("tier") == "id_exact":
                    lbl = str(cand.get("display_title") or cand.get("name") or raw)
                    return float(c["lat"]), float(c["lon"]), lbl
        except Exception:
            pass

    # Try dropping leading village/locality token when user writes 'Village, Tehsil, State'
    # or when running isolated synthetic soi_path tests.
    if len(parts) >= 3:
        tail_key = "|".join(_slug(p) for p in parts[-2:])
        if tail_key in slug_map:
            return slug_map[tail_key]
        mid_tail = "|".join(_slug(p) for p in parts[1:])
        if mid_tail in slug_map:
            return slug_map[mid_tail]

    for part in parts:
        ps = _slug(part)
        if ps in slug_map:
            return slug_map[ps]

    if all_keys:
        close = difflib.get_close_matches(joined_lower, all_keys, n=1, cutoff=0.72)
        if close:
            return exact_map[close[0]]
    return None


def get_tehsil_reference_point(
    state: str | None,
    district: str | None,
    tehsil: str | None,
    *,
    soi_path: str | None = None,
) -> tuple[float, float, str] | None:
    """Return offline reference centroid (lat, lon, label) for a Tehsil/District/State."""
    parts = [p for p in (tehsil, district, state) if p and str(p).strip()]
    if not parts:
        return None
    return resolve_locality_reference(", ".join(parts), soi_path=soi_path)


def get_soi_admin_geometry(
    *,
    entity_type: str,
    state: str,
    district: str | None = None,
    tehsil: str | None = None,
    soi_path: str | None = None,
):
    """Return dissolved Shapely geometry and canonical display labels for an SOI State/District/Tehsil."""
    from .batch_lookup import _load_local_soi_index, _resolve_local_soi_path

    path = soi_path if soi_path is not None else _resolve_local_soi_path()
    if not path or not os.path.exists(path):
        return None, None
    loaded = _load_local_soi_index(path)
    if loaded is None:
        return None, None

    _, geoms, records = loaded
    st_target = _slug(state)
    dist_target = _slug(district)
    teh_target = _slug(tehsil)

    matched_geoms = []
    meta = {}
    for geom, rec in zip(geoms, records):
        if _slug(rec.get("State")) != st_target:
            continue
        if entity_type in ("district", "tehsil") and dist_target:
            if _slug(rec.get("District")) != dist_target:
                continue
        if entity_type == "tehsil" and teh_target:
            if _slug(rec.get("Tehsil")) != teh_target:
                continue
        matched_geoms.append(geom)
        if not meta:
            meta = dict(rec)

    if not matched_geoms:
        return None, None
    combined = matched_geoms[0] if len(matched_geoms) == 1 else unary_union(matched_geoms)
    return combined, meta


# ---------------------------------------------------------------------------
# Persistent Write-Through Index (LRU + Disk + Optional PostgreSQL ORM)
# ---------------------------------------------------------------------------


def _disk_entity_index_path(
    state_slug: str, district_slug: str, tehsil_slug: str, entity_type: str
) -> Path:
    st = state_slug or "_global"
    dist = district_slug or "_all"
    teh = tehsil_slug or "_all"
    return _location_code_index_root() / st / dist / f"{teh}_{entity_type}.json"


def _persist_entity_code_to_db(
    *,
    entity_type: str,
    entity_id: str,
    entity_name: str,
    state_slug: str,
    district_slug: str,
    tehsil_slug: str,
    bundle: dict,
) -> bool:
    """Write-through to SpatialEntityCodeIndex if the database is writable in this context."""
    try:
        from .models import SpatialEntityCodeIndex

        anchor = bundle.get("anchor") or {}
        lat = float(anchor.get("latitude", 0.0))
        lon = float(anchor.get("longitude", 0.0))
        enclosing = bundle.get("enclosing") or {}
        SpatialEntityCodeIndex.objects.update_or_create(
            entity_type=entity_type,
            entity_id=str(entity_id),
            state_slug=state_slug,
            district_slug=district_slug,
            tehsil_slug=tehsil_slug,
            defaults={
                "entity_name": str(entity_name or "")[:255],
                "anchor_lat": lat,
                "anchor_lon": lon,
                "area_ha": bundle.get("area_ha"),
                "olc_code": str(bundle.get("olc") or "")[:20],
                "olc_locality": str(bundle.get("olc_locality") or "")[:255],
                "digipin_code": bundle.get("digipin"),
                "enclosing_olc": enclosing.get("olc"),
                "enclosing_digipin": enclosing.get("digipin"),
                "core_stack_code": str(bundle.get("core_stack_code") or "")[:160],
                "human_phrase": str(bundle.get("human_phrase") or "")[:512],
                "codes_payload": bundle,
            },
        )
        return True
    except Exception:
        # Silently fall back to disk/LRU when running under SimpleTestCase or read-only DB.
        return False


def load_cached_tehsil_entity_codes(
    state_slug: str,
    district_slug: str,
    tehsil_slug: str,
    entity_type: str,
) -> dict[str, dict] | None:
    """Load precomputed entity_id -> location_codes map from LRU or disk index."""
    cache_key = ("idx", state_slug, district_slug, tehsil_slug, entity_type)
    cached = _lru_get(cache_key)
    if cached is not None:
        return cached
    path = _disk_entity_index_path(state_slug, district_slug, tehsil_slug, entity_type)
    if not path.exists():
        return None
    try:
        with open(path, "r", encoding="utf-8") as fh:
            data = json.load(fh)
        if isinstance(data, dict):
            _lru_set(cache_key, data)
            return data
    except Exception:
        return None
    return None


def save_tehsil_entity_codes(
    state_slug: str,
    district_slug: str,
    tehsil_slug: str,
    entity_type: str,
    entries: dict[str, dict],
    *,
    persist_db: bool = True,
) -> None:
    """Atomically write entity_id -> location_codes bundle map to LRU, disk, and optionally DB."""
    cache_key = ("idx", state_slug, district_slug, tehsil_slug, entity_type)
    existing = load_cached_tehsil_entity_codes(
        state_slug, district_slug, tehsil_slug, entity_type
    )
    merged = dict(existing or {})
    merged.update(entries)
    _lru_set(cache_key, merged)
    path = _disk_entity_index_path(state_slug, district_slug, tehsil_slug, entity_type)
    try:
        _atomic_write_json(path, merged)
    except Exception:
        pass

    if persist_db:
        for eid, bundle in entries.items():
            _persist_entity_code_to_db(
                entity_type=entity_type,
                entity_id=str(eid),
                entity_name=str(bundle.get("_entity_name") or ""),
                state_slug=state_slug,
                district_slug=district_slug,
                tehsil_slug=tehsil_slug,
                bundle=bundle,
            )


# ---------------------------------------------------------------------------
# Demand-Driven Auto-Precompute Queue (DB + Disk Fallback)
# ---------------------------------------------------------------------------


def _demand_ledger_path() -> Path:
    return _location_code_index_root() / "demand_queue.json"


def _read_disk_demand_ledger() -> dict[str, dict]:
    path = _demand_ledger_path()
    if not path.exists():
        return {}
    try:
        with open(path, "r", encoding="utf-8") as fh:
            data = json.load(fh)
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _write_disk_demand_ledger(ledger: dict[str, dict]) -> None:
    try:
        _atomic_write_json(_demand_ledger_path(), ledger)
    except Exception:
        pass


def record_geography_demand(
    state: str | None,
    district: str | None = None,
    tehsil: str | None = None,
    *,
    artifact_type: str = "location_codes",
    sample_query: dict | None = None,
    trigger_async: bool = True,
) -> dict:
    """
    Record that a caller requested a geography whose precomputed data was not yet
    ready. Updates both the database queue (when available) and the local disk
    demand ledger, and optionally triggers an asynchronous Celery precompute task
    without blocking the request.
    """
    st_name = str(state or "").strip()
    dist_name = str(district or "").strip()
    teh_name = str(tehsil or "").strip()
    st_s, dist_s, teh_s = _slug(st_name), _slug(dist_name), _slug(teh_name)
    if not st_s:
        return {"recorded": False, "reason": "missing_state"}

    now_iso = datetime.now(dt_timezone.utc).isoformat()
    sample = dict(sample_query or {})
    key = f"{st_s}|{dist_s}|{teh_s}|{artifact_type}"

    # 1. Disk demand ledger (always works, including stateless / SimpleTestCase)
    with _DEMAND_LOCK:
        ledger = _read_disk_demand_ledger()
        entry = ledger.get(key)
        if entry is None:
            entry = {
                "state": st_name,
                "district": dist_name,
                "tehsil": teh_name,
                "state_slug": st_s,
                "district_slug": dist_s,
                "tehsil_slug": teh_s,
                "artifact_type": artifact_type,
                "status": "queued",
                "request_count": 1,
                "sample_query": sample,
                "first_requested_at": now_iso,
                "last_requested_at": now_iso,
                "completed_at": None,
                "error_message": "",
            }
        else:
            entry["request_count"] = int(entry.get("request_count") or 0) + 1
            entry["last_requested_at"] = now_iso
            if sample:
                entry["sample_query"] = sample
            if entry.get("status") in ("failed", "needs_upstream_layer"):
                entry["status"] = "queued"
        ledger[key] = entry
        _write_disk_demand_ledger(ledger)

    # 2. Database persistence (best effort)
    db_recorded = False
    try:
        from django.db.models import F
        from .models import GeographyPrecomputeRequest

        obj, created = GeographyPrecomputeRequest.objects.get_or_create(
            state_slug=st_s,
            district_slug=dist_s,
            tehsil_slug=teh_s,
            artifact_type=artifact_type,
            defaults={
                "state_name": st_name[:128],
                "district_name": dist_name[:128],
                "tehsil_name": teh_name[:128],
                "status": "queued",
                "request_count": 1,
                "sample_query": sample,
            },
        )
        if not created:
            update_kwargs: dict[str, Any] = {
                "request_count": F("request_count") + 1,
            }
            if sample:
                update_kwargs["sample_query"] = sample
            if obj.status in ("failed", "needs_upstream_layer"):
                update_kwargs["status"] = "queued"
            GeographyPrecomputeRequest.objects.filter(pk=obj.pk).update(**update_kwargs)
        db_recorded = True
    except Exception:
        pass

    # 3. Non-blocking async Celery dispatch for location_codes when enabled
    async_dispatched = False
    if (
        trigger_async
        and artifact_type == "location_codes"
        and dist_s
        and teh_s
        and getattr(settings, "LOCATION_CODE_ASYNC_DISPATCH", False)
    ):
        try:
            from .tasks import precompute_tehsil_location_codes_task

            precompute_tehsil_location_codes_task.apply_async(
                kwargs={
                    "state": st_name,
                    "district": dist_name,
                    "tehsil": teh_name,
                },
                retry=False,
            )
            async_dispatched = True
        except Exception:
            async_dispatched = False

    return {
        "recorded": True,
        "db_recorded": db_recorded,
        "async_dispatched": async_dispatched,
        "artifact_type": artifact_type,
        "status": entry["status"],
        "request_count": entry["request_count"],
    }


def mark_geography_demand_status(
    state: str,
    district: str,
    tehsil: str,
    *,
    artifact_type: str = "location_codes",
    new_status: str = "ready",
    error_message: str = "",
) -> None:
    """Update status on both the disk demand ledger and DB GeographyPrecomputeRequest."""
    st_s, dist_s, teh_s = _slug(state), _slug(district), _slug(tehsil)
    key = f"{st_s}|{dist_s}|{teh_s}|{artifact_type}"
    now = datetime.now(dt_timezone.utc)
    now_iso = now.isoformat()

    with _DEMAND_LOCK:
        ledger = _read_disk_demand_ledger()
        if key in ledger:
            ledger[key]["status"] = new_status
            ledger[key]["error_message"] = error_message
            if new_status == "ready":
                ledger[key]["completed_at"] = now_iso
            _write_disk_demand_ledger(ledger)

    try:
        from .models import GeographyPrecomputeRequest

        upd = {"status": new_status, "error_message": error_message}
        if new_status == "ready":
            upd["completed_at"] = now
        GeographyPrecomputeRequest.objects.filter(
            state_slug=st_s,
            district_slug=dist_s,
            tehsil_slug=teh_s,
            artifact_type=artifact_type,
        ).update(**upd)
    except Exception:
        pass


def get_precompute_recommendations(
    *,
    state: str | None = None,
    status_filter: str | None = None,
    artifact_type: str | None = None,
    limit: int = 100,
) -> dict:
    """Return ranked geographies where callers hit unprecomputed data."""
    st_filter = _slug(state) if state else ""
    items_by_key: dict[str, dict] = {}

    # Load from disk ledger first
    with _DEMAND_LOCK:
        for key, row in _read_disk_demand_ledger().items():
            items_by_key[key] = dict(row)

    # Overlay fresher DB rows when available
    try:
        from .models import GeographyPrecomputeRequest

        qs = GeographyPrecomputeRequest.objects.all()
        if st_filter:
            qs = qs.filter(state_slug=st_filter)
        if status_filter:
            qs = qs.filter(status=status_filter)
        if artifact_type:
            qs = qs.filter(artifact_type=artifact_type)
        for obj in qs[: max(limit * 2, 200)]:
            key = f"{obj.state_slug}|{obj.district_slug}|{obj.tehsil_slug}|{obj.artifact_type}"
            items_by_key[key] = {
                "state": obj.state_name,
                "district": obj.district_name,
                "tehsil": obj.tehsil_name,
                "state_slug": obj.state_slug,
                "district_slug": obj.district_slug,
                "tehsil_slug": obj.tehsil_slug,
                "artifact_type": obj.artifact_type,
                "status": obj.status,
                "request_count": obj.request_count,
                "sample_query": obj.sample_query,
                "first_requested_at": (
                    obj.first_requested_at.isoformat() if obj.first_requested_at else None
                ),
                "last_requested_at": (
                    obj.last_requested_at.isoformat() if obj.last_requested_at else None
                ),
                "completed_at": (
                    obj.completed_at.isoformat() if obj.completed_at else None
                ),
                "error_message": obj.error_message,
            }
    except Exception:
        pass

    filtered = []
    for row in items_by_key.values():
        if st_filter and row.get("state_slug") != st_filter:
            continue
        if status_filter and row.get("status") != status_filter:
            continue
        if artifact_type and row.get("artifact_type") != artifact_type:
            continue
        filtered.append(row)

    filtered.sort(
        key=lambda r: (
            -int(r.get("request_count") or 0),
            str(r.get("first_requested_at") or ""),
        )
    )
    return {
        "total_recommendations": len(filtered),
        "returned_count": min(len(filtered), int(limit)),
        "recommendations": filtered[: int(limit)],
    }


# ---------------------------------------------------------------------------
# Unified Request Coordinate / Code Parsing
# ---------------------------------------------------------------------------


def resolve_request_coordinates(
    params_or_item: Any,
    *,
    soi_path: str | None = None,
) -> tuple[float | None, float | None, ResolvedCodeInput | None, str | None, str | None]:
    """
    Extract (lat, lon, parsed_code, error_msg, error_code) from either Django
    ``request.query_params`` or a dict item in a batch POST body.

    Accepts:
    - ``latitude`` & ``longitude`` (or ``lat`` & ``lon``)
    - ``code`` / ``olc`` / ``plus_code`` / ``digipin`` / ``location_code``
    """
    getter = params_or_item.get

    code_raw = None
    for key in ("code", "location_code", "olc", "plus_code", "digipin"):
        val = getter(key)
        if val is not None and str(val).strip():
            code_raw = str(val).strip()
            break

    lat_raw = getter("latitude")
    if lat_raw is None:
        lat_raw = getter("lat")
    lon_raw = getter("longitude")
    if lon_raw is None:
        lon_raw = getter("lon")

    if lat_raw is not None and lon_raw is not None and str(lat_raw).strip() != "" and str(lon_raw).strip() != "":
        try:
            lat = float(lat_raw)
            lon = float(lon_raw)
        except (TypeError, ValueError):
            return (
                None,
                None,
                None,
                "Latitude and longitude must be valid numbers(float).",
                "INVALID_COORDINATES",
            )
        if not (
            math.isfinite(lat)
            and math.isfinite(lon)
            and -90.0 <= lat <= 90.0
            and -180.0 <= lon <= 180.0
        ):
            return (
                None,
                None,
                None,
                "Latitude must be between -90 and 90, longitude must be between -180 and 180.",
                "INVALID_COORDINATES",
            )
        return lat, lon, None, None, None

    if code_raw is not None:
        try:
            parsed = parse_location_code_input(
                code_raw,
                locality_resolver=lambda loc: resolve_locality_reference(
                    loc, soi_path=soi_path
                ),
            )
            return parsed.latitude, parsed.longitude, parsed, None, None
        except ValueError as exc:
            return None, None, None, str(exc), "INVALID_LOCATION_CODE"

    return (
        None,
        None,
        None,
        "Provide either 'latitude' and 'longitude', or a location 'code' (OLC/Plus Code or DIGIPIN).",
        "MISSING_COORDINATES",
    )


# ---------------------------------------------------------------------------
# Entity Encoding, GeoJSON Enrichment, & Tehsil Precomputation
# ---------------------------------------------------------------------------


def build_point_codes_with_admin(
    lat: float,
    lon: float,
    *,
    admin_details: dict | None = None,
    entity_type: str | None = None,
    entity_id: str | int | None = None,
    entity_name: str | None = None,
    village: str | None = None,
    precise: bool = False,
    soi_path: str | None = None,
) -> dict:
    """Build point location_codes enriched with offline SOI locality shortening."""
    st = (admin_details or {}).get("State") or (admin_details or {}).get("state")
    dist = (admin_details or {}).get("District") or (admin_details or {}).get("district")
    teh = (admin_details or {}).get("Tehsil") or (admin_details or {}).get("tehsil")

    ref_lat = ref_lon = ref_label = None
    ref = get_tehsil_reference_point(st, dist, teh, soi_path=soi_path)
    if ref is not None:
        ref_lat, ref_lon, ref_label = ref

    return build_point_location_codes(
        lat,
        lon,
        entity_type=entity_type,
        entity_id=entity_id,
        entity_name=entity_name,
        state=st,
        district=dist,
        tehsil=teh,
        village=village,
        ref_lat=ref_lat,
        ref_lon=ref_lon,
        ref_locality=ref_label,
        ref_landmark_lat=ref_lat if not village else None,
        ref_landmark_lon=ref_lon if not village else None,
        ref_landmark_name=teh if (teh and not village) else None,
        precise=precise,
    )


def enrich_geojson_with_location_codes(
    geojson: dict,
    *,
    entity_type: str,
    state: str | None = None,
    district: str | None = None,
    tehsil: str | None = None,
    include_full_coverage: bool = False,
    requested_olc_resolutions: list[int] | None = None,
    requested_digipin_levels: list[int] | None = None,
    adaptive: bool = True,
    max_cells: int = 32,
    write_through: bool = True,
    soi_path: str | None = None,
) -> dict:
    """Attach ``location_codes`` into each feature's properties in a GeoJSON FeatureCollection."""
    if not isinstance(geojson, dict):
        return geojson
    features = geojson.get("features")
    if not isinstance(features, list):
        return geojson

    st_s, dist_s, teh_s = _slug(state), _slug(district), _slug(tehsil)
    ref = get_tehsil_reference_point(state, district, tehsil, soi_path=soi_path)
    ref_lat, ref_lon, ref_label = ref if ref else (None, None, None)

    cached_map = (
        load_cached_tehsil_entity_codes(st_s, dist_s, teh_s, entity_type)
        if (st_s and dist_s and teh_s and not requested_olc_resolutions and not requested_digipin_levels)
        else None
    )

    to_persist: dict[str, dict] = {}
    out_features = []
    for idx, feat in enumerate(features):
        if not isinstance(feat, dict):
            out_features.append(feat)
            continue
        props = dict(feat.get("properties") or {})
        raw_geom = feat.get("geometry")
        eid = (
            props.get("uid")
            or props.get("UID")
            or props.get("wb_id")
            or props.get("mws_id")
            or props.get("village_id")
            or props.get("vill_id")
            or props.get("VILL_ID")
            or props.get("id")
            or str(idx)
        )
        eid_str = str(eid).strip()
        ename = (
            props.get("vill_name")
            or props.get("VILL_NAME")
            or props.get("village_name")
            or props.get("waterbody_name")
            or props.get("water_body_name")
            or props.get("water_body_loc_name")
            or props.get("TEHSIL")
            or props.get("tehsil_name")
            or None
        )

        codes_bundle = None
        if cached_map and eid_str in cached_map:
            cached_entry = cached_map[eid_str]
            if (not include_full_coverage) or ("coverage" in cached_entry):
                codes_bundle = cached_entry

        if codes_bundle is None and raw_geom:
            try:
                geom = coerce_shapely_geometry(raw_geom)
                if geom is not None:
                    codes_bundle = build_polygon_location_codes(
                        geom,
                        include_full_coverage=include_full_coverage,
                        requested_olc_resolutions=requested_olc_resolutions,
                        requested_digipin_levels=requested_digipin_levels,
                        adaptive=adaptive,
                        max_cells=max_cells,
                        entity_type=entity_type,
                        entity_id=eid_str,
                        entity_name=ename,
                        state=state,
                        district=district,
                        tehsil=tehsil,
                        village=ename if entity_type == "village" else None,
                        ref_lat=ref_lat,
                        ref_lon=ref_lon,
                        ref_locality=ref_label,
                    )
                    if write_through and st_s and dist_s and teh_s:
                        to_persist[eid_str] = codes_bundle
            except Exception:
                codes_bundle = None

        if codes_bundle is not None:
            props["location_codes"] = codes_bundle

        out_features.append({**feat, "properties": props})

    if to_persist and write_through and st_s and dist_s and teh_s:
        save_tehsil_entity_codes(
            st_s, dist_s, teh_s, entity_type, to_persist, persist_db=True
        )

    return {**geojson, "features": out_features}


def precompute_tehsil_location_codes(
    state: str,
    district: str,
    tehsil: str,
    *,
    soi_path: str | None = None,
    max_cells: int = 64,
) -> dict:
    """
    Precompute and persist full multi-resolution OLC + DIGIPIN bundles for a
    tehsil's SOI boundary, MWS polygons, Village polygons, and Waterbodies.
    """
    st_s, dist_s, teh_s = _slug(state), _slug(district), _slug(tehsil)
    stats: dict[str, Any] = {
        "state": state,
        "district": district,
        "tehsil": tehsil,
        "tehsil_indexed": 0,
        "mws_indexed": 0,
        "villages_indexed": 0,
        "waterbodies_indexed": 0,
        "warnings": [],
    }

    # 1. Tehsil SOI polygon
    try:
        teh_geom, meta = get_soi_admin_geometry(
            entity_type="tehsil",
            state=state,
            district=district,
            tehsil=tehsil,
            soi_path=soi_path,
        )
        if teh_geom is not None:
            anchor_lat, anchor_lon, _ = interior_anchor_point(teh_geom)
            teh_bundle = build_polygon_location_codes(
                teh_geom,
                include_full_coverage=True,
                adaptive=True,
                max_cells=max_cells,
                entity_type="tehsil",
                entity_id=f"{st_s}.{dist_s}.{teh_s}",
                entity_name=(meta or {}).get("Tehsil") or tehsil,
                state=(meta or {}).get("State") or state,
                district=(meta or {}).get("District") or district,
                tehsil=(meta or {}).get("Tehsil") or tehsil,
                ref_lat=anchor_lat,
                ref_lon=anchor_lon,
                ref_locality=f"{(meta or {}).get('Tehsil') or tehsil}, {(meta or {}).get('State') or state}",
            )
            save_tehsil_entity_codes(
                st_s,
                dist_s,
                teh_s,
                "tehsil",
                {f"{st_s}.{dist_s}.{teh_s}": teh_bundle},
                persist_db=True,
            )
            stats["tehsil_indexed"] = 1
    except Exception as exc:
        stats["warnings"].append(f"tehsil: {exc}")

    # 2. MWS polygons
    try:
        from .views import get_mws_geometries_data

        ok, mws_fc = get_mws_geometries_data(st_s, dist_s, teh_s)
        if ok and isinstance(mws_fc, dict) and mws_fc.get("features"):
            enriched = enrich_geojson_with_location_codes(
                mws_fc,
                entity_type="mws",
                state=state,
                district=district,
                tehsil=tehsil,
                include_full_coverage=True,
                adaptive=True,
                max_cells=max_cells,
                write_through=True,
                soi_path=soi_path,
            )
            stats["mws_indexed"] = len(enriched.get("features") or [])
    except Exception as exc:
        stats["warnings"].append(f"mws: {exc}")

    # 3. Village polygons
    try:
        from .views import get_village_geometries_data

        ok, vill_fc = get_village_geometries_data(st_s, dist_s, teh_s)
        if ok and isinstance(vill_fc, dict) and vill_fc.get("features"):
            enriched = enrich_geojson_with_location_codes(
                vill_fc,
                entity_type="village",
                state=state,
                district=district,
                tehsil=tehsil,
                include_full_coverage=True,
                adaptive=True,
                max_cells=max_cells,
                write_through=True,
                soi_path=soi_path,
            )
            stats["villages_indexed"] = len(enriched.get("features") or [])
    except Exception as exc:
        stats["warnings"].append(f"village: {exc}")

    # 4. Surface Waterbodies
    try:
        from waterrejuvenation.utils import get_waterbody_geometries_data

        wb_fc = get_waterbody_geometries_data(
            state=state,
            district=district,
            block=tehsil,
            layer="waterbody",
            max_features=10000,
        )
        if isinstance(wb_fc, dict) and wb_fc.get("features"):
            enriched = enrich_geojson_with_location_codes(
                wb_fc,
                entity_type="waterbody",
                state=state,
                district=district,
                tehsil=tehsil,
                include_full_coverage=True,
                adaptive=True,
                max_cells=min(max_cells, 32),
                write_through=True,
                soi_path=soi_path,
            )
            stats["waterbodies_indexed"] = len(enriched.get("features") or [])
    except Exception as exc:
        stats["warnings"].append(f"waterbodies: {exc}")

    total_indexed = (
        stats["tehsil_indexed"]
        + stats["mws_indexed"]
        + stats["villages_indexed"]
        + stats["waterbodies_indexed"]
    )
    if total_indexed > 0:
        mark_geography_demand_status(
            state, district, tehsil, artifact_type="location_codes", new_status="ready"
        )
    else:
        mark_geography_demand_status(
            state,
            district,
            tehsil,
            artifact_type="location_codes",
            new_status="needs_upstream_layer",
            error_message="; ".join(stats["warnings"]),
        )
    return stats


def process_geography_demand_queue(*, max_items: int = 50, soi_path: str | None = None) -> dict:
    """Drain queued ``location_codes`` demand requests ordered by hit count & age."""
    recs = get_precompute_recommendations(
        status_filter="queued",
        artifact_type="location_codes",
        limit=max_items,
    )["recommendations"]

    processed = []
    for row in recs:
        st, dist, teh = row.get("state"), row.get("district"), row.get("tehsil")
        if not (st and dist and teh):
            continue
        mark_geography_demand_status(
            st, dist, teh, artifact_type="location_codes", new_status="processing"
        )
        try:
            res = precompute_tehsil_location_codes(st, dist, teh, soi_path=soi_path)
            processed.append(res)
        except Exception as exc:
            mark_geography_demand_status(
                st,
                dist,
                teh,
                artifact_type="location_codes",
                new_status="failed",
                error_message=str(exc),
            )
            processed.append({"state": st, "district": dist, "tehsil": teh, "error": str(exc)})
    return {
        "processed_count": len(processed),
        "processed": processed,
    }


def encode_entity_location_codes(
    *,
    entity_type: str,
    state: str | None = None,
    district: str | None = None,
    tehsil: str | None = None,
    entity_id: str | None = None,
    basin: str | None = None,
    sub_basin: str | None = None,
    olc_resolutions: list[int] | None = None,
    digipin_levels: list[int] | None = None,
    adaptive: bool = True,
    max_cells: int = 64,
    soi_path: str | None = None,
) -> tuple[dict | None, str | None, str | None, int]:
    """Resolve a named CoRE Stack entity geometry and return its multi-resolution location codes."""
    etype = str(entity_type or "").strip().lower()
    st_s, dist_s, teh_s = _slug(state), _slug(district), _slug(tehsil)

    if etype in ("state", "district", "tehsil", "block"):
        norm_type = "tehsil" if etype == "block" else etype
        if norm_type == "state" and not state:
            return None, "'state' is required for administrative entities.", "MISSING_PARAM", 400
        if norm_type == "district" and not district:
            return None, "'district' is required for district entities.", "MISSING_PARAM", 400
        if norm_type == "tehsil" and not tehsil:
            return None, "'tehsil' is required for tehsil entities.", "MISSING_PARAM", 400

        geom = None
        meta = None
        if (norm_type == "state" and state) or (norm_type == "district" and state and district) or (norm_type == "tehsil" and state and district and tehsil):
            geom, meta = get_soi_admin_geometry(
                entity_type=norm_type,
                state=state,
                district=district,
                tehsil=tehsil,
                soi_path=soi_path,
            )

        geo_verified = geom is not None
        if geom is None:
            # Try fuzzy SOI canonicalization / missing parent inference
            c_st, c_dt, c_th, geo_verified, _rmeta, _sug = canonicalize_soi_admin_params(
                state=state, district=district, tehsil=tehsil
            )
            if geo_verified:
                state = (c_st or "").replace("_", " ").title() if c_st else state
                district = (c_dt or "").replace("_", " ").title() if c_dt else district
                tehsil = (c_th or "").replace("_", " ").title() if c_th else tehsil
                st_s, dist_s, teh_s = _slug(c_st), _slug(c_dt), _slug(c_th)
                if state and (norm_type == "state" or district) and (norm_type != "tehsil" or tehsil):
                    geom, meta = get_soi_admin_geometry(
                        entity_type=norm_type,
                        state=state,
                        district=district,
                        tehsil=tehsil,
                        soi_path=soi_path,
                    )

        if geom is None:
            if geo_verified and state and (norm_type == "state" or district) and (norm_type != "tehsil" or tehsil):
                record_geography_demand(
                    state,
                    district,
                    tehsil,
                    artifact_type="location_codes",
                    sample_query={"entity_type": norm_type},
                )
            return (
                None,
                f"SOI boundary geometry not found for {norm_type}.",
                "UNKNOWN_LOCATION",
                404,
            )
        eid = ".".join(p for p in (st_s, dist_s, teh_s) if p)
        ename = (
            (meta or {}).get("Tehsil")
            if norm_type == "tehsil"
            else (meta or {}).get("District")
            if norm_type == "district"
            else (meta or {}).get("State")
        )
        anchor_lat, anchor_lon, _ = interior_anchor_point(geom)
        codes = build_polygon_location_codes(
            geom,
            include_full_coverage=True,
            requested_olc_resolutions=olc_resolutions,
            requested_digipin_levels=digipin_levels,
            adaptive=adaptive,
            max_cells=max_cells,
            entity_type=norm_type,
            entity_id=eid,
            entity_name=ename,
            state=(meta or {}).get("State") or state,
            district=(meta or {}).get("District") or district,
            tehsil=(meta or {}).get("Tehsil") or tehsil,
            ref_lat=anchor_lat,
            ref_lon=anchor_lon,
            ref_locality=", ".join(
                p for p in (ename, (meta or {}).get("State") if norm_type != "state" else None) if p
            ),
        )
        return (
            {
                "entity_type": norm_type,
                "entity_id": eid,
                "entity_name": ename,
                "location": meta,
                "location_codes": codes,
            },
            None,
            None,
            200,
        )

    if etype == "mws":
        if not (state and district and tehsil and entity_id):
            return (
                None,
                "'state', 'district', 'tehsil', and 'entity_id' (mws_id) are required for entity_type='mws'.",
                "MISSING_PARAM",
                400,
            )
        from .views import get_mws_geometries_data

        ok, fc = get_mws_geometries_data(st_s, dist_s, teh_s)
        if not ok or not isinstance(fc, dict):
            c_st, c_dt, c_th, verified, _, _ = canonicalize_soi_admin_params(state, district, tehsil)
            if verified and c_st and c_dt and c_th and (c_st, c_dt, c_th) != (st_s, dist_s, teh_s):
                st_s, dist_s, teh_s = c_st, c_dt, c_th
                ok, fc = get_mws_geometries_data(st_s, dist_s, teh_s)
            if (not ok or not isinstance(fc, dict)) and verified:
                record_geography_demand(
                    st_s,
                    dist_s,
                    teh_s,
                    artifact_type="mws_geometries",
                    sample_query={"entity_type": "mws", "entity_id": entity_id},
                )
            if not ok or not isinstance(fc, dict):
                return None, "MWS geometries not available for this tehsil.", "DATA_NOT_GENERATED", 404
        target = None
        for feat in fc.get("features") or []:
            props = feat.get("properties") or {}
            uid = str(props.get("uid") or props.get("UID") or props.get("mws_id") or "").strip()
            if uid == str(entity_id).strip():
                target = feat
                break
        if target is None:
            return None, f"MWS '{entity_id}' not found in {tehsil}.", "MWS_NOT_FOUND", 404

        ref = get_tehsil_reference_point(state, district, tehsil, soi_path=soi_path)
        ref_lat, ref_lon, ref_label = ref if ref else (None, None, None)
        codes = build_polygon_location_codes(
            target,
            include_full_coverage=True,
            requested_olc_resolutions=olc_resolutions,
            requested_digipin_levels=digipin_levels,
            adaptive=adaptive,
            max_cells=max_cells,
            entity_type="mws",
            entity_id=str(entity_id).strip(),
            state=state,
            district=district,
            tehsil=tehsil,
            ref_lat=ref_lat,
            ref_lon=ref_lon,
            ref_locality=ref_label,
        )
        save_tehsil_entity_codes(
            st_s, dist_s, teh_s, "mws", {str(entity_id).strip(): codes}, persist_db=True
        )
        return (
            {
                "entity_type": "mws",
                "entity_id": str(entity_id).strip(),
                "location": {"State": state, "District": district, "Tehsil": tehsil},
                "location_codes": codes,
            },
            None,
            None,
            200,
        )

    if etype == "village":
        if not (state and district and tehsil and entity_id):
            return (
                None,
                "'state', 'district', 'tehsil', and 'entity_id' (village_id) are required for entity_type='village'.",
                "MISSING_PARAM",
                400,
            )
        from .batch_lookup import _extract_village_name
        from .views import _village_feature_id, get_village_geometries_data

        ok, fc = get_village_geometries_data(st_s, dist_s, teh_s)
        if not ok or not isinstance(fc, dict):
            c_st, c_dt, c_th, verified, _, _ = canonicalize_soi_admin_params(state, district, tehsil)
            if verified and c_st and c_dt and c_th and (c_st, c_dt, c_th) != (st_s, dist_s, teh_s):
                st_s, dist_s, teh_s = c_st, c_dt, c_th
                ok, fc = get_village_geometries_data(st_s, dist_s, teh_s)
            if (not ok or not isinstance(fc, dict)) and verified:
                record_geography_demand(
                    st_s,
                    dist_s,
                    teh_s,
                    artifact_type="village_geometries",
                    sample_query={"entity_type": "village", "entity_id": entity_id},
                )
            if not ok or not isinstance(fc, dict):
                return None, "Village geometries not available for this tehsil.", "DATA_NOT_GENERATED", 404

        target = None
        target_name = None
        eid_clean = str(entity_id).strip()
        cand_feats = []
        for feat in fc.get("features") or []:
            vid = _village_feature_id(feat)
            vname = _extract_village_name(feat.get("properties") or {})
            if (vid is not None and str(vid).strip() == eid_clean) or (
                vname and vname.lower() == eid_clean.lower()
            ):
                target = feat
                target_name = vname
                eid_clean = str(vid) if vid is not None else eid_clean
                break
            if vname:
                cand_feats.append((feat, vid, vname))
        if target is None and cand_feats and not eid_clean.isdigit():
            try:
                from utilities.fuzzy_search.normalizer import normalize_name_bundle
                from utilities.fuzzy_search.scorer import score_string_similarity

                qb = normalize_name_bundle(eid_clean)
                scored_f = sorted(
                    (
                        (feat, vid, vn, score_string_similarity(qb, normalize_name_bundle(vn)))
                        for feat, vid, vn in cand_feats
                    ),
                    key=lambda x: -float(x[3].score),
                )
                if scored_f:
                    f0, vid0, vn0, sim0 = scored_f[0]
                    sec_sc = float(scored_f[1][3].score) if len(scored_f) > 1 else 0.0
                    if sim0.auto_eligible and sim0.score >= 85.0 and (len(scored_f) == 1 or sim0.score - sec_sc >= 5.0):
                        target = f0
                        target_name = vn0
                        eid_clean = str(vid0) if vid0 is not None else eid_clean
            except Exception:
                pass
        if target is None:
            return None, f"Village '{entity_id}' not found in {tehsil}.", "VILLAGE_NOT_FOUND", 404

        ref = get_tehsil_reference_point(state, district, tehsil, soi_path=soi_path)
        ref_lat, ref_lon, ref_label = ref if ref else (None, None, None)
        codes = build_polygon_location_codes(
            target,
            include_full_coverage=True,
            requested_olc_resolutions=olc_resolutions,
            requested_digipin_levels=digipin_levels,
            adaptive=adaptive,
            max_cells=max_cells,
            entity_type="village",
            entity_id=eid_clean,
            entity_name=target_name,
            state=state,
            district=district,
            tehsil=tehsil,
            village=target_name,
            ref_lat=ref_lat,
            ref_lon=ref_lon,
            ref_locality=ref_label,
        )
        save_tehsil_entity_codes(
            st_s, dist_s, teh_s, "village", {eid_clean: codes}, persist_db=True
        )
        return (
            {
                "entity_type": "village",
                "entity_id": eid_clean,
                "entity_name": target_name,
                "location": {"State": state, "District": district, "Tehsil": tehsil},
                "location_codes": codes,
            },
            None,
            None,
            200,
        )

    if etype in ("waterbody", "zoi"):
        if not (state and district and tehsil and entity_id):
            return (
                None,
                "'state', 'district', 'tehsil', and 'entity_id' (waterbody UID) are required.",
                "MISSING_PARAM",
                400,
            )
        from waterrejuvenation.utils import (
            WaterbodyGeoServerError,
            WaterbodyLayerNotFoundError,
            get_waterbody_geometries_data,
        )

        verified = False
        st_use, dt_use, th_use = state, district, tehsil
        try:
            c_st, c_dt, c_th, verified, _, _ = canonicalize_soi_admin_params(
                state, district, tehsil
            )
            st_use = (c_st or state) if verified else state
            dt_use = (c_dt or district) if verified else district
            th_use = (c_th or tehsil) if verified else tehsil
            fc = get_waterbody_geometries_data(
                state=st_use,
                district=dt_use,
                block=th_use,
                uid=str(entity_id).strip(),
                layer=etype,
            )
            state, district, tehsil = st_use, dt_use, th_use
            st_s, dist_s, teh_s = _slug(state), _slug(district), _slug(tehsil)
        except WaterbodyLayerNotFoundError as exc:
            if verified:
                record_geography_demand(
                    st_use,
                    dt_use,
                    th_use,
                    artifact_type="waterbodies",
                    sample_query={"entity_type": etype, "entity_id": entity_id},
                )
            return None, str(exc), "DATA_NOT_GENERATED", 404
        except WaterbodyGeoServerError as exc:
            return None, str(exc), "UPSTREAM_UNAVAILABLE", 502

        feats = (fc or {}).get("features") or []
        if not feats:
            return None, f"{etype} '{entity_id}' not found.", "WATERBODY_NOT_FOUND", 404

        feat = feats[0]
        feat_props = feat.get("properties") or {}
        wb_name = (
            feat_props.get("waterbody_name")
            or feat_props.get("water_body_name")
            or feat_props.get("water_body_loc_name")
        )
        ref = get_tehsil_reference_point(state, district, tehsil, soi_path=soi_path)
        ref_lat, ref_lon, ref_label = ref if ref else (None, None, None)
        codes = build_polygon_location_codes(
            feat,
            include_full_coverage=True,
            requested_olc_resolutions=olc_resolutions,
            requested_digipin_levels=digipin_levels,
            adaptive=adaptive,
            max_cells=max_cells,
            entity_type=etype,
            entity_id=str(entity_id).strip(),
            entity_name=wb_name,
            state=state,
            district=district,
            tehsil=tehsil,
            ref_lat=ref_lat,
            ref_lon=ref_lon,
            ref_locality=ref_label,
        )
        save_tehsil_entity_codes(
            st_s, dist_s, teh_s, etype, {str(entity_id).strip(): codes}, persist_db=True
        )
        return (
            {
                "entity_type": etype,
                "entity_id": str(entity_id).strip(),
                "entity_name": wb_name,
                "location": {"State": state, "District": district, "Tehsil": tehsil},
                "location_codes": codes,
            },
            None,
            None,
            200,
        )

    return (
        None,
        f"Unsupported entity_type {entity_type!r}. Supported: state, district, tehsil, mws, village, waterbody, zoi.",
        "INVALID_ENTITY_TYPE",
        400,
    )


# ---------------------------------------------------------------------------
# Universal Location Code Resolver (Point + Coarse Area Intersection)
# ---------------------------------------------------------------------------


def _intersect_tree_with_cell(tree, geoms, records, cell_poly, id_key: str, max_items: int = 50):
    """Intersect a decoded coarse cell box against an STRtree and return overlap-weighted records."""
    if tree is None or not geoms:
        return []
    cell_area = float(cell_poly.area)
    if cell_area <= 0:
        return []

    hits = tree.query(cell_poly)
    scored = []
    for raw_idx in hits:
        i = int(raw_idx)
        g = geoms[i]
        try:
            if not g.intersects(cell_poly):
                continue
            inter = g.intersection(cell_poly)
            if inter.is_empty:
                continue
            inter_area = float(inter.area)
            if inter_area <= 0:
                continue
            g_area = float(g.area)
            cell_share = min(1.0, inter_area / cell_area)
            entity_share = min(1.0, inter_area / g_area) if g_area > 0 else 0.0
            rec = dict(records[i])
            rec["cell_overlap_weight"] = round(cell_share, 6)
            rec["entity_overlap_weight"] = round(entity_share, 6)
            scored.append((-cell_share, -entity_share, str(rec.get(id_key) or ""), rec))
        except Exception:
            continue

    scored.sort(key=lambda item: item[:3])
    return [item[3] for item in scored[:max_items]]


def resolve_location_code_full(
    code_raw: str,
    *,
    include_waterbodies: bool = True,
    waterbody_limit: int = 5,
    soi_path: str | None = None,
) -> tuple[dict | None, str | None, str | None, int]:
    """
    Universally resolve an OLC, short OLC + locality, DIGIPIN (levels 1..10),
    CoRE Stack handle ('CS-...'), or 'lat, lon' into all matching CoRE Stack
    entities, codes, coarse-cell weighted intersections, and ready-to-call
    query parameter templates.
    """
    from .batch_lookup import (
        _basin_dict_from_codes,
        _get_local_tehsil_mws_tree,
        _get_tehsil_village_tree,
        _get_tehsil_waterbody_tree,
        resolve_admins_bulk,
        resolve_mws_for_bucket,
        resolve_village_for_bucket,
        resolve_waterbodies_for_bucket,
    )

    try:
        parsed = parse_location_code_input(
            code_raw,
            locality_resolver=lambda loc: resolve_locality_reference(
                loc, soi_path=soi_path
            ),
        )
    except ValueError as exc:
        return None, str(exc), "INVALID_LOCATION_CODE", 400

    lat = parsed.latitude
    lon = parsed.longitude
    pt_record = {"idx": 0, "latitude": lat, "longitude": lon}

    admin_map = resolve_admins_bulk([pt_record], soi_path=soi_path)
    admin_dict, admin_err, admin_err_code = admin_map.get(
        0, (None, "Latitude and longitude is not in SOI boundary.", "UNKNOWN_LOCATION")
    )
    gpkg_fallback_hit = None
    if admin_dict is None and soi_path is None:
        gpkg_fallback_hit = _lookup_point_in_cs_admin_gpkg(lat, lon)
        if gpkg_fallback_hit is not None:
            admin_dict = {
                "State": gpkg_fallback_hit["State"],
                "District": gpkg_fallback_hit["District"],
                "Tehsil": gpkg_fallback_hit["Tehsil"],
            }
            admin_err, admin_err_code = None, None

    result: dict[str, Any] = {
        "decoded": parsed.to_dict(),
        "location_codes": build_point_codes_with_admin(
            lat,
            lon,
            admin_details=admin_dict,
            entity_type=parsed.entity_type,
            entity_id=parsed.entity_id,
            soi_path=soi_path,
        ),
        "admin_details": admin_dict,
        "mws": None,
        "village": None,
        "waterbodies": None,
        "intersecting_mws": None,
        "intersecting_villages": None,
        "intersecting_waterbodies": None,
        "core_stack_queries": None,
        "precompute_status": "ready",
    }

    if admin_dict is None:
        result["admin_error"] = {"code": admin_err_code, "message": admin_err}
        return round_floats(result, precision=6), None, None, 200

    st_disp = admin_dict["State"]
    dist_disp = admin_dict["District"]
    teh_disp = admin_dict["Tehsil"]
    st_s, dist_s, teh_s = _slug(st_disp), _slug(dist_disp), _slug(teh_disp)

    # Resolve MWS at cell center
    mws_map = resolve_mws_for_bucket(st_s, dist_s, teh_s, [pt_record])
    mws_rec, mws_err, mws_code = mws_map.get(0, (None, None, None))
    if mws_rec is not None:
        mws_out = {
            "mws_id": mws_rec["mws_id"],
            "watershed_code": mws_rec.get("watershed_code"),
            "basin": _basin_dict_from_codes(mws_rec.get("bacode"), mws_rec.get("sbcode")),
            "area_in_ha": mws_rec.get("area_in_ha"),
        }
        result["mws"] = mws_out
        if not parsed.entity_type:
            result["location_codes"] = build_point_codes_with_admin(
                lat,
                lon,
                admin_details=admin_dict,
                entity_type="mws",
                entity_id=mws_rec["mws_id"],
                soi_path=soi_path,
            )
    elif mws_code == "LAYER_NOT_PUBLISHED":
        record_geography_demand(
            st_disp,
            dist_disp,
            teh_disp,
            artifact_type="mws_geometries",
            sample_query={"code": code_raw},
        )
        result["precompute_status"] = "queued"

    # Resolve Village at cell center
    vill_map = resolve_village_for_bucket(st_s, dist_s, teh_s, [pt_record])
    vill_rec, vill_err, vill_code = vill_map.get(0, (None, None, None))
    if vill_rec is None and soi_path is None:
        if gpkg_fallback_hit is None:
            gpkg_fallback_hit = _lookup_point_in_cs_admin_gpkg(lat, lon)
        if gpkg_fallback_hit and (
            gpkg_fallback_hit.get("village_id") or gpkg_fallback_hit.get("village_name")
        ):
            vill_rec = {
                "village_id": gpkg_fallback_hit.get("village_id"),
                "village_name": gpkg_fallback_hit.get("village_name"),
            }
    if vill_rec is not None:
        result["village"] = vill_rec
        result["location_codes"] = build_point_codes_with_admin(
            lat,
            lon,
            admin_details=admin_dict,
            entity_type=parsed.entity_type or ("mws" if mws_rec else "village"),
            entity_id=parsed.entity_id or (mws_rec["mws_id"] if mws_rec else vill_rec["village_id"]),
            village=vill_rec.get("village_name"),
            soi_path=soi_path,
        )
    elif vill_code == "LAYER_NOT_PUBLISHED":
        record_geography_demand(
            st_disp,
            dist_disp,
            teh_disp,
            artifact_type="village_geometries",
            sample_query={"code": code_raw},
        )
        result["precompute_status"] = "queued"

    # Coarse cell area intersection (returns all MWSes & Villages overlapping the coarse cell)
    if parsed.is_coarse:
        cell_poly = box(parsed.west, parsed.south, parsed.east, parsed.north)
        local_mws = _get_local_tehsil_mws_tree(st_s, dist_s, teh_s)
        if local_mws is not None:
            tree, geoms, records = local_mws
            result["intersecting_mws"] = _intersect_tree_with_cell(
                tree, geoms, records, cell_poly, "mws_id"
            )
        try:
            v_tree, v_geoms, v_records = _get_tehsil_village_tree(st_s, dist_s, teh_s)
            if v_tree is not None:
                result["intersecting_villages"] = _intersect_tree_with_cell(
                    v_tree, v_geoms, v_records, cell_poly, "village_id"
                )
        except Exception:
            pass
        if include_waterbodies:
            try:
                wb_tree, wb_geoms, wb_records = _get_tehsil_waterbody_tree(
                    st_disp, dist_disp, teh_disp
                )
                if wb_tree is not None:
                    inter_wbs = _intersect_tree_with_cell(
                        wb_tree, wb_geoms, wb_records, cell_poly, "UID"
                    )
                    enriched_inter_wbs = []
                    for wb in inter_wbs:
                        wb_item = dict(wb)
                        if (
                            wb_item.get("latitude") is not None
                            and wb_item.get("longitude") is not None
                        ):
                            wb_item["location_codes"] = build_point_codes_with_admin(
                                wb_item["latitude"],
                                wb_item["longitude"],
                                admin_details=admin_dict,
                                entity_type="waterbody",
                                entity_id=wb_item.get("UID"),
                                entity_name=wb_item.get("waterbody_name"),
                                soi_path=soi_path,
                            )
                        enriched_inter_wbs.append(wb_item)
                    result["intersecting_waterbodies"] = enriched_inter_wbs
            except Exception:
                pass

    # Nearest waterbodies
    if include_waterbodies:
        wb_map = resolve_waterbodies_for_bucket(
            st_disp, dist_disp, teh_disp, [pt_record], limit=waterbody_limit
        )
        wb_list, wb_err, wb_code = wb_map.get(0, (None, None, None))
        if wb_list is not None:
            enriched_wbs = []
            for wb in wb_list:
                wb_item = dict(wb)
                if wb_item.get("latitude") is not None and wb_item.get("longitude") is not None:
                    wb_item["location_codes"] = build_point_codes_with_admin(
                        wb_item["latitude"],
                        wb_item["longitude"],
                        admin_details=admin_dict,
                        entity_type="waterbody",
                        entity_id=wb_item.get("UID"),
                        entity_name=wb_item.get("waterbody_name"),
                        soi_path=soi_path,
                    )
                enriched_wbs.append(wb_item)
            result["waterbodies"] = enriched_wbs
        elif wb_code == "DATA_NOT_GENERATED":
            record_geography_demand(
                st_disp,
                dist_disp,
                teh_disp,
                artifact_type="waterbodies",
                sample_query={"code": code_raw},
            )

    # Check if full precomputed codes exist for this tehsil; if not, queue demand.
    if load_cached_tehsil_entity_codes(st_s, dist_s, teh_s, "mws") is None:
        record_geography_demand(
            st_disp,
            dist_disp,
            teh_disp,
            artifact_type="location_codes",
            sample_query={"code": code_raw},
        )
        result["precompute_status"] = "queued"

    # Build ready-to-use CoRE Stack API / Explorer / STAC query templates
    base_admin_params = {
        "state": st_disp,
        "district": dist_disp,
        "tehsil": teh_disp,
    }
    queries: dict[str, Any] = {
        "tehsil_data": {
            "endpoint": "/api/v2/get_tehsil_data/",
            "params": base_admin_params,
        },
        "waterbodies_by_admin": {
            "endpoint": "/api/v2/get_waterbodies_data_by_admin/",
            "params": base_admin_params,
        },
        "landscape_explorer_url": (
            f"https://explorer.core-stack.org/explore_data"
            f"?state={st_disp}&district={dist_disp}&tehsil={teh_disp}"
            f"&code={result['location_codes']['olc']}"
        ),
        "stac_bbox": [
            round(parsed.west, 6),
            round(parsed.south, 6),
            round(parsed.east, 6),
            round(parsed.north, 6),
        ],
    }
    if result["mws"]:
        mws_params = {**base_admin_params, "mws_id": result["mws"]["mws_id"]}
        queries["mws_data"] = {
            "endpoint": "/api/v2/get_mws_data/",
            "params": mws_params,
        }
        queries["mws_kyl_indicators"] = {
            "endpoint": "/api/v2/get_mws_kyl_indicators/",
            "params": mws_params,
        }
    result["core_stack_queries"] = queries

    return round_floats(result, precision=6), None, None, 200


def batch_resolve_location_codes(
    body: dict,
    *,
    soi_path: str | None = None,
) -> dict:
    """Batch resolve up to 500 codes (OLC, short OLC + locality, DIGIPIN, or CS handles)."""
    if not isinstance(body, dict):
        raise ValueError("Request body must be a JSON object.")
    raw_codes = body.get("codes")
    if not isinstance(raw_codes, list) or len(raw_codes) == 0:
        raise ValueError("'codes' must be a non-empty list of location code strings or objects.")
    if len(raw_codes) > 500:
        raise ValueError("Maximum 500 codes allowed per batch request.")

    include_wb = bool(body.get("include_waterbodies", False))
    wb_limit = int(body.get("waterbody_limit") or 3)

    results = []
    resolved_count = 0
    error_count = 0
    for idx, item in enumerate(raw_codes):
        if isinstance(item, dict):
            item_id = item.get("id", str(idx))
            raw_code = (
                item.get("code")
                or item.get("olc")
                or item.get("plus_code")
                or item.get("digipin")
            )
        else:
            item_id = str(idx)
            raw_code = str(item) if item is not None else ""

        if not raw_code or not str(raw_code).strip():
            error_count += 1
            results.append(
                {
                    "id": item_id,
                    "status": "error",
                    "code": "INVALID_LOCATION_CODE",
                    "error": "Code must be a non-empty string.",
                }
            )
            continue

        resolved, err_msg, err_code, _ = resolve_location_code_full(
            str(raw_code),
            include_waterbodies=include_wb,
            waterbody_limit=wb_limit,
            soi_path=soi_path,
        )
        if resolved is None:
            error_count += 1
            results.append(
                {
                    "id": item_id,
                    "input": raw_code,
                    "status": "error",
                    "code": err_code,
                    "error": err_msg,
                }
            )
        else:
            resolved_count += 1
            results.append(
                {
                    "id": item_id,
                    "input": raw_code,
                    "status": "ok",
                    **resolved,
                }
            )

    return round_floats(
        {
            "total_codes": len(raw_codes),
            "resolved_count": resolved_count,
            "error_count": error_count,
            "results": results,
        },
        precision=6,
    )
