"""
Offline Pan-India geocoder service for CoRE Stack Public API v2.

Wraps the standalone ``core-geocoder`` library backed by the read-only SQLite
FTS5 gazetteer (``{DATA_DIR}/base_layers/geocoder/gazetteer.sqlite``) and
enriches every returned candidate with ``is_active`` from CoRE Stack's
authoritative Postgres ``StateSOI`` / ``DistrictSOI`` / ``TehsilSOI`` tables.
"""

from __future__ import annotations

import os
from pathlib import Path
import threading

from django.conf import settings

from computing.config_loader import CORE_GEOCODER_DB_PATH, DATA_DIR
from geoadmin.models import DistrictSOI, StateSOI, TehsilSOI

MAX_GEOCODE_BATCH_SIZE = 500
DEFAULT_GEOCODE_LIMIT = 5
MAX_GEOCODE_LIMIT = 50

_GEOCODER_LOCK = threading.Lock()
_GEOCODER_CACHE = None  # (path_str, mtime_ns, size, Geocoder)


class GeocoderUnavailableError(Exception):
    """Raised when core-geocoder or its SQLite gazetteer database is unavailable."""


def clear_geocoder_cache():
    """Close and clear the cached Geocoder instance (primarily for tests)."""
    global _GEOCODER_CACHE
    with _GEOCODER_LOCK:
        if _GEOCODER_CACHE is not None:
            try:
                _GEOCODER_CACHE[3].close()
            except Exception:
                pass
            _GEOCODER_CACHE = None


def resolve_geocoder_db_path(db_path=None) -> Path:
    """Resolve the path to ``gazetteer.sqlite`` across settings, env, DATA_DIR, and cache."""
    if db_path:
        return Path(db_path).expanduser().resolve()

    configured = getattr(settings, "CORE_GEOCODER_DB_PATH", None) or os.environ.get(
        "CORE_GEOCODER_DB_PATH"
    )
    if configured:
        return Path(configured).expanduser().resolve()

    data_dir = Path(getattr(settings, "DATA_DIR", None) or DATA_DIR)
    candidates = [
        data_dir / "base_layers" / "geocoder" / "gazetteer.sqlite",
        data_dir / "geocoder" / "gazetteer.sqlite",
        Path(CORE_GEOCODER_DB_PATH),
        Path.home() / ".cache" / "core-geocoder" / "gazetteer.sqlite",
    ]
    for cand in candidates:
        if cand.exists():
            return cand.resolve()
    return candidates[0].resolve()


def _file_sig(path: Path):
    try:
        st = os.stat(path)
        return (str(path), st.st_mtime_ns, st.st_size)
    except OSError:
        return None


def get_geocoder(db_path=None):
    """Return a thread-safe cached ``core_geocoder.Geocoder`` instance."""
    global _GEOCODER_CACHE
    try:
        from core_geocoder import Geocoder
    except ImportError as exc:
        raise GeocoderUnavailableError(
            "The 'core-geocoder' Python package is not installed in this environment."
        ) from exc

    resolved = resolve_geocoder_db_path(db_path=db_path)
    sig = _file_sig(resolved)
    if sig is None:
        raise GeocoderUnavailableError(
            f"Gazetteer SQLite database not found at '{resolved}'. "
            "Run `core-geocoder download --output "
            f"{resolved}` or set CORE_GEOCODER_DB_PATH."
        )

    with _GEOCODER_LOCK:
        if _GEOCODER_CACHE is not None and _GEOCODER_CACHE[:3] == sig:
            return _GEOCODER_CACHE[3]
        if _GEOCODER_CACHE is not None:
            try:
                _GEOCODER_CACHE[3].close()
            except Exception:
                pass
            _GEOCODER_CACHE = None
        gc = Geocoder(db_path=resolved)
        _GEOCODER_CACHE = (*sig, gc)
        return gc


def _enrich_candidates_active_status(candidate_lists: list[list[dict]]) -> None:
    """Attach ``is_active`` from Postgres StateSOI/DistrictSOI/TehsilSOI in bulk."""
    tehsil_ids: set[int] = set()
    district_ids: set[int] = set()
    state_ids: set[int] = set()

    for cands in candidate_lists:
        for c in cands:
            codes = c.get("codes") or {}
            tid = codes.get("tehsil_soi_id")
            did = codes.get("district_soi_id")
            sid = codes.get("state_soi_id")
            if tid is not None:
                tehsil_ids.add(int(tid))
            elif did is not None:
                district_ids.add(int(did))
            elif sid is not None:
                state_ids.add(int(sid))

    tehsil_active = (
        dict(TehsilSOI.objects.filter(id__in=tehsil_ids).values_list("id", "active_status"))
        if tehsil_ids
        else {}
    )
    district_active = (
        dict(DistrictSOI.objects.filter(id__in=district_ids).values_list("id", "active_status"))
        if district_ids
        else {}
    )
    state_active = (
        dict(StateSOI.objects.filter(id__in=state_ids).values_list("id", "active_status"))
        if state_ids
        else {}
    )

    for cands in candidate_lists:
        for c in cands:
            codes = c.get("codes") or {}
            tid = codes.get("tehsil_soi_id")
            did = codes.get("district_soi_id")
            sid = codes.get("state_soi_id")
            if tid is not None:
                c["is_active"] = tehsil_active.get(int(tid))
            elif did is not None:
                c["is_active"] = district_active.get(int(did))
            elif sid is not None:
                c["is_active"] = state_active.get(int(sid))
            else:
                c["is_active"] = None


def parse_geocode_limit(raw_limit, default: int = DEFAULT_GEOCODE_LIMIT) -> int:
    if raw_limit is None or str(raw_limit).strip() == "":
        return default
    try:
        val = int(raw_limit)
    except (TypeError, ValueError) as exc:
        raise ValueError("'limit' must be an integer between 1 and 50.") from exc
    if not (1 <= val <= MAX_GEOCODE_LIMIT):
        raise ValueError(f"'limit' must be between 1 and {MAX_GEOCODE_LIMIT}.")
    return val


def geocode_single_location(
    *,
    state=None,
    district=None,
    block_or_tehsil=None,
    panchayat=None,
    village=None,
    query=None,
    limit: int = DEFAULT_GEOCODE_LIMIT,
    db_path=None,
) -> dict:
    """Resolve one structured or free-text Indian location and enrich with ``is_active``."""
    cleaned = {
        "state": str(state).strip() if state is not None and str(state).strip() else None,
        "district": (
            str(district).strip() if district is not None and str(district).strip() else None
        ),
        "block_or_tehsil": (
            str(block_or_tehsil).strip()
            if block_or_tehsil is not None and str(block_or_tehsil).strip()
            else None
        ),
        "panchayat": (
            str(panchayat).strip() if panchayat is not None and str(panchayat).strip() else None
        ),
        "village": str(village).strip() if village is not None and str(village).strip() else None,
        "query": str(query).strip() if query is not None and str(query).strip() else None,
    }
    if not any(cleaned.values()):
        raise ValueError(
            "Provide at least one location parameter: 'state', 'district', "
            "'block_or_tehsil', 'panchayat', 'village', or 'query'."
        )

    gc = get_geocoder(db_path=db_path)
    result = gc.geocode(limit=limit, **cleaned).to_dict()
    _enrich_candidates_active_status([result.get("candidates") or []])
    return result


def geocode_batch_locations(body: dict, *, db_path=None) -> dict:
    """Batch resolve up to 500 locations with per-item error isolation and bulk ``is_active``."""
    if not isinstance(body, dict):
        raise ValueError("Request body must be a JSON object.")

    raw_items = body.get("locations")
    if raw_items is None:
        raw_items = body.get("items")
    if not isinstance(raw_items, list) or len(raw_items) == 0:
        raise ValueError("'locations' must be a non-empty list of location objects.")
    if len(raw_items) > MAX_GEOCODE_BATCH_SIZE:
        raise ValueError(
            f"Too many locations ({len(raw_items)}). Maximum allowed per request is "
            f"{MAX_GEOCODE_BATCH_SIZE}; split larger inputs into chunks of "
            f"{MAX_GEOCODE_BATCH_SIZE}."
        )

    default_limit = parse_geocode_limit(body.get("limit"), default=DEFAULT_GEOCODE_LIMIT)
    gc = get_geocoder(db_path=db_path)
    payload = gc.geocode_batch(raw_items, default_limit=default_limit).to_dict()

    all_candidate_lists = [
        item.get("candidates") or []
        for item in payload.get("results") or []
        if isinstance(item, dict) and isinstance(item.get("candidates"), list)
    ]
    _enrich_candidates_active_status(all_candidate_lists)
    return payload
