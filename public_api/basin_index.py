"""
Fast, GeoPackage-backed basin and sub-basin lookup, fuzzy matcher, and inventory
helpers for CoRE Stack Public API v2.

The index is stored as a standards-compliant OGC GeoPackage (``.gpkg`` / SQLite)
with B-tree indexes on ``bacode``, ``sbcode``, tehsil slugs, and ``mws_uid``.
Tabular lookups query SQLite directly in read-only mode (no GDAL/GeoPandas
startup cost at request time).
"""

from collections import OrderedDict, defaultdict
from datetime import datetime, timezone
import difflib
import glob
import json
import os
from pathlib import Path
import re
import sqlite3
import threading

from django.conf import settings

from computing.config_loader import (
    DATA_DIR,
    PAN_INDIA_BASINS_GPKG_PATH,
    PRECOMPUTED_TEHSIL_WATERSHED_DIR,
)
from geoadmin.models import DistrictSOI, StateSOI, TehsilSOI
from utilities.gee_utils import valid_gee_text
from utilities.openmeteo_format import (
    BASIN_LIST_FIELD_HINTS,
    BASIN_TEHSIL_LIST_FIELD_HINTS,
)
from utilities.renderers import round_floats

from .dataset_filters import COVERAGE_DATASET_KEYS
from .inventory import (
    UnknownLocationError,
    _EMPTY_LAYER_SUMMARY,
    _compute_tehsil_flags,
    _fetch_layer_index,
    _resolve_state_and_district,
)

# OGC GeoPackage 1.3 SQLite header constants
_GPKG_APPLICATION_ID = 0x47504B47  # ASCII "GPKG"
_GPKG_USER_VERSION = 10300  # 1.3.0

_DEFAULT_REGISTRY_PATH = (
    Path(__file__).resolve().parent / "data_dictionary" / "india_wris_basins.json"
)

# Tiered fuzzy matching thresholds
_FUZZY_AUTO_THRESHOLD = 0.84
_FUZZY_AMBIGUITY_GAP = 0.08
_FUZZY_SUGGEST_THRESHOLD = 0.50
_FUZZY_MIN_QUERY_LEN = 3

# Default and maximum MWS page sizes for include_mws=true
DEFAULT_MWS_LIMIT = 500
MAX_MWS_LIMIT = 5000

_NOISE_SUFFIX_RE = re.compile(
    r"\b(?:sub[\s_-]*basins?|basins?|rivers?|watersheds?)\b", re.IGNORECASE
)
_NON_ALNUM_RE = re.compile(r"[^a-z0-9]+")

_CATALOG_CACHE_LOCK = threading.Lock()
_CATALOG_CACHE = {}  # {path_str: (mtime_ns, size, catalog_dict)}

_BASIN_OVERLAP_NOTE = (
    "A tehsil can span multiple basins or sub-basins, and boundary micro-watersheds "
    "(MWSes) overlap adjacent tehsils. Use 'unique_mws_count' for the deduplicated "
    "basin/sub-basin total, and pass specific MWS UIDs (via 'mws_id=' on "
    "get_tehsil_data) when querying partially overlapping tehsils."
)


class BasinIndexUnavailableError(Exception):
    """Raised when the precomputed basin GeoPackage index does not exist."""


class AmbiguousBasinError(UnknownLocationError):
    """Raised when a basin or sub-basin query matches multiple candidates closely."""

    def __init__(self, message, candidates=None):
        super().__init__(message)
        self.candidates = candidates or []


def clear_basin_index_cache():
    """Clear in-memory basin catalog cache (primarily for tests)."""
    with _CATALOG_CACHE_LOCK:
        _CATALOG_CACHE.clear()


def resolve_basin_gpkg_path(gpkg_path=None) -> str:
    """Resolve the path to ``pan_india_basins.gpkg``."""
    if gpkg_path:
        return str(gpkg_path)
    configured = getattr(settings, "PAN_INDIA_BASINS_GPKG_PATH", None) or os.environ.get(
        "PAN_INDIA_BASINS_GPKG_PATH"
    )
    if configured:
        return str(configured)
    data_dir = Path(getattr(settings, "DATA_DIR", None) or DATA_DIR)
    candidates = [
        data_dir / "base_layers" / "basins" / "pan_india_basins.gpkg",
        data_dir / "basins" / "pan_india_basins.gpkg",
        Path(PAN_INDIA_BASINS_GPKG_PATH),
    ]
    for candidate in candidates:
        if candidate.exists():
            return str(candidate)
    return str(candidates[0])


def load_india_wris_registry(registry_path=None) -> dict:
    """Load the canonical India-WRIS basin/sub-basin code-to-name registry."""
    path = Path(registry_path) if registry_path else _DEFAULT_REGISTRY_PATH
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def _normalize_text(text: str) -> str:
    s = str(text or "").strip().lower()
    s = _NON_ALNUM_RE.sub(" ", s)
    return " ".join(s.split())


def _strip_noise_words(text: str) -> str:
    cleaned = _NOISE_SUFFIX_RE.sub(" ", str(text or ""))
    norm = _normalize_text(cleaned)
    return norm or _normalize_text(text)


def _normalize_code(code: str) -> str:
    raw = str(code or "").strip().upper()
    if raw.isdigit() and len(raw) == 1:
        return raw.zfill(2)
    return raw


def _similarity_score(query_norm: str, candidate_norm: str) -> float:
    if not query_norm or not candidate_norm:
        return 0.0
    if query_norm == candidate_norm:
        return 1.0

    direct = difflib.SequenceMatcher(None, query_norm, candidate_norm).ratio()
    q_tokens = query_norm.split()
    c_tokens = candidate_norm.split()
    token_sorted = difflib.SequenceMatcher(
        None, " ".join(sorted(q_tokens)), " ".join(sorted(c_tokens))
    ).ratio()
    best = max(direct, token_sorted)

    # Boost clean whole-token prefix/subset matches (e.g. "yamuna" -> "yamuna upper/middle/lower")
    # so ambiguous multi-part names surface clearly as candidates instead of being missed.
    if len(q_tokens) >= 1 and len(query_norm) >= _FUZZY_MIN_QUERY_LEN:
        c_token_set = set(c_tokens)
        if all(tok in c_token_set for tok in q_tokens):
            coverage = len(q_tokens) / max(len(c_tokens), 1)
            token_score = 0.72 + 0.10 * coverage  # max 0.82 (below auto-resolve if multiple tie)
            best = max(best, token_score)
        elif candidate_norm.startswith(query_norm + " "):
            best = max(best, 0.78)
        elif len(q_tokens) == 1 and len(query_norm) >= 4 and candidate_norm.startswith(query_norm):
            best = max(best, 0.75)

    return round(best, 4)


def _candidate_strings(name: str, aliases: list[str]) -> list[tuple[str, bool]]:
    """Return ``[(normalized_string, is_alias), ...]`` for matching."""
    out = []
    seen = set()
    for raw, is_alias in [(name, False)] + [(a, True) for a in (aliases or [])]:
        for variant in (_normalize_text(raw), _strip_noise_words(raw)):
            if variant and variant not in seen:
                seen.add(variant)
                out.append((variant, is_alias))
    return out


def _match_entity(
    query: str,
    entries: list[dict],
    *,
    code_key: str,
    name_key: str,
    label: str,
    context: str = "",
):
    """
    Tiered fuzzy matcher over ``entries`` (list of basin or sub-basin dicts).

    Returns ``(matched_entry, match_info_dict)``.
    Raises ``AmbiguousBasinError`` or ``UnknownLocationError`` with ranked candidates.
    """
    raw_query = str(query or "").strip()
    if not raw_query:
        raise UnknownLocationError(f"'{label}' parameter cannot be empty.")

    code_query = _normalize_code(raw_query)
    q_norm = _normalize_text(raw_query)
    q_stripped = _strip_noise_words(raw_query)
    query_variants = [v for v in (q_norm, q_stripped) if v]

    # Tier 1: Exact code match
    code_matches = [
        e for e in entries if _normalize_code(e.get(code_key, "")) == code_query
    ]
    if len(code_matches) == 1:
        chosen = code_matches[0]
        return chosen, {
            "query": raw_query,
            "matched_name": chosen[name_key],
            "matched_code": chosen[code_key],
            "match_type": "code",
            "score": 1.0,
        }
    if len(code_matches) > 1:
        raise AmbiguousBasinError(
            _format_candidate_error(
                label, raw_query, code_matches, name_key, code_key, context, ambiguous=True
            ),
            candidates=_serialize_candidates(code_matches, name_key, code_key),
        )

    # Tier 1b: Exact canonical name or alias match (normalized or noise-stripped)
    exact_primary = []
    exact_alias = []
    for entry in entries:
        for cand_str, is_alias in _candidate_strings(
            entry[name_key], entry.get("aliases") or []
        ):
            if cand_str in query_variants:
                if is_alias:
                    if entry not in exact_alias:
                        exact_alias.append(entry)
                else:
                    if entry not in exact_primary:
                        exact_primary.append(entry)
                break

    if len(exact_primary) == 1:
        chosen = exact_primary[0]
        return chosen, {
            "query": raw_query,
            "matched_name": chosen[name_key],
            "matched_code": chosen[code_key],
            "match_type": "exact",
            "score": 1.0,
        }
    if len(exact_primary) > 1:
        raise AmbiguousBasinError(
            _format_candidate_error(
                label, raw_query, exact_primary, name_key, code_key, context, ambiguous=True
            ),
            candidates=_serialize_candidates(exact_primary, name_key, code_key),
        )
    if len(exact_alias) == 1:
        chosen = exact_alias[0]
        return chosen, {
            "query": raw_query,
            "matched_name": chosen[name_key],
            "matched_code": chosen[code_key],
            "match_type": "alias",
            "score": 1.0,
        }
    if len(exact_alias) > 1:
        raise AmbiguousBasinError(
            _format_candidate_error(
                label, raw_query, exact_alias, name_key, code_key, context, ambiguous=True
            ),
            candidates=_serialize_candidates(exact_alias, name_key, code_key),
        )

    # Tier 2: Fuzzy scoring across canonical names & aliases
    scored = []
    for entry in entries:
        best_score = 0.0
        for cand_str, _ in _candidate_strings(entry[name_key], entry.get("aliases") or []):
            for qv in query_variants:
                score = _similarity_score(qv, cand_str)
                if score > best_score:
                    best_score = score
        if best_score >= _FUZZY_SUGGEST_THRESHOLD:
            scored.append((best_score, entry))

    scored.sort(key=lambda pair: (-pair[0], pair[1][name_key]))

    if scored and len(q_stripped) >= _FUZZY_MIN_QUERY_LEN:
        top_score, top_entry = scored[0]
        second_score = scored[1][0] if len(scored) > 1 else None
        if top_score >= _FUZZY_AUTO_THRESHOLD and (
            second_score is None or (top_score - second_score) >= _FUZZY_AMBIGUITY_GAP
        ):
            return top_entry, {
                "query": raw_query,
                "matched_name": top_entry[name_key],
                "matched_code": top_entry[code_key],
                "match_type": "fuzzy",
                "score": round(top_score, 3),
            }

    if scored:
        top_score = scored[0][0]
        is_ambig = (
            len(scored) >= 2
            and top_score >= 0.65
            and scored[1][0] >= 0.65
            and (top_score - scored[1][0]) <= 0.10
        )
        if is_ambig:
            top_candidates = [
                entry for sc, entry in scored if sc >= max(0.65, top_score - 0.12)
            ][:5]
        else:
            top_candidates = [entry for _, entry in scored[:5]]

        err_cls = AmbiguousBasinError if is_ambig else UnknownLocationError
        msg = _format_candidate_error(
            label, raw_query, top_candidates, name_key, code_key, context, ambiguous=is_ambig
        )
        if err_cls is AmbiguousBasinError:
            raise AmbiguousBasinError(
                msg, candidates=_serialize_candidates(top_candidates, name_key, code_key)
            )
        raise UnknownLocationError(msg)

    # Fallback: preview available names
    preview = sorted(entries, key=lambda e: e[name_key])[:10]
    names_str = ", ".join(f"{e[name_key]} ({e[code_key]})" for e in preview)
    if len(entries) > 10:
        names_str += f" (and {len(entries) - 10} more)"
    suffix = f" {context}" if context else ""
    raise UnknownLocationError(
        f"Unknown {label} '{raw_query}'{suffix}. Available {label}s include: {names_str}. "
        f"Call list_basins to view all valid basin and sub-basin names."
    )


def _serialize_candidates(entries, name_key, code_key):
    out = []
    for e in entries:
        item = {"name": e[name_key], "code": e[code_key]}
        if "basin_name" in e and name_key != "basin_name":
            item["basin"] = e["basin_name"]
            item["basin_code"] = e["basin_code"]
        out.append(item)
    return out


def _format_candidate_error(
    label, raw_query, candidates, name_key, code_key, context="", ambiguous=False
):
    parts = []
    for e in candidates:
        if "basin_name" in e and name_key != "basin_name":
            parts.append(
                f"'{e[name_key]}' ({e[code_key]}, basin: {e['basin_name']})"
            )
        else:
            parts.append(f"'{e[name_key]}' ({e[code_key]})")
    suffix = f" {context}" if context else ""
    if ambiguous:
        return (
            f"Ambiguous {label} '{raw_query}'{suffix}. "
            f"Did you mean one of: {', '.join(parts)}?"
        )
    if len(parts) == 1:
        return f"Unknown {label} '{raw_query}'{suffix}. Did you mean {parts[0]}?"
    return f"Unknown {label} '{raw_query}'{suffix}. Closest matches: {', '.join(parts)}."


# ---------------------------------------------------------------------------
# GeoPackage Builder
# ---------------------------------------------------------------------------


def _init_gpkg_schema(conn: sqlite3.Connection):
    """Initialize OGC GeoPackage 1.3 metadata + basin index attribute tables."""
    conn.execute(f"PRAGMA application_id = {_GPKG_APPLICATION_ID};")
    conn.execute(f"PRAGMA user_version = {_GPKG_USER_VERSION};")
    conn.execute("PRAGMA journal_mode = OFF;")
    conn.execute("PRAGMA synchronous = OFF;")

    conn.executescript(
        """
        CREATE TABLE gpkg_spatial_ref_sys (
            srs_name TEXT NOT NULL,
            srs_id INTEGER NOT NULL PRIMARY KEY,
            organization TEXT NOT NULL,
            organization_coordsys_id INTEGER NOT NULL,
            definition TEXT NOT NULL,
            description TEXT
        );

        INSERT INTO gpkg_spatial_ref_sys VALUES
            ('Undefined cartesian SRS', -1, 'NONE', -1, 'undefined', 'undefined cartesian coordinate reference system'),
            ('Undefined geographic SRS', 0, 'NONE', 0, 'undefined', 'undefined geographic coordinate reference system'),
            ('WGS 84 geodetic', 4326, 'EPSG', 4326,
             'GEOGCS["WGS 84",DATUM["WGS_1984",SPHEROID["WGS 84",6378137,298.257223563]],PRIMEM["Greenwich",0],UNIT["degree",0.0174532925199433]]',
             'longitude/latitude coordinates in decimal degrees on the WGS 84 spheroid');

        CREATE TABLE gpkg_contents (
            table_name TEXT NOT NULL PRIMARY KEY,
            data_type TEXT NOT NULL,
            identifier TEXT UNIQUE,
            description TEXT DEFAULT '',
            last_change DATETIME NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
            min_x DOUBLE,
            min_y DOUBLE,
            max_x DOUBLE,
            max_y DOUBLE,
            srs_id INTEGER,
            CONSTRAINT fk_gc_r_srs_id FOREIGN KEY (srs_id) REFERENCES gpkg_spatial_ref_sys(srs_id)
        );

        CREATE TABLE metadata (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );

        CREATE TABLE basins (
            bacode TEXT PRIMARY KEY,
            basin_name TEXT NOT NULL,
            aliases_json TEXT NOT NULL,
            sub_basin_count INTEGER NOT NULL,
            tehsil_count INTEGER NOT NULL,
            unique_mws_count INTEGER NOT NULL,
            total_area_ha REAL,
            states_json TEXT NOT NULL
        );

        CREATE TABLE sub_basins (
            bacode TEXT NOT NULL,
            sbcode TEXT NOT NULL,
            sub_basin_name TEXT NOT NULL,
            aliases_json TEXT NOT NULL,
            tehsil_count INTEGER NOT NULL,
            unique_mws_count INTEGER NOT NULL,
            total_area_ha REAL,
            states_json TEXT NOT NULL,
            PRIMARY KEY (bacode, sbcode)
        );

        CREATE TABLE tehsil_basin_summary (
            bacode TEXT NOT NULL,
            state_slug TEXT NOT NULL,
            district_slug TEXT NOT NULL,
            tehsil_slug TEXT NOT NULL,
            mws_count_in_basin INTEGER NOT NULL,
            total_tehsil_mws_count INTEGER NOT NULL,
            area_in_basin_ha REAL,
            sub_basin_codes_json TEXT NOT NULL,
            PRIMARY KEY (bacode, state_slug, district_slug, tehsil_slug)
        );

        CREATE TABLE tehsil_subbasin_summary (
            bacode TEXT NOT NULL,
            sbcode TEXT NOT NULL,
            state_slug TEXT NOT NULL,
            district_slug TEXT NOT NULL,
            tehsil_slug TEXT NOT NULL,
            mws_count_in_subbasin INTEGER NOT NULL,
            total_tehsil_mws_count INTEGER NOT NULL,
            area_in_subbasin_ha REAL,
            PRIMARY KEY (bacode, sbcode, state_slug, district_slug, tehsil_slug)
        );

        CREATE TABLE tehsil_subbasin_mws (
            bacode TEXT NOT NULL,
            sbcode TEXT NOT NULL,
            state_slug TEXT NOT NULL,
            district_slug TEXT NOT NULL,
            tehsil_slug TEXT NOT NULL,
            mws_uid TEXT NOT NULL,
            watershed_code TEXT,
            area_in_ha REAL,
            PRIMARY KEY (bacode, sbcode, state_slug, district_slug, tehsil_slug, mws_uid)
        );

        CREATE INDEX idx_sub_basins_sbcode ON sub_basins (sbcode);
        CREATE INDEX idx_tbs_bacode_state ON tehsil_basin_summary (bacode, state_slug, district_slug, tehsil_slug);
        CREATE INDEX idx_tss_ba_sb_state ON tehsil_subbasin_summary (bacode, sbcode, state_slug, district_slug, tehsil_slug);
        CREATE INDEX idx_tsm_ba_uid ON tehsil_subbasin_mws (bacode, mws_uid);
        CREATE INDEX idx_tsm_ba_sb_uid ON tehsil_subbasin_mws (bacode, sbcode, mws_uid);
        CREATE INDEX idx_tsm_tehsil ON tehsil_subbasin_mws (state_slug, district_slug, tehsil_slug);
        """
    )

    attribute_tables = [
        ("metadata", "Basin index build metadata"),
        ("basins", "India-WRIS river basins catalog"),
        ("sub_basins", "India-WRIS river sub-basins catalog"),
        ("tehsil_basin_summary", "Per-tehsil overlap summary by river basin"),
        ("tehsil_subbasin_summary", "Per-tehsil overlap summary by river sub-basin"),
        ("tehsil_subbasin_mws", "Micro-watershed membership by tehsil, basin, and sub-basin"),
    ]
    conn.executemany(
        "INSERT INTO gpkg_contents (table_name, data_type, identifier, description) VALUES (?, 'attributes', ?, ?)",
        [(t, t, desc) for t, desc in attribute_tables],
    )


def _safe_float(value):
    if value is None or value == "":
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    if num != num:  # NaN check
        return None
    return num


def build_basin_gpkg(
    *,
    tehsil_mws_dir=None,
    output_path=None,
    registry_path=None,
    with_geometries=False,
    stdout=None,
) -> dict:
    """
    Build the indexed ``pan_india_basins.gpkg`` from ``tehsil_mws`` GeoJSON files
    and ``india_wris_basins.json``.

    Writes atomically to a temporary file before replacing ``output_path``.
    """
    src_dir = Path(tehsil_mws_dir) if tehsil_mws_dir else Path(PRECOMPUTED_TEHSIL_WATERSHED_DIR)
    out_path = Path(output_path) if output_path else Path(resolve_basin_gpkg_path())
    registry = load_india_wris_registry(registry_path)
    reg_basins = registry.get("basins") or {}

    if not src_dir.exists():
        raise FileNotFoundError(f"tehsil_mws directory not found: {src_dir}")

    pattern = str(src_dir / "*" / "*" / "*" / "*.geojson")
    files = sorted(glob.glob(pattern))
    if not files:
        raise FileNotFoundError(f"No tehsil_mws GeoJSON files found under: {src_dir}")

    # Accumulators
    basin_states = defaultdict(set)
    basin_tehsils = defaultdict(set)
    basin_mws_area = defaultdict(dict)  # bacode -> {mws_uid: area_ha}
    basin_subbasins = defaultdict(set)

    subbasin_states = defaultdict(set)
    subbasin_tehsils = defaultdict(set)
    subbasin_mws_area = defaultdict(dict)  # (bacode, sbcode) -> {mws_uid: area_ha}

    tehsil_basin_rows = []
    tehsil_subbasin_rows = []
    tehsil_mws_rows = []
    unmapped_codes = set()
    files_indexed = 0

    for fp in files:
        rel = Path(fp).relative_to(src_dir)
        if len(rel.parts) < 4:
            continue
        state_slug, district_slug, tehsil_slug = rel.parts[0], rel.parts[1], rel.parts[2]

        with open(fp, "r", encoding="utf-8") as f:
            payload = json.load(f)
        features = payload.get("features") or []
        if not features:
            continue

        # Deduplicate MWS UIDs within a single tehsil file
        per_tehsil_uids = set()
        per_basin_mws = defaultdict(dict)  # bacode -> {uid: area}
        per_basin_sbs = defaultdict(set)
        per_subbasin_mws = defaultdict(dict)  # (bacode, sbcode) -> {uid: (wsconc, area)}

        for feat in features:
            props = (feat or {}).get("properties") or {}
            uid = str(props.get("uid") or props.get("UID") or props.get("mws_id") or "").strip()
            ba = _normalize_code(props.get("bacode") or props.get("basin_code") or "")
            sb = str(props.get("sbcode") or props.get("sub_basin_code") or "").strip().upper()
            if not uid:
                continue
            per_tehsil_uids.add(uid)
            if not ba or not sb:
                continue

            area_ha = _safe_float(props.get("area_in_ha") or props.get("area"))
            wsconc = str(props.get("wsconc") or props.get("watershed_code") or "").strip()

            per_basin_mws[ba][uid] = area_ha
            per_basin_sbs[ba].add(sb)
            per_subbasin_mws[(ba, sb)][uid] = (wsconc, area_ha)

            basin_states[ba].add(state_slug)
            basin_tehsils[ba].add((state_slug, district_slug, tehsil_slug))
            basin_subbasins[ba].add(sb)
            if uid not in basin_mws_area[ba] or (area_ha is not None and basin_mws_area[ba][uid] is None):
                basin_mws_area[ba][uid] = area_ha

            subbasin_states[(ba, sb)].add(state_slug)
            subbasin_tehsils[(ba, sb)].add((state_slug, district_slug, tehsil_slug))
            if uid not in subbasin_mws_area[(ba, sb)] or (
                area_ha is not None and subbasin_mws_area[(ba, sb)][uid] is None
            ):
                subbasin_mws_area[(ba, sb)][uid] = area_ha

        total_tehsil_mws = len(per_tehsil_uids)
        if total_tehsil_mws == 0:
            continue
        files_indexed += 1

        for ba, uid_map in per_basin_mws.items():
            areas = [a for a in uid_map.values() if a is not None]
            tehsil_basin_rows.append(
                (
                    ba,
                    state_slug,
                    district_slug,
                    tehsil_slug,
                    len(uid_map),
                    total_tehsil_mws,
                    round(sum(areas), 2) if areas else None,
                    json.dumps(sorted(per_basin_sbs[ba])),
                )
            )

        for (ba, sb), uid_map in per_subbasin_mws.items():
            areas = [a for _, a in uid_map.values() if a is not None]
            tehsil_subbasin_rows.append(
                (
                    ba,
                    sb,
                    state_slug,
                    district_slug,
                    tehsil_slug,
                    len(uid_map),
                    total_tehsil_mws,
                    round(sum(areas), 2) if areas else None,
                )
            )
            for uid, (wsconc, area_ha) in uid_map.items():
                tehsil_mws_rows.append(
                    (
                        ba,
                        sb,
                        state_slug,
                        district_slug,
                        tehsil_slug,
                        uid,
                        wsconc or None,
                        round(area_ha, 2) if area_ha is not None else None,
                    )
                )

    # Prepare basin & sub-basin catalog rows
    basin_rows = []
    subbasin_rows = []
    for ba in sorted(basin_mws_area.keys()):
        b_meta = reg_basins.get(ba)
        if not b_meta:
            unmapped_codes.add((ba, ""))
            b_name = f"Basin {ba}"
            b_aliases = []
            reg_sbs = {}
        else:
            b_name = b_meta["name"]
            b_aliases = b_meta.get("aliases") or []
            reg_sbs = b_meta.get("sub_basins") or {}

        areas = [a for a in basin_mws_area[ba].values() if a is not None]
        basin_rows.append(
            (
                ba,
                b_name,
                json.dumps(b_aliases),
                len(basin_subbasins[ba]),
                len(basin_tehsils[ba]),
                len(basin_mws_area[ba]),
                round(sum(areas), 2) if areas else None,
                json.dumps(sorted(basin_states[ba])),
            )
        )

        for sb in sorted(basin_subbasins[ba]):
            sb_meta = reg_sbs.get(sb)
            if not sb_meta:
                unmapped_codes.add((ba, sb))
                sb_name = f"Sub-Basin {sb}"
                sb_aliases = []
            else:
                sb_name = sb_meta["name"]
                sb_aliases = sb_meta.get("aliases") or []

            sb_areas = [a for a in subbasin_mws_area[(ba, sb)].values() if a is not None]
            subbasin_rows.append(
                (
                    ba,
                    sb,
                    sb_name,
                    json.dumps(sb_aliases),
                    len(subbasin_tehsils[(ba, sb)]),
                    len(subbasin_mws_area[(ba, sb)]),
                    round(sum(sb_areas), 2) if sb_areas else None,
                    json.dumps(sorted(subbasin_states[(ba, sb)])),
                )
            )

    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = out_path.with_suffix(".gpkg.tmp")
    if tmp_path.exists():
        tmp_path.unlink()

    conn = sqlite3.connect(str(tmp_path))
    try:
        _init_gpkg_schema(conn)
        conn.executemany(
            "INSERT INTO basins VALUES (?, ?, ?, ?, ?, ?, ?, ?)", basin_rows
        )
        conn.executemany(
            "INSERT INTO sub_basins VALUES (?, ?, ?, ?, ?, ?, ?, ?)", subbasin_rows
        )
        conn.executemany(
            "INSERT INTO tehsil_basin_summary VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            tehsil_basin_rows,
        )
        conn.executemany(
            "INSERT INTO tehsil_subbasin_summary VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            tehsil_subbasin_rows,
        )
        conn.executemany(
            "INSERT INTO tehsil_subbasin_mws VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            tehsil_mws_rows,
        )
        meta_rows = [
            ("built_at", datetime.now(timezone.utc).isoformat()),
            ("source_dir", str(src_dir)),
            ("registry_source", str(registry.get("source") or "")),
            ("tehsil_files_indexed", str(files_indexed)),
            ("basin_count", str(len(basin_rows))),
            ("sub_basin_count", str(len(subbasin_rows))),
            ("tehsil_mws_rows", str(len(tehsil_mws_rows))),
        ]
        conn.executemany("INSERT INTO metadata VALUES (?, ?)", meta_rows)
        conn.commit()
    finally:
        conn.close()

    if with_geometries:
        _append_dissolved_geometries(src_dir, tmp_path, basin_rows, subbasin_rows, stdout=stdout)

    os.replace(tmp_path, out_path)
    clear_basin_index_cache()

    return {
        "output_path": str(out_path),
        "tehsil_files_indexed": files_indexed,
        "basin_count": len(basin_rows),
        "sub_basin_count": len(subbasin_rows),
        "tehsil_basin_rows": len(tehsil_basin_rows),
        "tehsil_subbasin_rows": len(tehsil_subbasin_rows),
        "tehsil_mws_rows": len(tehsil_mws_rows),
        "unmapped_codes": sorted(unmapped_codes),
    }


def _append_dissolved_geometries(src_dir: Path, gpkg_path: Path, basin_rows, subbasin_rows, stdout=None):
    """Optionally dissolve MWS polygons into ``sub_basin_boundaries`` & ``basin_boundaries``."""
    import geopandas as gpd
    from shapely.geometry import shape
    from shapely.ops import unary_union

    sb_geoms = defaultdict(list)
    seen_uids = set()
    files = sorted(glob.glob(str(src_dir / "*" / "*" / "*" / "*.geojson")))
    for fp in files:
        with open(fp, "r", encoding="utf-8") as f:
            payload = json.load(f)
        for feat in payload.get("features") or []:
            props = (feat or {}).get("properties") or {}
            uid = str(props.get("uid") or "").strip()
            ba = _normalize_code(props.get("bacode") or "")
            sb = str(props.get("sbcode") or "").strip().upper()
            geom = (feat or {}).get("geometry")
            if not uid or not ba or not sb or not geom or uid in seen_uids:
                continue
            seen_uids.add(uid)
            try:
                g = shape(geom)
                if not g.is_valid:
                    g = g.buffer(0)
                if not g.is_empty:
                    sb_geoms[(ba, sb)].append(g)
            except Exception:
                continue

    sb_name_map = {(r[0], r[1]): r[2] for r in subbasin_rows}
    ba_name_map = {r[0]: r[1] for r in basin_rows}

    sb_records = []
    ba_geoms = defaultdict(list)
    for (ba, sb), geoms in sorted(sb_geoms.items()):
        dissolved = unary_union(geoms)
        sb_records.append(
            {
                "bacode": ba,
                "sbcode": sb,
                "basin_name": ba_name_map.get(ba, f"Basin {ba}"),
                "sub_basin_name": sb_name_map.get((ba, sb), f"Sub-Basin {sb}"),
                "geometry": dissolved,
            }
        )
        ba_geoms[ba].append(dissolved)

    ba_records = []
    for ba, geoms in sorted(ba_geoms.items()):
        ba_records.append(
            {
                "bacode": ba,
                "basin_name": ba_name_map.get(ba, f"Basin {ba}"),
                "geometry": unary_union(geoms),
            }
        )

    if sb_records:
        gpd.GeoDataFrame(sb_records, crs="EPSG:4326").to_file(
            str(gpkg_path), layer="sub_basin_boundaries", driver="GPKG"
        )
    if ba_records:
        gpd.GeoDataFrame(ba_records, crs="EPSG:4326").to_file(
            str(gpkg_path), layer="basin_boundaries", driver="GPKG"
        )
    if stdout:
        stdout.write(
            f"Wrote {len(ba_records)} basin polygons and {len(sb_records)} sub-basin polygons.\n"
        )


# ---------------------------------------------------------------------------
# Fast Read-Only GeoPackage Queries
# ---------------------------------------------------------------------------


def _open_readonly_gpkg(gpkg_path=None) -> sqlite3.Connection:
    path = resolve_basin_gpkg_path(gpkg_path)
    if not path or not os.path.exists(path):
        raise BasinIndexUnavailableError(
            f"Basin index GeoPackage not found at '{path}'. "
            "Run 'python manage.py build_basin_index' to generate it."
        )
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def _load_catalog(gpkg_path=None) -> dict:
    """
    Load the basins & sub-basins catalog from the GeoPackage, cached in memory
    by ``(path, mtime_ns, size)``.
    """
    path = resolve_basin_gpkg_path(gpkg_path)
    if not path or not os.path.exists(path):
        raise BasinIndexUnavailableError(
            f"Basin index GeoPackage not found at '{path}'. "
            "Run 'python manage.py build_basin_index' to generate it."
        )
    st = os.stat(path)
    sig = (st.st_mtime_ns, st.st_size)

    with _CATALOG_CACHE_LOCK:
        cached = _CATALOG_CACHE.get(path)
        if cached is not None and cached[0] == sig:
            return cached[1]

    conn = _open_readonly_gpkg(path)
    try:
        basins_by_code = OrderedDict()
        basins_list = []
        for row in conn.execute(
            "SELECT bacode, basin_name, aliases_json, sub_basin_count, tehsil_count, "
            "unique_mws_count, total_area_ha, states_json FROM basins ORDER BY basin_name"
        ):
            entry = {
                "basin_code": row["bacode"],
                "basin_name": row["basin_name"],
                "aliases": json.loads(row["aliases_json"] or "[]"),
                "sub_basin_count": row["sub_basin_count"],
                "tehsil_count": row["tehsil_count"],
                "unique_mws_count": row["unique_mws_count"],
                "total_area_ha": row["total_area_ha"],
                "states": json.loads(row["states_json"] or "[]"),
                "sub_basins": [],
            }
            basins_by_code[row["bacode"]] = entry
            basins_list.append(entry)

        sub_basins_list = []
        sub_basins_by_key = {}
        for row in conn.execute(
            "SELECT bacode, sbcode, sub_basin_name, aliases_json, tehsil_count, "
            "unique_mws_count, total_area_ha, states_json "
            "FROM sub_basins ORDER BY bacode, sub_basin_name"
        ):
            parent = basins_by_code.get(row["bacode"])
            sb_entry = {
                "basin_code": row["bacode"],
                "basin_name": parent["basin_name"] if parent else f"Basin {row['bacode']}",
                "sub_basin_code": row["sbcode"],
                "sub_basin_name": row["sub_basin_name"],
                "aliases": json.loads(row["aliases_json"] or "[]"),
                "tehsil_count": row["tehsil_count"],
                "unique_mws_count": row["unique_mws_count"],
                "total_area_ha": row["total_area_ha"],
                "states": json.loads(row["states_json"] or "[]"),
            }
            sub_basins_list.append(sb_entry)
            sub_basins_by_key[(row["bacode"], row["sbcode"])] = sb_entry
            if parent is not None:
                parent["sub_basins"].append(sb_entry)

        catalog = {
            "basins": basins_list,
            "basins_by_code": basins_by_code,
            "sub_basins": sub_basins_list,
            "sub_basins_by_key": sub_basins_by_key,
        }
    finally:
        conn.close()

    with _CATALOG_CACHE_LOCK:
        _CATALOG_CACHE[path] = (sig, catalog)
    return catalog


def _build_soi_slug_maps(state_obj=None, district_obj=None):
    """Build slug-to-SOI lookups for mapping GeoPackage slugs to exact SOI names/IDs."""
    state_map = {}
    for st in StateSOI.objects.all():
        state_map[valid_gee_text(st.state_name.lower())] = st.state_name

    tehsils_qs = TehsilSOI.objects.select_related("district", "district__state")
    if state_obj is not None:
        tehsils_qs = tehsils_qs.filter(district__state=state_obj)
    if district_obj is not None:
        tehsils_qs = tehsils_qs.filter(district=district_obj)

    tehsil_map = {}
    for t_obj in tehsils_qs:
        key = (
            valid_gee_text(t_obj.district.state.state_name.lower()),
            valid_gee_text(t_obj.district.district_name.lower()),
            valid_gee_text(t_obj.tehsil_name.lower()),
        )
        tehsil_map[key] = t_obj
    return state_map, tehsil_map


def _slug_to_display(slug: str, state_map: dict = None) -> str:
    if state_map and slug in state_map:
        return state_map[slug]
    return " ".join(part.capitalize() for part in str(slug or "").split("_") if part)


def resolve_basin_and_subbasin(
    basin_query=None, sub_basin_query=None, *, gpkg_path=None
):
    """
    Resolve ``basin`` and/or ``sub_basin`` query strings using tiered fuzzy matching.

    Returns ``(basin_entry, sub_basin_entry_or_None, match_info_dict)``.
    """
    catalog = _load_catalog(gpkg_path)
    basins = catalog["basins"]
    all_sub_basins = catalog["sub_basins"]

    if not basin_query and not sub_basin_query:
        raise ValueError("Provide at least one of 'basin' or 'sub_basin'.")

    matched_basin = None
    matched_sub = None
    match_info = {}

    if basin_query:
        matched_basin, b_info = _match_entity(
            basin_query,
            basins,
            code_key="basin_code",
            name_key="basin_name",
            label="basin",
        )
        match_info["basin"] = b_info

    if sub_basin_query:
        if matched_basin is not None:
            scoped_subs = matched_basin["sub_basins"]
            try:
                matched_sub, sb_info = _match_entity(
                    sub_basin_query,
                    scoped_subs,
                    code_key="sub_basin_code",
                    name_key="sub_basin_name",
                    label="sub_basin",
                    context=f"in basin '{matched_basin['basin_name']}' ({matched_basin['basin_code']})",
                )
            except UnknownLocationError as scoped_exc:
                # Helpful cross-check: did they name a sub-basin from a *different* basin?
                try:
                    other_sub, _ = _match_entity(
                        sub_basin_query,
                        all_sub_basins,
                        code_key="sub_basin_code",
                        name_key="sub_basin_name",
                        label="sub_basin",
                    )
                except UnknownLocationError:
                    raise scoped_exc
                if other_sub["basin_code"] != matched_basin["basin_code"]:
                    raise UnknownLocationError(
                        f"Sub-basin '{other_sub['sub_basin_name']}' ({other_sub['sub_basin_code']}) "
                        f"belongs to basin '{other_sub['basin_name']}' ({other_sub['basin_code']}), "
                        f"not '{matched_basin['basin_name']}' ({matched_basin['basin_code']})."
                    )
                raise scoped_exc
            match_info["sub_basin"] = sb_info
        else:
            matched_sub, sb_info = _match_entity(
                sub_basin_query,
                all_sub_basins,
                code_key="sub_basin_code",
                name_key="sub_basin_name",
                label="sub_basin",
            )
            matched_basin = catalog["basins_by_code"][matched_sub["basin_code"]]
            match_info["sub_basin"] = sb_info
            match_info["basin"] = {
                "query": None,
                "matched_name": matched_basin["basin_name"],
                "matched_code": matched_basin["basin_code"],
                "match_type": "inferred_from_sub_basin",
                "score": 1.0,
            }

    return matched_basin, matched_sub, match_info


# ---------------------------------------------------------------------------
# Public API v2 Inventory Builders
# ---------------------------------------------------------------------------


def list_basins_inventory(
    *,
    include_sub_basins=True,
    gpkg_path=None,
):
    """
    List all India-WRIS river basins and (optionally) their sub-basins with
    canonical names, codes, tehsil counts, deduplicated MWS counts, total
    areas, and states spanned.
    """
    catalog = _load_catalog(gpkg_path)
    state_map = {
        valid_gee_text(st.state_name.lower()): st.state_name
        for st in StateSOI.objects.all()
    }

    selected_basins = catalog["basins"]
    formatted_basins = []
    total_sub_basins = 0
    for b in selected_basins:
        total_sub_basins += len(b["sub_basins"])
        item = {
            "basin_code": b["basin_code"],
            "basin_name": b["basin_name"],
            "sub_basin_count": b["sub_basin_count"],
            "tehsil_count": b["tehsil_count"],
            "unique_mws_count": b["unique_mws_count"],
            "total_area_ha": b["total_area_ha"],
            "states": sorted({_slug_to_display(s, state_map) for s in b["states"]}),
        }
        if include_sub_basins:
            item["sub_basins"] = [
                {
                    "sub_basin_code": sb["sub_basin_code"],
                    "sub_basin_name": sb["sub_basin_name"],
                    "tehsil_count": sb["tehsil_count"],
                    "unique_mws_count": sb["unique_mws_count"],
                    "total_area_ha": sb["total_area_ha"],
                    "states": sorted(
                        {_slug_to_display(s, state_map) for s in sb["states"]}
                    ),
                }
                for sb in b["sub_basins"]
            ]
        formatted_basins.append(item)

    payload = {
        "basin_count": len(formatted_basins),
        "sub_basin_count": total_sub_basins,
        "basins": formatted_basins,
        "basin_field_hints": dict(BASIN_LIST_FIELD_HINTS),
    }
    return round_floats(payload, precision=2)


def describe_basin_inventory(
    basin_query=None,
    sub_basin_query=None,
    *,
    include_tehsils=True,
    state_name=None,
    district_name=None,
    requested_datasets=None,
    include_datasets=False,
    include_mws=False,
    limit=None,
    offset=0,
    gpkg_path=None,
):
    """
    Describe an India-WRIS river ``basin`` and/or ``sub_basin`` (with fuzzy name
    matching): returns canonical metadata, sub-basins, states spanned,
    deduplicated MWS count & area, overlapping SOI tehsils (when
    ``include_tehsils=True``), optional per-tehsil dataset availability flags,
    and optional paginated deduplicated micro-watersheds (``include_mws=True``).
    """
    if district_name and not state_name:
        raise ValueError("'state' is required when filtering by 'district'.")

    state_obj = None
    district_obj = None
    state_slug_filter = None
    district_slug_filter = None
    if state_name:
        state_obj, district_obj = _resolve_state_and_district(state_name, district_name)
        state_slug_filter = valid_gee_text(state_obj.state_name.lower())
        if district_obj is not None:
            district_slug_filter = valid_gee_text(district_obj.district_name.lower())

    matched_basin, matched_sub, match_info = resolve_basin_and_subbasin(
        basin_query, sub_basin_query, gpkg_path=gpkg_path
    )
    bacode = matched_basin["basin_code"]
    sbcode = matched_sub["sub_basin_code"] if matched_sub else None

    catalog = _load_catalog(gpkg_path)
    sub_name_lookup = {
        sb["sub_basin_code"]: sb["sub_basin_name"]
        for sb in catalog["basins_by_code"][bacode]["sub_basins"]
    }

    conn = _open_readonly_gpkg(gpkg_path)
    try:
        where_clauses = ["bacode = ?"]
        params = [bacode]
        if sbcode:
            where_clauses.append("sbcode = ?")
            params.append(sbcode)
        if state_slug_filter:
            where_clauses.append("state_slug = ?")
            params.append(state_slug_filter)
        if district_slug_filter:
            where_clauses.append("district_slug = ?")
            params.append(district_slug_filter)
        where_sql = " AND ".join(where_clauses)

        if sbcode:
            tehsil_sql = (
                "SELECT state_slug, district_slug, tehsil_slug, "
                "mws_count_in_subbasin AS mws_in_scope, total_tehsil_mws_count, "
                "area_in_subbasin_ha AS area_in_scope, NULL AS sub_basin_codes_json "
                f"FROM tehsil_subbasin_summary WHERE {where_sql} "
                "ORDER BY state_slug, district_slug, tehsil_slug"
            )
        else:
            tehsil_sql = (
                "SELECT state_slug, district_slug, tehsil_slug, "
                "mws_count_in_basin AS mws_in_scope, total_tehsil_mws_count, "
                "area_in_basin_ha AS area_in_scope, sub_basin_codes_json "
                f"FROM tehsil_basin_summary WHERE {where_sql} "
                "ORDER BY state_slug, district_slug, tehsil_slug"
            )
        raw_tehsil_rows = list(conn.execute(tehsil_sql, params))

        # Deduplicated MWS count & area in the filtered scope
        if state_slug_filter or district_slug_filter:
            agg_row = conn.execute(
                "SELECT COUNT(*) AS cnt, ROUND(SUM(area_in_ha), 2) AS total_area FROM ("
                "  SELECT mws_uid, MAX(area_in_ha) AS area_in_ha "
                f"  FROM tehsil_subbasin_mws WHERE {where_sql} GROUP BY mws_uid"
                ")",
                params,
            ).fetchone()
            scope_unique_mws_count = agg_row["cnt"] if agg_row else 0
            scope_total_area_ha = agg_row["total_area"] if agg_row else None
        else:
            scope_src = matched_sub if matched_sub else matched_basin
            scope_unique_mws_count = scope_src["unique_mws_count"]
            scope_total_area_ha = scope_src["total_area_ha"]

        mws_rows_out = None
        mws_pagination = None
        if include_mws:
            eff_limit = DEFAULT_MWS_LIMIT if limit is None else min(max(int(limit), 1), MAX_MWS_LIMIT)
            eff_offset = max(int(offset or 0), 0)
            mws_sql = (
                "SELECT mws_uid, MAX(watershed_code) AS watershed_code, "
                "MAX(area_in_ha) AS area_in_ha, MAX(bacode) AS bacode, MAX(sbcode) AS sbcode, "
                "GROUP_CONCAT(DISTINCT state_slug || '/' || district_slug || '/' || tehsil_slug) AS tehsil_paths "
                f"FROM tehsil_subbasin_mws WHERE {where_sql} "
                "GROUP BY mws_uid ORDER BY mws_uid LIMIT ? OFFSET ?"
            )
            fetched_mws = list(conn.execute(mws_sql, [*params, eff_limit, eff_offset]))
            mws_rows_out = []
            for mr in fetched_mws:
                mws_sb = mr["sbcode"]
                mws_rows_out.append(
                    {
                        "mws_id": mr["mws_uid"],
                        "watershed_code": mr["watershed_code"],
                        "area_in_ha": mr["area_in_ha"],
                        "basin_code": mr["bacode"],
                        "sub_basin_code": mws_sb,
                        "sub_basin_name": sub_name_lookup.get(mws_sb),
                        "tehsil_paths": sorted((mr["tehsil_paths"] or "").split(","))
                        if mr["tehsil_paths"]
                        else [],
                    }
                )
            has_more = (eff_offset + len(mws_rows_out)) < scope_unique_mws_count
            mws_pagination = {
                "total_unique_mws": scope_unique_mws_count,
                "limit": eff_limit,
                "offset": eff_offset,
                "returned": len(mws_rows_out),
                "has_more": has_more,
                "next_offset": eff_offset + len(mws_rows_out) if has_more else None,
            }
    finally:
        conn.close()

    # Map slugs to exact SOI State/District/Tehsil names and optional dataset flags
    state_map, tehsil_map = _build_soi_slug_maps(
        state_obj=state_obj, district_obj=district_obj
    )

    want_datasets = bool(include_tehsils) and (bool(requested_datasets) or bool(include_datasets))
    selected_keys = (
        tuple(requested_datasets)
        if requested_datasets
        else (COVERAGE_DATASET_KEYS if include_datasets else ())
    )

    matched_tehsil_ids = []
    if want_datasets:
        for row in raw_tehsil_rows:
            t_obj = tehsil_map.get(
                (row["state_slug"], row["district_slug"], row["tehsil_slug"])
            )
            if t_obj is not None:
                matched_tehsil_ids.append(t_obj.id)

    layer_index = (
        _fetch_layer_index(
            state_obj=state_obj,
            district_obj=district_obj,
            block_ids=matched_tehsil_ids,
        )
        if want_datasets
        else {}
    )

    tehsils_out = []
    states_present = set()
    for row in raw_tehsil_rows:
        st_slug = row["state_slug"]
        dist_slug = row["district_slug"]
        teh_slug = row["tehsil_slug"]
        t_obj = tehsil_map.get((st_slug, dist_slug, teh_slug))

        if t_obj is not None:
            states_present.add(t_obj.district.state.state_name)
        else:
            states_present.add(_slug_to_display(st_slug, state_map))

        if not include_tehsils:
            continue

        mws_in_scope = int(row["mws_in_scope"] or 0)
        total_tehsil_mws = int(row["total_tehsil_mws_count"] or 0)
        mws_share_pct = (
            round((mws_in_scope / total_tehsil_mws) * 100.0, 2)
            if total_tehsil_mws > 0
            else None
        )
        sb_codes = (
            [sbcode]
            if sbcode
            else json.loads(row["sub_basin_codes_json"] or "[]")
        )

        if t_obj is not None:
            d_obj = t_obj.district
            s_obj = d_obj.state
            entry = {
                "state_id": s_obj.id,
                "state": s_obj.state_name,
                "district_id": d_obj.id,
                "district": d_obj.district_name,
                "tehsil_id": t_obj.id,
                "tehsil": t_obj.tehsil_name,
                "app_enabled": bool(
                    s_obj.active_status and d_obj.active_status and t_obj.active_status
                ),
                "mws_count_in_basin": mws_in_scope,
                "total_tehsil_mws_count": total_tehsil_mws,
                "mws_share_pct": mws_share_pct,
                "area_in_basin_ha": row["area_in_scope"],
                "sub_basin_codes": sb_codes,
            }
            if want_datasets:
                flags = _compute_tehsil_flags(
                    s_obj,
                    d_obj,
                    t_obj,
                    layer_index.get(t_obj.id, _EMPTY_LAYER_SUMMARY),
                    selected_keys,
                    need_mws_count=False,
                )
                entry["layer_count"] = flags["layer_count"]
                entry["datasets"] = flags["datasets"]
        else:
            st_disp = _slug_to_display(st_slug, state_map)
            entry = {
                "state_id": None,
                "state": st_disp,
                "district_id": None,
                "district": _slug_to_display(dist_slug),
                "tehsil_id": None,
                "tehsil": _slug_to_display(teh_slug),
                "app_enabled": False,
                "mws_count_in_basin": mws_in_scope,
                "total_tehsil_mws_count": total_tehsil_mws,
                "mws_share_pct": mws_share_pct,
                "area_in_basin_ha": row["area_in_scope"],
                "sub_basin_codes": sb_codes,
            }
            if want_datasets:
                entry["layer_count"] = 0
                entry["datasets"] = {k: False for k in selected_keys}

        tehsils_out.append(entry)

    if include_tehsils:
        tehsils_out.sort(key=lambda r: (r["state"], r["district"], r["tehsil"]))

    payload = {
        "basin_code": matched_basin["basin_code"],
        "basin_name": matched_basin["basin_name"],
        "sub_basin_code": matched_sub["sub_basin_code"] if matched_sub else None,
        "sub_basin_name": matched_sub["sub_basin_name"] if matched_sub else None,
        "match_info": match_info,
        "state_filter": state_obj.state_name if state_obj else None,
        "district_filter": district_obj.district_name if district_obj else None,
        "states": sorted(states_present),
        "sub_basins": [
            {
                "sub_basin_code": sb["sub_basin_code"],
                "sub_basin_name": sb["sub_basin_name"],
                "tehsil_count": sb["tehsil_count"],
                "unique_mws_count": sb["unique_mws_count"],
                "total_area_ha": sb["total_area_ha"],
                "states": sorted({_slug_to_display(s, state_map) for s in sb["states"]}),
            }
            for sb in (
                [matched_sub] if matched_sub else matched_basin["sub_basins"]
            )
        ],
        "tehsil_count": len(raw_tehsil_rows),
        "unique_mws_count": scope_unique_mws_count,
        "total_area_ha": scope_total_area_ha,
        "notes": [_BASIN_OVERLAP_NOTE],
        "basin_tehsil_field_hints": dict(BASIN_TEHSIL_LIST_FIELD_HINTS),
    }

    if include_tehsils:
        payload["tehsils"] = tehsils_out
    if include_mws:
        payload["mws_pagination"] = mws_pagination
        payload["mws"] = mws_rows_out

    return round_floats(payload, precision=2)


# Backwards-compatible alias for internal callers/tests
list_basin_tehsils_inventory = describe_basin_inventory
