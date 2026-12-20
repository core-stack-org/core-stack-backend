"""Runtime Pan-India fuzzy gazetteer with SQLite FTS5/R-tree and in-memory fallback."""

from __future__ import annotations

import json
import os
import re
import sqlite3
import threading
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

from utilities.location_codes import encode_digipin, encode_olc, normalize_digipin, normalize_olc
from utilities.pipelines.admin import format_admin_name
from utilities.pipelines.data_paths import resolve_data_path

from .normalizer import (
    NormalizedNameBundle,
    canonical_state_key,
    normalize_name_bundle,
    to_ascii,
)

DEFAULT_GAZETTEER_REL = "data/base_resources/search/cs_pan_india_fuzzy_gazetteer.sqlite"
CORE_IN_MEMORY_TYPES = frozenset({"state", "district", "tehsil", "basin", "sub_basin", "pipeline"})
LARGE_SQLITE_TYPES = frozenset({"gram_panchayat", "village", "pincode", "mws", "waterbody"})

_CACHE_LOCK = threading.Lock()
_GAZETTEER_CACHE: dict[str, "PanIndiaGazetteer"] = {}


def clear_gazetteer_caches() -> None:
    """Clear singleton gazetteer caches (primarily for tests)."""

    with _CACHE_LOCK:
        for gaz in _GAZETTEER_CACHE.values():
            gaz.close()
        _GAZETTEER_CACHE.clear()


def resolve_gazetteer_path(explicit_path: str | Path | None = None) -> Path | None:
    """Locate cs_pan_india_fuzzy_gazetteer.sqlite if built on disk."""

    if explicit_path:
        p = Path(explicit_path).expanduser()
        return p if p.is_file() else None

    env_path = os.environ.get("CORESTACK_FUZZY_GAZETTEER_PATH", "").strip()
    if env_path:
        p = Path(env_path).expanduser()
        if p.is_file():
            return p

    for rel in (
        DEFAULT_GAZETTEER_REL,
        "{DATA_DIR}/search/cs_pan_india_fuzzy_gazetteer.sqlite",
    ):
        cand = resolve_data_path(rel)
        if cand.is_file():
            return cand
    return None


def _resolve_facilities_gpkg_path() -> Path | None:
    try:
        from django.conf import settings as dj_settings

        if dj_settings.configured:
            cfg = getattr(dj_settings, "CS_PAN_INDIA_FACILITIES_GPKG_PATH", None)
            if cfg:
                p = Path(str(cfg))
                return p if p.is_file() else None
    except Exception:
        pass
    env_p = os.environ.get("CS_PAN_INDIA_FACILITIES_GPKG_PATH", "").strip()
    if env_p:
        p = Path(env_p)
        return p if p.is_file() else None
    cand = resolve_data_path("data/base_resources/cs_pan_india_facilities.gpkg")
    return cand if cand.is_file() else None


def _resolve_cs_admin_gpkg_fallback() -> Path | None:
    try:
        from django.conf import settings as dj_settings

        if dj_settings.configured:
            cfg = getattr(dj_settings, "CS_ADMIN_STANDARD_GPKG_PATH", None)
            if cfg is not None:
                p = Path(str(cfg))
                return p if p.is_file() else None
    except Exception:
        pass
    cand = resolve_data_path("data/base_resources/cs_admin_standard.gpkg")
    return cand if cand.is_file() else None


def _clean_disp(val: Any) -> str:
    if val is None or (isinstance(val, float) and val != val):
        return ""
    s = to_ascii(str(val)).strip()
    return (format_admin_name(s) or s) if s else ""


def _row_to_entity_dict(row: tuple[Any, ...]) -> dict[str, Any]:
    (
        pk,
        etype,
        eid,
        name,
        display_title,
        aliases_text,
        state_name,
        district_name,
        tehsil_name,
        gp_name,
        state_key,
        district_key,
        tehsil_key,
        norm_name,
        compact_key,
        phonetic_key,
        consonant_key,
        numeric_tokens,
        is_generic,
        clat,
        clon,
        minx,
        maxx,
        miny,
        maxy,
        olc,
        digipin,
        meta_json,
    ) = row
    try:
        meta = json.loads(meta_json) if meta_json else {}
    except Exception:
        meta = {}
    return {
        "pk": pk,
        "entity_type": etype,
        "entity_id": eid,
        "name": name,
        "display_title": display_title,
        "aliases_text": aliases_text or "",
        "state_name": state_name or "",
        "district_name": district_name or "",
        "tehsil_name": tehsil_name or "",
        "gp_name": gp_name or "",
        "state_key": state_key or "",
        "district_key": district_key or "",
        "tehsil_key": tehsil_key or "",
        "norm_name": norm_name or "",
        "compact_key": compact_key or "",
        "phonetic_key": phonetic_key or "",
        "consonant_key": consonant_key or "",
        "numeric_tokens": tuple(numeric_tokens.split(",")) if numeric_tokens else (),
        "is_generic": bool(is_generic),
        "centroid_lat": float(clat) if clat is not None else None,
        "centroid_lon": float(clon) if clon is not None else None,
        "minx": float(minx) if minx is not None else None,
        "maxx": float(maxx) if maxx is not None else None,
        "miny": float(miny) if miny is not None else None,
        "maxy": float(maxy) if maxy is not None else None,
        "olc": olc or "",
        "digipin": digipin or "",
        "metadata": meta,
    }


_ENTITY_SELECT_COLS = """
    e.id, e.entity_type, e.entity_id, e.name, e.display_title, e.aliases_text,
    e.state_name, e.district_name, e.tehsil_name, e.gp_name,
    e.state_key, e.district_key, e.tehsil_key,
    e.norm_name, e.compact_key, e.phonetic_key, e.consonant_key,
    e.numeric_tokens, e.is_generic,
    e.centroid_lat, e.centroid_lon, e.minx, e.maxx, e.miny, e.maxy,
    e.olc, e.digipin, e.metadata_json
"""


def _build_bundle_for_entity(ent: Mapping[str, Any]) -> NormalizedNameBundle:
    raw = str(ent.get("name") or "")
    norm_n = str(ent.get("norm_name") or "")
    comp_k = str(ent.get("compact_key") or "")
    phon_k = str(ent.get("phonetic_key") or "")
    cons_k = str(ent.get("consonant_key") or "")
    if norm_n and comp_k and ent.get("entity_type") != "state":
        merged_vars = [norm_n]
        for item in str(ent.get("aliases_text") or "").split("|"):
            item = item.strip().lower()
            if item and len(item) <= 80:
                cleaned = re.sub(r"[^a-z0-9]+", " ", item).strip()
                if cleaned and cleaned not in merged_vars:
                    merged_vars.append(cleaned)
        return NormalizedNameBundle(
            raw=raw,
            norm_name=norm_n,
            compact_key=comp_k,
            phonetic_key=phon_k,
            consonant_key=cons_k,
            variants=tuple(merged_vars),
            numeric_tokens=tuple(ent.get("numeric_tokens") or ()),
            is_generic=bool(ent.get("is_generic")),
        )

    include_st_abbr = ent.get("entity_type") == "state"
    base = normalize_name_bundle(raw, include_state_abbreviations=include_st_abbr)
    extra = [
        p.strip().lower()
        for p in str(ent.get("aliases_text") or "").split("|")
        if p.strip()
    ]
    if not extra:
        return base
    merged_vars = list(base.variants)
    for item in extra:
        # Avoid turning giant catalog descriptions into full-string variants unless short
        if len(item) <= 80:
            cleaned = re.sub(r"[^a-z0-9]+", " ", to_ascii(item).lower()).strip()
            if cleaned and cleaned not in merged_vars:
                merged_vars.append(cleaned)
    return NormalizedNameBundle(
        raw=base.raw,
        norm_name=base.norm_name,
        compact_key=base.compact_key,
        phonetic_key=base.phonetic_key,
        consonant_key=base.consonant_key,
        variants=tuple(merged_vars),
        numeric_tokens=base.numeric_tokens,
        is_generic=base.is_generic,
    )


_COMMON_TRIGRAM_SUFFIXES = frozenset(
    {
        "pur", "bad", "gar", "arh", "gan", "anj", "wal", "ndi", "pal",
        "hal", "kot", "des", "nag", "ali", "lli", "oor", "ore", "ong",
    }
)


def _fts5_trigram_query(text: str) -> str | None:
    """Build a selective FTS5 trigram MATCH expression that tolerates typos without full scans."""

    cleaned = re.sub(r"[^a-z0-9 ]+", " ", to_ascii(text).lower()).strip()
    tokens = [t for t in cleaned.split() if len(t) >= 3]
    if not tokens:
        compact = re.sub(r"[^a-z0-9]+", "", cleaned)
        if len(compact) < 3:
            return None
        tokens = [compact]

    # Pick longest non-trivial token(s) first
    tokens = sorted(dict.fromkeys(tokens), key=lambda t: (-len(t), t))[:2]
    clauses: list[str] = []
    for tok in tokens:
        n = len(tok)
        if n <= 4:
            clauses.append(f'"{tok}"')
        elif n <= 6:
            cands = [tok[:3], tok[-3:]]
            non_common = [g for g in cands if g not in _COMMON_TRIGRAM_SUFFIXES]
            chosen = list(dict.fromkeys(non_common or [tok[:3]]))
            clauses.extend(f'"{g}"' for g in chosen)
        else:
            # Split into start/mid/end 3-grams: a 1-char typo breaks at most one, so 2-of-3 match!
            g0 = tok[:3]
            mid = max(1, (n // 2) - 1)
            g1 = tok[mid : mid + 3]
            g2 = tok[-3:]
            tri = list(dict.fromkeys((g0, g1, g2)))
            if len(tri) >= 3:
                clauses.append(f'("{tri[0]}" AND "{tri[1]}")')
                clauses.append(f'("{tri[0]}" AND "{tri[2]}")')
                clauses.append(f'("{tri[1]}" AND "{tri[2]}")')
            elif len(tri) == 2:
                clauses.append(f'"{tri[0]}" AND "{tri[1]}"')
            else:
                clauses.append(f'"{tri[0]}"')
    unique = list(dict.fromkeys(clauses))
    if not unique:
        return None
    if len(unique) == 1:
        return unique[0]
    return " OR ".join(unique[:6])


class PanIndiaGazetteer:
    """Fast read-only Pan-India gazetteer over SQLite + runtime write-through overlay."""

    def __init__(self, db_path: Path | None = None) -> None:
        self.db_path: Path | None = db_path if (db_path and db_path.is_file()) else None
        self._tls = threading.local()
        self._load_lock = threading.Lock()
        self._core_loaded = False
        self._core_entities: list[dict[str, Any]] = []
        self._core_bundles: list[NormalizedNameBundle] = []
        self._runtime_lock = threading.Lock()
        self._runtime_entities: list[dict[str, Any]] = []
        self._runtime_bundles: list[NormalizedNameBundle] = []
        self._runtime_id_map: dict[tuple[str, str], list[int]] = {}
        self._runtime_olc_map: dict[str, list[int]] = {}
        self._runtime_digipin_map: dict[str, list[int]] = {}
        self._runtime_seen_keys: set[tuple[str, str]] = set()
        self._next_runtime_pk = -1
        try:
            self._max_runtime_entities = max(
                1000, int(os.environ.get("CORESTACK_MAX_RUNTIME_ENTITIES", "100000"))
            )
        except ValueError:
            self._max_runtime_entities = 100_000

    def close(self) -> None:
        for attr in ("conn", "admin_conn", "fac_conn"):
            conn = getattr(self._tls, attr, None)
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass
                setattr(self._tls, attr, None)
        self._tls.admin_gpkg_path = None
        self._tls.fac_gpkg_path = None
        self._tls.code_indexes = None

    def _has_code_indexes(self, conn: sqlite3.Connection) -> tuple[bool, bool]:
        cached = getattr(self._tls, "code_indexes", None)
        if cached is not None:
            return cached
        try:
            idx_names = {
                str(r[0])
                for r in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'entities'"
                ).fetchall()
            }
            res = ("idx_entities_olc" in idx_names, "idx_entities_digipin" in idx_names)
        except Exception:
            res = (False, False)
        self._tls.code_indexes = res
        return res

    def _connect(self) -> sqlite3.Connection | None:
        if self.db_path is None or not self.db_path.is_file():
            return None
        conn = getattr(self._tls, "conn", None)
        if conn is not None:
            return conn
        conn = sqlite3.connect(
            f"file:{self.db_path.as_posix()}?mode=ro",
            uri=True,
            timeout=3.0,
            check_same_thread=False,
        )
        conn.execute("PRAGMA temp_store = MEMORY")
        self._tls.conn = conn
        return conn

    def _connect_facilities(self) -> sqlite3.Connection | None:
        fac_path = _resolve_facilities_gpkg_path()
        if fac_path is None:
            return None
        cur_p = fac_path.as_posix()
        conn = getattr(self._tls, "fac_conn", None)
        if conn is not None and getattr(self._tls, "fac_gpkg_path", None) == cur_p:
            return conn
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
        conn = sqlite3.connect(
            f"file:{cur_p}?mode=ro",
            uri=True,
            timeout=3.0,
            check_same_thread=False,
        )
        self._tls.fac_conn = conn
        self._tls.fac_gpkg_path = cur_p
        return conn

    def verify_point_village_fids(self, lat: float, lon: float) -> set[int]:
        """Return exact cs_admin_standard fids whose polygon covers (lon, lat)."""
        gpkg = _resolve_cs_admin_gpkg_fallback()
        if gpkg is None:
            return set()
        try:
            from shapely import from_wkb
            from shapely.geometry import Point
        except Exception:
            return set()
        cur_p = gpkg.as_posix()
        conn = getattr(self._tls, "admin_conn", None)
        if conn is None or getattr(self._tls, "admin_gpkg_path", None) != cur_p:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass
            try:
                conn = sqlite3.connect(
                    f"file:{cur_p}?mode=ro",
                    uri=True,
                    timeout=2.0,
                    check_same_thread=False,
                )
            except Exception:
                return set()
            self._tls.admin_conn = conn
            self._tls.admin_gpkg_path = cur_p

        try:
            rows = conn.execute(
                "SELECT s.fid, s.geom FROM rtree_cs_admin_standard_geom r "
                "JOIN cs_admin_standard s ON s.fid = r.id "
                "WHERE r.maxx >= ? AND r.minx <= ? AND r.maxy >= ? AND r.miny <= ? LIMIT 20",
                (float(lon), float(lon), float(lat), float(lat)),
            ).fetchall()
        except Exception:
            return set()

        pt = Point(float(lon), float(lat))
        env_sizes = {0: 0, 1: 32, 2: 48, 3: 48, 4: 64}
        hits: set[int] = set()
        for fid, blob in rows:
            if not isinstance(blob, (bytes, bytearray)) or len(blob) < 8 or blob[:2] != b"GP":
                continue
            env_ind = (blob[3] >> 1) & 0x07
            offset = 8 + env_sizes.get(env_ind, 0)
            try:
                geom = from_wkb(bytes(blob[offset:]))
                if geom is not None and geom.covers(pt):
                    hits.add(int(fid))
            except Exception:
                continue
        return hits

    def _ensure_core_loaded(self) -> None:
        if self._core_loaded:
            return
        with self._load_lock:
            if self._core_loaded:
                return
            conn = self._connect()
            if conn is not None:
                placeholders = ", ".join(["?"] * len(CORE_IN_MEMORY_TYPES))
                rows = conn.execute(
                    f"SELECT {_ENTITY_SELECT_COLS} FROM entities e WHERE e.entity_type IN ({placeholders})",
                    tuple(CORE_IN_MEMORY_TYPES),
                ).fetchall()
                ents = [_row_to_entity_dict(r) for r in rows]
            else:
                ents = self._build_in_memory_fallback_core()
            self._core_entities = ents
            self._core_bundles = [_build_bundle_for_entity(e) for e in ents]
            self._core_loaded = True

    def _build_in_memory_fallback_core(self) -> list[dict[str, Any]]:
        """Lightweight in-memory fallback when the built SQLite gazetteer is absent."""

        from utilities.scripts.build_pan_india_fuzzy_gazetteer import (
            _NormMemo,
            _build_admin_entities,
            _build_basins,
            _build_pipelines_and_catalog,
        )

        memo = _NormMemo()
        next_id = 1
        admin_rows, _, next_id = _build_admin_entities(memo, next_id)
        basin_rows, _, next_id = _build_basins(memo, next_id)
        pipe_rows, _, next_id = _build_pipelines_and_catalog(memo, next_id)
        return [_row_to_entity_dict(r) for r in (*admin_rows, *basin_rows, *pipe_rows)]

    def register_runtime_entities(
        self,
        entities: Sequence[Mapping[str, Any]],
    ) -> int:
        """Register dynamic in-memory MWS, waterbody, or admin entities at runtime."""

        added = 0
        with self._runtime_lock:
            for item in entities:
                if len(self._runtime_entities) >= self._max_runtime_entities:
                    break
                etype = str(item.get("entity_type") or "").strip().lower()
                eid = str(item.get("entity_id") or "").strip()
                name = str(item.get("name") or eid).strip()
                if not (etype and eid and name):
                    continue
                dedupe_key = (etype, eid)
                if dedupe_key in self._runtime_seen_keys:
                    continue
                self._runtime_seen_keys.add(dedupe_key)
                pk = self._next_runtime_pk
                self._next_runtime_pk -= 1
                st = _clean_disp(item.get("state_name") or item.get("state"))
                dt = _clean_disp(item.get("district_name") or item.get("district"))
                th = _clean_disp(item.get("tehsil_name") or item.get("tehsil"))
                gp = _clean_disp(item.get("gp_name"))
                sk = canonical_state_key(st)
                dk = normalize_name_bundle(dt).compact_key if dt else ""
                tk = normalize_name_bundle(th).compact_key if th else ""
                bundle = normalize_name_bundle(name, include_state_abbreviations=(etype == "state"))
                bbox = item.get("bbox")
                minx = float(bbox[0]) if bbox and len(bbox) == 4 else item.get("minx")
                miny = float(bbox[1]) if bbox and len(bbox) == 4 else item.get("miny")
                maxx = float(bbox[2]) if bbox and len(bbox) == 4 else item.get("maxx")
                maxy = float(bbox[3]) if bbox and len(bbox) == 4 else item.get("maxy")
                clat = item.get("centroid_lat")
                clon = item.get("centroid_lon")
                if clat is None and miny is not None and maxy is not None:
                    clat = (float(miny) + float(maxy)) * 0.5
                if clon is None and minx is not None and maxx is not None:
                    clon = (float(minx) + float(maxx)) * 0.5
                olc_val = str(item.get("olc") or "").strip().upper()
                dp_raw = str(item.get("digipin") or "").strip()
                dp_val = normalize_digipin(dp_raw) if dp_raw else ""
                if clat is not None and clon is not None:
                    if not olc_val:
                        try:
                            olc_val = encode_olc(float(clat), float(clon), code_length=10)
                        except Exception:
                            olc_val = ""
                    if not dp_val:
                        try:
                            dp_val = encode_digipin(float(clat), float(clon), level=10, strict=False) or ""
                        except Exception:
                            dp_val = ""
                ent = {
                    "pk": pk,
                    "entity_type": etype,
                    "entity_id": eid,
                    "name": name,
                    "display_title": str(item.get("display_title") or name),
                    "aliases_text": str(item.get("aliases_text") or ""),
                    "state_name": st,
                    "district_name": dt,
                    "tehsil_name": th,
                    "gp_name": gp,
                    "state_key": sk,
                    "district_key": dk,
                    "tehsil_key": tk,
                    "norm_name": bundle.norm_name,
                    "compact_key": bundle.compact_key,
                    "phonetic_key": bundle.phonetic_key,
                    "consonant_key": bundle.consonant_key,
                    "numeric_tokens": bundle.numeric_tokens,
                    "is_generic": bundle.is_generic,
                    "centroid_lat": float(clat) if clat is not None else None,
                    "centroid_lon": float(clon) if clon is not None else None,
                    "minx": float(minx) if minx is not None else None,
                    "maxx": float(maxx) if maxx is not None else None,
                    "miny": float(miny) if miny is not None else None,
                    "maxy": float(maxy) if maxy is not None else None,
                    "olc": olc_val,
                    "digipin": dp_val,
                    "metadata": dict(item.get("metadata") or {}),
                }
                idx = len(self._runtime_entities)
                self._runtime_entities.append(ent)
                self._runtime_bundles.append(_build_bundle_for_entity(ent))
                id_kind = {
                    "mws": "mws_id",
                    "waterbody": "waterbody_id",
                    "village": "village_id",
                    "gram_panchayat": "gp_id",
                    "pincode": "pincode",
                }.get(etype, f"{etype}_id")
                self._runtime_id_map.setdefault((id_kind, eid), []).append(idx)
                self._runtime_id_map.setdefault(("entity_id", eid), []).append(idx)
                for extra_pair in item.get("extra_ids") or ():
                    if isinstance(extra_pair, (list, tuple)) and len(extra_pair) == 2:
                        ekind, eval_s = str(extra_pair[0]).strip(), str(extra_pair[1]).strip()
                        if ekind and eval_s:
                            self._runtime_id_map.setdefault((ekind, eval_s), []).append(idx)
                if olc_val:
                    self._runtime_olc_map.setdefault(olc_val, []).append(idx)
                if dp_val:
                    self._runtime_digipin_map.setdefault(dp_val, []).append(idx)
                added += 1
        return added

    def core_candidates(
        self,
        *,
        types: Sequence[str] | None = None,
    ) -> list[tuple[dict[str, Any], NormalizedNameBundle]]:
        """Return in-memory core admin/basin/pipeline entities and prebuilt bundles."""

        self._ensure_core_loaded()
        type_set = set(types) if types else None
        out: list[tuple[dict[str, Any], NormalizedNameBundle]] = []
        for ent, bnd in zip(self._core_entities, self._core_bundles):
            if type_set and ent["entity_type"] not in type_set:
                continue
            out.append((ent, bnd))
        with self._runtime_lock:
            for ent, bnd in zip(self._runtime_entities, self._runtime_bundles):
                if ent["entity_type"] in CORE_IN_MEMORY_TYPES:
                    if type_set and ent["entity_type"] not in type_set:
                        continue
                    out.append((ent, bnd))
        return out

    def runtime_large_candidates(
        self,
        *,
        types: Sequence[str] | None = None,
    ) -> list[tuple[dict[str, Any], NormalizedNameBundle]]:
        """Return runtime overlay entities outside the core admin/basin/pipeline types."""

        type_set = set(types) if types else None
        out: list[tuple[dict[str, Any], NormalizedNameBundle]] = []
        with self._runtime_lock:
            for ent, bnd in zip(self._runtime_entities, self._runtime_bundles):
                if ent["entity_type"] in CORE_IN_MEMORY_TYPES:
                    continue
                if type_set and ent["entity_type"] not in type_set:
                    continue
                out.append((ent, bnd))
        return out

    def lookup_by_id(
        self,
        id_kinds: Sequence[str],
        id_value: str,
        *,
        types: Sequence[str] | None = None,
    ) -> list[dict[str, Any]]:
        """Exact lookup in entity_id_lookup + runtime overlay (+ facilities if requested)."""

        val = str(id_value or "").strip()
        if not val:
            return []
        type_set = set(types) if types else None
        results: list[dict[str, Any]] = []
        seen_keys: set[tuple[str, str, int]] = set()

        # Check runtime overlay
        with self._runtime_lock:
            for kind in id_kinds:
                for idx in self._runtime_id_map.get((kind, val), []):
                    ent = self._runtime_entities[idx]
                    if type_set and ent["entity_type"] not in type_set:
                        continue
                    k = (ent["entity_type"], ent["entity_id"], ent["pk"])
                    if k not in seen_keys:
                        seen_keys.add(k)
                        results.append(ent)

        # Check SQLite entity_id_lookup
        conn = self._connect()
        if conn is not None:
            kinds_clean = [str(k) for k in id_kinds if k]
            if kinds_clean:
                ph_k = ", ".join(["?"] * len(kinds_clean))
                params: list[Any] = [*kinds_clean, val, val.upper()]
                sql = (
                    f"SELECT DISTINCT {_ENTITY_SELECT_COLS} "
                    f"FROM entity_id_lookup l "
                    f"JOIN entities e ON e.id = l.entity_pk "
                    f"WHERE l.id_kind IN ({ph_k}) AND (l.id_value = ? OR l.id_value = ?)"
                )
                if type_set:
                    ph_t = ", ".join(["?"] * len(type_set))
                    sql += f" AND e.entity_type IN ({ph_t})"
                    params.extend(sorted(type_set))
                sql += " LIMIT 50"
                for row in conn.execute(sql, tuple(params)).fetchall():
                    ent = _row_to_entity_dict(row)
                    k = (ent["entity_type"], ent["entity_id"], ent["pk"])
                    if k not in seen_keys:
                        seen_keys.add(k)
                        results.append(ent)
        else:
            # Fallback to in-memory core entities by entity_id & cs_admin_standard fallback
            self._ensure_core_loaded()
            for ent in self._core_entities:
                if type_set and ent["entity_type"] not in type_set:
                    continue
                if str(ent["entity_id"]).upper() == val.upper():
                    k = (ent["entity_type"], ent["entity_id"], ent["pk"])
                    if k not in seen_keys:
                        seen_keys.add(k)
                        results.append(ent)

            if any(k in {"village_id", "pc11_village_id", "fid"} for k in id_kinds):
                results.extend(self._fallback_gpkg_by_id(val, seen_keys))

        if ("facility_uid" in id_kinds or (type_set and "facility" in type_set)) and (
            not type_set or "facility" in type_set
        ):
            results.extend(
                self.query_facilities(
                    facility_uid=val if "facility_uid" in id_kinds else None,
                    pincode=val if "pincode" in id_kinds else None,
                    limit=25,
                )
            )

        return results

    def lookup_by_location_code(
        self,
        *,
        olc: str | None = None,
        digipin: str | None = None,
        prefix: bool = False,
        types: Sequence[str] | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        """Lookup entities by indexed OLC (Plus Code) or DIGIPIN (exact or coarse prefix)."""

        type_set = set(types) if types else None
        results: list[dict[str, Any]] = []
        seen_keys: set[tuple[str, str, int]] = set()

        def _append(ent: dict[str, Any]) -> None:
            if type_set and ent["entity_type"] not in type_set:
                return
            k = (str(ent["entity_type"]), str(ent["entity_id"]), int(ent["pk"]))
            if k not in seen_keys:
                seen_keys.add(k)
                results.append(ent)

        olc_target = ""
        olc_is_prefix = bool(prefix)
        if olc:
            olc_clean = normalize_olc(str(olc))
            if olc_clean:
                if "0" in olc_clean.split("+", 1)[0]:
                    olc_target = olc_clean.split("+", 1)[0].rstrip("0")
                    olc_is_prefix = True
                elif olc_clean.endswith("+"):
                    olc_target = olc_clean
                    olc_is_prefix = True
                elif len(olc_clean) > 11 and "+" in olc_clean:
                    olc_target = olc_clean[:11]
                else:
                    olc_target = olc_clean

        dp_target = ""
        dp_is_prefix = bool(prefix)
        if digipin:
            dp_clean = normalize_digipin(str(digipin))
            if dp_clean:
                dp_target = dp_clean
                if len(dp_target) < 10:
                    dp_is_prefix = True

        if not olc_target and not dp_target:
            return []

        # 1. Runtime overlay (always fast, includes newly fetched MWS & waterbodies)
        with self._runtime_lock:
            if olc_target:
                if olc_is_prefix:
                    for code_k, idxs in self._runtime_olc_map.items():
                        if code_k.startswith(olc_target):
                            for idx in idxs:
                                _append(self._runtime_entities[idx])
                                if len(results) >= limit:
                                    break
                        if len(results) >= limit:
                            break
                else:
                    for idx in self._runtime_olc_map.get(olc_target, ()):
                        _append(self._runtime_entities[idx])
            if dp_target and len(results) < limit:
                if dp_is_prefix:
                    for code_k, idxs in self._runtime_digipin_map.items():
                        if code_k.startswith(dp_target):
                            for idx in idxs:
                                _append(self._runtime_entities[idx])
                                if len(results) >= limit:
                                    break
                        if len(results) >= limit:
                            break
                else:
                    for idx in self._runtime_digipin_map.get(dp_target, ()):
                        _append(self._runtime_entities[idx])

        # 2. SQLite partial B-tree index lookup (only when code indexes exist in this DB)
        conn = self._connect()
        if conn is not None and len(results) < limit:
            has_olc_idx, has_dp_idx = self._has_code_indexes(conn)
            rem = max(1, limit - len(results))
            if olc_target and has_olc_idx:
                params: list[Any] = []
                if olc_is_prefix:
                    hi = olc_target[:-1] + chr(ord(olc_target[-1]) + 1)
                    where = "e.olc != '' AND e.olc >= ? AND e.olc < ?"
                    params.extend([olc_target, hi])
                else:
                    where = "e.olc != '' AND e.olc = ?"
                    params.append(olc_target)
                if type_set:
                    ph_t = ", ".join(["?"] * len(type_set))
                    where += f" AND +e.entity_type IN ({ph_t})"
                    params.extend(sorted(type_set))
                params.append(rem)
                for row in conn.execute(
                    f"SELECT {_ENTITY_SELECT_COLS} FROM entities e WHERE {where} LIMIT ?",
                    tuple(params),
                ).fetchall():
                    _append(_row_to_entity_dict(row))

            rem = max(1, limit - len(results))
            if dp_target and has_dp_idx and len(results) < limit:
                params = []
                if dp_is_prefix:
                    hi = dp_target[:-1] + chr(ord(dp_target[-1]) + 1)
                    where = "e.digipin != '' AND e.digipin >= ? AND e.digipin < ?"
                    params.extend([dp_target, hi])
                else:
                    where = "e.digipin != '' AND e.digipin = ?"
                    params.append(dp_target)
                if type_set:
                    ph_t = ", ".join(["?"] * len(type_set))
                    where += f" AND +e.entity_type IN ({ph_t})"
                    params.extend(sorted(type_set))
                params.append(rem)
                for row in conn.execute(
                    f"SELECT {_ENTITY_SELECT_COLS} FROM entities e WHERE {where} LIMIT ?",
                    tuple(params),
                ).fetchall():
                    _append(_row_to_entity_dict(row))

        return results[:limit]

    def _fallback_gpkg_by_id(
        self,
        id_value: str,
        seen_keys: set[tuple[str, str, int]],
    ) -> list[dict[str, Any]]:
        gpkg = _resolve_cs_admin_gpkg_fallback()
        if gpkg is None:
            return []
        out: list[dict[str, Any]] = []
        try:
            with sqlite3.connect(f"file:{gpkg.as_posix()}?mode=ro", uri=True, timeout=2.0) as conn:
                rows = conn.execute(
                    """
                    SELECT s.fid, s.state_name, s.district_name, s.TEHSIL,
                           s.village_id, s.NAME, r.minx, r.maxx, r.miny, r.maxy
                    FROM cs_admin_standard s
                    JOIN rtree_cs_admin_standard_geom r ON s.fid = r.id
                    WHERE CAST(s.village_id AS TEXT) = ? OR CAST(s.fid AS TEXT) = ?
                    LIMIT 15
                    """,
                    (id_value, id_value),
                ).fetchall()
                for fid, st, dt, th, vid, vname, minx, maxx, miny, maxy in rows:
                    ent = self._gpkg_village_row_to_entity(fid, st, dt, th, vid, vname, minx, maxx, miny, maxy)
                    k = (ent["entity_type"], ent["entity_id"], ent["pk"])
                    if k not in seen_keys:
                        seen_keys.add(k)
                        out.append(ent)
        except Exception:
            pass
        return out

    def _gpkg_village_row_to_entity(
        self,
        fid: int,
        st: Any,
        dt: Any,
        th: Any,
        vid: Any,
        vname: Any,
        minx: float,
        maxx: float,
        miny: float,
        maxy: float,
    ) -> dict[str, Any]:
        st_disp = _clean_disp(st)
        dt_disp = _clean_disp(dt)
        th_disp = _clean_disp(th)
        v_disp = _clean_disp(vname) or f"Village {vid or fid}"
        bundle = normalize_name_bundle(v_disp)
        clat = round((float(miny) + float(maxy)) * 0.5, 6)
        clon = round((float(minx) + float(maxx)) * 0.5, 6)
        eid = str(vid) if vid is not None else f"fid:{fid}"
        loc = ", ".join(p for p in (th_disp, dt_disp, st_disp) if p)
        return {
            "pk": int(fid),
            "entity_type": "village",
            "entity_id": eid,
            "name": v_disp,
            "display_title": f"{v_disp} ({loc})" if loc else v_disp,
            "aliases_text": "",
            "state_name": st_disp,
            "district_name": dt_disp,
            "tehsil_name": th_disp,
            "gp_name": "",
            "state_key": canonical_state_key(st_disp),
            "district_key": normalize_name_bundle(dt_disp).compact_key if dt_disp else "",
            "tehsil_key": normalize_name_bundle(th_disp).compact_key if th_disp else "",
            "norm_name": bundle.norm_name,
            "compact_key": bundle.compact_key,
            "phonetic_key": bundle.phonetic_key,
            "consonant_key": bundle.consonant_key,
            "numeric_tokens": bundle.numeric_tokens,
            "is_generic": bundle.is_generic,
            "centroid_lat": clat,
            "centroid_lon": clon,
            "minx": float(minx),
            "maxx": float(maxx),
            "miny": float(miny),
            "maxy": float(maxy),
            "olc": "",
            "digipin": "",
            "metadata": {"fid": int(fid), "village_id": vid, "source": "cs_admin_standard_fallback"},
        }

    def query_large_by_name(
        self,
        q_bundle: NormalizedNameBundle,
        *,
        types: Sequence[str] | None = None,
        state_key: str | None = None,
        limit: int = 240,
    ) -> list[dict[str, Any]]:
        """Query SQLite B-trees + FTS5 trigram for GPs, villages, pincodes, MWS, waterbodies."""

        target_types = (
            [t for t in types if t in LARGE_SQLITE_TYPES]
            if types
            else sorted(LARGE_SQLITE_TYPES)
        )
        if not target_types:
            return []

        conn = self._connect()
        if conn is None:
            return self._fallback_gpkg_by_name(q_bundle, state_key=state_key, limit=limit)

        compact_keys = sorted(
            {
                re.sub(r"[^a-z0-9]+", "", v)
                for v in (q_bundle.variants or (q_bundle.norm_name,))
                if v
            }
            | ({q_bundle.compact_key} if q_bundle.compact_key else set())
        )
        phonetic_keys = sorted(
            {
                normalize_name_bundle(v).phonetic_key
                for v in (q_bundle.variants or (q_bundle.norm_name,))
                if v
            }
            | ({q_bundle.phonetic_key} if q_bundle.phonetic_key else set())
        )
        consonant_keys = sorted(
            {
                normalize_name_bundle(v).consonant_key
                for v in (q_bundle.variants or (q_bundle.norm_name,))
                if v
            }
            | ({q_bundle.consonant_key} if q_bundle.consonant_key else set())
        )

        collected: dict[int, dict[str, Any]] = {}
        ph_t = ", ".join(["?"] * len(target_types))
        # Prefix unary '+' disables entity_type/state_key indexes so SQLite always drives from
        # compact_key / phonetic_key / consonant_key / entities_fts rather than scanning 659k villages.
        base_filter = f"+e.entity_type IN ({ph_t}) AND e.is_generic = 0"
        base_params: list[Any] = list(target_types)
        if state_key:
            base_filter += " AND +e.state_key = ?"
            base_params.append(state_key)

        def _collect(sql: str, params: Sequence[Any]) -> None:
            for row in conn.execute(sql, tuple(params)).fetchall():
                pk = int(row[0])
                if pk not in collected:
                    collected[pk] = _row_to_entity_dict(row)

        # Tier A: Exact compact_key / phonetic_key / consonant_key via B-tree
        if compact_keys:
            ph_c = ", ".join(["?"] * len(compact_keys))
            _collect(
                f"SELECT {_ENTITY_SELECT_COLS} FROM entities e WHERE {base_filter} AND e.compact_key IN ({ph_c}) LIMIT ?",
                (*base_params, *compact_keys, limit),
            )
        if len(collected) < limit and phonetic_keys and len(q_bundle.compact_key) >= 4:
            ph_p = ", ".join(["?"] * len(phonetic_keys))
            _collect(
                f"SELECT {_ENTITY_SELECT_COLS} FROM entities e WHERE {base_filter} AND e.phonetic_key IN ({ph_p}) LIMIT ?",
                (*base_params, *phonetic_keys, limit),
            )
        if len(collected) < 80 and consonant_keys and len(q_bundle.consonant_key) >= 4:
            ph_k = ", ".join(["?"] * len(consonant_keys))
            _collect(
                f"SELECT {_ENTITY_SELECT_COLS} FROM entities e WHERE {base_filter} AND e.consonant_key IN ({ph_k}) LIMIT ?",
                (*base_params, *consonant_keys, limit),
            )

        # Tier B: Consonant prefix B-tree range scan for slight length changes (e.g. missing trailing char)
        if len(collected) < 40 and len(q_bundle.consonant_key) >= 4:
            ck = q_bundle.consonant_key
            hi = ck[:-1] + chr(ord(ck[-1]) + 1)
            _collect(
                f"SELECT {_ENTITY_SELECT_COLS} FROM entities e WHERE {base_filter} AND e.consonant_key >= ? AND e.consonant_key < ? LIMIT ?",
                (*base_params, ck, hi, min(100, limit)),
            )

        # Tier C: FTS5 trigram substring / alias recall
        if len(collected) < 60 and len(q_bundle.compact_key) >= 3:
            fts_expr = _fts5_trigram_query(q_bundle.norm_name)
            if fts_expr:
                try:
                    _collect(
                        f"SELECT {_ENTITY_SELECT_COLS} FROM entities_fts f "
                        f"JOIN entities e ON e.id = f.rowid "
                        f"WHERE entities_fts MATCH ? AND {base_filter} LIMIT ?",
                        (fts_expr, *base_params, limit),
                    )
                except sqlite3.OperationalError:
                    pass

        return list(collected.values())

    def _fallback_gpkg_by_name(
        self,
        q_bundle: NormalizedNameBundle,
        *,
        state_key: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        gpkg = _resolve_cs_admin_gpkg_fallback()
        if gpkg is None or not q_bundle.norm_name:
            return []
        out: list[dict[str, Any]] = []
        try:
            with sqlite3.connect(f"file:{gpkg.as_posix()}?mode=ro", uri=True, timeout=2.0) as conn:
                # Only scan directly if small fallback GPKG (e.g. unit test synthetic GPKG)
                cnt = conn.execute("SELECT COUNT(*) FROM cs_admin_standard").fetchone()[0]
                if cnt > 25_000 and not state_key:
                    return []
                sql = (
                    "SELECT s.fid, s.state_name, s.district_name, s.TEHSIL, "
                    "s.village_id, s.NAME, r.minx, r.maxx, r.miny, r.maxy "
                    "FROM cs_admin_standard s JOIN rtree_cs_admin_standard_geom r ON s.fid = r.id "
                    "WHERE lower(s.NAME) LIKE ? LIMIT ?"
                )
                for fid, st, dt, th, vid, vname, minx, maxx, miny, maxy in conn.execute(
                    sql, (f"%{q_bundle.norm_name}%", limit)
                ).fetchall():
                    ent = self._gpkg_village_row_to_entity(fid, st, dt, th, vid, vname, minx, maxx, miny, maxy)
                    if state_key and ent["state_key"] != state_key:
                        continue
                    out.append(ent)
        except Exception:
            pass
        return out

    def query_spatial(
        self,
        bbox: tuple[float, float, float, float],
        *,
        types: Sequence[str] | None = None,
        limit: int = 400,
        center: tuple[float, float] | None = None,
    ) -> list[dict[str, Any]]:
        """Query R-tree intersecting bbox across SQLite + runtime overlay."""

        minx, miny, maxx, maxy = bbox
        type_set = set(types) if types else None
        results: list[dict[str, Any]] = []
        seen_pks: set[tuple[str, str, int]] = set()

        def _push(ent: dict[str, Any]) -> None:
            k = (str(ent["entity_type"]), str(ent["entity_id"]), int(ent["pk"]))
            if k not in seen_pks:
                seen_pks.add(k)
                results.append(ent)

        # Runtime overlay
        with self._runtime_lock:
            for ent in self._runtime_entities:
                if type_set and ent["entity_type"] not in type_set:
                    continue
                ex0, ex1, ey0, ey1 = ent.get("minx"), ent.get("maxx"), ent.get("miny"), ent.get("maxy")
                if ex0 is None or ex1 is None or ey0 is None or ey1 is None:
                    continue
                if ex1 >= minx and ex0 <= maxx and ey1 >= miny and ey0 <= maxy:
                    _push(ent)

        conn = self._connect()
        if conn is not None:
            span_x = float(maxx) - float(minx)
            span_y = float(maxy) - float(miny)
            type_clause = ""
            type_params: list[Any] = []
            if type_set:
                ph = ", ".join(["?"] * len(type_set))
                type_clause = f" AND e.entity_type IN ({ph})"
                type_params.extend(sorted(type_set))

            if center is not None and span_x <= 0.6 and span_y <= 0.6:
                clat_c, clon_c = float(center[0]), float(center[1])
                sql = (
                    f"SELECT {_ENTITY_SELECT_COLS} FROM entities_rtree r "
                    f"JOIN entities e ON e.id = r.id "
                    f"WHERE r.maxx >= ? AND r.minx <= ? AND r.maxy >= ? AND r.miny <= ?"
                    f"{type_clause} "
                    f"ORDER BY ((e.centroid_lat - ?) * (e.centroid_lat - ?) "
                    f"+ (e.centroid_lon - ?) * (e.centroid_lon - ?)) ASC "
                    f"LIMIT ?"
                )
                params: list[Any] = [
                    minx, maxx, miny, maxy, *type_params,
                    clat_c, clat_c, clon_c, clon_c, limit,
                ]
                for row in conn.execute(sql, tuple(params)).fetchall():
                    _push(_row_to_entity_dict(row))
            else:
                if center is not None:
                    clat_c, clon_c = float(center[0]), float(center[1])
                    inner_eps = 0.05
                    inner_sql = (
                        f"SELECT {_ENTITY_SELECT_COLS} FROM entities_rtree r "
                        f"JOIN entities e ON e.id = r.id "
                        f"WHERE r.maxx >= ? AND r.minx <= ? AND r.maxy >= ? AND r.miny <= ?"
                        f"{type_clause} "
                        f"ORDER BY ((e.centroid_lat - ?) * (e.centroid_lat - ?) "
                        f"+ (e.centroid_lon - ?) * (e.centroid_lon - ?)) ASC "
                        f"LIMIT ?"
                    )
                    inner_params: list[Any] = [
                        max(minx, clon_c - inner_eps),
                        min(maxx, clon_c + inner_eps),
                        max(miny, clat_c - inner_eps),
                        min(maxy, clat_c + inner_eps),
                        *type_params,
                        clat_c, clat_c, clon_c, clon_c,
                        min(limit, 200),
                    ]
                    for row in conn.execute(inner_sql, tuple(inner_params)).fetchall():
                        _push(_row_to_entity_dict(row))

                sql = (
                    f"SELECT {_ENTITY_SELECT_COLS} FROM entities_rtree r "
                    f"JOIN entities e ON e.id = r.id "
                    f"WHERE r.maxx >= ? AND r.minx <= ? AND r.maxy >= ? AND r.miny <= ?"
                    f"{type_clause} LIMIT ?"
                )
                params = [minx, maxx, miny, maxy, *type_params, limit]
                for row in conn.execute(sql, tuple(params)).fetchall():
                    _push(_row_to_entity_dict(row))
        else:
            # Fallback to in-memory core + cs_admin_standard R-tree
            self._ensure_core_loaded()
            for ent in self._core_entities:
                if type_set and ent["entity_type"] not in type_set:
                    continue
                ex0, ex1, ey0, ey1 = ent.get("minx"), ent.get("maxx"), ent.get("miny"), ent.get("maxy")
                if ex0 is not None and ex1 is not None and ey0 is not None and ey1 is not None:
                    if ex1 >= minx and ex0 <= maxx and ey1 >= miny and ey0 <= maxy:
                        _push(ent)
            if not type_set or "village" in type_set:
                gpkg = _resolve_cs_admin_gpkg_fallback()
                if gpkg is not None:
                    try:
                        with sqlite3.connect(f"file:{gpkg.as_posix()}?mode=ro", uri=True, timeout=2.0) as gconn:
                            for fid, st, dt, th, vid, vname, x0, x1, y0, y1 in gconn.execute(
                                """
                                SELECT s.fid, s.state_name, s.district_name, s.TEHSIL,
                                       s.village_id, s.NAME, r.minx, r.maxx, r.miny, r.maxy
                                FROM rtree_cs_admin_standard_geom r
                                JOIN cs_admin_standard s ON s.fid = r.id
                                WHERE r.maxx >= ? AND r.minx <= ? AND r.maxy >= ? AND r.miny <= ?
                                LIMIT ?
                                """,
                                (minx, maxx, miny, maxy, min(limit, 100)),
                            ).fetchall():
                                _push(
                                    self._gpkg_village_row_to_entity(fid, st, dt, th, vid, vname, x0, x1, y0, y1)
                                )
                    except Exception:
                        pass

        return results

    def query_facilities(
        self,
        *,
        bbox: tuple[float, float, float, float] | None = None,
        pincode: str | None = None,
        facility_uid: str | None = None,
        subtype_hint: str | None = None,
        name_filter: str | None = None,
        limit: int = 200,
    ) -> list[dict[str, Any]]:
        """On-demand R-tree / index query against cs_pan_india_facilities.gpkg."""

        conn = self._connect_facilities()
        if conn is None:
            return []

        clauses: list[str] = []
        params: list[Any] = []
        join_sql = ""

        if facility_uid:
            clauses.append("f.facility_uid = ?")
            params.append(facility_uid)
        elif bbox is not None:
            minx, miny, maxx, maxy = bbox
            join_sql = "JOIN rtree_facilities_geom r ON f.fid = r.id"
            clauses.append("r.maxx >= ? AND r.minx <= ? AND r.maxy >= ? AND r.miny <= ?")
            params.extend([minx, maxx, miny, maxy])
        elif pincode and str(pincode).isdigit():
            clauses.append("f.pincode = ?")
            params.append(int(pincode))
        else:
            return []

        if subtype_hint:
            sub = str(subtype_hint).strip().lower()
            if sub in {"school", "health", "anganwadi", "agri_industry", "bank"}:
                clauses.append("(lower(f.class_l3_facility_class) LIKE ? OR lower(f.class_l1_domain) LIKE ?)")
                params.extend([f"{sub}%", f"{sub}%"])
            else:
                clauses.append("lower(f.class_l3_facility_class) = ?")
                params.append(sub)

        if name_filter and len(name_filter.strip()) >= 3:
            clauses.append("lower(f.facility_name) LIKE ?")
            params.append(f"%{name_filter.strip().lower()}%")

        sql = (
            "SELECT f.fid, f.facility_uid, f.latitude, f.longitude, f.facility_name, "
            "f.class_l1_domain, f.class_l3_facility_class, f.class_l4_facility_subtype, "
            "f.pincode, f.village_census11, f.village_name "
            f"FROM facilities f {join_sql} "
            f"WHERE {' AND '.join(clauses)} LIMIT ?"
        )
        params.append(limit)

        out: list[dict[str, Any]] = []
        try:
            rows = conn.execute(sql, tuple(params)).fetchall()
        except Exception:
            return []

        for fid, uid, lat, lon, fname, dom, cls3, cls4, pin, vc11, vname in rows:
            if lat is None or lon is None:
                continue
            disp = str(fname or uid or "").strip()
            bnd = normalize_name_bundle(disp)
            v_disp = _clean_disp(vname)
            cls_lbl = str(cls3 or dom or "facility").replace("_", " ")
            title = f"{disp} ({cls_lbl}{', ' + v_disp if v_disp else ''})"
            out.append(
                {
                    "pk": int(fid),
                    "entity_type": "facility",
                    "entity_id": str(uid),
                    "name": disp,
                    "display_title": title,
                    "aliases_text": f"{cls3 or ''} | {cls4 or ''} | {dom or ''}",
                    "state_name": "",
                    "district_name": "",
                    "tehsil_name": "",
                    "gp_name": "",
                    "state_key": "",
                    "district_key": "",
                    "tehsil_key": "",
                    "norm_name": bnd.norm_name,
                    "compact_key": bnd.compact_key,
                    "phonetic_key": bnd.phonetic_key,
                    "consonant_key": bnd.consonant_key,
                    "numeric_tokens": bnd.numeric_tokens,
                    "is_generic": bnd.is_generic,
                    "centroid_lat": float(lat),
                    "centroid_lon": float(lon),
                    "minx": float(lon),
                    "maxx": float(lon),
                    "miny": float(lat),
                    "maxy": float(lat),
                    "olc": "",
                    "digipin": "",
                    "metadata": {
                        "facility_uid": str(uid),
                        "domain": dom,
                        "facility_class": cls3,
                        "facility_subtype": cls4,
                        "pincode": pin,
                        "village_census11": vc11,
                        "village_name": v_disp,
                    },
                }
            )
        return out


def get_gazetteer(gazetteer_path: str | Path | None = None) -> PanIndiaGazetteer:
    """Return a cached thread-safe PanIndiaGazetteer instance."""

    resolved = resolve_gazetteer_path(gazetteer_path)
    cache_key = resolved.as_posix() if resolved else "__fallback__"
    with _CACHE_LOCK:
        existing = _GAZETTEER_CACHE.get(cache_key)
        if existing is not None:
            return existing
        gaz = PanIndiaGazetteer(resolved)
        _GAZETTEER_CACHE[cache_key] = gaz
        return gaz
