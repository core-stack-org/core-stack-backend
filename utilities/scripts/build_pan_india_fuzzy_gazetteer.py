#!/usr/bin/env python3
"""Build the unified Pan-India SQLite FTS5 + R-tree + phonetic fuzzy gazetteer.

Ingests:
1. SOI JSON hierarchies + multilevel dissolved boundaries + SHRUG polygon bboxes + LGD mapping
2. Gram Panchayats (~268k) aggregated from village bounding boxes
3. All 630,406 cs_admin_standard villages (reading R-tree bboxes directly, zero WKB decode)
   + urban/extra SHRID2 entries from shrid_loc_names / shrid2_open.gpkg
4. India-WRIS river basins and sub-basins
5. ~21k distinct Indian PIN codes with outlier-resistant median centroids from facilities GPKG
6. Local MWS & waterbodies (data/base_resources/samples/*, data/base_layers/*, optional ORM index)
7. CoRE Stack datasets, 6 multilevel socio-environmental pipelines, and legacy local pipelines

Usage:
    python utilities/scripts/build_pan_india_fuzzy_gazetteer.py --verify
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import sqlite3
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import polars as pl
from shapely.geometry import Point
from shapely.strtree import STRtree

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from utilities.fuzzy_search.normalizer import (
    INDIA_PLACE_ALIASES,
    canonical_state_key,
    fold_indic_phonetic,
    is_generic_toponym,
    make_consonant_key,
    normalize_name_bundle,
    to_ascii,
)
from utilities.location_codes import encode_digipin, encode_olc
from utilities.pipelines.admin import format_admin_name
from utilities.pipelines.data_paths import resolve_data_path, resolve_multilevel_resource

GAZETTEER_VERSION = "1.0"
DEFAULT_GAZETTEER_REL = "data/base_resources/search/cs_pan_india_fuzzy_gazetteer.sqlite"


def _utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def _rows_to_polars(
    rows: list[tuple[Any, ...]],
    schema_pairs: list[tuple[str, Any]],
) -> pl.DataFrame:
    """Build a Polars DataFrame column-wise with explicit dtypes (immune to row inference errors)."""

    if not rows:
        return pl.DataFrame({name: pl.Series(name, [], dtype=dt) for name, dt in schema_pairs})
    cols = list(zip(*rows))
    return pl.DataFrame(
        [pl.Series(name, cols[idx], dtype=dt, strict=False) for idx, (name, dt) in enumerate(schema_pairs)]
    )


def _ensure_django_ready() -> None:
    import django
    from django.apps import apps

    os.environ.setdefault("DJANGO_SETTINGS_MODULE", "nrm_app.settings")
    if not apps.ready:
        django.setup()


def default_gazetteer_path() -> Path:
    resolved = resolve_data_path(DEFAULT_GAZETTEER_REL)
    if resolved.parent.exists() or os.access(resolved.parent.parent, os.W_OK):
        return resolved
    return resolve_data_path("{DATA_DIR}/search/cs_pan_india_fuzzy_gazetteer.sqlite")


def _clean_display(value: Any) -> str:
    if value is None or (isinstance(value, float) and value != value):
        return ""
    txt = to_ascii(str(value)).strip()
    if not txt:
        return ""
    formatted = format_admin_name(txt)
    return formatted or txt


class _NormMemo:
    """Memoize normalize_name_bundle across 900k+ build rows for ~4x faster builds."""

    def __init__(self) -> None:
        self._cache: dict[tuple[str, bool], tuple[str, str, str, str, str, str, int]] = {}

    def get(
        self, raw: str, *, include_state_abbr: bool = False
    ) -> tuple[str, str, str, str, str, str, int]:
        key = (raw, include_state_abbr)
        cached = self._cache.get(key)
        if cached is not None:
            return cached
        b = normalize_name_bundle(raw, include_state_abbreviations=include_state_abbr)
        alias_bits = [v for v in b.variants if v and v != b.norm_name]
        out = (
            b.norm_name,
            b.compact_key,
            b.phonetic_key,
            b.consonant_key,
            ",".join(b.numeric_tokens),
            " | ".join(alias_bits),
            1 if b.is_generic else 0,
        )
        if len(self._cache) < 350_000:
            self._cache[key] = out
        return out


def _encode_codes(lat: float | None, lon: float | None) -> tuple[str, str]:
    if lat is None or lon is None:
        return "", ""
    try:
        olc = encode_olc(float(lat), float(lon), code_length=10)
        dp = encode_digipin(float(lat), float(lon), level=10, strict=False) or ""
        return olc, dp
    except Exception:
        return "", ""


def _create_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        PRAGMA journal_mode = OFF;
        PRAGMA synchronous = OFF;
        PRAGMA temp_store = MEMORY;
        PRAGMA cache_size = -256000;

        CREATE TABLE gazetteer_meta (
            id INTEGER PRIMARY KEY,
            version TEXT NOT NULL,
            built_at_utc TEXT NOT NULL,
            counts_json TEXT NOT NULL,
            sources_json TEXT NOT NULL
        );

        CREATE TABLE entities (
            id INTEGER PRIMARY KEY,
            entity_type TEXT NOT NULL,
            entity_id TEXT NOT NULL,
            name TEXT NOT NULL,
            display_title TEXT NOT NULL,
            aliases_text TEXT NOT NULL DEFAULT '',
            state_name TEXT NOT NULL DEFAULT '',
            district_name TEXT NOT NULL DEFAULT '',
            tehsil_name TEXT NOT NULL DEFAULT '',
            gp_name TEXT NOT NULL DEFAULT '',
            state_key TEXT NOT NULL DEFAULT '',
            district_key TEXT NOT NULL DEFAULT '',
            tehsil_key TEXT NOT NULL DEFAULT '',
            norm_name TEXT NOT NULL DEFAULT '',
            compact_key TEXT NOT NULL DEFAULT '',
            phonetic_key TEXT NOT NULL DEFAULT '',
            consonant_key TEXT NOT NULL DEFAULT '',
            numeric_tokens TEXT NOT NULL DEFAULT '',
            is_generic INTEGER NOT NULL DEFAULT 0,
            centroid_lat REAL,
            centroid_lon REAL,
            minx REAL,
            maxx REAL,
            miny REAL,
            maxy REAL,
            olc TEXT NOT NULL DEFAULT '',
            digipin TEXT NOT NULL DEFAULT '',
            metadata_json TEXT NOT NULL DEFAULT '{}'
        );

        CREATE TABLE entity_id_lookup (
            id_kind TEXT NOT NULL,
            id_value TEXT NOT NULL,
            entity_pk INTEGER NOT NULL
        );
        """
    )


def _finalize_indexes(conn: sqlite3.Connection) -> None:
    print("[gazetteer] Creating B-tree, FTS5 trigram, and R-tree indexes...")
    t0 = time.perf_counter()
    conn.executescript(
        """
        CREATE INDEX idx_entities_compact ON entities(compact_key);
        CREATE INDEX idx_entities_phonetic ON entities(phonetic_key);
        CREATE INDEX idx_entities_consonant ON entities(consonant_key);
        CREATE INDEX idx_entities_type_parent ON entities(entity_type, state_key, district_key);
        CREATE INDEX idx_entities_type_id ON entities(entity_type, entity_id);
        CREATE INDEX idx_entities_olc ON entities(olc) WHERE olc != '';
        CREATE INDEX idx_entities_digipin ON entities(digipin) WHERE digipin != '';
        CREATE INDEX idx_id_lookup ON entity_id_lookup(id_kind, id_value);
        CREATE INDEX idx_id_value ON entity_id_lookup(id_value);

        CREATE VIRTUAL TABLE entities_fts USING fts5(
            name,
            aliases_text,
            content='entities',
            content_rowid='id',
            tokenize='trigram case_sensitive 0'
        );
        INSERT INTO entities_fts(rowid, name, aliases_text)
        SELECT id, name, aliases_text FROM entities WHERE is_generic = 0;

        CREATE VIRTUAL TABLE entities_rtree USING rtree(id, minx, maxx, miny, maxy);
        INSERT INTO entities_rtree(id, minx, maxx, miny, maxy)
        SELECT id, minx, maxx, miny, maxy
        FROM entities
        WHERE minx IS NOT NULL AND maxx IS NOT NULL
          AND miny IS NOT NULL AND maxy IS NOT NULL
          AND minx <= maxx AND miny <= maxy;

        PRAGMA journal_mode = DELETE;
        ANALYZE;
        PRAGMA optimize;
        """
    )
    conn.commit()
    print(f"[gazetteer] Indexes built in {time.perf_counter() - t0:.2f}s")


def _build_admin_entities(
    memo: _NormMemo,
    next_id: int,
) -> tuple[list[tuple[Any, ...]], list[tuple[str, str, int]], int]:
    """Ingest unified State, District, and Tehsil entities across SOI, ML-GPKG, SHRUG, and LGD."""

    entities: list[tuple[Any, ...]] = []
    id_rows: list[tuple[str, str, int]] = []

    def _load_json(rel: str) -> list[dict]:
        p = resolve_data_path(rel)
        return json.loads(p.read_text(encoding="utf-8")) if p.is_file() else []

    s_soi = _load_json("data/state_soi_data.json")
    d_soi = _load_json("data/district_soi_data.json")
    t_soi = _load_json("data/tehsil_soi_data.json")

    ml_gpkg = resolve_multilevel_resource("cs_admin_multilevel_boundaries.gpkg")
    ml_states: dict[str, dict[str, Any]] = {}
    ml_districts: dict[tuple[str, str], dict[str, Any]] = {}
    ml_tehsils: dict[tuple[str, str, str], dict[str, Any]] = {}

    if ml_gpkg.is_file():
        with sqlite3.connect(f"file:{ml_gpkg.as_posix()}?mode=ro", uri=True) as conn:
            for row in conn.execute(
                """
                SELECT s.state_key, s.state_name, s.pc11_state_id, s.village_row_count,
                       r.minx, r.maxx, r.miny, r.maxy
                FROM states s
                JOIN rtree_states_geom r ON s.fid = r.id
                """
            ):
                sk = canonical_state_key(row[1] or row[0])
                ml_states[sk] = {
                    "state_name": _clean_display(row[1]),
                    "pc11_state_id": int(row[2]) if row[2] is not None else None,
                    "village_row_count": int(row[3] or 0),
                    "bbox": (float(row[4]), float(row[5]), float(row[6]), float(row[7])),
                }
            for row in conn.execute(
                """
                SELECT d.state_key, d.district_key, d.state_name, d.district_name,
                       d.pc11_state_id, d.pc11_district_id, d.village_row_count,
                       r.minx, r.maxx, r.miny, r.maxy
                FROM districts d
                JOIN rtree_districts_geom r ON d.fid = r.id
                """
            ):
                sk = canonical_state_key(row[2] or row[0])
                dk = memo.get(str(row[3] or row[1]))[1]
                ml_districts[(sk, dk)] = {
                    "state_name": _clean_display(row[2]),
                    "district_name": _clean_display(row[3]),
                    "pc11_state_id": int(row[4]) if row[4] is not None else None,
                    "pc11_district_id": int(row[5]) if row[5] is not None else None,
                    "village_row_count": int(row[6] or 0),
                    "bbox": (float(row[7]), float(row[8]), float(row[9]), float(row[10])),
                }
            for row in conn.execute(
                """
                SELECT t.state_key, t.district_key, t.tehsil_key,
                       t.state_name, t.district_name, t.tehsil_name,
                       t.pc11_state_id, t.pc11_district_id, t.pc11_subdistrict_id, t.village_row_count,
                       r.minx, r.maxx, r.miny, r.maxy
                FROM tehsils t
                JOIN rtree_tehsils_geom r ON t.fid = r.id
                """
            ):
                sk = canonical_state_key(row[3] or row[0])
                dk = memo.get(str(row[4] or row[1]))[1]
                tk = memo.get(str(row[5] or row[2]))[1]
                ml_tehsils[(sk, dk, tk)] = {
                    "state_name": _clean_display(row[3]),
                    "district_name": _clean_display(row[4]),
                    "tehsil_name": _clean_display(row[5]),
                    "pc11_state_id": int(row[6]) if row[6] is not None else None,
                    "pc11_district_id": int(row[7]) if row[7] is not None else None,
                    "pc11_subdistrict_id": int(row[8]) if row[8] is not None else None,
                    "village_row_count": int(row[9] or 0),
                    "bbox": (float(row[10]), float(row[11]), float(row[12]), float(row[13])),
                }

    # Read SHRUG polygons R-tree bboxes for Pan-India fallback (states/UTs absent from cs_admin_standard)
    shrug_state_bboxes: dict[str, dict[str, Any]] = {}
    shrug_dist_bboxes: dict[tuple[str, str], dict[str, Any]] = {}
    shrug_sub_bboxes: dict[tuple[str, str, str], dict[str, Any]] = {}

    st_poly = resolve_multilevel_resource("polygons/state.gpkg")
    pc11_st_to_key: dict[str, str] = {}
    pc11_st_to_name: dict[str, str] = {}
    if st_poly.is_file():
        with sqlite3.connect(f"file:{st_poly.as_posix()}?mode=ro", uri=True) as conn:
            for row in conn.execute(
                "SELECT s.pc11_state_id, s.state_name, r.minx, r.maxx, r.miny, r.maxy "
                "FROM state s JOIN rtree_state_geom r ON s.fid = r.id"
            ):
                pc11_st = str(row[0] or "").zfill(2)
                st_disp = _clean_display(row[1])
                sk = canonical_state_key(st_disp)
                pc11_st_to_key[pc11_st] = sk
                pc11_st_to_name[pc11_st] = st_disp
                shrug_state_bboxes[sk] = {
                    "state_name": st_disp,
                    "pc11_state_id": int(pc11_st) if pc11_st.isdigit() else None,
                    "bbox": (float(row[2]), float(row[3]), float(row[4]), float(row[5])),
                }

    dt_poly = resolve_multilevel_resource("polygons/district.gpkg")
    pc11_dt_to_key: dict[tuple[str, str], tuple[str, str]] = {}
    if dt_poly.is_file():
        with sqlite3.connect(f"file:{dt_poly.as_posix()}?mode=ro", uri=True) as conn:
            for row in conn.execute(
                "SELECT d.pc11_state_id, d.pc11_district_id, d.district_name, r.minx, r.maxx, r.miny, r.maxy "
                "FROM district d JOIN rtree_district_geom r ON d.fid = r.id"
            ):
                pc11_st = str(row[0] or "").zfill(2)
                pc11_dt = str(row[1] or "").zfill(3)
                sk = pc11_st_to_key.get(pc11_st, "")
                d_disp = _clean_display(row[2])
                dk = memo.get(d_disp)[1]
                pc11_dt_to_key[(pc11_st, pc11_dt)] = (d_disp, dk)
                shrug_dist_bboxes[(sk, dk)] = {
                    "state_name": pc11_st_to_name.get(pc11_st, ""),
                    "district_name": d_disp,
                    "pc11_state_id": int(pc11_st) if pc11_st.isdigit() else None,
                    "pc11_district_id": int(pc11_dt) if pc11_dt.isdigit() else None,
                    "bbox": (float(row[3]), float(row[4]), float(row[5]), float(row[6])),
                }

    sd_poly = resolve_multilevel_resource("polygons/subdistrict.gpkg")
    if sd_poly.is_file():
        with sqlite3.connect(f"file:{sd_poly.as_posix()}?mode=ro", uri=True) as conn:
            for row in conn.execute(
                "SELECT s.pc11_state_id, s.pc11_district_id, s.pc11_subdistrict_id, s.subdistrict_name, "
                "r.minx, r.maxx, r.miny, r.maxy "
                "FROM subdistrict s JOIN rtree_subdistrict_geom r ON s.fid = r.id"
            ):
                pc11_st = str(row[0] or "").zfill(2)
                pc11_dt = str(row[1] or "").zfill(3)
                sk = pc11_st_to_key.get(pc11_st, "")
                d_disp, dk = pc11_dt_to_key.get((pc11_st, pc11_dt), ("", ""))
                t_disp = _clean_display(row[3])
                tk = memo.get(t_disp)[1]
                shrug_sub_bboxes[(sk, dk, tk)] = {
                    "state_name": pc11_st_to_name.get(pc11_st, ""),
                    "district_name": d_disp,
                    "tehsil_name": t_disp,
                    "pc11_state_id": int(pc11_st) if pc11_st.isdigit() else None,
                    "pc11_district_id": int(pc11_dt) if pc11_dt.isdigit() else None,
                    "pc11_subdistrict_id": int(row[2]) if str(row[2] or "").isdigit() else None,
                    "bbox": (float(row[4]), float(row[5]), float(row[6]), float(row[7])),
                }

    # LGD state/district codes
    lgd_path = resolve_data_path("data/admin-boundary/cs_gp_integration/lgd_state_district_mapping.csv")
    lgd_state_map: dict[str, str] = {}
    lgd_dist_map: dict[tuple[str, str], dict[str, Any]] = {}
    if lgd_path.is_file():
        lgd_df = pl.read_csv(lgd_path, infer_schema_length=0)
        for rec in lgd_df.iter_rows(named=True):
            st_raw = str(rec.get("state_name") or "").strip()
            dt_raw = str(rec.get("district_name") or "").strip()
            sk = canonical_state_key(st_raw)
            dk = memo.get(dt_raw)[1]
            if rec.get("state_lgd_id"):
                lgd_state_map[sk] = str(rec["state_lgd_id"]).strip()
            if rec.get("district_lgd_id") and dk:
                lgd_dist_map[(sk, dk)] = {
                    "district_lgd_id": str(rec["district_lgd_id"]).strip(),
                    "pc11_state_id": rec.get("pc11_state_id"),
                    "pc11_district_id": rec.get("pc_11_district_d"),
                }

    # NFHS-6 source_name_aliases.json district aliases (skip replacement-char corruptions)
    nfhs_alias_path = resolve_data_path("data/nfhs6/source_name_aliases.json")
    nfhs_dist_aliases: dict[tuple[str, str], set[str]] = {}
    if nfhs_alias_path.is_file():
        try:
            nfhs_data = json.loads(nfhs_alias_path.read_text(encoding="utf-8"))
            for src_key, mapping in (nfhs_data.get("aliases") or {}).items():
                if not isinstance(mapping, dict):
                    continue
                st_raw = str(src_key).removeprefix("source_").replace("_", " ").strip()
                sk = canonical_state_key(st_raw)
                for k_name, v_name in mapping.items():
                    ks = str(k_name or "").strip()
                    vs = str(v_name or "").strip()
                    if not ks or not vs or "\ufffd" in ks or "\ufffd" in vs:
                        continue
                    k_clean = re.sub(r"\s+", " ", to_ascii(ks).lower()).strip()
                    v_clean = re.sub(r"\s+", " ", to_ascii(vs).lower()).strip()
                    if not k_clean or not v_clean:
                        continue
                    dk_k = memo.get(ks)[1]
                    dk_v = memo.get(vs)[1]
                    nfhs_dist_aliases.setdefault((sk, dk_k), set()).add(v_clean)
                    nfhs_dist_aliases.setdefault((sk, dk_v), set()).add(k_clean)
        except Exception as exc:
            print(f"[gazetteer] Warning: failed to read NFHS-6 aliases ({exc})")

    # Helper to find matching bbox dict across alias variants
    def _lookup_alias_dict(lookup_map: dict, sk: str, name: str, *extra: str) -> tuple[Any, dict | None]:
        # Try exact compact key and all INDIA_PLACE_ALIASES variants
        norm, comp, *_ = memo.get(name)
        cands = [comp]
        for alt in INDIA_PLACE_ALIASES.get(norm, ()):
            cands.append(re.sub(r"[^a-z0-9]+", "", alt))
        if not extra:
            for c in cands:
                if (sk, c) in lookup_map:
                    return (sk, c), lookup_map[(sk, c)]
        else:
            dk = extra[0]
            for c in cands:
                if (sk, dk, c) in lookup_map:
                    return (sk, dk, c), lookup_map[(sk, dk, c)]
        return None, None

    # --- 1A. States ---
    soi_state_by_pk: dict[int, dict[str, Any]] = {}
    seen_states: set[tuple[str, str]] = set()
    for item in s_soi:
        pk = int(item["pk"])
        fields = item.get("fields") or {}
        raw_st = str(fields.get("state_name") or "").strip()
        if not raw_st or "disputed" in raw_st.lower():
            continue
        disp = _clean_display(raw_st)
        # Canonicalize known SOI state typos for display
        typo_fix = {
            "chhatisgarh": "Chhattisgarh",
            "orissa": "Odisha",
            "uttaranchal": "Uttarakhand",
            "pondicherry": "Puducherry",
            "nct of delhi": "Delhi",
        }
        disp = typo_fix.get(disp.lower(), disp)
        sk = canonical_state_key(disp)
        norm_n, comp_k, phon_k, cons_k, nums, alias_txt, is_gen = memo.get(
            disp, include_state_abbr=True
        )
        # Note: distinguish Telangana vs AP and Ladakh vs J&K by exact norm/compact key
        seen_key = (sk, comp_k)
        seen_states.add(seen_key)

        ml_info = ml_states.get(sk) if disp.lower() not in {"telangana", "ladakh"} else None
        if ml_info is None:
            # Check exact state match in ml_states by compact key
            for k, v in ml_states.items():
                if memo.get(v["state_name"])[1] == comp_k:
                    ml_info = v
                    break
        sh_info = shrug_state_bboxes.get(sk) if disp.lower() not in {"telangana", "ladakh"} else None
        if sh_info is None:
            for k, v in shrug_state_bboxes.items():
                if memo.get(v["state_name"])[1] == comp_k:
                    sh_info = v
                    break

        bbox_src = ml_info or sh_info
        bbox = bbox_src["bbox"] if bbox_src else None
        clat = round((bbox[2] + bbox[3]) * 0.5, 6) if bbox else None
        clon = round((bbox[0] + bbox[1]) * 0.5, 6) if bbox else None
        olc, dp = _encode_codes(clat, clon)

        if raw_st.lower() != disp.lower() and raw_st.lower() not in alias_txt.lower():
            alias_txt = " | ".join(p for p in (alias_txt, raw_st.lower()) if p)

        meta = {
            "soi_state_id": pk,
            "soi_name": raw_st,
            "active_status": bool(fields.get("active_status")),
            "pc11_state_id": (bbox_src or {}).get("pc11_state_id"),
            "lgd_state_id": lgd_state_map.get(sk),
            "village_row_count": (ml_info or {}).get("village_row_count"),
        }
        soi_state_by_pk[pk] = {"state_name": disp, "state_key": sk, "soi_raw": raw_st}

        eid = str(pk)
        entities.append(
            (
                next_id,
                "state",
                eid,
                disp,
                f"{disp} (State)",
                alias_txt,
                disp,
                "",
                "",
                "",
                sk,
                "",
                "",
                norm_n,
                comp_k,
                phon_k,
                cons_k,
                nums,
                is_gen,
                clat,
                clon,
                bbox[0] if bbox else None,
                bbox[1] if bbox else None,
                bbox[2] if bbox else None,
                bbox[3] if bbox else None,
                olc,
                dp,
                json.dumps(meta, ensure_ascii=False),
            )
        )
        id_rows.append(("soi_state_id", str(pk), next_id))
        if meta["pc11_state_id"] is not None:
            id_rows.append(("pc11_state_id", str(meta["pc11_state_id"]), next_id))
        if meta["lgd_state_id"]:
            id_rows.append(("lgd_state_id", str(meta["lgd_state_id"]), next_id))
        next_id += 1

    # --- 1B. Districts ---
    soi_dist_by_pk: dict[int, dict[str, Any]] = {}
    matched_ml_dists: set[tuple[str, str]] = set()
    for item in d_soi:
        pk = int(item["pk"])
        fields = item.get("fields") or {}
        st_info = soi_state_by_pk.get(int(fields.get("state") or -1))
        if not st_info:
            continue
        raw_dt = str(fields.get("district_name") or "").strip()
        if not raw_dt or "disputed" in raw_dt.lower():
            continue
        disp = _clean_display(raw_dt)
        st_disp = st_info["state_name"]
        sk = st_info["state_key"]
        norm_n, comp_k, phon_k, cons_k, nums, alias_txt, is_gen = memo.get(disp)

        ml_key, ml_info = _lookup_alias_dict(ml_districts, sk, disp)
        if ml_key is not None:
            matched_ml_dists.add(ml_key)
        sh_key, sh_info = _lookup_alias_dict(shrug_dist_bboxes, sk, disp)
        lgd_info = lgd_dist_map.get((sk, comp_k)) or {}

        bbox_src = ml_info or sh_info
        bbox = bbox_src["bbox"] if bbox_src else None
        clat = round((bbox[2] + bbox[3]) * 0.5, 6) if bbox else None
        clon = round((bbox[0] + bbox[1]) * 0.5, 6) if bbox else None
        olc, dp = _encode_codes(clat, clon)

        if ml_info and ml_info["district_name"].lower() != disp.lower():
            alias_txt = " | ".join(p for p in (alias_txt, ml_info["district_name"].lower()) if p)
        nfhs_extras = sorted(nfhs_dist_aliases.get((sk, comp_k), ()))
        if nfhs_extras:
            existing_low = alias_txt.lower()
            extra_new = [a for a in nfhs_extras if a != norm_n and a not in existing_low]
            if extra_new:
                alias_txt = " | ".join(p for p in (alias_txt, *extra_new) if p)

        meta = {
            "soi_district_id": pk,
            "soi_name": raw_dt,
            "cs_admin_district": (ml_info or {}).get("district_name"),
            "active_status": bool(fields.get("active_status")),
            "pc11_state_id": (bbox_src or {}).get("pc11_state_id"),
            "pc11_district_id": (bbox_src or {}).get("pc11_district_id"),
            "lgd_district_id": lgd_info.get("district_lgd_id"),
            "village_row_count": (ml_info or {}).get("village_row_count"),
        }
        soi_dist_by_pk[pk] = {
            "state_name": st_disp,
            "state_key": sk,
            "district_name": disp,
            "district_key": comp_k,
            "ml_district_key": ml_key[1] if ml_key else comp_k,
        }

        entities.append(
            (
                next_id,
                "district",
                str(pk),
                disp,
                f"{disp}, {st_disp} (District)",
                alias_txt,
                st_disp,
                disp,
                "",
                "",
                sk,
                comp_k,
                "",
                norm_n,
                comp_k,
                phon_k,
                cons_k,
                nums,
                is_gen,
                clat,
                clon,
                bbox[0] if bbox else None,
                bbox[1] if bbox else None,
                bbox[2] if bbox else None,
                bbox[3] if bbox else None,
                olc,
                dp,
                json.dumps(meta, ensure_ascii=False),
            )
        )
        id_rows.append(("soi_district_id", str(pk), next_id))
        if meta["pc11_district_id"] is not None:
            id_rows.append(("pc11_district_id", str(meta["pc11_district_id"]), next_id))
        if meta["lgd_district_id"]:
            id_rows.append(("lgd_district_id", str(meta["lgd_district_id"]), next_id))
        next_id += 1

    # Also add any cs_admin_multilevel district not matched to SOI
    for (sk, dk), ml_info in ml_districts.items():
        if (sk, dk) in matched_ml_dists:
            continue
        disp = ml_info["district_name"]
        st_disp = ml_info["state_name"]
        norm_n, comp_k, phon_k, cons_k, nums, alias_txt, is_gen = memo.get(disp)
        bbox = ml_info["bbox"]
        clat = round((bbox[2] + bbox[3]) * 0.5, 6)
        clon = round((bbox[0] + bbox[1]) * 0.5, 6)
        olc, dp = _encode_codes(clat, clon)
        uid = f"{sk}|{dk}"
        meta = {
            "source": "cs_admin_multilevel",
            "pc11_state_id": ml_info.get("pc11_state_id"),
            "pc11_district_id": ml_info.get("pc11_district_id"),
            "village_row_count": ml_info.get("village_row_count"),
        }
        entities.append(
            (
                next_id,
                "district",
                uid,
                disp,
                f"{disp}, {st_disp} (District)",
                alias_txt,
                st_disp,
                disp,
                "",
                "",
                sk,
                comp_k,
                "",
                norm_n,
                comp_k,
                phon_k,
                cons_k,
                nums,
                is_gen,
                clat,
                clon,
                bbox[0],
                bbox[1],
                bbox[2],
                bbox[3],
                olc,
                dp,
                json.dumps(meta, ensure_ascii=False),
            )
        )
        next_id += 1

    # --- 1C. Tehsils ---
    matched_ml_tehsils: set[tuple[str, str, str]] = set()
    for item in t_soi:
        pk = int(item["pk"])
        fields = item.get("fields") or {}
        dt_info = soi_dist_by_pk.get(int(fields.get("district") or -1))
        if not dt_info:
            continue
        raw_th = str(fields.get("block_name") or "").strip()
        if not raw_th or "disputed" in raw_th.lower():
            continue
        disp = _clean_display(raw_th)
        st_disp = dt_info["state_name"]
        dt_disp = dt_info["district_name"]
        sk = dt_info["state_key"]
        dk = dt_info["district_key"]
        ml_dk = dt_info["ml_district_key"]
        norm_n, comp_k, phon_k, cons_k, nums, alias_txt, is_gen = memo.get(disp)

        ml_key, ml_info = _lookup_alias_dict(ml_tehsils, sk, disp, ml_dk)
        if ml_key is not None:
            matched_ml_tehsils.add(ml_key)
        sh_key, sh_info = _lookup_alias_dict(shrug_sub_bboxes, sk, disp, ml_dk)

        bbox_src = ml_info or sh_info
        bbox = bbox_src["bbox"] if bbox_src else None
        clat = round((bbox[2] + bbox[3]) * 0.5, 6) if bbox else None
        clon = round((bbox[0] + bbox[1]) * 0.5, 6) if bbox else None
        olc, dp = _encode_codes(clat, clon)

        if ml_info and ml_info["tehsil_name"].lower() != disp.lower():
            alias_txt = " | ".join(p for p in (alias_txt, ml_info["tehsil_name"].lower()) if p)

        meta = {
            "soi_tehsil_id": pk,
            "soi_name": raw_th,
            "cs_admin_tehsil": (ml_info or {}).get("tehsil_name"),
            "active_status": bool(fields.get("active_status")),
            "pc11_state_id": (bbox_src or {}).get("pc11_state_id"),
            "pc11_district_id": (bbox_src or {}).get("pc11_district_id"),
            "pc11_subdistrict_id": (bbox_src or {}).get("pc11_subdistrict_id"),
            "village_row_count": (ml_info or {}).get("village_row_count"),
        }
        entities.append(
            (
                next_id,
                "tehsil",
                str(pk),
                disp,
                f"{disp}, {dt_disp}, {st_disp} (Tehsil)",
                alias_txt,
                st_disp,
                dt_disp,
                disp,
                "",
                sk,
                dk,
                comp_k,
                norm_n,
                comp_k,
                phon_k,
                cons_k,
                nums,
                is_gen,
                clat,
                clon,
                bbox[0] if bbox else None,
                bbox[1] if bbox else None,
                bbox[2] if bbox else None,
                bbox[3] if bbox else None,
                olc,
                dp,
                json.dumps(meta, ensure_ascii=False),
            )
        )
        id_rows.append(("soi_tehsil_id", str(pk), next_id))
        if meta["pc11_subdistrict_id"] is not None:
            id_rows.append(("pc11_subdistrict_id", str(meta["pc11_subdistrict_id"]), next_id))
        next_id += 1

    for (sk, dk, tk), ml_info in ml_tehsils.items():
        if (sk, dk, tk) in matched_ml_tehsils:
            continue
        disp = ml_info["tehsil_name"]
        st_disp = ml_info["state_name"]
        dt_disp = ml_info["district_name"]
        if not disp:
            continue
        norm_n, comp_k, phon_k, cons_k, nums, alias_txt, is_gen = memo.get(disp)
        bbox = ml_info["bbox"]
        clat = round((bbox[2] + bbox[3]) * 0.5, 6)
        clon = round((bbox[0] + bbox[1]) * 0.5, 6)
        olc, dp = _encode_codes(clat, clon)
        uid = f"{sk}|{dk}|{tk}"
        meta = {
            "source": "cs_admin_multilevel",
            "pc11_state_id": ml_info.get("pc11_state_id"),
            "pc11_district_id": ml_info.get("pc11_district_id"),
            "pc11_subdistrict_id": ml_info.get("pc11_subdistrict_id"),
            "village_row_count": ml_info.get("village_row_count"),
        }
        entities.append(
            (
                next_id,
                "tehsil",
                uid,
                disp,
                f"{disp}, {dt_disp}, {st_disp} (Tehsil)",
                alias_txt,
                st_disp,
                dt_disp,
                disp,
                "",
                sk,
                dk,
                comp_k,
                norm_n,
                comp_k,
                phon_k,
                cons_k,
                nums,
                is_gen,
                clat,
                clon,
                bbox[0],
                bbox[1],
                bbox[2],
                bbox[3],
                olc,
                dp,
                json.dumps(meta, ensure_ascii=False),
            )
        )
        next_id += 1

    return entities, id_rows, next_id


def _build_basins(
    memo: _NormMemo,
    next_id: int,
) -> tuple[list[tuple[Any, ...]], list[tuple[str, str, int]], int]:
    """Ingest India-WRIS 24 river basins and ~103 sub-basins."""

    reg_path = REPO_ROOT / "public_api" / "data_dictionary" / "india_wris_basins.json"
    if not reg_path.is_file():
        return [], [], next_id
    data = json.loads(reg_path.read_text(encoding="utf-8"))
    basins = data.get("basins") or {}

    entities: list[tuple[Any, ...]] = []
    id_rows: list[tuple[str, str, int]] = []

    for bcode, bmeta in basins.items():
        bname = str(bmeta.get("name") or "").strip()
        b_aliases = [str(a).strip() for a in (bmeta.get("aliases") or []) if a]
        norm_n, comp_k, phon_k, cons_k, nums, alias_txt, is_gen = memo.get(bname)
        all_aliases = " | ".join(
            dict.fromkeys([*([alias_txt] if alias_txt else []), *(a.lower() for a in b_aliases), str(bcode).lower()])
        )
        entities.append(
            (
                next_id,
                "basin",
                str(bcode),
                bname,
                f"{bname} (River Basin {bcode})",
                all_aliases,
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                norm_n,
                comp_k,
                phon_k,
                cons_k,
                nums,
                is_gen,
                None,
                None,
                None,
                None,
                None,
                None,
                "",
                "",
                json.dumps({"basin_code": str(bcode), "aliases": b_aliases}, ensure_ascii=False),
            )
        )
        id_rows.append(("basin_id", str(bcode).upper(), next_id))
        next_id += 1

        for sbcode, sbmeta in (bmeta.get("sub_basins") or {}).items():
            sbname = str(sbmeta.get("name") or "").strip()
            sb_aliases = [str(a).strip() for a in (sbmeta.get("aliases") or []) if a]
            sn, sc, sp, scon, snum, sal, sgen = memo.get(sbname)
            sb_all_aliases = " | ".join(
                dict.fromkeys(
                    [
                        *([sal] if sal else []),
                        *(a.lower() for a in sb_aliases),
                        str(sbcode).lower(),
                        bname.lower(),
                    ]
                )
            )
            entities.append(
                (
                    next_id,
                    "sub_basin",
                    str(sbcode),
                    sbname,
                    f"{sbname} — {bname} Sub-Basin ({sbcode})",
                    sb_all_aliases,
                    "",
                    "",
                    "",
                    "",
                    "",
                    "",
                    "",
                    sn,
                    sc,
                    sp,
                    scon,
                    snum,
                    sgen,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    "",
                    "",
                    json.dumps(
                        {
                            "basin_code": str(bcode),
                            "basin_name": bname,
                            "sub_basin_code": str(sbcode),
                            "aliases": sb_aliases,
                        },
                        ensure_ascii=False,
                    ),
                )
            )
            id_rows.append(("basin_id", str(sbcode).upper(), next_id))
            next_id += 1

    return entities, id_rows, next_id


def _build_pipelines_and_catalog(
    memo: _NormMemo,
    next_id: int,
) -> tuple[list[tuple[Any, ...]], list[tuple[str, str, int]], int]:
    """Ingest all 6 multilevel pipelines, 3 legacy pipelines, and CoRE Stack datasets."""

    entities: list[tuple[Any, ...]] = []
    id_rows: list[tuple[str, str, int]] = []

    pipeline_specs = [
        (
            "pm25",
            "PM2.5 Air Pollution (1998-2020)",
            "pm25 pm2.5 air pollution particulate matter who naaqs exceedance haze smog",
            "/api/v1/generate_pm25/",
            "multilevel",
        ),
        (
            "rwi",
            "Relative Wealth Index and Population (2021)",
            "rwi relative wealth index asset wealth poverty hrsl population density people",
            "/api/v1/generate_rwi/",
            "multilevel",
        ),
        (
            "viirs_nightlights",
            "VIIRS Annual Night-Time Lights (2012-2023)",
            "viirs nightlights night lights nighttime radiance luminosity electrification",
            "/api/v1/generate_viirs_nightlights/",
            "multilevel",
        ),
        (
            "vcf_forest",
            "MODIS VCF Tree Cover (2001-2020)",
            "vcf modis tree cover canopy cover forest loss gain deforestation",
            "/api/v1/generate_vcf_forest/",
            "multilevel",
        ),
        (
            "secc_consumption",
            "SECC 2012 Consumption and Poverty",
            "secc consumption poverty tendulkar per capita expenditure rural urban income",
            "/api/v1/generate_secc_consumption/",
            "multilevel",
        ),
        (
            "economic_census",
            "Sixth Economic Census 2013",
            "economic census ec13 firms enterprises workers employment female owned shric",
            "/api/v1/generate_economic_census/",
            "multilevel",
        ),
        (
            "antyodaya",
            "Mission Antyodaya 2020 Village Amenities",
            "antyodaya mission antyodaya village amenities infrastructure sanitation health education",
            "/api/v1/generate_antyodaya/",
            "local_tabular",
        ),
        (
            "livestocks",
            "20th Livestock Census 2019-20",
            "livestock livestocks cattle buffalo goat sheep poultry dairy animal census",
            "/api/v1/generate_livestocks/",
            "local_tabular",
        ),
        (
            "facilities",
            "Pan-India Facilities Proximity",
            "facilities proximity school hospital phc chc bank atm csc pds mandi nearest",
            "/api/v1/generate_facilities_proximity/",
            "local_spatial",
        ),
    ]

    seen_keys: set[str] = set()
    for key, name, keywords, endpoint, category in pipeline_specs:
        seen_keys.add(key)
        norm_n, comp_k, phon_k, cons_k, nums, alias_txt, is_gen = memo.get(name)
        all_aliases = " | ".join(p for p in (alias_txt, key, keywords) if p)
        entities.append(
            (
                next_id,
                "pipeline",
                key,
                name,
                name,
                all_aliases,
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                norm_n,
                comp_k,
                phon_k,
                cons_k,
                nums,
                0,
                None,
                None,
                None,
                None,
                None,
                None,
                "",
                "",
                json.dumps(
                    {"pipeline_key": key, "endpoint": endpoint, "category": category},
                    ensure_ascii=False,
                ),
            )
        )
        id_rows.append(("pipeline_key", key, next_id))
        next_id += 1

    _PIPE_STOPWORDS = frozenset(
        {
            "the", "and", "for", "with", "that", "this", "from", "are", "was", "were", "has", "have",
            "can", "been", "into", "over", "each", "used", "using", "across", "under", "about",
            "all", "not", "but", "more", "than", "also", "such", "when", "where", "which", "will",
            "found", "manual", "details", "codebase", "github", "http", "https", "www", "com", "org",
            "map", "maps", "data", "layer", "layers", "area", "areas", "site", "info", "name", "code",
            "type", "rate", "mean", "avg", "sum", "min", "max", "std", "pct", "year", "years", "total",
            "count", "ratio", "level", "value", "unit", "units", "percent", "percentage", "india",
            "state", "district", "block", "blocks", "tehsil", "village", "villages", "including",
            "broad", "mostly", "new", "new", "uid", "unique", "identifier", "category", "classes",
            "process", "applied", "diverse", "identified", "computed", "methodology", "technical",
            "precomputed", "assign", "cluster", "clusters", "clustering", "grouped", "five",
        }
    )

    def _clean_pipeline_tokens(text: str) -> str:
        # Drop URLs, markdown links, and sample-block lists after "including:"
        s = re.sub(r"https?://\S+", " ", str(text or ""))
        s = re.sub(r"\[([^\]]+)\]\([^)]+\)", r"\1", s)
        s = re.sub(r"\bincluding\s*:[^.\n]*", " ", s, flags=re.IGNORECASE)
        seen_tok: list[str] = []
        seen_set: set[str] = set()
        for tok in re.findall(r"[a-z0-9._-]+", s.lower()):
            tl = tok.strip("._-")
            if len(tl) < 3 or tl in _PIPE_STOPWORDS or tl.isdigit() or tl in seen_set:
                continue
            seen_set.add(tl)
            seen_tok.append(tl)
        return " ".join(seen_tok)

    # Also add CoRE Stack catalog datasets from data_dictionary & dataset_filters
    try:
        _ensure_django_ready()
        from public_api.place_dossier import _build_catalog_entries

        for entry in _build_catalog_entries():
            key = str(entry.get("key") or "").strip()
            short_key = key.removeprefix("shrug_")
            if not key or key in seen_keys or short_key in seen_keys:
                continue
            seen_keys.add(key)
            name = str(entry.get("name") or key)
            desc = _clean_pipeline_tokens(str(entry.get("description") or ""))
            vars_dict = entry.get("variables") or {}
            var_tokens = _clean_pipeline_tokens(
                " ".join(
                    f"{vk} {vm.get('description', '')}"
                    for vk, vm in list(vars_dict.items())[:40]
                    if isinstance(vm, dict)
                )
            )
            norm_n, comp_k, phon_k, cons_k, nums, alias_txt, _ = memo.get(name)
            all_aliases = " | ".join(p for p in (alias_txt, key, desc, var_tokens) if p)[:1800]
            entities.append(
                (
                    next_id,
                    "pipeline",
                    key,
                    name,
                    name,
                    all_aliases,
                    "",
                    "",
                    "",
                    "",
                    "",
                    "",
                    "",
                    norm_n,
                    comp_k,
                    phon_k,
                    cons_k,
                    nums,
                    0,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    "",
                    "",
                    json.dumps(
                        {
                            "pipeline_key": key,
                            "category": entry.get("category"),
                            "variable_count": entry.get("variable_count", 0),
                            "endpoint": "/api/v2/get_tehsil_data/",
                        },
                        ensure_ascii=False,
                    ),
                )
            )
            id_rows.append(("pipeline_key", key, next_id))
            next_id += 1
    except Exception as exc:
        print(f"[gazetteer] Warning: catalog dataset ingestion skipped ({exc})")

    return entities, id_rows, next_id


def _build_pincodes(
    memo: _NormMemo,
    next_id: int,
    *,
    skip_facilities_pincodes: bool = False,
) -> tuple[list[tuple[Any, ...]], list[tuple[str, str, int]], int]:
    """Ingest Indian PIN codes from cs_pan_india_facilities.gpkg + official india_pincodes_centroid.csv."""

    t0 = time.perf_counter()
    fac_path = resolve_data_path("data/base_resources/cs_pan_india_facilities.gpkg")
    pin_csv_path = resolve_data_path("data/facilities/reference/india_pincodes_centroid.csv")

    pin_records: dict[str, dict[str, Any]] = {}
    if not skip_facilities_pincodes and fac_path.is_file():
        with sqlite3.connect(f"file:{fac_path.as_posix()}?mode=ro", uri=True) as conn:
            rows = conn.execute(
                """
                SELECT pincode, latitude, longitude
                FROM facilities
                WHERE pincode BETWEEN 110000 AND 899999
                  AND latitude BETWEEN 6.0 AND 38.5
                  AND longitude BETWEEN 68.0 AND 98.5
                """
            ).fetchall()
        if rows:
            df = _rows_to_polars(
                rows,
                [("pincode", pl.Int64), ("lat", pl.Float64), ("lon", pl.Float64)],
            )
            agg = (
                df.group_by("pincode")
                .agg(
                    pl.len().alias("n"),
                    pl.col("lat").median().alias("clat"),
                    pl.col("lon").median().alias("clon"),
                    pl.col("lat").quantile(0.1).alias("miny_q"),
                    pl.col("lat").quantile(0.9).alias("maxy_q"),
                    pl.col("lon").quantile(0.1).alias("minx_q"),
                    pl.col("lon").quantile(0.9).alias("maxx_q"),
                    pl.col("lat").min().alias("miny_raw"),
                    pl.col("lat").max().alias("maxy_raw"),
                    pl.col("lon").min().alias("minx_raw"),
                    pl.col("lon").max().alias("maxx_raw"),
                )
                .sort("pincode")
            )
            for rec in agg.iter_rows(named=True):
                pin = str(int(rec["pincode"]))
                n = int(rec["n"])
                if n >= 5:
                    minx, maxx, miny, maxy = (
                        round(float(rec["minx_q"]), 6),
                        round(float(rec["maxx_q"]), 6),
                        round(float(rec["miny_q"]), 6),
                        round(float(rec["maxy_q"]), 6),
                    )
                else:
                    minx, maxx, miny, maxy = (
                        round(float(rec["minx_raw"]), 6),
                        round(float(rec["maxx_raw"]), 6),
                        round(float(rec["miny_raw"]), 6),
                        round(float(rec["maxy_raw"]), 6),
                    )
                pin_records[pin] = {
                    "clat": round(float(rec["clat"]), 6),
                    "clon": round(float(rec["clon"]), 6),
                    "minx": minx,
                    "maxx": maxx,
                    "miny": miny,
                    "maxy": maxy,
                    "facility_count": n,
                    "office_names": [],
                    "csv_district": "",
                }

    # Merge official India Post centroid CSV (19,824 rows: office_name + district aliases + missing PINs)
    csv_added = 0
    if pin_csv_path.is_file():
        import csv

        with open(pin_csv_path, encoding="utf-8", errors="replace", newline="") as f:
            for row in csv.DictReader(f):
                raw_pin = str(row.get("pin_code") or "").strip()
                if not re.fullmatch(r"[1-8]\d{5}", raw_pin):
                    continue
                office = _clean_display(row.get("office_name"))
                csv_dist = _clean_display(row.get("district"))
                try:
                    lat_v = float(row.get("pin_lat") or "")
                    lon_v = float(row.get("pin_long") or "")
                except ValueError:
                    lat_v = lon_v = None
                valid_xy = (
                    lat_v is not None
                    and lon_v is not None
                    and 6.0 <= lat_v <= 38.5
                    and 68.0 <= lon_v <= 98.5
                )
                rec = pin_records.get(raw_pin)
                if rec is None:
                    if not valid_xy:
                        continue
                    lat_r = round(float(lat_v), 6)
                    lon_r = round(float(lon_v), 6)
                    rec = {
                        "clat": lat_r,
                        "clon": lon_r,
                        "minx": lon_r,
                        "maxx": lon_r,
                        "miny": lat_r,
                        "maxy": lat_r,
                        "facility_count": 0,
                        "office_names": [],
                        "csv_district": csv_dist,
                        "source": "india_pincodes_centroid",
                    }
                    pin_records[raw_pin] = rec
                    csv_added += 1
                if office and office.lower() not in {o.lower() for o in rec["office_names"]}:
                    rec["office_names"].append(office)
                if csv_dist and not rec.get("csv_district"):
                    rec["csv_district"] = csv_dist

    if not pin_records:
        return [], [], next_id

    # Spatial enrich with district polygons (660 rows -> < 0.2s)
    dist_tree = None
    dist_meta: list[tuple[str, str, str, str]] = []
    ml_gpkg = resolve_multilevel_resource("cs_admin_multilevel_boundaries.gpkg")
    if ml_gpkg.is_file():
        try:
            import geopandas as gpd

            dgdf = gpd.read_file(ml_gpkg, layer="districts", columns=["state_name", "district_name", "state_key"])
            geoms = dgdf.geometry.tolist()
            dist_meta = [
                (
                    _clean_display(r.state_name),
                    _clean_display(r.district_name),
                    canonical_state_key(r.state_name or r.state_key),
                    memo.get(str(r.district_name or ""))[1],
                )
                for r in dgdf.itertuples(index=False)
            ]
            dist_tree = STRtree(geoms)
        except Exception:
            dist_tree = None

    entities: list[tuple[Any, ...]] = []
    id_rows: list[tuple[str, str, int]] = []
    for pin in sorted(pin_records.keys()):
        rec = pin_records[pin]
        clat = rec["clat"]
        clon = rec["clon"]
        st_disp = dt_disp = sk = dk = ""
        if dist_tree is not None:
            pt = Point(clon, clat)
            for idx in dist_tree.query(pt, predicate="intersects"):
                st_disp, dt_disp, sk, dk = dist_meta[int(idx)]
                break
        if not dt_disp and rec.get("csv_district"):
            dt_disp = rec["csv_district"]
            dk = memo.get(dt_disp)[1]

        olc, dp = _encode_codes(clat, clon)
        office_list = rec["office_names"]
        primary_office = office_list[0] if office_list else ""
        place_ctx = ", ".join(p for p in (dt_disp, st_disp) if p)
        if primary_office and place_ctx:
            title = f"PIN {pin} ({primary_office}) — {place_ctx}"
        elif place_ctx:
            title = f"PIN {pin} — {place_ctx}"
        else:
            title = f"PIN {pin}"
        alias_bits = [f"pin {pin}", f"pincode {pin}"]
        if place_ctx:
            alias_bits.append(place_ctx.lower())
        if rec.get("csv_district") and rec["csv_district"].lower() != dt_disp.lower():
            alias_bits.append(rec["csv_district"].lower())
        for off in office_list[:5]:
            alias_bits.append(off.lower())
        entities.append(
            (
                next_id,
                "pincode",
                pin,
                pin,
                title,
                " | ".join(dict.fromkeys(alias_bits)),
                st_disp,
                dt_disp,
                "",
                "",
                sk,
                dk,
                "",
                pin,
                pin,
                pin,
                pin,
                pin,
                0,
                clat,
                clon,
                rec["minx"],
                rec["maxx"],
                rec["miny"],
                rec["maxy"],
                olc,
                dp,
                json.dumps(
                    {
                        "facility_count": rec["facility_count"],
                        "office_name": primary_office or None,
                        "csv_district": rec.get("csv_district") or None,
                        "source": rec.get("source") or "facilities_gpkg+india_pincodes_centroid",
                    },
                    ensure_ascii=False,
                ),
            )
        )
        id_rows.append(("pincode", pin, next_id))
        next_id += 1

    print(
        f"[gazetteer] Aggregated {len(entities):,} PIN codes (+{csv_added:,} from official CSV) "
        f"in {time.perf_counter() - t0:.2f}s"
    )
    return entities, id_rows, next_id


def _build_local_mws_and_waterbodies(
    memo: _NormMemo,
    next_id: int,
) -> tuple[list[tuple[Any, ...]], list[tuple[str, str, int]], int]:
    """Ingest local MWS & waterbodies from data/base_resources/samples/* and data/base_layers/*."""

    entities: list[tuple[Any, ...]] = []
    id_rows: list[tuple[str, str, int]] = []
    seen_mws: set[str] = set()
    seen_wb: set[str] = set()

    from shapely.geometry import shape

    # Optional spatial fallback to fill missing State/District/Tehsil on local SWB/MWS features
    teh_tree = None
    teh_meta: list[tuple[str, str, str]] = []
    ml_gpkg = resolve_multilevel_resource("cs_admin_multilevel_boundaries.gpkg")
    if ml_gpkg.is_file():
        try:
            import geopandas as gpd

            tgdf = gpd.read_file(
                ml_gpkg,
                layer="tehsils",
                columns=["state_name", "district_name", "tehsil_name"],
            )
            teh_geoms = tgdf.geometry.tolist()
            teh_meta = [
                (
                    _clean_display(r.state_name),
                    _clean_display(r.district_name),
                    _clean_display(r.tehsil_name),
                )
                for r in tgdf.itertuples(index=False)
            ]
            if teh_geoms:
                teh_tree = STRtree(teh_geoms)
        except Exception:
            teh_tree = None

    def _enrich_admin_from_point(
        st_disp: str, dt_disp: str, th_disp: str, clat: float, clon: float
    ) -> tuple[str, str, str]:
        if st_disp and dt_disp and th_disp:
            return st_disp, dt_disp, th_disp
        if teh_tree is not None:
            pt = Point(clon, clat)
            for idx in teh_tree.query(pt, predicate="intersects"):
                s_m, d_m, t_m = teh_meta[int(idx)]
                return st_disp or s_m, dt_disp or d_m, th_disp or t_m
        return st_disp, dt_disp, th_disp

    def _append_waterbody_row(
        *,
        uid: str,
        wb_name: str,
        st_disp: str,
        dt_disp: str,
        th_disp: str,
        vname: str,
        clat: float,
        clon: float,
        minx: float,
        maxx: float,
        miny: float,
        maxy: float,
        meta: dict[str, Any],
        extra_ids: list[str] | None = None,
    ) -> None:
        nonlocal next_id
        if not uid or uid in seen_wb:
            return
        seen_wb.add(uid)
        st_disp, dt_disp, th_disp = _enrich_admin_from_point(st_disp, dt_disp, th_disp, clat, clon)
        olc, dp = _encode_codes(clat, clon)
        name_str = wb_name or f"Waterbody {uid}"
        ctx = ", ".join(p for p in (vname, th_disp, dt_disp, st_disp) if p)
        title = f"{name_str} ({ctx})" if ctx else f"{name_str} (UID {uid})"
        norm_n, comp_k, phon_k, cons_k, nums, alias_txt, is_gen = memo.get(name_str)
        alias_bits = [uid, f"wb:{uid}", f"CS-WB:{uid}", alias_txt, vname.lower()]
        for aid in extra_ids or ():
            if aid and aid != uid:
                alias_bits.append(aid)
        entities.append(
            (
                next_id,
                "waterbody",
                uid,
                name_str,
                title,
                " | ".join(dict.fromkeys(p for p in alias_bits if p)),
                st_disp,
                dt_disp,
                th_disp,
                "",
                canonical_state_key(st_disp),
                memo.get(dt_disp)[1] if dt_disp else "",
                memo.get(th_disp)[1] if th_disp else "",
                norm_n,
                comp_k,
                phon_k,
                cons_k,
                nums,
                is_gen,
                clat,
                clon,
                minx,
                maxx,
                miny,
                maxy,
                olc,
                dp,
                json.dumps(meta, ensure_ascii=False),
            )
        )
        id_rows.append(("waterbody_id", uid, next_id))
        for aid in dict.fromkeys(a for a in (extra_ids or ()) if a and a != uid):
            id_rows.append(("waterbody_id", aid, next_id))
        next_id += 1

    def _ingest_geojson(
        path: Path,
        kind: str,
        *,
        fallback_admin: tuple[str, str, str] = ("", "", ""),
    ) -> None:
        nonlocal next_id
        if not path.is_file():
            return
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            return
        fb_st, fb_dt, fb_th = fallback_admin
        for feat in data.get("features") or []:
            if not isinstance(feat, dict):
                continue
            props = feat.get("properties") or {}
            geom_raw = feat.get("geometry")
            if not geom_raw:
                continue
            try:
                geom = shape(geom_raw)
                if geom.is_empty:
                    continue
                minx, miny, maxx, maxy = (round(float(v), 6) for v in geom.bounds)
                if geom.geom_type == "Point":
                    pt = geom
                else:
                    c = geom.centroid
                    pt = c if geom.covers(c) else geom.representative_point()
                clat, clon = round(float(pt.y), 6), round(float(pt.x), 6)
            except Exception:
                continue

            if kind == "mws":
                uid = str(props.get("uid") or props.get("UID") or props.get("mws_id") or "").strip()
                if not uid or uid in seen_mws:
                    continue
                seen_mws.add(uid)
                st_disp = _clean_display(props.get("State Name") or props.get("state_name")) or fb_st
                dt_disp = _clean_display(props.get("District Name") or props.get("district_name")) or fb_dt
                th_disp = _clean_display(props.get("Block/Tehsil Name") or props.get("tehsil_name")) or fb_th
                st_disp, dt_disp, th_disp = _enrich_admin_from_point(st_disp, dt_disp, th_disp, clat, clon)
                olc, dp = _encode_codes(clat, clon)
                label = f"MWS {uid}"
                title = f"{label} ({', '.join(p for p in (th_disp, dt_disp, st_disp) if p) or path.parent.name})"
                norm_n, comp_k, phon_k, cons_k, nums, alias_txt, _ = memo.get(label)
                entities.append(
                    (
                        next_id,
                        "mws",
                        uid,
                        label,
                        title,
                        " | ".join(p for p in (uid, f"mws:{uid}", f"CS-MWS:{uid}", alias_txt, path.parent.name) if p),
                        st_disp,
                        dt_disp,
                        th_disp,
                        "",
                        canonical_state_key(st_disp),
                        memo.get(dt_disp)[1] if dt_disp else "",
                        memo.get(th_disp)[1] if th_disp else "",
                        norm_n,
                        comp_k,
                        phon_k,
                        cons_k,
                        nums,
                        0,
                        clat,
                        clon,
                        minx,
                        maxx,
                        miny,
                        maxy,
                        olc,
                        dp,
                        json.dumps({"area_in_ha": props.get("area_in_ha"), "source": path.name}, ensure_ascii=False),
                    )
                )
                id_rows.append(("mws_id", uid, next_id))
                next_id += 1
            else:
                uid = str(props.get("UID") or props.get("wb_id") or props.get("uid") or "").strip()
                if not uid or uid in seen_wb:
                    continue
                wb_name = str(
                    props.get("water_body_name")
                    or props.get("waterbody_name")
                    or props.get("water_body_loc_name")
                    or ""
                ).strip()
                st_disp = _clean_display(props.get("State Name") or props.get("state_name")) or fb_st
                dt_disp = _clean_display(props.get("District Name") or props.get("district_name")) or fb_dt
                th_disp = _clean_display(props.get("Block/Tehsil Name") or props.get("tehsil_name")) or fb_th
                vname = _clean_display(props.get("covering_village_names") or props.get("village_name"))
                extra_ids = []
                for ak in ("wb_id", "unique_id", "census_id"):
                    av = props.get(ak)
                    if av is not None and str(av).strip() and str(av).strip().upper() not in ("NONE", "NAN", "N/A"):
                        extra_ids.append(str(av).strip())
                _append_waterbody_row(
                    uid=uid,
                    wb_name=wb_name,
                    st_disp=st_disp,
                    dt_disp=dt_disp,
                    th_disp=th_disp,
                    vname=vname,
                    clat=clat,
                    clon=clon,
                    minx=minx,
                    maxx=maxx,
                    miny=miny,
                    maxy=maxy,
                    meta={
                        "mws_uid": props.get("MWS_UID") or props.get("mws_uid") or props.get("mws_uid_list"),
                        "mws_uid_list": props.get("mws_uid_list"),
                        "area_ored": props.get("area_ored"),
                        "source": path.name,
                    },
                    extra_ids=extra_ids,
                )

    def _ingest_swb_gpkg(path: Path, *, fallback_admin: tuple[str, str, str] = ("", "", "")) -> None:
        if not path.is_file():
            return
        fb_st, fb_dt, fb_th = fallback_admin
        try:
            with sqlite3.connect(f"file:{path.as_posix()}?mode=ro", uri=True) as gconn:
                row_tbl = gconn.execute(
                    "SELECT table_name FROM gpkg_contents WHERE data_type = 'features' LIMIT 1"
                ).fetchone()
                if not row_tbl:
                    return
                tbl = str(row_tbl[0])
                geom_row = gconn.execute(
                    "SELECT column_name FROM gpkg_geometry_columns WHERE table_name = ? LIMIT 1",
                    (tbl,),
                ).fetchone()
                geom_col = str(geom_row[0]) if geom_row else "geom"
                rtree_tbl = f"rtree_{tbl}_{geom_col}"
                has_rtree = gconn.execute(
                    "SELECT 1 FROM sqlite_master WHERE name = ?", (rtree_tbl,)
                ).fetchone()
                if not has_rtree:
                    return
                cols = {
                    str(c[1]).lower(): str(c[1])
                    for c in gconn.execute(f'PRAGMA table_info("{tbl}")').fetchall()
                }
                pk_col = next(
                    (cols[k] for k in ("fid", "ogc_fid", "id") if k in cols),
                    "rowid",
                )
                uid_col = next((cols[k] for k in ("uid", "wb_id", "id") if k in cols), None)
                if not uid_col:
                    return
                name_col = next(
                    (cols[k] for k in ("waterbody_name", "water_body_name", "water_body_loc_name") if k in cols),
                    None,
                )
                v_col = next(
                    (cols[k] for k in ("covering_village_names", "village_name") if k in cols),
                    None,
                )
                mws_col = next((cols[k] for k in ("mws_uid", "mws_uid_list") if k in cols), None)
                area_col = cols.get("area_ored")
                sel_exprs = [
                    f's."{uid_col}"',
                    f's."{name_col}"' if name_col else "NULL",
                    f's."{v_col}"' if v_col else "NULL",
                    f's."{mws_col}"' if mws_col else "NULL",
                    f's."{area_col}"' if area_col else "NULL",
                    "r.minx",
                    "r.maxx",
                    "r.miny",
                    "r.maxy",
                ]
                sql = (
                    f'SELECT {", ".join(sel_exprs)} FROM "{tbl}" s '
                    f'JOIN "{rtree_tbl}" r ON s."{pk_col}" = r.id'
                )
                for uid_v, wb_nm, v_nm, mws_v, area_v, minx, maxx, miny, maxy in gconn.execute(sql):
                    if uid_v is None or minx is None or maxx is None or miny is None or maxy is None:
                        continue
                    uid_s = str(uid_v).strip()
                    if uid_s.endswith(".0") and uid_s[:-2].isdigit():
                        uid_s = uid_s[:-2]
                    if not uid_s or uid_s in seen_wb:
                        continue
                    clat = round((float(miny) + float(maxy)) * 0.5, 6)
                    clon = round((float(minx) + float(maxx)) * 0.5, 6)
                    _append_waterbody_row(
                        uid=uid_s,
                        wb_name=str(wb_nm or "").strip(),
                        st_disp=fb_st,
                        dt_disp=fb_dt,
                        th_disp=fb_th,
                        vname=_clean_display(v_nm),
                        clat=clat,
                        clon=clon,
                        minx=round(float(minx), 6),
                        maxx=round(float(maxx), 6),
                        miny=round(float(miny), 6),
                        maxy=round(float(maxy), 6),
                        meta={"mws_uid": mws_v, "area_ored": area_v, "source": path.name},
                    )
        except Exception:
            return

    for candidate in (
        resolve_data_path("data/base_resources/samples/masalia_mws_sample.geojson"),
        resolve_data_path("data/base_resources/samples/mws_layers_sample.geojson"),
    ):
        _ingest_geojson(candidate, "mws")
    for candidate in (
        resolve_data_path("data/base_resources/samples/masalia_waterbodies_sample.geojson"),
        resolve_data_path("data/base_resources/samples/swb_sample.geojson"),
    ):
        _ingest_geojson(candidate, "waterbody")

    base_layers_dir = resolve_data_path("data/base_layers")
    if base_layers_dir.is_dir():
        for mws_file in sorted(base_layers_dir.glob("tehsil_mws/*/*/*/*.geojson"))[:250]:
            parts = mws_file.parts
            fb_admin = (
                _clean_display(parts[-4].replace("_", " ")) if len(parts) >= 4 else "",
                _clean_display(parts[-3].replace("_", " ")) if len(parts) >= 4 else "",
                _clean_display(parts[-2].replace("_", " ")) if len(parts) >= 4 else "",
            )
            _ingest_geojson(mws_file, "mws", fallback_admin=fb_admin)

    layers_dir = resolve_data_path("data/layers")
    if layers_dir.is_dir():
        swb_files = [
            *sorted(layers_dir.glob("*/*/*/surface_water_bodies/surface_waterbodies_*.gpkg")),
            *sorted(layers_dir.glob("*/*/*/surface_water_bodies/surface_waterbodies_*.geojson")),
        ][:250]
        for swb_file in swb_files:
            parts = swb_file.parts
            fb_admin = (
                _clean_display(parts[-5].replace("_", " ")) if len(parts) >= 5 else "",
                _clean_display(parts[-4].replace("_", " ")) if len(parts) >= 5 else "",
                _clean_display(parts[-3].replace("_", " ")) if len(parts) >= 5 else "",
            )
            if swb_file.suffix.lower() == ".gpkg":
                _ingest_swb_gpkg(swb_file, fallback_admin=fb_admin)
            else:
                _ingest_geojson(swb_file, "waterbody", fallback_admin=fb_admin)

    # Best-effort SpatialEntityCodeIndex DB ingestion (skipped gracefully if DB unavailable)
    try:
        _ensure_django_ready()
        from public_api.models import SpatialEntityCodeIndex

        for obj in SpatialEntityCodeIndex.objects.filter(entity_type__in=["mws", "waterbody"]).iterator():
            uid = str(obj.entity_id).strip()
            if not uid:
                continue
            if obj.entity_type == "mws":
                if uid in seen_mws:
                    continue
                seen_mws.add(uid)
                st_disp = _clean_display(obj.state_slug.replace("_", " "))
                dt_disp = _clean_display(obj.district_slug.replace("_", " "))
                th_disp = _clean_display(obj.tehsil_slug.replace("_", " "))
                label = obj.entity_name or f"MWS {uid}"
                norm_n, comp_k, phon_k, cons_k, nums, alias_txt, _ = memo.get(label)
                entities.append(
                    (
                        next_id,
                        "mws",
                        uid,
                        label,
                        f"{label} ({', '.join(p for p in (th_disp, dt_disp, st_disp) if p)})",
                        " | ".join(p for p in (uid, alias_txt) if p),
                        st_disp,
                        dt_disp,
                        th_disp,
                        "",
                        canonical_state_key(st_disp),
                        memo.get(dt_disp)[1] if dt_disp else "",
                        memo.get(th_disp)[1] if th_disp else "",
                        norm_n,
                        comp_k,
                        phon_k,
                        cons_k,
                        nums,
                        0,
                        obj.anchor_lat,
                        obj.anchor_lon,
                        obj.anchor_lon,
                        obj.anchor_lon,
                        obj.anchor_lat,
                        obj.anchor_lat,
                        obj.olc_code or "",
                        obj.digipin_code or "",
                        json.dumps({"source": "SpatialEntityCodeIndex"}, ensure_ascii=False),
                    )
                )
                id_rows.append(("mws_id", uid, next_id))
                next_id += 1
            elif obj.entity_type == "waterbody":
                if uid in seen_wb:
                    continue
                seen_wb.add(uid)
                st_disp = _clean_display(obj.state_slug.replace("_", " "))
                dt_disp = _clean_display(obj.district_slug.replace("_", " "))
                th_disp = _clean_display(obj.tehsil_slug.replace("_", " "))
                label = obj.entity_name or f"Waterbody {uid}"
                norm_n, comp_k, phon_k, cons_k, nums, alias_txt, is_gen = memo.get(label)
                entities.append(
                    (
                        next_id,
                        "waterbody",
                        uid,
                        label,
                        f"{label} (UID {uid})",
                        " | ".join(p for p in (uid, alias_txt) if p),
                        st_disp,
                        dt_disp,
                        th_disp,
                        "",
                        canonical_state_key(st_disp),
                        memo.get(dt_disp)[1] if dt_disp else "",
                        memo.get(th_disp)[1] if th_disp else "",
                        norm_n,
                        comp_k,
                        phon_k,
                        cons_k,
                        nums,
                        is_gen,
                        obj.anchor_lat,
                        obj.anchor_lon,
                        obj.anchor_lon,
                        obj.anchor_lon,
                        obj.anchor_lat,
                        obj.anchor_lat,
                        obj.olc_code or "",
                        obj.digipin_code or "",
                        json.dumps({"source": "SpatialEntityCodeIndex"}, ensure_ascii=False),
                    )
                )
                id_rows.append(("waterbody_id", uid, next_id))
                next_id += 1
    except Exception:
        pass

    return entities, id_rows, next_id


def _ingest_villages_gps_and_shrids(
    conn: sqlite3.Connection,
    memo: _NormMemo,
    next_id: int,
) -> tuple[dict[str, int], int]:
    """Stream-ingest 630,406 villages, ~268k GPs, and urban SHRID2 entries via Polars."""

    admin_gpkg = resolve_data_path("data/base_resources/cs_admin_standard.gpkg")
    crosswalk_db = resolve_multilevel_resource("cs_admin_shrid_crosswalk.sqlite")
    keys_db = resolve_multilevel_resource("shrid_keys.sqlite")
    gp_csv = resolve_data_path("data/admin-boundary/cs_gp_integration/core_stack_gp_village_mapping.csv")
    shrid_gpkg = resolve_multilevel_resource("polygons/shrid2_open.gpkg")

    counts: dict[str, int] = {"village": 0, "gram_panchayat": 0, "urban_shrid": 0}
    if not admin_gpkg.is_file():
        print(f"[gazetteer] Warning: {admin_gpkg} missing, skipping village/GP ingestion.")
        return counts, next_id

    t0 = time.perf_counter()
    print("[gazetteer] Reading cs_admin_standard + R-tree bounds (no WKB decode)...")
    with sqlite3.connect(f"file:{admin_gpkg.as_posix()}?mode=ro", uri=True) as aconn:
        v_rows = aconn.execute(
            """
            SELECT s.fid, CAST(s.cs_admin_uid AS TEXT), CAST(s.state_name AS TEXT),
                   CAST(s.district_name AS TEXT), CAST(s.TEHSIL AS TEXT),
                   CAST(s.pc11_state_id AS TEXT), CAST(s.pc11_district_id AS TEXT),
                   CAST(s.pc11_subdistrict_id AS TEXT), CAST(s.pc11_village_id AS TEXT),
                   CAST(s.village_id AS TEXT), CAST(s.NAME AS TEXT),
                   r.minx, r.maxx, r.miny, r.maxy
            FROM cs_admin_standard s
            JOIN rtree_cs_admin_standard_geom r ON s.fid = r.id
            """
        ).fetchall()

    villages_df = _rows_to_polars(
        v_rows,
        [
            ("fid", pl.Int64),
            ("cs_admin_uid", pl.String),
            ("state_name", pl.String),
            ("district_name", pl.String),
            ("tehsil_name", pl.String),
            ("pc11_state_id", pl.String),
            ("pc11_district_id", pl.String),
            ("pc11_subdistrict_id", pl.String),
            ("pc11_village_id", pl.String),
            ("village_id", pl.String),
            ("village_name", pl.String),
            ("minx", pl.Float64),
            ("maxx", pl.Float64),
            ("miny", pl.Float64),
            ("maxy", pl.Float64),
        ],
    ).with_columns(pl.col("village_id").cast(pl.Int64, strict=False))

    # Join primary_shrid2 from cs_admin_shrid_crosswalk.sqlite
    if crosswalk_db.is_file():
        with sqlite3.connect(f"file:{crosswalk_db.as_posix()}?mode=ro", uri=True) as cconn:
            cw_rows = cconn.execute(
                "SELECT fid, CAST(primary_shrid2 AS TEXT) FROM admin_shrid_primary WHERE primary_shrid2 IS NOT NULL"
            ).fetchall()
        cw_df = _rows_to_polars(
            cw_rows,
            [("fid", pl.Int64), ("primary_shrid2", pl.String)],
        )
        villages_df = villages_df.join(cw_df, on="fid", how="left")
    else:
        villages_df = villages_df.with_columns(pl.lit(None, dtype=pl.Utf8).alias("primary_shrid2"))

    # Load shrid_loc_names and gp_village_crosswalk from shrug_keys.sqlite
    shrid_loc_df = None
    gp_map_df = None
    if keys_db.is_file():
        with sqlite3.connect(f"file:{keys_db.as_posix()}?mode=ro", uri=True) as kconn:
            loc_rows = kconn.execute(
                """
                SELECT CAST(shrid2 AS TEXT), CAST(state_name AS TEXT), CAST(district_name AS TEXT),
                       CAST(subdistrict_name AS TEXT), CAST(town_name AS TEXT),
                       CAST(village_name AS TEXT), CAST(place_name AS TEXT)
                FROM shrid_loc_names
                """
            ).fetchall()
            shrid_loc_df = _rows_to_polars(
                loc_rows,
                [
                    ("shrid2", pl.String),
                    ("s_state", pl.String),
                    ("s_district", pl.String),
                    ("s_subdist", pl.String),
                    ("s_town", pl.String),
                    ("s_village", pl.String),
                    ("s_place", pl.String),
                ],
            )
            gp_rows = kconn.execute(
                "SELECT CAST(village_id AS TEXT), CAST(gp_id AS TEXT), CAST(gp_name AS TEXT) "
                "FROM gp_village_crosswalk WHERE gp_id IS NOT NULL"
            ).fetchall()
            gp_map_df = _rows_to_polars(
                gp_rows,
                [("village_id", pl.String), ("gp_id", pl.String), ("gp_name", pl.String)],
            ).with_columns(
                pl.col("village_id").cast(pl.Int64, strict=False),
                pl.col("gp_id").cast(pl.Utf8),
            )

    if gp_csv.is_file():
        csv_gp = (
            pl.read_csv(
                gp_csv,
                columns=["village_id", "gp_id", "gp_name"],
                infer_schema_length=0,
            )
            .with_columns(
                pl.col("village_id").cast(pl.Int64, strict=False),
                pl.col("gp_id").cast(pl.Utf8),
            )
            .filter(pl.col("village_id").is_not_null() & pl.col("gp_id").is_not_null())
        )
        if gp_map_df is not None:
            gp_map_df = pl.concat([csv_gp, gp_map_df]).unique(subset=["village_id"], keep="first")
        else:
            gp_map_df = csv_gp

    if gp_map_df is not None:
        villages_df = villages_df.join(gp_map_df, on="village_id", how="left")
    else:
        villages_df = villages_df.with_columns(
            pl.lit(None, dtype=pl.Utf8).alias("gp_id"),
            pl.lit(None, dtype=pl.Utf8).alias("gp_name"),
        )

    if shrid_loc_df is not None:
        villages_df = villages_df.join(
            shrid_loc_df.select(["shrid2", "s_town", "s_village", "s_place"]).rename({"shrid2": "primary_shrid2"}),
            on="primary_shrid2",
            how="left",
        )
    else:
        villages_df = villages_df.with_columns(
            pl.lit(None, dtype=pl.Utf8).alias("s_town"),
            pl.lit(None, dtype=pl.Utf8).alias("s_village"),
            pl.lit(None, dtype=pl.Utf8).alias("s_place"),
        )

    print(f"[gazetteer] Joined {len(villages_df):,} village rows in {time.perf_counter() - t0:.2f}s; writing SQLite...")

    # --- Insert Villages ---
    t_ins = time.perf_counter()
    seen_primary_shrids: set[str] = set()
    ent_batch: list[tuple[Any, ...]] = []
    id_batch: list[tuple[str, str, int]] = []

    def _flush() -> None:
        if ent_batch:
            conn.executemany(
                """
                INSERT INTO entities (
                    id, entity_type, entity_id, name, display_title, aliases_text,
                    state_name, district_name, tehsil_name, gp_name,
                    state_key, district_key, tehsil_key,
                    norm_name, compact_key, phonetic_key, consonant_key,
                    numeric_tokens, is_generic,
                    centroid_lat, centroid_lon, minx, maxx, miny, maxy,
                    olc, digipin, metadata_json
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """,
                ent_batch,
            )
            ent_batch.clear()
        if id_batch:
            conn.executemany(
                "INSERT INTO entity_id_lookup (id_kind, id_value, entity_pk) VALUES (?, ?, ?)",
                id_batch,
            )
            id_batch.clear()

    clean_memo: dict[str, str] = {}
    state_memo: dict[str, tuple[str, str]] = {}

    def _fast_disp(val: Any) -> str:
        s = str(val or "").strip()
        if not s:
            return ""
        hit = clean_memo.get(s)
        if hit is not None:
            return hit
        d = _clean_display(s)
        if len(clean_memo) < 200_000:
            clean_memo[s] = d
        return d

    def _fast_state(val: Any) -> tuple[str, str]:
        s = str(val or "").strip()
        if not s:
            return "", ""
        hit = state_memo.get(s)
        if hit is not None:
            return hit
        d = _clean_display(s)
        k = canonical_state_key(d)
        state_memo[s] = (d, k)
        return d, k

    for row in villages_df.iter_rows(named=True):
        fid = int(row["fid"])
        raw_vname = row["village_name"]
        shrid2 = row["primary_shrid2"]
        if shrid2:
            seen_primary_shrids.add(str(shrid2))

        st_disp, sk = _fast_state(row["state_name"])
        dt_disp = _fast_disp(row["district_name"])
        th_disp = _fast_disp(row["tehsil_name"])
        gp_disp = _fast_disp(row["gp_name"])
        v_disp = _fast_disp(raw_vname) or _fast_disp(row["s_village"]) or _fast_disp(row["s_place"]) or f"Village {row['village_id'] or fid}"

        dk = memo.get(dt_disp)[1] if dt_disp else ""
        tk = memo.get(th_disp)[1] if th_disp else ""
        norm_n, comp_k, phon_k, cons_k, nums, alias_txt, is_gen = memo.get(v_disp)

        extra_aliases = [alias_txt] if alias_txt else []
        for alt_col in ("s_village", "s_town", "s_place"):
            av = str(row[alt_col] or "").strip().lower()
            if av and av != norm_n and av not in extra_aliases:
                extra_aliases.append(av)
        aliases_joined = " | ".join(extra_aliases)

        minx = float(row["minx"])
        maxx = float(row["maxx"])
        miny = float(row["miny"])
        maxy = float(row["maxy"])
        clat = round((miny + maxy) * 0.5, 6)
        clon = round((minx + maxx) * 0.5, 6)

        vid = row["village_id"]
        pc11_vid = row["pc11_village_id"]
        eid = str(vid) if vid is not None else (str(pc11_vid) if pc11_vid is not None else f"fid:{fid}")
        loc_chain = ", ".join(p for p in (th_disp, dt_disp, st_disp) if p)
        title = f"{v_disp} ({loc_chain})" if loc_chain else v_disp

        meta = {
            "fid": fid,
            "village_id": vid,
            "pc11_village_id": pc11_vid,
            "primary_shrid2": shrid2,
            "gp_id": row["gp_id"],
        }
        ent_batch.append(
            (
                next_id,
                "village",
                eid,
                v_disp,
                title,
                aliases_joined,
                st_disp,
                dt_disp,
                th_disp,
                gp_disp,
                sk,
                dk,
                tk,
                norm_n,
                comp_k,
                phon_k,
                cons_k,
                nums,
                is_gen,
                clat,
                clon,
                minx,
                maxx,
                miny,
                maxy,
                "",
                "",
                json.dumps(meta, ensure_ascii=False),
            )
        )
        id_batch.append(("fid", str(fid), next_id))
        if vid is not None:
            id_batch.append(("village_id", str(vid), next_id))
        if pc11_vid is not None and str(pc11_vid) != str(vid):
            id_batch.append(("pc11_village_id", str(pc11_vid), next_id))
        if shrid2:
            id_batch.append(("shrid2", str(shrid2), next_id))
        if row["cs_admin_uid"]:
            id_batch.append(("cs_admin_uid", str(row["cs_admin_uid"]), next_id))

        counts["village"] += 1
        next_id += 1
        if len(ent_batch) >= 20_000:
            _flush()

    _flush()
    print(f"[gazetteer] Inserted {counts['village']:,} villages in {time.perf_counter() - t_ins:.2f}s")

    # --- Insert Gram Panchayats ---
    t_gp = time.perf_counter()
    if gp_map_df is not None:
        gp_joined = (
            villages_df.filter(pl.col("gp_id").is_not_null())
            .group_by("gp_id")
            .agg(
                pl.col("gp_name").drop_nulls().first().alias("gp_name"),
                pl.col("state_name").drop_nulls().first().alias("state_name"),
                pl.col("district_name").drop_nulls().first().alias("district_name"),
                pl.col("tehsil_name").drop_nulls().first().alias("tehsil_name"),
                pl.col("minx").min().alias("minx"),
                pl.col("maxx").max().alias("maxx"),
                pl.col("miny").min().alias("miny"),
                pl.col("maxy").max().alias("maxy"),
                pl.len().alias("village_count"),
            )
        )
        # Also include GPs from mapping table that had no village match in cs_admin_standard
        matched_gp_ids = set(gp_joined["gp_id"].to_list())
        unmatched_gps = (
            gp_map_df.filter(~pl.col("gp_id").is_in(list(matched_gp_ids)))
            .group_by("gp_id")
            .agg(
                pl.col("gp_name").drop_nulls().first().alias("gp_name"),
                pl.len().alias("village_count"),
            )
        )

        for rec in gp_joined.iter_rows(named=True):
            gp_id = str(rec["gp_id"])
            gp_disp = _fast_disp(rec["gp_name"]) or f"GP {gp_id}"
            st_disp, sk = _fast_state(rec["state_name"])
            dt_disp = _fast_disp(rec["district_name"])
            th_disp = _fast_disp(rec["tehsil_name"])
            dk = memo.get(dt_disp)[1] if dt_disp else ""
            tk = memo.get(th_disp)[1] if th_disp else ""
            norm_n, comp_k, phon_k, cons_k, nums, alias_txt, is_gen = memo.get(gp_disp)
            minx, maxx, miny, maxy = (
                float(rec["minx"]),
                float(rec["maxx"]),
                float(rec["miny"]),
                float(rec["maxy"]),
            )
            clat = round((miny + maxy) * 0.5, 6)
            clon = round((minx + maxx) * 0.5, 6)
            loc_chain = ", ".join(p for p in (th_disp, dt_disp, st_disp) if p)
            title = f"{gp_disp} GP ({loc_chain})" if loc_chain else f"{gp_disp} GP"
            ent_batch.append(
                (
                    next_id,
                    "gram_panchayat",
                    gp_id,
                    gp_disp,
                    title,
                    alias_txt,
                    st_disp,
                    dt_disp,
                    th_disp,
                    gp_disp,
                    sk,
                    dk,
                    tk,
                    norm_n,
                    comp_k,
                    phon_k,
                    cons_k,
                    nums,
                    is_gen,
                    clat,
                    clon,
                    minx,
                    maxx,
                    miny,
                    maxy,
                    "",
                    "",
                    json.dumps({"gp_id": gp_id, "village_count": int(rec["village_count"])}, ensure_ascii=False),
                )
            )
            id_batch.append(("gp_id", gp_id, next_id))
            counts["gram_panchayat"] += 1
            next_id += 1
            if len(ent_batch) >= 20_000:
                _flush()

        for rec in unmatched_gps.iter_rows(named=True):
            gp_id = str(rec["gp_id"])
            gp_disp = _fast_disp(rec["gp_name"]) or f"GP {gp_id}"
            norm_n, comp_k, phon_k, cons_k, nums, alias_txt, is_gen = memo.get(gp_disp)
            ent_batch.append(
                (
                    next_id,
                    "gram_panchayat",
                    gp_id,
                    gp_disp,
                    f"{gp_disp} GP ({gp_id})",
                    alias_txt,
                    "",
                    "",
                    "",
                    gp_disp,
                    "",
                    "",
                    "",
                    norm_n,
                    comp_k,
                    phon_k,
                    cons_k,
                    nums,
                    is_gen,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    "",
                    "",
                    json.dumps({"gp_id": gp_id, "village_count": int(rec["village_count"])}, ensure_ascii=False),
                )
            )
            id_batch.append(("gp_id", gp_id, next_id))
            counts["gram_panchayat"] += 1
            next_id += 1
            if len(ent_batch) >= 20_000:
                _flush()

        _flush()
        print(f"[gazetteer] Inserted {counts['gram_panchayat']:,} GPs in {time.perf_counter() - t_gp:.2f}s")

    # --- Insert Urban / Remaining SHRID2 entries ---
    t_sh = time.perf_counter()
    if shrid_loc_df is not None:
        rem_shrids = shrid_loc_df.filter(~pl.col("shrid2").is_in(list(seen_primary_shrids)))
        shrid_bounds: dict[str, tuple[float, float, float, float]] = {}
        if shrid_gpkg.is_file() and len(rem_shrids) > 0:
            with sqlite3.connect(f"file:{shrid_gpkg.as_posix()}?mode=ro", uri=True) as sconn:
                for sid, minx, maxx, miny, maxy in sconn.execute(
                    """
                    SELECT s.shrid2, r.minx, r.maxx, r.miny, r.maxy
                    FROM shrid2 s
                    JOIN rtree_shrid2_geom r ON s.fid = r.id
                    """
                ):
                    if sid not in seen_primary_shrids:
                        shrid_bounds[str(sid)] = (float(minx), float(maxx), float(miny), float(maxy))

        for rec in rem_shrids.iter_rows(named=True):
            sid = str(rec["shrid2"])
            raw_name = rec["s_town"] or rec["s_village"] or rec["s_place"] or sid
            disp = _fast_disp(raw_name)
            st_disp, sk = _fast_state(rec["s_state"])
            dt_disp = _fast_disp(rec["s_district"])
            th_disp = _fast_disp(rec["s_subdist"])
            dk = memo.get(dt_disp)[1] if dt_disp else ""
            tk = memo.get(th_disp)[1] if th_disp else ""
            norm_n, comp_k, phon_k, cons_k, nums, alias_txt, is_gen = memo.get(disp)
            bbox = shrid_bounds.get(sid)
            clat = round((bbox[2] + bbox[3]) * 0.5, 6) if bbox else None
            clon = round((bbox[0] + bbox[1]) * 0.5, 6) if bbox else None
            loc_chain = ", ".join(p for p in (th_disp, dt_disp, st_disp) if p)
            tag = "Town/Urban" if rec["s_town"] else "SHRUG Unit"
            title = f"{disp} ({loc_chain})" if loc_chain else f"{disp} ({tag})"
            ent_batch.append(
                (
                    next_id,
                    "village",
                    sid,
                    disp,
                    title,
                    " | ".join(p for p in (alias_txt, sid) if p),
                    st_disp,
                    dt_disp,
                    th_disp,
                    "",
                    sk,
                    dk,
                    tk,
                    norm_n,
                    comp_k,
                    phon_k,
                    cons_k,
                    nums,
                    is_gen,
                    clat,
                    clon,
                    bbox[0] if bbox else None,
                    bbox[1] if bbox else None,
                    bbox[2] if bbox else None,
                    bbox[3] if bbox else None,
                    "",
                    "",
                    json.dumps({"primary_shrid2": sid, "shrug_only": True, "is_town": bool(rec["s_town"])}, ensure_ascii=False),
                )
            )
            id_batch.append(("shrid2", sid, next_id))
            counts["urban_shrid"] += 1
            next_id += 1
            if len(ent_batch) >= 20_000:
                _flush()
        _flush()
        print(f"[gazetteer] Inserted {counts['urban_shrid']:,} urban/extra SHRID2 entries in {time.perf_counter() - t_sh:.2f}s")

    return counts, next_id


_WBC_BAD_NAMES: frozenset[str] = frozenset(
    {
        "", "na", "n a", "nil", "none", "null", "0", "pond", "ponds", "tank", "tanks",
        "lake", "lakes", "talab", "water body", "waterbody", "unknown", "not known",
        "no name", "unnamed", "govt", "private", "other", "others", "well", "bund",
        "check dam", "nala", "nalla", "kunta", "cheruvu", "pokhar", "pukur", "johad",
        "baori", "stepwell", "bandh", "bundh", "talav", "talao", "jheel", "beel",
        "panchayat", "sarkari", "gram sabha", "village pond", "public pond",
    }
)


def _ingest_mmi_census_waterbodies(
    conn: sqlite3.Connection,
    memo: _NormMemo,
    next_id: int,
    *,
    seen_wb_ids: set[str] | None = None,
) -> tuple[int, int]:
    """Stream-ingest distinct named geolocated waterbodies from data/mmi_census/wbc_{1,2}/*.csv."""

    import csv

    t0 = time.perf_counter()
    sources = (
        ("data/mmi_census/wbc_1", "wbc_1", "latitude_dec", "longitude_dec", "State Name", "District Name", "Block/Tehsil Name", "Village Name"),
        ("data/mmi_census/wbc_2", "wbc_2", "latitude", "longitude", "state_name", "district_name", "block_tehsil_name", "village_name"),
    )
    seen_ids = set(seen_wb_ids or ())
    seen_keys: set[tuple[str, str, str]] = set()
    ent_batch: list[tuple[Any, ...]] = []
    id_batch: list[tuple[str, str, int]] = []
    inserted = 0
    clean_memo: dict[str, str] = {}

    def _fast_disp(val: Any) -> str:
        s = str(val or "").strip()
        if not s:
            return ""
        hit = clean_memo.get(s)
        if hit is not None:
            return hit
        d = _clean_display(s)
        if len(clean_memo) < 200_000:
            clean_memo[s] = d
        return d

    def _flush() -> None:
        if ent_batch:
            conn.executemany(
                """
                INSERT INTO entities (
                    id, entity_type, entity_id, name, display_title, aliases_text,
                    state_name, district_name, tehsil_name, gp_name,
                    state_key, district_key, tehsil_key,
                    norm_name, compact_key, phonetic_key, consonant_key,
                    numeric_tokens, is_generic,
                    centroid_lat, centroid_lon, minx, maxx, miny, maxy,
                    olc, digipin, metadata_json
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """,
                ent_batch,
            )
            ent_batch.clear()
        if id_batch:
            conn.executemany(
                "INSERT INTO entity_id_lookup (id_kind, id_value, entity_pk) VALUES (?, ?, ?)",
                id_batch,
            )
            id_batch.clear()

    for rel_dir, src_tag, lat_k, lon_k, st_k, dt_k, th_k, v_k in sources:
        dpath = resolve_data_path(rel_dir)
        if not dpath.is_dir():
            continue
        for csv_file in sorted(dpath.glob("*.csv")):
            try:
                with open(csv_file, encoding="utf-8", errors="replace", newline="") as f:
                    reader = csv.DictReader(f)
                    fnames = set(reader.fieldnames or ())
                    if lat_k not in fnames or lon_k not in fnames or "water_body_name" not in fnames:
                        continue
                    for row in reader:
                        try:
                            lat_f = float(row.get(lat_k) or "")
                            lon_f = float(row.get(lon_k) or "")
                        except ValueError:
                            continue
                        if not (6.0 <= lat_f <= 38.5 and 68.0 <= lon_f <= 98.5):
                            continue
                        raw_nm = str(row.get("water_body_name") or "").strip()
                        nm_clean = re.sub(r"[^a-z0-9 ]+", " ", to_ascii(raw_nm).lower()).strip()
                        if len(nm_clean) < 4 or nm_clean in _WBC_BAD_NAMES or nm_clean.isdigit():
                            continue
                        if re.fullmatch(r"(?:pond|tank|lake|talab|kunta|cheruvu|pokhar|pukur|wb|w b|no|s no|sl no)?\s*\d+[a-z]?", nm_clean):
                            continue
                        if nm_clean.startswith(("near ", "in front", "behind ", "opp ", "opposite ", "beside ", "adj ")):
                            continue
                        uid = str(row.get("unique_id") or "").strip()
                        if uid and uid in seen_ids:
                            continue
                        st_disp = _fast_disp(row.get(st_k))
                        dt_disp = _fast_disp(row.get(dt_k))
                        th_disp = _fast_disp(row.get(th_k))
                        v_disp = _fast_disp(row.get(v_k))
                        dk_key = dt_disp.lower()
                        tk_key = th_disp.lower()
                        dedup_key = (nm_clean, dk_key, tk_key)
                        if dedup_key in seen_keys:
                            continue
                        seen_keys.add(dedup_key)
                        if uid:
                            seen_ids.add(uid)
                        nm_disp = _fast_disp(raw_nm)
                        if not nm_disp:
                            continue
                        norm_n, comp_k, phon_k, cons_k, nums, alias_txt, is_gen = memo.get(nm_disp)
                        if is_gen or not norm_n:
                            continue
                        sk = canonical_state_key(st_disp)
                        dk = memo.get(dt_disp)[1] if dt_disp else ""
                        tk = memo.get(th_disp)[1] if th_disp else ""
                        clat = round(lat_f, 6)
                        clon = round(lon_f, 6)
                        olc, dp = _encode_codes(clat, clon)
                        ctx = ", ".join(p for p in (v_disp, th_disp, dt_disp, st_disp) if p)
                        title = f"{nm_disp} ({ctx})" if ctx else nm_disp
                        eid = uid or f"{src_tag}:{next_id}"
                        alias_joined = " | ".join(
                            dict.fromkeys(p for p in (alias_txt, uid.lower(), v_disp.lower()) if p)
                        )
                        meta = {
                            "source": src_tag,
                            "wb_type": (row.get("ref_water_body_type_id_name") or row.get("water_body_type") or None),
                            "village_name": v_disp or None,
                        }
                        ent_batch.append(
                            (
                                next_id,
                                "waterbody",
                                eid,
                                nm_disp,
                                title,
                                alias_joined,
                                st_disp,
                                dt_disp,
                                th_disp,
                                "",
                                sk,
                                dk,
                                tk,
                                norm_n,
                                comp_k,
                                phon_k,
                                cons_k,
                                nums,
                                0,
                                clat,
                                clon,
                                clon,
                                clon,
                                clat,
                                clat,
                                olc,
                                dp,
                                json.dumps(meta, ensure_ascii=False),
                            )
                        )
                        if uid:
                            id_batch.append(("waterbody_id", uid, next_id))
                        inserted += 1
                        next_id += 1
                        if len(ent_batch) >= 20_000:
                            _flush()
            except Exception as exc:
                print(f"[gazetteer] Warning: skipped {csv_file.name} ({exc})")

    _flush()
    print(f"[gazetteer] Inserted {inserted:,} distinct named MMI census waterbodies in {time.perf_counter() - t0:.2f}s")
    return inserted, next_id


def build_pan_india_fuzzy_gazetteer(
    *,
    output_path: str | Path | None = None,
    force: bool = True,
    skip_facilities_pincodes: bool = False,
) -> dict[str, Any]:
    """Build the SQLite FTS5 + R-tree gazetteer atomically and return summary metrics."""

    t0 = time.perf_counter()
    target = Path(output_path).expanduser() if output_path else default_gazetteer_path()
    if target.is_file() and not force:
        return {"status": "exists", "path": target.as_posix()}

    target.parent.mkdir(parents=True, exist_ok=True)
    memo = _NormMemo()
    next_id = 1

    with tempfile.TemporaryDirectory(prefix=".fuzzy_gaz_", dir=str(target.parent)) as tmpdir:
        tmp_db = Path(tmpdir) / target.name
        conn = sqlite3.connect(tmp_db)
        try:
            _create_schema(conn)

            admin_rows, admin_ids, next_id = _build_admin_entities(memo, next_id)
            basin_rows, basin_ids, next_id = _build_basins(memo, next_id)
            pipe_rows, pipe_ids, next_id = _build_pipelines_and_catalog(memo, next_id)
            pin_rows, pin_ids, next_id = _build_pincodes(
                memo, next_id, skip_facilities_pincodes=skip_facilities_pincodes
            )
            mws_rows, mws_ids, next_id = _build_local_mws_and_waterbodies(memo, next_id)

            in_mem_all = [*admin_rows, *basin_rows, *pipe_rows, *pin_rows, *mws_rows]
            id_all = [*admin_ids, *basin_ids, *pipe_ids, *pin_ids, *mws_ids]
            conn.executemany(
                """
                INSERT INTO entities (
                    id, entity_type, entity_id, name, display_title, aliases_text,
                    state_name, district_name, tehsil_name, gp_name,
                    state_key, district_key, tehsil_key,
                    norm_name, compact_key, phonetic_key, consonant_key,
                    numeric_tokens, is_generic,
                    centroid_lat, centroid_lon, minx, maxx, miny, maxy,
                    olc, digipin, metadata_json
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """,
                in_mem_all,
            )
            conn.executemany(
                "INSERT INTO entity_id_lookup (id_kind, id_value, entity_pk) VALUES (?, ?, ?)",
                id_all,
            )
            conn.commit()

            stream_counts, next_id = _ingest_villages_gps_and_shrids(conn, memo, next_id)
            seen_wb_ids = {
                str(r[2]) for r in mws_rows if len(r) > 2 and r[1] == "waterbody"
            }
            wbc_count, next_id = _ingest_mmi_census_waterbodies(
                conn, memo, next_id, seen_wb_ids=seen_wb_ids
            )
            stream_counts["mmi_waterbodies"] = wbc_count

            type_counts = dict(
                conn.execute("SELECT entity_type, COUNT(*) FROM entities GROUP BY entity_type").fetchall()
            )
            total_entities = int(sum(type_counts.values()))
            id_lookup_count = int(conn.execute("SELECT COUNT(*) FROM entity_id_lookup").fetchone()[0])

            conn.execute(
                "INSERT INTO gazetteer_meta (id, version, built_at_utc, counts_json, sources_json) VALUES (1, ?, ?, ?, ?)",
                (
                    GAZETTEER_VERSION,
                    _utc_now(),
                    json.dumps(
                        {
                            "total_entities": total_entities,
                            "by_type": type_counts,
                            "id_lookups": id_lookup_count,
                            "urban_shrid": stream_counts.get("urban_shrid", 0),
                        },
                        sort_keys=True,
                    ),
                    json.dumps(
                        {
                            "admin_gpkg": str(resolve_data_path("data/base_resources/cs_admin_standard.gpkg")),
                            "multilevel_gpkg": str(resolve_multilevel_resource("cs_admin_multilevel_boundaries.gpkg")),
                            "shrid_keys": str(resolve_multilevel_resource("shrid_keys.sqlite")),
                            "facilities_gpkg": str(resolve_data_path("data/base_resources/cs_pan_india_facilities.gpkg")),
                        }
                    ),
                ),
            )
            conn.commit()
            _finalize_indexes(conn)
        finally:
            conn.close()

        os.replace(str(tmp_db), str(target))

    elapsed = round(time.perf_counter() - t0, 2)
    size_mb = round(target.stat().st_size / 1e6, 2)
    print(f"[gazetteer] Built {target} ({size_mb} MB) in {elapsed}s -> {total_entities:,} entities: {type_counts}")
    return {
        "status": "built",
        "path": target.as_posix(),
        "size_mb": size_mb,
        "elapsed_seconds": elapsed,
        "total_entities": total_entities,
        "by_type": type_counts,
        "id_lookups": id_lookup_count,
    }


def verify_gazetteer_queries(db_path: Path) -> dict[str, Any]:
    """Run latency and recall smoke benchmarks against the built gazetteer."""

    from utilities.fuzzy_search.engine import search_anything

    queries = [
        ("Anantapur", {}),
        ("Kurseong", {}),
        ("Bandipora", {}),
        ("Mandlgarh", {}),
        ("Jamkhed, Ahmednagar, Maharashtra", {}),
        ("Bhim Bujurg", {}),
        ("Amritsar 2", {}),
        ("110001", {}),
        ("11-01-001-00001-000001", {}),
        ("PM2.5 in Ananthapur", {}),
        ("schools within 5 km of Mandalgarh", {}),
        ("28.622788, 77.213033", {}),
        ("39J-49L-L8T4", {}),
        ("Dapkhu Fish Pond", {}),
        ("7MVQGXC9+8M", {}),
        ("79M-582-CKMM", {}),
        ("wb:9781770", {}),
    ]
    timings_ms: list[dict[str, Any]] = []
    # Warm-up one call so file handle & admin index cache are ready
    search_anything("Delhi", limit=5, gazetteer_path=db_path)
    for q, kw in queries:
        t0 = time.perf_counter()
        res = search_anything(q, limit=5, gazetteer_path=db_path, **kw)
        ms = round((time.perf_counter() - t0) * 1000.0, 2)
        top = res["results"][0] if res["results"] else None
        timings_ms.append(
            {
                "query": q,
                "elapsed_ms": ms,
                "top_type": top["entity_type"] if top else None,
                "top_name": top["display_title"] if top else None,
                "score": top["match_meta"]["score"] if top else None,
                "confidence": top["match_meta"]["confidence"] if top else None,
            }
        )
    max_ms = max(item["elapsed_ms"] for item in timings_ms)
    avg_ms = round(sum(item["elapsed_ms"] for item in timings_ms) / len(timings_ms), 2)
    return {"avg_ms": avg_ms, "max_ms": max_ms, "queries": timings_ms}


def main() -> int:
    parser = argparse.ArgumentParser(description="Build CoRE Stack Pan-India Fuzzy Gazetteer SQLite.")
    parser.add_argument("--output", default=None, help="Output SQLite path override.")
    parser.add_argument("--no-force", action="store_true", help="Skip build if output already exists.")
    parser.add_argument("--skip-facilities-pincodes", action="store_true", help="Skip PIN code extraction from facilities GPKG.")
    parser.add_argument("--verify", action="store_true", help="Run verification latency & recall queries after build.")
    args = parser.parse_args()

    summary = build_pan_india_fuzzy_gazetteer(
        output_path=args.output,
        force=not args.no_force,
        skip_facilities_pincodes=args.skip_facilities_pincodes,
    )
    if args.verify:
        verify_res = verify_gazetteer_queries(Path(summary["path"]))
        summary["verify"] = verify_res
        print("[gazetteer] Verification benchmarks:")
        for item in verify_res["queries"]:
            print(
                f"  {item['query']!r:40s} -> {item['elapsed_ms']:6.2f} ms | "
                f"{item['top_type']} | {item['top_name']} (score={item['score']}, {item['confidence']})"
            )
        print(f"[gazetteer] Avg: {verify_res['avg_ms']} ms, Max: {verify_res['max_ms']} ms")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
