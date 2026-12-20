"""Authoritative 4-tier spatial and string crosswalk from CoRE Stack admin rows to SHRID2.

Every row in ``cs_admin_standard.gpkg`` is matched through four ordered tiers
using open SHRID2 keys and boundaries (source: Development Data Lab SHRUG v2.2):

1. ``exact_pc11_id`` (HIGH): Exact Census 2011 ID join via PC11-to-SHRID2 keys.
2. ``spatial_plus_name`` (HIGH): Metric polygon overlap or 2 km proximity plus
   normalized Indian toponym similarity (RapidFuzz >= 0.80).
3. ``spatial_containment`` (HIGH) or ``spatial_area_weighted`` (MEDIUM):
   Authoritative metric area overlap against open SHRID2 polygons.
4. ``name_plus_proximity`` (MEDIUM): Constrained same-state, <= 5 km centroid
   distance, and high unique toponym similarity (>= 0.90).

The crosswalk is stored in SQLite keyed to the ``cs_admin_standard.gpkg`` file
signature (size and mtime). Replacing ``cs_admin_standard.gpkg`` with a newer
version triggers an automatic rebuild.
"""

from __future__ import annotations

import json
import math
import re
import shutil
import sqlite3
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Mapping

import geopandas as gpd
import numpy as np
import pandas as pd
from rapidfuzz import fuzz
from shapely import STRtree, make_valid
from unidecode import unidecode

from .data_paths import resolve_data_path, resolve_multilevel_resource
from .gpkg import gpkg_geometry_to_shape, quote_identifier

METRIC_CRS = "EPSG:7755"  # India NSF LCC equal-area / metric CRS
CROSSWALK_VERSION = "1.0"

CONFIDENCE_RANK = {"NONE": 0, "LOW": 1, "MEDIUM": 2, "HIGH": 3}

# Canonical Indian state aliases (accounts for post-2011 splits and renames)
STATE_ALIAS_GROUPS: dict[str, str] = {
    "andhra pradesh": "andhra_telangana",
    "telangana": "andhra_telangana",
    "jammu and kashmir": "jk_ladakh",
    "jammu kashmir": "jk_ladakh",
    "ladakh": "jk_ladakh",
    "odisha": "odisha",
    "orissa": "odisha",
    "uttarakhand": "uttarakhand",
    "uttaranchal": "uttarakhand",
    "puducherry": "puducherry",
    "pondicherry": "puducherry",
    "nct of delhi": "delhi",
    "delhi": "delhi",
    "dadra and nagar haveli": "dnh_dd",
    "daman and diu": "dnh_dd",
    "dadra and nagar haveli and daman and diu": "dnh_dd",
    "andaman and nicobar islands": "andaman_nicobar",
    "andaman nicobar islands": "andaman_nicobar",
    "chhattisgarh": "chhattisgarh",
    "chattisgarh": "chhattisgarh",
}

GENERIC_TOPONYMS = frozenset(
    {
        "",
        "0",
        "na",
        "n a",
        "none",
        "null",
        "unknown",
        "forest",
        "rf",
        "pf",
        "r f",
        "p f",
        "reserve forest",
        "reserved forest",
        "protected forest",
        "forest block",
        "uninhabited",
        "deserted",
        "river",
        "waterbody",
        "water body",
        "tea garden",
        "estate",
    }
)

_PHONETIC_RULES: tuple[tuple[str, str], ...] = (
    (r"\bshri\b", "sri"),
    (r"\bbuzurg\b", "bujurg"),
    (r"\bkhurd\b", "khurd"),
    (r"\bkalan\b", "kalan"),
    (r"ph", "f"),
    (r"bh", "b"),
    (r"dh", "d"),
    (r"gh", "g"),
    (r"jh", "j"),
    (r"kh", "k"),
    (r"th", "t"),
    (r"sh", "s"),
    (r"ch", "c"),
    (r"ee", "i"),
    (r"oo", "u"),
    (r"aa", "a"),
    (r"w", "v"),
    (r"q", "k"),
    (r"z", "j"),
    (r"y", "i"),
    (r"pura\b", "pur"),
    (r"gadh\b", "garh"),
    (r"gunj\b", "ganj"),
    (r"palli\b", "halli"),
    (r"gram\b", "gaon"),
    (r"([a-z])\1+", r"\1"),
)


def canonical_state_key(value: Any) -> str:
    """Return a canonical Indian state key that respects 2011-2026 splits."""

    if value is None or (isinstance(value, float) and math.isnan(value)):
        return ""
    text = unidecode(str(value)).lower()
    text = re.sub(r"[^a-z0-9]+", " ", text).strip()
    return STATE_ALIAS_GROUPS.get(text, text)


def is_generic_toponym(value: Any) -> bool:
    """Return true when a name is missing, numeric-only, or a generic forest label."""

    if value is None or (isinstance(value, float) and math.isnan(value)):
        return True
    text = unidecode(str(value)).lower()
    cleaned = re.sub(r"[^a-z0-9]+", " ", text).strip()
    if cleaned in GENERIC_TOPONYMS:
        return True
    if re.fullmatch(r"[0-9\s]+", cleaned):
        return True
    # Grid-like codes such as "7 q" or "12 gb" in Rajasthan canal chaks
    if re.fullmatch(r"\d+\s+[a-z]{1,2}", cleaned):
        return True
    if cleaned.startswith(("reserved forest", "reserve forest", "protected forest")):
        return True
    return False


def _fold_indian_text(text: str) -> str:
    clean = unidecode(text).lower()
    clean = re.sub(r"[^a-z0-9]+", " ", clean).strip()
    # Strip trailing census markers like "(ct)", "(og)", "(rv)", "part i"
    clean = re.sub(r"\b(ct|og|rv|m corp|mc|np|tp|na|part|pt|ii|iii|iv)\b", " ", clean)
    clean = re.sub(r"\s+", " ", clean).strip()
    folded = clean
    for pattern, repl in _PHONETIC_RULES:
        folded = re.sub(pattern, repl, folded)
    return re.sub(r"\s+", " ", folded).strip()


def normalize_indian_toponym(value: Any) -> tuple[str, ...]:
    """Return normalized primary and parenthetical alias variants for a place name."""

    if is_generic_toponym(value):
        return ()
    raw = unidecode(str(value)).strip()
    raw = raw.rstrip("*")  # SHRUG multi-location suffix marker
    candidates: list[str] = []
    # Base name without parenthetical aliases
    base = re.sub(r"\([^()]*\)", " ", raw)
    candidates.append(base)
    # Parenthetical aliases (e.g. "Khantha Wali(Shalun Bhatta)")
    for alias in re.findall(r"\(([^()]*)\)", raw):
        candidates.append(alias)
    # Split slash/comma alternate spellings
    expanded: list[str] = []
    for item in candidates:
        for part in re.split(r"[/,;]", item):
            folded = _fold_indian_text(part)
            if len(folded) >= 2 and folded not in GENERIC_TOPONYMS:
                expanded.append(folded)
    return tuple(dict.fromkeys(expanded))


def toponym_similarity(name_a: Any, candidates_b: Iterable[Any]) -> float:
    """Compute highest RapidFuzz similarity in [0.0, 1.0] across toponym variants."""

    variants_a = normalize_indian_toponym(name_a)
    if not variants_a:
        return 0.0
    variants_b: list[str] = []
    for item in candidates_b:
        variants_b.extend(normalize_indian_toponym(item))
    variants_b = list(dict.fromkeys(variants_b))
    if not variants_b:
        return 0.0

    best = 0.0
    for a in variants_a:
        for b in variants_b:
            if a == b:
                return 1.0
            # Combine Jaro-Winkler and token-sort ratio to handle word order and prefixes
            jw = fuzz.ratio(a, b) / 100.0
            ts = fuzz.token_sort_ratio(a, b) / 100.0
            score = max(jw, ts)
            if score > best:
                best = score
    return round(best, 4)


def _file_sig(path: Path) -> dict[str, Any]:
    st = path.stat()
    return {"path": path.resolve().as_posix(), "size": int(st.st_size), "mtime_ns": int(st.st_mtime_ns)}


def _safe_geom(geom: Any):
    if geom is None or geom.is_empty:
        return None
    if not geom.is_valid:
        geom = make_valid(geom)
    return None if geom.is_empty else geom


def _crosswalk_is_fresh(crosswalk_path: Path, admin_gpkg: Path) -> bool:
    if not crosswalk_path.is_file():
        return False
    expected = _file_sig(admin_gpkg)
    try:
        with sqlite3.connect(f"file:{crosswalk_path.as_posix()}?mode=ro", uri=True) as conn:
            row = conn.execute(
                "SELECT version, admin_size, admin_mtime_ns FROM crosswalk_metadata WHERE id = 1"
            ).fetchone()
        return bool(
            row
            and row[0] == CROSSWALK_VERSION
            and int(row[1]) == expected["size"]
            and int(row[2]) == expected["mtime_ns"]
        )
    except Exception:
        return False


def _load_shrid_loc_lookup(keys_db: Path) -> dict[str, dict[str, Any]]:
    with sqlite3.connect(f"file:{keys_db.as_posix()}?mode=ro", uri=True) as conn:
        cols = [r[1] for r in conn.execute("PRAGMA table_info(shrid_loc_names)").fetchall()]
        select_cols = [
            c
            for c in ("shrid2", "state_name", "district_name", "subdistrict_name", "town_name", "village_name", "place_name")
            if c in cols
        ]
        sql = "SELECT " + ", ".join(quote_identifier(c) for c in select_cols) + " FROM shrid_loc_names"
        rows = conn.execute(sql).fetchall()
    lookup: dict[str, dict[str, Any]] = {}
    for row in rows:
        rec = dict(zip(select_cols, row))
        shrid2 = str(rec["shrid2"])
        names = [rec.get(k) for k in ("village_name", "town_name", "place_name") if rec.get(k)]
        lookup[shrid2] = {
            "state_key": canonical_state_key(rec.get("state_name")),
            "district_norm": _fold_indian_text(str(rec.get("district_name") or "")),
            "subdist_norm": _fold_indian_text(str(rec.get("subdistrict_name") or "")),
            "names": names,
        }
    return lookup


def _load_pc11_maps(keys_db: Path, loc_lookup: dict[str, dict[str, Any]]):
    with sqlite3.connect(f"file:{keys_db.as_posix()}?mode=ro", uri=True) as conn:
        rows = conn.execute(
            """
            SELECT shrid2, pc11_state_id, pc11_district_id, pc11_subdistrict_id,
                   pc11_village_id, within_shrid_pop_share, within_shrid_area_share
            FROM pc11_shrid_key
            WHERE pc11_village_id IS NOT NULL
            """
        ).fetchall()

    full_map: dict[tuple[int, int, int, int], tuple[str, float, float]] = {}
    state_vid_buckets: dict[tuple[int, int], list[tuple[str, float, float]]] = {}
    vid_buckets: dict[int, list[tuple[str, float, float, str]]] = {}

    for shrid2, st_id, dt_id, sd_id, v_id, pop_share, area_share in rows:
        if v_id is None:
            continue
        shrid_s = str(shrid2)
        p_sh = float(pop_share) if pop_share is not None else 1.0
        a_sh = float(area_share) if area_share is not None else 1.0
        v_int = int(v_id)
        if st_id is not None and dt_id is not None and sd_id is not None:
            full_map[(int(st_id), int(dt_id), int(sd_id), v_int)] = (shrid_s, p_sh, a_sh)
        if st_id is not None:
            state_vid_buckets.setdefault((int(st_id), v_int), []).append((shrid_s, p_sh, a_sh))
        st_key = (loc_lookup.get(shrid_s) or {}).get("state_key", "")
        vid_buckets.setdefault(v_int, []).append((shrid_s, p_sh, a_sh, st_key))

    state_vid_unique = {
        k: vals[0] for k, vals in state_vid_buckets.items() if len({v[0] for v in vals}) == 1
    }
    vid_unique = {
        k: vals[0] for k, vals in vid_buckets.items() if len({v[0] for v in vals}) == 1
    }
    return full_map, state_vid_unique, vid_unique


def _find_shrid_gpkg(resources_dir: Path) -> Path:
    poly_dir = resources_dir / "polygons"
    for candidate in (
        poly_dir / "shrid.gpkg",
        poly_dir / "shrid2_open.gpkg",
        poly_dir / "shrug_shrid_poly.gpkg",
        resources_dir / "shrid.gpkg",
    ):
        if candidate.is_file():
            return candidate
    matches = sorted(poly_dir.glob("*shrid*.gpkg")) if poly_dir.is_dir() else []
    if matches:
        return matches[0]
    raise FileNotFoundError(
        f"SHRID2 polygon GeoPackage not found under {poly_dir}. "
        "Run utilities/scripts/prepare_multilevel_base_resources.py first."
    )


def _match_unmatched_spatial_string(
    unmatched_rows: list[tuple[Any, ...]],
    shrid_gpkg: Path,
    loc_lookup: dict[str, dict[str, Any]],
) -> tuple[list[tuple[Any, ...]], list[tuple[Any, ...]]]:
    """Run Tiers 2, 3A, 3B, and 4 on admin rows not resolved by Tier 1."""

    if not unmatched_rows:
        return [], []

    print(f"[crosswalk] Loading open SHRID2 polygons from {shrid_gpkg.name}...")
    t0 = time.perf_counter()
    shrid_gdf = gpd.read_file(shrid_gpkg, columns=["shrid2"])
    shrid_gdf = shrid_gdf[shrid_gdf["shrid2"].notna() & shrid_gdf.geometry.notna()].copy()
    shrid_gdf["shrid2"] = shrid_gdf["shrid2"].astype(str)
    if shrid_gdf.crs is None:
        shrid_gdf = shrid_gdf.set_crs("EPSG:4326")
    shrid_metric = shrid_gdf.to_crs(METRIC_CRS)
    shrid_ids = shrid_metric["shrid2"].to_numpy()
    shrid_geoms = [_safe_geom(g) for g in shrid_metric.geometry.to_numpy()]
    shrid_areas = np.array([g.area if g is not None else 0.0 for g in shrid_geoms], dtype=np.float64)
    shrid_centroids = [g.centroid if g is not None else None for g in shrid_geoms]
    shrid_meta = [loc_lookup.get(sid, {"state_key": "", "district_norm": "", "subdist_norm": "", "names": []}) for sid in shrid_ids]
    valid_indices = [i for i, g in enumerate(shrid_geoms) if g is not None]
    tree_geoms = [shrid_geoms[i] for i in valid_indices]
    tree = STRtree(tree_geoms)
    print(f"[crosswalk] Indexed {len(valid_indices)} shrid polygons in {time.perf_counter() - t0:.1f}s")

    # Project all unmatched admin geometries in one vectorized PROJ pass
    raw_shapes = [gpkg_geometry_to_shape(row[6]) for row in unmatched_rows]
    admin_metric_series = gpd.GeoSeries(raw_shapes, crs="EPSG:4326").to_crs(METRIC_CRS)
    admin_metric_geoms = [_safe_geom(g) for g in admin_metric_series.to_numpy()]

    primary_records: list[tuple[Any, ...]] = []
    weight_records: list[tuple[Any, ...]] = []

    for row, geom in zip(unmatched_rows, admin_metric_geoms):
        fid, cs_admin_uid, state_name, district_name, tehsil_name, village_name, _ = row
        if geom is None or geom.area <= 0:
            primary_records.append(
                (int(fid), cs_admin_uid, None, 0, "unmatched_empty_geom", "NONE", 0.0, 0.0, None, 0.0, 0)
            )
            continue

        admin_area = float(geom.area)
        admin_centroid = geom.centroid
        admin_rep = geom.representative_point()
        st_key = canonical_state_key(state_name)
        dt_norm = _fold_indian_text(str(district_name or ""))
        th_norm = _fold_indian_text(str(tehsil_name or ""))
        has_real_name = not is_generic_toponym(village_name)

        # Query shrid polygons within 2 km first; expand to 5 km if needed
        cand_tree_idxs = tree.query(geom.buffer(2000.0))
        if len(cand_tree_idxs) == 0:
            cand_tree_idxs = tree.query(geom.buffer(5000.0))

        evaluated: list[dict[str, Any]] = []
        for t_idx in cand_tree_idxs:
            orig_i = valid_indices[int(t_idx)]
            s_geom = shrid_geoms[orig_i]
            s_area = float(shrid_areas[orig_i])
            meta = shrid_meta[orig_i]
            # Enforce same-state guard when both state names are known
            if st_key and meta["state_key"] and meta["state_key"] != st_key:
                continue
            inter_area = 0.0
            if geom.intersects(s_geom):
                try:
                    inter_area = float(geom.intersection(s_geom).area)
                except Exception:
                    inter_area = 0.0
            overlap_share = inter_area / admin_area if admin_area > 0 else 0.0
            union_area = admin_area + s_area - inter_area
            iou = inter_area / union_area if union_area > 0 else 0.0
            s_cent = shrid_centroids[orig_i]
            dist_km = float(admin_centroid.distance(s_cent)) / 1000.0 if s_cent is not None else 999.0
            covers_rep = bool(inter_area > 0 and s_geom.covers(admin_rep))
            name_sim = toponym_similarity(village_name, meta["names"]) if has_real_name else 0.0
            ext_share = min(1.0, inter_area / s_area) if s_area > 0 and inter_area > 0 else 1.0
            evaluated.append(
                {
                    "shrid2": str(shrid_ids[orig_i]),
                    "overlap_share": overlap_share,
                    "iou": iou,
                    "dist_km": dist_km,
                    "covers_rep": covers_rep,
                    "name_sim": name_sim,
                    "ext_share": ext_share,
                    "district_norm": meta["district_norm"],
                    "subdist_norm": meta["subdist_norm"],
                }
            )

        # Tier 2: Spatial + Name Joint Verification
        tier2_hits = [
            c
            for c in evaluated
            if has_real_name
            and c["name_sim"] >= 0.80
            and (c["overlap_share"] >= 0.35 or c["dist_km"] <= 2.0)
        ]
        if tier2_hits:
            tier2_hits.sort(
                key=lambda c: (c["name_sim"] * 0.65 + min(c["overlap_share"], 1.0) * 0.35, -c["dist_km"]),
                reverse=True,
            )
            best = tier2_hits[0]
            margin_ok = len(tier2_hits) == 1 or (
                (best["name_sim"] - tier2_hits[1]["name_sim"]) >= 0.03
                or (best["overlap_share"] - tier2_hits[1]["overlap_share"]) >= 0.15
                or best["overlap_share"] >= 0.50
            )
            if margin_ok:
                primary_records.append(
                    (
                        int(fid),
                        cs_admin_uid,
                        best["shrid2"],
                        2,
                        "spatial_plus_name",
                        "HIGH",
                        round(best["overlap_share"], 4),
                        round(best["iou"], 4),
                        round(best["dist_km"], 3),
                        round(best["name_sim"], 4),
                        1,
                    )
                )
                weight_records.append((int(fid), best["shrid2"], 1.0, round(best["ext_share"], 6)))
                continue

        # Tier 3A: Authoritative Single-Polygon Spatial Containment
        by_overlap = sorted(evaluated, key=lambda c: (c["overlap_share"], c["iou"]), reverse=True)
        if by_overlap:
            top = by_overlap[0]
            second_ov = by_overlap[1]["overlap_share"] if len(by_overlap) > 1 else 0.0
            if (
                top["overlap_share"] >= 0.60
                or (top["covers_rep"] and top["overlap_share"] >= 0.50)
            ) and (top["overlap_share"] - second_ov >= 0.25 or top["overlap_share"] >= 0.70):
                primary_records.append(
                    (
                        int(fid),
                        cs_admin_uid,
                        top["shrid2"],
                        3,
                        "spatial_containment",
                        "HIGH",
                        round(top["overlap_share"], 4),
                        round(top["iou"], 4),
                        round(top["dist_km"], 3),
                        round(top["name_sim"], 4),
                        1,
                    )
                )
                weight_records.append((int(fid), top["shrid2"], 1.0, round(top["ext_share"], 6)))
                continue

        # Tier 3B: Multi-SHRID Area-Weighted Composite
        pieces = [c for c in by_overlap if c["overlap_share"] >= 0.05]
        total_ov = sum(c["overlap_share"] for c in pieces)
        if pieces and total_ov >= 0.50:
            lead = pieces[0]
            primary_records.append(
                (
                    int(fid),
                    cs_admin_uid,
                    lead["shrid2"],
                    3,
                    "spatial_area_weighted",
                    "MEDIUM",
                    round(min(total_ov, 1.0), 4),
                    round(lead["iou"], 4),
                    round(lead["dist_km"], 3),
                    round(lead["name_sim"], 4),
                    len(pieces),
                )
            )
            for piece in pieces:
                norm_w = piece["overlap_share"] / total_ov
                weight_records.append(
                    (int(fid), piece["shrid2"], round(norm_w, 6), round(piece["ext_share"], 6))
                )
            continue

        # Tier 4: Constrained Name + Geographic Proximity Fallback (<= 5 km)
        if has_real_name:
            tier4_cands = []
            # Expand search to 5 km if initial query was narrower
            for t_idx in tree.query(geom.buffer(5000.0)):
                orig_i = valid_indices[int(t_idx)]
                meta = shrid_meta[orig_i]
                if st_key and meta["state_key"] and meta["state_key"] != st_key:
                    continue
                s_cent = shrid_centroids[orig_i]
                dist_km = float(admin_centroid.distance(s_cent)) / 1000.0 if s_cent is not None else 999.0
                if dist_km > 5.0:
                    continue
                # Require district or subdistrict compatibility when present
                dt_ok = (not dt_norm or not meta["district_norm"]) or (
                    fuzz.ratio(dt_norm, meta["district_norm"]) >= 75
                )
                th_ok = (not th_norm or not meta["subdist_norm"]) or (
                    fuzz.ratio(th_norm, meta["subdist_norm"]) >= 75
                )
                if not (dt_ok or th_ok):
                    continue
                ns = toponym_similarity(village_name, meta["names"])
                if ns >= 0.90:
                    tier4_cands.append((ns, -dist_km, str(shrid_ids[orig_i]), dist_km))
            if tier4_cands:
                tier4_cands.sort(reverse=True)
                best_ns, _, best_sid, best_dist = tier4_cands[0]
                unique_gap = len(tier4_cands) == 1 or (best_ns - tier4_cands[1][0]) >= 0.05
                if unique_gap:
                    primary_records.append(
                        (
                            int(fid),
                            cs_admin_uid,
                            best_sid,
                            4,
                            "name_plus_proximity",
                            "MEDIUM",
                            0.0,
                            0.0,
                            round(best_dist, 3),
                            round(best_ns, 4),
                            1,
                        )
                    )
                    weight_records.append((int(fid), best_sid, 1.0, 1.0))
                    continue

        # Residual single-overlap fallback (25-50% overlap, e.g. coastal/border sliver)
        if by_overlap and by_overlap[0]["overlap_share"] >= 0.25:
            top = by_overlap[0]
            primary_records.append(
                (
                    int(fid),
                    cs_admin_uid,
                    top["shrid2"],
                    3,
                    "spatial_partial_overlap",
                    "LOW",
                    round(top["overlap_share"], 4),
                    round(top["iou"], 4),
                    round(top["dist_km"], 3),
                    round(top["name_sim"], 4),
                    1,
                )
            )
            weight_records.append((int(fid), top["shrid2"], 1.0, round(top["ext_share"], 6)))
            continue

        primary_records.append(
            (int(fid), cs_admin_uid, None, 0, "unmatched", "NONE", 0.0, 0.0, None, 0.0, 0)
        )

    return primary_records, weight_records


def build_or_load_admin_shrid_crosswalk(
    *,
    admin_gpkg: str | Path = "data/base_resources/cs_admin_standard.gpkg",
    resources_dir: str | Path | None = None,
    force: bool = False,
) -> tuple[Path, dict[str, Any]]:
    """Build or reuse ``cs_admin_shrid_crosswalk.sqlite`` for the active admin GPKG."""

    admin_path = resolve_data_path(admin_gpkg)
    s_dir = resolve_data_path(resources_dir) if resources_dir else resolve_multilevel_resource("")
    crosswalk_path = s_dir / "cs_admin_shrid_crosswalk.sqlite"
    audit_path = s_dir / "cs_admin_shrid_crosswalk_audit.json"

    if not force and _crosswalk_is_fresh(crosswalk_path, admin_path):
        audit = json.loads(audit_path.read_text(encoding="utf-8")) if audit_path.is_file() else {}
        return crosswalk_path, audit

    t_start = time.perf_counter()
    keys_db = s_dir / "shrid_keys.sqlite"
    if not keys_db.is_file():
        keys_db = resolve_multilevel_resource("shrid_keys.sqlite")
    shrid_gpkg = _find_shrid_gpkg(s_dir)
    loc_lookup = _load_shrid_loc_lookup(keys_db)
    full_map, state_vid_unique, vid_unique = _load_pc11_maps(keys_db, loc_lookup)

    print(f"[crosswalk] Reading admin rows from {admin_path}...")
    with sqlite3.connect(f"file:{admin_path.as_posix()}?mode=ro", uri=True) as conn:
        rows = conn.execute(
            """
            SELECT fid, cs_admin_uid, state_name, district_name, TEHSIL, NAME,
                   pc11_state_id, pc11_district_id, pc11_subdistrict_id,
                   pc11_village_id, village_id, geom
            FROM cs_admin_standard
            """
        ).fetchall()

    primary_records: list[tuple[Any, ...]] = []
    weight_records: list[tuple[Any, ...]] = []
    unmatched_for_spatial: list[tuple[Any, ...]] = []
    state_by_fid: dict[int, str] = {}

    for rec in rows:
        (
            fid,
            cs_admin_uid,
            state_name,
            district_name,
            tehsil,
            name,
            st_id,
            dt_id,
            sd_id,
            pc11_vid,
            vid,
            geom_blob,
        ) = rec
        fid_i = int(fid)
        state_by_fid[fid_i] = str(state_name or "UNKNOWN")
        v_id = pc11_vid if pc11_vid is not None else vid
        matched = None
        if v_id is not None:
            v_int = int(v_id)
            if st_id is not None and dt_id is not None and sd_id is not None:
                matched = full_map.get((int(st_id), int(dt_id), int(sd_id), v_int))
            if matched is None and st_id is not None:
                matched = state_vid_unique.get((int(st_id), v_int))
            if matched is None:
                cand = vid_unique.get(v_int)
                if cand is not None:
                    st_key = canonical_state_key(state_name)
                    if not st_key or not cand[3] or cand[3] == st_key:
                        matched = (cand[0], cand[1], cand[2])

        if matched is not None:
            shrid2, pop_share, area_share = matched
            ext_w = pop_share if pop_share > 0 else area_share
            primary_records.append(
                (fid_i, cs_admin_uid, shrid2, 1, "exact_pc11_id", "HIGH", 1.0, 1.0, 0.0, 1.0, 1)
            )
            weight_records.append((fid_i, shrid2, 1.0, round(float(ext_w), 6)))
        else:
            unmatched_for_spatial.append(
                (fid_i, cs_admin_uid, state_name, district_name, tehsil, name, geom_blob)
            )

    print(
        f"[crosswalk] Tier 1 exact PC11 matched {len(primary_records):,} / {len(rows):,}. "
        f"Running spatial+string tiers on {len(unmatched_for_spatial):,} rows..."
    )
    sp_primary, sp_weights = _match_unmatched_spatial_string(
        unmatched_for_spatial, shrid_gpkg, loc_lookup
    )
    primary_records.extend(sp_primary)
    weight_records.extend(sp_weights)

    # Summarize audit metrics overall and by state
    tier_counts: dict[str, int] = {}
    conf_counts: dict[str, int] = {}
    by_state: dict[str, dict[str, int]] = {}
    for rec in primary_records:
        fid_i, _, shrid2, _, method, conf, *_ = rec
        tier_counts[method] = tier_counts.get(method, 0) + 1
        conf_counts[conf] = conf_counts.get(conf, 0) + 1
        st = state_by_fid.get(fid_i, "UNKNOWN")
        bucket = by_state.setdefault(st, {"total": 0, "matched": 0, "tier1": 0, "spatial_or_string": 0})
        bucket["total"] += 1
        if shrid2 is not None:
            bucket["matched"] += 1
            if method == "exact_pc11_id":
                bucket["tier1"] += 1
            else:
                bucket["spatial_or_string"] += 1

    total_rows = len(primary_records)
    matched_rows = sum(1 for r in primary_records if r[2] is not None)
    state_summary = {
        st: {
            **stats,
            "match_pct": round(100.0 * stats["matched"] / stats["total"], 2) if stats["total"] else 0.0,
        }
        for st, stats in sorted(by_state.items())
    }
    audit = {
        "version": CROSSWALK_VERSION,
        "built_at_utc": datetime.now(timezone.utc).replace(microsecond=0).isoformat(),
        "elapsed_seconds": round(time.perf_counter() - t_start, 2),
        "admin_signature": _file_sig(admin_path),
        "total_admin_rows": total_rows,
        "matched_admin_rows": matched_rows,
        "overall_match_pct": round(100.0 * matched_rows / total_rows, 3) if total_rows else 0.0,
        "method_counts": dict(sorted(tier_counts.items())),
        "confidence_counts": dict(sorted(conf_counts.items())),
        "by_state": state_summary,
    }

    with tempfile.TemporaryDirectory(prefix="admin_xwalk_") as tmpdir:
        tmp_db = Path(tmpdir) / "cs_admin_shrid_crosswalk.sqlite"
        conn = sqlite3.connect(tmp_db)
        try:
            conn.execute("PRAGMA journal_mode = DELETE")
            conn.execute("PRAGMA synchronous = OFF")
            conn.execute("PRAGMA temp_store = MEMORY")
            conn.execute(
                """
                CREATE TABLE crosswalk_metadata (
                    id INTEGER PRIMARY KEY,
                    version TEXT NOT NULL,
                    admin_size INTEGER NOT NULL,
                    admin_mtime_ns INTEGER NOT NULL,
                    audit_json TEXT NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE admin_shrid_primary (
                    fid INTEGER PRIMARY KEY,
                    cs_admin_uid TEXT,
                    primary_shrid2 TEXT,
                    match_tier INTEGER NOT NULL,
                    match_method TEXT NOT NULL,
                    match_confidence TEXT NOT NULL,
                    overlap_share REAL,
                    iou REAL,
                    centroid_dist_km REAL,
                    name_sim REAL,
                    shrid_count INTEGER NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE admin_shrid_weights (
                    fid INTEGER NOT NULL,
                    shrid2 TEXT NOT NULL,
                    intensive_weight REAL NOT NULL,
                    extensive_weight REAL NOT NULL
                )
                """
            )
            conn.executemany(
                """
                INSERT INTO admin_shrid_primary
                (fid, cs_admin_uid, primary_shrid2, match_tier, match_method,
                 match_confidence, overlap_share, iou, centroid_dist_km, name_sim, shrid_count)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                primary_records,
            )
            conn.executemany(
                """
                INSERT INTO admin_shrid_weights (fid, shrid2, intensive_weight, extensive_weight)
                VALUES (?, ?, ?, ?)
                """,
                weight_records,
            )
            sig = _file_sig(admin_path)
            conn.execute(
                """
                INSERT INTO crosswalk_metadata (id, version, admin_size, admin_mtime_ns, audit_json)
                VALUES (1, ?, ?, ?, ?)
                """,
                (CROSSWALK_VERSION, sig["size"], sig["mtime_ns"], json.dumps(audit)),
            )
            conn.execute("CREATE INDEX idx_primary_shrid2 ON admin_shrid_primary (primary_shrid2)")
            conn.execute("CREATE INDEX idx_weights_fid ON admin_shrid_weights (fid)")
            conn.execute("CREATE INDEX idx_weights_shrid2 ON admin_shrid_weights (shrid2)")
            conn.execute("PRAGMA optimize")
            conn.commit()
        finally:
            conn.close()
        if crosswalk_path.exists():
            crosswalk_path.unlink()
        shutil.move(str(tmp_db), str(crosswalk_path))

    audit_path.write_text(json.dumps(audit, indent=2) + "\n", encoding="utf-8")
    print(
        f"[crosswalk] Built {crosswalk_path} in {audit['elapsed_seconds']}s: "
        f"{matched_rows:,}/{total_rows:,} ({audit['overall_match_pct']}%)"
    )
    return crosswalk_path, audit


def fetch_admin_shrid_matches(
    fids: Iterable[int],
    *,
    crosswalk_path: str | Path | None = None,
    min_confidence: str = "LOW",
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Fetch primary crosswalk metadata and (fid, shrid2) weights for requested fids."""

    clean_fids = sorted({int(f) for f in fids if f is not None and f == f})
    if not clean_fids:
        empty_p = pd.DataFrame(
            columns=["fid", "primary_shrid2", "match_tier", "match_method", "match_confidence", "overlap_share", "name_sim", "shrid_count"]
        )
        empty_w = pd.DataFrame(columns=["fid", "shrid2", "intensive_weight", "extensive_weight"])
        return empty_p, empty_w

    db_path = (
        resolve_data_path(crosswalk_path)
        if crosswalk_path
        else resolve_multilevel_resource("cs_admin_shrid_crosswalk.sqlite")
    )
    min_rank = CONFIDENCE_RANK.get(str(min_confidence or "LOW").upper(), 1)
    allowed_confs = [k for k, v in CONFIDENCE_RANK.items() if v >= min_rank]

    with sqlite3.connect(f"file:{db_path.as_posix()}?mode=ro", uri=True) as conn:
        conn.execute("PRAGMA temp_store = MEMORY")
        placeholders = ", ".join(["?"] * len(allowed_confs))
        if len(clean_fids) > 200_000:
            primary_df = pd.read_sql_query(
                """
                SELECT fid, primary_shrid2, match_tier, match_method,
                       match_confidence, overlap_share, name_sim, shrid_count
                FROM admin_shrid_primary
                """,
                conn,
            )
            weights_df = pd.read_sql_query(
                f"""
                SELECT w.fid, w.shrid2, w.intensive_weight, w.extensive_weight
                FROM admin_shrid_weights w
                JOIN admin_shrid_primary p ON w.fid = p.fid
                WHERE p.match_confidence IN ({placeholders})
                """,
                conn,
                params=tuple(allowed_confs),
            )
            fid_set = set(clean_fids)
            primary_df = primary_df[primary_df["fid"].isin(fid_set)]
            weights_df = weights_df[weights_df["fid"].isin(fid_set)]
            return primary_df, weights_df

        conn.execute("CREATE TEMP TABLE req_fids (fid INTEGER PRIMARY KEY)")
        conn.executemany("INSERT OR IGNORE INTO req_fids (fid) VALUES (?)", [(f,) for f in clean_fids])

        primary_df = pd.read_sql_query(
            """
            SELECT p.fid, p.primary_shrid2, p.match_tier, p.match_method,
                   p.match_confidence, p.overlap_share, p.name_sim, p.shrid_count
            FROM req_fids r
            CROSS JOIN admin_shrid_primary p ON p.fid = r.fid
            """,
            conn,
        )
        weights_df = pd.read_sql_query(
            f"""
            SELECT w.fid, w.shrid2, w.intensive_weight, w.extensive_weight
            FROM req_fids r
            CROSS JOIN admin_shrid_primary p ON p.fid = r.fid
            CROSS JOIN admin_shrid_weights w ON w.fid = r.fid
            WHERE p.match_confidence IN ({placeholders})
            """,
            conn,
            params=tuple(allowed_confs),
        )
    return primary_df, weights_df
