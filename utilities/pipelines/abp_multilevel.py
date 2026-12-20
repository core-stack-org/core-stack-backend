"""Shared multilevel runner for Aspirational Blocks Programme (ABP) pipelines.

Reuses CoRE Stack's multilevel scope resolution, zoom rules, fuzzy/location-code
lookups, GeoPackage/GeoServer publication, caching, and ASD-STE100 README/metadata
generation while adding exact LGD block-village and pan-India district join logic:

- ``entity_level="abp_block"``: joins sparse Aspirational Blocks (513 blocks;
  496 matched to CoRE Stack's 26 states) via exact LGD village links without
  contaminating non-aspirational sibling blocks in multi-block revenue tehsils.
  Emits explicit ``abp_status`` (``ASPIRATIONAL_BLOCK``,
  ``PARTIAL_ASPIRATIONAL_COVERAGE``, ``NOT_ASPIRATIONAL_BLOCK``),
  ``abp_matched_blocks``, and ``abp_aspirational_village_share_pct``.
- ``entity_level="abp_district"``: joins pan-India NITI Aayog District Profiles
  (765 districts; 660/660 matched across CoRE Stack's 26 states) at every
  resolution from village/GP/MWS up to state and country.
"""

from __future__ import annotations

import argparse
import json
import sqlite3
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

import geopandas as gpd
import numpy as np
import pandas as pd

from .admin import (
    ADMIN_TABLE,
    admin_output_frame,
    normalize_key,
)
from .data_paths import resolve_data_path
from .gpkg import quote_identifier, read_table
from .multilevel import (
    MultilevelScope,
    MultilevelSelection,
    select_multilevel_scope,
)
from .outputs import OutputBundle, dataframe_eda, input_signatures, stable_hash, utc_now_text
from .publish import publish_gpkg_layer
from .schema import OutputOptions, PublishOptions, ValidationIssue, coerce_bool, load_config, status_column_config
from .tabular_runner import (
    SHARED_COLUMN_METADATA,
    _resolve_output_identity,
    multilevel_api_request_payload,
)
from .unicode import normalize_unicode_frame

ABP_STATUS_ASPIRATIONAL = "ASPIRATIONAL_BLOCK"
ABP_STATUS_PARTIAL = "PARTIAL_ASPIRATIONAL_COVERAGE"
ABP_STATUS_NOT_ASPIRATIONAL = "NOT_ASPIRATIONAL_BLOCK"
ABP_STATUS_MATCHED = "matched"
ABP_STATUS_NO_DATA = "NO_DATA"

ABP_SHARED_COLUMN_METADATA: dict[str, tuple[str, str]] = {
    **SHARED_COLUMN_METADATA,
    "abp_matched_blocks": (
        "Count of distinct NITI Aayog Aspirational Blocks intersecting this geographic unit.",
        "count",
    ),
    "abp_aspirational_village_share_pct": (
        "Percentage of admin village rows inside this unit belonging to an Aspirational Block.",
        "percent",
    ),
    "abp_primary_block_lgd": (
        "Primary LGD Development Block code linked to this geographic unit.",
        "NA",
    ),
    "abp_primary_block_name": (
        "Primary Aspirational Block name linked to this geographic unit.",
        "NA",
    ),
    "abp_primary_district_lgd": (
        "Primary LGD District code linked to this geographic unit.",
        "NA",
    ),
    "abp_primary_district_name": (
        "Primary NITI Aayog ABP District name linked to this geographic unit.",
        "NA",
    ),
}


@dataclass(frozen=True)
class AbpPipelineSpec:
    """Declarative specification for one ABP multilevel pipeline."""

    name: str
    algorithm: str
    algorithm_version: str
    config_path: Path
    default_dataset_sqlite: str
    default_workspace: str
    entity_level: str  # "abp_block" or "abp_district"
    aggregation_rules_fn: Callable[[Sequence[str]], dict[str, str]]
    derive_and_filter_fn: Callable[
        [pd.DataFrame, Mapping[str, Any]],
        tuple[pd.DataFrame, list[str], list[ValidationIssue]],
    ]
    column_meta_fn: Callable[[str], tuple[str | None, str | None]]
    category_cluster_bases: tuple[tuple[str, str, str], ...] = ()  # (val_col, cluster_col, cutpoint_key)


def _sqlite_columns(sqlite_path: Path, table_name: str) -> list[str]:
    with sqlite3.connect(f"file:{sqlite_path.as_posix()}?mode=ro", uri=True) as conn:
        return [r[1] for r in conn.execute(f"PRAGMA table_info({quote_identifier(table_name)})").fetchall()]


def _load_cluster_cutpoints(sqlite_path: Path) -> dict[str, dict[str, Any]]:
    try:
        with sqlite3.connect(f"file:{sqlite_path.as_posix()}?mode=ro", uri=True) as conn:
            row = conn.execute(
                "SELECT value_json FROM cluster_metadata WHERE key = 'cutpoints'"
            ).fetchone()
        return json.loads(row[0]) if row else {}
    except Exception:
        return {}


def classify_with_cutpoints(value: float, cutpoints: Sequence[float], n_clusters: int = 3) -> str | None:
    if value is None or not np.isfinite(value):
        return None
    if not cutpoints or n_clusters <= 1:
        return "LOW" if value < 0.34 else ("MEDIUM" if value < 0.67 else "HIGH")
    if n_clusters == 2 or len(cutpoints) == 1:
        return "LOW" if value < float(cutpoints[0]) else "HIGH"
    if value < float(cutpoints[0]):
        return "LOW"
    if value < float(cutpoints[1]):
        return "MEDIUM"
    return "HIGH"


def _aggregate_group_values(
    grp: pd.DataFrame,
    metric_cols: Sequence[str],
    aggregation_rules: Mapping[str, str],
    *,
    single_entity_preserve: bool,
) -> dict[str, Any]:
    rec: dict[str, Any] = {}
    if single_entity_preserve and len(grp) == 1:
        row = grp.iloc[0]
        for col in metric_cols:
            val = row.get(col)
            rec[col] = None if pd.isna(val) else val
        return rec

    w_int = grp["_w_int"].to_numpy(dtype=np.float64)
    w_ext = grp["_w_ext"].to_numpy(dtype=np.float64)

    for col in metric_cols:
        rule = aggregation_rules[col]
        if rule in {"mode", "first"}:
            ser = grp[col].dropna()
            if ser.empty:
                rec[col] = None
            elif rule == "first":
                rec[col] = ser.iloc[0]
            else:
                # Weighted dominant string label
                tmp = grp[[col, "_w_int"]].dropna(subset=[col])
                rec[col] = tmp.groupby(col)["_w_int"].sum().idxmax() if not tmp.empty else None
            continue

        vals = pd.to_numeric(grp[col], errors="coerce").to_numpy(dtype=np.float64)
        valid = np.isfinite(vals)
        if not valid.any():
            rec[col] = np.nan
            continue
        v_ok = vals[valid]
        if rule == "weighted_mean":
            w_ok = w_int[valid]
            w_sum = float(w_ok.sum())
            rec[col] = float(np.dot(v_ok, w_ok) / w_sum) if w_sum > 0 else float(v_ok.mean())
        elif rule == "sum":
            rec[col] = float(np.dot(v_ok, w_ext[valid]))
        elif rule == "min":
            rec[col] = float(v_ok.min())
        elif rule == "max":
            rec[col] = float(v_ok.max())
        else:
            rec[col] = float(v_ok.mean())
    return rec


def aggregate_abp_to_units(
    selection: MultilevelSelection,
    *,
    spec: AbpPipelineSpec,
    dataset_sqlite: Path,
    crosswalk_sqlite: Path,
    admin_gpkg: Path,
    aggregation_rules: Mapping[str, str],
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Join ABP block or district SQLite table to resolved CoRE Stack geographic units."""

    if spec.entity_level == "abp_block":
        return _aggregate_abp_blocks(
            selection,
            spec=spec,
            dataset_sqlite=dataset_sqlite,
            crosswalk_sqlite=crosswalk_sqlite,
            aggregation_rules=aggregation_rules,
        )
    if spec.entity_level == "abp_district":
        return _aggregate_abp_districts(
            selection,
            spec=spec,
            dataset_sqlite=dataset_sqlite,
            crosswalk_sqlite=crosswalk_sqlite,
            admin_gpkg=admin_gpkg,
            aggregation_rules=aggregation_rules,
        )
    raise ValueError(f"Unsupported ABP entity_level: {spec.entity_level!r}")


def _aggregate_abp_blocks(
    selection: MultilevelSelection,
    *,
    spec: AbpPipelineSpec,
    dataset_sqlite: Path,
    crosswalk_sqlite: Path,
    aggregation_rules: Mapping[str, str],
) -> tuple[pd.DataFrame, dict[str, Any]]:
    units = selection.units_gdf
    target = selection.target_granularity
    metric_cols = [c for c in aggregation_rules if c != "block_lgd_code"]

    with sqlite3.connect(f"file:{crosswalk_sqlite.as_posix()}?mode=ro", uri=True) as xconn:
        cat_df = pd.read_sql_query(
            "SELECT block_lgd_code, block_name, matched_fids, match_tier, match_method, match_confidence FROM abp_block_catalog",
            xconn,
        )
        has_dist_links = bool(
            xconn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='abp_cs_district_block_links'"
            ).fetchone()
        )
        if target in {"state", "district"} and has_dist_links:
            links_df = pd.read_sql_query("SELECT * FROM abp_cs_district_block_links", xconn)
            use_fast_rollup = True
        else:
            use_fast_rollup = False
            fids = selection.unit_fid_weights["fid"].unique().tolist() if not selection.unit_fid_weights.empty else []
            if fids:
                xconn.execute("PRAGMA temp_store = MEMORY")
                xconn.execute("CREATE TEMP TABLE req_fids (fid INTEGER PRIMARY KEY)")
                xconn.executemany("INSERT OR IGNORE INTO req_fids VALUES (?)", [(int(f),) for f in fids])
                fid_map = pd.read_sql_query(
                    """
                    SELECT m.fid, m.block_lgd_code, m.match_tier, m.match_method, m.match_confidence
                    FROM req_fids r
                    JOIN admin_fid_block_crosswalk m ON m.fid = r.fid
                    """,
                    xconn,
                )
            else:
                fid_map = pd.DataFrame(columns=["fid", "block_lgd_code", "match_tier", "match_method", "match_confidence"])

    cat_tot_fids = dict(zip(cat_df["block_lgd_code"], cat_df["matched_fids"].clip(lower=1)))
    cat_names = dict(zip(cat_df["block_lgd_code"], cat_df["block_name"]))
    cat_meta = cat_df.set_index("block_lgd_code")[["match_method", "match_confidence"]].to_dict(orient="index")

    unit_totals: dict[str, int] = {}
    unit_matched_v: dict[str, int] = {}
    if use_fast_rollup:
        # Fast rollup for state/district using exact pre-indexed cs_admin (state_key, district_key) -> block links
        if target == "state":
            unit_totals = {str(r["unit_id"]): int(r.get("village_row_count") or 0) for _, r in units.iterrows()}
            valid_states = set(units["state_key"].astype(str))
            sub = links_df[links_df["state_key"].isin(valid_states)].copy()
            sub["unit_id"] = sub["state_key"]
        else:
            unit_totals = {str(r["unit_id"]): int(r.get("village_row_count") or 0) for _, r in units.iterrows()}
            valid_uids = set(units["unit_id"].astype(str))
            sub = links_df.copy()
            sub["unit_id"] = sub["state_key"] + "|" + sub["district_key"]
            sub = sub[sub["unit_id"].isin(valid_uids)]
        if not sub.empty:
            unit_blocks = (
                sub.groupby(["unit_id", "block_lgd_code"], as_index=False)
                .agg(matched_fids=("matched_fids", "sum"))
            )
            unit_blocks["_w_int"] = unit_blocks["matched_fids"].astype(float)
            unit_blocks["_w_ext"] = [
                min(1.0, float(mf) / float(cat_tot_fids.get(int(b), max(mf, 1))))
                for mf, b in zip(unit_blocks["matched_fids"], unit_blocks["block_lgd_code"])
            ]
            unit_matched_v = unit_blocks.groupby("unit_id")["matched_fids"].sum().to_dict()
        else:
            unit_blocks = pd.DataFrame(columns=["unit_id", "block_lgd_code", "matched_fids", "_w_int", "_w_ext"])
    else:
        # Exact village-fid path (village, gp, mws, tehsil, bbox, lat/lon, or split-district fallback)
        uw = selection.unit_fid_weights.copy()
        uw["unit_id"] = uw["unit_id"].astype(str)
        unit_totals = uw.groupby("unit_id")["fid"].nunique().to_dict()
        joined = uw.merge(fid_map, on="fid", how="inner")
        if not joined.empty:
            unit_blocks = (
                joined.groupby(["unit_id", "block_lgd_code"], as_index=False)
                .agg(
                    matched_fids=("fid", "nunique"),
                    _w_int=("unit_area_weight", "sum"),
                )
            )
            unit_blocks["_w_ext"] = [
                min(1.0, float(w) / float(cat_tot_fids.get(int(b), max(w, 1))))
                for w, b in zip(unit_blocks["_w_int"], unit_blocks["block_lgd_code"])
            ]
            unit_matched_v = joined.groupby("unit_id")["fid"].nunique().to_dict()
        else:
            unit_blocks = pd.DataFrame(columns=["unit_id", "block_lgd_code", "matched_fids", "_w_int", "_w_ext"])

    # Fetch needed block rows from dataset SQLite
    needed_blks = sorted({int(b) for b in unit_blocks["block_lgd_code"].dropna().tolist()}) if not unit_blocks.empty else []
    avail_cols = _sqlite_columns(dataset_sqlite, "block_wide")
    fetch_cols = ["block_lgd_code", *[c for c in metric_cols if c in avail_cols]]
    if needed_blks:
        with sqlite3.connect(f"file:{dataset_sqlite.as_posix()}?mode=ro", uri=True) as dconn:
            ph = ", ".join(["?"] * len(needed_blks))
            sel_sql = ", ".join(quote_identifier(c) for c in fetch_cols)
            blk_wide = pd.read_sql_query(
                f'SELECT {sel_sql} FROM "block_wide" WHERE "block_lgd_code" IN ({ph})',
                dconn,
                params=tuple(needed_blks),
            )
        merged = unit_blocks.merge(blk_wide, on="block_lgd_code", how="inner")
    else:
        merged = pd.DataFrame(columns=["unit_id", "block_lgd_code", "_w_int", "_w_ext", *fetch_cols])

    cutpoints = _load_cluster_cutpoints(dataset_sqlite)
    present_metrics = [c for c in metric_cols if c in merged.columns]

    agg_records: dict[str, dict[str, Any]] = {}
    unit_blk_counts: dict[str, int] = {}
    unit_primary_blk: dict[str, int] = {}
    if not merged.empty:
        for uid, grp in merged.groupby("unit_id", sort=False):
            uid_s = str(uid)
            n_blks = int(grp["block_lgd_code"].nunique())
            unit_blk_counts[uid_s] = n_blks
            top_row = grp.sort_values("_w_int", ascending=False).iloc[0]
            unit_primary_blk[uid_s] = int(top_row["block_lgd_code"])
            rec = _aggregate_group_values(
                grp,
                present_metrics,
                aggregation_rules,
                single_entity_preserve=(n_blks == 1),
            )
            rec["unit_id"] = uid_s
            # Re-classify category clusters from aggregated indices when >1 block rolled up!
            if n_blks > 1 and spec.category_cluster_bases:
                for val_col, cl_col, cp_key in spec.category_cluster_bases:
                    if val_col in rec and cp_key in cutpoints:
                        cp = cutpoints[cp_key]
                        rec[cl_col] = classify_with_cutpoints(
                            rec[val_col], cp.get("cutpoints", []), int(cp.get("n_clusters", 3))
                        )
            agg_records[uid_s] = rec

    diag_rows: list[dict[str, Any]] = []
    method_counts: dict[str, int] = {}
    conf_counts: dict[str, int] = {}
    for raw_uid in units["unit_id"].tolist():
        uid_s = str(raw_uid)
        tot_v = int(unit_totals.get(uid_s, 0))
        mat_v = int(unit_matched_v.get(uid_s, 0))
        n_blks = int(unit_blk_counts.get(uid_s, 0))
        p_blk = unit_primary_blk.get(uid_s)
        share_pct = round(min(100.0, 100.0 * mat_v / tot_v), 2) if tot_v > 0 else (100.0 if n_blks > 0 else 0.0)
        has_data = n_blks > 0
        if not has_data:
            abp_st = ABP_STATUS_NOT_ASPIRATIONAL
            method, conf = "not_aspirational_block", "NONE"
        else:
            abp_st = ABP_STATUS_ASPIRATIONAL if (share_pct >= 95.0 or target == "village") else ABP_STATUS_PARTIAL
            cm = cat_meta.get(p_blk, {}) if p_blk is not None else {}
            base_m = str(cm.get("match_method") or "lgd_block_village_exact")
            method = base_m if n_blks == 1 else f"aggregated:{base_m}"
            conf = str(cm.get("match_confidence") or "HIGH")
        method_counts[method] = method_counts.get(method, 0) + 1
        conf_counts[conf] = conf_counts.get(conf, 0) + 1
        diag_rows.append(
            {
                "unit_id": raw_uid,
                "abp_primary_block_lgd": str(p_blk) if p_blk is not None else None,
                "abp_primary_block_name": cat_names.get(p_blk) if p_blk is not None else None,
                "abp_matched_blocks": n_blks,
                "abp_aspirational_village_share_pct": share_pct,
                "match_method": method,
                "match_confidence": conf,
                "matched_villages": mat_v,
                "total_villages": tot_v,
                "has_data": has_data,
                "_abp_row_status": abp_st,
            }
        )

    diag_df = pd.DataFrame(diag_rows)
    if agg_records:
        agg_df = pd.DataFrame(list(agg_records.values()))
        diag_df["_uid_s"] = diag_df["unit_id"].astype(str)
        agg_df["_uid_s"] = agg_df["unit_id"].astype(str)
        combined = diag_df.merge(agg_df.drop(columns=["unit_id"]), on="_uid_s", how="left").drop(columns=["_uid_s"])
    else:
        empty_metrics = pd.DataFrame(
            {col: [None if aggregation_rules[col] in {"mode", "first"} else np.nan] * len(diag_df) for col in metric_cols},
            index=diag_df.index,
        )
        combined = pd.concat([diag_df, empty_metrics], axis=1)

    match_summary = {
        "target_granularity": target,
        "entity_level": spec.entity_level,
        "output_units": int(len(units)),
        "matched_units": int(combined["has_data"].sum()) if not combined.empty else 0,
        "distinct_aspirational_blocks": int(len(needed_blks)),
        "underlying_admin_rows": int(selection.admin_rows_count),
        "underlying_matched_admin_rows": int(sum(unit_matched_v.values())),
        "method_counts": method_counts,
        "confidence_counts": conf_counts,
    }
    return combined, match_summary


def _aggregate_abp_districts(
    selection: MultilevelSelection,
    *,
    spec: AbpPipelineSpec,
    dataset_sqlite: Path,
    crosswalk_sqlite: Path,
    admin_gpkg: Path,
    aggregation_rules: Mapping[str, str],
) -> tuple[pd.DataFrame, dict[str, Any]]:
    units = selection.units_gdf
    target = selection.target_granularity
    metric_cols = [c for c in aggregation_rules if c != "district_lgd_code"]

    with sqlite3.connect(f"file:{crosswalk_sqlite.as_posix()}?mode=ro", uri=True) as xconn:
        dx_df = pd.read_sql_query("SELECT * FROM admin_district_crosswalk", xconn)

    # Map each unit_id to contributing (district_lgd_code, weight)
    if target == "state":
        valid_states = set(units["state_key"].astype(str))
        sub = dx_df[dx_df["state_key"].isin(valid_states)].copy()
        sub["unit_id"] = sub["state_key"]
        sub["_w_int"] = 1.0
        sub["_w_ext"] = 1.0
        unit_dists = sub[["unit_id", "district_lgd_code", "abp_district_name", "match_method", "match_confidence", "_w_int", "_w_ext"]]
    elif target in {"district", "tehsil", "village", "gp"} and "state_name" in units.columns and "district_name" in units.columns:
        u_keys = pd.DataFrame(
            {
                "unit_id": units["unit_id"].astype(str),
                "state_key": units["state_key"].astype(str) if "state_key" in units.columns else units["state_name"].fillna("").map(normalize_key),
                "district_key": units["district_key"].astype(str) if "district_key" in units.columns else units["district_name"].fillna("").map(normalize_key),
            }
        )
        sub = u_keys.merge(dx_df, on=["state_key", "district_key"], how="inner")
        sub["_w_int"] = 1.0
        sub["_w_ext"] = 1.0
        unit_dists = sub[["unit_id", "district_lgd_code", "abp_district_name", "match_method", "match_confidence", "_w_int", "_w_ext"]]
    else:
        # MWS or generic spatial scope: resolve contributing fids -> (state_key, district_key) -> district_lgd_code
        uw = selection.unit_fid_weights.copy()
        uw["unit_id"] = uw["unit_id"].astype(str)
        fids = sorted({int(f) for f in uw["fid"].dropna().tolist()})
        if fids:
            ph = ", ".join(["?"] * len(fids))
            admin_sd = read_table(
                admin_gpkg,
                ADMIN_TABLE,
                columns=["fid", "state_name", "district_name"],
                where=f"fid IN ({ph})",
                params=tuple(fids),
            )
            admin_sd["state_key"] = admin_sd["state_name"].fillna("").map(normalize_key)
            admin_sd["district_key"] = admin_sd["district_name"].fillna("").map(normalize_key)
            joined = uw.merge(admin_sd[["fid", "state_key", "district_key"]], on="fid", how="inner").merge(
                dx_df, on=["state_key", "district_key"], how="inner"
            )
            unit_dists = (
                joined.groupby(["unit_id", "district_lgd_code", "abp_district_name", "match_method", "match_confidence"], as_index=False)
                .agg(_w_int=("unit_area_weight", "sum"))
            )
            unit_dists["_w_ext"] = 1.0
        else:
            unit_dists = pd.DataFrame(columns=["unit_id", "district_lgd_code", "abp_district_name", "match_method", "match_confidence", "_w_int", "_w_ext"])

    needed_dists = sorted({int(d) for d in unit_dists["district_lgd_code"].dropna().tolist()}) if not unit_dists.empty else []
    avail_cols = _sqlite_columns(dataset_sqlite, "district_wide")
    fetch_cols = ["district_lgd_code", *[c for c in metric_cols if c in avail_cols]]
    if needed_dists:
        with sqlite3.connect(f"file:{dataset_sqlite.as_posix()}?mode=ro", uri=True) as dconn:
            ph = ", ".join(["?"] * len(needed_dists))
            sel_sql = ", ".join(quote_identifier(c) for c in fetch_cols)
            dist_wide = pd.read_sql_query(
                f'SELECT {sel_sql} FROM "district_wide" WHERE "district_lgd_code" IN ({ph})',
                dconn,
                params=tuple(needed_dists),
            )
        merged = unit_dists.merge(dist_wide, on="district_lgd_code", how="inner")
    else:
        merged = pd.DataFrame(columns=["unit_id", "district_lgd_code", "_w_int", "_w_ext", *fetch_cols])

    cutpoints = _load_cluster_cutpoints(dataset_sqlite)
    present_metrics = [c for c in metric_cols if c in merged.columns]

    agg_records: dict[str, dict[str, Any]] = {}
    unit_meta: dict[str, dict[str, Any]] = {}
    if not merged.empty:
        for uid, grp in merged.groupby("unit_id", sort=False):
            uid_s = str(uid)
            n_d = int(grp["district_lgd_code"].nunique())
            top = grp.sort_values("_w_int", ascending=False).iloc[0]
            unit_meta[uid_s] = {
                "n_d": n_d,
                "lgd": int(top["district_lgd_code"]),
                "name": str(top["abp_district_name"]),
                "method": str(top["match_method"]) if n_d == 1 else f"aggregated:{top['match_method']}",
                "conf": str(top["match_confidence"]),
            }
            rec = _aggregate_group_values(
                grp,
                present_metrics,
                aggregation_rules,
                single_entity_preserve=(n_d == 1),
            )
            rec["unit_id"] = uid_s
            if n_d > 1 and spec.category_cluster_bases:
                for val_col, cl_col, cp_key in spec.category_cluster_bases:
                    if val_col in rec and cp_key in cutpoints:
                        cp = cutpoints[cp_key]
                        rec[cl_col] = classify_with_cutpoints(
                            rec[val_col], cp.get("cutpoints", []), int(cp.get("n_clusters", 3))
                        )
            agg_records[uid_s] = rec

    diag_rows: list[dict[str, Any]] = []
    method_counts: dict[str, int] = {}
    conf_counts: dict[str, int] = {}
    for raw_uid in units["unit_id"].tolist():
        uid_s = str(raw_uid)
        um = unit_meta.get(uid_s)
        has_data = um is not None
        method = um["method"] if um else "unmatched"
        conf = um["conf"] if um else "NONE"
        method_counts[method] = method_counts.get(method, 0) + 1
        conf_counts[conf] = conf_counts.get(conf, 0) + 1
        diag_rows.append(
            {
                "unit_id": raw_uid,
                "abp_primary_district_lgd": str(um["lgd"]) if um else None,
                "abp_primary_district_name": um["name"] if um else None,
                "match_method": method,
                "match_confidence": conf,
                "has_data": has_data,
                "_abp_row_status": ABP_STATUS_MATCHED if has_data else ABP_STATUS_NO_DATA,
            }
        )

    diag_df = pd.DataFrame(diag_rows)
    if agg_records:
        agg_df = pd.DataFrame(list(agg_records.values()))
        diag_df["_uid_s"] = diag_df["unit_id"].astype(str)
        agg_df["_uid_s"] = agg_df["unit_id"].astype(str)
        combined = diag_df.merge(agg_df.drop(columns=["unit_id"]), on="_uid_s", how="left").drop(columns=["_uid_s"])
    else:
        empty_metrics = pd.DataFrame(
            {col: [None if aggregation_rules[col] in {"mode", "first"} else np.nan] * len(diag_df) for col in metric_cols},
            index=diag_df.index,
        )
        combined = pd.concat([diag_df, empty_metrics], axis=1)

    match_summary = {
        "target_granularity": target,
        "entity_level": spec.entity_level,
        "output_units": int(len(units)),
        "matched_units": int(combined["has_data"].sum()) if not combined.empty else 0,
        "distinct_districts": int(len(needed_dists)),
        "underlying_admin_rows": int(selection.admin_rows_count),
        "underlying_matched_admin_rows": int(selection.admin_rows_count) if needed_dists else 0,
        "method_counts": method_counts,
        "confidence_counts": conf_counts,
    }
    return combined, match_summary


def _abp_column_entries(
    frame: pd.DataFrame,
    spec: AbpPipelineSpec,
    status_col: str | None,
) -> list[dict[str, Any]]:
    from .outputs import friendly_datatype

    entries = []
    for pos, col in enumerate(frame.columns):
        name = str(col)
        if name in ABP_SHARED_COLUMN_METADATA:
            desc, unit = ABP_SHARED_COLUMN_METADATA[name]
        elif status_col and name == status_col:
            desc = (
                "ABP coverage status: ASPIRATIONAL_BLOCK, PARTIAL_ASPIRATIONAL_COVERAGE, or NOT_ASPIRATIONAL_BLOCK "
                "(or matched / NO_DATA for pan-India district profiles)."
            )
            unit = "NA"
        else:
            desc, unit = spec.column_meta_fn(name)
        entries.append(
            {
                "column": name,
                "datatype": friendly_datatype(frame.iloc[:, pos]),
                "unit": unit or "NA",
                "description": desc or f"{spec.name} attribute column.",
            }
        )
    return entries


def run_abp_pipeline(
    spec: AbpPipelineSpec,
    payload: Mapping[str, Any],
) -> dict[str, Any]:
    """Execute one ABP multilevel pipeline and write its standard CoRE Stack output bundle."""

    started = time.perf_counter()
    timings: dict[str, float] = {}
    config = load_config(spec.config_path)
    output_cfg = config["output"]
    sources_cfg = config.get("sources") or {}

    scope = MultilevelScope.from_mapping(payload)
    options = dict(payload.get("options") or {})
    options.setdefault("detail_level", "full")
    options.setdefault("include_match_diagnostics", True)

    outputs_cfg = dict(config.get("default_outputs") or {})
    if isinstance(payload.get("outputs"), Mapping):
        outputs_cfg.update(payload["outputs"])
    outputs = OutputOptions.from_mapping(outputs_cfg)
    publish = PublishOptions.from_mapping(payload.get("publish"))

    admin_gpkg = resolve_data_path(sources_cfg.get("admin_gpkg") or "data/base_resources/cs_admin_standard.gpkg")
    dataset_sqlite = resolve_data_path(sources_cfg.get("dataset_sqlite") or spec.default_dataset_sqlite)
    crosswalk_sqlite = resolve_data_path(
        sources_cfg.get("crosswalk_sqlite") or "data/base_resources/abp/cs_admin_abp_crosswalk.sqlite"
    )

    t0 = time.perf_counter()
    include_geometry = outputs.gpkg or publish.sync_to_geoserver
    selection = select_multilevel_scope(scope, admin_gpkg=admin_gpkg, include_geometry=include_geometry)
    timings["select_scope_seconds"] = round(time.perf_counter() - t0, 3)

    output_parts, result_name, registration_scope = _resolve_output_identity(
        output_cfg["layer_prefix"],
        scope,
        selection.target_granularity,
        selection.resolved_scope_info,
    )
    out_root = resolve_data_path(output_cfg["root"]).joinpath(*output_parts)
    bundle = OutputBundle(out_root, result_name, directory_name=output_cfg["directory_name"])

    cache_key = stable_hash(
        {
            "algorithm": spec.algorithm,
            "version": spec.algorithm_version,
            "scope": asdict(scope),
            "granularity": selection.target_granularity,
            "options": options,
            "outputs": asdict(outputs),
            "publish": {k: v for k, v in asdict(publish).items() if k != "use_pregenerated"},
        }
    )
    signatures = input_signatures(
        {
            "pipeline_config": spec.config_path,
            "admin_gpkg": admin_gpkg,
            "dataset_sqlite": dataset_sqlite,
            "crosswalk_sqlite": crosswalk_sqlite,
        }
    )
    required_paths = tuple(
        k
        for k, flag in (
            ("links_path", True),
            ("run_metadata_path", outputs.metadata),
            ("gpkg_path", outputs.gpkg or (publish.sync_to_geoserver and outputs.geoserver)),
            ("readme_path", outputs.readme),
        )
        if flag
    )
    if publish.use_pregenerated:
        cached = bundle.cached_result(
            cache_key=cache_key, signatures=signatures, required_result_paths=required_paths
        )
        if cached:
            cached["cache_hit"] = True
            return cached

    t0 = time.perf_counter()
    table_name = "block_wide" if spec.entity_level == "abp_block" else "district_wide"
    available_cols = _sqlite_columns(dataset_sqlite, table_name)
    agg_rules = spec.aggregation_rules_fn(available_cols)
    agg_frame, match_summary = aggregate_abp_to_units(
        selection,
        spec=spec,
        dataset_sqlite=dataset_sqlite,
        crosswalk_sqlite=crosswalk_sqlite,
        admin_gpkg=admin_gpkg,
        aggregation_rules=agg_rules,
    )
    timings["aggregate_seconds"] = round(time.perf_counter() - t0, 3)

    t0 = time.perf_counter()
    units = selection.units_gdf.copy()
    joined = units.merge(agg_frame, on="unit_id", how="left")
    if coerce_bool(options.get("only_aspirational"), False) and "has_data" in joined.columns:
        joined = joined[joined["has_data"].fillna(False).astype(bool)].copy()

    enriched, value_columns, validation_issues = spec.derive_and_filter_fn(joined, options)
    enriched = enriched.copy()

    status_name, status_outputs = status_column_config(config)
    if status_name:
        enriched[status_name] = enriched.get("_abp_row_status", ABP_STATUS_NO_DATA).fillna(ABP_STATUS_NO_DATA)

    diag_cols: list[str] = []
    if coerce_bool(options.get("include_match_diagnostics"), True):
        cand_diag = (
            "abp_primary_block_lgd",
            "abp_primary_block_name",
            "abp_matched_blocks",
            "abp_aspirational_village_share_pct",
            "abp_primary_district_lgd",
            "abp_primary_district_name",
            "match_method",
            "match_confidence",
            "matched_villages",
            "total_villages",
        )
        diag_cols = [c for c in cand_diag if c in enriched.columns]

    loc_code_cols: list[str] = []
    if coerce_bool(options.get("include_location_codes"), False) and include_geometry and "geometry" in enriched.columns:
        from utilities.location_codes import encode_digipin, encode_olc, format_digipin_display, interior_anchor_point

        olc_vals, dp_vals, dp_disp = [], [], []
        for geom in enriched["geometry"]:
            if geom is None or geom.is_empty:
                olc_vals.append(None)
                dp_vals.append(None)
                dp_disp.append(None)
                continue
            lat_a, lon_a, *_ = interior_anchor_point(geom)
            olc_vals.append(encode_olc(lat_a, lon_a, 10))
            dp = encode_digipin(lat_a, lon_a, 10)
            dp_vals.append(dp)
            dp_disp.append(format_digipin_display(dp) if dp else None)
        enriched = pd.concat(
            [
                enriched,
                pd.DataFrame(
                    {"olc_code": olc_vals, "digipin_code": dp_vals, "digipin_display": dp_disp},
                    index=enriched.index,
                ),
            ],
            axis=1,
        )
        loc_code_cols = ["olc_code", "digipin_code", "digipin_display"]

    ordered_values: list[str] = []
    if status_name and (not status_outputs or ({"gpkg", "geoserver"} & status_outputs)):
        ordered_values.append(status_name)
    for col in (*loc_code_cols, *diag_cols, *value_columns):
        if col in enriched.columns and col not in ordered_values:
            ordered_values.append(col)

    if selection.target_granularity == "village":
        output_gdf = admin_output_frame(enriched, value_columns=["area_km2", *ordered_values], include_geometry=include_geometry)
    else:
        lead_cols = [
            c
            for c in (
                "unit_id", "mws_id", "gp_id", "gp_name",
                "state_id", "district_id", "tehsil_id",
                "state_name", "district_name", "tehsil_name", "area_km2",
            )
            if c in enriched.columns
        ]
        keep_cols = list(dict.fromkeys([*lead_cols, *ordered_values]))
        if include_geometry and "geometry" in enriched.columns:
            keep_cols.append("geometry")
        output_gdf = enriched[keep_cols].copy()
        if include_geometry and not isinstance(output_gdf, gpd.GeoDataFrame):
            output_gdf = gpd.GeoDataFrame(output_gdf, geometry="geometry", crs="EPSG:4326")

    output_gdf = normalize_unicode_frame(output_gdf)
    tab_frame = pd.DataFrame(output_gdf.drop(columns=["geometry"], errors="ignore"))
    col_entries = _abp_column_entries(tab_frame, spec, status_name)
    timings["derive_and_format_seconds"] = round(time.perf_counter() - t0, 3)

    paths: dict[str, str] = {}
    t0 = time.perf_counter()
    if outputs.gpkg or (publish.sync_to_geoserver and outputs.geoserver):
        paths["gpkg_path"] = bundle.write_gpkg({result_name: output_gdf}).as_posix()
    timings["write_local_outputs_seconds"] = round(time.perf_counter() - t0, 3)

    row_count = int(len(tab_frame))
    matched_units = int(enriched["has_data"].fillna(False).astype(bool).sum()) if "has_data" in enriched.columns else 0
    result: dict[str, Any] = {
        "status": "success",
        "pipeline": spec.name,
        "algorithm": spec.algorithm,
        "algorithm_version": spec.algorithm_version,
        "layer_name": result_name,
        "requested_level": scope.level,
        "output_granularity": selection.target_granularity,
        "detail_level": str(options.get("detail_level", "full")),
        "rows": row_count,
        "matched_rows": matched_units,
        "join_coverage": round(matched_units / row_count, 6) if row_count else 0.0,
        "column_count": int(len(tab_frame.columns)),
        "match_summary": match_summary,
        "validation_issues": [asdict(issue) for issue in validation_issues],
        "state_name": selection.resolved_scope_info.get("state_name") or scope.state_name,
        "district_name": selection.resolved_scope_info.get("district_name") or scope.district_name,
        "tehsil": selection.resolved_scope_info.get("tehsil_name") or scope.tehsil_name,
        "scope_resolution": dict(selection.resolved_scope_info or {}),
        "output_dir": bundle.path.as_posix(),
        "sync_to_geoserver": publish.sync_to_geoserver,
        "links_path": bundle.output_path(".links.json").as_posix(),
        **paths,
    }

    geoserver = None
    if publish.sync_to_geoserver and outputs.geoserver:
        t0 = time.perf_counter()
        workspace = publish.geoserver_workspace or output_cfg.get("geoserver_workspace") or spec.default_workspace
        gpkg_path = result.get("gpkg_path")
        if gpkg_path:
            try:
                gs_res = publish_gpkg_layer(
                    gpkg_path, workspace=workspace, layer_name=result_name, overwrite=publish.overwrite
                )
                geoserver = {**asdict(gs_res), "ok": True, "status": "published"}
            except Exception as exc:
                geoserver = {"ok": False, "status": "publish_failed", "workspace": workspace, "layer_name": result_name, "error": str(exc)[:500]}
        timings["publish_geoserver_seconds"] = round(time.perf_counter() - t0, 3)
    result["geoserver"] = geoserver

    published = bool(geoserver and geoserver.get("ok"))
    if publish.register_layers and registration_scope is not None and (published or result.get("gpkg_path")):
        from computing.utils import save_layer_info_to_db, update_layer_sync_status

        dataset_name = output_cfg.get("dataset_name", config.get("title", spec.name))
        layer_id = save_layer_info_to_db(
            state=registration_scope.state_name,
            district=registration_scope.district_name,
            block=registration_scope.tehsil_name,
            layer_name=result_name,
            asset_id="not applicable: local compute GeoServer layer" if published else result["gpkg_path"],
            dataset_name=dataset_name,
            algorithm=spec.algorithm,
            algorithm_version=spec.algorithm_version,
            misc={"is_generated_locally": True, "output_granularity": selection.target_granularity, "detail_level": options.get("detail_level", "full")},
            is_override=publish.overwrite,
        )
        if layer_id is None:
            raise RuntimeError(f"Database registration failed for layer {result_name!r}.")
        if published and update_layer_sync_status(layer_id=layer_id, sync_to_geoserver=True) is None:
            raise RuntimeError(f"GeoServer sync status update failed for layer ID {layer_id}.")
        result["layer_id"] = layer_id
        result["layer_registration"] = {"ok": True, "status": "registered", "dataset": dataset_name, "layer_id": layer_id}

    if outputs.readme:
        source_meta = config.get("source_metadata") or {}
        readme_lines = [
            f"# {result_name}",
            "",
            f"Generated at: `{utc_now_text()}`",
            "",
            str(config.get("description") or "").strip(),
            "",
            f"- Level: `{scope.level}` -> Granularity: `{selection.target_granularity}`",
            f"- Output rows: `{row_count}`, Matched rows: `{matched_units}` (`{round(result['join_coverage']*100, 1)}%`)",
            f"- Source: {source_meta.get('title', config.get('title', spec.name))} ({source_meta.get('metadata_url', '')})",
            "",
            "## Column Reference",
            "",
            "| Column | Type | Unit | Description |",
            "| --- | --- | --- | --- |",
        ]
        for e in col_entries:
            desc_clean = str(e["description"]).replace("|", "\\|").replace("\n", " ")
            readme_lines.append(f"| `{e['column']}` | {e['datatype']} | `{e['unit']}` | {desc_clean} |")
        cautions = (config.get("readme") or {}).get("cautions") or []
        if cautions:
            readme_lines.extend(["", "## Cautions", "", *[f"- {c}" for c in cautions]])
        result["readme_path"] = bundle.write_readme(readme_lines).as_posix()

    bundle.write_links(
        {"local": {"gpkg_path": result.get("gpkg_path"), "layer_name": result_name, "readme_path": result.get("readme_path")}, "geoserver": geoserver}
    )
    result["timings"] = timings
    result["elapsed_seconds"] = round(time.perf_counter() - started, 3)
    if outputs.metadata:
        result["run_metadata_path"] = bundle.write_metadata(
            {
                "request": dict(payload),
                "effective_outputs": asdict(outputs),
                "options": options,
                "result": result,
                "config_path": str(spec.config_path),
                "outputs": {selection.target_granularity: {"columns": col_entries, "eda": dataframe_eda(tab_frame)}},
            }
        ).as_posix()

    result["cache_manifest_path"] = bundle.write_cache_manifest(
        {
            "cache_key": cache_key,
            "input_signatures": signatures,
            "required_result_paths": required_paths,
            "result": result,
        }
    ).as_posix()
    return result


def build_abp_cli_main(spec: AbpPipelineSpec, description: str) -> Callable[[Sequence[str] | None], int]:
    """Create a standard CLI entrypoint for one ABP multilevel pipeline."""

    def main(argv: Sequence[str] | None = None) -> int:
        parser = argparse.ArgumentParser(description=description)
        parser.add_argument("--level", help="country, state, district, tehsil, gp, mws, village, or bbox.")
        parser.add_argument("--state", dest="state_name")
        parser.add_argument("--district", dest="district_name")
        parser.add_argument("--block", "--tehsil", dest="tehsil_name")
        parser.add_argument("--q", "--query", dest="query")
        parser.add_argument("--lat", type=float)
        parser.add_argument("--lon", type=float)
        parser.add_argument("--code", "--location-code", dest="location_code")
        parser.add_argument("--bbox")
        parser.add_argument("--zoom", type=float)
        parser.add_argument("--granularity", default="auto")
        parser.add_argument("--detail-level", default="full")
        parser.add_argument("--theme", help="Filter block scorecard columns by theme.")
        parser.add_argument("--quarters", help="Filter trajectory quarters (all, latest, 2025-26, etc.).")
        parser.add_argument("--only-aspirational", action="store_true")
        parser.add_argument("--sync-to-geoserver", action="store_true")
        parser.add_argument("--register-layers", action="store_true")
        parser.add_argument("--use-pregenerated", action="store_true")
        args = parser.parse_args(argv)
        raw = {
            "level": args.level,
            "state": args.state_name,
            "district": args.district_name,
            "block": args.tehsil_name,
            "q": args.query,
            "lat": args.lat,
            "lon": args.lon,
            "code": args.location_code,
            "bbox": args.bbox,
            "zoom": args.zoom,
            "granularity": args.granularity,
            "options": {
                "detail_level": args.detail_level,
                "theme": args.theme,
                "quarters": args.quarters,
                "only_aspirational": args.only_aspirational,
            },
            "publish": {
                "sync_to_geoserver": args.sync_to_geoserver,
                "register_layers": args.register_layers,
                "use_pregenerated": args.use_pregenerated,
                "overwrite": True,
            },
        }
        payload = multilevel_api_request_payload(raw, overwrite=True)
        payload["options"].update({k: v for k, v in raw["options"].items() if v is not None})
        res = run_abp_pipeline(spec, payload)
        print(json.dumps(res, indent=2, default=str))
        return 0

    return main
