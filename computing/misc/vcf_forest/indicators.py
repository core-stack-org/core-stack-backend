"""MODIS VCF tree canopy indicators, filters, validation, and ASD-STE100 metadata.

This module processes Vegetation Continuous Fields (MODIS MOD44B 250 m,
2001-2020; source: SHRUG v2.2) percent tree cover tables. It preserves full annual detail
by default and computes 20-year baseline, recent mean, net change, linear
trend, inter-annual variability, canopy class, and gain/loss trajectory.
"""

from __future__ import annotations

import re
import warnings
from typing import Any, Mapping, Sequence

import numpy as np
import pandas as pd

from utilities.pipelines.schema import ValidationIssue, validate_numeric_range
from utilities.pipelines.tabular_runner import compute_ols_slope, parse_year_filter

VCF_ANNUAL_RE = re.compile(r"^vcf_(mean|min|max)_(\d{4})$")

SUMMARY_COLUMN_META: dict[str, tuple[str, str]] = {
    "vcf_num_cells": ("Count of 250 m MODIS VCF pixels inside the geographic unit.", "count"),
    "vcf_latest_mean": ("Latest annual mean tree canopy cover (2020).", "percent"),
    "vcf_baseline_5yr_mean": ("Mean tree canopy cover over the first five years (2001-2005).", "percent"),
    "vcf_mid_5yr_mean": ("Mean tree canopy cover over the middle five years (2011-2015).", "percent"),
    "vcf_recent_5yr_mean": ("Mean tree canopy cover over the latest five years (2016-2020).", "percent"),
    "vcf_net_change_pp": ("Net tree canopy change from baseline to recent period in percentage points.", "percent"),
    "vcf_trend_pp_per_year": ("Linear annual trend slope of mean tree canopy cover.", "percent/year"),
    "vcf_peak_mean": ("Highest annual mean tree canopy cover across 2001-2020.", "percent"),
    "vcf_trough_mean": ("Lowest annual mean tree canopy cover across 2001-2020.", "percent"),
    "vcf_interannual_sd": ("Standard deviation of annual mean tree canopy cover across 2001-2020.", "percent"),
    "vcf_canopy_class": ("Tree canopy density class from recent mean (SPARSE, OPEN, MODERATE, DENSE).", "NA"),
    "vcf_trajectory_class": ("20-year tree cover direction class (GAIN, STABLE, LOSS).", "NA"),
}


def vcf_aggregation_rules(available_columns: Sequence[str]) -> dict[str, str]:
    """Map every MODIS VCF column to its pixel-weighted spatial aggregation rule."""

    rules: dict[str, str] = {}
    for col in available_columns:
        if col == "vcf_num_cells":
            rules[col] = "sum"
            continue
        match = VCF_ANNUAL_RE.match(col)
        if not match:
            continue
        stat = match.group(1)
        rules[col] = "weighted_mean" if stat == "mean" else stat
    return rules


def _canopy_class(value: float) -> str | None:
    if np.isnan(value):
        return None
    if value < 10.0:
        return "SPARSE"
    if value < 40.0:
        return "OPEN"
    if value < 70.0:
        return "MODERATE"
    return "DENSE"


def _trajectory_class(delta_pp: float) -> str | None:
    if np.isnan(delta_pp):
        return None
    if delta_pp > 2.0:
        return "GAIN"
    if delta_pp < -2.0:
        return "LOSS"
    return "STABLE"


def _selected_annual_columns(frame: pd.DataFrame, options: Mapping[str, Any]) -> list[str]:
    parsed: list[tuple[int, str, str]] = []
    for col in frame.columns:
        match = VCF_ANNUAL_RE.match(str(col))
        if match:
            parsed.append((int(match.group(2)), match.group(1), str(col)))
    if not parsed:
        return []

    all_years = sorted({item[0] for item in parsed})
    keep_years = set(parse_year_filter(options.get("years", "all"), all_years))
    stats_opt = options.get("stats", "all")
    if isinstance(stats_opt, str) and stats_opt.strip().lower() not in {"", "all"}:
        keep_stats = {s.strip().lower() for s in stats_opt.split(",") if s.strip()}
    elif isinstance(stats_opt, (list, tuple, set)):
        keep_stats = {str(s).strip().lower() for s in stats_opt}
    else:
        keep_stats = {"mean", "min", "max"}

    stat_order = {"mean": 0, "min": 1, "max": 2}
    filtered = [item for item in parsed if item[0] in keep_years and item[1] in keep_stats]
    filtered.sort(key=lambda item: (item[0], stat_order.get(item[1], 9)))
    return [item[2] for item in filtered]


def derive_vcf_indicators(
    frame: pd.DataFrame,
    options: Mapping[str, Any],
) -> tuple[pd.DataFrame, list[str], list[ValidationIssue]]:
    """Compute 20-year tree canopy indicators, apply filters, and validate bounds."""

    out = frame.copy()
    mean_pairs = sorted(
        (int(m.group(2)), str(c))
        for c in out.columns
        if (m := VCF_ANNUAL_RE.match(str(c))) and m.group(1) == "mean"
    )
    if mean_pairs:
        years = [p[0] for p in mean_pairs]
        cols = [p[1] for p in mean_pairs]
        mat = out[cols].apply(pd.to_numeric, errors="coerce").to_numpy(dtype=np.float64)
        win = min(5, len(years))
        mid_idxs = [i for i, y in enumerate(years) if 2011 <= y <= 2015] or list(range(len(years) // 2, min(len(years), len(years) // 2 + win)))
        all_nan = np.isnan(mat).all(axis=1)
        safe_mat = np.where(all_nan[:, None], 0.0, mat)
        with warnings.catch_warnings(), np.errstate(all="ignore"):
            warnings.simplefilter("ignore", RuntimeWarning)
            baseline = np.where(np.isnan(mat[:, :win]).all(axis=1), np.nan, np.nanmean(safe_mat[:, :win], axis=1))
            mid = np.where(np.isnan(mat[:, mid_idxs]).all(axis=1), np.nan, np.nanmean(safe_mat[:, mid_idxs], axis=1))
            recent = np.where(np.isnan(mat[:, -win:]).all(axis=1), np.nan, np.nanmean(safe_mat[:, -win:], axis=1))
            latest = mat[:, -1]
            net_pp = recent - baseline
            peak_v = np.where(all_nan, np.nan, np.nanmax(safe_mat, axis=1))
            trough_v = np.where(all_nan, np.nan, np.nanmin(safe_mat, axis=1))
            sd_v = np.where(all_nan, np.nan, np.nanstd(safe_mat, axis=1))
        slope = compute_ols_slope(years, mat)

        out["vcf_latest_mean"] = np.round(latest, 2)
        out["vcf_baseline_5yr_mean"] = np.round(baseline, 2)
        out["vcf_mid_5yr_mean"] = np.round(mid, 2)
        out["vcf_recent_5yr_mean"] = np.round(recent, 2)
        out["vcf_net_change_pp"] = np.round(net_pp, 2)
        out["vcf_trend_pp_per_year"] = np.round(slope, 4)
        out["vcf_peak_mean"] = np.round(peak_v, 2)
        out["vcf_trough_mean"] = np.round(trough_v, 2)
        out["vcf_interannual_sd"] = np.round(sd_v, 2)
        out["vcf_canopy_class"] = [_canopy_class(v) for v in recent]
        out["vcf_trajectory_class"] = [_trajectory_class(v) for v in net_pp]

    summary_cols = [c for c in SUMMARY_COLUMN_META if c in out.columns]
    annual_cols = _selected_annual_columns(out, options)
    detail = str(options.get("detail_level", "full")).strip().lower()
    if detail in {"compact", "summary"}:
        selected = summary_cols
    elif detail == "raw":
        selected = [c for c in ("vcf_num_cells", *annual_cols) if c in out.columns]
    else:
        selected = [*summary_cols, *[c for c in annual_cols if c not in summary_cols]]

    issues = validate_numeric_range(
        out,
        columns=[c for c in ("vcf_latest_mean", "vcf_recent_5yr_mean", "vcf_peak_mean") if c in out.columns],
        minimum=0.0,
        maximum=100.0,
        allow_null=True,
    )
    return out, selected, issues


def vcf_column_metadata(column_name: str) -> tuple[str | None, str | None]:
    """Return ASD-STE100 description and physical unit for one MODIS VCF column."""

    if column_name in SUMMARY_COLUMN_META:
        return SUMMARY_COLUMN_META[column_name]
    match = VCF_ANNUAL_RE.match(column_name)
    if match:
        stat, year = match.group(1), match.group(2)
        label = {"mean": "Mean", "min": "Minimum", "max": "Maximum"}[stat]
        return (f"{label} MODIS VCF tree canopy cover in {year}.", "percent")
    return None, None
