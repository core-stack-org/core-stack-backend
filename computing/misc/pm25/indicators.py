"""PM2.5 indicator derivation, filtering, validation, and ASD-STE100 metadata.

This module computes clear air-quality summary indicators from annual
ground-level PM2.5 tables (1998-2020; source: WUSTL ACAG V5.GL.02 via SHRUG v2.2). Full annual detail
stays available by default, and callers can reduce outputs with ``detail_level``,
``years``, and ``stats`` options.
"""

from __future__ import annotations

import re
import warnings
from typing import Any, Mapping, Sequence

import numpy as np
import pandas as pd

from utilities.pipelines.schema import ValidationIssue, validate_numeric_range
from utilities.pipelines.tabular_runner import compute_ols_slope, parse_year_filter

PM25_ANNUAL_RE = re.compile(r"^pm25_(mean|min|max)_(\d{4})$")
NAAQS_ANNUAL_LIMIT = 40.0
WHO_ANNUAL_LIMIT = 5.0

SUMMARY_COLUMN_META: dict[str, tuple[str, str]] = {
    "pm25_num_cells": ("Total raster pixels inside the geographic unit.", "count"),
    "pm25_latest_mean": ("Latest annual mean surface PM2.5 concentration.", "ug/m3"),
    "pm25_recent_5yr_mean": ("Mean surface PM2.5 over the latest five years.", "ug/m3"),
    "pm25_baseline_5yr_mean": ("Mean surface PM2.5 over the first five years.", "ug/m3"),
    "pm25_change_abs": ("Change in mean PM2.5 from baseline to recent period.", "ug/m3"),
    "pm25_change_pct": ("Percentage change in mean PM2.5 from baseline to recent period.", "percent"),
    "pm25_trend_per_year": ("Linear annual trend slope of mean surface PM2.5.", "ug/m3/year"),
    "pm25_peak_mean": ("Highest annual mean PM2.5 across the full time series.", "ug/m3"),
    "pm25_peak_year": ("Calendar year of the highest annual mean PM2.5.", "year"),
    "pm25_years_above_naaqs_40": ("Years with annual mean PM2.5 above 40 ug/m3 (India NAAQS).", "count"),
    "pm25_years_above_who_5": ("Years with annual mean PM2.5 above 5 ug/m3 (WHO guideline).", "count"),
    "pm25_overall_max": ("Maximum surface PM2.5 pixel value across all years.", "ug/m3"),
    "pm25_risk_tier": ("Air-quality risk class from recent 5-year mean (LOW, MODERATE, HIGH, SEVERE).", "NA"),
}


def pm25_aggregation_rules(available_columns: Sequence[str]) -> dict[str, str]:
    """Map every PM2.5 column to its exact spatial aggregation rule."""

    rules: dict[str, str] = {}
    for col in available_columns:
        if col == "pm25_num_cells":
            rules[col] = "sum"
            continue
        match = PM25_ANNUAL_RE.match(col)
        if not match:
            continue
        stat = match.group(1)
        rules[col] = "weighted_mean" if stat == "mean" else stat
    return rules


def _risk_tier(value: float) -> str | None:
    if np.isnan(value):
        return None
    if value < 15.0:
        return "LOW"
    if value < 40.0:
        return "MODERATE"
    if value < 60.0:
        return "HIGH"
    return "SEVERE"


def _selected_annual_columns(frame: pd.DataFrame, options: Mapping[str, Any]) -> list[str]:
    parsed: list[tuple[int, str, str]] = []
    for col in frame.columns:
        match = PM25_ANNUAL_RE.match(str(col))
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


def derive_pm25_indicators(
    frame: pd.DataFrame,
    options: Mapping[str, Any],
) -> tuple[pd.DataFrame, list[str], list[ValidationIssue]]:
    """Compute summary PM2.5 indicators, apply detail filters, and validate ranges."""

    out = frame.copy()
    mean_pairs = sorted(
        (int(m.group(2)), str(c))
        for c in out.columns
        if (m := PM25_ANNUAL_RE.match(str(c))) and m.group(1) == "mean"
    )
    max_cols = [str(c) for c in out.columns if (m := PM25_ANNUAL_RE.match(str(c))) and m.group(1) == "max"]

    if mean_pairs:
        years = [pair[0] for pair in mean_pairs]
        mean_cols = [pair[1] for pair in mean_pairs]
        mat = out[mean_cols].apply(pd.to_numeric, errors="coerce").to_numpy(dtype=np.float64)
        base_n = min(5, len(years))
        with warnings.catch_warnings(), np.errstate(all="ignore"):
            warnings.simplefilter("ignore", RuntimeWarning)
            baseline = np.where(np.isnan(mat[:, :base_n]).all(axis=1), np.nan, np.nanmean(mat[:, :base_n], axis=1))
            recent = np.where(np.isnan(mat[:, -base_n:]).all(axis=1), np.nan, np.nanmean(mat[:, -base_n:], axis=1))
            latest = mat[:, -1]
            change_abs = recent - baseline
            change_pct = np.where(baseline > 0, (change_abs / baseline) * 100.0, np.nan)
        slope = compute_ols_slope(years, mat)

        all_nan = np.isnan(mat).all(axis=1)
        safe_mat = np.where(np.isnan(mat), -np.inf, mat)
        peak_idx = np.argmax(safe_mat, axis=1)
        peak_val = np.where(all_nan, np.nan, mat[np.arange(len(mat)), peak_idx])
        peak_yr = np.where(all_nan, np.nan, np.asarray(years)[peak_idx])

        out["pm25_latest_mean"] = np.round(latest, 3)
        out["pm25_recent_5yr_mean"] = np.round(recent, 3)
        out["pm25_baseline_5yr_mean"] = np.round(baseline, 3)
        out["pm25_change_abs"] = np.round(change_abs, 3)
        out["pm25_change_pct"] = np.round(change_pct, 2)
        out["pm25_trend_per_year"] = np.round(slope, 4)
        out["pm25_peak_mean"] = np.round(peak_val, 3)
        out["pm25_peak_year"] = pd.Series(peak_yr, index=out.index).astype("Int64")
        out["pm25_years_above_naaqs_40"] = np.where(all_nan, np.nan, (mat > NAAQS_ANNUAL_LIMIT).sum(axis=1))
        out["pm25_years_above_who_5"] = np.where(all_nan, np.nan, (mat > WHO_ANNUAL_LIMIT).sum(axis=1))
        out["pm25_risk_tier"] = [_risk_tier(v) for v in recent]

    if max_cols:
        max_mat = out[max_cols].apply(pd.to_numeric, errors="coerce").to_numpy(dtype=np.float64)
        all_nan_max = np.isnan(max_mat).all(axis=1)
        safe_max = np.where(all_nan_max[:, None], 0.0, max_mat)
        out["pm25_overall_max"] = np.where(all_nan_max, np.nan, np.round(np.nanmax(safe_max, axis=1), 3))

    summary_cols = [c for c in SUMMARY_COLUMN_META if c in out.columns]
    annual_cols = _selected_annual_columns(out, options)
    detail = str(options.get("detail_level", "full")).strip().lower()
    if detail in {"compact", "summary"}:
        selected = summary_cols
    elif detail == "raw":
        selected = [c for c in ("pm25_num_cells", *annual_cols) if c in out.columns]
    else:
        selected = [*summary_cols, *[c for c in annual_cols if c not in summary_cols]]

    check_cols = [c for c in ("pm25_latest_mean", "pm25_recent_5yr_mean", "pm25_overall_max") if c in out.columns]
    issues = validate_numeric_range(out, columns=check_cols, minimum=0.0, maximum=1000.0, allow_null=True)
    return out, selected, issues


def pm25_column_metadata(column_name: str) -> tuple[str | None, str | None]:
    """Return ASD-STE100 description and physical unit for one PM2.5 column."""

    if column_name in SUMMARY_COLUMN_META:
        return SUMMARY_COLUMN_META[column_name]
    match = PM25_ANNUAL_RE.match(column_name)
    if match:
        stat, year = match.group(1), match.group(2)
        labels = {"mean": "Mean", "min": "Minimum", "max": "Maximum"}
        return (f"{labels[stat]} annual ground-level PM2.5 concentration in {year}.", "ug/m3")
    return None, None
