"""VIIRS annual night-time lights indicators, filters, validation, and metadata.

This module processes annual VIIRS radiance tables (2012-2023; source: EOG VNL
via SHRUG v2.2) for both median-masked and mean-masked composites. Summary indicators use the
median-masked series because it filters transient biomass fires and aurora.
Full annual detail stays available by default and can be reduced via
``detail_level``, ``years``, ``categories``, and ``stats``.
"""

from __future__ import annotations

import re
import warnings
from typing import Any, Mapping, Sequence

import numpy as np
import pandas as pd

from utilities.pipelines.schema import ValidationIssue, validate_numeric_range
from utilities.pipelines.tabular_runner import compute_ols_slope, parse_year_filter

VIIRS_ANNUAL_RE = re.compile(r"^viirs_(median|average_masked|mean)_(mean|sum|max|min)_(\d{4})$")

SUMMARY_COLUMN_META: dict[str, tuple[str, str]] = {
    "viirs_num_cells": ("Count of VIIRS night-light pixels inside the geographic unit.", "count"),
    "viirs_latest_radiance": ("Latest annual median-masked mean radiance.", "nW/cm2/sr"),
    "viirs_latest_sum_allocated": ("Latest annual median-masked total radiance allocated to unit.", "nW/cm2/sr"),
    "viirs_baseline_3yr_mean": ("Mean median-masked radiance over the first three years.", "nW/cm2/sr"),
    "viirs_recent_3yr_mean": ("Mean median-masked radiance over the latest three years.", "nW/cm2/sr"),
    "viirs_change_abs": ("Change in mean radiance from baseline to recent period.", "nW/cm2/sr"),
    "viirs_change_pct": ("Percentage change in mean radiance from baseline to recent period.", "percent"),
    "viirs_trend_per_year": ("Linear annual trend slope of median-masked mean radiance.", "nW/cm2/sr/year"),
    "viirs_peak_radiance": ("Highest annual median-masked mean radiance across all years.", "nW/cm2/sr"),
    "viirs_peak_year": ("Calendar year of peak median-masked mean radiance.", "year"),
    "viirs_is_lit": ("Indicator flag set to 1 when recent mean radiance is at least 0.25 nW/cm2/sr.", "boolean"),
    "viirs_activity_tier": ("Night-light economic activity class (LOW, MEDIUM, HIGH).", "NA"),
}


def viirs_aggregation_rules(available_columns: Sequence[str]) -> dict[str, str]:
    """Map every VIIRS column to its weighted spatial aggregation rule."""

    rules: dict[str, str] = {}
    for col in available_columns:
        if col == "viirs_num_cells":
            rules[col] = "sum"
            continue
        match = VIIRS_ANNUAL_RE.match(col)
        if not match:
            continue
        stat = match.group(2)
        rules[col] = "weighted_mean" if stat == "mean" else stat
    return rules


def _activity_tier(value: float) -> str | None:
    if np.isnan(value):
        return None
    if value < 0.5:
        return "LOW"
    if value < 2.5:
        return "MEDIUM"
    return "HIGH"


def _parse_set_option(raw: Any, defaults: set[str]) -> set[str]:
    if raw is None:
        return set(defaults)
    if isinstance(raw, str):
        text = raw.strip().lower()
        if text in {"", "all"}:
            return set(defaults)
        return {part.strip() for part in text.split(",") if part.strip()}
    if isinstance(raw, (list, tuple, set)):
        return {str(v).strip().lower() for v in raw}
    return set(defaults)


def _selected_annual_columns(frame: pd.DataFrame, options: Mapping[str, Any]) -> list[str]:
    parsed: list[tuple[str, int, str, str]] = []
    for col in frame.columns:
        match = VIIRS_ANNUAL_RE.match(str(col))
        if match:
            parsed.append((match.group(1), int(match.group(3)), match.group(2), str(col)))
    if not parsed:
        return []

    all_years = sorted({item[1] for item in parsed})
    keep_years = set(parse_year_filter(options.get("years", "all"), all_years))
    keep_cats = _parse_set_option(options.get("categories", "all"), {"median", "average_masked", "mean"})
    if "mean" in keep_cats:
        keep_cats.add("average_masked")
    if "average" in keep_cats:
        keep_cats.add("average_masked")
    keep_stats = _parse_set_option(options.get("stats", "all"), {"mean", "sum", "max", "min"})

    cat_order = {"median": 0, "average_masked": 1, "mean": 1}
    stat_order = {"mean": 0, "sum": 1, "max": 2, "min": 3}
    filtered = [
        item for item in parsed if item[0] in keep_cats and item[1] in keep_years and item[2] in keep_stats
    ]
    filtered.sort(key=lambda item: (cat_order.get(item[0], 9), item[1], stat_order.get(item[2], 9)))
    return [item[3] for item in filtered]


def derive_viirs_indicators(
    frame: pd.DataFrame,
    options: Mapping[str, Any],
) -> tuple[pd.DataFrame, list[str], list[ValidationIssue]]:
    """Compute VIIRS trend and activity indicators, apply filters, and validate values."""

    out = frame.copy()
    # Prefer median-masked series for clean summary indicators; fall back to mean-masked
    primary_cat = "median"
    mean_pairs = sorted(
        (int(m.group(3)), str(c))
        for c in out.columns
        if (m := VIIRS_ANNUAL_RE.match(str(c))) and m.group(1) == primary_cat and m.group(2) == "mean"
    )
    if not mean_pairs:
        primary_cat = "mean"
        mean_pairs = sorted(
            (int(m.group(3)), str(c))
            for c in out.columns
            if (m := VIIRS_ANNUAL_RE.match(str(c))) and m.group(1) == primary_cat and m.group(2) == "mean"
        )

    if mean_pairs:
        years = [p[0] for p in mean_pairs]
        cols = [p[1] for p in mean_pairs]
        mat = out[cols].apply(pd.to_numeric, errors="coerce").to_numpy(dtype=np.float64)
        win = min(3, len(years))
        with warnings.catch_warnings(), np.errstate(all="ignore"):
            warnings.simplefilter("ignore", RuntimeWarning)
            baseline = np.where(np.isnan(mat[:, :win]).all(axis=1), np.nan, np.nanmean(mat[:, :win], axis=1))
            recent = np.where(np.isnan(mat[:, -win:]).all(axis=1), np.nan, np.nanmean(mat[:, -win:], axis=1))
            latest = mat[:, -1]
            change_abs = recent - baseline
            change_pct = np.where(baseline > 0.05, (change_abs / np.where(baseline > 0.05, baseline, 1.0)) * 100.0, np.nan)
        slope = compute_ols_slope(years, mat)

        all_nan = np.isnan(mat).all(axis=1)
        safe = np.where(np.isnan(mat), -np.inf, mat)
        peak_idx = np.argmax(safe, axis=1)
        peak_val = np.where(all_nan, np.nan, mat[np.arange(len(mat)), peak_idx])
        peak_yr = np.where(all_nan, np.nan, np.asarray(years)[peak_idx])

        out["viirs_latest_radiance"] = np.round(latest, 4)
        latest_sum_col = f"viirs_{primary_cat}_sum_{years[-1]}"
        if latest_sum_col in out.columns:
            out["viirs_latest_sum_allocated"] = pd.to_numeric(out[latest_sum_col], errors="coerce").round(3)
        out["viirs_baseline_3yr_mean"] = np.round(baseline, 4)
        out["viirs_recent_3yr_mean"] = np.round(recent, 4)
        out["viirs_change_abs"] = np.round(change_abs, 4)
        out["viirs_change_pct"] = np.round(change_pct, 2)
        out["viirs_trend_per_year"] = np.round(slope, 4)
        out["viirs_peak_radiance"] = np.round(peak_val, 4)
        out["viirs_peak_year"] = pd.Series(peak_yr, index=out.index).astype("Int64")
        out["viirs_is_lit"] = np.where(all_nan, np.nan, (recent >= 0.25).astype(float))
        out["viirs_activity_tier"] = [_activity_tier(v) for v in recent]

    summary_cols = [c for c in SUMMARY_COLUMN_META if c in out.columns]
    annual_cols = _selected_annual_columns(out, options)
    detail = str(options.get("detail_level", "full")).strip().lower()
    if detail in {"compact", "summary"}:
        selected = summary_cols
    elif detail == "raw":
        selected = [c for c in ("viirs_num_cells", *annual_cols) if c in out.columns]
    else:
        selected = [*summary_cols, *[c for c in annual_cols if c not in summary_cols]]

    issues = validate_numeric_range(
        out,
        columns=[c for c in ("viirs_latest_radiance", "viirs_recent_3yr_mean") if c in out.columns],
        minimum=-10.0,
        allow_null=True,
    )
    return out, selected, issues


def viirs_column_metadata(column_name: str) -> tuple[str | None, str | None]:
    """Return ASD-STE100 description and physical unit for one VIIRS column."""

    if column_name in SUMMARY_COLUMN_META:
        return SUMMARY_COLUMN_META[column_name]
    match = VIIRS_ANNUAL_RE.match(column_name)
    if match:
        cat, stat, year = match.group(1), match.group(2), match.group(3)
        cat_label = "median-masked" if cat == "median" else "average-masked"
        stat_label = {"mean": "Mean", "sum": "Total", "max": "Maximum", "min": "Minimum"}[stat]
        return (f"{stat_label} annual VIIRS {cat_label} night-light radiance in {year}.", "nW/cm2/sr")
    return None, None
