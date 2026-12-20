"""Relative Wealth Index (RWI) and 2021 population indicators and metadata.

This module processes the 2021 Relative Wealth Index (2.4 km grid) and High
Resolution Settlement Layer (30 m) population estimates (source: SHRUG v2.2). It
computes wealth spread, density per km2, and wealth tiers while preserving
all RWI, error, and pixel-count columns by default.
"""

from __future__ import annotations

from typing import Any, Mapping, Sequence

import numpy as np
import pandas as pd

from utilities.pipelines.schema import ValidationIssue, coerce_bool, validate_numeric_range

RWI_COLUMN_META: dict[str, tuple[str, str]] = {
    "rwi_mean": ("Mean relative wealth index (mean 0, SD 1 across India).", "dimensionless"),
    "rwi_min": ("Minimum relative wealth index inside the geographic unit.", "dimensionless"),
    "rwi_max": ("Maximum relative wealth index inside the geographic unit.", "dimensionless"),
    "rwi_spread": ("Internal wealth spread (max minus min relative wealth index).", "dimensionless"),
    "rwi_wealth_tier": ("Relative wealth class from mean RWI (LOW, MEDIUM, HIGH).", "NA"),
    "pop_2021_sum": ("Estimated 2021 satellite-derived population allocated to the unit.", "count"),
    "pop_2021_density_km2": ("Estimated 2021 population density per square kilometre.", "persons/km2"),
    "rwi_mean_error": ("Mean prediction error of the relative wealth index.", "dimensionless"),
    "rwi_min_error": ("Minimum prediction error of the relative wealth index.", "dimensionless"),
    "rwi_max_error": ("Maximum prediction error of the relative wealth index.", "dimensionless"),
    "rwi_num_cells": ("Count of 2.4 km RWI pixels inside the geographic unit.", "count"),
    "rwi_error_num_cells": ("Count of RWI error pixels inside the geographic unit.", "count"),
    "pop_2021_num_cells": ("Count of 30 m HRSL population pixels inside the unit.", "count"),
}

AGG_RULE_MAP: dict[str, str] = {
    "rwi_mean": "weighted_mean",
    "rwi_min": "min",
    "rwi_max": "max",
    "rwi_num_cells": "sum",
    "rwi_mean_error": "weighted_mean",
    "rwi_min_error": "min",
    "rwi_max_error": "max",
    "rwi_error_num_cells": "sum",
    "pop_2021_sum": "sum",
    "pop_2021_num_cells": "sum",
}

COMPACT_COLUMNS: tuple[str, ...] = (
    "rwi_mean",
    "rwi_spread",
    "rwi_wealth_tier",
    "pop_2021_sum",
    "pop_2021_density_km2",
    "rwi_mean_error",
)

ERROR_COLUMNS: frozenset[str] = frozenset(
    {"rwi_mean_error", "rwi_min_error", "rwi_max_error", "rwi_error_num_cells"}
)


def rwi_aggregation_rules(available_columns: Sequence[str]) -> dict[str, str]:
    """Return exact spatial aggregation rules for RWI and 2021 population columns."""

    return {col: AGG_RULE_MAP[col] for col in available_columns if col in AGG_RULE_MAP}


def _wealth_tier(value: float) -> str | None:
    if np.isnan(value):
        return None
    if value < -0.35:
        return "LOW"
    if value <= 0.35:
        return "MEDIUM"
    return "HIGH"


def derive_rwi_indicators(
    frame: pd.DataFrame,
    options: Mapping[str, Any],
) -> tuple[pd.DataFrame, list[str], list[ValidationIssue]]:
    """Derive RWI spread, wealth tier, and population density with range checks."""

    out = frame.copy()
    mean_rwi = pd.to_numeric(out.get("rwi_mean"), errors="coerce") if "rwi_mean" in out else pd.Series(np.nan, index=out.index)
    min_rwi = pd.to_numeric(out.get("rwi_min"), errors="coerce") if "rwi_min" in out else pd.Series(np.nan, index=out.index)
    max_rwi = pd.to_numeric(out.get("rwi_max"), errors="coerce") if "rwi_max" in out else pd.Series(np.nan, index=out.index)
    pop_sum = pd.to_numeric(out.get("pop_2021_sum"), errors="coerce") if "pop_2021_sum" in out else pd.Series(np.nan, index=out.index)
    area_km2 = pd.to_numeric(out.get("area_km2"), errors="coerce") if "area_km2" in out else pd.Series(np.nan, index=out.index)

    for col in ("rwi_mean", "rwi_min", "rwi_max", "rwi_mean_error", "rwi_min_error", "rwi_max_error"):
        if col in out.columns:
            out[col] = pd.to_numeric(out[col], errors="coerce").round(4)
    if "pop_2021_sum" in out.columns:
        out["pop_2021_sum"] = pop_sum.round(1)

    out["rwi_spread"] = (max_rwi - min_rwi).round(4)
    out["rwi_wealth_tier"] = [_wealth_tier(v) for v in mean_rwi.to_numpy(dtype=np.float64)]
    density = np.where((area_km2 > 0) & pop_sum.notna(), pop_sum / area_km2, np.nan)
    out["pop_2021_density_km2"] = np.round(density, 2)

    detail = str(options.get("detail_level", "full")).strip().lower()
    include_errors = coerce_bool(options.get("include_error_metrics"), True)
    if detail in {"compact", "summary"}:
        candidates = list(COMPACT_COLUMNS)
    elif detail == "raw":
        candidates = list(AGG_RULE_MAP.keys())
    else:
        candidates = list(RWI_COLUMN_META.keys())

    selected = [
        col
        for col in candidates
        if col in out.columns and (include_errors or col not in ERROR_COLUMNS)
    ]

    issues: list[ValidationIssue] = []
    if "rwi_mean" in out.columns:
        issues.extend(validate_numeric_range(out, columns=["rwi_mean"], minimum=-5.0, maximum=5.0))
    if "pop_2021_sum" in out.columns:
        issues.extend(validate_numeric_range(out, columns=["pop_2021_sum"], minimum=0.0))
    return out, selected, issues


def rwi_column_metadata(column_name: str) -> tuple[str | None, str | None]:
    """Return ASD-STE100 description and unit for one RWI or population column."""

    return RWI_COLUMN_META.get(column_name, (None, None))
