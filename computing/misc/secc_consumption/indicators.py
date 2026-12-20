"""SECC 2012 consumption and poverty indicators, filters, validation, and metadata.

This module processes SECC rural and urban consumption and poverty estimates
(2012 INR; source: SHRUG v2.2). It keeps all native rural and urban fields by default and
computes unified consumption, poverty percentages, and a poverty risk class.
"""

from __future__ import annotations

from typing import Any, Mapping, Sequence

import numpy as np
import pandas as pd

from utilities.pipelines.schema import ValidationIssue, validate_numeric_range

SECC_COLUMN_META: dict[str, tuple[str, str]] = {
    "secc_cons_pc_combined": ("Combined annual per-capita consumption estimate (2012 INR).", "INR/year"),
    "secc_pov_rate_combined_pct": ("Share of households consuming below 31 INR/day (2012) in percent.", "percent"),
    "secc_pov_rate_tend_combined_pct": ("Share of households below Tendulkar 33 INR/day line (2012) in percent.", "percent"),
    "secc_poverty_tier": ("Poverty severity class from Tendulkar rate (LOW, MEDIUM, HIGH).", "NA"),
    "secc_cons_pc_rural": ("Estimated rural annual per-capita consumption (2012 INR).", "INR/year"),
    "secc_cons_rural": ("Estimated rural annual household consumption (2012 INR).", "INR/year"),
    "secc_pov_rate_rural": ("Rural household share below 31 INR/day in 2012 (0-1 ratio).", "dimensionless"),
    "secc_pov_rate_tend_rural": ("Rural household share below 33 INR/day in 2012 (0-1 ratio).", "dimensionless"),
    "secc_cons_pc_urban": ("Estimated urban annual per-capita consumption (2012 INR).", "INR/year"),
    "secc_cons_urban": ("Estimated urban annual household consumption (2012 INR).", "INR/year"),
    "secc_pov_rate_urban": ("Urban household share below 31 INR/day in 2012 (0-1 ratio).", "dimensionless"),
    "secc_pov_rate_tend_urban": ("Urban household share below 33 INR/day in 2012 (0-1 ratio).", "dimensionless"),
    "shrid_pc11_pca_tot_p": ("Census 2011 total population allocated to the geographic unit.", "count"),
}

AGG_RULE_MAP: dict[str, str] = {
    "secc_cons_pc_rural": "weighted_mean",
    "secc_cons_rural": "weighted_mean",
    "secc_pov_rate_rural": "weighted_mean",
    "secc_pov_rate_tend_rural": "weighted_mean",
    "secc_cons_pc_urban": "weighted_mean",
    "secc_cons_urban": "weighted_mean",
    "secc_pov_rate_urban": "weighted_mean",
    "secc_pov_rate_tend_urban": "weighted_mean",
    "shrid_pc11_pca_tot_p": "sum",
}

COMPACT_COLUMNS: tuple[str, ...] = (
    "secc_cons_pc_combined",
    "secc_pov_rate_combined_pct",
    "secc_pov_rate_tend_combined_pct",
    "secc_poverty_tier",
    "shrid_pc11_pca_tot_p",
)

RURAL_COLUMNS = frozenset({"secc_cons_pc_rural", "secc_cons_rural", "secc_pov_rate_rural", "secc_pov_rate_tend_rural"})
URBAN_COLUMNS = frozenset({"secc_cons_pc_urban", "secc_cons_urban", "secc_pov_rate_urban", "secc_pov_rate_tend_urban"})


def secc_aggregation_rules(available_columns: Sequence[str]) -> dict[str, str]:
    """Return population-weighted aggregation rules for SECC consumption columns."""

    return {col: AGG_RULE_MAP[col] for col in available_columns if col in AGG_RULE_MAP}


def _poverty_tier(pct: float) -> str | None:
    if np.isnan(pct):
        return None
    if pct < 15.0:
        return "LOW"
    if pct < 35.0:
        return "MEDIUM"
    return "HIGH"


def _combine_rural_urban(rural: pd.Series, urban: pd.Series) -> pd.Series:
    r_val = pd.to_numeric(rural, errors="coerce")
    u_val = pd.to_numeric(urban, errors="coerce")
    both = r_val.notna() & u_val.notna()
    return np.where(both, (r_val + u_val) / 2.0, np.where(r_val.notna(), r_val, u_val))


def derive_secc_indicators(
    frame: pd.DataFrame,
    options: Mapping[str, Any],
) -> tuple[pd.DataFrame, list[str], list[ValidationIssue]]:
    """Compute unified SECC consumption/poverty indicators, apply filters, and validate."""

    out = frame.copy()
    nan_series = pd.Series(np.nan, index=out.index)

    cons_r = out.get("secc_cons_pc_rural", nan_series)
    cons_u = out.get("secc_cons_pc_urban", nan_series)
    pov_r = out.get("secc_pov_rate_rural", nan_series)
    pov_u = out.get("secc_pov_rate_urban", nan_series)
    tend_r = out.get("secc_pov_rate_tend_rural", nan_series)
    tend_u = out.get("secc_pov_rate_tend_urban", nan_series)

    comb_cons = _combine_rural_urban(cons_r, cons_u)
    comb_pov_pct = _combine_rural_urban(pov_r, pov_u) * 100.0
    comb_tend_pct = _combine_rural_urban(tend_r, tend_u) * 100.0

    out["secc_cons_pc_combined"] = np.round(comb_cons, 2)
    out["secc_pov_rate_combined_pct"] = np.round(comb_pov_pct, 2)
    out["secc_pov_rate_tend_combined_pct"] = np.round(comb_tend_pct, 2)
    out["secc_poverty_tier"] = [_poverty_tier(v) for v in comb_tend_pct]

    for col in ("secc_cons_pc_rural", "secc_cons_rural", "secc_cons_pc_urban", "secc_cons_urban"):
        if col in out.columns:
            out[col] = pd.to_numeric(out[col], errors="coerce").round(2)
    for col in ("secc_pov_rate_rural", "secc_pov_rate_tend_rural", "secc_pov_rate_urban", "secc_pov_rate_tend_urban"):
        if col in out.columns:
            out[col] = pd.to_numeric(out[col], errors="coerce").round(4)

    sector = str(options.get("sector", "both")).strip().lower()
    detail = str(options.get("detail_level", "full")).strip().lower()
    if detail in {"compact", "summary"}:
        candidates = list(COMPACT_COLUMNS)
    elif detail == "raw":
        candidates = list(AGG_RULE_MAP.keys())
    else:
        candidates = list(SECC_COLUMN_META.keys())

    selected = []
    for col in candidates:
        if col not in out.columns:
            continue
        if sector == "rural" and col in URBAN_COLUMNS:
            continue
        if sector == "urban" and col in RURAL_COLUMNS:
            continue
        selected.append(col)

    issues: list[ValidationIssue] = []
    issues.extend(
        validate_numeric_range(
            out,
            columns=[c for c in ("secc_pov_rate_combined_pct", "secc_pov_rate_tend_combined_pct") if c in out.columns],
            minimum=0.0,
            maximum=100.0,
        )
    )
    if "secc_cons_pc_combined" in out.columns:
        issues.extend(validate_numeric_range(out, columns=["secc_cons_pc_combined"], minimum=0.0))
    return out, selected, issues


def secc_column_metadata(column_name: str) -> tuple[str | None, str | None]:
    """Return ASD-STE100 description and unit for one SECC consumption column."""

    return SECC_COLUMN_META.get(column_name, (None, None))
