"""2013 Economic Census indicators, filters, validation, and ASD-STE100 metadata.

This module processes Sixth Economic Census (2013; source: MoSPI via SHRUG v2.2)
non-farm firm and employment counts. It preserves all native fields (including SHRIC
industry codes) under ``detail_level='full'`` and computes clear livelihood
shares and enterprise activity tiers.
"""

from __future__ import annotations

import re
from typing import Any, Mapping, Sequence

import numpy as np
import pandas as pd

from utilities.pipelines.schema import ValidationIssue, coerce_bool, validate_numeric_range

SHRIC_COL_RE = re.compile(r"^ec13_(emp|count)_shric_(\d+)$")

SUMMARY_COLUMN_META: dict[str, tuple[str, str]] = {
    "ec13_emp_all": ("Total non-farm employment allocated to the unit (2013).", "count"),
    "ec13_count_all": ("Total count of non-farm enterprises allocated to the unit (2013).", "count"),
    "ec13_female_emp_share_pct": ("Share of female workers in total non-farm employment.", "percent"),
    "ec13_female_owner_share_pct": ("Share of enterprises owned by women.", "percent"),
    "ec13_hired_emp_share_pct": ("Share of hired workers in total non-farm employment.", "percent"),
    "ec13_private_emp_share_pct": ("Share of non-farm workers employed in private firms.", "percent"),
    "ec13_mean_firm_size": ("Average workers per non-farm enterprise.", "count"),
    "ec13_enterprise_tier": ("Non-farm enterprise intensity class from total employment (LOW, MEDIUM, HIGH).", "NA"),
}

CORE_NATIVE_DESCRIPTIONS: dict[str, str] = {
    "ec13_emp_f": "Female non-farm employment count (2013).",
    "ec13_emp_m": "Male non-farm employment count (2013).",
    "ec13_emp_hired": "Total hired non-farm employees (2013).",
    "ec13_emp_unhired": "Total non-hired family or owner workers (2013).",
    "ec13_emp_gov": "Employees in public-sector enterprises (2013).",
    "ec13_emp_priv": "Employees in private-sector enterprises (2013).",
    "ec13_emp_own_f": "Employees in female-owned enterprises (2013).",
    "ec13_emp_own_m": "Employees in male-owned enterprises (2013).",
    "ec13_emp_sc": "Employees in Scheduled Caste owned enterprises (2013).",
    "ec13_emp_st": "Employees in Scheduled Tribe owned enterprises (2013).",
    "ec13_emp_obc": "Employees in OBC owned enterprises (2013).",
    "ec13_count_gov": "Count of public-sector enterprises (2013).",
    "ec13_count_priv": "Count of private-sector enterprises (2013).",
    "ec13_count_own_f": "Count of female-owned enterprises (2013).",
    "ec13_count_own_m": "Count of male-owned enterprises (2013).",
    "ec13_count_size20": "Count of small enterprises with 20 or fewer workers (2013).",
    "ec13_count_size50": "Count of enterprises with 21 to 50 workers (2013).",
    "ec13_count_size100": "Count of enterprises with 51 to 100 workers (2013).",
    "ec13_count_size101": "Count of large enterprises with more than 100 workers (2013).",
}


def ec13_aggregation_rules(available_columns: Sequence[str]) -> dict[str, str]:
    """Map every user-facing Economic Census count column to allocated sum."""

    return {
        col: "sum"
        for col in available_columns
        if col.startswith("ec13_") and not col.startswith("_")
    }


def _enterprise_tier(emp: float) -> str | None:
    if np.isnan(emp):
        return None
    if emp < 25.0:
        return "LOW"
    if emp < 150.0:
        return "MEDIUM"
    return "HIGH"


def _safe_pct(numer: pd.Series, denom: pd.Series) -> np.ndarray:
    n = pd.to_numeric(numer, errors="coerce").to_numpy(dtype=np.float64)
    d = pd.to_numeric(denom, errors="coerce").to_numpy(dtype=np.float64)
    return np.round(np.where((d > 0) & ~np.isnan(n), np.clip((n / d) * 100.0, 0.0, 100.0), np.nan), 2)


def derive_ec13_indicators(
    frame: pd.DataFrame,
    options: Mapping[str, Any],
) -> tuple[pd.DataFrame, list[str], list[ValidationIssue]]:
    """Compute non-farm employment shares and firm-size indicators with validation."""

    out = frame.copy()
    nan_s = pd.Series(np.nan, index=out.index)
    emp_all = pd.to_numeric(out.get("ec13_emp_all", nan_s), errors="coerce")
    cnt_all = pd.to_numeric(out.get("ec13_count_all", nan_s), errors="coerce")

    derived = pd.DataFrame(
        {
            "ec13_female_emp_share_pct": _safe_pct(out.get("ec13_emp_f", nan_s), emp_all),
            "ec13_female_owner_share_pct": _safe_pct(out.get("ec13_count_own_f", nan_s), cnt_all),
            "ec13_hired_emp_share_pct": _safe_pct(out.get("ec13_emp_hired", nan_s), emp_all),
            "ec13_private_emp_share_pct": _safe_pct(out.get("ec13_emp_priv", nan_s), emp_all),
            "ec13_mean_firm_size": np.round(np.where((cnt_all > 0) & emp_all.notna(), emp_all / cnt_all, np.nan), 2),
            "ec13_enterprise_tier": [_enterprise_tier(v) for v in emp_all.to_numpy(dtype=np.float64)],
        },
        index=out.index,
    )
    out = pd.concat([out.drop(columns=[c for c in derived.columns if c in out.columns]), derived], axis=1)

    num_ec_cols = [c for c in out.columns if c.startswith("ec13_") and c != "ec13_enterprise_tier" and pd.api.types.is_numeric_dtype(out[c])]
    if num_ec_cols:
        out[num_ec_cols] = out[num_ec_cols].apply(pd.to_numeric, errors="coerce").round(2)

    summary_cols = [c for c in SUMMARY_COLUMN_META if c in out.columns]
    native_core = [c for c in out.columns if c.startswith("ec13_") and c not in SUMMARY_COLUMN_META and not SHRIC_COL_RE.match(c)]
    shric_cols = [c for c in out.columns if SHRIC_COL_RE.match(c)]

    detail = str(options.get("detail_level", "full")).strip().lower()
    include_shric = coerce_bool(options.get("include_industry_breakdown"), True)
    if detail in {"compact", "summary"}:
        selected = summary_cols
    elif detail == "raw":
        selected = [*[c for c in ("ec13_emp_all", "ec13_count_all") if c in out.columns], *native_core, *(shric_cols if include_shric else [])]
    else:
        selected = [*summary_cols, *native_core, *(shric_cols if include_shric else [])]

    issues = validate_numeric_range(
        out,
        columns=[c for c in ("ec13_emp_all", "ec13_count_all") if c in out.columns],
        minimum=0.0,
        allow_null=True,
    )
    return out, selected, issues


def ec13_column_metadata(column_name: str) -> tuple[str | None, str | None]:
    """Return ASD-STE100 description and unit for one 2013 Economic Census column."""

    if column_name in SUMMARY_COLUMN_META:
        return SUMMARY_COLUMN_META[column_name]
    if column_name in CORE_NATIVE_DESCRIPTIONS:
        return CORE_NATIVE_DESCRIPTIONS[column_name], "count"
    match = SHRIC_COL_RE.match(column_name)
    if match:
        kind, code = match.group(1), match.group(2)
        noun = "Non-farm employment" if kind == "emp" else "Non-farm enterprise count"
        return (f"{noun} in SHRIC industry group {code} (2013).", "count")
    if column_name.startswith("ec13_"):
        label = column_name.replace("ec13_", "").replace("_", " ")
        return (f"2013 Economic Census {label} count.", "count")
    return None, None
