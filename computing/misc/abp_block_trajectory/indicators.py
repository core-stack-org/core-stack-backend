"""Aspirational Blocks Programme (ABP) Quarterly Trajectory & Delta Ranking indicators.

Processes 14 quarters (Baseline March 2023 through June 2026) of block-level KPIs,
13 quarters of official NITI Aayog Composite Scores, 12 quarters of Delta Ranks
and Zones (Zone1-Zone6), fiscal-year-consistent KPI gains (avoiding April 1 annual
reset artifacts), OLS velocity slopes, and Antyodaya-style MiniBatchKMeans momentum
and archetype clusters across all 513 Aspirational Blocks.
"""

from __future__ import annotations

from typing import Any, Mapping, Sequence

import pandas as pd

from utilities.pipelines.schema import ValidationIssue, coerce_bool, validate_numeric_range

TRAJECTORY_CATEGORY_CLUSTER_BASES: tuple[tuple[str, str, str], ...] = (
    ("trajectory_overall_cat_value", "trajectory_overall_cat_cluster", "trajectory_overall"),
    ("cs_level_cat_value", "cs_level_cat_cluster", "cs_level"),
    ("cs_momentum_cat_value", "cs_momentum_cat_cluster", "cs_momentum"),
    ("rank_consistency_cat_value", "rank_consistency_cat_cluster", "rank_consistency"),
    ("kpi_improvement_breadth_cat_value", "kpi_improvement_breadth_cat_cluster", "kpi_improvement_breadth"),
)

QUARTER_CS_COLUMNS: tuple[str, ...] = (
    "cs_2023_03", "cs_2023_06", "cs_2023_09", "cs_2023_12",
    "cs_2024_03", "cs_2024_06", "cs_2024_09", "cs_2024_12",
    "cs_2025_03", "cs_2025_03_updated", "cs_2025_06", "cs_2025_09", "cs_2025_12", "cs_2026_03",
)

QUARTER_DELTA_COLUMNS: tuple[str, ...] = (
    "delta_2024_09", "delta_2024_12", "delta_2025_03",
    "delta_2025_06", "delta_2025_09", "delta_2025_12", "delta_2026_03",
)

QUARTER_RANK_COLUMNS: tuple[str, ...] = (
    "rank_2023_06", "rank_2023_09", "rank_2023_12", "rank_2024_03",
    "rank_2024_06", "rank_2024_09", "rank_2024_12", "rank_2025_03",
    "rank_2025_06", "rank_2025_09", "rank_2025_12", "rank_2026_03",
)

SUMMARY_COLUMN_META: dict[str, tuple[str, str]] = {
    "zone_name": ("NITI Aayog ABP peer ranking zone (Zone1 to Zone6).", "NA"),
    "trajectory_overall_cat_value": ("Overall ABP progress and momentum index (0-1, higher is better).", "dimensionless"),
    "trajectory_overall_cat_cluster": ("Overall ABP progress and momentum cluster (LOW, MEDIUM, HIGH).", "NA"),
    "trajectory_archetype_id": ("Multi-dimensional MiniBatchKMeans trajectory archetype ID (1-4).", "dimensionless"),
    "trajectory_archetype_label": ("Actionable momentum archetype (ACCELERATING_LEADER, RAPID_CATCHUP_IMPROVER, STEADY_MID_PERFORMER, HIGH_PRIORITY_STAGNANT).", "NA"),
    "cs_level_cat_value": ("Current Composite Score level normalized index (0-1).", "dimensionless"),
    "cs_level_cat_cluster": ("Current Composite Score level cluster (LOW, MEDIUM, HIGH).", "NA"),
    "cs_momentum_cat_value": ("Composite Score gain and OLS velocity index (0-1).", "dimensionless"),
    "cs_momentum_cat_cluster": ("Composite Score momentum cluster (LOW, MEDIUM, HIGH).", "NA"),
    "rank_consistency_cat_value": ("Ranking consistency index from inverse median rank and Top-100 quarters (0-1).", "dimensionless"),
    "rank_consistency_cat_cluster": ("Ranking consistency cluster (LOW, MEDIUM, HIGH).", "NA"),
    "kpi_improvement_breadth_cat_value": ("Share and average magnitude of improving KPIs since baseline (0-1).", "dimensionless"),
    "kpi_improvement_breadth_cat_cluster": ("KPI improvement breadth cluster (LOW, MEDIUM, HIGH).", "NA"),
    "cs_quarters_observed": ("Count of quarters with an official NITI Aayog Composite Score (max 13).", "count"),
    "cs_baseline": ("Earliest observed official NITI Aayog Composite Score (March 2023 baseline, 0-100).", "dimensionless"),
    "cs_latest": ("Latest observed official NITI Aayog Composite Score (March 2026, 0-100).", "dimensionless"),
    "cs_total_gain": ("Total change in official Composite Score from baseline to latest quarter.", "dimensionless"),
    "cs_fy25_26_gain": ("FY 2025-26 Composite Score change (March 2026 minus updated March 2025).", "dimensionless"),
    "cs_latest_delta": ("Latest official quarterly Delta Score (March 2026 vs December 2025).", "dimensionless"),
    "cs_ols_slope_per_year": ("Ordinary least-squares annual trend slope of Composite Score (points/year on 0-100 scale).", "dimensionless"),
    "cs_mean": ("Mean official Composite Score across all observed quarters.", "dimensionless"),
    "cs_min": ("Minimum official Composite Score across all observed quarters.", "dimensionless"),
    "cs_max": ("Maximum official Composite Score across all observed quarters.", "dimensionless"),
    "cs_volatility_sd": ("Standard deviation of quarterly Composite Scores (stability indicator).", "dimensionless"),
    "quarters_ranked": ("Count of quarters with an official NITI Aayog Overall Delta Rank (max 12).", "count"),
    "rank_first": ("Earliest observed Overall Delta Rank (lower is better).", "dimensionless"),
    "rank_latest": ("Latest observed Overall Delta Rank (March 2026; lower is better).", "dimensionless"),
    "rank_net_improvement": ("Net rank places gained (first rank minus latest rank; positive is improvement).", "dimensionless"),
    "rank_best": ("Best (lowest numeric) Overall Delta Rank achieved across all quarters.", "dimensionless"),
    "rank_worst": ("Worst (highest numeric) Overall Delta Rank recorded across all quarters.", "dimensionless"),
    "rank_median": ("Median Overall Delta Rank across all ranked quarters.", "dimensionless"),
    "quarters_in_top_50": ("Number of quarters the block ranked inside the national Top 50.", "count"),
    "quarters_in_top_100": ("Number of quarters the block ranked inside the national Top 100.", "count"),
    "kpis_improved_count": ("Count of KPIs showing positive signed improvement from Baseline to March 2026.", "count"),
    "kpis_regressed_count": ("Count of KPIs showing signed regression from Baseline to March 2026.", "count"),
    "kpis_improved_share_pct": ("Share of comparable KPIs improving from Baseline to March 2026.", "percent"),
    "overall_mean_fy_gain_pp": ("Average signed percentage-point gain across all 5 themes (Baseline to March 2026).", "percent"),
    "health_nutrition_mean_fy_gain_pp": ("Mean signed gain across Health and Nutrition KPIs (Baseline to March 2026).", "percent"),
    "education_mean_fy_gain_pp": ("Mean signed gain across Education KPIs (Baseline to March 2026).", "percent"),
    "agriculture_water_mean_fy_gain_pp": ("Mean signed gain across Agriculture and Water KPIs (Baseline to March 2026).", "percent"),
    "basic_infrastructure_mean_fy_gain_pp": ("Mean signed gain across Basic Infrastructure KPIs (Baseline to March 2026).", "percent"),
    "social_financial_mean_fy_gain_pp": ("Mean signed gain across Financial Inclusion KPIs (Baseline to March 2026).", "percent"),
    "tap_water_hh_pct_yoy_jun26_pp": ("Year-over-year Q1 tap water connection change (June 2026 minus June 2025).", "percent"),
    "tb_treatment_success_pct_yoy_jun26_pp": ("Year-over-year Q1 TB treatment success change (June 2026 minus June 2025).", "percent"),
    "bharatnet_live_gp_pct_yoy_jun26_pp": ("Year-over-year Q1 Live BharatNet GP change (June 2026 minus June 2025).", "percent"),
    "nqas_certified_pct_yoy_jun26_pp": ("Year-over-year Q1 NQAS facility certification change (June 2026 minus June 2025).", "percent"),
}

COMPACT_COLUMNS: tuple[str, ...] = (
    "zone_name",
    "trajectory_overall_cat_value", "trajectory_overall_cat_cluster", "trajectory_archetype_label",
    "cs_level_cat_cluster", "cs_momentum_cat_cluster", "rank_consistency_cat_cluster",
    "kpi_improvement_breadth_cat_cluster",
    "cs_baseline", "cs_latest", "cs_total_gain", "cs_ols_slope_per_year", "cs_latest_delta",
    "rank_latest", "rank_best", "rank_median", "quarters_in_top_100",
    "kpis_improved_share_pct", "overall_mean_fy_gain_pp",
)

MODE_COLUMNS: frozenset[str] = frozenset({
    "zone_name", "trajectory_archetype_label",
    *{pair[1] for pair in TRAJECTORY_CATEGORY_CLUSTER_BASES},
})


def trajectory_aggregation_rules(available_columns: Sequence[str]) -> dict[str, str]:
    """Return spatial aggregation rules for ABP quarterly trajectory columns."""

    rules: dict[str, str] = {}
    for col in available_columns:
        if col in {"block_lgd_code", "state_lgd_code", "district_lgd_code", "state_name_abp", "district_name_abp", "block_name_abp"}:
            continue
        if col in MODE_COLUMNS:
            rules[col] = "mode"
        elif col in {"cs_min", "rank_best"}:
            rules[col] = "min"
        elif col in {"cs_max", "rank_worst"}:
            rules[col] = "max"
        else:
            rules[col] = "weighted_mean"
    return rules


def _filter_quarter_cols(cols: Sequence[str], quarters_opt: Any) -> list[str]:
    if not quarters_opt or str(quarters_opt).strip().lower() in {"", "all"}:
        return list(cols)
    q_text = str(quarters_opt).strip().lower()
    if q_text == "latest":
        return [cols[-1]] if cols else []
    fy_map = {
        "2023-24": ("2023_03", "2023_06", "2023_09", "2023_12", "2024_03"),
        "2024-25": ("2024_06", "2024_09", "2024_12", "2025_03"),
        "2025-26": ("2025_06", "2025_09", "2025_12", "2026_03"),
    }
    if q_text in fy_map:
        tags = fy_map[q_text]
        return [c for c in cols if any(t in c for t in tags)]
    tokens = [t.strip().replace("-", "_") for t in q_text.split(",") if t.strip()]
    return [c for c in cols if any(t in c for t in tokens)]


def derive_abp_block_trajectory_indicators(
    frame: pd.DataFrame,
    options: Mapping[str, Any],
) -> tuple[pd.DataFrame, list[str], list[ValidationIssue]]:
    """Format, slice quarters/deltas, and validate ABP longitudinal trajectory outputs."""

    out = frame.copy()
    for col in out.columns:
        if col.endswith("_cat_value"):
            out[col] = pd.to_numeric(out[col], errors="coerce").round(4)
        elif col.startswith(("cs_", "delta_")) and not col.endswith(("_cluster", "_observed")):
            out[col] = pd.to_numeric(out[col], errors="coerce").round(3)
        elif col.endswith(("_pp", "_pct")):
            out[col] = pd.to_numeric(out[col], errors="coerce").round(2)
        elif col.startswith("rank_") and col != "rank_consistency_cat_cluster":
            out[col] = pd.to_numeric(out[col], errors="coerce").round(1)

    detail = str(options.get("detail_level", "full")).strip().lower()
    quarters_opt = options.get("quarters")
    include_series = coerce_bool(options.get("include_quarterly_series"), True)
    include_kpi_deltas = coerce_bool(options.get("include_kpi_deltas"), False)

    if detail in {"compact", "summary"}:
        candidates = list(COMPACT_COLUMNS)
    elif detail == "raw":
        candidates = [
            "zone_name",
            *_filter_quarter_cols(QUARTER_CS_COLUMNS, quarters_opt),
            *_filter_quarter_cols(QUARTER_DELTA_COLUMNS, quarters_opt),
            *_filter_quarter_cols(QUARTER_RANK_COLUMNS, quarters_opt),
        ]
    else:
        candidates = list(SUMMARY_COLUMN_META.keys())
        if include_series:
            candidates.extend(_filter_quarter_cols(QUARTER_CS_COLUMNS, quarters_opt))
            candidates.extend(_filter_quarter_cols(QUARTER_DELTA_COLUMNS, quarters_opt))
            candidates.extend(_filter_quarter_cols(QUARTER_RANK_COLUMNS, quarters_opt))
        if include_kpi_deltas:
            candidates.extend(sorted(c for c in out.columns if c.endswith(("_fy_gain_pp", "_fy_growth_pct"))))

    selected = [c for c in dict.fromkeys(candidates) if c in out.columns]
    issues: list[ValidationIssue] = []
    cat_cols = [c for c in selected if c.endswith("_cat_value")]
    if cat_cols:
        issues.extend(validate_numeric_range(out, columns=cat_cols, minimum=0.0, maximum=1.0))
    if "cs_latest" in selected:
        issues.extend(validate_numeric_range(out, columns=["cs_latest"], minimum=0.0, maximum=100.0))
    return out, selected, issues


def trajectory_column_metadata(column_name: str) -> tuple[str | None, str | None]:
    """Return ASD-STE100 description and unit for one ABP trajectory column."""

    if column_name in SUMMARY_COLUMN_META:
        return SUMMARY_COLUMN_META[column_name]
    if column_name.startswith("cs_20"):
        return (f"Official NITI Aayog Composite Score for quarter {column_name[3:].replace('_', '-')} (0-100).", "dimensionless")
    if column_name.startswith("delta_20"):
        return (f"Official quarterly Composite Score Delta for quarter {column_name[6:].replace('_', '-')}.", "dimensionless")
    if column_name.startswith("rank_20"):
        return (f"Official NITI Aayog Overall Delta Rank for quarter {column_name[5:].replace('_', '-')} (lower is better).", "dimensionless")
    if column_name.endswith("_fy_gain_pp"):
        base = column_name[: -len("_fy_gain_pp")]
        return (f"Signed full-FY percentage-point improvement for {base} (Baseline Mar 2023 to Mar 2026).", "percent")
    if column_name.endswith("_fy_growth_pct"):
        base = column_name[: -len("_fy_growth_pct")]
        return (f"Percentage growth in {base} from Baseline Mar 2023 to Mar 2026.", "percent")
    return (None, None)
