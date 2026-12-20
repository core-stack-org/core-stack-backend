"""Pan-India NITI Aayog ABP District Development Profile & Cluster indicators.

Processes all 765 districts across India (660/660 matched across CoRE Stack's 26
states) covering 20 multi-ministry indicators (PMJAY, NFHS-5, RHS, UDISE+ with
corrected negative dropout polarity, SBM, JJM, CGWB groundwater recharge, Mission
Antyodaya micro-irrigation & FPO/PACS), Aspirational District flags (112 ADs),
embedded Aspirational Block summaries, state benchmark gaps, and Antyodaya-style
MiniBatchKMeans category and archetype clusters.
"""

from __future__ import annotations

from typing import Any, Mapping, Sequence

import pandas as pd

from utilities.pipelines.schema import ValidationIssue, coerce_bool, validate_numeric_range

DISTRICT_CATEGORY_CLUSTER_BASES: tuple[tuple[str, str, str], ...] = (
    ("district_overall_cat_value", "district_overall_cat_cluster", "district_overall"),
    ("pmjay_health_coverage_cat_value", "pmjay_health_coverage_cat_cluster", "pmjay_health_coverage"),
    ("maternal_child_nutrition_cat_value", "maternal_child_nutrition_cat_cluster", "maternal_child_nutrition"),
    ("public_health_infrastructure_cat_value", "public_health_infrastructure_cat_cluster", "public_health_infrastructure"),
    ("school_retention_equity_cat_value", "school_retention_equity_cat_cluster", "school_retention_equity"),
    ("rural_wash_water_cat_value", "rural_wash_water_cat_cluster", "rural_wash_water"),
    ("sustainable_agri_collectives_cat_value", "sustainable_agri_collectives_cat_cluster", "sustainable_agri_collectives"),
)

DISTRICT_COLUMN_META: dict[str, tuple[str, str]] = {
    "is_aspirational_district": ("Indicator equal to 1 if the district is a NITI Aayog Aspirational District (summed at state level).", "count"),
    "abp_block_count": ("Number of NITI Aayog Aspirational Blocks located in the district.", "count"),
    "abp_pvtg_block_count": ("Number of PVTG-designated Aspirational Blocks in the district.", "count"),
    "abp_mean_overall_index": ("Mean ABP scorecard cluster index (0-1) across Aspirational Blocks in the district.", "dimensionless"),
    "abp_mean_composite_score": ("Mean latest NITI Aayog Composite Score (0-100) across Aspirational Blocks in the district.", "dimensionless"),
    "abp_mean_composite_gain": ("Mean Baseline-to-March 2026 Composite Score gain across Aspirational Blocks in the district.", "dimensionless"),
    "district_overall_cat_value": ("Overall pan-India district development index across 6 categories (0-1, higher is better).", "dimensionless"),
    "district_overall_cat_cluster": ("Overall pan-India district development MiniBatchKMeans tier (LOW, MEDIUM, HIGH).", "NA"),
    "district_archetype_id": ("Multi-dimensional MiniBatchKMeans district archetype numeric ID (1-4).", "dimensionless"),
    "district_archetype_label": ("Interpretable 6-category district development archetype label.", "NA"),
    "pmjay_health_coverage_cat_value": ("PMJAY health protection category index (0-1, log-normalized).", "dimensionless"),
    "pmjay_health_coverage_cat_cluster": ("PMJAY health protection category cluster (LOW, MEDIUM, HIGH).", "NA"),
    "maternal_child_nutrition_cat_value": ("NFHS-5 maternal and child nutrition category index (0-1).", "dimensionless"),
    "maternal_child_nutrition_cat_cluster": ("NFHS-5 maternal and child nutrition category cluster (LOW, MEDIUM, HIGH).", "NA"),
    "public_health_infrastructure_cat_value": ("RHS public health infrastructure category index (0-1).", "dimensionless"),
    "public_health_infrastructure_cat_cluster": ("RHS public health infrastructure category cluster (LOW, MEDIUM, HIGH).", "NA"),
    "school_retention_equity_cat_value": ("UDISE+ school retention and equity category index (0-1, inverted dropout rates).", "dimensionless"),
    "school_retention_equity_cat_cluster": ("UDISE+ school retention and equity category cluster (LOW, MEDIUM, HIGH).", "NA"),
    "rural_wash_water_cat_value": ("Rural WASH and groundwater recharge category index (0-1).", "dimensionless"),
    "rural_wash_water_cat_cluster": ("Rural WASH and groundwater recharge category cluster (LOW, MEDIUM, HIGH).", "NA"),
    "sustainable_agri_collectives_cat_value": ("Micro-irrigation and farmer collectives category index (0-1).", "dimensionless"),
    "sustainable_agri_collectives_cat_cluster": ("Micro-irrigation and farmer collectives category cluster (LOW, MEDIUM, HIGH).", "NA"),
    "stunting_vs_state_pp": ("Child stunting advantage vs state average in percentage points (positive means lower stunting than state).", "percent"),
    "anaemia_vs_state_pp": ("Adolescent women anaemia advantage vs state average in percentage points (positive is better).", "percent"),
    "tap_water_vs_state_pp": ("Rural tap water coverage advantage vs state average in percentage points (positive is better).", "percent"),
    "sec_dropout_girls_vs_state_pp": ("Girls secondary dropout advantage vs state average in percentage points (positive means lower dropout).", "percent"),
    "pmjay_hospitals_empanelled": ("Hospitals empanelled under Ayushman Bharat PMJAY (2023).", "count"),
    "pmjay_ayushman_cards": ("Ayushman Bharat PMJAY cards created in the district (2023).", "count"),
    "pmjay_hospital_admissions": ("Authorised PMJAY hospital admissions in the district (2023).", "count"),
    "nfhs5_stunting_under5_pct": ("Children under 5 years who are stunted (height-for-age, NFHS-5 2019-21; lower is better).", "percent"),
    "nfhs5_public_inst_births_pct": ("Institutional births in a public facility (NFHS-5 2019-21).", "percent"),
    "nfhs5_anc_4plus_visits_pct": ("Mothers who received at least 4 antenatal care visits (NFHS-5 2019-21).", "percent"),
    "nfhs5_women_anaemia_15_19_pct": ("Women aged 15-19 years who are anaemic (NFHS-5 2019-21; lower is better).", "percent"),
    "rhs_functional_subcentres": ("Functional rural health sub-centres (RHS 2021).", "count"),
    "rhs_functional_phcs": ("Functional Primary Health Centres (PHCs, RHS 2021).", "count"),
    "udise_dropout_primary_girls_pct": ("Primary school dropout rate for girls (UDISE+ 2021-22; lower is better).", "percent"),
    "udise_dropout_primary_boys_pct": ("Primary school dropout rate for boys (UDISE+ 2021-22; lower is better).", "percent"),
    "udise_dropout_upper_primary_girls_pct": ("Upper primary school dropout rate for girls (UDISE+ 2021-22; lower is better).", "percent"),
    "udise_dropout_upper_primary_boys_pct": ("Upper primary school dropout rate for boys (UDISE+ 2021-22; lower is better).", "percent"),
    "udise_dropout_secondary_girls_pct": ("Secondary school dropout rate for girls (UDISE+ 2021-22; lower is better).", "percent"),
    "udise_dropout_secondary_boys_pct": ("Secondary school dropout rate for boys (UDISE+ 2021-22; lower is better).", "percent"),
    "sbm_odf_plus_villages": ("Villages declared ODF Plus under Swachh Bharat Mission (2023).", "count"),
    "jjm_tap_water_hh_pct": ("Rural households with functional tap water connection (JJM 2022).", "percent"),
    "cgwb_annual_gw_recharge_ham": ("Total annual groundwater recharge volume (CGWB 2022, hectare-metres).", "ha-m"),
    "ma_drip_sprinkler_farmers_pct": ("Share of farmers using drip or sprinkler micro-irrigation (Mission Antyodaya 2020).", "percent"),
    "ma_villages_fpo_pacs_pct": ("Share of villages with farmer collective FPOs or PACS (Mission Antyodaya 2020).", "percent"),
}

COMPACT_COLUMNS: tuple[str, ...] = (
    "is_aspirational_district", "abp_block_count", "abp_mean_composite_score",
    "district_overall_cat_value", "district_overall_cat_cluster", "district_archetype_label",
    "pmjay_health_coverage_cat_cluster", "maternal_child_nutrition_cat_cluster",
    "public_health_infrastructure_cat_cluster", "school_retention_equity_cat_cluster",
    "rural_wash_water_cat_cluster", "sustainable_agri_collectives_cat_cluster",
    "nfhs5_stunting_under5_pct", "nfhs5_women_anaemia_15_19_pct",
    "jjm_tap_water_hh_pct", "udise_dropout_secondary_girls_pct",
    "ma_drip_sprinkler_farmers_pct", "ma_villages_fpo_pacs_pct",
)

SUM_COLUMNS: frozenset[str] = frozenset({
    "is_aspirational_district", "abp_block_count", "abp_pvtg_block_count",
    "pmjay_hospitals_empanelled", "pmjay_ayushman_cards", "pmjay_hospital_admissions",
    "rhs_functional_subcentres", "rhs_functional_phcs",
    "sbm_odf_plus_villages", "cgwb_annual_gw_recharge_ham",
})

MODE_COLUMNS: frozenset[str] = frozenset({
    "district_archetype_label",
    *{pair[1] for pair in DISTRICT_CATEGORY_CLUSTER_BASES},
})


def district_profile_aggregation_rules(available_columns: Sequence[str]) -> dict[str, str]:
    """Return spatial aggregation rules for pan-India ABP district profile columns."""

    rules: dict[str, str] = {}
    for col in available_columns:
        if col not in DISTRICT_COLUMN_META and not col.endswith("_feat_value"):
            continue
        if col in SUM_COLUMNS:
            rules[col] = "sum"
        elif col in MODE_COLUMNS:
            rules[col] = "mode"
        else:
            rules[col] = "weighted_mean"
    return rules


def derive_abp_district_profile_indicators(
    frame: pd.DataFrame,
    options: Mapping[str, Any],
) -> tuple[pd.DataFrame, list[str], list[ValidationIssue]]:
    """Format, filter by detail level, and validate pan-India ABP district profile outputs."""

    out = frame.copy()
    for col in out.columns:
        if col.endswith("_cat_value") or col.endswith("_feat_value"):
            out[col] = pd.to_numeric(out[col], errors="coerce").round(4)
        elif col.endswith(("_pct", "_pp")):
            out[col] = pd.to_numeric(out[col], errors="coerce").round(2)
        elif col in SUM_COLUMNS:
            out[col] = pd.to_numeric(out[col], errors="coerce").round(2)

    detail = str(options.get("detail_level", "full")).strip().lower()
    include_feats = coerce_bool(options.get("include_feature_scores"), False)
    include_bench = coerce_bool(options.get("include_state_benchmarks"), True)

    if detail in {"compact", "summary"}:
        candidates = list(COMPACT_COLUMNS)
    elif detail in {"clusters", "clusters_only"}:
        candidates = [
            "is_aspirational_district", "abp_block_count", "abp_pvtg_block_count",
            "district_overall_cat_value", "district_overall_cat_cluster",
            "district_archetype_id", "district_archetype_label",
            *[c for pair in DISTRICT_CATEGORY_CLUSTER_BASES[1:] for c in (pair[0], pair[1])],
        ]
    elif detail == "raw":
        candidates = [
            c for c in DISTRICT_COLUMN_META
            if not c.endswith("_cat_value") and not c.endswith("_cat_cluster") and not c.startswith("district_archetype")
        ]
    else:
        candidates = list(DISTRICT_COLUMN_META.keys())
        if include_feats:
            candidates.extend(sorted(c for c in out.columns if c.endswith("_feat_value")))

    if not include_bench:
        candidates = [c for c in candidates if not c.endswith("_vs_state_pp")]

    selected = [c for c in candidates if c in out.columns]
    issues: list[ValidationIssue] = []
    cat_cols = [c for c in selected if c.endswith("_cat_value")]
    if cat_cols:
        issues.extend(validate_numeric_range(out, columns=cat_cols, minimum=0.0, maximum=1.0))
    pct_cols = [c for c in selected if c.endswith("_pct")]
    if pct_cols:
        issues.extend(validate_numeric_range(out, columns=pct_cols, minimum=0.0, maximum=100.0))
    return out, selected, issues


def district_profile_column_metadata(column_name: str) -> tuple[str | None, str | None]:
    """Return ASD-STE100 description and unit for one ABP district profile column."""

    if column_name in DISTRICT_COLUMN_META:
        return DISTRICT_COLUMN_META[column_name]
    if column_name.endswith("_feat_value"):
        base = column_name[: -len("_feat_value")]
        return (f"Normalized (0-1) MiniBatchKMeans feature score derived from {base}.", "dimensionless")
    return (None, None)
