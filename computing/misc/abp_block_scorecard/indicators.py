"""Aspirational Blocks Programme (ABP) Block Scorecard & Cluster indicators.

Processes all 513 NITI Aayog Aspirational Blocks (canonical FY 2025-26 March 2026
full-year snapshot + June 2026 Q1 freshness + structural block KPIs + state/India
benchmarks) with Antyodaya-style 2-stage MiniBatchKMeans clusters across 11 domain
sub-categories, 5 official NITI Aayog themes, overall weighted scorecard index,
and 4 multi-dimensional block development archetypes.
"""

from __future__ import annotations

from typing import Any, Mapping, Sequence

import pandas as pd

from utilities.pipelines.schema import ValidationIssue, coerce_bool, validate_numeric_range

THEME_GROUPS: dict[str, tuple[str, ...]] = {
    "health_nutrition": (
        "theme_health_nutrition_cat_value", "theme_health_nutrition_cat_cluster",
        "maternal_newborn_health_cat_value", "maternal_newborn_health_cat_cluster",
        "preventive_facility_health_cat_value", "preventive_facility_health_cat_cluster",
        "child_nutrition_icds_cat_value", "child_nutrition_icds_cat_cluster",
        "anc_first_trimester_pct", "institutional_delivery_pct", "low_birth_weight_pct",
        "nqas_certified_pct", "hypertension_screened_pct", "diabetes_screened_pct",
        "tb_treatment_success_pct", "tb_treatment_success_pct_jun26",
        "pregnant_women_snp_pct", "children_snp_pct", "awc_measurement_eff_pct",
        "sam_under5_pct", "mam_under5_pct", "awc_functional_toilets_pct", "awc_drinking_water_pct",
    ),
    "education": (
        "theme_education_cat_value", "theme_education_cat_cluster",
        "school_transition_cat_value", "school_transition_cat_cluster",
        "school_infrastructure_cat_value", "school_infrastructure_cat_cluster",
        "board_learning_outcomes_cat_value", "board_learning_outcomes_cat_cluster",
        "boys_trans_up_sec_pct", "girls_trans_up_sec_pct",
        "boys_trans_sec_hs_pct", "girls_trans_sec_hs_pct",
        "elem_schools_ptr_le30_pct", "schools_girls_toilet_pct", "schools_cwsn_teachers_pct",
        "boys_class10_60pct_plus", "girls_class10_60pct_plus",
        "boys_class12_60pct_plus", "girls_class12_60pct_plus",
    ),
    "agriculture_water": (
        "theme_agriculture_water_cat_value", "theme_agriculture_water_cat_cluster",
        "agri_livestock_services_cat_value", "agri_livestock_services_cat_cluster",
        "groundwater_sustainability_cat_value", "groundwater_sustainability_cat_cluster",
        "fpo_formed_pct", "soil_health_cards_pct", "pm_kisan_aepb_pct",
        "bovine_fmd_vaccination_pct", "gw_extraction_stage_pct",
    ),
    "basic_infrastructure": (
        "theme_basic_infrastructure_cat_value", "theme_basic_infrastructure_cat_cluster",
        "wash_housing_cat_value", "wash_housing_cat_cluster",
        "rural_digital_bharatnet_cat_value", "rural_digital_bharatnet_cat_cluster",
        "tap_water_hh_pct", "tap_water_hh_pct_jun26", "odf_plus_villages_pct",
        "pmayg_houses_pct", "bharatnet_gp_pct", "bharatnet_live_gp_pct", "bharatnet_live_gp_pct_jun26",
    ),
    "social_financial": (
        "theme_social_financial_cat_value", "theme_social_financial_cat_cluster",
        "shg_financial_inclusion_cat_value", "shg_financial_inclusion_cat_cluster",
        "shg_hh_added", "shg_hh_per_village", "shg_revolving_fund_pct",
        "banking_touchpoints", "banking_touchpoints_per_gp", "pmgdisha_gp_certified_pct",
    ),
}

SCORECARD_CATEGORY_CLUSTER_BASES: tuple[tuple[str, str, str], ...] = (
    ("abp_overall_cat_value", "abp_overall_cat_cluster", "abp_overall"),
    ("theme_health_nutrition_cat_value", "theme_health_nutrition_cat_cluster", "theme_health_nutrition"),
    ("theme_education_cat_value", "theme_education_cat_cluster", "theme_education"),
    ("theme_agriculture_water_cat_value", "theme_agriculture_water_cat_cluster", "theme_agriculture_water"),
    ("theme_basic_infrastructure_cat_value", "theme_basic_infrastructure_cat_cluster", "theme_basic_infrastructure"),
    ("theme_social_financial_cat_value", "theme_social_financial_cat_cluster", "theme_social_financial"),
    ("maternal_newborn_health_cat_value", "maternal_newborn_health_cat_cluster", "maternal_newborn_health"),
    ("preventive_facility_health_cat_value", "preventive_facility_health_cat_cluster", "preventive_facility_health"),
    ("child_nutrition_icds_cat_value", "child_nutrition_icds_cat_cluster", "child_nutrition_icds"),
    ("school_transition_cat_value", "school_transition_cat_cluster", "school_transition"),
    ("school_infrastructure_cat_value", "school_infrastructure_cat_cluster", "school_infrastructure"),
    ("board_learning_outcomes_cat_value", "board_learning_outcomes_cat_cluster", "board_learning_outcomes"),
    ("agri_livestock_services_cat_value", "agri_livestock_services_cat_cluster", "agri_livestock_services"),
    ("groundwater_sustainability_cat_value", "groundwater_sustainability_cat_cluster", "groundwater_sustainability"),
    ("wash_housing_cat_value", "wash_housing_cat_cluster", "wash_housing"),
    ("rural_digital_bharatnet_cat_value", "rural_digital_bharatnet_cat_cluster", "rural_digital_bharatnet"),
    ("shg_financial_inclusion_cat_value", "shg_financial_inclusion_cat_cluster", "shg_financial_inclusion"),
)

SCORECARD_COLUMN_META: dict[str, tuple[str, str]] = {
    "abp_block_type": ("NITI Aayog Aspirational Block designation (PVTG or Others).", "NA"),
    "abp_is_pvtg": ("Indicator equal to 1 if the block is a PVTG Aspirational Block (summed at higher rollups).", "count"),
    "abp_zone_name": ("NITI Aayog ABP geographical peer zone (Zone1 to Zone6).", "NA"),
    "abp_overall_cat_value": ("Overall NITI theme-weighted ABP scorecard index (0-1, higher is better).", "dimensionless"),
    "abp_overall_cat_cluster": ("Overall ABP scorecard MiniBatchKMeans performance tier (LOW, MEDIUM, HIGH).", "NA"),
    "abp_archetype_id": ("Multi-dimensional MiniBatchKMeans block archetype numeric ID (1-4).", "dimensionless"),
    "abp_archetype_label": ("Interpretable 5-theme block development archetype label.", "NA"),
    "abp_strongest_theme": ("Highest-scoring NITI Aayog theme inside the block.", "NA"),
    "abp_weakest_theme": ("Lowest-scoring NITI Aayog theme inside the block (priority intervention theme).", "NA"),
    "theme_health_nutrition_cat_value": ("Health and Nutrition theme composite index (0-1, MiniBatchKMeans).", "dimensionless"),
    "theme_health_nutrition_cat_cluster": ("Health and Nutrition theme cluster (LOW, MEDIUM, HIGH).", "NA"),
    "theme_education_cat_value": ("Education theme composite index (0-1, MiniBatchKMeans).", "dimensionless"),
    "theme_education_cat_cluster": ("Education theme cluster (LOW, MEDIUM, HIGH).", "NA"),
    "theme_agriculture_water_cat_value": ("Agriculture and Water Resources theme composite index (0-1, MiniBatchKMeans).", "dimensionless"),
    "theme_agriculture_water_cat_cluster": ("Agriculture and Water Resources theme cluster (LOW, MEDIUM, HIGH).", "NA"),
    "theme_basic_infrastructure_cat_value": ("Basic Infrastructure theme composite index (0-1, MiniBatchKMeans).", "dimensionless"),
    "theme_basic_infrastructure_cat_cluster": ("Basic Infrastructure theme cluster (LOW, MEDIUM, HIGH).", "NA"),
    "theme_social_financial_cat_value": ("Financial Inclusion and Social Development theme index (0-1, MiniBatchKMeans).", "dimensionless"),
    "theme_social_financial_cat_cluster": ("Financial Inclusion and Social Development theme cluster (LOW, MEDIUM, HIGH).", "NA"),
    "maternal_newborn_health_cat_value": ("Maternal and Newborn Health sub-category index (0-1).", "dimensionless"),
    "maternal_newborn_health_cat_cluster": ("Maternal and Newborn Health sub-category cluster (LOW, MEDIUM, HIGH).", "NA"),
    "preventive_facility_health_cat_value": ("Preventive and Facility Health sub-category index (0-1).", "dimensionless"),
    "preventive_facility_health_cat_cluster": ("Preventive and Facility Health sub-category cluster (LOW, MEDIUM, HIGH).", "NA"),
    "child_nutrition_icds_cat_value": ("Child and Maternal Nutrition (ICDS) sub-category index (0-1).", "dimensionless"),
    "child_nutrition_icds_cat_cluster": ("Child and Maternal Nutrition (ICDS) sub-category cluster (LOW, MEDIUM, HIGH).", "NA"),
    "school_transition_cat_value": ("School Transition and Retention sub-category index (0-1).", "dimensionless"),
    "school_transition_cat_cluster": ("School Transition and Retention sub-category cluster (LOW, MEDIUM, HIGH).", "NA"),
    "school_infrastructure_cat_value": ("School Infrastructure and Quality sub-category index (0-1).", "dimensionless"),
    "school_infrastructure_cat_cluster": ("School Infrastructure and Quality sub-category cluster (LOW, MEDIUM, HIGH).", "NA"),
    "board_learning_outcomes_cat_value": ("Class X and XII Board Learning Outcomes sub-category index (0-1).", "dimensionless"),
    "board_learning_outcomes_cat_cluster": ("Board Learning Outcomes sub-category cluster (LOW, MEDIUM, HIGH).", "NA"),
    "agri_livestock_services_cat_value": ("Agriculture and Livestock Services sub-category index (0-1).", "dimensionless"),
    "agri_livestock_services_cat_cluster": ("Agriculture and Livestock Services sub-category cluster (LOW, MEDIUM, HIGH).", "NA"),
    "groundwater_sustainability_cat_value": ("Groundwater Sustainability index (0-1, inverted stage of groundwater extraction).", "dimensionless"),
    "groundwater_sustainability_cat_cluster": ("Groundwater Sustainability cluster (LOW=high stress, HIGH=sustainable).", "NA"),
    "wash_housing_cat_value": ("Rural WASH and PMAY-G Housing sub-category index (0-1).", "dimensionless"),
    "wash_housing_cat_cluster": ("Rural WASH and PMAY-G Housing sub-category cluster (LOW, MEDIUM, HIGH).", "NA"),
    "rural_digital_bharatnet_cat_value": ("Rural Digital Connectivity (BharatNet) sub-category index (0-1).", "dimensionless"),
    "rural_digital_bharatnet_cat_cluster": ("Rural Digital Connectivity sub-category cluster (LOW, MEDIUM, HIGH).", "NA"),
    "shg_financial_inclusion_cat_value": ("SHG and Financial Inclusion sub-category index (0-1, density-normalized).", "dimensionless"),
    "shg_financial_inclusion_cat_cluster": ("SHG and Financial Inclusion sub-category cluster (LOW, MEDIUM, HIGH).", "NA"),
    "kpis_above_state_avg": ("Count of active KPIs where the block meets or outperforms its state average.", "count"),
    "kpis_above_state_avg_pct": ("Share of comparable KPIs where the block meets or outperforms its state average.", "percent"),
    "kpis_above_india_avg": ("Count of active KPIs where the block meets or outperforms the national benchmark.", "count"),
    "kpis_above_india_avg_pct": ("Share of comparable KPIs where the block meets or outperforms the national benchmark.", "percent"),
    "kpis_saturated_95pct_count": ("Count of positive percentage KPIs at or above 95% saturation.", "count"),
    "number_of_schools": ("Total number of schools reported in the block header profile.", "count"),
    "number_of_anganwadi_centers": ("Total number of Anganwadi Centres reported in the block header profile.", "count"),
    "number_of_villages": ("Total number of villages reported in the block header profile.", "count"),
    "number_of_gram_panchayats": ("Total number of Gram Panchayats reported in the block header profile.", "count"),
    "schools_per_village": ("Ratio of reported schools to villages in the block.", "dimensionless"),
    "awc_per_village": ("Ratio of reported Anganwadi Centres to villages in the block.", "dimensionless"),
    "anc_first_trimester_pct": ("Pregnant women registered for antenatal care (ANC) within the first trimester (Mar 2026).", "percent"),
    "institutional_delivery_pct": ("Institutional deliveries against total reported deliveries (Mar 2026).", "percent"),
    "low_birth_weight_pct": ("Low-birth-weight babies under 2500g (Mar 2026; lower is better).", "percent"),
    "nqas_certified_pct": ("Health facilities in the block certified under NQAS (Mar 2026).", "percent"),
    "hypertension_screened_pct": ("Target population screened for hypertension in FY 2025-26 (Mar 2026).", "percent"),
    "diabetes_screened_pct": ("Target population screened for diabetes in FY 2025-26 (Mar 2026).", "percent"),
    "tb_treatment_success_pct": ("Notified tuberculosis (TB) cases treated successfully (Mar 2026).", "percent"),
    "tb_treatment_success_pct_jun26": ("Latest Q1 June 2026 TB treatment success rate.", "percent"),
    "pregnant_women_snp_pct": ("Pregnant women regularly taking ICDS Supplementary Nutrition (Mar 2026).", "percent"),
    "children_snp_pct": ("Children aged 6 months to 6 years regularly taking ICDS Supplementary Nutrition (Mar 2026).", "percent"),
    "awc_measurement_eff_pct": ("Measurement efficiency of children enrolled at Anganwadi Centres (Mar 2026).", "percent"),
    "sam_under5_pct": ("Children under 5 years with Severe Acute Malnutrition (SAM, Mar 2026; lower is better).", "percent"),
    "mam_under5_pct": ("Children under 5 years with Moderate Acute Malnutrition (MAM, Mar 2026; lower is better).", "percent"),
    "awc_functional_toilets_pct": ("Operational Anganwadi Centres with functional toilets (Mar 2026).", "percent"),
    "awc_drinking_water_pct": ("Operational Anganwadi Centres with drinking water facilities (Mar 2026).", "percent"),
    "boys_trans_up_sec_pct": ("Boys transitioned from Upper Primary to Secondary school (Mar 2026).", "percent"),
    "girls_trans_up_sec_pct": ("Girls transitioned from Upper Primary to Secondary school (Mar 2026).", "percent"),
    "boys_trans_sec_hs_pct": ("Boys transitioned from Secondary to Higher Secondary school (Mar 2026).", "percent"),
    "girls_trans_sec_hs_pct": ("Girls transitioned from Secondary to Higher Secondary school (Mar 2026).", "percent"),
    "elem_schools_ptr_le30_pct": ("Elementary schools with pupil-teacher ratio (PTR) at or below 30 (Mar 2026).", "percent"),
    "schools_girls_toilet_pct": ("Schools with adequate functional girls' toilet facilities (Mar 2026).", "percent"),
    "schools_cwsn_teachers_pct": ("Schools with trained teachers for Children with Special Needs (CwSN, Mar 2026).", "percent"),
    "boys_class10_60pct_plus": ("Boys scoring 60% and above in Class X board exams (Mar 2026).", "percent"),
    "girls_class10_60pct_plus": ("Girls scoring 60% and above in Class X board exams (Mar 2026).", "percent"),
    "boys_class12_60pct_plus": ("Boys scoring 60% and above in Class XII board exams (Mar 2026).", "percent"),
    "girls_class12_60pct_plus": ("Girls scoring 60% and above in Class XII board exams (Mar 2026).", "percent"),
    "fpo_formed_pct": ("Farmer Producer Organisations (FPOs) formed against sanctioned target (Mar 2026).", "percent"),
    "soil_health_cards_pct": ("Soil Health Cards generated against soil sample collection target (Mar 2026).", "percent"),
    "pm_kisan_aepb_pct": ("PM-KISAN beneficiaries with land details and Aadhaar-enabled payment bridge seeded (Mar 2026).", "percent"),
    "bovine_fmd_vaccination_pct": ("Bovine animals vaccinated against Foot-and-Mouth Disease (FMD, Mar 2026).", "percent"),
    "gw_extraction_stage_pct": ("Stage of Groundwater Extraction in percent (Mar 2026; lower is more sustainable).", "percent"),
    "tap_water_hh_pct": ("Rural households with functional tap water connections (JJM, Mar 2026).", "percent"),
    "tap_water_hh_pct_jun26": ("Latest Q1 June 2026 rural households with functional tap water connections.", "percent"),
    "odf_plus_villages_pct": ("Villages declared Open Defecation Free (ODF) Plus (Mar 2026).", "percent"),
    "pmayg_houses_pct": ("Households constructed under PMAY-G against cumulative target (Mar 2026).", "percent"),
    "bharatnet_gp_pct": ("Gram Panchayats covered by BharatNet optical fibre (Mar 2026).", "percent"),
    "bharatnet_live_gp_pct": ("Gram Panchayats with live active BharatNet connection (Mar 2026).", "percent"),
    "bharatnet_live_gp_pct_jun26": ("Latest Q1 June 2026 Gram Panchayats with live BharatNet connection.", "percent"),
    "shg_hh_added": ("Total eligible rural households mobilised into Self-Help Groups (Mar 2026).", "count"),
    "shg_hh_per_village": ("Eligible households mobilised into SHGs per village in the block.", "dimensionless"),
    "shg_revolving_fund_pct": ("Self-Help Groups that received Revolving Fund (Mar 2026).", "percent"),
    "banking_touchpoints": ("Banking touch points (branches, BCs, IPPB centres) located in the block (Mar 2026).", "count"),
    "banking_touchpoints_per_gp": ("Banking touch points per Gram Panchayat in the block.", "dimensionless"),
    "pmgdisha_gp_certified_pct": ("Historical March 2025 share of GPs with >=250 PMGDISHA digitally certified beneficiaries.", "percent"),
}

COMPACT_COLUMNS: tuple[str, ...] = (
    "abp_block_type", "abp_zone_name",
    "abp_overall_cat_value", "abp_overall_cat_cluster",
    "abp_archetype_label", "abp_strongest_theme", "abp_weakest_theme",
    "theme_health_nutrition_cat_value", "theme_health_nutrition_cat_cluster",
    "theme_education_cat_value", "theme_education_cat_cluster",
    "theme_agriculture_water_cat_value", "theme_agriculture_water_cat_cluster",
    "theme_basic_infrastructure_cat_value", "theme_basic_infrastructure_cat_cluster",
    "theme_social_financial_cat_value", "theme_social_financial_cat_cluster",
    "kpis_above_state_avg_pct", "kpis_above_india_avg_pct",
    "tap_water_hh_pct", "gw_extraction_stage_pct", "sam_under5_pct",
    "girls_class10_60pct_plus", "bharatnet_live_gp_pct",
)

CLUSTERS_ONLY_COLUMNS: tuple[str, ...] = (
    "abp_block_type", "abp_zone_name",
    "abp_overall_cat_value", "abp_overall_cat_cluster",
    "abp_archetype_id", "abp_archetype_label", "abp_strongest_theme", "abp_weakest_theme",
    *[col for pair in SCORECARD_CATEGORY_CLUSTER_BASES[1:] for col in (pair[0], pair[1])],
)

SUM_COLUMNS: frozenset[str] = frozenset({
    "abp_is_pvtg", "number_of_schools", "number_of_anganwadi_centers",
    "number_of_villages", "number_of_gram_panchayats", "shg_hh_added", "banking_touchpoints",
})

MODE_COLUMNS: frozenset[str] = frozenset({
    "abp_block_type", "abp_zone_name", "abp_archetype_label",
    "abp_strongest_theme", "abp_weakest_theme",
    *{pair[1] for pair in SCORECARD_CATEGORY_CLUSTER_BASES},
})


def scorecard_aggregation_rules(available_columns: Sequence[str]) -> dict[str, str]:
    """Return exact spatial aggregation rules for ABP block scorecard columns."""

    rules: dict[str, str] = {}
    for col in available_columns:
        if col not in SCORECARD_COLUMN_META and not col.endswith("_feat_value"):
            continue
        if col in SUM_COLUMNS:
            rules[col] = "sum"
        elif col in MODE_COLUMNS:
            rules[col] = "mode"
        else:
            rules[col] = "weighted_mean"
    return rules


def derive_abp_block_scorecard_indicators(
    frame: pd.DataFrame,
    options: Mapping[str, Any],
) -> tuple[pd.DataFrame, list[str], list[ValidationIssue]]:
    """Format, filter by detail level or theme, and validate ABP block scorecard columns."""

    out = frame.copy()
    for col in out.columns:
        if col.endswith("_cat_value") or col.endswith("_feat_value"):
            out[col] = pd.to_numeric(out[col], errors="coerce").round(4)
        elif col.endswith("_pct") or col.endswith("_plus") or col.endswith("_jun26"):
            out[col] = pd.to_numeric(out[col], errors="coerce").round(2)
        elif col in SUM_COLUMNS:
            out[col] = pd.to_numeric(out[col], errors="coerce").round(1)

    detail = str(options.get("detail_level", "full")).strip().lower()
    theme = str(options.get("theme") or "all").strip().lower()
    include_feats = coerce_bool(options.get("include_feature_scores"), False)
    include_bench = coerce_bool(options.get("include_state_benchmarks"), True)

    if detail in {"compact", "summary"}:
        candidates = list(COMPACT_COLUMNS)
    elif detail in {"clusters", "clusters_only"}:
        candidates = list(CLUSTERS_ONLY_COLUMNS)
    elif detail == "raw":
        candidates = [
            c for c in SCORECARD_COLUMN_META
            if not c.endswith("_cat_value") and not c.endswith("_cat_cluster") and not c.startswith("abp_archetype")
        ]
    else:
        candidates = list(SCORECARD_COLUMN_META.keys())
        if include_feats:
            candidates.extend(sorted(c for c in out.columns if c.endswith("_feat_value")))

    if theme != "all" and theme in THEME_GROUPS:
        allowed = {
            "abp_block_type", "abp_zone_name", "abp_overall_cat_value", "abp_overall_cat_cluster",
            "abp_archetype_label", *THEME_GROUPS[theme],
        }
        candidates = [c for c in candidates if c in allowed]

    if not include_bench:
        candidates = [c for c in candidates if not c.startswith("kpis_above_")]

    selected = [c for c in candidates if c in out.columns]
    issues: list[ValidationIssue] = []
    cat_cols = [c for c in selected if c.endswith("_cat_value")]
    if cat_cols:
        issues.extend(validate_numeric_range(out, columns=cat_cols, minimum=0.0, maximum=1.0))
    pct_cols = [c for c in selected if c.endswith("_pct") and c != "gw_extraction_stage_pct"]
    if pct_cols:
        issues.extend(validate_numeric_range(out, columns=pct_cols, minimum=0.0, maximum=100.0))
    return out, selected, issues


def scorecard_column_metadata(column_name: str) -> tuple[str | None, str | None]:
    """Return ASD-STE100 description and unit for one ABP block scorecard column."""

    if column_name in SCORECARD_COLUMN_META:
        return SCORECARD_COLUMN_META[column_name]
    if column_name.endswith("_feat_value"):
        base = column_name[: -len("_feat_value")]
        return (f"Normalized (0-1) MiniBatchKMeans feature score derived from {base}.", "dimensionless")
    return (None, None)
