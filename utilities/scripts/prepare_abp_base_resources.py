#!/usr/bin/env python3
"""Build indexed SQLite base resources, 3-tier LGD crosswalk, and Antyodaya-style
MiniBatchKMeans cluster analyses for the Aspirational Blocks Programme (ABP).

Reads raw downloads from ``data/abp/raw/`` (produced by
``utilities/scripts/download_abp_datasets.py``) and constructs:

1. ``data/base_resources/abp/cs_admin_abp_crosswalk.sqlite`` (+ JSON audit)
   - 3-tier exact LGD block_lgd_code -> cs_admin_standard fid mapping (496/496 in
     CoRE Stack's 26 states; preserves all 513 blocks in ``abp_block_catalog``).
   - 3-tier district_lgd_code -> CoRE Stack district mapping (660/660 districts).
2. ``data/base_resources/abp/abp_block_scorecard.sqlite``
   - All 513 Aspirational Blocks: March 2026 canonical full-FY snapshot + June 2026
     latest Q1 snapshot + Baseline (Mar 2023) + header KPIs + state/India benchmarks
     + 2-stage Antyodaya-style MiniBatchKMeans feature/category/theme/archetype clusters.
3. ``data/base_resources/abp/abp_block_trajectory.sqlite``
   - All 513 Aspirational Blocks across 14 quarters (Baseline Mar 2023 -> Jun 2026),
     13-quarter NITI Aayog Composite Scores, 12-quarter Delta Ranks & Zones,
     fiscal-year-consistent YoY KPI deltas, OLS momentum slopes, and trajectory clusters.
4. ``data/base_resources/abp/abp_district_profile.sqlite``
   - All 765 pan-India districts (20 multi-ministry indicators with corrected negative
     polarity on UDISE+ dropout rates & proper units on CGWB groundwater recharge),
     112 Aspirational District flags, embedded ABP block summaries, state gaps, and
     6-category + archetype MiniBatchKMeans clusters.
5. ``data/abp/output/``
   - GIS-ready CSV tables, feature & category quality metrics CSVs (variance,
     silhouette, Shannon entropy, thresholds), and ``abp_cluster_analysis_report.md``.

Usage::

    python utilities/scripts/prepare_abp_base_resources.py
    python utilities/scripts/prepare_abp_base_resources.py --skip-lgd-excel
"""

from __future__ import annotations

import argparse
import json
import math
import re
import shutil
import sqlite3
import sys
import tempfile
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Sequence

import geopandas as gpd
import numpy as np
import openpyxl
import pandas as pd
from shapely.geometry import Point
from sklearn.cluster import MiniBatchKMeans
from sklearn.metrics import silhouette_score

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from utilities.pipelines.admin import normalize_key
from utilities.pipelines.data_paths import resolve_data_path, resolve_multilevel_resource

RANDOM_STATE = 42
INT_TO_LABEL = {0: "LOW", 1: "MEDIUM", 2: "HIGH"}
LABEL_TO_SCORE = {"LOW": 0.0, "MEDIUM": 0.5, "HIGH": 1.0}

# ---------------------------------------------------------------------------
# Canonical semantic indicator definitions
# ---------------------------------------------------------------------------

# Each tuple: (canonical_col, api_ind_id, theme, category, invert, log_scale, force_k, match_substrings)
BLOCK_KPI_DEFS: tuple[tuple[str, int, str, str, bool, bool, int | None, tuple[str, ...]], ...] = (
    # Theme 1: Health & Nutrition (14 KPIs -> 3 categories)
    ("anc_first_trimester_pct", 1, "health_nutrition", "maternal_newborn_health", False, False, 3, ("antenatal care", "first trimester")),
    ("institutional_delivery_pct", 2, "health_nutrition", "maternal_newborn_health", False, False, 2, ("institutional deliveries",)),
    ("low_birth_weight_pct", 3, "health_nutrition", "maternal_newborn_health", True, False, 3, ("low-birth weight", "low birth weight")),
    ("nqas_certified_pct", 4, "health_nutrition", "preventive_facility_health", False, False, 3, ("nqas", "national quality assurance")),
    ("hypertension_screened_pct", 5, "health_nutrition", "preventive_facility_health", False, False, 3, ("hypertension",)),
    ("diabetes_screened_pct", 6, "health_nutrition", "preventive_facility_health", False, False, 3, ("diabetes",)),
    ("tb_treatment_success_pct", 39, "health_nutrition", "preventive_facility_health", False, False, 3, ("tb cases", "tuberculosis")),
    ("pregnant_women_snp_pct", 7, "health_nutrition", "child_nutrition_icds", False, False, 3, ("pregnant women taking supplementary nutrition",)),
    ("children_snp_pct", 8, "health_nutrition", "child_nutrition_icds", False, False, 3, ("children from 6 months", "supplementary nutrition")),
    ("awc_measurement_eff_pct", 9, "health_nutrition", "child_nutrition_icds", False, False, 3, ("measurement efficiency",)),
    ("sam_under5_pct", 10, "health_nutrition", "child_nutrition_icds", True, False, 3, ("severe acute malnutrition", "(sam)")),
    ("mam_under5_pct", 11, "health_nutrition", "child_nutrition_icds", True, False, 3, ("moderate acute malnutrition", "(mam)")),
    ("awc_functional_toilets_pct", 12, "health_nutrition", "child_nutrition_icds", False, False, 3, ("anganwadis centres with functional toilets", "anganwadi", "toilets")),
    ("awc_drinking_water_pct", 13, "health_nutrition", "child_nutrition_icds", False, False, 2, ("anganwadis centres with drinking water", "drinking water")),
    # Theme 2: Education (11 KPIs -> 3 categories)
    ("boys_trans_up_sec_pct", 14, "education", "school_transition", False, False, 3, ("boys transitioned from upper primary",)),
    ("girls_trans_up_sec_pct", 15, "education", "school_transition", False, False, 3, ("girls transitioned from upper primary",)),
    ("boys_trans_sec_hs_pct", 16, "education", "school_transition", False, False, 3, ("boys transitioned from secondary",)),
    ("girls_trans_sec_hs_pct", 17, "education", "school_transition", False, False, 3, ("girls transitioned from secondary",)),
    ("elem_schools_ptr_le30_pct", 18, "education", "school_infrastructure", False, False, 3, ("ptr less than",)),
    ("schools_girls_toilet_pct", 19, "education", "school_infrastructure", False, False, 3, ("girls’ toilet", "girls' toilet", "girls toilet")),
    ("schools_cwsn_teachers_pct", 20, "education", "school_infrastructure", False, False, 3, ("special needs", "cwsn")),
    ("boys_class10_60pct_plus", 21, "education", "board_learning_outcomes", False, False, 3, ("boys with 60%", "class x")),
    ("girls_class10_60pct_plus", 22, "education", "board_learning_outcomes", False, False, 3, ("girls with 60%", "class x")),
    ("boys_class12_60pct_plus", 23, "education", "board_learning_outcomes", False, False, 3, ("boys with 60%", "class xii")),
    ("girls_class12_60pct_plus", 24, "education", "board_learning_outcomes", False, False, 3, ("girls with 60%", "class xii")),
    # Theme 3: Agriculture & Water Resources (5 KPIs -> 2 categories)
    ("fpo_formed_pct", 25, "agriculture_water", "agri_livestock_services", False, False, 2, ("fpos formed",)),
    ("soil_health_cards_pct", 26, "agriculture_water", "agri_livestock_services", False, False, 3, ("soil health cards",)),
    ("pm_kisan_aepb_pct", 27, "agriculture_water", "agri_livestock_services", False, False, 1, ("pm kisan", "aepb")),
    ("bovine_fmd_vaccination_pct", 28, "agriculture_water", "agri_livestock_services", False, False, 3, ("bovine vaccination", "fmd")),
    ("gw_extraction_stage_pct", 29, "agriculture_water", "groundwater_sustainability", True, False, 3, ("ground water", "extraction")),
    # Theme 4: Basic Infrastructure (5 KPIs -> 2 categories)
    ("tap_water_hh_pct", 30, "basic_infrastructure", "wash_housing", False, False, 3, ("tap water", "tap connection")),
    ("odf_plus_villages_pct", 31, "basic_infrastructure", "wash_housing", False, False, 2, ("odf", "open defecation free")),
    ("pmayg_houses_pct", 34, "basic_infrastructure", "wash_housing", False, False, 3, ("pmay-g", "pmay")),
    ("bharatnet_gp_pct", 32, "basic_infrastructure", "rural_digital_bharatnet", False, False, 3, ("panchayats with bharatnet",)),
    ("bharatnet_live_gp_pct", 33, "basic_infrastructure", "rural_digital_bharatnet", False, False, 3, ("live bharatnet",)),
    # Theme 5: Financial Inclusion & Social Development (3 active + 1 historical -> 1 category)
    ("shg_hh_added", 35, "social_financial", "shg_financial_inclusion", False, True, 3, ("added to shgs",)),
    ("shg_revolving_fund_pct", 36, "social_financial", "shg_financial_inclusion", False, False, 2, ("revolving fund",)),
    ("banking_touchpoints", 37, "social_financial", "shg_financial_inclusion", False, True, 3, ("banking touch points",)),
    ("pmgdisha_gp_certified_pct", 38, "social_financial", "shg_financial_inclusion", False, False, 3, ("digital saksharata", "pmgdisha")),
)

BLOCK_CATEGORIES: tuple[tuple[str, str, str, tuple[str, ...]], ...] = (
    ("maternal_newborn_health", "health_nutrition", "Maternal & Newborn Health", ("anc_first_trimester_pct", "institutional_delivery_pct", "low_birth_weight_pct")),
    ("preventive_facility_health", "health_nutrition", "Preventive & Facility Health", ("nqas_certified_pct", "hypertension_screened_pct", "diabetes_screened_pct", "tb_treatment_success_pct")),
    ("child_nutrition_icds", "health_nutrition", "Child & Maternal Nutrition (ICDS)", ("pregnant_women_snp_pct", "children_snp_pct", "awc_measurement_eff_pct", "sam_under5_pct", "mam_under5_pct", "awc_functional_toilets_pct", "awc_drinking_water_pct")),
    ("school_transition", "education", "School Transition & Retention", ("boys_trans_up_sec_pct", "girls_trans_up_sec_pct", "boys_trans_sec_hs_pct", "girls_trans_sec_hs_pct")),
    ("school_infrastructure", "education", "School Infrastructure & Quality", ("elem_schools_ptr_le30_pct", "schools_girls_toilet_pct", "schools_cwsn_teachers_pct")),
    ("board_learning_outcomes", "education", "Board Learning Outcomes", ("boys_class10_60pct_plus", "girls_class10_60pct_plus", "boys_class12_60pct_plus", "girls_class12_60pct_plus")),
    ("agri_livestock_services", "agriculture_water", "Agriculture & Livestock Services", ("fpo_formed_pct", "soil_health_cards_pct", "bovine_fmd_vaccination_pct")),
    ("groundwater_sustainability", "agriculture_water", "Groundwater Sustainability", ("gw_extraction_stage_pct",)),
    ("wash_housing", "basic_infrastructure", "Water, Sanitation & Housing", ("tap_water_hh_pct", "odf_plus_villages_pct", "pmayg_houses_pct")),
    ("rural_digital_bharatnet", "basic_infrastructure", "Rural Digital Connectivity (BharatNet)", ("bharatnet_gp_pct", "bharatnet_live_gp_pct")),
    # Uses structural density-normalized features for SHG HHs & Banking touchpoints!
    ("shg_financial_inclusion", "social_financial", "SHG & Financial Inclusion", ("shg_hh_per_village", "shg_revolving_fund_pct", "banking_touchpoints_per_gp")),
)

OFFICIAL_THEMES: tuple[tuple[str, str, tuple[str, ...]], ...] = (
    ("theme_health_nutrition", "Health & Nutrition", ("maternal_newborn_health", "preventive_facility_health", "child_nutrition_icds")),
    ("theme_education", "Education", ("school_transition", "school_infrastructure", "board_learning_outcomes")),
    ("theme_agriculture_water", "Agriculture & Water Resources", ("agri_livestock_services", "groundwater_sustainability")),
    ("theme_basic_infrastructure", "Basic Infrastructure", ("wash_housing", "rural_digital_bharatnet")),
    ("theme_social_financial", "Financial Inclusion & Social Development", ("shg_financial_inclusion",)),
)

# Chronological quarter sheets in ABP_KPI-Data.xlsx
QUARTER_SHEETS: tuple[tuple[str, str, float], ...] = (
    ("Baseline", "2023_03", 2023.25),
    ("June 2023", "2023_06", 2023.50),
    ("September 2023", "2023_09", 2023.75),
    ("December 2023", "2023_12", 2024.00),
    ("March 2024", "2024_03", 2024.25),
    ("June 2024", "2024_06", 2024.50),
    ("September 2024", "2024_09", 2024.75),
    ("December 24", "2024_12", 2025.00),
    ("March 25", "2025_03", 2025.25),
    ("June 25", "2025_06", 2025.50),
    ("September 25", "2025_09", 2025.75),
    ("December 25", "2025_12", 2026.00),
    ("March 26", "2026_03", 2026.25),
    ("June 26", "2026_06", 2026.50),
)

# District Profile 20 indicators (with FIXED negative polarity on UDISE+ dropout rates 13-18!)
# (canonical_col, api_ind_id, category, invert, log_scale, unit, description)
DISTRICT_KPI_DEFS: tuple[tuple[str, int, str, bool, bool, str, str], ...] = (
    ("pmjay_hospitals_empanelled", 1, "pmjay_health_coverage", False, True, "count", "Hospitals empanelled under PMJAY in the district (2023)."),
    ("pmjay_ayushman_cards", 2, "pmjay_health_coverage", False, True, "count", "Ayushman Bharat PMJAY cards created in the district (2023)."),
    ("pmjay_hospital_admissions", 3, "pmjay_health_coverage", False, True, "count", "Authorised PMJAY hospital admissions in the district (2023)."),
    ("nfhs5_stunting_under5_pct", 6, "maternal_child_nutrition", True, False, "percent", "Children under 5 years who are stunted (height-for-age, NFHS-5 2019-21)."),
    ("nfhs5_public_inst_births_pct", 7, "maternal_child_nutrition", False, False, "percent", "Institutional births in a public health facility (NFHS-5 2019-21)."),
    ("nfhs5_anc_4plus_visits_pct", 8, "maternal_child_nutrition", False, False, "percent", "Mothers who had at least 4 antenatal care visits (NFHS-5 2019-21)."),
    ("nfhs5_women_anaemia_15_19_pct", 9, "maternal_child_nutrition", True, False, "percent", "Women aged 15-19 years who are anaemic (NFHS-5 2019-21)."),
    ("rhs_functional_subcentres", 11, "public_health_infrastructure", False, True, "count", "Functional Rural Health sub-centres in the district (RHS 2021)."),
    ("rhs_functional_phcs", 12, "public_health_infrastructure", False, True, "count", "Functional Primary Health Centres (PHCs) in the district (RHS 2021)."),
    ("udise_dropout_primary_girls_pct", 13, "school_retention_equity", True, False, "percent", "Primary school dropout rate for girls (UDISE+ 2021-22; lower is better)."),
    ("udise_dropout_primary_boys_pct", 14, "school_retention_equity", True, False, "percent", "Primary school dropout rate for boys (UDISE+ 2021-22; lower is better)."),
    ("udise_dropout_upper_primary_girls_pct", 15, "school_retention_equity", True, False, "percent", "Upper primary school dropout rate for girls (UDISE+ 2021-22; lower is better)."),
    ("udise_dropout_upper_primary_boys_pct", 16, "school_retention_equity", True, False, "percent", "Upper primary school dropout rate for boys (UDISE+ 2021-22; lower is better)."),
    ("udise_dropout_secondary_girls_pct", 17, "school_retention_equity", True, False, "percent", "Secondary school dropout rate for girls (UDISE+ 2021-22; lower is better)."),
    ("udise_dropout_secondary_boys_pct", 18, "school_retention_equity", True, False, "percent", "Secondary school dropout rate for boys (UDISE+ 2021-22; lower is better)."),
    ("sbm_odf_plus_villages", 4, "rural_wash_water", False, True, "count", "Villages declared ODF Plus under Swachh Bharat Mission (2023)."),
    ("jjm_tap_water_hh_pct", 5, "rural_wash_water", False, False, "percent", "Rural households with functional tap water connection (JJM 2022)."),
    ("cgwb_annual_gw_recharge_ham", 10, "rural_wash_water", False, True, "ha-m", "Total annual groundwater recharge volume (CGWB 2022, hectare-metres)."),
    ("ma_drip_sprinkler_farmers_pct", 19, "sustainable_agri_collectives", False, False, "percent", "Share of farmers using drip or sprinkler micro-irrigation (Mission Antyodaya 2020)."),
    ("ma_villages_fpo_pacs_pct", 20, "sustainable_agri_collectives", False, False, "percent", "Share of villages with farmer collective FPOs or PACS (Mission Antyodaya 2020)."),
)

DISTRICT_CATEGORIES: tuple[tuple[str, str, tuple[str, ...]], ...] = (
    ("pmjay_health_coverage", "PMJAY Health Protection", ("pmjay_hospitals_empanelled", "pmjay_ayushman_cards", "pmjay_hospital_admissions")),
    ("maternal_child_nutrition", "Maternal & Child Nutrition (NFHS-5)", ("nfhs5_stunting_under5_pct", "nfhs5_public_inst_births_pct", "nfhs5_anc_4plus_visits_pct", "nfhs5_women_anaemia_15_19_pct")),
    ("public_health_infrastructure", "Public Health Infrastructure (RHS)", ("rhs_functional_subcentres", "rhs_functional_phcs")),
    ("school_retention_equity", "School Retention & Equity (UDISE+)", ("udise_dropout_primary_girls_pct", "udise_dropout_primary_boys_pct", "udise_dropout_upper_primary_girls_pct", "udise_dropout_upper_primary_boys_pct", "udise_dropout_secondary_girls_pct", "udise_dropout_secondary_boys_pct")),
    ("rural_wash_water", "Rural WASH & Groundwater", ("sbm_odf_plus_villages", "jjm_tap_water_hh_pct", "cgwb_annual_gw_recharge_ham")),
    ("sustainable_agri_collectives", "Sustainable Agriculture & Collectives", ("ma_drip_sprinkler_farmers_pct", "ma_villages_fpo_pacs_pct")),
)

# District alias fixes for 100% pan-India coverage across CoRE Stack's 660 districts
DISTRICT_NAME_ALIASES: dict[tuple[str, str], str] = {
    ("maharashtra", "mumbaicity"): "mumbai",
    ("maharashtra", "suburbanmumbai"): "mumbaisuburban",
    ("manipur", "nonei"): "noney",
    ("gujarat", "ahmadabad"): "ahmedabad",
    ("gujarat", "banaskantha"): "banaskantha",
    ("gujarat", "panchmahals"): "panchmahal",
    ("karnataka", "bengaluruurban"): "bengaluruurban",
    ("karnataka", "bengalururural"): "bengalururural",
    ("karnataka", "belagavi"): "belagavi",
    ("karnataka", "kalaburagi"): "kalaburagi",
    ("odisha", "baleshwar"): "balasore",
    ("odisha", "anugul"): "angul",
    ("odisha", "baudh"): "boudh",
    ("odisha", "debagarh"): "deogarh",
    ("odisha", "jagatsinghapur"): "jagatsinghpur",
    ("odisha", "jajapur"): "jajpur",
    ("odisha", "nabarangapur"): "nabarangpur",
    ("odisha", "subarnapur"): "sonepur",
    ("westbengal", "purbamedinipur"): "purbamedinipur",
    ("westbengal", "paschimmedinipur"): "paschimmedinipur",
    ("westbengal", "north24parganas"): "north24parganas",
    ("westbengal", "south24parganas"): "south24parganas",
    ("uttarpradesh", "santravidasnagar"): "bhadohi",
    ("uttarpradesh", "jyotibaphulenagar"): "amroha",
    ("uttarpradesh", "mahamayanagar"): "hathras",
    ("uttarpradesh", "kanshiramnagar"): "kasganj",
    ("uttarpradesh", "allahabad"): "prayagraj",
    ("uttarpradesh", "faizabad"): "ayodhya",
}


# ---------------------------------------------------------------------------
# Generic Helpers & Antyodaya-Style MiniBatchKMeans Engine
# ---------------------------------------------------------------------------


def utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def compact_norm(value: Any) -> str:
    text = str(value or "").lower().strip()
    text = text.replace("&", " and ")
    return re.sub(r"[^a-z0-9]+", "", text)


def parse_number(series: pd.Series) -> pd.Series:
    cleaned = series.astype(str).str.replace(",", "", regex=False).str.strip()
    cleaned = cleaned.mask(cleaned.isin({"", "NA", "N/A", "None", "nan", "-"}))
    return pd.to_numeric(cleaned, errors="coerce")


def shannon_entropy(counts: dict[str, int]) -> float:
    vals = np.array(list(counts.values()), dtype=np.float64)
    total = float(vals.sum())
    if total <= 0:
        return 0.0
    p = vals[vals > 0] / total
    return float(-(p * np.log2(p)).sum())


def normalize_feature_values(
    series: pd.Series,
    *,
    invert: bool = False,
    log_scale: bool = False,
    winsor_pct: tuple[float, float] = (1.0, 99.0),
) -> np.ndarray:
    """Normalize a continuous series to [0, 1] preserving NaN where source is missing."""

    raw = pd.to_numeric(series, errors="coerce").to_numpy(dtype=np.float64)
    valid = np.isfinite(raw)
    out = np.full(len(raw), np.nan, dtype=np.float64)
    if not valid.any():
        return out
    vals = raw[valid].copy()
    if log_scale:
        vals = np.log1p(np.clip(vals, 0.0, None))
    lo = float(np.percentile(vals, winsor_pct[0]))
    hi = float(np.percentile(vals, winsor_pct[1]))
    if hi <= lo:
        lo = float(vals.min())
        hi = float(vals.max())
    if hi > lo:
        norm = np.clip((vals - lo) / (hi - lo), 0.0, 1.0)
    else:
        norm = np.ones_like(vals) if float(vals[0]) > 0 else np.zeros_like(vals)
    if invert:
        norm = 1.0 - norm
    out[valid] = norm
    return out


def fit_1d_minibatch_kmeans(
    values: np.ndarray,
    *,
    requested_k: int | None = 3,
    min_cluster_size: int = 12,
    min_entropy_for_3: float = 0.68,
) -> tuple[np.ndarray, dict[str, Any]]:
    """Antyodaya-style deterministic 1D MiniBatchKMeans returning LOW/MEDIUM/HIGH labels.

    Missing entries remain None/NaN (represented as -1 in the integer array).
    Automatically adapts 3-class -> 2-class (LOW/HIGH) when ceiling saturation or
    low entropy makes a Medium class degenerate, matching Mission Antyodaya rules.
    """

    arr = np.asarray(values, dtype=np.float64)
    valid = np.isfinite(arr)
    labels_int = np.full(len(arr), -1, dtype=np.int8)
    n_valid = int(valid.sum())
    if n_valid == 0:
        return labels_int, {
            "n_valid": 0,
            "n_clusters": 0,
            "variance": 0.0,
            "silhouette": 0.0,
            "shannon_entropy_bits": 0.0,
            "label_distribution": {},
            "cutpoints": [],
            "centroids": [],
        }

    v = arr[valid]
    variance = float(np.var(v))
    uniq = len(np.unique(np.round(v, 6)))
    target_k = 3 if requested_k is None else int(requested_k)
    eff_k = max(1, min(target_k, uniq))

    def _fit_k(k_val: int) -> tuple[np.ndarray, list[float], list[float], float, dict[str, int], float]:
        if k_val <= 1:
            mean_v = float(v.mean())
            lbl = 0 if mean_v < 0.34 else (1 if mean_v < 0.67 else 2)
            mapped = np.full(len(v), lbl, dtype=np.int8)
            dist = {INT_TO_LABEL[lbl]: len(v)}
            return mapped, [], [round(mean_v, 4)], 0.0, dist, 0.0
        km = MiniBatchKMeans(
            n_clusters=k_val,
            random_state=RANDOM_STATE,
            batch_size=min(256, max(32, len(v))),
            n_init=10,
            max_iter=200,
        )
        raw_lbl = km.fit_predict(v.reshape(-1, 1))
        means = [float(v[raw_lbl == c].mean()) if (raw_lbl == c).any() else 0.0 for c in range(k_val)]
        order = np.argsort(means)
        sorted_means = [means[c] for c in order]
        if k_val == 2:
            remap = {int(order[0]): 0, int(order[1]): 2}
        else:
            remap = {int(order[0]): 0, int(order[1]): 1, int(order[2]): 2}
        mapped = np.array([remap[int(c)] for c in raw_lbl], dtype=np.int8)
        cuts = [round(0.5 * (sorted_means[i] + sorted_means[i + 1]), 5) for i in range(k_val - 1)]
        dist = {INT_TO_LABEL[c]: int((mapped == c).sum()) for c in (0, 1, 2) if (mapped == c).any()}
        ent = shannon_entropy(dist)
        sil = float(silhouette_score(v.reshape(-1, 1), mapped)) if len(np.unique(mapped)) > 1 else 0.0
        return mapped, cuts, [round(m, 4) for m in sorted_means], sil, dist, ent

    mapped, cuts, centroids, sil, dist, ent = _fit_k(eff_k)
    if eff_k == 3 and requested_k is None:
        if ent < min_entropy_for_3 or min(dist.values()) < min_cluster_size:
            mapped2, cuts2, cent2, sil2, dist2, ent2 = _fit_k(2)
            if len(dist2) == 2:
                eff_k, mapped, cuts, centroids, sil, dist, ent = 2, mapped2, cuts2, cent2, sil2, dist2, ent2

    labels_int[valid] = mapped
    return labels_int, {
        "n_valid": n_valid,
        "n_clusters": int(len(dist)),
        "variance": round(variance, 5),
        "silhouette": round(sil, 4),
        "shannon_entropy_bits": round(ent, 4),
        "label_distribution": dist,
        "cutpoints": cuts,
        "centroids": centroids,
    }


def int_labels_to_str(labels: np.ndarray) -> list[str | None]:
    return [INT_TO_LABEL[int(x)] if int(x) in INT_TO_LABEL else None for x in labels]


def int_labels_to_score(labels: np.ndarray) -> np.ndarray:
    out = np.full(len(labels), np.nan, dtype=np.float64)
    out[labels == 0] = 0.0
    out[labels == 1] = 0.5
    out[labels == 2] = 1.0
    return out


def compute_ols_slope(xs: Sequence[float], mat: np.ndarray) -> np.ndarray:
    x = np.asarray(xs, dtype=np.float64)
    y = np.asarray(mat, dtype=np.float64)
    valid = np.isfinite(y)
    cnt = valid.sum(axis=1)
    safe_n = np.where(cnt > 0, cnt, 1.0)
    xm = np.where(valid, x[None, :], 0.0).sum(axis=1) / safe_n
    ym = np.where(valid, y, 0.0).sum(axis=1) / safe_n
    dx = np.where(valid, x[None, :] - xm[:, None], 0.0)
    dy = np.where(valid, y - ym[:, None], 0.0)
    denom = (dx * dx).sum(axis=1)
    numer = (dx * dy).sum(axis=1)
    slope = np.full(y.shape[0], np.nan, dtype=np.float64)
    ok = (cnt >= 2) & (denom > 0)
    slope[ok] = numer[ok] / denom[ok]
    return slope


def fit_archetype_clusters(
    df: pd.DataFrame,
    cols: Sequence[str],
    *,
    n_clusters: int = 4,
    label_fn: Any,
) -> tuple[np.ndarray, list[str | None], dict[str, Any]]:
    """Multi-dimensional MiniBatchKMeans archetype clustering with centroid-ordered labels."""

    X_raw = df[list(cols)].apply(pd.to_numeric, errors="coerce")
    has_enough = X_raw.notna().sum(axis=1) >= max(2, len(cols) // 2)
    X_imp = X_raw.copy()
    for c in cols:
        X_imp[c] = X_imp[c].fillna(X_imp[c].median())
    X_valid = X_imp.loc[has_enough].to_numpy(dtype=np.float64)

    # Standardize columns for balanced Euclidean geometry
    means = X_valid.mean(axis=0)
    stds = np.where(X_valid.std(axis=0) > 1e-6, X_valid.std(axis=0), 1.0)
    Z = (X_valid - means) / stds

    km = MiniBatchKMeans(
        n_clusters=n_clusters,
        random_state=RANDOM_STATE,
        batch_size=min(256, max(32, len(Z))),
        n_init=20,
        max_iter=300,
    )
    raw_c = km.fit_predict(Z)
    sil = float(silhouette_score(Z, raw_c)) if len(np.unique(raw_c)) > 1 else 0.0

    # Compute raw-space centroids and order descending by overall mean
    centroids_raw = {}
    for cid in range(n_clusters):
        mask = raw_c == cid
        centroids_raw[cid] = {
            c: float(X_imp.loc[has_enough, c].to_numpy()[mask].mean()) for c in cols
        }
    order = sorted(range(n_clusters), key=lambda cid: np.mean(list(centroids_raw[cid].values())), reverse=True)
    remap = {old: new_idx + 1 for new_idx, old in enumerate(order)}
    ordered_centroids = {remap[old]: centroids_raw[old] for old in order}
    label_map = label_fn(ordered_centroids)

    ids = np.full(len(df), -1, dtype=np.int8)
    valid_indices = np.where(has_enough.to_numpy())[0]
    for pos, old_cid in zip(valid_indices, raw_c):
        ids[pos] = remap[int(old_cid)]
    labels = [label_map.get(int(x)) if int(x) > 0 else None for x in ids]
    dist = {label_map[k]: int((ids == k).sum()) for k in sorted(ordered_centroids)}
    meta = {
        "n_clusters": n_clusters,
        "silhouette": round(sil, 4),
        "shannon_entropy_bits": round(shannon_entropy(dist), 4),
        "label_distribution": dist,
        "centroids": {
            label_map[k]: {c: round(v, 4) for c, v in ordered_centroids[k].items()}
            for k in sorted(ordered_centroids)
        },
    }
    return ids, labels, meta


# ---------------------------------------------------------------------------
# Excel & Raw Data Parsers
# ---------------------------------------------------------------------------


def _match_kpi_col(header: str) -> str | None:
    low = re.sub(r"\s+", " ", str(header or "").lower()).strip()
    if not low:
        return None
    # Check specific disambiguated tokens first so Class X vs XII, Boys vs Girls,
    # BharatNet vs Live BharatNet, and AWC vs School toilets never collide.
    if "class xii" in low:
        return "boys_class12_60pct_plus" if "boys" in low else "girls_class12_60pct_plus"
    if "class x" in low:
        return "boys_class10_60pct_plus" if "boys" in low else "girls_class10_60pct_plus"
    if "secondary to higher secondary" in low:
        return "boys_trans_sec_hs_pct" if "boys" in low else "girls_trans_sec_hs_pct"
    if "upper primary to secondary" in low:
        return "boys_trans_up_sec_pct" if "boys" in low else "girls_trans_up_sec_pct"
    if "live bharatnet" in low:
        return "bharatnet_live_gp_pct"
    if "bharatnet" in low:
        return "bharatnet_gp_pct"
    if "girls" in low and "toilet" in low:
        return "schools_girls_toilet_pct"
    if "anganwadi" in low and "toilet" in low:
        return "awc_functional_toilets_pct"
    if "anganwadi" in low and "drinking water" in low:
        return "awc_drinking_water_pct"
    if "pregnant women" in low and "supplementary nutrition" in low:
        return "pregnant_women_snp_pct"
    if "children" in low and "supplementary nutrition" in low:
        return "children_snp_pct"
    if "tb cases" in low or "tuberculosis" in low:
        return "tb_treatment_success_pct"
    if "nqas" in low or "national quality assurance" in low:
        return "nqas_certified_pct"
    if "hypertension" in low:
        return "hypertension_screened_pct"
    if "diabetes" in low:
        return "diabetes_screened_pct"
    if "severe acute malnutrition" in low or "(sam)" in low:
        return "sam_under5_pct"
    if "moderate acute malnutrition" in low or "(mam)" in low:
        return "mam_under5_pct"
    if "ground water" in low or "groundwater" in low:
        return "gw_extraction_stage_pct"
    if "bovine" in low or "fmd" in low:
        return "bovine_fmd_vaccination_pct"
    if "pm kisan" in low or "aepb" in low:
        return "pm_kisan_aepb_pct"
    if "soil health" in low:
        return "soil_health_cards_pct"
    if "fpos formed" in low or "fpo" in low:
        return "fpo_formed_pct"
    if "pmay" in low:
        return "pmayg_houses_pct"
    if "odf" in low or "open defecation" in low:
        return "odf_plus_villages_pct"
    if "tap water" in low or "tap connection" in low:
        return "tap_water_hh_pct"
    if "revolving fund" in low:
        return "shg_revolving_fund_pct"
    if "added to shg" in low:
        return "shg_hh_added"
    if "banking touch" in low:
        return "banking_touchpoints"
    if "digital saksharata" in low or "pmgdisha" in low:
        return "pmgdisha_gp_certified_pct"
    if "special needs" in low or "cwsn" in low:
        return "schools_cwsn_teachers_pct"
    if "ptr" in low:
        return "elem_schools_ptr_le30_pct"
    if "measurement efficiency" in low:
        return "awc_measurement_eff_pct"
    if "low-birth weight" in low or "low birth weight" in low:
        return "low_birth_weight_pct"
    if "institutional deliver" in low:
        return "institutional_delivery_pct"
    if "antenatal care" in low or "first trimester" in low:
        return "anc_first_trimester_pct"
    return None


def load_kpi_excel_sheet(wb: openpyxl.Workbook, sheet_name: str) -> pd.DataFrame:
    ws = wb[sheet_name]
    rows = list(ws.iter_rows(values_only=True))
    hdr_idx = next(
        i for i, r in enumerate(rows[:12]) if r and any("BLOCK LGD" in str(x or "").upper() for x in r)
    )
    raw_hdr = [str(x).strip() if x is not None else "" for x in rows[hdr_idx]]
    data_rows = [
        list(r[: len(raw_hdr)])
        for r in rows[hdr_idx + 1 :]
        if r and len(r) >= 7 and str(r[6] or "").strip().isdigit()
    ]
    raw_df = pd.DataFrame(data_rows, columns=raw_hdr)
    out = pd.DataFrame()
    out["state_name_abp"] = raw_df.iloc[:, 1].astype(str).str.strip()
    out["state_lgd_code"] = pd.to_numeric(raw_df.iloc[:, 2], errors="coerce").astype("Int64")
    out["district_name_abp"] = raw_df.iloc[:, 3].astype(str).str.strip()
    out["district_lgd_code"] = pd.to_numeric(raw_df.iloc[:, 4], errors="coerce").astype("Int64")
    out["block_name_abp"] = raw_df.iloc[:, 5].astype(str).str.strip()
    out["block_lgd_code"] = pd.to_numeric(raw_df.iloc[:, 6], errors="coerce").astype(int)

    for col_idx in range(7, len(raw_hdr)):
        canon = _match_kpi_col(raw_hdr[col_idx])
        if canon and canon not in out.columns:
            out[canon] = parse_number(raw_df.iloc[:, col_idx])
    return out.drop_duplicates(subset=["block_lgd_code"], keep="first").reset_index(drop=True)


def load_composite_scores_from_excel(wb: openpyxl.Workbook) -> pd.DataFrame:
    """Parse 'CS Score since Inception' and 'Composite (CS) 25-26' + 'Composite (CS) 24-25'."""

    # 1. CS Score since Inception (13 quarters Mar 23 -> Mar 26)
    ws = wb["CS Score since Inception"]
    rows = list(ws.iter_rows(values_only=True))
    hdr = [str(x).strip() if x is not None else "" for x in rows[1]]
    data = [list(r[: len(hdr)]) for r in rows[2:] if r and len(r) >= 7 and str(r[6] or "").strip().isdigit()]
    raw_cs = pd.DataFrame(data, columns=hdr)

    col_map = {
        "March, 23": "cs_2023_03",
        "June, 23": "cs_2023_06",
        "Sep, 23": "cs_2023_09",
        "Dec, 23": "cs_2023_12",
        "March, 24": "cs_2024_03",
        "June, 24": "cs_2024_06",
        "Sep, 24": "cs_2024_09",
        "Dec, 24": "cs_2024_12",
        "March, 25": "cs_2025_03",
        "*March, 25 (After Updation)": "cs_2025_03_updated",
        "June, 25": "cs_2025_06",
        "Sep, 25": "cs_2025_09",
        "Dec,25": "cs_2025_12",
        "Mar, 26": "cs_2026_03",
    }
    cs_df = pd.DataFrame()
    cs_df["block_lgd_code"] = pd.to_numeric(raw_cs.iloc[:, 6], errors="coerce").astype(int)
    for raw_col, target in col_map.items():
        matched = next((c for c in raw_cs.columns if c.strip() == raw_col), None)
        if matched is not None:
            cs_df[target] = parse_number(raw_cs[matched])

    # 2. Delta scores from Composite (CS) 25-26 (cols 12..15 = Jun 25, Sep 25, Dec 25, Mar 26)
    ws25 = wb["Composite (CS) 25-26"]
    r25 = list(ws25.iter_rows(values_only=True))
    d25_rows = [r for r in r25[2:] if r and len(r) >= 16 and str(r[6] or "").strip().isdigit()]
    d25 = pd.DataFrame(
        {
            "block_lgd_code": [int(str(r[6]).strip()) for r in d25_rows],
            "delta_2025_06": [r[12] for r in d25_rows],
            "delta_2025_09": [r[13] for r in d25_rows],
            "delta_2025_12": [r[14] for r in d25_rows],
            "delta_2026_03": [r[15] for r in d25_rows],
        }
    )
    for c in ("delta_2025_06", "delta_2025_09", "delta_2025_12", "delta_2026_03"):
        d25[c] = parse_number(d25[c])

    # 3. Delta scores from Composite (CS) 24-25 (cols 11..13 = Mar 25, Dec 24, Sep 24)
    ws24 = wb["Composite (CS) 24-25"]
    r24 = list(ws24.iter_rows(values_only=True))
    d24_rows = [r for r in r24[2:] if r and len(r) >= 14 and str(r[6] or "").strip().isdigit()]
    d24 = pd.DataFrame(
        {
            "block_lgd_code": [int(str(r[6]).strip()) for r in d24_rows],
            "delta_2025_03": [r[11] for r in d24_rows],
            "delta_2024_12": [r[12] for r in d24_rows],
            "delta_2024_09": [r[13] for r in d24_rows],
        }
    )
    for c in ("delta_2025_03", "delta_2024_12", "delta_2024_09"):
        d24[c] = parse_number(d24[c])

    out = cs_df.merge(d24, on="block_lgd_code", how="outer").merge(d25, on="block_lgd_code", how="outer")
    return out.drop_duplicates(subset=["block_lgd_code"], keep="first").reset_index(drop=True)


def load_quarterly_rankings(raw_dir: Path) -> pd.DataFrame:
    """Pivot all 12 quarterly rankings JSON snapshots into wide per-block rank table."""

    rows = json.loads((raw_dir / "rankings/all_quarterly_rankings.json").read_text(encoding="utf-8"))
    df = pd.DataFrame(rows)
    df["block_lgd_code"] = pd.to_numeric(df["block_lgd"], errors="coerce")
    df = df.dropna(subset=["block_lgd_code"]).copy()
    df["block_lgd_code"] = df["block_lgd_code"].astype(int)
    df["rank"] = pd.to_numeric(df["rank"], errors="coerce")

    ym_to_col = {
        ("2023-24", "June"): "rank_2023_06",
        ("2023-24", "September"): "rank_2023_09",
        ("2023-24", "December"): "rank_2023_12",
        ("2023-24", "March"): "rank_2024_03",
        ("2024-25", "June"): "rank_2024_06",
        ("2024-25", "September"): "rank_2024_09",
        ("2024-25", "December"): "rank_2024_12",
        ("2024-25", "March"): "rank_2025_03",
        ("2025-26", "June"): "rank_2025_06",
        ("2025-26", "September"): "rank_2025_09",
        ("2025-26", "December"): "rank_2025_12",
        ("2025-26", "March"): "rank_2026_03",
    }
    df["rank_col"] = [ym_to_col.get((str(y).strip(), str(m).strip())) for y, m in zip(df["year"], df["month"])]
    df = df.dropna(subset=["rank_col"]).copy()

    wide = df.pivot_table(index="block_lgd_code", columns="rank_col", values="rank", aggfunc="first").reset_index()
    zone = df.sort_values("rank_col").groupby("block_lgd_code")["zonename"].last().rename("zone_name").reset_index()
    wide = wide.merge(zone, on="block_lgd_code", how="left")
    return wide


# ---------------------------------------------------------------------------
# 3-Tier Crosswalk Builder (Blocks & Districts -> cs_admin_standard.gpkg)
# ---------------------------------------------------------------------------


def build_abp_crosswalk(
    raw_dir: Path,
    out_dir: Path,
    *,
    skip_lgd_excel: bool = False,
) -> tuple[Path, dict[str, Any]]:
    """Build ``cs_admin_abp_crosswalk.sqlite`` linking ABP blocks & 765 districts to CoRE Stack."""

    t0 = time.perf_counter()
    admin_path = resolve_data_path("data/base_resources/cs_admin_standard.gpkg")
    mb_path = resolve_multilevel_resource("cs_admin_multilevel_boundaries.gpkg")
    lgd_dist_csv = resolve_data_path("data/admin-boundary/cs_gp_integration/lgd_state_district_mapping.csv")
    lgd_block_xlsx = resolve_data_path(
        "data/admin-boundary/cs_gp_integration/District_Village_Block_Gps_Mapping_2026-08-24_15-41-18.xlsx"
    )
    antyodaya_raw_dir = resolve_data_path("data/antyodaya/raw_files/2020")

    ll_df = pd.DataFrame(json.loads((raw_dir / "assets/lat_longs_final.json").read_text())["data"])
    ll_df["block_lgd_code"] = pd.to_numeric(ll_df["BLOCK LGD"], errors="coerce").astype(int)
    ll_df["district_lgd_code"] = pd.to_numeric(ll_df["DISTRICT LGD"], errors="coerce").astype(int)
    ll_df["state_lgd_code"] = pd.to_numeric(ll_df["STATE LGD"], errors="coerce").astype(int)
    ll_df["lat"] = pd.to_numeric(ll_df["Latitude"], errors="coerce")
    ll_df["lon"] = pd.to_numeric(ll_df["Longitude"], errors="coerce")
    ll_df = ll_df.rename(columns={"STATE": "state_name_abp", "DISTRICT": "district_name_abp", "BLOCK": "block_name_abp"})
    ll_df = ll_df.drop_duplicates(subset=["block_lgd_code"]).reset_index(drop=True)

    bsd = json.loads((raw_dir / "api/block_scorecard_data.json").read_text())
    sc_types = {int(r["block_lgd_code"]): str(r.get("block_type") or "Others") for r in bsd["score_card"]}
    ranks_df = load_quarterly_rankings(raw_dir)
    zone_map = dict(zip(ranks_df["block_lgd_code"], ranks_df["zone_name"]))

    abp_blk_codes = set(ll_df["block_lgd_code"].tolist())
    blk_meta_map = ll_df.set_index("block_lgd_code").to_dict(orient="index")

    # Load minimal admin table from cs_admin_standard.gpkg
    with sqlite3.connect(f"file:{admin_path.as_posix()}?mode=ro", uri=True) as conn:
        admin_df = pd.read_sql_query(
            """
            SELECT fid, village_id, state_name, district_name, TEHSIL,
                   pc11_state_id, pc11_district_id, pc11_subdistrict_id
            FROM cs_admin_standard
            """,
            conn,
        )
    admin_df["state_key"] = admin_df["state_name"].fillna("").map(normalize_key)
    admin_df["district_key"] = admin_df["district_name"].fillna("").map(normalize_key)
    admin_df["tehsil_key"] = admin_df["TEHSIL"].fillna("").map(normalize_key)
    admin_df["state_compact"] = admin_df["state_name"].fillna("").map(compact_norm)
    admin_df["district_compact"] = admin_df["district_name"].fillna("").map(compact_norm)
    admin_df["tehsil_compact"] = admin_df["TEHSIL"].fillna("").map(compact_norm)
    admin_vid_to_fids: dict[int, list[int]] = (
        admin_df.dropna(subset=["village_id"])
        .groupby(admin_df["village_id"].dropna().astype(int))["fid"]
        .apply(list)
        .to_dict()
    )

    # --- Tier 1a: LGD Excel exact Development Block Code -> Village Code (cached CSV for fast rebuilds) ---
    fid_records: dict[int, tuple[int, int | None, str, str, str]] = {}  # fid -> (blk, vid, tier, method, conf)
    lgd_cache_csv = raw_dir / "cache_lgd_abp_block_villages.csv"
    if lgd_cache_csv.is_file() and lgd_cache_csv.stat().st_size > 0:
        cached_pairs = pd.read_csv(lgd_cache_csv)
        for bi, vi in zip(cached_pairs["block_lgd_code"].astype(int), cached_pairs["village_id"].astype(int)):
            if bi in abp_blk_codes:
                for fid in admin_vid_to_fids.get(vi, ()):
                    fid_records.setdefault(fid, (bi, vi, "tier1_lgd_village", "lgd_block_village_exact", "HIGH"))
    elif not skip_lgd_excel and lgd_block_xlsx.is_file():
        print(f"[crosswalk] Scanning LGD Block-Village Excel ({lgd_block_xlsx.name})...")
        wb = openpyxl.load_workbook(lgd_block_xlsx, read_only=True, data_only=True)
        ws = wb[wb.sheetnames[0]]
        pair_rows: list[tuple[int, int]] = []
        for idx, row in enumerate(ws.iter_rows(values_only=True)):
            if idx < 2 or not row or len(row) < 10:
                continue
            b_val, v_val = row[5], row[9]
            if b_val is None or v_val is None:
                continue
            try:
                bi = int(float(b_val))
                if bi not in abp_blk_codes:
                    continue
                vi = int(float(v_val))
            except Exception:
                continue
            pair_rows.append((bi, vi))
            for fid in admin_vid_to_fids.get(vi, ()):
                fid_records.setdefault(fid, (bi, vi, "tier1_lgd_village", "lgd_block_village_exact", "HIGH"))
        wb.close()
        if pair_rows:
            pd.DataFrame(pair_rows, columns=["block_lgd_code", "village_id"]).drop_duplicates().to_csv(
                lgd_cache_csv, index=False
            )

    # --- Tier 1b: Antyodaya 2020 raw block_code -> village_code supplement ---
    if antyodaya_raw_dir.is_dir():
        for csv_path in sorted(antyodaya_raw_dir.glob("*.csv")):
            try:
                sub = pd.read_csv(csv_path, usecols=["block_code", "village_code"], low_memory=False)
            except Exception:
                continue
            sub["block_code"] = pd.to_numeric(sub["block_code"], errors="coerce")
            sub["village_code"] = pd.to_numeric(sub["village_code"], errors="coerce")
            sub = sub[sub["block_code"].isin(abp_blk_codes)].dropna()
            for bi, vi in zip(sub["block_code"].astype(int), sub["village_code"].astype(int)):
                for fid in admin_vid_to_fids.get(vi, ()):
                    fid_records.setdefault(fid, (bi, vi, "tier1_antyodaya_village", "antyodaya_block_village_exact", "HIGH"))

    matched_blks_t1 = {v[0] for v in fid_records.values()}

    # --- Tier 2: Normalized (state, district, block == tehsil) exact name match for remaining blocks ---
    tehsil_groups = admin_df.groupby(["state_compact", "district_compact", "tehsil_compact"])["fid"].apply(list).to_dict()
    state_tehsil_groups = admin_df.groupby(["state_compact", "tehsil_compact"])["fid"].apply(list).to_dict()
    for blk in sorted(abp_blk_codes - matched_blks_t1):
        meta = blk_meta_map[blk]
        st_c = compact_norm(meta["state_name_abp"])
        dt_c = compact_norm(meta["district_name_abp"])
        bk_c = compact_norm(meta["block_name_abp"])
        fids = tehsil_groups.get((st_c, dt_c, bk_c)) or state_tehsil_groups.get((st_c, bk_c)) or []
        unclaimed = [f for f in fids if f not in fid_records]
        if unclaimed:
            for fid in unclaimed:
                fid_records[fid] = (blk, None, "tier2_tehsil_name", "state_district_tehsil_exact", "MEDIUM")

    matched_blks_t2 = {v[0] for v in fid_records.values()}

    # --- Tier 3: Spatial point-in-tehsil + Voronoi multi-block split fallback using lat_longs_final.json ---
    remaining_blks = sorted(abp_blk_codes - matched_blks_t2)
    if remaining_blks and mb_path.is_file():
        tehsils_gdf = gpd.read_file(mb_path, layer="tehsils")
        rem_df = ll_df[ll_df["block_lgd_code"].isin(remaining_blks) & ll_df["lat"].notna() & ll_df["lon"].notna()].copy()
        if not rem_df.empty:
            pts = gpd.GeoDataFrame(
                rem_df,
                geometry=[Point(xy) for xy in zip(rem_df["lon"], rem_df["lat"])],
                crs="EPSG:4326",
            )
            hits = gpd.sjoin(
                pts,
                tehsils_gdf[["unit_id", "state_key", "district_key", "tehsil_key", "geometry"]],
                how="inner",
                predicate="within",
            )
            tehsil_key_to_fids = admin_df.groupby(["state_key", "district_key", "tehsil_key"])["fid"].apply(list).to_dict()
            # Group remaining blocks hitting the same tehsil so multi-block Sixth-Schedule tehsils
            # (e.g., West Karbi Anglong, Dima Hasao) split cleanly via Voronoi nearest block coordinate!
            with sqlite3.connect(f"file:{admin_path.as_posix()}?mode=ro", uri=True) as aconn:
                for (sk, dk, tk), grp in hits.groupby(["state_key", "district_key", "tehsil_key"]):
                    fids = tehsil_key_to_fids.get((sk, dk, tk), [])
                    unclaimed = [f for f in fids if f not in fid_records]
                    if not unclaimed:
                        continue
                    blks_here = [(int(r["block_lgd_code"]), float(r["lon"]), float(r["lat"])) for _, r in grp.iterrows()]
                    if len(blks_here) == 1:
                        blk = blks_here[0][0]
                        for fid in unclaimed:
                            fid_records[fid] = (blk, None, "tier3_spatial_tehsil", "latlon_point_in_tehsil", "LOW")
                    else:
                        # Compute fast R-tree bbox centers for unclaimed fids and assign nearest block point
                        ph = ", ".join(["?"] * len(unclaimed))
                        rt_rows = aconn.execute(
                            f"SELECT id, (minx + maxx) * 0.5, (miny + maxy) * 0.5 FROM rtree_cs_admin_standard_geom WHERE id IN ({ph})",
                            tuple(unclaimed),
                        ).fetchall()
                        for fid, cx, cy in rt_rows:
                            best_blk = min(blks_here, key=lambda b: (cx - b[1]) ** 2 + (cy - b[2]) ** 2)[0]
                            fid_records[int(fid)] = (best_blk, None, "tier3_voronoi_tehsil", "latlon_voronoi_in_tehsil", "LOW")

    # Assemble fid crosswalk table + exact pre-aggregated cs_admin (state_key, district_key) -> block links
    fid_admin_lookup = admin_df.set_index("fid")[["state_key", "district_key", "tehsil_key"]].to_dict(orient="index")
    fid_rows = []
    blk_fid_counts: Counter[int] = Counter()
    blk_match_info: dict[int, tuple[str, str, str]] = {}
    for fid, (blk, vid, tier, method, conf) in fid_records.items():
        meta = blk_meta_map[blk]
        adm = fid_admin_lookup.get(int(fid), {})
        blk_fid_counts[blk] += 1
        blk_match_info.setdefault(blk, (tier, method, conf))
        fid_rows.append(
            {
                "fid": int(fid),
                "village_id": int(vid) if vid is not None else None,
                "block_lgd_code": int(blk),
                "district_lgd_code": int(meta["district_lgd_code"]),
                "state_lgd_code": int(meta["state_lgd_code"]),
                "cs_state_key": adm.get("state_key"),
                "cs_district_key": adm.get("district_key"),
                "match_tier": tier,
                "match_method": method,
                "match_confidence": conf,
            }
        )
    fid_xwalk_df = pd.DataFrame(fid_rows)
    cs_dist_blk_links_df = (
        fid_xwalk_df.groupby(["cs_state_key", "cs_district_key", "block_lgd_code"], as_index=False)
        .agg(matched_fids=("fid", "count"))
        .rename(columns={"cs_state_key": "state_key", "cs_district_key": "district_key"})
        if not fid_xwalk_df.empty
        else pd.DataFrame(columns=["state_key", "district_key", "block_lgd_code", "matched_fids"])
    )

    # Assemble master 513-block catalog
    catalog_rows = []
    for _, r in ll_df.iterrows():
        blk = int(r["block_lgd_code"])
        tier, method, conf = blk_match_info.get(blk, ("outside_cs_admin", "state_not_in_cs_admin_gpkg", "NONE"))
        catalog_rows.append(
            {
                "block_lgd_code": blk,
                "state_lgd_code": int(r["state_lgd_code"]),
                "district_lgd_code": int(r["district_lgd_code"]),
                "state_name": str(r["state_name_abp"]).strip(),
                "district_name": str(r["district_name_abp"]).strip(),
                "block_name": str(r["block_name_abp"]).strip(),
                "block_type": sc_types.get(blk, "Others"),
                "zone_name": zone_map.get(blk),
                "lat": float(r["lat"]) if pd.notna(r["lat"]) else None,
                "lon": float(r["lon"]) if pd.notna(r["lon"]) else None,
                "in_cs_admin": 1 if blk_fid_counts[blk] > 0 else 0,
                "matched_fids": int(blk_fid_counts[blk]),
                "match_tier": tier,
                "match_method": method,
                "match_confidence": conf,
            }
        )
    catalog_df = pd.DataFrame(catalog_rows)

    # --- 3-Tier District Crosswalk (660 CoRE Stack districts -> 765 ABP districts) ---
    dp_df = pd.DataFrame(bsd["district_profile_data_district"])
    dp_df["district_lgd_code"] = pd.to_numeric(dp_df["district_lgd_code"], errors="coerce")
    dp_df["state_lgd_code"] = pd.to_numeric(dp_df["state_lgd_code"], errors="coerce")
    dp_df = dp_df.dropna(subset=["district_lgd_code"]).copy()
    dp_df["district_lgd_code"] = dp_df["district_lgd_code"].astype(int)
    dp_df["state_lgd_code"] = dp_df["state_lgd_code"].astype(int)
    dp_df["st_c"] = dp_df["state"].map(compact_norm)
    dp_df["dt_c"] = dp_df["district"].map(compact_norm)

    lgd_d = pd.read_csv(lgd_dist_csv)
    lgd_d["pc11_dist_int"] = pd.to_numeric(lgd_d["pc_11_district_d"], errors="coerce")
    t1_dist_map = (
        lgd_d.dropna(subset=["pc11_dist_int", "district_lgd_id"])
        .groupby("pc11_dist_int")["district_lgd_id"]
        .first()
        .to_dict()
    )
    dp_by_lgd = dp_df.set_index("district_lgd_code").to_dict(orient="index")
    dp_name_map = {(r["st_c"], r["dt_c"]): int(r["district_lgd_code"]) for _, r in dp_df.iterrows()}

    with sqlite3.connect(f"file:{mb_path.as_posix()}?mode=ro", uri=True) as conn:
        cs_dists = pd.read_sql_query(
            "SELECT unit_id, state_key, district_key, state_name, district_name, pc11_state_id, pc11_district_id FROM districts",
            conn,
        )

    dist_xwalk_rows = []
    for _, r in cs_dists.iterrows():
        pc11 = pd.to_numeric(r["pc11_district_id"], errors="coerce")
        st_c = compact_norm(r["state_name"])
        dt_c = compact_norm(r["district_name"])
        matched_lgd: int | None = None
        tier, method, conf = "unmatched", "unmatched", "NONE"

        if pd.notna(pc11):
            cand = t1_dist_map.get(float(pc11))
            if cand is not None and int(cand) in dp_by_lgd:
                matched_lgd = int(cand)
                tier, method, conf = "tier1_pc11_lgd", "pc11_district_id_exact", "HIGH"
        if matched_lgd is None and (st_c, dt_c) in dp_name_map:
            matched_lgd = dp_name_map[(st_c, dt_c)]
            tier, method, conf = "tier2_district_name", "state_district_name_exact", "HIGH"
        if matched_lgd is None:
            alias_dt = DISTRICT_NAME_ALIASES.get((st_c, dt_c))
            if alias_dt and (st_c, alias_dt) in dp_name_map:
                matched_lgd = dp_name_map[(st_c, alias_dt)]
                tier, method, conf = "tier3_district_alias", "curated_district_alias", "HIGH"
        if matched_lgd is None:
            # Substring / edit-distance fallback inside same state
            cands = [(k[1], v) for k, v in dp_name_map.items() if k[0] == st_c]
            best = next((v for d_name, v in cands if dt_c in d_name or d_name in dt_c), None)
            if best is not None:
                matched_lgd = best
                tier, method, conf = "tier3_district_substring", "state_district_substring", "MEDIUM"

        if matched_lgd is not None:
            info = dp_by_lgd[matched_lgd]
            dist_xwalk_rows.append(
                {
                    "state_key": r["state_key"],
                    "district_key": r["district_key"],
                    "state_name": r["state_name"],
                    "district_name": r["district_name"],
                    "district_lgd_code": int(matched_lgd),
                    "state_lgd_code": int(info["state_lgd_code"]),
                    "abp_district_name": str(info["district"]).strip(),
                    "abp_state_name": str(info["state"]).strip(),
                    "match_tier": tier,
                    "match_method": method,
                    "match_confidence": conf,
                }
            )
    dist_xwalk_df = pd.DataFrame(dist_xwalk_rows)

    # Write SQLite atomically
    out_dir.mkdir(parents=True, exist_ok=True)
    xwalk_path = out_dir / "cs_admin_abp_crosswalk.sqlite"
    admin_st = admin_path.stat()
    audit = {
        "built_at_utc": utc_now(),
        "admin_gpkg": str(admin_path),
        "admin_size": int(admin_st.st_size),
        "admin_mtime_ns": int(admin_st.st_mtime_ns),
        "total_abp_blocks": int(len(catalog_df)),
        "blocks_matched_in_cs_admin": int((catalog_df["in_cs_admin"] == 1).sum()),
        "blocks_outside_cs_admin": int((catalog_df["in_cs_admin"] == 0).sum()),
        "matched_admin_fids": int(len(fid_xwalk_df)),
        "block_match_tiers": catalog_df["match_tier"].value_counts().to_dict(),
        "total_cs_districts": int(len(cs_dists)),
        "districts_matched": int(len(dist_xwalk_df)),
        "district_match_rate_pct": round(100.0 * len(dist_xwalk_df) / max(len(cs_dists), 1), 2),
        "district_match_tiers": dist_xwalk_df["match_tier"].value_counts().to_dict() if not dist_xwalk_df.empty else {},
        "elapsed_seconds": round(time.perf_counter() - t0, 2),
    }

    with tempfile.TemporaryDirectory(prefix="abp_xwalk_") as tmpdir:
        tmp_db = Path(tmpdir) / xwalk_path.name
        with sqlite3.connect(tmp_db) as conn:
            fid_xwalk_df.to_sql("admin_fid_block_crosswalk", conn, if_exists="replace", index=False)
            cs_dist_blk_links_df.to_sql("abp_cs_district_block_links", conn, if_exists="replace", index=False)
            catalog_df.to_sql("abp_block_catalog", conn, if_exists="replace", index=False)
            dist_xwalk_df.to_sql("admin_district_crosswalk", conn, if_exists="replace", index=False)
            conn.execute(
                """
                CREATE TABLE crosswalk_metadata (
                    id INTEGER PRIMARY KEY,
                    admin_size INTEGER NOT NULL,
                    admin_mtime_ns INTEGER NOT NULL,
                    audit_json TEXT NOT NULL
                )
                """
            )
            conn.execute(
                "INSERT INTO crosswalk_metadata VALUES (1, ?, ?, ?)",
                (int(admin_st.st_size), int(admin_st.st_mtime_ns), json.dumps(audit)),
            )
            conn.execute("CREATE UNIQUE INDEX idx_fid_blk_fid ON admin_fid_block_crosswalk (fid)")
            conn.execute("CREATE INDEX idx_fid_blk_code ON admin_fid_block_crosswalk (block_lgd_code)")
            conn.execute("CREATE INDEX idx_cs_dist_blk ON abp_cs_district_block_links (state_key, district_key)")
            conn.execute("CREATE UNIQUE INDEX idx_cat_blk ON abp_block_catalog (block_lgd_code)")
            conn.execute("CREATE UNIQUE INDEX idx_dist_keys ON admin_district_crosswalk (state_key, district_key)")
            conn.execute("CREATE INDEX idx_dist_lgd ON admin_district_crosswalk (district_lgd_code)")
            conn.execute("PRAGMA optimize")
            conn.commit()
        if xwalk_path.exists():
            xwalk_path.unlink()
        shutil.move(str(tmp_db), str(xwalk_path))

    (out_dir / "cs_admin_abp_crosswalk_audit.json").write_text(
        json.dumps(audit, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(
        f"[crosswalk] Built {xwalk_path.name}: blocks={audit['blocks_matched_in_cs_admin']}/{audit['total_abp_blocks']} "
        f"({audit['matched_admin_fids']:,} village fids), districts={audit['districts_matched']}/{audit['total_cs_districts']} "
        f"({audit['district_match_rate_pct']}%) in {audit['elapsed_seconds']}s"
    )
    return xwalk_path, audit


# ---------------------------------------------------------------------------
# Dataset 1: abp_block_scorecard.sqlite (513 blocks + Antyodaya-style clusters)
# ---------------------------------------------------------------------------


def build_block_scorecard_db(
    raw_dir: Path,
    out_dir: Path,
    wb: openpyxl.Workbook,
) -> tuple[Path, pd.DataFrame, list[dict[str, Any]], list[dict[str, Any]], dict[str, Any]]:
    bsd = json.loads((raw_dir / "api/block_scorecard_data.json").read_text())
    india_data = json.loads((raw_dir / "config/india_data.json").read_text())["block"]
    ll_df = pd.DataFrame(json.loads((raw_dir / "assets/lat_longs_final.json").read_text())["data"])
    ll_df["block_lgd_code"] = pd.to_numeric(ll_df["BLOCK LGD"], errors="coerce").astype(int)
    ll_df["lat"] = pd.to_numeric(ll_df["Latitude"], errors="coerce")
    ll_df["lon"] = pd.to_numeric(ll_df["Longitude"], errors="coerce")

    # Canonical full-FY snapshot: March 2026 (all 513 blocks including West Bengal, exact parity with API)
    m26 = load_kpi_excel_sheet(wb, "March 26")
    # Latest Q1 FY26-27 snapshot: June 2026 (supplement any null cells & record Q1 status)
    j26 = load_kpi_excel_sheet(wb, "June 26")
    # Historical March 2025 for PMGDISHA (ind_38) before its retirement
    m25 = load_kpi_excel_sheet(wb, "March 25")

    df = m26.copy()
    if "pmgdisha_gp_certified_pct" in m25.columns:
        df = df.merge(m25[["block_lgd_code", "pmgdisha_gp_certified_pct"]], on="block_lgd_code", how="left")

    # Attach block_type, zone_name, lat/lon, and block_header_kpis (schools, AWC, villages, GPs)
    sc_types = {int(r["block_lgd_code"]): str(r.get("block_type") or "Others") for r in bsd["score_card"]}
    ranks_df = load_quarterly_rankings(raw_dir)
    zone_map = dict(zip(ranks_df["block_lgd_code"], ranks_df["zone_name"]))

    hk = pd.DataFrame(bsd["block_header_kpis"])
    hk["block_lgd_code"] = pd.to_numeric(hk["block_lgd_code"], errors="coerce").astype(int)
    for c in ("number_of_schools", "number_of_anganwadi_centers", "number_of_villages", "number_of_gram_panchayats"):
        hk[c] = parse_number(hk[c])
    hk = hk.drop_duplicates(subset=["block_lgd_code"])[
        ["block_lgd_code", "number_of_schools", "number_of_anganwadi_centers", "number_of_villages", "number_of_gram_panchayats"]
    ]

    df = df.merge(hk, on="block_lgd_code", how="left")
    df = df.merge(ll_df[["block_lgd_code", "lat", "lon"]].drop_duplicates("block_lgd_code"), on="block_lgd_code", how="left")
    df["abp_block_type"] = df["block_lgd_code"].map(lambda b: sc_types.get(int(b), "Others"))
    df["abp_is_pvtg"] = (df["abp_block_type"].str.upper() == "PVTG").astype(int)
    df["abp_zone_name"] = df["block_lgd_code"].map(lambda b: zone_map.get(int(b)))

    # Structural density ratios (remove block-size bias!)
    v_cnt = df["number_of_villages"].replace(0, np.nan)
    gp_cnt = df["number_of_gram_panchayats"].replace(0, np.nan)
    df["schools_per_village"] = (df["number_of_schools"] / v_cnt).round(4)
    df["awc_per_village"] = (df["number_of_anganwadi_centers"] / v_cnt).round(4)
    df["shg_hh_per_village"] = (df["shg_hh_added"] / v_cnt).round(4)
    df["banking_touchpoints_per_gp"] = (df["banking_touchpoints"] / gp_cnt).round(4)

    # State & India benchmark comparison counts (using state_average + india_data.json)
    st_avg_rows = bsd["state_average"]
    st_avg_map = {int(r["state_lgd_code"]): r for r in st_avg_rows if str(r.get("state_lgd_code", "")).isdigit()}
    above_state = np.zeros(len(df), dtype=int)
    compared_state = np.zeros(len(df), dtype=int)
    above_india = np.zeros(len(df), dtype=int)
    compared_india = np.zeros(len(df), dtype=int)
    saturated_95 = np.zeros(len(df), dtype=int)

    for canon, aid, _th, _cat, invert, log_scale, _fk, _pats in BLOCK_KPI_DEFS:
        if canon not in df.columns or canon == "pmgdisha_gp_certified_pct":
            continue
        vals = pd.to_numeric(df[canon], errors="coerce").to_numpy(dtype=np.float64)
        if not log_scale and not invert:
            saturated_95 += np.where(np.isfinite(vals) & (vals >= 95.0), 1, 0)
        ind_key = f"indicator_{aid}"
        ind_bench = pd.to_numeric(pd.Series([india_data.get(ind_key)]), errors="coerce").iloc[0]
        if pd.notna(ind_bench):
            ok = np.isfinite(vals)
            compared_india += ok.astype(int)
            better = (vals <= ind_bench) if invert else (vals >= ind_bench)
            above_india += (ok & better).astype(int)
        for idx_r, st_code in enumerate(df["state_lgd_code"]):
            if pd.isna(st_code) or not np.isfinite(vals[idx_r]):
                continue
            st_row = st_avg_map.get(int(st_code))
            if not st_row:
                continue
            sv = pd.to_numeric(pd.Series([st_row.get(ind_key)]), errors="coerce").iloc[0]
            if pd.notna(sv):
                compared_state[idx_r] += 1
                if (vals[idx_r] <= sv) if invert else (vals[idx_r] >= sv):
                    above_state[idx_r] += 1

    df["kpis_above_state_avg"] = above_state
    safe_st = np.where(compared_state > 0, compared_state, 1)
    safe_in = np.where(compared_india > 0, compared_india, 1)
    df["kpis_above_state_avg_pct"] = np.where(compared_state > 0, np.round(100.0 * above_state / safe_st, 2), np.nan)
    df["kpis_above_india_avg"] = above_india
    df["kpis_above_india_avg_pct"] = np.where(compared_india > 0, np.round(100.0 * above_india / safe_in, 2), np.nan)
    df["kpis_saturated_95pct_count"] = saturated_95

    # --- Stage 1: Antyodaya-style 1D MiniBatchKMeans on features ---
    feat_scores_dict: dict[str, np.ndarray] = {}
    feat_class_scores: dict[str, np.ndarray] = {}
    feature_meta: list[dict[str, Any]] = []

    # Build feature list: 38 active KPIs + 2 density-normalized social features (used in shg_financial_inclusion)
    feature_specs: list[tuple[str, str, str, bool, bool, int | None]] = [
        (canon, theme, cat, invert, log_scale, fk)
        for canon, _aid, theme, cat, invert, log_scale, fk, _pats in BLOCK_KPI_DEFS
        if canon in df.columns and canon != "pmgdisha_gp_certified_pct"
    ]
    feature_specs.extend(
        [
            ("shg_hh_per_village", "social_financial", "shg_financial_inclusion", False, True, 3),
            ("banking_touchpoints_per_gp", "social_financial", "shg_financial_inclusion", False, True, 3),
        ]
    )

    for col, theme, cat, invert, log_scale, force_k in feature_specs:
        norm = normalize_feature_values(df[col], invert=invert, log_scale=log_scale)
        # Fallback to log1p(raw count) if density denominator was null
        if col == "shg_hh_per_village":
            raw_norm = normalize_feature_values(df["shg_hh_added"], invert=False, log_scale=True)
            norm = np.where(np.isfinite(norm), norm, raw_norm)
        elif col == "banking_touchpoints_per_gp":
            raw_norm = normalize_feature_values(df["banking_touchpoints"], invert=False, log_scale=True)
            norm = np.where(np.isfinite(norm), norm, raw_norm)

        lbl_int, fmeta = fit_1d_minibatch_kmeans(norm, requested_k=force_k)
        feat_scores_dict[col] = norm
        feat_class_scores[col] = int_labels_to_score(lbl_int)
        df[f"{col}_feat_value"] = np.round(norm, 4)
        feature_meta.append(
            {
                "dataset": "abp_block_scorecard",
                "feature_id": col,
                "theme": theme,
                "category": cat,
                "inverted": invert,
                "log_scaled": log_scale,
                **fmeta,
            }
        )

    # --- Stage 2: 11 Granular Domain Category Indices & Clusters ---
    category_meta: list[dict[str, Any]] = []
    category_cutpoints: dict[str, dict[str, Any]] = {}
    for cat_id, theme_id, display_name, members in BLOCK_CATEGORIES:
        if len(members) == 1:
            # Single-indicator category (groundwater_sustainability): preserve continuous normalized resolution!
            cat_vals = feat_scores_dict[members[0]].copy()
        else:
            stack = np.vstack([feat_class_scores[m] for m in members])
            with np.errstate(invalid="ignore"):
                cat_vals = np.nanmean(stack, axis=0)
        lbl_int, cmeta = fit_1d_minibatch_kmeans(cat_vals, requested_k=3)
        df[f"{cat_id}_cat_value"] = np.round(cat_vals, 4)
        df[f"{cat_id}_cat_cluster"] = int_labels_to_str(lbl_int)
        category_cutpoints[cat_id] = {"cutpoints": cmeta["cutpoints"], "n_clusters": cmeta["n_clusters"]}
        category_meta.append(
            {
                "dataset": "abp_block_scorecard",
                "level": "sub_category",
                "category_id": cat_id,
                "theme": theme_id,
                "display_name": display_name,
                "members": list(members),
                **cmeta,
            }
        )

    # --- Stage 2b: 5 Official NITI Aayog Theme Indices & Clusters ---
    theme_cols = []
    for theme_col, display_name, subcats in OFFICIAL_THEMES:
        stack = np.vstack([df[f"{sc}_cat_value"].to_numpy(dtype=np.float64) for sc in subcats])
        with np.errstate(invalid="ignore"):
            t_vals = np.nanmean(stack, axis=0)
        lbl_int, tmeta = fit_1d_minibatch_kmeans(t_vals, requested_k=3)
        df[f"{theme_col}_cat_value"] = np.round(t_vals, 4)
        df[f"{theme_col}_cat_cluster"] = int_labels_to_str(lbl_int)
        theme_cols.append(f"{theme_col}_cat_value")
        category_cutpoints[theme_col] = {"cutpoints": tmeta["cutpoints"], "n_clusters": tmeta["n_clusters"]}
        category_meta.append(
            {
                "dataset": "abp_block_scorecard",
                "level": "official_theme",
                "category_id": theme_col,
                "theme": theme_col,
                "display_name": display_name,
                "members": list(subcats),
                **tmeta,
            }
        )

    # Overall Scorecard Index & Cluster (weighted by official NITI Aayog theme weights:
    # Health 30%, Education 30%, Agri & Water 20%, Basic Infra 15%, Social/Financial 5% ->
    # plus equal-weight sensitivity check; we use official NITI Aayog weights!)
    niti_weights = np.array([0.30, 0.30, 0.20, 0.15, 0.05], dtype=np.float64)
    theme_mat = df[theme_cols].to_numpy(dtype=np.float64)
    valid_w = np.where(np.isfinite(theme_mat), niti_weights[None, :], 0.0)
    w_sum = valid_w.sum(axis=1)
    overall_vals = np.where(w_sum > 0, np.where(np.isfinite(theme_mat), theme_mat * niti_weights[None, :], 0.0).sum(axis=1) / w_sum, np.nan)
    ov_lbl, ov_meta = fit_1d_minibatch_kmeans(overall_vals, requested_k=3)
    df["abp_overall_cat_value"] = np.round(overall_vals, 4)
    df["abp_overall_cat_cluster"] = int_labels_to_str(ov_lbl)
    category_cutpoints["abp_overall"] = {"cutpoints": ov_meta["cutpoints"], "n_clusters": ov_meta["n_clusters"]}
    category_meta.append(
        {
            "dataset": "abp_block_scorecard",
            "level": "overall",
            "category_id": "abp_overall",
            "theme": "overall",
            "display_name": "Overall ABP Scorecard (NITI Theme-Weighted)",
            "members": [t[0] for t in OFFICIAL_THEMES],
            **ov_meta,
        }
    )

    # Strongest / weakest theme per block for instant human readability
    short_theme_names = ["health_nutrition", "education", "agriculture_water", "basic_infrastructure", "social_financial"]
    strongest, weakest = [], []
    for row_vals in theme_mat:
        if not np.isfinite(row_vals).any():
            strongest.append(None)
            weakest.append(None)
        else:
            strongest.append(short_theme_names[int(np.nanargmax(row_vals))])
            weakest.append(short_theme_names[int(np.nanargmin(row_vals))])
    df["abp_strongest_theme"] = strongest
    df["abp_weakest_theme"] = weakest

    # --- Stage 3: Multi-Dimensional Block Development Archetype (4-cluster MiniBatchKMeans) ---
    def _label_block_archetypes(centroids: dict[int, dict[str, float]]) -> dict[int, str]:
        # Ordered 1 (highest overall mean) .. 4 (lowest overall mean)
        out_labels: dict[int, str] = {}
        out_labels[1] = "BALANCED_HIGH_PERFORMER"
        out_labels[4] = "HIGH_PRIORITY_MULTI_DEFICIT"
        # Differentiate middle two archetypes by their dominant relative strength
        for cid in (2, 3):
            c = centroids[cid]
            edu = c["theme_education_cat_value"]
            hlt = c["theme_health_nutrition_cat_value"]
            inf = c["theme_basic_infrastructure_cat_value"]
            agr = c["theme_agriculture_water_cat_value"]
            if cid == 2:
                out_labels[cid] = "INFRA_HEALTH_STRONG_EDU_GAP" if (hlt + inf) / 2.0 > edu + 0.04 else "HUMAN_CAPITAL_STRONG_INFRA_GAP"
            else:
                out_labels[cid] = "EDUCATION_RESILIENT_SERVICE_GAP" if edu > (hlt + inf) / 2.0 else "MODERATE_EMERGING_MIXED"
        return out_labels

    arch_ids, arch_labels, arch_meta = fit_archetype_clusters(
        df, theme_cols, n_clusters=4, label_fn=_label_block_archetypes
    )
    df["abp_archetype_id"] = np.where(arch_ids > 0, arch_ids, np.nan)
    df["abp_archetype_label"] = arch_labels

    # Also attach June 2026 headline tap water / ANC / TB freshness columns (non-fiscal-reset)
    j26_cols = [c for c in ("tap_water_hh_pct", "tb_treatment_success_pct", "bharatnet_live_gp_pct") if c in j26.columns]
    j26_sub = j26[["block_lgd_code", *j26_cols]].rename(columns={c: f"{c}_jun26" for c in j26_cols})
    df = df.merge(j26_sub, on="block_lgd_code", how="left")

    # Write SQLite atomically
    db_path = out_dir / "abp_block_scorecard.sqlite"
    with tempfile.TemporaryDirectory(prefix="abp_sc_") as tmpdir:
        tmp_db = Path(tmpdir) / db_path.name
        with sqlite3.connect(tmp_db) as conn:
            df.to_sql("block_wide", conn, if_exists="replace", index=False)
            pd.DataFrame(st_avg_rows).to_sql("state_benchmarks", conn, if_exists="replace", index=False)
            conn.execute(
                "CREATE TABLE cluster_metadata (key TEXT PRIMARY KEY, value_json TEXT NOT NULL)"
            )
            conn.execute(
                "INSERT INTO cluster_metadata VALUES (?, ?)",
                ("cutpoints", json.dumps(category_cutpoints)),
            )
            conn.execute(
                "INSERT INTO cluster_metadata VALUES (?, ?)",
                ("archetypes", json.dumps(arch_meta)),
            )
            conn.execute(
                "INSERT INTO cluster_metadata VALUES (?, ?)",
                ("build_info", json.dumps({"built_at_utc": utc_now(), "snapshot_quarter": "2026_03", "latest_q1_quarter": "2026_06", "block_count": len(df)})),
            )
            conn.execute("CREATE UNIQUE INDEX idx_sc_blk ON block_wide (block_lgd_code)")
            conn.execute("CREATE INDEX idx_sc_state ON block_wide (state_lgd_code)")
            conn.execute("PRAGMA optimize")
            conn.commit()
        if db_path.exists():
            db_path.unlink()
        shutil.move(str(tmp_db), str(db_path))

    print(f"[scorecard] Built {db_path.name}: {len(df)} blocks x {len(df.columns)} cols | archetypes={arch_meta['label_distribution']}")
    return db_path, df, feature_meta, category_meta, arch_meta


# ---------------------------------------------------------------------------
# Dataset 2: abp_block_trajectory.sqlite (513 blocks x 14 quarters 2023-2026)
# ---------------------------------------------------------------------------


def build_block_trajectory_db(
    raw_dir: Path,
    out_dir: Path,
    wb: openpyxl.Workbook,
) -> tuple[Path, pd.DataFrame, list[dict[str, Any]], list[dict[str, Any]], dict[str, Any]]:
    # 1. Load all 14 quarterly KPI sheets into a dictionary
    q_frames: dict[str, pd.DataFrame] = {}
    for sheet_name, q_tag, _year_f in QUARTER_SHEETS:
        q_frames[q_tag] = load_kpi_excel_sheet(wb, sheet_name)
    # Merge the 13 newly added blocks (March 2025 baseline) so they also have baseline deltas!
    new13 = load_kpi_excel_sheet(wb, "13 new ABP March 25")

    master = q_frames["2026_03"][
        ["block_lgd_code", "state_lgd_code", "district_lgd_code", "state_name_abp", "district_name_abp", "block_name_abp"]
    ].copy()

    # 2. Attach official 13-quarter Composite Scores & Delta Scores
    cs_df = load_composite_scores_from_excel(wb)
    ranks_df = load_quarterly_rankings(raw_dir)
    df = master.merge(cs_df, on="block_lgd_code", how="left").merge(ranks_df, on="block_lgd_code", how="left")

    # Composite Score trajectory metrics (Mar 2023 -> Mar 2026)
    cs_series_cols = [
        ("cs_2023_03", 2023.25),
        ("cs_2023_06", 2023.50),
        ("cs_2023_09", 2023.75),
        ("cs_2023_12", 2024.00),
        ("cs_2024_03", 2024.25),
        ("cs_2024_06", 2024.50),
        ("cs_2024_09", 2024.75),
        ("cs_2024_12", 2025.00),
        ("cs_2025_03", 2025.25),
        ("cs_2025_06", 2025.50),
        ("cs_2025_09", 2025.75),
        ("cs_2025_12", 2026.00),
        ("cs_2026_03", 2026.25),
    ]
    cs_cols = [c for c, _ in cs_series_cols if c in df.columns]
    cs_xs = [x for c, x in cs_series_cols if c in df.columns]
    cs_mat = df[cs_cols].apply(pd.to_numeric, errors="coerce").to_numpy(dtype=np.float64)

    df["cs_quarters_observed"] = np.isfinite(cs_mat).sum(axis=1)
    # First & last observed composite score per row
    first_cs, last_cs = [], []
    for row in cs_mat:
        ok = np.where(np.isfinite(row))[0]
        first_cs.append(float(row[ok[0]]) if len(ok) else np.nan)
        last_cs.append(float(row[ok[-1]]) if len(ok) else np.nan)
    df["cs_baseline"] = np.round(first_cs, 3)
    df["cs_latest"] = np.round(last_cs, 3)
    df["cs_total_gain"] = np.round(df["cs_latest"] - df["cs_baseline"], 3)
    df["cs_ols_slope_per_year"] = np.round(compute_ols_slope(cs_xs, cs_mat), 3)
    with np.errstate(invalid="ignore"):
        has_cs = np.isfinite(cs_mat).any(axis=1)
        df["cs_mean"] = np.where(has_cs, np.round(np.nanmean(np.where(has_cs[:, None], cs_mat, 0.0), axis=1), 3), np.nan)
        df["cs_min"] = [round(float(np.nanmin(r)), 3) if np.isfinite(r).any() else np.nan for r in cs_mat]
        df["cs_max"] = [round(float(np.nanmax(r)), 3) if np.isfinite(r).any() else np.nan for r in cs_mat]
        df["cs_volatility_sd"] = [round(float(np.nanstd(r)), 3) if np.isfinite(r).sum() >= 2 else np.nan for r in cs_mat]
    df["cs_fy25_26_gain"] = np.round(
        pd.to_numeric(df.get("cs_2026_03"), errors="coerce")
        - pd.to_numeric(df.get("cs_2025_03_updated", df.get("cs_2025_03")), errors="coerce"),
        3,
    )
    df["cs_latest_delta"] = pd.to_numeric(df.get("delta_2026_03"), errors="coerce").round(3)

    # Ranking trajectory metrics (12 quarters Jun 2023 -> Mar 2026; lower rank = better)
    rank_cols = [
        c
        for c in (
            "rank_2023_06", "rank_2023_09", "rank_2023_12", "rank_2024_03",
            "rank_2024_06", "rank_2024_09", "rank_2024_12", "rank_2025_03",
            "rank_2025_06", "rank_2025_09", "rank_2025_12", "rank_2026_03",
        )
        if c in df.columns
    ]
    rank_mat = df[rank_cols].apply(pd.to_numeric, errors="coerce").to_numpy(dtype=np.float64)
    df["quarters_ranked"] = np.isfinite(rank_mat).sum(axis=1)
    first_rk, last_rk = [], []
    for row in rank_mat:
        ok = np.where(np.isfinite(row))[0]
        first_rk.append(float(row[ok[0]]) if len(ok) else np.nan)
        last_rk.append(float(row[ok[-1]]) if len(ok) else np.nan)
    df["rank_first"] = first_rk
    df["rank_latest"] = last_rk
    df["rank_net_improvement"] = np.round(df["rank_first"] - df["rank_latest"], 1)  # positive = improved rank!
    df["rank_best"] = [float(np.nanmin(r)) if np.isfinite(r).any() else np.nan for r in rank_mat]
    df["rank_worst"] = [float(np.nanmax(r)) if np.isfinite(r).any() else np.nan for r in rank_mat]
    df["rank_median"] = [round(float(np.nanmedian(r)), 1) if np.isfinite(r).any() else np.nan for r in rank_mat]
    df["quarters_in_top_50"] = np.where(np.isfinite(rank_mat) & (rank_mat <= 50), 1, 0).sum(axis=1)
    df["quarters_in_top_100"] = np.where(np.isfinite(rank_mat) & (rank_mat <= 100), 1, 0).sum(axis=1)

    # 3. Fiscal-Year-Consistent KPI Gains (Baseline Mar 2023 [or Mar 25 for 13 new] -> Mar 2026 full-FY!)
    # Avoids April-1 Q1 fiscal reset distortion on Hypertension/Diabetes screening!
    base_all = pd.concat([q_frames["2023_03"], new13], ignore_index=True).drop_duplicates("block_lgd_code", keep="first").set_index("block_lgd_code")
    mar26_idx = q_frames["2026_03"].set_index("block_lgd_code")
    jun25_idx = q_frames["2025_06"].set_index("block_lgd_code")
    jun26_idx = q_frames["2026_06"].set_index("block_lgd_code")

    theme_gain_buckets: dict[str, list[np.ndarray]] = {
        "health_nutrition": [],
        "education": [],
        "agriculture_water": [],
        "basic_infrastructure": [],
        "social_financial": [],
    }
    improved_cnt = np.zeros(len(df), dtype=int)
    regressed_cnt = np.zeros(len(df), dtype=int)
    compared_cnt = np.zeros(len(df), dtype=int)

    blk_order = df["block_lgd_code"].tolist()
    for canon, _aid, theme, _cat, invert, log_scale, _fk, _pats in BLOCK_KPI_DEFS:
        if canon not in mar26_idx.columns or canon not in base_all.columns:
            continue
        v_end = mar26_idx.reindex(blk_order)[canon].to_numpy(dtype=np.float64)
        v_beg = base_all.reindex(blk_order)[canon].to_numpy(dtype=np.float64)
        raw_delta = v_end - v_beg
        # Signed improvement (+ = better regardless of polarity!)
        signed_imp = -raw_delta if invert else raw_delta
        ok = np.isfinite(signed_imp)
        compared_cnt += ok.astype(int)
        tol = 0.5 if not log_scale else 5.0
        improved_cnt += (ok & (signed_imp > tol)).astype(int)
        regressed_cnt += (ok & (signed_imp < -tol)).astype(int)
        if not log_scale:
            df[f"{canon}_fy_gain_pp"] = np.round(signed_imp, 2)
            theme_gain_buckets[theme].append(signed_imp)
        else:
            # Percent growth for count KPIs (SHG HHs, banking touchpoints)
            safe_beg = np.where(ok & (v_beg > 0), v_beg, 1.0)
            pct_growth = np.where(ok & (v_beg > 0), np.clip(100.0 * raw_delta / safe_beg, -100.0, 500.0), np.nan)
            df[f"{canon}_fy_growth_pct"] = np.round(pct_growth, 2)

    # Also compute Q1 YoY change (Jun 2025 -> Jun 2026) on key live KPIs (zero fiscal reset bias!)
    for canon in ("tap_water_hh_pct", "tb_treatment_success_pct", "bharatnet_live_gp_pct", "nqas_certified_pct"):
        if canon in jun26_idx.columns and canon in jun25_idx.columns:
            v26 = jun26_idx.reindex(blk_order)[canon].to_numpy(dtype=np.float64)
            v25 = jun25_idx.reindex(blk_order)[canon].to_numpy(dtype=np.float64)
            df[f"{canon}_yoy_jun26_pp"] = np.round(v26 - v25, 2)

    df["kpis_improved_count"] = improved_cnt
    df["kpis_regressed_count"] = regressed_cnt
    safe_cmp = np.where(compared_cnt > 0, compared_cnt, 1)
    df["kpis_improved_share_pct"] = np.where(compared_cnt > 0, np.round(100.0 * improved_cnt / safe_cmp, 2), np.nan)

    for theme_key, arr_list in theme_gain_buckets.items():
        if arr_list:
            with np.errstate(invalid="ignore"):
                df[f"{theme_key}_mean_fy_gain_pp"] = np.round(np.nanmean(np.vstack(arr_list), axis=0), 2)

    # --- Antyodaya-style MiniBatchKMeans Trajectory Categories ---
    feature_meta: list[dict[str, Any]] = []
    category_meta: list[dict[str, Any]] = []
    category_cutpoints: dict[str, dict[str, Any]] = {}

    # 4 trajectory dimensions:
    # 1. cs_level (current composite score level)
    # 2. cs_momentum (composite gain + OLS velocity)
    # 3. rank_consistency (inverse median rank + top-100 frequency)
    # 4. kpi_improvement_breadth (share of KPIs improving + average theme gain)
    f_cs_latest = normalize_feature_values(df["cs_latest"])
    f_cs_gain = normalize_feature_values(df["cs_total_gain"])
    f_cs_slope = normalize_feature_values(df["cs_ols_slope_per_year"])
    f_rank_med = normalize_feature_values(df["rank_median"], invert=True)
    f_rank_top100 = normalize_feature_values(df["quarters_in_top_100"])
    f_imp_share = normalize_feature_values(df["kpis_improved_share_pct"])
    theme_gain_cols = [c for c in df.columns if c.endswith("_mean_fy_gain_pp")]
    with np.errstate(invalid="ignore"):
        mean_all_gain = np.nanmean(df[theme_gain_cols].to_numpy(dtype=np.float64), axis=1)
    df["overall_mean_fy_gain_pp"] = np.round(mean_all_gain, 2)
    f_mean_gain = normalize_feature_values(df["overall_mean_fy_gain_pp"])

    traj_features = {
        "cs_latest": f_cs_latest,
        "cs_total_gain": f_cs_gain,
        "cs_ols_slope_per_year": f_cs_slope,
        "rank_median_inv": f_rank_med,
        "quarters_in_top_100": f_rank_top100,
        "kpis_improved_share_pct": f_imp_share,
        "overall_mean_fy_gain_pp": f_mean_gain,
    }
    feat_lbl_scores: dict[str, np.ndarray] = {}
    for fname, fvals in traj_features.items():
        li, fm = fit_1d_minibatch_kmeans(fvals, requested_k=3)
        feat_lbl_scores[fname] = int_labels_to_score(li)
        feature_meta.append({"dataset": "abp_block_trajectory", "feature_id": fname, "theme": "trajectory", "category": fname, "inverted": fname.endswith("_inv"), "log_scaled": False, **fm})

    traj_cats = [
        ("cs_level", "Composite Score Level", ("cs_latest",), True),
        ("cs_momentum", "Composite Score Momentum", ("cs_total_gain", "cs_ols_slope_per_year"), False),
        ("rank_consistency", "Ranking Consistency", ("rank_median_inv", "quarters_in_top_100"), False),
        ("kpi_improvement_breadth", "KPI Improvement Breadth", ("kpis_improved_share_pct", "overall_mean_fy_gain_pp"), False),
    ]
    traj_cat_cols = []
    for cid, disp, members, use_cont in traj_cats:
        if use_cont:
            cvals = traj_features[members[0]]
        else:
            with np.errstate(invalid="ignore"):
                cvals = np.nanmean(np.vstack([traj_features[m] for m in members]), axis=0)
        li, cm = fit_1d_minibatch_kmeans(cvals, requested_k=3)
        df[f"{cid}_cat_value"] = np.round(cvals, 4)
        df[f"{cid}_cat_cluster"] = int_labels_to_str(li)
        traj_cat_cols.append(f"{cid}_cat_value")
        category_cutpoints[cid] = {"cutpoints": cm["cutpoints"], "n_clusters": cm["n_clusters"]}
        category_meta.append(
            {"dataset": "abp_block_trajectory", "level": "category", "category_id": cid, "theme": "trajectory", "display_name": disp, "members": list(members), **cm}
        )

    with np.errstate(invalid="ignore"):
        ov_traj = np.nanmean(df[traj_cat_cols].to_numpy(dtype=np.float64), axis=1)
    ov_li, ov_cm = fit_1d_minibatch_kmeans(ov_traj, requested_k=3)
    df["trajectory_overall_cat_value"] = np.round(ov_traj, 4)
    df["trajectory_overall_cat_cluster"] = int_labels_to_str(ov_li)
    category_cutpoints["trajectory_overall"] = {"cutpoints": ov_cm["cutpoints"], "n_clusters": ov_cm["n_clusters"]}
    category_meta.append(
        {"dataset": "abp_block_trajectory", "level": "overall", "category_id": "trajectory_overall", "theme": "trajectory", "display_name": "Overall ABP Progress & Momentum", "members": [t[0] for t in traj_cats], **ov_cm}
    )

    # Multi-dimensional Trajectory Archetype
    def _label_traj_archetypes(centroids: dict[int, dict[str, float]]) -> dict[int, str]:
        out_l = {1: "ACCELERATING_LEADER", 4: "HIGH_PRIORITY_STAGNANT"}
        # Compare 2 vs 3: higher level vs higher momentum
        c2, c3 = centroids[2], centroids[3]
        if c2["cs_momentum_cat_value"] >= c3["cs_momentum_cat_value"]:
            out_l[2] = "RAPID_CATCHUP_IMPROVER"
            out_l[3] = "STEADY_MID_PERFORMER"
        else:
            out_l[2] = "STEADY_HIGH_PERFORMER"
            out_l[3] = "EMERGING_IMPROVER"
        return out_l

    arch_ids, arch_labels, arch_meta = fit_archetype_clusters(
        df, traj_cat_cols, n_clusters=4, label_fn=_label_traj_archetypes
    )
    df["trajectory_archetype_id"] = np.where(arch_ids > 0, arch_ids, np.nan)
    df["trajectory_archetype_label"] = arch_labels

    # Build long quarterly panel table for programmatic time-series slicing
    panel_pieces = []
    for _sheet, q_tag, year_f in QUARTER_SHEETS:
        qf = q_frames[q_tag].copy()
        qf["quarter"] = q_tag
        qf["year_decimal"] = year_f
        panel_pieces.append(qf)
    panel_df = pd.concat(panel_pieces, ignore_index=True)

    db_path = out_dir / "abp_block_trajectory.sqlite"
    with tempfile.TemporaryDirectory(prefix="abp_tr_") as tmpdir:
        tmp_db = Path(tmpdir) / db_path.name
        with sqlite3.connect(tmp_db) as conn:
            df.to_sql("block_wide", conn, if_exists="replace", index=False)
            panel_df.to_sql("quarterly_kpi_panel", conn, if_exists="replace", index=False)
            conn.execute("CREATE TABLE cluster_metadata (key TEXT PRIMARY KEY, value_json TEXT NOT NULL)")
            conn.execute("INSERT INTO cluster_metadata VALUES (?, ?)", ("cutpoints", json.dumps(category_cutpoints)))
            conn.execute("INSERT INTO cluster_metadata VALUES (?, ?)", ("archetypes", json.dumps(arch_meta)))
            conn.execute(
                "INSERT INTO cluster_metadata VALUES (?, ?)",
                ("build_info", json.dumps({"built_at_utc": utc_now(), "quarters_count": len(QUARTER_SHEETS), "block_count": len(df), "panel_rows": len(panel_df)})),
            )
            conn.execute("CREATE UNIQUE INDEX idx_tr_blk ON block_wide (block_lgd_code)")
            conn.execute("CREATE INDEX idx_panel_blk_q ON quarterly_kpi_panel (block_lgd_code, quarter)")
            conn.execute("PRAGMA optimize")
            conn.commit()
        if db_path.exists():
            db_path.unlink()
        shutil.move(str(tmp_db), str(db_path))

    print(f"[trajectory] Built {db_path.name}: {len(df)} blocks x {len(df.columns)} cols, {len(panel_df):,} panel rows | archetypes={arch_meta['label_distribution']}")
    return db_path, df, feature_meta, category_meta, arch_meta


# ---------------------------------------------------------------------------
# Dataset 3: abp_district_profile.sqlite (ALL 765 Pan-India Districts!)
# ---------------------------------------------------------------------------


def build_district_profile_db(
    raw_dir: Path,
    out_dir: Path,
    scorecard_df: pd.DataFrame,
    trajectory_df: pd.DataFrame,
) -> tuple[Path, pd.DataFrame, list[dict[str, Any]], list[dict[str, Any]], dict[str, Any]]:
    bsd = json.loads((raw_dir / "api/block_scorecard_data.json").read_text())
    asp_dists = json.loads((raw_dir / "api/aspirational_districts.json").read_text())
    ad_alias = {
        "ysrkadapa": "ysr",
        "purnea": "purnia",
        "mohlamanpurambagarhchowki": "mohlamanpurambagarhchouki",
        "dahod": "dohad",
        "mewat": "nuh",
        "pashchimisinghbhum": "westsinghbhum",
        "purbisinghbhum": "eastsinghbhum",
        "sahibganj": "sahebganj",
        "khandwaeastnimar": "eastnimar",
        "nabarangapur": "nabarangpur",
        "jayshankarbhupalpally": "jayashankarbhupalapally",
        "udhamsinghnagar": "udamsinghnagar",
    }
    asp_dist_keys = set()
    for r in asp_dists:
        sk = compact_norm(r["state"])
        dk = compact_norm(r["district"])
        asp_dist_keys.add((sk, dk))
        if dk in ad_alias:
            asp_dist_keys.add((sk, ad_alias[dk]))
        # Also handle parentheticals like "Khandwa (East Nimar)" -> "khandwa"
        base_d = compact_norm(re.sub(r"\(.*?\)", "", str(r["district"])))
        if base_d:
            asp_dist_keys.add((sk, base_d))

    raw_dp = pd.DataFrame(bsd["district_profile_data_district"])
    df = pd.DataFrame()
    df["state_name_abp"] = raw_dp["state"].astype(str).str.strip()
    df["state_lgd_code"] = pd.to_numeric(raw_dp["state_lgd_code"], errors="coerce").astype("Int64")
    df["district_name_abp"] = raw_dp["district"].astype(str).str.strip()
    df["district_lgd_code"] = pd.to_numeric(raw_dp["district_lgd_code"], errors="coerce").astype("Int64")

    for canon, aid, _cat, _inv, _log, _unit, _desc in DISTRICT_KPI_DEFS:
        df[canon] = parse_number(raw_dp[f"indicator_{aid}"])

    df = df.dropna(subset=["district_lgd_code"]).drop_duplicates(subset=["district_lgd_code"]).reset_index(drop=True)
    df["district_lgd_code"] = df["district_lgd_code"].astype(int)

    # Aspirational District flag (112 ADs) + embedded ABP block counts & averages per district
    df["is_aspirational_district"] = [
        1 if (compact_norm(s), compact_norm(d)) in asp_dist_keys else 0
        for s, d in zip(df["state_name_abp"], df["district_name_abp"])
    ]
    blk_agg = (
        scorecard_df.merge(
            trajectory_df[["block_lgd_code", "cs_latest", "cs_total_gain"]],
            on="block_lgd_code",
            how="left",
        )
        .groupby("district_lgd_code", as_index=False)
        .agg(
            abp_block_count=("block_lgd_code", "count"),
            abp_pvtg_block_count=("abp_is_pvtg", "sum"),
            abp_mean_overall_index=("abp_overall_cat_value", "mean"),
            abp_mean_composite_score=("cs_latest", "mean"),
            abp_mean_composite_gain=("cs_total_gain", "mean"),
        )
    )
    df = df.merge(blk_agg, on="district_lgd_code", how="left")
    df["abp_block_count"] = df["abp_block_count"].fillna(0).astype(int)
    df["abp_pvtg_block_count"] = df["abp_pvtg_block_count"].fillna(0).astype(int)
    for c in ("abp_mean_overall_index", "abp_mean_composite_score", "abp_mean_composite_gain"):
        df[c] = df[c].round(3)

    # State benchmarks from district_profile_data_state
    st_dp = pd.DataFrame(bsd["district_profile_data_state"])
    st_map: dict[int, dict[str, float]] = {}
    for _, sr in st_dp.iterrows():
        sc = pd.to_numeric(pd.Series([sr.get("state_lgd_code")]), errors="coerce").iloc[0]
        if pd.isna(sc):
            continue
        st_map[int(sc)] = {
            canon: float(parse_number(pd.Series([sr.get(f"indicator_{aid}")])).iloc[0])
            for canon, aid, *_ in DISTRICT_KPI_DEFS
        }
    for gap_col, metric, inv in (
        ("stunting_vs_state_pp", "nfhs5_stunting_under5_pct", True),
        ("anaemia_vs_state_pp", "nfhs5_women_anaemia_15_19_pct", True),
        ("tap_water_vs_state_pp", "jjm_tap_water_hh_pct", False),
        ("sec_dropout_girls_vs_state_pp", "udise_dropout_secondary_girls_pct", True),
    ):
        gaps = []
        for val, st_c in zip(df[metric], df["state_lgd_code"]):
            if pd.isna(val) or pd.isna(st_c) or int(st_c) not in st_map:
                gaps.append(np.nan)
                continue
            sv = st_map[int(st_c)].get(metric, np.nan)
            if pd.isna(sv):
                gaps.append(np.nan)
            else:
                # Positive gap = district outperforms its state benchmark!
                gaps.append(round((sv - val) if inv else (val - sv), 2))
        df[gap_col] = gaps

    # --- Stage 1: Antyodaya-style 1D MiniBatchKMeans on 20 district features ---
    feature_meta: list[dict[str, Any]] = []
    feat_class_scores: dict[str, np.ndarray] = {}
    for canon, _aid, cat, invert, log_scale, _unit, _desc in DISTRICT_KPI_DEFS:
        norm = normalize_feature_values(df[canon], invert=invert, log_scale=log_scale)
        li, fm = fit_1d_minibatch_kmeans(norm, requested_k=3)
        feat_class_scores[canon] = int_labels_to_score(li)
        df[f"{canon}_feat_value"] = np.round(norm, 4)
        feature_meta.append(
            {
                "dataset": "abp_district_profile",
                "feature_id": canon,
                "theme": cat,
                "category": cat,
                "inverted": invert,
                "log_scaled": log_scale,
                **fm,
            }
        )

    # --- Stage 2: 6 District Category Indices & Clusters ---
    category_meta: list[dict[str, Any]] = []
    category_cutpoints: dict[str, dict[str, Any]] = {}
    cat_val_cols = []
    for cat_id, disp, members in DISTRICT_CATEGORIES:
        stack = np.vstack([feat_class_scores[m] for m in members])
        with np.errstate(invalid="ignore"):
            cvals = np.nanmean(stack, axis=0)
        li, cm = fit_1d_minibatch_kmeans(cvals, requested_k=3)
        df[f"{cat_id}_cat_value"] = np.round(cvals, 4)
        df[f"{cat_id}_cat_cluster"] = int_labels_to_str(li)
        cat_val_cols.append(f"{cat_id}_cat_value")
        category_cutpoints[cat_id] = {"cutpoints": cm["cutpoints"], "n_clusters": cm["n_clusters"]}
        category_meta.append(
            {"dataset": "abp_district_profile", "level": "category", "category_id": cat_id, "theme": cat_id, "display_name": disp, "members": list(members), **cm}
        )

    with np.errstate(invalid="ignore"):
        ov_vals = np.nanmean(df[cat_val_cols].to_numpy(dtype=np.float64), axis=1)
    ov_li, ov_cm = fit_1d_minibatch_kmeans(ov_vals, requested_k=3)
    df["district_overall_cat_value"] = np.round(ov_vals, 4)
    df["district_overall_cat_cluster"] = int_labels_to_str(ov_li)
    category_cutpoints["district_overall"] = {"cutpoints": ov_cm["cutpoints"], "n_clusters": ov_cm["n_clusters"]}
    category_meta.append(
        {"dataset": "abp_district_profile", "level": "overall", "category_id": "district_overall", "theme": "overall", "display_name": "Overall Pan-India District Development", "members": [c[0] for c in DISTRICT_CATEGORIES], **ov_cm}
    )

    # Multi-dimensional District Archetype (4 clusters across 6 categories)
    def _label_dist_archetypes(centroids: dict[int, dict[str, float]]) -> dict[int, str]:
        out_l = {1: "ADVANCED_BALANCED_DISTRICT", 4: "HIGH_PRIORITY_MULTI_DEFICIT_DISTRICT"}
        c2, c3 = centroids[2], centroids[3]
        h2 = 0.5 * (c2["maternal_child_nutrition_cat_value"] + c2["school_retention_equity_cat_value"])
        h3 = 0.5 * (c3["maternal_child_nutrition_cat_value"] + c3["school_retention_equity_cat_value"])
        if h2 >= h3:
            out_l[2] = "HUMAN_DEV_STRONG_AGRI_GAP_DISTRICT"
            out_l[3] = "HEALTH_INFRA_MODERATE_NUTRITION_GAP_DISTRICT"
        else:
            out_l[2] = "INFRA_WASH_STRONG_HUMAN_DEV_GAP_DISTRICT"
            out_l[3] = "EMERGING_BALANCED_TRANSITION_DISTRICT"
        return out_l

    arch_ids, arch_labels, arch_meta = fit_archetype_clusters(
        df, cat_val_cols, n_clusters=4, label_fn=_label_dist_archetypes
    )
    df["district_archetype_id"] = np.where(arch_ids > 0, arch_ids, np.nan)
    df["district_archetype_label"] = arch_labels

    db_path = out_dir / "abp_district_profile.sqlite"
    with tempfile.TemporaryDirectory(prefix="abp_dp_") as tmpdir:
        tmp_db = Path(tmpdir) / db_path.name
        with sqlite3.connect(tmp_db) as conn:
            df.to_sql("district_wide", conn, if_exists="replace", index=False)
            st_dp.to_sql("state_benchmarks", conn, if_exists="replace", index=False)
            conn.execute("CREATE TABLE cluster_metadata (key TEXT PRIMARY KEY, value_json TEXT NOT NULL)")
            conn.execute("INSERT INTO cluster_metadata VALUES (?, ?)", ("cutpoints", json.dumps(category_cutpoints)))
            conn.execute("INSERT INTO cluster_metadata VALUES (?, ?)", ("archetypes", json.dumps(arch_meta)))
            conn.execute(
                "INSERT INTO cluster_metadata VALUES (?, ?)",
                ("build_info", json.dumps({"built_at_utc": utc_now(), "district_count": len(df), "aspirational_district_count": int(df["is_aspirational_district"].sum())})),
            )
            conn.execute("CREATE UNIQUE INDEX idx_dp_dist ON district_wide (district_lgd_code)")
            conn.execute("CREATE INDEX idx_dp_state ON district_wide (state_lgd_code)")
            conn.execute("PRAGMA optimize")
            conn.commit()
        if db_path.exists():
            db_path.unlink()
        shutil.move(str(tmp_db), str(db_path))

    print(f"[district]  Built {db_path.name}: {len(df)} districts x {len(df.columns)} cols (ADs={int(df['is_aspirational_district'].sum())}) | archetypes={arch_meta['label_distribution']}")
    return db_path, df, feature_meta, category_meta, arch_meta


# ---------------------------------------------------------------------------
# QA Tables & Antyodaya-Style Markdown Cluster Analysis Report
# ---------------------------------------------------------------------------


def write_qa_and_report(
    report_dir: Path,
    *,
    xwalk_audit: dict[str, Any],
    sc_df: pd.DataFrame,
    tr_df: pd.DataFrame,
    dp_df: pd.DataFrame,
    all_feature_meta: list[dict[str, Any]],
    all_category_meta: list[dict[str, Any]],
    archetype_summaries: dict[str, dict[str, Any]],
) -> Path:
    report_dir.mkdir(parents=True, exist_ok=True)
    sc_df.to_csv(report_dir / "abp_block_scorecard_clusters.csv", index=False)
    tr_df.to_csv(report_dir / "abp_block_trajectory_clusters.csv", index=False)
    dp_df.to_csv(report_dir / "abp_district_profile_clusters.csv", index=False)

    def _flatten_meta(rows: list[dict[str, Any]]) -> pd.DataFrame:
        flat = []
        for r in rows:
            item = {k: v for k, v in r.items() if k not in ("label_distribution", "members", "cutpoints", "centroids")}
            dist = r.get("label_distribution") or {}
            item["low_count"] = dist.get("LOW", 0)
            item["medium_count"] = dist.get("MEDIUM", 0)
            item["high_count"] = dist.get("HIGH", 0)
            item["cutpoints"] = json.dumps(r.get("cutpoints", []))
            item["centroids"] = json.dumps(r.get("centroids", []))
            if "members" in r:
                item["members"] = json.dumps(r["members"])
            flat.append(item)
        return pd.DataFrame(flat)

    _flatten_meta(all_feature_meta).to_csv(report_dir / "abp_feature_quality_metrics.csv", index=False)
    _flatten_meta(all_category_meta).to_csv(report_dir / "abp_category_quality_metrics.csv", index=False)

    lines = [
        "# Aspirational Blocks Programme (ABP) Cluster Analysis & Crosswalk Report",
        "",
        f"Generated at: `{utc_now()}`",
        "",
        "## 1. Source Coverage & Crosswalk Verification",
        "",
        f"- **Total Aspirational Blocks**: `{xwalk_audit['total_abp_blocks']}` across 31 States/UTs (all 513 blocks including 29 West Bengal blocks via `ABP_KPI-Data.xlsx` March/June 2026).",
        f"- **CoRE Stack Admin Village Crosswalk**: `{xwalk_audit['blocks_matched_in_cs_admin']}` / `{xwalk_audit['total_abp_blocks']}` blocks mapped to `{xwalk_audit['matched_admin_fids']:,}` exact village polygons (`100%` of the 496 ABP blocks inside CoRE Stack's 26 states; the remaining 17 lie in 6 states/UTs not in `cs_admin_standard.gpkg`).",
        f"- **Block Match Tiers**: `{json.dumps(xwalk_audit['block_match_tiers'])}`",
        f"- **Pan-India District Profile Coverage**: `{len(dp_df)}` total districts (`{xwalk_audit['districts_matched']}` / `{xwalk_audit['total_cs_districts']}` = `{xwalk_audit['district_match_rate_pct']}%` of CoRE Stack districts matched).",
        f"- **District Match Tiers**: `{json.dumps(xwalk_audit['district_match_tiers'])}`",
        "",
        "## 2. Methodological Safeguards (Antyodaya-Style MiniBatchKMeans)",
        "",
        "1. **Sparse Block Integrity**: Exact LGD `block_lgd_code -> village_id` linkage isolates each Aspirational Block's villages even inside multi-block revenue tehsils. Non-aspirational blocks are explicitly flagged `NOT_ASPIRATIONAL_BLOCK` and never contaminated.",
        "2. **Fiscal-Year Reset Guard**: Cumulative annual indicators (Hypertension & Diabetes screening) reset every April 1 (Q1 June drops ~46 pp vs Q4 March). Therefore `March 2026` (end of FY 2025-26) is used as the canonical scorecard snapshot and Baseline→March 2026 for full-FY gains, while `June 2026` is compared YoY against `June 2025`.",
        "3. **Saturation-Aware Clustering**: Ceiling-saturated KPIs (`institutional_delivery_pct`, `awc_drinking_water_pct`, `odf_plus_villages_pct`, `shg_revolving_fund_pct`, `fpo_formed_pct`) use 2-class `LOW/HIGH` clusters (matching Mission Antyodaya rules); constant `pm_kisan_aepb_pct` (512/513 at 100%) is preserved raw but excluded from distorting the `agri_livestock_services` cluster mean.",
        "4. **Density & Polarity Corrections**: Raw block counts (`shg_hh_added`, `banking_touchpoints`) are density-normalized per village / per GP and log1p-scaled. NITI Aayog's district JSON polarity errors (UDISE+ dropout rates marked Positive; CGWB recharge volume marked Negative/%) are corrected.",
        "",
        "## 3. Category Cluster Distributions & Quality Metrics",
        "",
        "| Dataset | Category | k | Entropy (bits) | Silhouette | LOW | MEDIUM | HIGH |",
        "| :--- | :--- | :---: | :---: | :---: | ---: | ---: | ---: |",
    ]
    for row in all_category_meta:
        d = row["label_distribution"]
        lines.append(
            f"| `{row['dataset']}` | `{row['category_id']}` | {row['n_clusters']} | "
            f"{row['shannon_entropy_bits']:.2f} | {row['silhouette']:.2f} | "
            f"{d.get('LOW', 0)} | {d.get('MEDIUM', 0)} | {d.get('HIGH', 0)} |"
        )

    lines.extend(["", "## 4. Multi-Dimensional Archetype Clusters (MiniBatchKMeans)", ""])
    for ds_name, ameta in archetype_summaries.items():
        lines.append(f"### `{ds_name}` (Silhouette = `{ameta['silhouette']}`, Entropy = `{ameta['shannon_entropy_bits']}` bits)")
        lines.append("")
        for label, count in ameta["label_distribution"].items():
            cents = ", ".join(f"`{k.replace('_cat_value','')}`={v:.2f}" for k, v in ameta["centroids"][label].items())
            lines.append(f"- **{label}** (`{count}`): {cents}")
        lines.append("")

    report_path = report_dir / "abp_cluster_analysis_report.md"
    report_path.write_text("\n".join(lines), encoding="utf-8")
    print(f"[report]    Wrote QA tables & report -> {report_path}")
    return report_path


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build CoRE Stack ABP SQLite base resources and cluster analyses.")
    parser.add_argument("--raw-dir", type=Path, default=resolve_data_path("data/abp/raw"))
    parser.add_argument("--out-dir", type=Path, default=resolve_data_path("data/base_resources/abp"))
    parser.add_argument("--report-dir", type=Path, default=resolve_data_path("data/abp/output"))
    parser.add_argument("--skip-lgd-excel", action="store_true", help="Skip scanning the 35 MB LGD Excel (uses Antyodaya + name + spatial).")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    t0 = time.perf_counter()
    _, xwalk_audit = build_abp_crosswalk(args.raw_dir, args.out_dir, skip_lgd_excel=args.skip_lgd_excel)

    wb = openpyxl.load_workbook(args.raw_dir / "workbooks/ABP_KPI-Data.xlsx", read_only=True, data_only=True)
    try:
        _, sc_df, sc_fmeta, sc_cmeta, sc_arch = build_block_scorecard_db(args.raw_dir, args.out_dir, wb)
        _, tr_df, tr_fmeta, tr_cmeta, tr_arch = build_block_trajectory_db(args.raw_dir, args.out_dir, wb)
    finally:
        wb.close()

    _, dp_df, dp_fmeta, dp_cmeta, dp_arch = build_district_profile_db(args.raw_dir, args.out_dir, sc_df, tr_df)

    write_qa_and_report(
        args.report_dir,
        xwalk_audit=xwalk_audit,
        sc_df=sc_df,
        tr_df=tr_df,
        dp_df=dp_df,
        all_feature_meta=[*sc_fmeta, *tr_fmeta, *dp_fmeta],
        all_category_meta=[*sc_cmeta, *tr_cmeta, *dp_cmeta],
        archetype_summaries={
            "abp_block_scorecard": sc_arch,
            "abp_block_trajectory": tr_arch,
            "abp_district_profile": dp_arch,
        },
    )
    print(f"\n[done] All ABP base resources built cleanly in {time.perf_counter() - t0:.1f}s -> {args.out_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
