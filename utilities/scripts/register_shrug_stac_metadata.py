#!/usr/bin/env python3
"""Register full SHRUG v2.2 vector column descriptions, aliases, and STAC CSVs.

This script builds complete metadata for all 566 full-detail columns across the
six multilevel SHRUG v2.2 pipelines and writes:
1. ``data/units/stac_vector_column_descriptions.csv`` (idempotent upsert +
   deterministic unit verification through ``populate_stac_vector_units.py``).
2. ``data/STAC_specs/input/metadata/layer_mapping.csv`` (full 12-column
   ``layers_metadata`` schema, preserving every existing upstream row).
3. ``data/STAC_specs/input/metadata/layer_descriptions.csv`` (2-column schema,
   preserving every existing upstream row).
4. ``data/STAC_specs/input/metadata/vector_column_descriptions.csv`` (9-column
   ``layers_metadata`` schema, preserving every existing upstream row).
5. ``data/STAC_specs/input/metadata/stac_vector_columns_population.csv`` (plus
   ``.tsv`` and copies under ``outputs/``) using the exact 8-column STAC
   population table schema:
   ``ee_layer_name, db_dataset_name, column_name, column_name_normalized,
   column_data_type, column_alias, column_name_description, units``.
"""

from __future__ import annotations

import argparse
import csv
import io
import re
import sqlite3
import subprocess
import sys
from pathlib import Path
from typing import Any, Callable

import pandas as pd

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from computing.misc.economic_census.indicators import (
    derive_ec13_indicators,
    ec13_column_metadata,
)
from computing.misc.pm25.indicators import (
    derive_pm25_indicators,
    pm25_column_metadata,
)
from computing.misc.rwi.indicators import (
    derive_rwi_indicators,
    rwi_column_metadata,
)
from computing.misc.secc_consumption.indicators import (
    derive_secc_indicators,
    secc_column_metadata,
)
from computing.misc.vcf_forest.indicators import (
    derive_vcf_indicators,
    vcf_column_metadata,
)
from computing.misc.viirs_nightlights.indicators import (
    derive_viirs_indicators,
    viirs_column_metadata,
)
from utilities.pipelines.data_paths import resolve_shrug_resource
from utilities.pipelines.tabular_runner import SHARED_COLUMN_METADATA

POPULATION_FIELDNAMES = [
    "ee_layer_name",
    "db_dataset_name",
    "column_name",
    "column_name_normalized",
    "column_data_type",
    "column_alias",
    "column_name_description",
    "units",
]

SHRUG_LAYER_SPECS: list[dict[str, Any]] = [
    {
        "layer_name": "shrug_pm25_vector",
        "ee_layer_name": "shrug_pm25_vector",
        "display_name": "SHRUG PM2.5 Air Pollution",
        "db_dataset_name": "SHRUG PM2.5 Air Pollution",
        "workspace": "pm25",
        "start_year": "1998",
        "end_year": "2020",
        "geoserver_layer_name": "pm25_{district}_{block}",
        "theme": "air quality, pollution, socio-environmental",
        "sqlite_name": "shrug_pm25.sqlite",
        "status_col": "pm25_status",
        "derive_fn": derive_pm25_indicators,
        "meta_fn": pm25_column_metadata,
        "layer_description": (
            "Multilevel annual ground-level PM2.5 air-pollution concentration (1998-2020, "
            "ug/m3) derived from WUSTL ACAG V5.GL.02 via Development Data Lab SHRUG v2.2 "
            "(Pakora). Includes annual mean/min/max time series, 5-year baseline and recent "
            "averages, OLS trend, NAAQS (>40 ug/m3) and WHO (>5 ug/m3) exceedance counts, "
            "and risk tier, served across village, GP, microwatershed, tehsil, district, "
            "and state levels."
        ),
    },
    {
        "layer_name": "shrug_rwi_vector",
        "ee_layer_name": "shrug_rwi_vector",
        "display_name": "SHRUG Relative Wealth Index and Population 2021",
        "db_dataset_name": "SHRUG Relative Wealth Index and Population 2021",
        "workspace": "rwi",
        "start_year": "2021",
        "end_year": "2021",
        "geoserver_layer_name": "rwi_{district}_{block}",
        "theme": "socio-economic, wealth, demographics",
        "sqlite_name": "shrug_rwi_pop.sqlite",
        "status_col": "rwi_status",
        "derive_fn": derive_rwi_indicators,
        "meta_fn": rwi_column_metadata,
        "layer_description": (
            "Multilevel 2021 Relative Wealth Index (2.4 km z-score) and High Resolution "
            "Settlement Layer (HRSL 30 m) population and density derived via Development "
            "Data Lab SHRUG v2.2 (Pakora). Uses Census 2011 allocation shares to prevent "
            "population double-counting across multi-village SHRIDs and supports village, "
            "GP, microwatershed, tehsil, district, and state aggregation."
        ),
    },
    {
        "layer_name": "shrug_viirs_nightlights_vector",
        "ee_layer_name": "shrug_viirs_nightlights_vector",
        "display_name": "SHRUG VIIRS Night Lights",
        "db_dataset_name": "SHRUG VIIRS Night Lights",
        "workspace": "viirs_nightlights",
        "start_year": "2012",
        "end_year": "2023",
        "geoserver_layer_name": "viirs_{district}_{block}",
        "theme": "socio-economic, nightlights, infrastructure",
        "sqlite_name": "shrug_viirs_annual.sqlite",
        "status_col": "viirs_status",
        "derive_fn": derive_viirs_indicators,
        "meta_fn": viirs_column_metadata,
        "layer_description": (
            "Multilevel annual VIIRS night-time lights radiance (2012-2023, nW/cm2/sr) "
            "derived from Earth Observation Group VNL composites via Development Data Lab "
            "SHRUG v2.2 (Pakora). Provides median-masked and average-masked annual radiance "
            "series, 3-year change, OLS trend, peak radiance year, lit indicator, and "
            "economic activity tier across administrative and microwatershed units."
        ),
    },
    {
        "layer_name": "shrug_vcf_forest_vector",
        "ee_layer_name": "shrug_vcf_forest_vector",
        "display_name": "SHRUG VCF Tree Cover",
        "db_dataset_name": "SHRUG VCF Tree Cover",
        "workspace": "vcf_forest",
        "start_year": "2001",
        "end_year": "2020",
        "geoserver_layer_name": "vcf_{district}_{block}",
        "theme": "forestry, tree cover, land use",
        "sqlite_name": "shrug_vcf.sqlite",
        "status_col": "vcf_status",
        "derive_fn": derive_vcf_indicators,
        "meta_fn": vcf_column_metadata,
        "layer_description": (
            "Multilevel annual MODIS Vegetation Continuous Fields (MOD44B, 250 m) tree "
            "canopy cover (2001-2020, percent) derived via Development Data Lab SHRUG v2.2 "
            "(Pakora). Provides 20-year annual mean/min/max canopy cover, 5-year baseline, "
            "mid-period, and recent windows, net percentage-point change, OLS trend, "
            "interannual SD, canopy class, and gain/loss trajectory class."
        ),
    },
    {
        "layer_name": "shrug_secc_consumption_vector",
        "ee_layer_name": "shrug_secc_consumption_vector",
        "display_name": "SHRUG SECC Consumption and Poverty",
        "db_dataset_name": "SHRUG SECC Consumption and Poverty",
        "workspace": "secc_consumption",
        "start_year": "2012",
        "end_year": "2012",
        "geoserver_layer_name": "secc_cons_{district}_{block}",
        "theme": "socio-economic, consumption, poverty",
        "sqlite_name": "shrug_secc_cons.sqlite",
        "status_col": "secc_cons_status",
        "derive_fn": derive_secc_indicators,
        "meta_fn": secc_column_metadata,
        "layer_description": (
            "Multilevel 2012 Socio-Economic and Caste Census (SECC) small-area rural and "
            "urban consumption (INR/year) and poverty rates (31 INR/day and Tendulkar "
            "33 INR/day thresholds) derived via Development Data Lab SHRUG v2.2 (Pakora). "
            "Upstream SECC 2012 omits Kerala (handled explicitly with no_data status)."
        ),
    },
    {
        "layer_name": "shrug_economic_census_vector",
        "ee_layer_name": "shrug_economic_census_vector",
        "display_name": "SHRUG Economic Census 2013",
        "db_dataset_name": "SHRUG Economic Census 2013",
        "workspace": "economic_census",
        "start_year": "2013",
        "end_year": "2013",
        "geoserver_layer_name": "ec13_{district}_{block}",
        "theme": "socio-economic, enterprises, employment",
        "sqlite_name": "shrug_ec13.sqlite",
        "status_col": "ec13_status",
        "derive_fn": derive_ec13_indicators,
        "meta_fn": ec13_column_metadata,
        "layer_description": (
            "Multilevel Sixth Economic Census (2013) non-farm enterprise counts and "
            "employment derived via Development Data Lab SHRUG v2.2 (Pakora). Includes "
            "total firms and workers, female employment and ownership shares, hired and "
            "private-sector shares, firm-size and social-group breakdowns, manufacturing "
            "and services employment, and 90 SHRIC industry group breakdowns."
        ),
    },
]

EXPLICIT_COLUMN_ALIASES: dict[str, str] = {
    # Shared multilevel & location-code columns
    "index": "Admin Boundary Row Index",
    "state_id": "Census 2011 State Code",
    "district_id": "Census 2011 District Code",
    "tehsil_id": "Census 2011 Tehsil / Block Code",
    "village_id": "Census 2011 Village Code",
    "state_name": "State Name",
    "district_name": "District Name",
    "tehsil_name": "Tehsil / Block Name",
    "village_name": "Village Name",
    "unit_id": "Output Geographic Unit ID",
    "gp_id": "LGD Gram Panchayat Code",
    "gp_name": "Gram Panchayat Name",
    "mws_id": "Microwatershed ID",
    "area_km2": "Polygon Area (km2)",
    "primary_shrid2": "Primary SHRUG Location ID (SHRID2)",
    "shrug_match_method": "SHRUG Crosswalk Match Method",
    "shrug_match_confidence": "SHRUG Crosswalk Confidence",
    "shrug_matched_villages": "Matched Admin Villages Count",
    "shrug_total_villages": "Total Admin Villages Count",
    "olc_code": "Open Location Code (Plus Code)",
    "digipin_code": "India Post DIGIPIN",
    "digipin_display": "India Post DIGIPIN (Formatted)",
    # Status columns
    "pm25_status": "PM2.5 Data Availability Status",
    "rwi_status": "RWI Data Availability Status",
    "viirs_status": "VIIRS Night Lights Availability Status",
    "vcf_status": "VCF Tree Cover Availability Status",
    "secc_cons_status": "SECC Consumption Availability Status",
    "ec13_status": "Economic Census Availability Status",
    # PM2.5
    "pm25_num_cells": "PM2.5 Raster Pixel Count",
    "pm25_latest_mean": "Latest Annual Mean PM2.5 (2020)",
    "pm25_recent_5yr_mean": "Recent 5-Year Mean PM2.5 (2016-2020)",
    "pm25_baseline_5yr_mean": "Baseline 5-Year Mean PM2.5 (1998-2002)",
    "pm25_change_abs": "PM2.5 Absolute Change (Recent vs Baseline)",
    "pm25_change_pct": "PM2.5 Percentage Change (Recent vs Baseline)",
    "pm25_trend_per_year": "Annual PM2.5 Linear Trend (1998-2020)",
    "pm25_peak_mean": "Peak Annual Mean PM2.5 (1998-2020)",
    "pm25_peak_year": "Year of Peak Annual PM2.5",
    "pm25_years_above_naaqs_40": "Years Exceeding India NAAQS (>40 ug/m3)",
    "pm25_years_above_who_5": "Years Exceeding WHO Guideline (>5 ug/m3)",
    "pm25_overall_max": "Overall Maximum PM2.5 (1998-2020)",
    "pm25_risk_tier": "PM2.5 Air Quality Risk Tier",
    # RWI & 2021 HRSL Population
    "rwi_mean": "Mean Relative Wealth Index (2021)",
    "rwi_min": "Minimum Relative Wealth Index (2021)",
    "rwi_max": "Maximum Relative Wealth Index (2021)",
    "rwi_spread": "Relative Wealth Index Spread (Max - Min)",
    "rwi_wealth_tier": "Relative Wealth Tier",
    "pop_2021_sum": "Total HRSL Population (2021)",
    "pop_2021_density_km2": "HRSL Population Density (2021)",
    "rwi_mean_error": "Mean RWI Standard Error",
    "rwi_min_error": "Minimum RWI Standard Error",
    "rwi_max_error": "Maximum RWI Standard Error",
    "rwi_num_cells": "RWI Grid Cell Count",
    "rwi_error_num_cells": "RWI Error Grid Cell Count",
    "pop_2021_num_cells": "HRSL Population Grid Cell Count",
    # VIIRS Night Lights
    "viirs_num_cells": "VIIRS Raster Pixel Count",
    "viirs_latest_radiance": "Latest Annual Median Nighttime Radiance (2023)",
    "viirs_latest_sum_allocated": "Latest Allocated Radiance Sum (2023)",
    "viirs_baseline_3yr_mean": "Baseline 3-Year Mean Radiance (2012-2014)",
    "viirs_recent_3yr_mean": "Recent 3-Year Mean Radiance (2021-2023)",
    "viirs_change_abs": "VIIRS Radiance Absolute Change",
    "viirs_change_pct": "VIIRS Radiance Percentage Change",
    "viirs_trend_per_year": "Annual VIIRS Radiance Linear Trend",
    "viirs_peak_radiance": "Peak Annual Median Radiance (2012-2023)",
    "viirs_peak_year": "Year of Peak VIIRS Radiance",
    "viirs_is_lit": "Lit Settlement Indicator (Radiance >= 0.5)",
    "viirs_activity_tier": "Night-Time Light Activity Tier",
    # MODIS VCF Tree Canopy Cover
    "vcf_num_cells": "MODIS VCF Raster Pixel Count",
    "vcf_latest_mean": "Latest Annual Mean Tree Canopy Cover (2020)",
    "vcf_baseline_5yr_mean": "Baseline 5-Year Mean Tree Cover (2001-2005)",
    "vcf_mid_5yr_mean": "Mid-Period 5-Year Mean Tree Cover (2009-2013)",
    "vcf_recent_5yr_mean": "Recent 5-Year Mean Tree Cover (2016-2020)",
    "vcf_net_change_pp": "Net Tree Canopy Change (Percentage Points)",
    "vcf_trend_pp_per_year": "Annual Tree Canopy Linear Trend (pp/yr)",
    "vcf_peak_mean": "Peak Annual Mean Tree Canopy Cover",
    "vcf_trough_mean": "Lowest Annual Mean Tree Canopy Cover",
    "vcf_interannual_sd": "Interannual Tree Canopy Cover SD",
    "vcf_canopy_class": "Tree Canopy Cover Class",
    "vcf_trajectory_class": "Tree Canopy Change Trajectory Class",
    # SECC 2012 Consumption & Poverty
    "secc_cons_pc_combined": "Combined Per-Capita Consumption (2012)",
    "secc_pov_rate_combined_pct": "Combined Poverty Rate at 31 INR/Day (2012)",
    "secc_pov_rate_tend_combined_pct": "Combined Tendulkar Poverty Rate (2012)",
    "secc_poverty_tier": "SECC Poverty Tier",
    "secc_cons_pc_rural": "Rural Per-Capita Consumption (2012)",
    "secc_cons_rural": "Rural Total Consumption (2012)",
    "secc_pov_rate_rural": "Rural Poverty Rate at 31 INR/Day (2012)",
    "secc_pov_rate_tend_rural": "Rural Tendulkar Poverty Rate (2012)",
    "secc_cons_pc_urban": "Urban Per-Capita Consumption (2012)",
    "secc_cons_urban": "Urban Total Consumption (2012)",
    "secc_pov_rate_urban": "Urban Poverty Rate at 31 INR/Day (2012)",
    "secc_pov_rate_tend_urban": "Urban Tendulkar Poverty Rate (2012)",
    "shrid_pc11_pca_tot_p": "Census 2011 Total Population (Weight Base)",
    # Economic Census 2013
    "ec13_emp_all": "Total Non-Farm Employment (2013)",
    "ec13_count_all": "Total Non-Farm Enterprises (2013)",
    "ec13_female_emp_share_pct": "Female Share of Non-Farm Employment (%)",
    "ec13_female_owner_share_pct": "Female-Owned Share of Enterprises (%)",
    "ec13_hired_emp_share_pct": "Hired Worker Share of Employment (%)",
    "ec13_private_emp_share_pct": "Private-Sector Share of Employment (%)",
    "ec13_mean_firm_size": "Mean Workers per Enterprise (2013)",
    "ec13_enterprise_tier": "Non-Farm Enterprise Activity Tier",
    "ec13_emp_f": "Female Non-Farm Workers (2013)",
    "ec13_emp_m": "Male Non-Farm Workers (2013)",
    "ec13_emp_hired": "Hired Non-Farm Workers (2013)",
    "ec13_emp_hired_m": "Hired Male Workers (2013)",
    "ec13_emp_hired_f": "Hired Female Workers (2013)",
    "ec13_emp_unhired": "Unhired / Family Workers (2013)",
    "ec13_emp_unhired_m": "Unhired Male Workers (2013)",
    "ec13_emp_unhired_f": "Unhired Female Workers (2013)",
    "ec13_emp_gov": "Government-Owned Enterprise Workers (2013)",
    "ec13_emp_priv": "Private-Sector Enterprise Workers (2013)",
    "ec13_emp_own_m": "Workers in Male-Owned Enterprises (2013)",
    "ec13_emp_own_f": "Workers in Female-Owned Enterprises (2013)",
    "ec13_emp_own_other": "Workers in Other-Owned Enterprises (2013)",
    "ec13_emp_pub_banks": "Workers in Public Banks (2013)",
    "ec13_emp_pub_mines": "Workers in Public Mining Enterprises (2013)",
    "ec13_emp_size20": "Workers in Firms with <=20 Workers (2013)",
    "ec13_emp_size50": "Workers in Firms with 21-50 Workers (2013)",
    "ec13_emp_size100": "Workers in Firms with 51-100 Workers (2013)",
    "ec13_emp_size101": "Workers in Firms with >100 Workers (2013)",
    "ec13_emp_st": "Workers in ST-Owned Enterprises (2013)",
    "ec13_emp_sc": "Workers in SC-Owned Enterprises (2013)",
    "ec13_emp_obc": "Workers in OBC-Owned Enterprises (2013)",
    "ec13_emp_other": "Workers in General/Other-Owned Enterprises (2013)",
    "ec13_count_f": "Enterprises with Female Workers (2013)",
    "ec13_count_m": "Enterprises with Male Workers (2013)",
    "ec13_count_gov": "Government-Owned Enterprises (2013)",
    "ec13_count_priv": "Private-Sector Enterprises (2013)",
    "ec13_count_own_m": "Male-Owned Enterprises (2013)",
    "ec13_count_own_f": "Female-Owned Enterprises (2013)",
    "ec13_count_own_other": "Other-Owned Enterprises (2013)",
    "ec13_count_pub_banks": "Public Bank Enterprises (2013)",
    "ec13_count_pub_mines": "Public Mining Enterprises (2013)",
    "ec13_count_size20": "Enterprises with <=20 Workers (2013)",
    "ec13_count_size50": "Enterprises with 21-50 Workers (2013)",
    "ec13_count_size100": "Enterprises with 51-100 Workers (2013)",
    "ec13_count_size101": "Enterprises with >100 Workers (2013)",
    "ec13_count_st": "ST-Owned Enterprises (2013)",
    "ec13_count_sc": "SC-Owned Enterprises (2013)",
    "ec13_count_obc": "OBC-Owned Enterprises (2013)",
    "ec13_count_other": "General/Other-Owned Enterprises (2013)",
    "ec13_emp_manuf": "Manufacturing Employment (2013)",
    "ec13_emp_services": "Services Employment (2013)",
}

INTEGER_COLUMNS = {
    "index",
    "shrug_matched_villages",
    "shrug_total_villages",
    "pm25_peak_year",
    "pm25_years_above_naaqs_40",
    "pm25_years_above_who_5",
    "viirs_peak_year",
}

PM25_ANNUAL_RE = re.compile(r"^pm25_(mean|min|max)_(\d{4})$")
VIIRS_ANNUAL_RE = re.compile(r"^viirs_(median|average_masked)_(mean|sum|max|min)_(\d{4})$")
VCF_ANNUAL_RE = re.compile(r"^vcf_(mean|min|max)_(\d{4})$")
SHRIC_RE = re.compile(r"^ec13_(emp|count)_shric_(\d+)$")


def build_column_alias(col_name: str) -> str:
    if col_name in EXPLICIT_COLUMN_ALIASES:
        return EXPLICIT_COLUMN_ALIASES[col_name]
    m = PM25_ANNUAL_RE.match(col_name)
    if m:
        stat, yr = m.groups()
        return f"PM2.5 Annual {stat.capitalize()} ({yr})"
    m = VIIRS_ANNUAL_RE.match(col_name)
    if m:
        cat, stat, yr = m.groups()
        cat_label = "Median-Masked" if cat == "median" else "Average-Masked"
        return f"VIIRS {cat_label} Radiance {stat.capitalize()} ({yr})"
    m = VCF_ANNUAL_RE.match(col_name)
    if m:
        stat, yr = m.groups()
        return f"Tree Canopy Cover {stat.capitalize()} ({yr})"
    m = SHRIC_RE.match(col_name)
    if m:
        kind, code = m.groups()
        noun = "Non-Farm Employment" if kind == "emp" else "Non-Farm Enterprises"
        return f"{noun} - SHRIC Group {code} (2013)"
    return col_name.replace("_", " ").title()


def infer_column_data_type(col_name: str, unit: str) -> str:
    if col_name in INTEGER_COLUMNS:
        return "integer"
    if unit == "boolean":
        return "boolean"
    if unit == "year":
        return "integer"
    if unit == "NA":
        return "string"
    return "float"


def _full_columns_for_spec(spec: dict[str, Any]) -> list[tuple[str, str, str]]:
    """Return ordered list of ``(column_name, description, unit)`` for a SHRUG layer."""
    sqlite_path = resolve_shrug_resource(spec["sqlite_name"])
    conn = sqlite3.connect(str(sqlite_path))
    try:
        sample_df = pd.read_sql_query("SELECT * FROM shrid_wide LIMIT 5", conn)
    finally:
        conn.close()
    sample_df["area_km2"] = 2.5
    derive_fn: Callable = spec["derive_fn"]
    meta_fn: Callable = spec["meta_fn"]
    _, derived_cols, _ = derive_fn(sample_df, {"detail_level": "full"})

    ordered_names = [
        *SHARED_COLUMN_METADATA.keys(),
        spec["status_col"],
        *[
            col
            for col in derived_cols
            if col not in SHARED_COLUMN_METADATA and col != spec["status_col"]
        ],
    ]
    out: list[tuple[str, str, str]] = []
    for col in ordered_names:
        if col in SHARED_COLUMN_METADATA:
            desc, unit = SHARED_COLUMN_METADATA[col]
        elif col == spec["status_col"]:
            desc, unit = "Row data availability marker for this SHRUG layer.", "NA"
        else:
            desc, unit = meta_fn(col)
        if not desc or not unit:
            raise ValueError(f"Missing column metadata for {spec['ee_layer_name']}.{col}")
        out.append((col, desc, unit))
    return out


def build_shrug_column_rows() -> list[dict[str, str]]:
    rows: list[dict[str, str]] = []
    for spec in SHRUG_LAYER_SPECS:
        for col_name, desc, unit in _full_columns_for_spec(spec):
            rows.append(
                {
                    "ee_layer_name": spec["ee_layer_name"],
                    "db_dataset_name": spec["db_dataset_name"],
                    "column_name": col_name,
                    "column_name_normalized": col_name.lower(),
                    "column_data_type": infer_column_data_type(col_name, unit),
                    "column_alias": build_column_alias(col_name),
                    "column_name_description": desc,
                    "units": unit,
                    "comments": "SHRUG v2.2 multilevel pipeline",
                }
            )
    return rows


def update_units_csv(csv_path: Path, shrug_rows: list[dict[str, str]]) -> int:
    with csv_path.open(newline="", encoding="utf-8-sig") as src:
        reader = csv.DictReader(src)
        fieldnames = list(reader.fieldnames or [])
        existing = [
            r for r in reader if not str(r.get("ee_layer_name", "")).startswith("shrug_")
        ]

    id_col = fieldnames[0]
    next_id = len(existing) + 1
    for row in shrug_rows:
        out_row = {
            id_col: str(next_id),
            "ee_layer_name": row["ee_layer_name"],
            "db_dataset_name": row["db_dataset_name"],
            "column_name": row["column_name"],
            "column_name_normalized": row["column_name_normalized"],
            "column_data_type": row["column_data_type"],
            "column_name_description": row["column_name_description"],
            "units": "",
            "comments": row["comments"],
        }
        next_id += 1
        existing.append(out_row)

    with csv_path.open("w", newline="", encoding="utf-8") as dst:
        writer = csv.DictWriter(dst, fieldnames=fieldnames, lineterminator="\n")
        writer.writeheader()
        writer.writerows(existing)
    return len(existing)


def _format_csv_rows_crlf(fieldnames: list[str], rows: list[dict[str, str]]) -> str:
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=fieldnames, lineterminator="\r\n")
    writer.writerows(rows)
    return buf.getvalue()


def _append_preservative_csv(
    src_path: Path,
    dst_path: Path,
    key_col: str,
    shrug_key_prefix: str,
    new_rows: list[dict[str, str]],
) -> int:
    """Preserve exact upstream CSV bytes/CRLF and cleanly append/upsert new rows."""
    with src_path.open("r", encoding="utf-8-sig", newline="") as fh:
        raw_text = fh.read()
    reader = csv.DictReader(io.StringIO(raw_text))
    fieldnames = list(reader.fieldnames or [])
    existing_rows = list(reader)

    has_existing_shrug = any(
        str(r.get(key_col, "")).startswith(shrug_key_prefix) for r in existing_rows
    )

    if not has_existing_shrug:
        # Purely additive append preserving every byte & CRLF of upstream file
        base = raw_text.rstrip("\r\n")
        appended = _format_csv_rows_crlf(fieldnames, new_rows).rstrip("\r\n")
        final_text = f"{base}\r\n{appended}\r\n"
        with dst_path.open("w", encoding="utf-8", newline="") as fh:
            fh.write(final_text)
        return len(existing_rows) + len(new_rows)

    kept = [
        r for r in existing_rows if not str(r.get(key_col, "")).startswith(shrug_key_prefix)
    ]
    all_rows = [*kept, *new_rows]
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=fieldnames, lineterminator="\r\n")
    writer.writeheader()
    writer.writerows(all_rows)
    with dst_path.open("w", encoding="utf-8", newline="") as fh:
        fh.write(buf.getvalue())
    return len(all_rows)


def _write_population_tables(
    rows: list[dict[str, str]],
    csv_targets: list[Path],
    tsv_targets: list[Path],
) -> None:
    clean_rows = [
        {field: row[field] for field in POPULATION_FIELDNAMES} for row in rows
    ]
    for path in csv_targets:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", newline="", encoding="utf-8") as dst:
            writer = csv.DictWriter(
                dst, fieldnames=POPULATION_FIELDNAMES, lineterminator="\n"
            )
            writer.writeheader()
            writer.writerows(clean_rows)
    for path in tsv_targets:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", newline="", encoding="utf-8") as dst:
            writer = csv.DictWriter(
                dst,
                fieldnames=POPULATION_FIELDNAMES,
                delimiter="\t",
                lineterminator="\n",
            )
            writer.writeheader()
            writer.writerows(clean_rows)


def write_stac_metadata_dir(
    stac_meta_dir: Path,
    verified_shrug_rows: list[dict[str, str]],
    upstream_dir: Path | None = None,
) -> dict[str, int]:
    stac_meta_dir.mkdir(parents=True, exist_ok=True)
    src_dir = upstream_dir if (upstream_dir and upstream_dir.is_dir()) else stac_meta_dir

    # 1. layer_mapping.csv (exact 12-column layers_metadata schema)
    lm_rows = [
        {
            "display_name": s["display_name"],
            "layer_type": "vector",
            "layer_name": s["layer_name"],
            "spatial_resolution_in_meters": "",
            "ee_layer_name": s["ee_layer_name"],
            "db_dataset_name": s["db_dataset_name"],
            "geoserver_workspace_name": s["workspace"],
            "start_year": s["start_year"],
            "end_year": s["end_year"],
            "geoserver_layer_name": s["geoserver_layer_name"],
            "style_file_url": "",
            "theme": s["theme"],
        }
        for s in SHRUG_LAYER_SPECS
    ]
    lm_src = src_dir / "layer_mapping.csv"
    lm_dst = stac_meta_dir / "layer_mapping.csv"
    if lm_src.is_file() and "geoserver_layer_name" in lm_src.read_text(encoding="utf-8-sig").splitlines()[0]:
        n_lm = _append_preservative_csv(lm_src, lm_dst, "layer_name", "shrug_", lm_rows)
    else:
        lm_fields = list(lm_rows[0].keys())
        with lm_dst.open("w", newline="", encoding="utf-8") as dst:
            w = csv.DictWriter(dst, fieldnames=lm_fields, lineterminator="\r\n")
            w.writeheader()
            w.writerows(lm_rows)
        n_lm = len(lm_rows)

    # 2. layer_descriptions.csv (exact 2-column layers_metadata schema)
    ld_rows = [
        {
            "layer_name": s["layer_name"],
            "layer_description": s["layer_description"],
        }
        for s in SHRUG_LAYER_SPECS
    ]
    ld_src = src_dir / "layer_descriptions.csv"
    ld_dst = stac_meta_dir / "layer_descriptions.csv"
    if ld_src.is_file() and ld_src.read_text(encoding="utf-8-sig").splitlines()[0].strip() == "layer_name,layer_description":
        n_ld = _append_preservative_csv(ld_src, ld_dst, "layer_name", "shrug_", ld_rows)
    else:
        with ld_dst.open("w", newline="", encoding="utf-8") as dst:
            w = csv.DictWriter(
                dst, fieldnames=["layer_name", "layer_description"], lineterminator="\r\n"
            )
            w.writeheader()
            w.writerows(ld_rows)
        n_ld = len(ld_rows)

    # 3. vector_column_descriptions.csv (exact 9-column layers_metadata schema)
    vc_src = src_dir / "vector_column_descriptions.csv"
    vc_dst = stac_meta_dir / "vector_column_descriptions.csv"
    if vc_src.is_file():
        raw_vc = vc_src.read_text(encoding="utf-8-sig")
        vc_reader = csv.DictReader(io.StringIO(raw_vc))
        vc_fields = list(vc_reader.fieldnames or [])
        existing_non_shrug = [
            r for r in vc_reader if not str(r.get("ee_layer_name", "")).startswith("shrug_")
        ]
        id_col = vc_fields[0]
        units_col = vc_fields[-1]
        start_idx = len(existing_non_shrug) + 1
        vc_new_rows = []
        for offset, r in enumerate(verified_shrug_rows):
            row_dict = {
                id_col: str(start_idx + offset),
                "ee_layer_name": r["ee_layer_name"],
                "db_dataset_name": r["db_dataset_name"],
                "column_name": r["column_name"],
                "column_name_normalized": r["column_name_normalized"],
                "column_data_type": r["column_data_type"],
                "column_name_description": r["column_name_description"],
                "comments": r["comments"],
                units_col: r["units"],
            }
            vc_new_rows.append(row_dict)
        n_vc = _append_preservative_csv(
            vc_src, vc_dst, "ee_layer_name", "shrug_", vc_new_rows
        )
    else:
        n_vc = len(verified_shrug_rows)

    # 4. Exact 8-column STAC population CSV & TSV (with column_alias)
    _write_population_tables(
        verified_shrug_rows,
        csv_targets=[
            stac_meta_dir / "stac_vector_columns_population.csv",
            REPO_ROOT / "outputs" / "CoRE_Stack_STAC_Vector_Columns_Population.csv",
        ],
        tsv_targets=[
            stac_meta_dir / "stac_vector_columns_population.tsv",
            REPO_ROOT / "outputs" / "CoRE_Stack_STAC_Vector_Columns_Population.tsv",
        ],
    )
    return {
        "layer_mapping_rows": n_lm,
        "layer_descriptions_rows": n_ld,
        "vector_column_descriptions_rows": n_vc,
        "shrug_population_rows": len(verified_shrug_rows),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    default_upstream = REPO_ROOT.parent / "layers_metadata"
    parser.add_argument(
        "--upstream-metadata-dir",
        type=Path,
        default=default_upstream if default_upstream.is_dir() else None,
        help="Optional checkout of core-stack-org/layers_metadata to preserve upstream rows.",
    )
    args = parser.parse_args()

    shrug_rows = build_shrug_column_rows()
    units_csv = REPO_ROOT / "data/units/stac_vector_column_descriptions.csv"
    total_units_rows = update_units_csv(units_csv, shrug_rows)

    proc = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "utilities/populate_stac_vector_units.py"),
            "--input",
            str(units_csv),
            "--in-place",
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    print("populate_stac_vector_units:", proc.stdout.strip())

    # Read verified units back from units_csv and assert zero unknown/blank on shrug_*
    verified_units_by_key: dict[tuple[str, str], str] = {}
    with units_csv.open(newline="", encoding="utf-8-sig") as fh:
        for r in csv.DictReader(fh):
            if r["ee_layer_name"].startswith("shrug_"):
                unit_val = (r.get("units") or "").strip()
                if unit_val in ("", "unknown"):
                    raise RuntimeError(
                        f"Unresolved unit on SHRUG column: {r['ee_layer_name']}.{r['column_name']}"
                    )
                verified_units_by_key[(r["ee_layer_name"], r["column_name"])] = unit_val

    for row in shrug_rows:
        row["units"] = verified_units_by_key[(row["ee_layer_name"], row["column_name"])]

    counts = write_stac_metadata_dir(
        REPO_ROOT / "data/STAC_specs/input/metadata",
        shrug_rows,
        upstream_dir=args.upstream_metadata_dir,
    )
    print(
        f"Registered {total_units_rows} units-CSV rows ({len(shrug_rows)} SHRUG columns) "
        f"and STAC metadata tables: {counts}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
