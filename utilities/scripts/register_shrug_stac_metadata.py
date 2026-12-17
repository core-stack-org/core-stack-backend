#!/usr/bin/env python3
"""Register SHRUG v2.2 vector column descriptions and STAC metadata CSV rows.

This script appends ASD-STE100 column metadata for all six SHRUG pipelines into
``data/units/stac_vector_column_descriptions.csv`` (idempotently, keeping all
existing rows intact) and builds local STAC metadata CSVs under
``data/STAC_specs/input/metadata/``.
"""

from __future__ import annotations

import csv
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from computing.misc.economic_census.indicators import (
    CORE_NATIVE_DESCRIPTIONS as EC13_CORE,
    SUMMARY_COLUMN_META as EC13_SUMMARY,
)
from computing.misc.rwi.indicators import RWI_COLUMN_META
from computing.misc.pm25.indicators import SUMMARY_COLUMN_META as PM25_SUMMARY
from computing.misc.secc_consumption.indicators import SECC_COLUMN_META
from computing.misc.vcf_forest.indicators import SUMMARY_COLUMN_META as VCF_SUMMARY
from computing.misc.viirs_nightlights.indicators import SUMMARY_COLUMN_META as VIIRS_SUMMARY
from utilities.pipelines.tabular_runner import SHARED_COLUMN_METADATA

SHRUG_LAYER_SPECS = [
    (
        "shrug_pm25_vector",
        "SHRUG PM2.5 Air Pollution",
        "pm25_status",
        PM25_SUMMARY,
        {"pm25_mean_2020": ("Mean annual ground-level PM2.5 concentration in 2020.", "ug/m3")},
        "Multilevel annual surface PM2.5 air-pollution concentration (1998-2020, WUSTL ACAG via SHRUG v2.2).",
    ),
    (
        "shrug_rwi_vector",
        "SHRUG Relative Wealth Index and Population 2021",
        "rwi_status",
        RWI_COLUMN_META,
        {},
        "Multilevel 2021 Relative Wealth Index (2.4 km) and HRSL satellite population (30 m, SHRUG v2.2).",
    ),
    (
        "shrug_viirs_nightlights_vector",
        "SHRUG VIIRS Night Lights",
        "viirs_status",
        VIIRS_SUMMARY,
        {"viirs_median_mean_2023": ("Mean annual VIIRS median-masked night-light radiance in 2023.", "nW/cm2/sr")},
        "Multilevel annual VIIRS night-time lights radiance (2012-2023, EOG VNL via SHRUG v2.2).",
    ),
    (
        "shrug_vcf_forest_vector",
        "SHRUG VCF Tree Cover",
        "vcf_status",
        VCF_SUMMARY,
        {"vcf_mean_2020": ("Mean MODIS VCF tree canopy cover in 2020.", "percent")},
        "Multilevel annual MODIS VCF 250 m historical tree canopy cover (2001-2020, NASA MOD44B via SHRUG v2.2).",
    ),
    (
        "shrug_secc_consumption_vector",
        "SHRUG SECC Consumption and Poverty",
        "secc_cons_status",
        SECC_COLUMN_META,
        {},
        "Multilevel 2012 SECC rural and urban consumption and poverty rates (SHRUG v2.2).",
    ),
    (
        "shrug_economic_census_vector",
        "SHRUG Economic Census 2013",
        "ec13_status",
        {**EC13_SUMMARY, **{k: (v, "count") for k, v in EC13_CORE.items()}},
        {},
        "Multilevel 2013 Sixth Economic Census non-farm enterprises and employment counts (SHRUG v2.2).",
    ),
]


def _datatype_for_unit(unit: str) -> str:
    if unit in {"NA"}:
        return "text"
    if unit in {"boolean"}:
        return "boolean"
    if unit in {"year"}:
        return "integer"
    return "float"


def build_shrug_column_rows() -> list[dict[str, str]]:
    rows: list[dict[str, str]] = []
    shared_keys = (
        "state_name",
        "district_name",
        "tehsil_name",
        "village_name",
        "area_km2",
        "primary_shrid2",
        "shrug_match_method",
        "shrug_match_confidence",
        "shrug_matched_villages",
        "shrug_total_villages",
    )
    for ee_layer, dataset_name, status_col, primary_meta, sample_meta, _ in SHRUG_LAYER_SPECS:
        col_map: dict[str, tuple[str, str]] = {
            **{k: SHARED_COLUMN_METADATA[k] for k in shared_keys},
            status_col: ("Row data availability marker for this SHRUG layer.", "NA"),
            **primary_meta,
            **sample_meta,
        }
        for col_name, (desc, unit) in col_map.items():
            rows.append(
                {
                    "ee_layer_name": ee_layer,
                    "db_dataset_name": dataset_name,
                    "column_name": col_name,
                    "column_name_normalized": col_name.lower(),
                    "column_data_type": _datatype_for_unit(unit),
                    "column_name_description": desc,
                    "units": "",
                    "comments": "SHRUG v2.2 multilevel pipeline",
                }
            )
    return rows


def update_units_csv(csv_path: Path) -> int:
    with csv_path.open(newline="", encoding="utf-8-sig") as src:
        reader = csv.DictReader(src)
        fieldnames = list(reader.fieldnames or [])
        existing = [r for r in reader if not str(r.get("ee_layer_name", "")).startswith("shrug_")]

    id_col = fieldnames[0]
    next_id = len(existing) + 1
    new_rows = build_shrug_column_rows()
    for row in new_rows:
        row[id_col] = str(next_id)
        next_id += 1
        existing.append(row)

    with csv_path.open("w", newline="", encoding="utf-8") as dst:
        writer = csv.DictWriter(dst, fieldnames=fieldnames, lineterminator="\n")
        writer.writeheader()
        writer.writerows(existing)
    return len(existing)


def write_stac_metadata_dir(stac_meta_dir: Path, units_csv: Path) -> None:
    stac_meta_dir.mkdir(parents=True, exist_ok=True)

    # 1. layer_mapping.csv
    lm_path = stac_meta_dir / "layer_mapping.csv"
    with lm_path.open("w", newline="", encoding="utf-8") as dst:
        writer = csv.DictWriter(
            dst,
            fieldnames=["ee_layer_name", "display_name", "layer_type", "theme"],
            lineterminator="\n",
        )
        writer.writeheader()
        for ee_layer, dataset_name, *_ in SHRUG_LAYER_SPECS:
            writer.writerow(
                {
                    "ee_layer_name": ee_layer,
                    "display_name": dataset_name,
                    "layer_type": "vector",
                    "theme": "socio_environmental",
                }
            )

    # 2. layer_descriptions.csv
    ld_path = stac_meta_dir / "layer_descriptions.csv"
    with ld_path.open("w", newline="", encoding="utf-8") as dst:
        writer = csv.DictWriter(
            dst,
            fieldnames=["layer_name", "layer_description", "source", "license"],
            lineterminator="\n",
        )
        writer.writeheader()
        for ee_layer, _, _, _, _, desc in SHRUG_LAYER_SPECS:
            writer.writerow(
                {
                    "layer_name": ee_layer,
                    "layer_description": desc,
                    "source": "Development Data Lab SHRUG v2.2 (Pakora)",
                    "license": "CC-BY-NC-SA-4.0",
                }
            )

    # 3. vector_column_descriptions.csv (copy populated units table)
    vc_path = stac_meta_dir / "vector_column_descriptions.csv"
    vc_path.write_text(units_csv.read_text(encoding="utf-8"), encoding="utf-8")


def main() -> int:
    units_csv = REPO_ROOT / "data/units/stac_vector_column_descriptions.csv"
    total = update_units_csv(units_csv)

    # Populate units deterministically through populate_stac_vector_units.py
    import subprocess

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

    # Verify zero unknown units on all shrug_* rows
    with units_csv.open(newline="", encoding="utf-8-sig") as f:
        shrug_unknowns = [
            (r["ee_layer_name"], r["column_name"])
            for r in csv.DictReader(f)
            if r["ee_layer_name"].startswith("shrug_") and r["units"] in ("", "unknown")
        ]
    if shrug_unknowns:
        raise RuntimeError(f"Unresolved units on SHRUG columns: {shrug_unknowns}")

    write_stac_metadata_dir(REPO_ROOT / "data/STAC_specs/input/metadata", units_csv)
    print(f"Registered {total} total vector column descriptions and local STAC metadata CSVs.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
