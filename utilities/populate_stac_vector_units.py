#!/usr/bin/env python3
"""Populate STAC vector attribute units from a reusable rule schema."""

from __future__ import annotations

import argparse
import csv
import json
import re
import sys
from pathlib import Path
from typing import Any

import yaml


ROOT = Path(__file__).resolve().parents[1]
DEFAULT_SCHEMA = ROOT / "utilities/schemas/stac_vector_unit_schema.yaml"
DEFAULT_INPUT = ROOT / "data/units/stac_vector_column_descriptions.csv"


def load_schema(path: Path) -> dict[str, Any]:
    with path.open(encoding="utf-8") as source:
        schema = yaml.safe_load(source)
    if not isinstance(schema, dict):
        raise ValueError("Schema root must be a mapping")
    required = {"usage", "input", "unit_catalog", "rules"}
    missing = required - set(schema)
    if missing:
        raise ValueError(f"Schema is missing keys: {sorted(missing)}")

    catalog = schema["unit_catalog"]
    if not isinstance(catalog, dict) or not catalog:
        raise ValueError("unit_catalog must be a non-empty mapping")
    for unit, definition in catalog.items():
        if not isinstance(definition, dict) or not str(definition.get("usage", "")).strip():
            raise ValueError(f"Unit {unit!r} requires a non-empty usage field")

    rule_ids: set[str] = set()
    for rule in schema["rules"]:
        rule_id = str(rule.get("id", "")).strip()
        if not rule_id or rule_id in rule_ids:
            raise ValueError(f"Rule IDs must be unique and non-empty: {rule_id!r}")
        rule_ids.add(rule_id)
        if rule.get("unit") not in catalog:
            raise ValueError(f"Rule {rule_id!r} references an unknown unit")
        if not str(rule.get("usage", "")).strip():
            raise ValueError(f"Rule {rule_id!r} requires a non-empty usage field")
        if not isinstance(rule.get("priority"), int):
            raise ValueError(f"Rule {rule_id!r} requires an integer priority")
    return schema


def normalized(value: Any) -> str:
    return re.sub(r"\s+", " ", str(value or "").strip().lower())


def row_context(row: dict[str, str], searchable_columns: list[str]) -> dict[str, str]:
    context = {
        "layer": normalized(row.get("ee_layer_name")),
        "column": normalized(row.get("column_name")),
        "normalized": normalized(row.get("column_name_normalized")),
        "data_type": normalized(row.get("column_data_type")),
        "description": normalized(row.get("column_name_description")),
    }
    context["semantic_text"] = " | ".join(
        normalized(row.get(column)) for column in searchable_columns if normalized(row.get(column))
    )
    return context


def pattern_matches(pattern: str, context: dict[str, str]) -> bool:
    return re.search(pattern, context["semantic_text"], flags=re.IGNORECASE) is not None


def rule_matches(rule: dict[str, Any], context: dict[str, str]) -> bool:
    match = rule.get("match") or {}
    layers = match.get("layers") or []
    if layers and not any(re.search(pattern, context["layer"], flags=re.IGNORECASE) for pattern in layers):
        return False
    all_patterns = match.get("all") or []
    any_patterns = match.get("any") or []
    none_patterns = match.get("none") or []
    if all_patterns and not all(pattern_matches(pattern, context) for pattern in all_patterns):
        return False
    if any_patterns and not any(pattern_matches(pattern, context) for pattern in any_patterns):
        return False
    if none_patterns and any(pattern_matches(pattern, context) for pattern in none_patterns):
        return False
    return bool(layers or all_patterns or any_patterns)


def infer_unit(row: dict[str, str], schema: dict[str, Any]) -> tuple[str, dict[str, Any], list[str]]:
    context = row_context(row, schema["input"]["searchable_columns"])
    ordered = sorted(schema["rules"], key=lambda rule: (-rule["priority"], rule["id"]))
    matches = [rule for rule in ordered if rule_matches(rule, context)]
    if not matches:
        raise ValueError(f"No unit rule matched row: {row!r}")
    winner = matches[0]
    same_priority_conflicts = {
        rule["unit"] for rule in matches if rule["priority"] == winner["priority"]
    }
    if len(same_priority_conflicts) > 1:
        raise ValueError(
            f"Ambiguous top-priority rules for {context['layer']}/{context['column']}: "
            f"{[(rule['id'], rule['unit']) for rule in matches if rule['priority'] == winner['priority']]}"
        )
    return winner["unit"], winner, [rule["id"] for rule in matches]


def process(
    input_path: Path,
    schema: dict[str, Any],
    *,
    overwrite: bool = False,
) -> tuple[list[str], list[dict[str, str]], list[dict[str, Any]]]:
    with input_path.open(newline="", encoding="utf-8-sig") as source:
        reader = csv.DictReader(source)
        fieldnames = reader.fieldnames or []
        rows = list(reader)
    missing = set(schema["input"]["required_columns"]) - set(fieldnames)
    if missing:
        raise ValueError(f"Input CSV is missing columns: {sorted(missing)}")

    output_column = schema["input"]["output_column"]
    audit: list[dict[str, Any]] = []
    for row_number, row in enumerate(rows, start=2):
        unit, rule, matches = infer_unit(row, schema)
        existing_unit = (row.get(output_column) or "").strip()
        if overwrite or not existing_unit:
            row[output_column] = unit
        audit.append(
            {
                "row": row_number,
                "layer": row.get("ee_layer_name", ""),
                "column": row.get("column_name", ""),
                "unit": unit,
                "existing_unit": existing_unit,
                "written": overwrite or not existing_unit,
                "rule_id": rule["id"],
                "usage": rule["usage"],
                "matching_rules": matches,
            }
        )
    return fieldnames, rows, audit


def write_csv(path: Path, fieldnames: list[str], rows: list[dict[str, str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as destination:
        writer = csv.DictWriter(destination, fieldnames=fieldnames, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def write_audit(path: Path, audit: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as destination:
        json.dump(audit, destination, indent=2, ensure_ascii=False)
        destination.write("\n")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=DEFAULT_INPUT)
    parser.add_argument("--schema", type=Path, default=DEFAULT_SCHEMA)
    output = parser.add_mutually_exclusive_group()
    output.add_argument("--output", type=Path)
    output.add_argument("--in-place", action="store_true")
    parser.add_argument("--audit-json", type=Path)
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Replace existing non-empty units; by default only blank units are populated.",
    )
    parser.add_argument(
        "--fail-on-unknown",
        action="store_true",
        help="Fail if any row resolves through fallback_unknown.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    schema = load_schema(args.schema)
    fieldnames, rows, audit = process(args.input, schema, overwrite=args.overwrite)
    unknown = [item for item in audit if item["rule_id"] == "fallback_unknown"]
    if args.fail_on_unknown and unknown:
        print(f"ERROR: {len(unknown)} rows resolved to unknown", file=sys.stderr)
        return 2
    output_path = args.input if args.in_place else args.output
    if output_path:
        write_csv(output_path, fieldnames, rows)
    if args.audit_json:
        write_audit(args.audit_json, audit)

    print(
        json.dumps(
            {
                "rows": len(rows),
                "populated": sum(bool(row[schema["input"]["output_column"]].strip()) for row in rows),
                "unknown": len(unknown),
                "rules_used": len({item["rule_id"] for item in audit}),
                "output": str(output_path) if output_path else None,
            },
            sort_keys=True,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
