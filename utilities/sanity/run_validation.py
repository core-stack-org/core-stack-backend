"""Validate vector layers and stats-generator sheets with the sanity configs.

Run from the repository root:

  python -m utilities.sanity.run_validation path/to/layer.geojson --rule dem --vector
  python -m utilities.sanity.run_validation path/to/workbook.xlsx --rule dem [--sheet dem]
  python -m utilities.sanity.run_validation path/to/workbook.xlsx --workbook

  python -m utilities.sanity.run_validation --check-configs [configs/x.yaml ...]

--check-configs loads configs without reading any data. The exit status is 0
when everything passes, 1 when a check fails and 2 when a config doesn't load.
"""

import argparse
import json
import logging
import re
import sys
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple, Union

import numpy as np
import pandas as pd
import yaml

from .base import (
    CHECKS,
    NULL,
    Config,
    ConfigError,
    Rule,
    blank,
    config_from_dict,
    geometry_column,
    id_column,
    load_config,
    match_entry,
    plain,
    value_kinds,
)

logger = logging.getLogger(__name__)

CONFIG_DIR = Path(__file__).resolve().parent / "configs"
# Failing rows shown per result, with their values.
MAX_REPORTED_ROWS = 5
# GeoServer WFS feature ids ("dumka_masalia_dem_vector.1"), which GDAL reads
# into an "id" column. They are transport, not layer data.
WFS_FEATURE_ID = re.compile(r"^[^.]*[A-Za-z_][^.]*\.\d+$")


# --- running a config on one table ---------------------------------------------


class _Run:
    """What the checks see of one table, and where they record results."""

    def __init__(self, df: pd.DataFrame, config: Config, form: str):
        self.df = df
        self.config = config
        self.form = form
        self.columns = [c for c in df.columns if c != geometry_column(df)]
        self.lookup = {str(c).lower(): c for c in self.columns}
        self.id_col = id_column(df)
        self.results: List[Dict[str, Any]] = []
        self.matches: Dict[str, Dict[str, List[str]]] = {}
        self._kinds: Dict[Any, pd.Series] = {}

    def kinds(self, column: Any) -> pd.Series:
        if column not in self._kinds:
            self._kinds[column] = value_kinds(self.df[column])
        return self._kinds[column]

    def rows(self, mask: pd.Series, columns: List[Any]) -> List[Dict[str, Any]]:
        """The first failing rows: id (or 1-based row number) and the offending value(s)."""
        out = []
        positions = np.flatnonzero(mask.to_numpy())[:MAX_REPORTED_ROWS]
        for position, (_, row) in zip(positions, self.df.loc[mask].head(MAX_REPORTED_ROWS).iterrows()):
            entry = {"row": plain(row[self.id_col]) if self.id_col is not None else f"row {position + 1}"}
            if len(columns) == 1:
                entry["value"] = plain(row[columns[0]])
            else:
                entry["values"] = {str(c): plain(row[c]) for c in columns}
            out.append(entry)
        return out

    def add(self, rule: str, check: str, passed: bool, field: str = "", mask: Optional[pd.Series] = None,
            count: Optional[int] = None, message: Optional[str] = None, columns: Optional[List[Any]] = None) -> None:
        invalid = int(mask.sum()) if mask is not None else (count or (0 if passed else 1))
        failing = not passed and mask is not None
        ids = self.df.loc[mask, self.id_col].tolist() if failing and self.id_col is not None else []
        rows = self.rows(mask, columns) if failing and columns else []
        self.results.append(_result(self.config.layer_name, self.form, rule, check, passed, field,
                                    0 if passed else invalid, ids, rows, None if passed else message))

    def match_list(self, rule: Rule, entries: Iterable[str]) -> List[Any]:
        """Record and return the columns the entries match, in order, without repeats."""
        found: List[Any] = []
        record = self.matches.setdefault(rule.name, {})
        for entry in entries:
            cols = match_entry(entry, self.columns)
            record[entry] = [str(c) for c in cols]
            found.extend(c for c in cols if c not in found)
        return found


def _result(layer: str, form: str, rule: str, check: str, passed: bool, field: str = "", invalid: int = 0,
            ids: Optional[list] = None, rows: Optional[list] = None, message: Optional[str] = None) -> Dict[str, Any]:
    prefix = f"{layer}.{form}"
    return {
        "id": f"{prefix}.{rule}.{check}" if rule != check else f"{prefix}.{check}",
        "rule": rule, "check": check, "passed": passed, "field": field, "invalid_count": invalid,
        "invalid_ids": ids or [], "invalid_rows": rows or [], "message": message,
    }


def make_report(layer: str, form: str, rows: int, results: List[Dict[str, Any]],
                matches: Optional[dict] = None, uncovered: Optional[list] = None, **extra: Any) -> Dict[str, Any]:
    """A report: every result, the failed ones again as errors, and the status."""
    failed = [r for r in results if not r["passed"]]
    errors = [
        {"rule": r["id"], "field": r["field"], "invalid_count": r["invalid_count"],
         "invalid_uids": r["invalid_ids"], "invalid_rows": r["invalid_rows"], "message": r["message"]}
        for r in failed
    ]
    return {"layer": layer, "form": form, "rows": rows, "status": "FAILED" if failed else "PASSED",
            "results": results, "errors": errors, "matches": matches or {}, "uncovered": uncovered or [], **extra}


def _empty_reason(df: pd.DataFrame) -> Optional[str]:
    """Why the table holds no data (no rows, or nothing but ids), or None."""
    if len(df) == 0:
        return "the table has no rows, so nothing was checked"
    id_col = id_column(df)
    others = [c for c in df.columns if c != id_col and c != geometry_column(df)]
    if id_col is None or not others:
        return None
    for col in others:
        kinds = value_kinds(df[col])
        if ((kinds != NULL) & ~blank(df[col], kinds)).any():
            return None
    return (f"placeholder: every value except {id_col} is blank in all {len(df)} rows "
            f"(no data for this layer), so nothing was checked")


def validate_frame(df: pd.DataFrame, config: Config, form: str, coverage: bool = True) -> Dict[str, Any]:
    """Run every rule that applies to form ("vector" or "excel") on df."""
    if form not in ("vector", "excel"):
        raise ValueError(f"form must be 'vector' or 'excel', got {form!r}")
    empty = _empty_reason(df)
    if empty:
        # One clear failure instead of every check failing on its own.
        return make_report(config.layer_name, form, len(df),
                           [_result(config.layer_name, form, "empty", "empty", False, invalid=len(df), message=empty)])

    run = _Run(df, config, form)
    table_rules, column_rules = config.rules_for(form)
    for rule in table_rules:
        for key, value in rule.checks.items():
            CHECKS["table"][key].run(run, rule, value)

    alternatives = {e.lower() for rule in table_rules for e in rule.checks.get("require_one_of", ())}
    covered = set()
    for rule in column_rules:
        cols = run.match_list(rule, rule.fields)
        for entry in rule.fields:
            if not run.matches[rule.name][entry] and entry.lower() not in alternatives:
                run.add(rule.name, "fields", False, entry, message=f"no column matches '{entry}'")
        covered.update(cols)
        for col in cols:
            for key, value in rule.checks.items():
                CHECKS["column"][key].run(run, rule, value, col)

    uncovered = [str(c) for c in run.columns if c not in covered]
    if coverage and uncovered:
        run.results.append(_result(
            config.layer_name, form, "coverage", "coverage", False, ", ".join(uncovered), len(uncovered),
            message=f"{len(uncovered)} columns aren't checked by any column rule: {', '.join(uncovered)}",
        ))
    return make_report(config.layer_name, form, len(df), run.results, run.matches, uncovered)


def _row_text(entry: Dict[str, Any]) -> str:
    if "values" in entry:
        shown = ", ".join(f"{k}={v!r}" for k, v in entry["values"].items())
    else:
        shown = repr(entry.get("value"))
    return f"{entry['row']}: {shown}"


def format_report(report: Dict[str, Any], show_matches: bool = True, max_rows: int = 5) -> str:
    """Status line, each failure with its first failing rows, and what every glob matched."""
    lines: List[str] = [
        f"{report['layer']} {report['form']}: {report['status']} "
        f"(rows={report['rows']}, checks run={len(report['results'])}, failed={len(report['errors'])})"
    ]
    for error in report["errors"]:
        lines.append(f"  FAIL {error['rule']} [{error['field']}] invalid={error['invalid_count']}: "
                     f"{error.get('message') or ''}")
        rows = error.get("invalid_rows") or []
        if rows:
            more = error["invalid_count"] - len(rows[:max_rows])
            lines.append("       " + " | ".join(_row_text(e) for e in rows[:max_rows])
                         + (f" | ... {more} more" if more > 0 else ""))
    if show_matches:
        for rule, entries in report["matches"].items():
            for entry, cols in entries.items():
                if "*" in entry or len(cols) != 1 or cols[0].lower() != entry.lower():
                    lines.append(f"  match {rule}: {entry} -> {', '.join(cols) if cols else '(nothing)'}")
    return "\n".join(lines)


# --- configs, layers and workbooks ---------------------------------------------


def _config_path(rule_name: str) -> Path:
    """A config file from a config stem, layer name or sheet name."""
    direct_path = CONFIG_DIR / f"{rule_name}.yaml"
    if direct_path.exists():
        return direct_path
    wanted = rule_name.lower()
    for config_path in sorted(CONFIG_DIR.glob("*.yaml")):
        try:
            raw = yaml.safe_load(config_path.read_text(encoding="utf-8-sig")) or {}
        except yaml.YAMLError:
            continue
        aliases = [config_path.stem, raw.get("layer_name")] + list(raw.get("sheet_names") or [])
        if wanted in {str(a).lower() for a in aliases if a}:
            return config_path
    raise FileNotFoundError(f"No validation config found for '{rule_name}'")


def _load_config(rule_name: str) -> Config:
    return load_config(_config_path(rule_name))


def read_layer(layer_path: Union[str, Path]) -> pd.DataFrame:
    """
    Read a vector layer as served: GeoJSON date text stays text, and
    GeoServer's WFS feature id column is dropped.

    Without DATE_AS_STRING, GDAL types a GeoJSON column as a datetime when
    every value looks like one and returns it reformatted
    ("2024-10-29 16:12:59.8" comes back as "2024-10-29T16:12:59.800000"), so
    date format checks would see the reader's format, not the layer's.
    """
    import geopandas as gpd

    options = {}
    if str(layer_path).lower().endswith((".geojson", ".json")):
        options["DATE_AS_STRING"] = "YES"
    gdf = gpd.read_file(layer_path, **options)
    if "id" in gdf.columns:
        values = gdf["id"].dropna().astype(str)
        if len(values) and values.map(lambda v: bool(WFS_FEATURE_ID.match(v))).all():
            gdf = gdf.drop(columns="id")
    return gdf


def resolve_sheet_name(sheet_names: List[str], rule_name: str, config: Config, sheet_name: Optional[str] = None) -> str:
    """Pick the workbook sheet for a config: explicit name, sheet_names, then rule_name."""
    candidates = [sheet_name] if sheet_name else list(config.sheet_names) + [rule_name]
    lookup = {sheet.lower(): sheet for sheet in sheet_names}
    for candidate in candidates:
        if candidate.lower() in lookup:
            return lookup[candidate.lower()]
    raise ValueError(f"Sheet for '{rule_name}' not found. Tried: {candidates}. Available sheets: {sheet_names}")


def _generic_excel_config(sheet_name: str, df: pd.DataFrame) -> Optional[Config]:
    """
    Fallback rules for a sheet without a config: the id column must be set, and
    numeric columns must hold numbers. Coverage isn't enforced for these.
    Returns None when the sheet has no column these rules can name.
    """
    seen = set()

    def usable(name):
        if not isinstance(name, str) or not name.strip() or set("*{}") & set(name) or name.lower() in seen:
            return False
        seen.add(name.lower())
        return True

    id_col = id_column(df)
    id_col = id_col if usable(id_col) else None
    numeric = [c for c in df.columns if c != id_col and pd.api.types.is_numeric_dtype(df[c]) and usable(c)]
    required = [id_col] if id_col else numeric[:1]
    if not required:
        return None
    name = re.sub(r"[^A-Za-z0-9_]", "_", sheet_name)
    if not re.match(r"^[A-Za-z_]", name):
        name = "sheet_" + name
    column_rules = []
    if id_col:
        column_rules.append({"name": "id", "applies_to": "excel", "not_null": True, "fields": [id_col]})
    if numeric:
        column_rules.append(
            {"name": "numbers", "applies_to": "excel", "data_type": "numeric", "not_null": True, "fields": numeric}
        )
    return config_from_dict(
        {
            "layer_name": name,
            "sheet_names": [name],
            "table_rules": [{"name": "schema", "applies_to": "excel", "require_all": required}],
            "column_rules": column_rules,
        },
        source=f"<generic config for sheet {sheet_name}>",
    )


def check_configs(paths: Optional[Iterable[Path]] = None) -> Dict[str, list]:
    """Load every config without reading any data; map file name -> problems (empty if fine)."""
    results = {}
    for path in sorted(paths or CONFIG_DIR.glob("*.yaml")):
        try:
            load_config(path)
            results[Path(path).name] = []
        except ConfigError as exc:
            results[Path(path).name] = exc.problems
    return results


def run_layer_validation(layer_path: Union[str, Path], rule_name: str) -> Dict[str, Any]:
    """Validate a vector layer (GeoJSON, Shapefile, ...) with its config's vector rules."""
    config = _load_config(rule_name)
    report = validate_frame(read_layer(layer_path), config, "vector")
    logger.info("Validation of '%s' (vector): %s", config.layer_name, report["status"])
    return report


def run_excel_validation(excel_path: Union[str, Path], rule_name: str, sheet_name: Optional[str] = None) -> Dict[str, Any]:
    """Validate one workbook sheet with its config's excel rules."""
    config = _load_config(rule_name)
    with pd.ExcelFile(excel_path) as xls:
        resolved = resolve_sheet_name(xls.sheet_names, rule_name, config, sheet_name)
        df = pd.read_excel(xls, sheet_name=resolved)
    report = validate_frame(df, config, "excel")
    logger.info("Validation of '%s' (excel): %s", config.layer_name, report["status"])
    return report


def run_excel_workbook_validation(excel_path: Union[str, Path], rule_names: Optional[Iterable[str]] = None
                                  ) -> Dict[str, Dict[str, Any]]:
    """
    Validate every sheet in a workbook. Sheets with a config use its excel
    rules; others get the generic fallback rules. Returns a dict keyed by sheet
    name with "rule_name" and "report".
    """
    with pd.ExcelFile(excel_path) as xls:
        sheets = {sheet: pd.read_excel(xls, sheet_name=sheet) for sheet in xls.sheet_names}
    rule_names = list(rule_names or sorted(p.stem for p in CONFIG_DIR.glob("*.yaml")))

    configured: Dict[str, Tuple[str, Config]] = {}
    workbook_report: Dict[str, Dict[str, Any]] = {}
    for rule_name in rule_names:
        try:
            config = _load_config(rule_name)
        except ConfigError as exc:
            # One broken config shouldn't stop the other sheets being checked.
            result = _result(rule_name, "config", "config", "config", False, invalid=len(exc.problems),
                             message="; ".join(exc.problems))
            result["id"] = f"{rule_name}.config"
            workbook_report[f"<config {rule_name}>"] = {"rule_name": rule_name,
                                                        "report": make_report(rule_name, "config", 0, [result])}
            continue
        if "excel" not in config.forms:
            continue
        try:
            configured[resolve_sheet_name(list(sheets), rule_name, config)] = (rule_name, config)
        except ValueError:
            logger.warning("Skipping rule '%s': no matching workbook sheet", rule_name)

    for sheet, df in sheets.items():
        if sheet in configured:
            rule_name, config = configured[sheet]
            report = validate_frame(df, config, "excel")
        else:
            rule_name, config = sheet, _generic_excel_config(sheet, df)
            if config is None:
                report = make_report(sheet, "excel", len(df), [], note="no config, and no id or numeric column to check")
            else:
                report = validate_frame(df, config, "excel", coverage=False)
        workbook_report[sheet] = {"rule_name": rule_name, "report": report}
    return workbook_report


def main(argv: Optional[Iterable[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("path", nargs="?", help="Vector layer file or stats-generator workbook")
    parser.add_argument("--rule", help="Config stem, layer name or sheet name")
    parser.add_argument("--vector", action="store_true", help="Validate a vector layer (default: Excel)")
    parser.add_argument("--sheet", help="Explicit sheet name")
    parser.add_argument("--workbook", action="store_true", help="Validate every sheet in the workbook")
    parser.add_argument("--json", action="store_true", help="Print the full report as JSON")
    parser.add_argument("--check-configs", nargs="*", metavar="CONFIG",
                        help="Only check that configs load (all of them, or the given files); reads no data. "
                        "Exit 2 if any is broken.")
    args = parser.parse_args(list(argv) if argv is not None else None)

    if args.check_configs is not None:
        results = check_configs([Path(c) for c in args.check_configs] or None)
        for name, problems in results.items():
            print(f"{'ok  ' if not problems else 'FAIL'} {name}")
            for problem in problems:
                print(f"       {problem}")
        bad = sum(1 for problems in results.values() if problems)
        print(f"{len(results)} configs, {bad} broken")
        return 2 if bad else 0
    if not args.path:
        parser.error("a layer or workbook path is required (or use --check-configs)")

    try:
        if args.workbook:
            reports = {sheet: entry["report"] for sheet, entry in run_excel_workbook_validation(args.path).items()}
        elif not args.rule:
            parser.error("--rule is required unless --workbook is given")
        elif args.vector:
            reports = {args.rule: run_layer_validation(args.path, args.rule)}
        else:
            reports = {args.rule: run_excel_validation(args.path, args.rule, args.sheet)}
    except ConfigError as exc:
        print("Config error:\n  " + "\n  ".join(exc.problems), file=sys.stderr)
        return 2

    if args.json:
        print(json.dumps(reports, indent=2, default=str))
    else:
        for name, report in reports.items():
            print(f"== {name}")
            print(format_report(report))
    return 0 if all(r["status"] == "PASSED" for r in reports.values()) else 1


if __name__ == "__main__":
    sys.exit(main())
