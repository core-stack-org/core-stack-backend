"""Validate vector layers and stats-generator sheets with the sanity configs.

Run from the repository root:

  python -m computing.sanity.run_validation path/to/layer.geojson --rule dem --vector
  python -m computing.sanity.run_validation path/to/workbook.xlsx --rule dem [--sheet dem]
  python -m computing.sanity.run_validation path/to/workbook.xlsx --workbook

  python -m computing.sanity.run_validation --check-configs [configs/x.yaml ...]

--check-configs loads configs through the grammar without reading any data.
The exit status is 0 when everything passes, 1 when a check fails and 2 when
a config breaks the grammar.
"""

import argparse
import json
import logging
import re
import sys
from pathlib import Path
from typing import Any, Dict, Iterable, Optional, Tuple, Union

import pandas as pd
import yaml

try:
    from .engine import ID_COLUMNS, id_column, validate_frame
    from .report import format_report
    from .schema import Config, ConfigError, config_from_dict, load_config
except ImportError:
    from engine import ID_COLUMNS, id_column, validate_frame
    from report import format_report
    from schema import Config, ConfigError, config_from_dict, load_config


logger = logging.getLogger(__name__)

CONFIG_DIR = Path(__file__).resolve().parent / "configs"
# GeoServer WFS feature ids ("dumka_masalia_dem_vector.1"), which GDAL reads
# into an "id" column. They are transport, not layer data.
WFS_FEATURE_ID = re.compile(r"^[^.]*[A-Za-z_][^.]*\.\d+$")


def _config_path(rule_name: str) -> Path:
    """
    Resolve a config path from a config stem, layer name, or sheet name.
    """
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
    """Load and check the config for a config stem, layer name, or sheet name."""
    return load_config(_config_path(rule_name))


def _summarize_frame(df: pd.DataFrame, config: Config, validation_context: str) -> Dict[str, Any]:
    """Run the config's rules for one form ("vector" or "excel") on df."""
    report = validate_frame(df, config, validation_context)
    logger.info("Validation of '%s' (%s): %s", config.layer_name, validation_context, report["status"])
    return report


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


def _resolve_sheet_name(
    xls: pd.ExcelFile,
    rule_name: str,
    config: Config,
    sheet_name: Optional[str] = None,
) -> str:
    """Pick the workbook sheet for a config: explicit name, sheet_names, then rule_name."""
    candidates = [sheet_name] if sheet_name else list(config.sheet_names) + [rule_name]
    sheet_lookup = {sheet.lower(): sheet for sheet in xls.sheet_names}
    for candidate in candidates:
        match = sheet_lookup.get(candidate.lower())
        if match:
            return match
    raise ValueError(
        f"Sheet for '{rule_name}' not found. Tried: {candidates}. Available sheets: {xls.sheet_names}"
    )


class _Sheets:
    """Stand-in for pd.ExcelFile in _resolve_sheet_name once the workbook is read."""

    def __init__(self, sheet_names):
        self.sheet_names = sheet_names


def _generic_excel_config(sheet_name: str, df: pd.DataFrame) -> Optional[Config]:
    """
    Fallback rules for a sheet without a config: the id column must be set, and
    numeric columns must hold numbers. Coverage isn't enforced for these.
    Returns None when the sheet has no column these rules can name.
    """
    seen = set()

    def usable(name):
        if not isinstance(name, str) or set("*{}") & set(name) or name.lower() in seen:
            return False
        seen.add(name.lower())
        return True

    id_col = id_column(df)
    id_col = id_col if usable(id_col) else None
    numeric = [
        c for c in df.columns
        if c != id_col and pd.api.types.is_numeric_dtype(df[c]) and usable(c)
    ]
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


def _config_error_report(rule_name: str, exc: ConfigError) -> Dict[str, Any]:
    """A FAILED report standing in for a config that breaks the grammar."""
    return {
        "layer": rule_name, "form": "config", "rows": 0, "status": "FAILED", "results": [],
        "errors": [{"rule": f"{rule_name}.config", "field": "", "invalid_count": len(exc.problems),
                    "invalid_uids": [], "message": "; ".join(exc.problems)}],
        "matches": {}, "uncovered": [],
    }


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
    logger.info("Reading vector layer '%s' for rule '%s'", layer_path, rule_name)
    return _summarize_frame(read_layer(layer_path), _load_config(rule_name), "vector")


def run_excel_validation(
    excel_path: Union[str, Path],
    rule_name: str,
    sheet_name: Optional[str] = None,
) -> Dict[str, Any]:
    """Validate one workbook sheet with its config's excel rules."""
    config = _load_config(rule_name)
    with pd.ExcelFile(excel_path) as xls:
        resolved = _resolve_sheet_name(xls, rule_name, config, sheet_name)
        logger.info("Reading sheet '%s' from workbook '%s'", resolved, excel_path)
        df = pd.read_excel(xls, sheet_name=resolved)
    return _summarize_frame(df, config, "excel")


def run_excel_workbook_validation(
    excel_path: Union[str, Path],
    rule_names: Optional[Iterable[str]] = None,
) -> Dict[str, Dict[str, Any]]:
    """
    Validate every sheet in a workbook. Sheets with a config use its excel
    rules; others get the generic fallback rules.

    Returns a dict keyed by sheet name with "rule_name" and "report".
    """
    with pd.ExcelFile(excel_path) as xls:
        sheet_names = list(xls.sheet_names)
        sheets = {sheet: pd.read_excel(xls, sheet_name=sheet) for sheet in sheet_names}
    rule_names = list(rule_names or sorted(p.stem for p in CONFIG_DIR.glob("*.yaml")))

    configured: Dict[str, Tuple[str, Config]] = {}
    broken: Dict[str, Dict[str, Any]] = {}
    for rule_name in rule_names:
        try:
            config = _load_config(rule_name)
        except ConfigError as exc:
            # One broken config shouldn't stop the other sheets being checked.
            broken[f"<config {rule_name}>"] = {"rule_name": rule_name, "report": _config_error_report(rule_name, exc)}
            continue
        if "excel" not in config.forms:
            continue
        try:
            configured[_resolve_sheet_name(_Sheets(sheet_names), rule_name, config)] = (rule_name, config)
        except ValueError:
            logger.warning("Skipping rule '%s': no matching workbook sheet", rule_name)

    workbook_report: Dict[str, Dict[str, Any]] = dict(broken)
    for sheet, df in sheets.items():
        if sheet in configured:
            rule_name, config = configured[sheet]
            report = validate_frame(df, config, "excel")
        else:
            rule_name, config = sheet, _generic_excel_config(sheet, df)
            if config is None:
                report = {
                    "layer": sheet, "form": "excel", "rows": len(df), "status": "PASSED",
                    "results": [], "errors": [], "matches": {}, "uncovered": [],
                    "note": "no config, and no id or numeric column to check",
                }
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
                        help="Only check that configs follow the grammar (all of them, or the given "
                        "files); reads no data. Exit 2 if any is broken.")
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
            reports = {
                sheet: entry["report"]
                for sheet, entry in run_excel_workbook_validation(args.path).items()
            }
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
