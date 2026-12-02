"""Run sanity configs against fetched tehsil data and report.

For each tehsil folder under the cache (from fetch_tehsil.py) and each config,
validates vector/<config>.geojson with the config's vector rules and the
config's sheet in stats.xlsx with its excel rules. Per form it prints:

  status / FAIL lines  what the framework reports, including coverage (columns
                       no column rule checks) and fields entries that match
                       nothing
  match lines          the columns each glob matched (--no-matches hides them)
  uid coverage         ids present in only one of the vector and the Excel
                       sheet (usually a stale sheet built from an older layer)

A config that breaks the grammar is reported with its load errors.

Run inside the conda env, from the repo root:
  conda run -n corestackenv python .claude/skills/sanity-config/scripts/validate.py \
      [--configs cropping_intensity,terrain] [--tehsils jharkhand__dumka__masalia] [--cache DIR]
"""

import argparse
import logging
import sys
from pathlib import Path

import pandas as pd

SKILL_DIR = Path(__file__).resolve().parents[1]
REPO_DIR = SKILL_DIR.parents[2]
CONFIG_DIR = REPO_DIR / "computing" / "sanity" / "configs"
DEFAULT_CACHE = Path.home() / ".cache" / "core-stack-sanity"

sys.path.insert(0, str(REPO_DIR / "computing" / "sanity"))
logging.disable(logging.CRITICAL)
from engine import validate_frame  # noqa: E402
from report import format_report  # noqa: E402
from run_validation import _resolve_sheet_name, read_layer  # noqa: E402
from schema import ConfigError, load_config  # noqa: E402

# The API lowercases Excel headers, so match id columns case-insensitively.
UID_COLUMNS = ("uid", "mws_id", "mws uid")


def uid_set(df: pd.DataFrame):
    for col in df.columns:
        if str(col).lower() in UID_COLUMNS:
            return {str(v) for v in df[col].dropna()}
    return None


def mws_ids(ids: set) -> set:
    """Reduce feature ids like 12_305795_1377 (water body 1377 in MWS 12_305795) to the MWS id."""
    return {"_".join(i.split("_")[:2]) for i in ids}


def comparable(v_ids: set, x_ids: set):
    """Compare at MWS level when one side is keyed finer (e.g. per water body)."""
    def depth(ids):
        return max((i.count("_") for i in ids), default=0)
    if depth(v_ids) != depth(x_ids):
        return mws_ids(v_ids), mws_ids(x_ids)
    return v_ids, x_ids


def load_frames(tehsil_dir: Path, stem: str, config):
    """The tehsil's vector layer and sheet for a config, or None when absent."""
    vector_df = excel_df = None
    vector = tehsil_dir / "vector" / f"{stem}.geojson"
    if "vector" in config.forms and vector.is_file():
        vector_df = read_layer(vector)
    workbook = tehsil_dir / "stats.xlsx"
    if "excel" in config.forms and workbook.is_file():
        sheets = read_workbook(workbook)
        try:
            sheet = _resolve_sheet_name(_SheetNames(list(sheets)), stem, config, None)
        except ValueError:
            sheet = None
        if sheet is not None:
            excel_df = sheets[sheet].copy()
    return vector_df, excel_df


class _SheetNames:
    """What _resolve_sheet_name needs from a workbook: its sheet names."""

    def __init__(self, names):
        self.sheet_names = names


_WORKBOOKS: dict = {}


def read_workbook(path: Path) -> dict:
    """Every sheet of a workbook, read once per run and then reused."""
    key = str(path)
    if key not in _WORKBOOKS:
        with pd.ExcelFile(path) as xls:
            _WORKBOOKS[key] = {name: pd.read_excel(xls, sheet_name=name) for name in xls.sheet_names}
    return _WORKBOOKS[key]


def indent(text: str, prefix: str = "  ") -> str:
    return "\n".join(prefix + line for line in text.splitlines())


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--configs", help="Comma-separated config stems (default: all)")
    parser.add_argument("--tehsils", help="Comma-separated tehsil folder names (default: all in cache)")
    parser.add_argument("--cache", type=Path, default=DEFAULT_CACHE)
    parser.add_argument("--no-matches", action="store_true", help="Don't list the columns each glob matched")
    args = parser.parse_args()

    stems = args.configs.split(",") if args.configs else sorted(p.stem for p in CONFIG_DIR.glob("*.yaml"))
    tehsil_dirs = (
        [args.cache / t for t in args.tehsils.split(",")]
        if args.tehsils
        else sorted(p for p in args.cache.iterdir() if (p / "metadata").is_dir())
    )

    for stem in stems:
        print(f"== {stem}")
        try:
            config = load_config(CONFIG_DIR / f"{stem}.yaml")
        except ConfigError as exc:
            print(indent("CONFIG ERROR " + "\n".join(exc.problems)))
            continue
        for tehsil_dir in tehsil_dirs:
            print(f" {tehsil_dir.name}")
            vector_df, excel_df = load_frames(tehsil_dir, stem, config)
            for form, df in (("vector", vector_df), ("excel", excel_df)):
                if form not in config.forms:
                    continue
                if df is None:
                    print(f"  {form}: no data")
                    continue
                report = validate_frame(df, config, form)
                print(indent(format_report(report, show_matches=not args.no_matches)))
            if vector_df is not None and excel_df is not None:
                v_ids, x_ids = uid_set(vector_df), uid_set(excel_df)
                if v_ids is not None and x_ids is not None:
                    v_ids, x_ids = comparable(v_ids, x_ids)
                    if v_ids and x_ids and not v_ids & x_ids:
                        # e.g. SWB: vector uid is the water body id, sheet uid the MWS
                        print("  uid coverage: not comparable (the two forms share no id)")
                    elif v_ids != x_ids:
                        only_v, only_x = sorted(v_ids - x_ids), sorted(x_ids - v_ids)
                        print(f"  uid coverage differs: {len(only_v)} only in vector (e.g. {only_v[:3]}), "
                              f"{len(only_x)} only in excel (e.g. {only_x[:3]})")


if __name__ == "__main__":
    main()
