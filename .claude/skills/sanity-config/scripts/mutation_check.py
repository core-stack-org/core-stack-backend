"""Prove each sanity check can fail: break real data once per check and re-run.

A check that passes on good data proves little; it may be checking nothing.
For every check in every rule that applies to the fetched data, this makes a
copy of the data that violates that check (a value below min_value, a null, a
wrong type, a repeated key, a dropped required column, a copied column, a row
that makes an expression false, ...) and checks that the same check now fails
for the same column, entry or suffix.

  FIRES     the check caught the injected problem everywhere it was tried
  SILENT    the check passed broken data for the listed columns or suffixes
  NO ROWS   too few usable rows to break this check here (e.g. every key is an
            ignored placeholder); try another tehsil
  NOTHING   the check matched nothing in this data, so it couldn't be tried

An expression that real data already breaks counts as FIRES (the failure
proves it can fail); its trial is shown as ALREADY FAILS in the count.

Each matched column is broken separately, so one good column can't hide
others that a broad glob matches by accident.

Run inside the conda env, from the repo root:
  conda run -n corestackenv python .claude/skills/sanity-config/scripts/mutation_check.py \
      --configs cropping_intensity [--tehsils jharkhand__dumka__masalia] [--cache DIR]
"""

import argparse
import dataclasses
import logging
import sys
import traceback
from pathlib import Path
from typing import Callable, Iterable, List, Optional, Tuple

import numpy as np
import pandas as pd

SKILL_DIR = Path(__file__).resolve().parents[1]
REPO_DIR = SKILL_DIR.parents[2]
CONFIG_DIR = REPO_DIR / "computing" / "sanity" / "configs"
DEFAULT_CACHE = Path.home() / ".cache" / "core-stack-sanity"

sys.path.insert(0, str(REPO_DIR / "computing" / "sanity"))
sys.path.insert(0, str(Path(__file__).resolve().parent))
logging.disable(logging.CRITICAL)
from engine import NULL, STRING, match_entry, validate_frame, value_kinds  # noqa: E402
from schema import ConfigError, Rule, load_config  # noqa: E402
from validate import load_frames  # noqa: E402

FIRES, SILENT, NO_ROWS, NOTHING = "FIRES", "SILENT", "NO ROWS", "NOTHING"
ALREADY_FAILS = "ALREADY FAILS"


def only(config, rule: Rule):
    """The config reduced to one rule, so a trial re-runs just that rule."""
    if rule.kind == "table":
        return dataclasses.replace(config, table_rules=(rule,), column_rules=())
    return dataclasses.replace(config, table_rules=(), column_rules=(rule,))


def fails(report: dict, rule: str, check: str, field: Optional[str] = None) -> bool:
    return any(
        not r["passed"] and r["rule"] == rule and r["check"] == check and (field is None or r["field"] == field)
        for r in report["results"]
    )


def usable_rows(df: pd.DataFrame, columns: Iterable[str], ignore: Iterable) -> pd.Index:
    """Rows where every column holds a value that isn't null, blank or ignored."""
    ok = pd.Series(True, index=df.index)
    ignore = list(ignore or [])
    for col in columns:
        kinds = value_kinds(df[col])
        ok &= kinds != NULL
        ok &= ~df[col].astype(str).str.strip().eq("")
        if ignore:
            ok &= ~df[col].isin(ignore)
    return df.index[ok]


def as_object(df: pd.DataFrame, col: str) -> None:
    df[col] = df[col].astype(object)


# --- column checks -------------------------------------------------------------


def break_column(df: pd.DataFrame, rule: Rule, check: str, col: str) -> Optional[pd.DataFrame]:
    """A copy of df where check fails for col, or None when there are too few rows."""
    if df.empty:
        return None
    broken = df.copy()
    value = rule.checks[check]
    row = broken.index[0]
    if check == "data_type":
        as_object(broken, col)
        broken.loc[row, col] = {"string": 12345, "boolean": "yes", "date": "not a date"}.get(value, "not_a_number")
        if value == "integer":
            broken.loc[row, col] = 1.5
    elif check in ("min_value", "max_value"):
        as_object(broken, col)
        broken.loc[row, col] = value - 1 if check == "min_value" else value + 1
    elif check == "allowed_values":
        as_object(broken, col)
        numbers = [v for v in value if isinstance(v, (int, float)) and not isinstance(v, bool)]
        if any(isinstance(v, str) for v in value):
            broken.loc[row, col] = "__not_an_allowed_value__"
        elif numbers:
            broken.loc[row, col] = max(numbers) + 1000
        else:
            return None
    elif check == "not_null":
        as_object(broken, col)
        broken.loc[row, col] = None
    elif check == "max_null_fraction":
        broken[col] = None
    elif check == "unique":
        if len(broken) < 2:
            return None
        kinds = value_kinds(broken[col])
        as_object(broken, col)
        fresh = "__repeated__" if (kinds == STRING).any() else 987654321
        broken.loc[broken.index[:2], col] = fresh
    else:
        raise ValueError(f"no mutation for column check {check!r}")
    return broken


# --- table checks ---------------------------------------------------------------


def break_expression(df: pd.DataFrame, config, rule: Rule, form: str, label: str, columns: List[str]) -> str:
    """Make one usable row false for the expression's suffix label; FIRES, SILENT or NO ROWS."""
    rows = usable_rows(df, columns, rule.options.get("ignore_values"))
    if len(rows) == 0:
        return NO_ROWS
    for row in rows[:5]:
        for col in columns:
            original = df.loc[row, col]
            number = pd.to_numeric(pd.Series([original]), errors="coerce").iloc[0]
            candidates = ["__mutated__"] if pd.isna(number) else [
                float(number) * 10 + 1000, -(abs(float(number)) * 10 + 1000), 0.0,
            ]
            # Copying another named column's value breaks relations like a != b.
            candidates += [df.loc[row, other] for other in columns if other != col]
            for candidate in candidates:
                broken = df.copy()
                as_object(broken, col)
                broken.loc[row, col] = candidate
                report = validate_frame(broken, only(config, rule), form, coverage=False)
                if fails(report, rule.name, "expression", label):
                    return FIRES
    return SILENT


def table_trials(df: pd.DataFrame, config, rule: Rule, check: str, form: str, baseline: dict
                 ) -> List[Tuple[str, Callable[[], Optional[str]]]]:
    """(label, trial) pairs; a trial returns FIRES, SILENT or NO ROWS."""
    value = rule.checks[check]
    columns = [c for c in df.columns if c != "geometry"]

    def run(broken, field=None):
        if broken is None:
            return NO_ROWS
        report = validate_frame(broken, only(config, rule), form, coverage=False)
        return FIRES if fails(report, rule.name, check, field) else SILENT

    trials = []
    if check == "require_all":
        for entry in value:
            matched = match_entry(entry, columns)
            if matched:
                trials.append((entry, lambda m=matched, e=entry: run(df.drop(columns=m), e)))
    elif check == "require_one_of":
        matched = [c for e in value for c in match_entry(e, columns)]
        if matched:
            trials.append((", ".join(value), lambda: run(df.drop(columns=list(dict.fromkeys(matched))))))
    elif check == "unique_together":
        lookup = {str(c).lower(): c for c in columns}
        keys = [lookup.get(n.lower()) for n in value]
        if all(keys):
            def dup():
                rows = usable_rows(df, keys, rule.options.get("ignore_values"))
                if len(rows) < 2:
                    return NO_ROWS
                broken = df.copy()
                for k in keys:
                    as_object(broken, k)
                broken.loc[rows[1], keys] = broken.loc[rows[0], keys].values
                return run(broken)
            trials.append((", ".join(keys), dup))
    elif check == "distinct":
        matched = list(dict.fromkeys(c for e in value for c in match_entry(e, columns)))
        if len(matched) >= 2:
            def copy_pair(a=matched[0], b=matched[1]):
                min_rows = rule.options.get("min_rows", 3)
                if len(df) < min_rows:
                    return NO_ROWS
                broken = df.copy()
                series = pd.Series(np.arange(1, len(df) + 1, dtype=float), index=df.index)
                broken[a] = series
                broken[b] = series
                return run(broken, f"{a}, {b}")
            trials.append((f"{matched[0]}, {matched[1]}", copy_pair))
    elif check == "expression":
        labels = [r["field"] for r in baseline["results"] if r["rule"] == rule.name and r["check"] == "expression"]
        for label in dict.fromkeys(labels):
            cols = baseline["matches"].get(rule.name, {}).get(label, [])
            if not cols:
                continue
            if fails(baseline, rule.name, "expression", label):
                # Real data already breaks it here, which proves it can fail.
                trials.append((label, lambda: ALREADY_FAILS))
            else:
                trials.append((label, lambda l=label, c=cols: break_expression(df, config, rule, form, l, c)))
    return trials


# --- driver -----------------------------------------------------------------------


def check_form(label: str, df: pd.DataFrame, config, form: str) -> List[str]:
    if df.empty:
        print(f"    {label:6} {NOTHING:8} (the table has no rows)")
        return [f"{label}:empty table={NOTHING}"]
    baseline = validate_frame(df, config, form, coverage=False)
    table_rules, column_rules = config.rules_for(form)
    problems = []

    def show(rule: Rule, check: str, outcome: str, tried: int, silent: List[str], already: int = 0) -> None:
        detail = f" silent on: {', '.join(silent[:6])}" if silent else ""
        if already:
            detail += f" ({already} already fail on real data)"
        print(f"    {label:6} {outcome:8} {rule.name}.{check} ({tried} tried){detail}")
        if outcome != FIRES:
            problems.append(f"{label}:{rule.name}.{check}={outcome}")

    for rule in table_rules:
        for check in rule.checks:
            trials = table_trials(df, config, rule, check, form, baseline)
            outcomes = [(name, trial()) for name, trial in trials]
            silent = [n for n, o in outcomes if o == SILENT]
            if not outcomes:
                outcome = NOTHING
            elif silent:
                outcome = SILENT
            elif all(o == NO_ROWS for _, o in outcomes):
                outcome = NO_ROWS
            else:
                outcome = FIRES
            already = sum(o == ALREADY_FAILS for _, o in outcomes)
            show(rule, check, outcome, len(outcomes), silent, already)

    for rule in column_rules:
        cols = list(dict.fromkeys(c for e in rule.fields for c in baseline["matches"][rule.name].get(e, [])))
        for check in rule.checks:
            silent, no_rows = [], 0
            for col in cols:
                broken = break_column(df, rule, check, col)
                if broken is None:
                    no_rows += 1
                    continue
                report = validate_frame(broken, only(config, rule), form, coverage=False)
                if not fails(report, rule.name, check, col):
                    silent.append(col)
            if not cols:
                outcome = NOTHING
            elif silent:
                outcome = SILENT
            elif no_rows == len(cols):
                outcome = NO_ROWS
            else:
                outcome = FIRES
            show(rule, check, outcome, len(cols), silent)
    return problems


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--configs", help="Comma-separated config stems (default: all)")
    parser.add_argument("--tehsils", help="Comma-separated tehsil folder names (default: all in cache)")
    parser.add_argument("--cache", type=Path, default=DEFAULT_CACHE)
    args = parser.parse_args()

    stems = args.configs.split(",") if args.configs else sorted(p.stem for p in CONFIG_DIR.glob("*.yaml"))
    tehsil_dirs = (
        [args.cache / t for t in args.tehsils.split(",")]
        if args.tehsils
        else sorted(p for p in args.cache.iterdir() if (p / "metadata").is_dir())
    )

    summary = {}
    for stem in stems:
        print(f"== {stem}")
        try:
            config = load_config(CONFIG_DIR / f"{stem}.yaml")
        except ConfigError as exc:
            print("  CONFIG ERROR " + "\n  ".join(exc.problems))
            summary[stem] = ["config error"]
            continue
        problems = []
        for tehsil_dir in tehsil_dirs:
            print(f"  {tehsil_dir.name}")
            try:
                vector_df, excel_df = load_frames(tehsil_dir, stem, config)
            except Exception:
                print("    could not read data:\n" + traceback.format_exc())
                problems.append(f"{tehsil_dir.name}: unreadable data")
                continue
            for form, df in (("vector", vector_df), ("excel", excel_df)):
                if form not in config.forms:
                    continue
                if df is None:
                    print(f"    {form}: no data")
                    continue
                problems += check_form(form, df, config, form)
        summary[stem] = problems

    print("\n== summary (checks that didn't fire on at least one tehsil)")
    for stem, problems in summary.items():
        names = {}
        for p in problems:
            key, _, outcome = p.partition("=")
            names.setdefault(key, set()).add(outcome or "?")
        print(f"  {stem}: " + (", ".join(f"{k}({'/'.join(sorted(v))})" for k, v in names.items()) or "all checks fire"))


if __name__ == "__main__":
    main()
