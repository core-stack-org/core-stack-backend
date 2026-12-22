"""The checks a sanity config can use: one class per config key.

Each check validates its config value (parse, cross_check) and runs on a table
(run), recording results through the run context in run_validation.py.
"""

import ast
import re
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

import numpy as np
import pandas as pd

from .base import (
    BOOLEAN,
    NULL,
    NUMBER,
    STRING,
    Check,
    blank,
    check_field_list,
    check_literal_list,
    describe_kinds,
    in_literals,
    is_number,
    key_strings,
    literal_kind,
    numbers,
    register,
    repeated_counts,
    short_list,
)

DATA_TYPES = ("integer", "numeric", "string", "boolean", "date")


# --- table checks -------------------------------------------------------------


@register
class RequireAll(Check):
    key, kind = "require_all", "table"

    @classmethod
    def parse(cls, value, at, problems):
        check_field_list(value, at, problems)
        return value

    @classmethod
    def run(cls, run, rule, entries):
        run.match_list(rule, entries)
        missing = [e for e in entries if not run.matches[rule.name][e]]
        for entry in missing:
            run.add(rule.name, cls.key, False, entry, message=f"no column matches '{entry}'")
        if not missing:
            run.add(rule.name, cls.key, True, ", ".join(entries))


@register
class RequireOneOf(RequireAll):
    key = "require_one_of"

    @classmethod
    def run(cls, run, rule, entries):
        found = run.match_list(rule, entries)
        run.add(rule.name, cls.key, bool(found), ", ".join(entries),
                message=None if found else f"no column matches any of: {', '.join(entries)}")


@register
class UniqueTogether(Check):
    key, kind, options = "unique_together", "table", ("ignore_values",)

    @classmethod
    def parse(cls, value, at, problems):
        if not isinstance(value, list) or len(value) < 2:
            problems.append(f"{at}: needs a list of two or more exact column names; use the column check 'unique' for one")
            return value
        for entry in value:
            if not isinstance(entry, str) or not entry.strip():
                problems.append(f"{at}: names must be non-empty strings, got {entry!r}")
            elif "*" in entry or "{" in entry:
                problems.append(f"{at}: '{entry}' is a pattern; key columns must be exact names")
        return value

    @classmethod
    def run(cls, run, rule, names):
        record = run.matches.setdefault(rule.name, {})
        cols = []
        for name in names:
            col = run.lookup.get(name.lower())
            record[name] = [str(col)] if col is not None else []
            if col is None:
                run.add(rule.name, cls.key, False, name, message=f"key column '{name}' is missing")
            cols.append(col)
        if any(c is None for c in cols):
            return
        usable = pd.Series(True, index=run.df.index)
        keys = []
        for col in cols:
            kinds = run.kinds(col)
            usable &= kinds != NULL
            usable &= ~in_literals(run.df[col], kinds, rule.options.get("ignore_values"))
            keys.append(key_strings(run.df[col], kinds))
        dup = pd.Series(False, index=run.df.index)
        dup[usable] = pd.concat(keys, axis=1)[usable].duplicated(keep=False).to_numpy()
        field = ", ".join(str(c) for c in cols)
        if dup.any():
            shown = run.df.loc[dup, cols].astype(str).agg(" / ".join, axis=1)
            run.add(rule.name, cls.key, False, field, mask=dup,
                    message=repeated_counts(shown, "keys"), columns=cols)
        else:
            run.add(rule.name, cls.key, True, field)


@register
class Distinct(RequireAll):
    key, options = "distinct", ("min_rows",)

    @classmethod
    def run(cls, run, rule, entries):
        cols = run.match_list(rule, entries)
        if len(cols) < 2:
            run.add(rule.name, cls.key, False, ", ".join(entries),
                    message=f"needs two or more matching columns, found {len(cols)}")
            return
        min_rows = rule.options.get("min_rows", 3)
        identical = []
        for i, left in enumerate(cols):
            a = run.df[left]
            for right in cols[i + 1:]:
                b = run.df[right]
                both = a.notna() & b.notna()
                informative = both & ~((a == 0) & (b == 0))
                if both.any() and informative.sum() >= min_rows and (a[both] == b[both]).all():
                    identical.append((left, right, both))
        for left, right, both in identical:
            run.add(rule.name, cls.key, False, f"{left}, {right}", count=int(both.sum()),
                    message="the two columns hold the same value in every row")
        if not identical:
            run.add(rule.name, cls.key, True, ", ".join(str(c) for c in cols))


# Expressions are evaluated by pandas (DataFrame.eval) on the named columns as
# typed. A column name may carry {year}, {yy} or {date}; the rule then runs once
# per suffix found among the columns.
PLACEHOLDERS = {"year": r"(\d{4})", "yy": r"(\d{2})", "date": r"(\d{4}-\d{2}-\d{2})"}
PLACEHOLDER = re.compile(r"\{([^{}]*)\}")
# String literals (left alone), backticked names, and bare names with placeholders.
_TOKEN = re.compile(r"""(?P<string>'[^']*'|"[^"]*")|`(?P<backtick>[^`]*)`"""
                    r"""|(?P<placeholder>[A-Za-z0-9_]*(?:\{[^{}\s]*\}[A-Za-z0-9_]*)+)""")


@dataclass(frozen=True)
class Expression:
    source: str
    template: str  # the expression with column name i written as __c{i}__
    names: Tuple[str, ...]  # column names as written, placeholders included
    placeholders: Tuple[str, ...]  # placeholder sequence shared by placeholder names

    def names_for(self, suffix: Tuple[str, ...]) -> List[str]:
        return [fill_placeholders(name, suffix) for name in self.names]


def fill_placeholders(name: str, suffix: Tuple[str, ...]) -> str:
    values = iter(suffix)
    return PLACEHOLDER.sub(lambda m: next(values), name) if suffix and PLACEHOLDER.search(name) else name


def placeholder_regex(name: str) -> "re.Pattern":
    parts, pos = [], 0
    for m in PLACEHOLDER.finditer(name):
        parts += [re.escape(name[pos:m.start()]), PLACEHOLDERS[m.group(1)]]
        pos = m.end()
    parts.append(re.escape(name[pos:]))
    return re.compile("^" + "".join(parts) + "$", re.IGNORECASE)


def parse_expression(source: str) -> Expression:
    """Raises ValueError for bad syntax, no column name or bad placeholders."""
    names: List[str] = []

    def slot(name: str) -> str:
        if not name.strip():
            raise ValueError("empty column name in backticks")
        if name not in names:
            names.append(name)
        return f"__c{names.index(name)}__"

    def token(m):
        return m.group(0) if m.lastgroup == "string" else slot(m.group(m.lastgroup))

    text = " ".join(_TOKEN.sub(token, source).splitlines())
    try:
        tree = ast.parse(text, mode="eval")
    except SyntaxError as exc:
        raise ValueError(f"not valid Python syntax: {exc.msg}") from None
    # The remaining bare names are columns too, except function names. ast
    # offsets count UTF-8 bytes.
    called = {id(n.func) for n in ast.walk(tree) if isinstance(n, ast.Call)}
    bare = [n for n in ast.walk(tree) if isinstance(n, ast.Name) and id(n) not in called and not n.id.startswith("__c")]
    raw = text.encode()
    for node in sorted(bare, key=lambda n: n.col_offset, reverse=True):
        raw = raw[:node.col_offset] + slot(node.id).encode() + raw[node.end_col_offset:]
    text = raw.decode()
    # Number the names in the order they appear.
    order = list(dict.fromkeys(int(i) for i in re.findall(r"__c(\d+)__", text)))
    text = re.sub(r"__c(\d+)__", lambda m: f"__c{order.index(int(m.group(1)))}__", text)
    names = [names[i] for i in order]
    if not names:
        raise ValueError("names no column")

    sequences = set()
    for name in names:
        found = tuple(PLACEHOLDER.findall(name))
        unknown = [p for p in found if p not in PLACEHOLDERS]
        if unknown:
            raise ValueError(f"unknown placeholder {{{unknown[0]}}} in '{name}'; use {{year}}, {{yy}} or {{date}}")
        if found:
            sequences.add(found)
    if len(sequences) > 1:
        raise ValueError(
            "every column name with placeholders must use the same placeholders in the same order, got "
            + "; ".join("".join("{" + p + "}" for p in s) for s in sorted(sequences))
        )
    return Expression(source, text, tuple(names), next(iter(sequences)) if sequences else ())


@register
class ExpressionCheck(Check):
    key, kind, options = "expression", "table", ("ignore_values", "suffix_min", "suffix_max")

    @classmethod
    def parse(cls, value, at, problems):
        if not isinstance(value, str) or not value.strip():
            problems.append(f"{at}: must be a non-empty string")
            return value
        try:
            return parse_expression(value)
        except ValueError as exc:
            problems.append(f"{at}: {exc}")
            return value

    @classmethod
    def cross_check(cls, checks, options, where, problems):
        expr = checks["expression"]
        if isinstance(expr, Expression) and ("suffix_min" in options or "suffix_max" in options):
            if "year" not in expr.placeholders:
                problems.append(f"{where}: suffix_min and suffix_max need a {{year}} in the expression's column names")

    @classmethod
    def suffixes(cls, run, rule, expr) -> List[Tuple[str, ...]]:
        found = set()
        for name in expr.names:
            if PLACEHOLDER.search(name):
                regex = placeholder_regex(name)
                found |= {m.groups() for m in map(regex.match, map(str, run.columns)) if m}
        lo, hi = rule.options.get("suffix_min"), rule.options.get("suffix_max")
        years = [i for i, p in enumerate(expr.placeholders) if p == "year"]
        return sorted(
            s for s in found
            if all((lo is None or int(s[i]) >= lo) and (hi is None or int(s[i]) <= hi) for i in years)
        )

    @classmethod
    def run(cls, run, rule, expr):
        suffixes = [()]
        if expr.placeholders:
            suffixes = cls.suffixes(run, rule, expr)
            if not suffixes:
                within = " within suffix_min/suffix_max" if {"suffix_min", "suffix_max"} & set(rule.options) else ""
                patterns = [n for n in expr.names if PLACEHOLDER.search(n)]
                run.add(rule.name, cls.key, False, expr.source, message="no column matches " + ", ".join(patterns) + within)
                return
        ignore = rule.options.get("ignore_values")
        for suffix in suffixes:
            label = "-".join(suffix) if suffix else "expression"
            names = expr.names_for(suffix)
            missing = [n for n in names if n.lower() not in run.lookup]
            run.matches.setdefault(rule.name, {})[label] = [str(run.lookup[n.lower()]) for n in names if n.lower() in run.lookup]
            if missing:
                run.add(rule.name, cls.key, False, label,
                        message=f"no column named {', '.join(missing)}" + (f" for suffix {label}" if suffix else ""))
                continue
            cols = [run.lookup[n.lower()] for n in names]
            usable = pd.Series(True, index=run.df.index)
            for col in cols:
                kinds = run.kinds(col)
                usable &= (kinds != NULL) & ~in_literals(run.df[col], kinds, ignore)
            shown = expr.source
            for name, filled in zip(expr.names, names):
                shown = shown.replace(name, filled)
            data = pd.DataFrame({f"__c{i}__": run.df[col] for i, col in enumerate(cols)}, index=run.df.index)
            try:
                outcome = data.eval(expr.template, engine="python")
                if not isinstance(outcome, pd.Series):
                    raise TypeError("the expression doesn't give a value per row")
                checked = outcome[usable]
                if not (pd.api.types.is_bool_dtype(checked) or checked.map(lambda v: isinstance(v, (bool, np.bool_))).all()):
                    raise TypeError("the expression doesn't give true or false for each row")
            except Exception as exc:
                run.add(rule.name, cls.key, False, label, count=int(usable.sum()),
                        message=f"can't be evaluated ({exc}): {shown}")
                continue
            invalid = usable & ~outcome.eq(True)
            run.add(rule.name, cls.key, not invalid.any(), label, mask=invalid,
                    message=f"{int(invalid.sum())} rows make it false: {shown}", columns=cols)


# --- column checks ------------------------------------------------------------

# ISO 8601: a date, optionally a time after "T" or a space, and an offset.
ISO_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d{1,9})?)?(?:Z|[+-]\d{2}:?\d{2})?)?$")


def _is_date_text(text: str, formats: Optional[List[str]]) -> bool:
    if formats:
        for fmt in formats:
            try:
                datetime.strptime(text, fmt)
                return True
            except ValueError:
                continue
        return False
    if not ISO_DATE.match(text):
        return False
    try:  # a real calendar date, not 2017-02-30
        datetime.strptime(text[:10], "%Y-%m-%d")
        return True
    except ValueError:
        return False


def _dates_ok(series: pd.Series, kinds: pd.Series, formats: Optional[List[str]]) -> pd.Series:
    """True where a value is a datetime, or text in one of formats (ISO 8601 without formats)."""
    if pd.api.types.is_datetime64_any_dtype(series):
        return pd.Series(True, index=series.index)
    ok = series.map(lambda v: isinstance(v, (datetime, np.datetime64, pd.Timestamp))).astype(bool)
    strings = kinds == STRING
    if strings.any():
        cache: Dict[str, bool] = {}

        def check(text: str) -> bool:
            if text not in cache:
                cache[text] = _is_date_text(text.strip(), formats)
            return cache[text]

        ok[strings] = series[strings].map(check).to_numpy(dtype=bool)
    return ok.astype(bool)


@register
class DataType(Check):
    key, kind, options = "data_type", "column", ("date_formats",)

    @classmethod
    def parse(cls, value, at, problems):
        if value not in DATA_TYPES:
            problems.append(f"{at}: must be one of {', '.join(DATA_TYPES)}, got {value!r}")
        return value

    @classmethod
    def run(cls, run, rule, value, col):
        series, kinds = run.df[col], run.kinds(col)
        if value == "numeric":
            ok = kinds == NUMBER
        elif value == "integer":
            nums = numbers(series, kinds)
            ok = (kinds == NUMBER) & np.isfinite(nums) & (nums % 1 == 0)
        elif value == "string":
            ok = kinds == STRING
        elif value == "date":
            ok = _dates_ok(series, kinds, rule.options.get("date_formats"))
        else:
            ok = kinds == BOOLEAN
        bad = (kinds != NULL) & ~ok
        found = describe_kinds(kinds[bad])
        fractions = int((bad & (kinds == NUMBER)).sum()) if value == "integer" else 0
        if fractions:
            rest = describe_kinds(kinds[bad & (kinds != NUMBER)])
            found = ", ".join(p for p in (f"{fractions} number{'s' if fractions != 1 else ''} with a fraction", rest) if p)
        formats = rule.options.get("date_formats")
        expected = (f"dates in {short_list(formats)}" if formats else "ISO 8601 dates") if value == "date" else value
        run.add(rule.name, cls.key, not bad.any(), str(col), mask=bad,
                message=f"values that aren't {expected} (found: {found})", columns=[col])


@register
class MinValue(Check):
    key, kind, options = "min_value", "column", ("ignore_values",)
    word = "below"

    @classmethod
    def parse(cls, value, at, problems):
        if not is_number(value):
            problems.append(f"{at}: must be a number, got {value!r}")
        return value

    @classmethod
    def cross_check(cls, checks, options, where, problems):
        if cls.key == "max_value" and "min_value" in checks:
            return  # reported once, by min_value
        data_type = checks.get("data_type")
        if data_type in ("string", "boolean", "date"):
            problems.append(f"{where}: min_value/max_value can't apply to data_type {data_type}")
        low, high = checks.get("min_value"), checks.get("max_value")
        if is_number(low) and is_number(high) and low > high:
            problems.append(f"{where}: min_value {low} is above max_value {high}")

    @classmethod
    def run(cls, run, rule, value, col):
        # A bound is invalid for a value that isn't a number, so it fails.
        series, kinds = run.df[col], run.kinds(col)
        usable = (kinds != NULL) & ~in_literals(series, kinds, rule.options.get("ignore_values"))
        nums = numbers(series, kinds)
        not_number = usable & (kinds != NUMBER)
        outside = usable & (kinds == NUMBER) & ((nums < value) if cls.word == "below" else (nums > value))
        parts = []
        if outside.any():
            n = int(outside.sum())
            parts.append(f"{n} value{'s' if n != 1 else ''} {cls.word} {value}")
        if not_number.any():
            parts.append(f"{cls.key} is invalid for {describe_kinds(kinds[not_number])}")
        bad = not_number | outside
        run.add(rule.name, cls.key, not bad.any(), str(col), mask=bad, message="; ".join(parts), columns=[col])


@register
class MaxValue(MinValue):
    key, word = "max_value", "above"


@register
class AllowedValues(Check):
    key, kind = "allowed_values", "column"

    @classmethod
    def parse(cls, value, at, problems):
        check_literal_list(value, at, problems)
        return value

    @classmethod
    def cross_check(cls, checks, options, where, problems):
        data_type = checks.get("data_type")
        if data_type in DATA_TYPES and isinstance(checks["allowed_values"], list):
            want = {"integer": "number", "numeric": "number", "string": "string", "boolean": "boolean",
                    "date": "string"}[data_type]
            wrong = [v for v in checks["allowed_values"] if literal_kind(v) != want]
            if wrong:
                problems.append(f"{where}: allowed_values {wrong!r} don't match data_type {data_type}")

    @classmethod
    def run(cls, run, rule, value, col):
        series, kinds = run.df[col], run.kinds(col)
        bad = (kinds != NULL) & ~in_literals(series, kinds, value)
        run.add(rule.name, cls.key, not bad.any(), str(col), mask=bad,
                message=f"values outside {short_list(value)} (found: {describe_kinds(kinds[bad])})", columns=[col])


@register
class NotNull(Check):
    key, kind, options = "not_null", "column", ("allow_empty_strings",)

    @classmethod
    def parse(cls, value, at, problems):
        if value is not True:
            problems.append(f"{at}: the only allowed value is true; remove the key instead")
        return value

    @classmethod
    def run(cls, run, rule, value, col):
        series, kinds = run.df[col], run.kinds(col)
        allow_blank = bool(rule.options.get("allow_empty_strings", False))
        bad = (kinds == NULL) | (blank(series, kinds) if not allow_blank else False)
        run.add(rule.name, cls.key, not bad.any(), str(col), mask=bad,
                message="null values" if allow_blank else "null or blank values", columns=[col])


@register
class MaxNullFraction(Check):
    key, kind, options = "max_null_fraction", "column", ("ignore_values", "allow_empty_strings")

    @classmethod
    def parse(cls, value, at, problems):
        if not is_number(value) or not 0 <= value <= 1:
            problems.append(f"{at}: must be a fraction from 0 to 1, got {value!r}")
        return value

    @classmethod
    def cross_check(cls, checks, options, where, problems):
        if "not_null" in checks:
            problems.append(f"{where}: use either not_null or max_null_fraction, not both")

    @classmethod
    def run(cls, run, rule, value, col):
        series, kinds = run.df[col], run.kinds(col)
        missing = (kinds == NULL) | in_literals(series, kinds, rule.options.get("ignore_values"))
        if not rule.options.get("allow_empty_strings", False):
            missing |= blank(series, kinds)
        share = float(missing.mean()) if len(series) else 0.0
        run.add(rule.name, cls.key, share <= value, str(col), count=int(missing.sum()),
                message=f"{share:.0%} of rows are null, blank or ignored (limit {value:.0%})")


@register
class Unique(NotNull):
    key, options = "unique", ("ignore_values",)

    @classmethod
    def run(cls, run, rule, value, col):
        series, kinds = run.df[col], run.kinds(col)
        usable = (kinds != NULL) & ~in_literals(series, kinds, rule.options.get("ignore_values"))
        bad = usable & key_strings(series, kinds).where(usable).duplicated(keep=False)
        run.add(rule.name, cls.key, not bad.any(), str(col), mask=bad,
                message=repeated_counts(series[bad].astype(str)), columns=[col])
