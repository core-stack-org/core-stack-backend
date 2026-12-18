"""Run a sanity Config (see schema.py and README.md) against one table.

The table is a pandas/geopandas DataFrame: the vector layer's attribute table
or one Excel sheet. validate_frame() returns a report dict:

  status     "PASSED" or "FAILED"
  results    one entry per check outcome; failures are per column (or per
             suffix, pair or key), passes are one entry per check
  errors     the failed results
  matches    for every rule, the columns each field list entry matched
  uncovered  columns no column rule matched (a coverage failure)

Check ids are "<layer_name>.<form>.<rule name>.<check>".
"""

import re
from datetime import datetime
from typing import Any, Dict, Iterable, List, Optional, Tuple

import numpy as np
import pandas as pd

try:
    from .schema import PLACEHOLDER, Config, Expression, Rule, placeholder_regex
except ImportError:
    from schema import PLACEHOLDER, Config, Expression, Rule, placeholder_regex

# Columns used to report which rows failed, matched case-insensitively, first
# match wins.
ID_COLUMNS = (
    "uid",
    "mws uid",
    "mws_id",
    "vill_id",
    "village_id",
    "asset_id",
    "pc11_village_id",
    "objectid",
)

NULL, BOOLEAN, NUMBER, STRING, OTHER = "null", "boolean", "number", "string", "other"
# Failing rows shown per result, with their values.
MAX_REPORTED_ROWS = 5


def _plain(value: Any) -> Any:
    """A value as plain Python for reports (numpy scalars, NaN -> None)."""
    if isinstance(value, np.generic):
        value = value.item()
    if isinstance(value, float) and value != value:
        return None
    if isinstance(value, (pd.Timestamp, np.datetime64)):
        return str(value)
    return value


def _describe_kinds(kinds: pd.Series, extra: Optional[pd.Series] = None) -> str:
    """e.g. "2 strings, 1 boolean" for the kinds of the failing values."""
    names = {STRING: "string", NUMBER: "number", BOOLEAN: "boolean", OTHER: "other value"}
    counts = kinds.value_counts()
    parts = [f"{n} {names.get(k, k)}{'s' if n != 1 else ''}" for k, n in counts.items()]
    return ", ".join(parts)


def _short_list(values: List[Any], limit: int = 8) -> str:
    shown = ", ".join(repr(v) for v in values[:limit])
    return f"[{shown}{', ...' if len(values) > limit else ''}]"


# --- value classification ----------------------------------------------------


def _kind_of(value: Any) -> str:
    if value is None:
        return NULL
    if isinstance(value, (bool, np.bool_)):
        return BOOLEAN
    if isinstance(value, (int, float, np.integer, np.floating)):
        return NULL if value != value else NUMBER  # NaN
    if isinstance(value, str):
        return STRING
    if isinstance(value, (list, tuple, dict, set, np.ndarray)):
        return OTHER
    try:
        if pd.isna(value):
            return NULL
    except (TypeError, ValueError):
        pass
    return OTHER


def value_kinds(series: pd.Series) -> pd.Series:
    """Classify each value as null, boolean, number, string or other."""
    if pd.api.types.is_bool_dtype(series) and not series.isna().any():
        return pd.Series(BOOLEAN, index=series.index)
    if pd.api.types.is_numeric_dtype(series) and not pd.api.types.is_bool_dtype(series):
        return pd.Series(np.where(series.isna(), NULL, NUMBER), index=series.index)
    if pd.api.types.is_datetime64_any_dtype(series):
        return pd.Series(np.where(series.isna(), NULL, OTHER), index=series.index)
    return series.map(_kind_of)


def _numbers(series: pd.Series, kinds: pd.Series) -> pd.Series:
    """Numeric value of each number; NaN for everything else."""
    return pd.to_numeric(series.where(kinds == NUMBER), errors="coerce").astype(float)


def _blank(series: pd.Series, kinds: pd.Series) -> pd.Series:
    strings = kinds == STRING
    blank = pd.Series(False, index=series.index)
    if strings.any():
        blank[strings] = series[strings].astype(str).str.strip().eq("").to_numpy(dtype=bool)
    return blank


def _in_literals(series: pd.Series, kinds: pd.Series, literals: Iterable[Any]) -> pd.Series:
    """True where a value equals one of the literals, comparing like with like."""
    mask = pd.Series(False, index=series.index)
    literals = list(literals or [])
    numbers = [float(v) for v in literals if _kind_of(v) == NUMBER]
    strings = [v for v in literals if _kind_of(v) == STRING]
    booleans = [bool(v) for v in literals if _kind_of(v) == BOOLEAN]
    if numbers:
        mask |= _numbers(series, kinds).isin(numbers)
    if strings:
        mask |= (kinds == STRING) & series.where(kinds == STRING).isin(strings)
    if booleans:
        is_bool = kinds == BOOLEAN
        mask |= is_bool & series.where(is_bool).map(lambda v: bool(v) in booleans if v is not None else False).astype(bool)
    return mask


# ISO 8601: a date, optionally a time after "T" or a space, and an offset.
ISO_DATE = re.compile(
    r"^\d{4}-\d{2}-\d{2}"
    r"(?:[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d{1,9})?)?(?:Z|[+-]\d{2}:?\d{2})?)?$"
)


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
    """
    True where a value is a date: a datetime value, or text in one of formats
    (strptime) or, without formats, in ISO 8601.
    """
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


def _key_strings(series: pd.Series, kinds: pd.Series) -> pd.Series:
    """Hashable text key per value, equal for equal values (1 and 1.0 alike)."""
    numbers = _numbers(series, kinds)
    text = series.map(repr)
    text[kinds == NUMBER] = numbers[kinds == NUMBER].map(repr)
    return kinds + ":" + text


# --- matching ----------------------------------------------------------------


def glob_regex(entry: str):
    """Whole-name, case-insensitive match; '*' is one or more characters."""
    import re

    parts = entry.split("*")
    return re.compile("^" + ".+".join(re.escape(p) for p in parts) + "$", re.IGNORECASE | re.DOTALL)


def match_entry(entry: str, columns: List[str]) -> List[str]:
    regex = glob_regex(entry)
    return [c for c in columns if regex.match(str(c))]


def id_column(df: pd.DataFrame) -> Optional[str]:
    lookup = {str(c).lower(): c for c in df.columns}
    for name in ID_COLUMNS:
        if name in lookup:
            return lookup[name]
    return None


def _geometry_column(df: pd.DataFrame) -> Optional[str]:
    name = getattr(df, "_geometry_column_name", None)
    if name in df.columns:
        return name
    return "geometry" if "geometry" in df.columns else None


# --- the run ------------------------------------------------------------------


class _Run:
    def __init__(self, df: pd.DataFrame, config: Config, form: str):
        self.df = df
        self.config = config
        self.form = form
        self.columns = [c for c in df.columns if c != _geometry_column(df)]
        self.id_col = id_column(df)
        self.results: List[Dict[str, Any]] = []
        self.matches: Dict[str, Dict[str, List[str]]] = {}
        self._kinds: Dict[str, pd.Series] = {}
        self._numeric: Dict[Tuple[str, Tuple[str, ...]], Optional[pd.Series]] = {}
        self._ignored: Dict[Tuple[str, Tuple[str, ...]], pd.Series] = {}

    def kinds(self, column: str) -> pd.Series:
        if column not in self._kinds:
            self._kinds[column] = value_kinds(self.df[column])
        return self._kinds[column]

    def numeric(self, column: str, skip_literals: Iterable[Any] = ()) -> Optional[pd.Series]:
        """
        The column as numbers (numeric text converted), or None if it isn't all
        numbers. Values equal to skip_literals (sentinels such as "NA") are set
        aside first and become NaN.
        """
        skip_literals = list(skip_literals or ())
        key = (column, tuple(map(repr, skip_literals)))
        if key not in self._numeric:
            kinds = self.kinds(column)
            skip = _in_literals(self.df[column], kinds, skip_literals) if skip_literals else None
            self._numeric[key] = _as_numbers(self.df[column], kinds, skip)
        return self._numeric[key]

    def ignored(self, column: str, literals: List[Any]) -> pd.Series:
        """Rows whose value is one of the literals; numeric text matches numbers."""
        key = (column, tuple(map(repr, literals)))
        if key not in self._ignored:
            mask = _in_literals(self.df[column], self.kinds(column), literals)
            numbers = [float(v) for v in literals if _kind_of(v) == NUMBER]
            converted = self.numeric(column, literals)
            if numbers and converted is not None:
                mask = mask | converted.isin(numbers)
            self._ignored[key] = mask
        return self._ignored[key]

    def ids(self, mask: pd.Series) -> List[Any]:
        if self.id_col is None:
            return []
        return self.df.loc[mask, self.id_col].tolist()

    def rows(self, mask: pd.Series, columns: List[str]) -> List[Dict[str, Any]]:
        """
        The first failing rows: each row's id (or its 1-based row number when
        the table has no id column) and the offending value, or the values of
        every named column for multi-column checks.
        """
        picked = self.df.loc[mask].head(MAX_REPORTED_ROWS)
        out = []
        for position, (label, row) in zip(np.flatnonzero(mask.to_numpy())[:MAX_REPORTED_ROWS], picked.iterrows()):
            entry = {"row": _plain(row[self.id_col]) if self.id_col is not None else f"row {position + 1}"}
            if len(columns) == 1:
                entry["value"] = _plain(row[columns[0]])
            else:
                entry["values"] = {str(c): _plain(row[c]) for c in columns}
            out.append(entry)
        return out

    def add(self, rule: str, check: str, passed: bool, field: str = "", mask: Optional[pd.Series] = None,
            count: Optional[int] = None, message: Optional[str] = None,
            columns: Optional[List[str]] = None) -> None:
        invalid = int(mask.sum()) if mask is not None else (count or (0 if passed else 1))
        failing = not passed and mask is not None
        self.results.append(
            {
                "id": f"{self.config.layer_name}.{self.form}.{rule}.{check}",
                "rule": rule,
                "check": check,
                "passed": passed,
                "field": field,
                "invalid_count": 0 if passed else invalid,
                "invalid_ids": self.ids(mask) if failing else [],
                "invalid_rows": self.rows(mask, columns or []) if failing and columns else [],
                "message": None if passed else message,
            }
        )

    def match_list(self, rule: Rule, entries: Iterable[str]) -> List[str]:
        found: List[str] = []
        record = self.matches.setdefault(rule.name, {})
        for entry in entries:
            cols = match_entry(entry, self.columns)
            record[entry] = [str(c) for c in cols]
            found.extend(c for c in cols if c not in found)
        return found


def _examples(values: pd.Series, n: int = 3) -> str:
    shown = [repr(v) for v in values.head(n).tolist()]
    return ", ".join(shown)


# --- table checks -------------------------------------------------------------


def _require_all(run: _Run, rule: Rule, entries: List[str]) -> None:
    run.match_list(rule, entries)
    missing = [e for e in entries if not run.matches[rule.name][e]]
    for entry in missing:
        run.add(rule.name, "require_all", False, entry, message=f"no column matches '{entry}'")
    if not missing:
        run.add(rule.name, "require_all", True, ", ".join(entries))


def _require_one_of(run: _Run, rule: Rule, entries: List[str]) -> None:
    found = run.match_list(rule, entries)
    run.add(rule.name, "require_one_of", bool(found), ", ".join(entries),
            message=None if found else f"no column matches any of: {', '.join(entries)}")


def _unique_together(run: _Run, rule: Rule, names: List[str]) -> None:
    lookup = {str(c).lower(): c for c in run.columns}
    record = run.matches.setdefault(rule.name, {})
    cols = []
    for name in names:
        col = lookup.get(name.lower())
        record[name] = [str(col)] if col is not None else []
        if col is None:
            run.add(rule.name, "unique_together", False, name, message=f"key column '{name}' is missing")
        cols.append(col)
    if any(c is None for c in cols):
        return
    usable = pd.Series(True, index=run.df.index)
    keys = []
    for col in cols:
        kinds = run.kinds(col)
        usable &= kinds != NULL
        usable &= ~_in_literals(run.df[col], kinds, rule.options.get("ignore_values"))
        keys.append(_key_strings(run.df[col], kinds))
    key_frame = pd.concat(keys, axis=1)
    dup = pd.Series(False, index=run.df.index)
    dup[usable] = key_frame[usable].duplicated(keep=False).to_numpy()
    field = ", ".join(str(c) for c in cols)
    if dup.any():
        shown = run.df.loc[dup, cols].astype(str).agg(" / ".join, axis=1).value_counts().head(5)
        run.add(rule.name, "unique_together", False, field, mask=dup,
                message="repeated keys (count): " + ", ".join(f"{k} ({n})" for k, n in shown.items()),
                columns=cols)
    else:
        run.add(rule.name, "unique_together", True, field)


def _distinct(run: _Run, rule: Rule, entries: List[str]) -> None:
    cols = run.match_list(rule, entries)
    field = ", ".join(entries)
    if len(cols) < 2:
        run.add(rule.name, "distinct", False, field,
                message=f"needs two or more matching columns, found {len(cols)}")
        return
    min_rows = rule.options.get("min_rows", 3)
    identical = []
    for i, left in enumerate(cols):
        a = run.df[left]
        for right in cols[i + 1:]:
            b = run.df[right]
            both = a.notna() & b.notna()
            if not both.any():
                continue
            zero = (a == 0) & (b == 0)
            informative = both & ~zero
            if informative.sum() >= min_rows and (a[both] == b[both]).all():
                identical.append((left, right, both))
    for left, right, both in identical:
        run.add(rule.name, "distinct", False, f"{left}, {right}", count=int(both.sum()),
                message="the two columns hold the same value in every row")
    if not identical:
        run.add(rule.name, "distinct", True, ", ".join(str(c) for c in cols))


# Numeric text: a plain decimal number. "1_000", "inf" and "nan" aren't, and
# text with a leading zero ("09") is a code.
NUMERIC_TEXT = re.compile(r"^[+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?$")
CODE_TEXT = re.compile(r"^[+-]?0\d")


def _text_numbers(text: pd.Series) -> pd.Series:
    """Each stripped text value as a number, or NaN when it isn't numeric text."""
    ok = text.str.fullmatch(NUMERIC_TEXT).fillna(False).astype(bool) & ~text.str.match(CODE_TEXT).fillna(False).astype(bool)
    return pd.to_numeric(text.where(ok), errors="coerce").astype(float)


def _each_number(series: pd.Series, kinds: pd.Series) -> pd.Series:
    """Numbers as they are, numeric text converted; NaN for everything else."""
    out = _numbers(series, kinds)
    strings = kinds == STRING
    if strings.any():
        out[strings] = _text_numbers(series[strings].astype(str).str.strip())
    return out


def _as_numbers(series: pd.Series, kinds: pd.Series, skip: Optional[pd.Series] = None) -> Optional[pd.Series]:
    """
    The column as numbers when every non-null value outside skip (e.g. an
    ignored "NA") is a number or numeric text, else None. Skipped rows become
    NaN. Text with a leading zero ("09") is a code, not a number.
    """
    if pd.api.types.is_bool_dtype(series) or pd.api.types.is_datetime64_any_dtype(series):
        return None
    if pd.api.types.is_numeric_dtype(series):
        return series
    present = kinds != NULL
    if skip is not None:
        present &= ~skip
    if not present.any():
        # Nothing but nulls and sentinels: no value to check, nothing to compare.
        return pd.Series(np.nan, index=series.index)
    if (kinds[present] == BOOLEAN).any():
        return None
    numbers = _text_numbers(series[present].astype(str).str.strip())
    if numbers.isna().any():
        return None
    out = pd.Series(np.nan, index=series.index)
    out[present] = numbers
    return out


def _suffixes(run: _Run, rule: Rule, expr: Expression) -> List[Tuple[str, ...]]:
    found = set()
    for name in expr.names:
        if not PLACEHOLDER.search(name):
            continue
        regex = placeholder_regex(name)
        for col in run.columns:
            m = regex.match(str(col))
            if m:
                found.add(m.groups())
    lo, hi = rule.options.get("suffix_min"), rule.options.get("suffix_max")
    years = [i for i, p in enumerate(expr.placeholders) if p == "year"]

    def in_range(suffix):
        return all(
            (lo is None or int(suffix[i]) >= lo) and (hi is None or int(suffix[i]) <= hi)
            for i in years
        )

    return sorted(s for s in found if in_range(s))


def _expression(run: _Run, rule: Rule, expr: Expression) -> None:
    lookup = {str(c).lower(): c for c in run.columns}
    if expr.placeholders:
        suffixes = _suffixes(run, rule, expr)
        if not suffixes:
            patterns = [n for n in expr.names if PLACEHOLDER.search(n)]
            run.add(rule.name, "expression", False, expr.source,
                    message="no column matches " + ", ".join(patterns)
                    + (" within suffix_min/suffix_max" if "suffix_min" in rule.options or "suffix_max" in rule.options else ""))
            return
    else:
        suffixes = [()]

    ignore = rule.options.get("ignore_values")
    for suffix in suffixes:
        label = "-".join(suffix) if suffix else "expression"
        names = expr.names_for(suffix)
        missing = [n for n in names if n.lower() not in lookup]
        run.matches.setdefault(rule.name, {})[label] = [str(lookup[n.lower()]) for n in names if n.lower() in lookup]
        if missing:
            run.add(rule.name, "expression", False, label,
                    message=f"no column named {', '.join(missing)}" + (f" for suffix {label}" if suffix else ""))
            continue
        cols = [lookup[n.lower()] for n in names]
        numbers = {i: run.numeric(col, ignore or ()) for i, col in enumerate(cols)}
        as_number = {i for i in expr.numeric_slots if numbers[i] is not None}
        for group in expr.compared_groups:
            if all(numbers[i] is not None for i in group):
                as_number |= group
        usable = pd.Series(True, index=run.df.index)
        for col in cols:
            usable &= run.kinds(col) != NULL
            if ignore:
                usable &= ~run.ignored(col, ignore)
        frame = {}
        broken = pd.Series(False, index=run.df.index)
        not_numbers = []
        for i, col in enumerate(cols):
            if i in as_number:
                frame[f"_c{i}"] = numbers[i]
            elif i in expr.numeric_slots:
                # Used as a number but not all numbers: convert what converts,
                # and the rest can't be evaluated.
                converted = _each_number(run.df[col], run.kinds(col))
                bad = usable & converted.isna()
                if bad.any():
                    not_numbers.append(str(col))
                broken |= bad
                frame[f"_c{i}"] = converted
            else:
                frame[f"_c{i}"] = run.df[col]
        text = expr.render([f"_c{i}" for i in range(len(names))])
        data = pd.DataFrame(frame, index=run.df.index)
        shown = expr.source if not suffix else _fill_source(expr, suffix)
        problem = f"not a number in {', '.join(not_numbers)}" if not_numbers else None
        outcome, _ = _evaluate(data, text, usable & ~broken)
        if outcome is None:
            numeric_cols = [f"_c{i}" for i in range(len(names))
                            if i in expr.numeric_slots or any(i in g for g in expr.compared_groups)]
            outcome, more, row_problem = _evaluate_rows(data, text, usable & ~broken, numeric_cols)
            broken |= more
            problem = problem or row_problem
        if broken.any():
            run.add(rule.name, "expression", False, label, mask=broken,
                    message=f"{int(broken.sum())} rows can't be evaluated ({problem}): {shown}",
                    columns=cols)
        invalid = usable & ~broken & ~outcome.eq(True)
        if not broken.any() or invalid.any():
            run.add(rule.name, "expression", not invalid.any(), label, mask=invalid,
                    message=f"{int(invalid.sum())} rows make it false: {shown}", columns=cols)


def _is_bool(value: Any) -> bool:
    return isinstance(value, (bool, np.bool_))


def _evaluate(data: pd.DataFrame, text: str, usable: pd.Series):
    """Evaluate on the whole frame. Returns (outcome, None) or (None, problem)."""
    try:
        outcome = data.eval(text, engine="python")
    except Exception as exc:
        return None, str(exc)
    if not isinstance(outcome, pd.Series):
        return None, "the expression doesn't give a value per row"
    checked = outcome[usable]
    if not (pd.api.types.is_bool_dtype(checked) or checked.map(_is_bool).all()):
        return None, "the expression doesn't give true or false for each row"
    return outcome, None


def _row_number(value: Any) -> Any:
    """Numeric text as a number (not codes like "09"); anything else unchanged."""
    if isinstance(value, str):
        number = _text_numbers(pd.Series([value.strip()])).iloc[0]
        return value if pd.isna(number) else float(number)
    return value


def _evaluate_rows(data: pd.DataFrame, text: str, usable: pd.Series, numeric_cols: List[str]):
    """
    Evaluate usable rows one at a time, after a whole-frame evaluation failed.
    Numeric text in columns the expression uses as numbers is converted per
    row. Returns (outcome, broken rows, first problem): a row whose value
    can't be evaluated, or doesn't give true/false, is broken, not just false.
    """
    outcome = pd.Series(False, index=data.index)
    broken = pd.Series(False, index=data.index)
    problem = None
    for idx in data.index[usable]:
        row = data.loc[[idx]].copy()
        for col in numeric_cols:
            row[col] = row[col].astype(object).map(_row_number)
        try:
            value = row.eval(text, engine="python")
            value = value.iloc[0] if isinstance(value, pd.Series) else value
            if not _is_bool(value):
                raise TypeError(f"gives {value!r}, not true or false")
            outcome[idx] = bool(value)
        except Exception as exc:
            broken[idx] = True
            problem = problem or str(exc)
    return outcome, broken, problem


def _fill_source(expr: Expression, suffix: Tuple[str, ...]) -> str:
    text = expr.source
    for name, filled in zip(expr.names, expr.names_for(suffix)):
        text = text.replace(name, filled)
    return text


# --- column checks --------------------------------------------------------------


def _column_checks(run: _Run, rule: Rule, col: str) -> None:
    series = run.df[col]
    kinds = run.kinds(col)
    present = kinds != NULL
    checks, options = rule.checks, rule.options
    ignored = _in_literals(series, kinds, options.get("ignore_values"))
    allow_blank = bool(options.get("allow_empty_strings", False))
    if allow_blank or not {"not_null", "max_null_fraction"} & set(checks):
        blank = pd.Series(False, index=series.index)
    else:
        blank = _blank(series, kinds)

    for check, value in checks.items():
        if check == "data_type":
            if value == "numeric":
                ok = kinds == NUMBER
            elif value == "integer":
                numbers = _numbers(series, kinds)
                ok = (kinds == NUMBER) & np.isfinite(numbers) & (numbers % 1 == 0)
            elif value == "string":
                ok = kinds == STRING
            elif value == "date":
                ok = _dates_ok(series, kinds, options.get("date_formats"))
            else:
                ok = kinds == BOOLEAN
            bad = present & ~ok
            found = _describe_kinds(kinds[bad])
            fractions = int((bad & (kinds == NUMBER)).sum()) if value == "integer" else 0
            if fractions:
                rest = _describe_kinds(kinds[bad & (kinds != NUMBER)])
                found = ", ".join(
                    p for p in (f"{fractions} number{'s' if fractions != 1 else ''} with a fraction", rest) if p
                )
            if value == "date":
                formats = options.get("date_formats")
                expected = f"dates in {_short_list(formats)}" if formats else "ISO 8601 dates"
                message = f"values that aren't {expected} (found: {found})"
            else:
                message = f"values that aren't {value} (found: {found})"
        elif check in ("min_value", "max_value"):
            # A bound is invalid for a value that isn't a number, so it fails.
            numbers = _numbers(series, kinds)
            usable = present & ~ignored
            not_number = usable & (kinds != NUMBER)
            outside = usable & (kinds == NUMBER) & ((numbers < value) if check == "min_value" else (numbers > value))
            bad = not_number | outside
            word = "below" if check == "min_value" else "above"
            parts = []
            if outside.any():
                n = int(outside.sum())
                parts.append(f"{n} value{'s' if n != 1 else ''} {word} {value}")
            if not_number.any():
                parts.append(f"{check} is invalid for {_describe_kinds(kinds[not_number])}")
            message = "; ".join(parts)
        elif check == "allowed_values":
            bad = present & ~_in_literals(series, kinds, value)
            message = f"values outside {_short_list(value)} (found: {_describe_kinds(kinds[bad])})"
        elif check == "not_null":
            bad = ~present | blank
            message = "null values" if allow_blank else "null or blank values"
        elif check == "max_null_fraction":
            missing = ~present | ignored | blank
            share = float(missing.mean()) if len(series) else 0.0
            passed = share <= value
            run.add(rule.name, check, passed, str(col), count=int(missing.sum()),
                    message=f"{share:.0%} of rows are null, blank or ignored (limit {value:.0%})")
            continue
        elif check == "unique":
            usable = present & ~ignored
            keys = _key_strings(series, kinds)
            bad = usable & keys.where(usable).duplicated(keep=False)
            counts = series[bad].astype(str).value_counts().head(5)
            message = "repeated values (count): " + ", ".join(f"{k} ({n})" for k, n in counts.items())
        else:  # pragma: no cover - the schema rejects unknown checks
            raise ValueError(check)
        run.add(rule.name, check, not bad.any(), str(col), mask=bad, message=message, columns=[col])


# --- entry point ----------------------------------------------------------------


def _empty_reason(df: pd.DataFrame) -> Optional[str]:
    """Why the table holds no data (no rows, or nothing but ids), or None."""
    if len(df) == 0:
        return "the table has no rows, so nothing was checked"
    id_col = id_column(df)
    others = [c for c in df.columns if c != id_col and c != _geometry_column(df)]
    if id_col is None or not others:
        return None
    for col in others:
        kinds = value_kinds(df[col])
        if ((kinds != NULL) & ~_blank(df[col], kinds)).any():
            return None
    return (f"placeholder: every value except {id_col} is blank in all {len(df)} rows "
            f"(no data for this layer), so nothing was checked")


def validate_frame(df: pd.DataFrame, config: Config, form: str, coverage: bool = True) -> Dict[str, Any]:
    """Run every rule that applies to form ("vector" or "excel") on df."""
    if form not in ("vector", "excel"):
        raise ValueError(f"form must be 'vector' or 'excel', got {form!r}")
    empty = _empty_reason(df)
    if empty:
        # One clear failure instead of every check failing on its own: an
        # empty WFS layer has no columns at all, and a placeholder sheet has
        # nothing but ids.
        return {
            "layer": config.layer_name,
            "form": form,
            "rows": len(df),
            "status": "FAILED",
            "results": [
                {
                    "id": f"{config.layer_name}.{form}.empty", "rule": "empty", "check": "empty",
                    "passed": False, "field": "", "invalid_count": len(df), "invalid_ids": [],
                    "invalid_rows": [], "message": empty,
                }
            ],
            "errors": [
                {"rule": f"{config.layer_name}.{form}.empty", "field": "", "invalid_count": len(df),
                 "invalid_uids": [], "invalid_rows": [], "message": empty}
            ],
            "matches": {},
            "uncovered": [],
        }
    run = _Run(df, config, form)
    table_rules, column_rules = config.rules_for(form)

    for rule in table_rules:
        for check, value in rule.checks.items():
            if check == "require_all":
                _require_all(run, rule, list(value))
            elif check == "require_one_of":
                _require_one_of(run, rule, list(value))
            elif check == "unique_together":
                _unique_together(run, rule, list(value))
            elif check == "distinct":
                _distinct(run, rule, list(value))
            elif check == "expression":
                _expression(run, rule, value)

    optional = {
        entry.lower()
        for rule in table_rules
        for entry in rule.checks.get("require_one_of", ())
    }
    covered = set()
    for rule in column_rules:
        cols = []
        record = run.matches.setdefault(rule.name, {})
        for entry in rule.fields:
            matched = match_entry(entry, run.columns)
            record[entry] = [str(c) for c in matched]
            if not matched and entry.lower() not in optional:
                run.add(rule.name, "fields", False, entry, message=f"no column matches '{entry}'")
            cols.extend(c for c in matched if c not in cols)
        covered.update(cols)
        for col in cols:
            _column_checks(run, rule, col)

    uncovered = [str(c) for c in run.columns if c not in covered]
    if coverage and uncovered:
        run.results.append(
            {
                "id": f"{config.layer_name}.{form}.coverage",
                "rule": "coverage",
                "check": "coverage",
                "passed": False,
                "field": ", ".join(uncovered),
                "invalid_count": len(uncovered),
                "invalid_ids": [],
                "message": f"{len(uncovered)} columns aren't checked by any column rule: {', '.join(uncovered)}",
            }
        )

    failed = [r for r in run.results if not r["passed"]]
    return {
        "layer": config.layer_name,
        "form": form,
        "rows": len(df),
        "status": "FAILED" if failed else "PASSED",
        "results": run.results,
        "errors": [
            {
                "rule": r["id"],
                "field": r["field"],
                "invalid_count": r["invalid_count"],
                "invalid_uids": r["invalid_ids"],
                "invalid_rows": r.get("invalid_rows", []),
                "message": r["message"],
            }
            for r in failed
        ],
        "matches": run.matches,
        "uncovered": uncovered,
    }
