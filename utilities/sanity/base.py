"""Sanity configs: the config model, the YAML loader, the check registry and
the value helpers the checks share (see README.md).

A config that breaks the rules raises ConfigError listing every problem,
each prefixed with the file and the rule it is in. checks.py registers one
Check class per config key.
"""

import re
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple, Type, Union

import numpy as np
import pandas as pd
import yaml

FORMS = ("vector", "excel")
APPLIES_TO = {
    "vector": frozenset({"vector"}),
    "excel": frozenset({"excel"}),
    "vector_and_excel": frozenset({"vector", "excel"}),
}
IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

# Columns used to report which rows failed, matched case-insensitively, first
# match wins.
ID_COLUMNS = ("uid", "mws uid", "mws_id", "vill_id", "village_id", "asset_id", "pc11_village_id", "objectid")


class ConfigError(ValueError):
    """A config breaks the rules. .problems lists every problem found."""

    def __init__(self, problems: Sequence[str]):
        self.problems = list(problems)
        super().__init__("\n".join(self.problems))


@dataclass(frozen=True)
class Rule:
    kind: str  # "table" or "column"
    name: str
    applies_to: str
    checks: Dict[str, Any]
    options: Dict[str, Any] = field(default_factory=dict)
    fields: Tuple[str, ...] = ()

    @property
    def forms(self) -> frozenset:
        return APPLIES_TO[self.applies_to]


@dataclass(frozen=True)
class Config:
    layer_name: str
    sheet_names: Tuple[str, ...]
    table_rules: Tuple[Rule, ...]
    column_rules: Tuple[Rule, ...]
    source: str = "<config>"

    @property
    def forms(self) -> List[str]:
        """Forms (vector, excel) that at least one rule applies to."""
        used = set()
        for rule in self.table_rules + self.column_rules:
            used |= rule.forms
        return [form for form in FORMS if form in used]

    def rules_for(self, form: str) -> Tuple[List[Rule], List[Rule]]:
        return (
            [r for r in self.table_rules if form in r.forms],
            [r for r in self.column_rules if form in r.forms],
        )


# --- the check registry -------------------------------------------------------


class Check:
    """
    One config key that checks something. A subclass sets key, kind ("table"
    or "column") and the options it takes, and implements:
      parse(value, at, problems)    validate the config value, return it parsed
      cross_check(checks, options, where, problems)    constraints between keys
      run(run, rule, value[, column])    check the table, recording results on run
    """

    key = ""
    kind = ""
    options: Tuple[str, ...] = ()

    @classmethod
    def parse(cls, value: Any, at: str, problems: List[str]) -> Any:
        return value

    @classmethod
    def cross_check(cls, checks: Dict[str, Any], options: Dict[str, Any], where: str, problems: List[str]) -> None:
        pass


# Checks in the order the config lists them, per kind.
CHECKS: Dict[str, Dict[str, Type[Check]]] = {"table": {}, "column": {}}
# Options in the order the config lists them, per kind.
OPTIONS = {
    "table": ("ignore_values", "min_rows", "suffix_min", "suffix_max"),
    "column": ("ignore_values", "allow_empty_strings", "date_formats"),
}


def register(cls: Type[Check]) -> Type[Check]:
    CHECKS[cls.kind][cls.key] = cls
    return cls


# --- config value helpers -----------------------------------------------------


def literal_kind(value: Any) -> Optional[str]:
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, (int, float)):
        return "number"
    if isinstance(value, str):
        return "string"
    return None


def is_number(value: Any) -> bool:
    return literal_kind(value) == "number"


def is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def check_glob(entry: Any, where: str, problems: List[str]) -> None:
    if not isinstance(entry, str) or not entry.strip():
        problems.append(f"{where}: field list entries must be non-empty strings, got {entry!r}")
        return
    if "{" in entry or "}" in entry:
        problems.append(
            f"{where}: '{entry}' has a placeholder; {{year}}, {{yy}} and {{date}} only work in expressions"
        )
    if "*" in entry and len(entry.replace("*", "")) < 2:
        problems.append(f"{where}: glob '{entry}' needs at least two literal characters")


def check_field_list(value: Any, where: str, problems: List[str]) -> None:
    if not isinstance(value, list) or not value:
        problems.append(f"{where}: expected a non-empty list of names or globs, got {value!r}")
        return
    for entry in value:
        check_glob(entry, where, problems)
    lowered = [str(e).lower() for e in value]
    repeated = sorted({e for e in lowered if lowered.count(e) > 1})
    if repeated:
        problems.append(f"{where}: listed more than once: {', '.join(repeated)}")


def check_literal_list(value: Any, where: str, problems: List[str]) -> None:
    if not isinstance(value, list) or not value:
        problems.append(f"{where}: expected a non-empty list of values, got {value!r}")
        return
    bad = [v for v in value if literal_kind(v) is None]
    if bad:
        problems.append(f"{where}: list values must be numbers, strings or booleans, got {bad!r}")


def _check_option(key: str, value: Any, checks: Dict[str, Any], at: str, problems: List[str]) -> None:
    if key == "ignore_values":
        check_literal_list(value, at, problems)
    elif key == "allow_empty_strings":
        if not isinstance(value, bool):
            problems.append(f"{at}: must be true or false, got {value!r}")
    elif key == "date_formats":
        if checks.get("data_type") != "date":
            problems.append(f"{at}: only applies with data_type: date")
        if not isinstance(value, list) or not value:
            problems.append(f"{at}: expected a non-empty list of strptime formats, got {value!r}")
            return
        for fmt in value:
            if not isinstance(fmt, str) or "%" not in fmt:
                problems.append(f"{at}: {fmt!r} is not a strptime format (e.g. \"%d/%m/%Y\")")
                continue
            try:
                datetime(2001, 2, 3, 4, 5, 6, 7).strftime(fmt)
            except ValueError as exc:
                problems.append(f"{at}: {fmt!r} is not a valid format: {exc}")
    elif not is_int(value):  # min_rows, suffix_min, suffix_max
        problems.append(f"{at}: must be a whole number, got {value!r}")


# --- YAML loading -------------------------------------------------------------


class _UniqueKeyLoader(yaml.SafeLoader):
    """SafeLoader that rejects a mapping key given twice (PyYAML keeps the last)."""


def _construct_mapping(loader, node, deep=False):
    seen = set()
    for key_node, _ in node.value:
        if key_node.tag == "tag:yaml.org,2002:merge":
            raise ConfigError(
                [f"line {key_node.start_mark.line + 1}: YAML merge keys (<<) aren't allowed; "
                 "write the rule out in full so every check is visible where it's read"]
            )
        key = loader.construct_object(key_node, deep=deep)
        try:
            hash(key)
        except TypeError:
            raise ConfigError(
                [f"line {key_node.start_mark.line + 1}: a mapping key must be a plain value, got {key!r}"]
            ) from None
        if key in seen:
            raise ConfigError([f"line {key_node.start_mark.line + 1}: key '{key}' appears twice in one mapping"])
        seen.add(key)
    return yaml.SafeLoader.construct_mapping(loader, node, deep=deep)


_UniqueKeyLoader.add_constructor(yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, _construct_mapping)


def load_config(path: Union[str, Path]) -> Config:
    path = Path(path)
    return parse_config(path.read_text(encoding="utf-8-sig"), source=path.name)


def parse_config(text: str, source: str = "<config>") -> Config:
    try:
        data = yaml.load(text, Loader=_UniqueKeyLoader)
    except ConfigError as exc:
        raise ConfigError([f"{source}: {p}" for p in exc.problems]) from None
    except yaml.YAMLError as exc:
        raise ConfigError([f"{source}: not valid YAML: {exc}"]) from None
    return config_from_dict(data, source=source)


def _check_order(keys: List[str], order: Sequence[str], where: str, problems: List[str]) -> None:
    known = [k for k in keys if k in order]
    expected = sorted(known, key=order.index)
    if known != expected:
        problems.append(f"{where}: keys must appear in the order {', '.join(expected)}")


def _rule_from_dict(raw: Any, kind: str, index: int, source: str, problems: List[str]) -> Optional[Rule]:
    list_name = f"{kind}_rules"
    if not isinstance(raw, dict):
        problems.append(f"{source}: {list_name}[{index}]: expected a mapping, got {raw!r}")
        return None
    name = raw.get("name")
    where = f"{source}: {list_name} '{name}'" if isinstance(name, str) else f"{source}: {list_name}[{index}]"
    before = len(problems)

    registry = CHECKS[kind]
    other = "column" if kind == "table" else "table"
    tail = ("fields",) if kind == "column" else ()
    order = ("name", "applies_to") + tuple(registry) + OPTIONS[kind] + tail
    keys = list(raw)
    for key in keys:
        if key in order:
            continue
        if key in CHECKS[other]:
            problems.append(f"{where}: '{key}' is a {other} check; move it to {other}_rules")
        elif key == "fields" and kind == "table":
            problems.append(f"{where}: table rules don't take 'fields'; put the names in the check")
        else:
            problems.append(f"{where}: unknown key '{key}'")
    _check_order(keys, order, where, problems)

    if not isinstance(name, str) or not IDENT.match(name):
        problems.append(f"{where}: 'name' must be an identifier (letters, digits, _), got {name!r}")
    applies_to = raw.get("applies_to")
    if applies_to not in APPLIES_TO:
        problems.append(f"{where}: 'applies_to' must be one of {', '.join(APPLIES_TO)}, got {applies_to!r}")

    checks = {k: registry[k].parse(raw[k], f"{where}: {k}", problems) for k in registry if k in raw}
    options = {k: raw[k] for k in OPTIONS[kind] if k in raw}
    if not checks:
        problems.append(f"{where}: has no check; give it one of {', '.join(registry)}")
    for key in checks:
        registry[key].cross_check(checks, options, where, problems)
    for key, value in options.items():
        takers = sorted(k for k, c in registry.items() if key in c.options)
        if not set(takers) & set(checks):
            problems.append(f"{where}: {key}: no check in this rule takes it (it applies to {', '.join(takers)})")
        _check_option(key, value, checks, f"{where}: {key}", problems)
    if is_int(options.get("suffix_min")) and is_int(options.get("suffix_max")):
        if options["suffix_min"] > options["suffix_max"]:
            problems.append(f"{where}: suffix_min is above suffix_max")

    fields: Tuple[str, ...] = ()
    if kind == "column":
        if "fields" not in raw:
            problems.append(f"{where}: column rules need 'fields'")
        else:
            check_field_list(raw["fields"], f"{where}: fields", problems)
            if isinstance(raw["fields"], list):
                fields = tuple(str(f) for f in raw["fields"])

    if len(problems) > before:
        return None
    return Rule(kind, name, applies_to, checks, options, fields)


def config_from_dict(data: Any, source: str = "<config>") -> Config:
    problems: List[str] = []
    if not isinstance(data, dict):
        raise ConfigError([f"{source}: a config must be a mapping, got {type(data).__name__}"])

    order = ("layer_name", "sheet_names", "table_rules", "column_rules")
    for key in data:
        if key not in order:
            problems.append(f"{source}: unknown top-level key '{key}'")
    _check_order(list(data), order, source, problems)

    layer_name = data.get("layer_name")
    if not isinstance(layer_name, str) or not IDENT.match(layer_name):
        problems.append(f"{source}: 'layer_name' must be an identifier, got {layer_name!r}")

    sheet_names = data.get("sheet_names")
    if sheet_names is not None:
        if not isinstance(sheet_names, list) or not sheet_names:
            problems.append(f"{source}: 'sheet_names' must be a non-empty list, got {sheet_names!r}")
            sheet_names = []
        else:
            for sheet in sheet_names:
                if not isinstance(sheet, str) or not IDENT.match(sheet):
                    problems.append(f"{source}: sheet name {sheet!r} is not an identifier")

    rules: Dict[str, List[Rule]] = {"table": [], "column": []}
    for kind in ("table", "column"):
        raw_rules = data.get(f"{kind}_rules")
        if not isinstance(raw_rules, list) or not raw_rules:
            problems.append(f"{source}: '{kind}_rules' must be a non-empty list of rules")
            continue
        for index, raw in enumerate(raw_rules):
            rule = _rule_from_dict(raw, kind, index, source, problems)
            if rule is not None:
                rules[kind].append(rule)

    all_rules = rules["table"] + rules["column"]
    seen: Dict[str, List[Rule]] = {}
    for rule in all_rules:
        for other in seen.get(rule.name, []):
            if rule.forms & other.forms:
                problems.append(
                    f"{source}: two rules are named '{rule.name}' and both apply to "
                    f"{' and '.join(sorted(rule.forms & other.forms))}"
                )
        seen.setdefault(rule.name, []).append(rule)

    used = set()
    for rule in all_rules:
        used |= rule.forms
    for form in FORMS:
        if form in used and not any(form in r.forms and "require_all" in r.checks for r in rules["table"]):
            problems.append(f"{source}: no require_all table rule applies to {form}")
    if "excel" in used and not sheet_names:
        problems.append(f"{source}: rules apply to excel but 'sheet_names' is missing")
    if sheet_names and "excel" not in used and not problems:
        problems.append(f"{source}: 'sheet_names' is given but no rule applies to excel")

    if problems:
        raise ConfigError(problems)
    return Config(layer_name, tuple(sheet_names or ()), tuple(rules["table"]), tuple(rules["column"]), source)


# --- table value helpers ------------------------------------------------------

NULL, BOOLEAN, NUMBER, STRING, OTHER = "null", "boolean", "number", "string", "other"


def plain(value: Any) -> Any:
    """A value as plain Python for reports (numpy scalars, NaN -> None)."""
    if isinstance(value, np.generic):
        value = value.item()
    if isinstance(value, float) and value != value:
        return None
    if isinstance(value, (pd.Timestamp, np.datetime64)):
        return str(value)
    return value


def describe_kinds(kinds: pd.Series) -> str:
    """e.g. "2 strings, 1 boolean" for the kinds of the failing values."""
    names = {STRING: "string", NUMBER: "number", BOOLEAN: "boolean", OTHER: "other value"}
    counts = kinds.value_counts()
    return ", ".join(f"{n} {names.get(k, k)}{'s' if n != 1 else ''}" for k, n in counts.items())


def short_list(values: List[Any], limit: int = 8) -> str:
    shown = ", ".join(repr(v) for v in values[:limit])
    return f"[{shown}{', ...' if len(values) > limit else ''}]"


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


def numbers(series: pd.Series, kinds: pd.Series) -> pd.Series:
    """Numeric value of each number; NaN for everything else."""
    return pd.to_numeric(series.where(kinds == NUMBER), errors="coerce").astype(float)


def blank(series: pd.Series, kinds: pd.Series) -> pd.Series:
    strings = kinds == STRING
    out = pd.Series(False, index=series.index)
    if strings.any():
        out[strings] = series[strings].astype(str).str.strip().eq("").to_numpy(dtype=bool)
    return out


def in_literals(series: pd.Series, kinds: pd.Series, literals: Optional[Iterable[Any]]) -> pd.Series:
    """True where a value equals one of the literals, comparing like with like."""
    mask = pd.Series(False, index=series.index)
    literals = list(literals or [])
    nums = [float(v) for v in literals if _kind_of(v) == NUMBER]
    strings = [v for v in literals if _kind_of(v) == STRING]
    booleans = [bool(v) for v in literals if _kind_of(v) == BOOLEAN]
    if nums:
        mask |= numbers(series, kinds).isin(nums)
    if strings:
        mask |= (kinds == STRING) & series.where(kinds == STRING).isin(strings)
    if booleans:
        is_bool = kinds == BOOLEAN
        mask |= is_bool & series.where(is_bool).map(lambda v: bool(v) in booleans if v is not None else False).astype(bool)
    return mask


def key_strings(series: pd.Series, kinds: pd.Series) -> pd.Series:
    """Hashable text key per value, equal for equal values (1 and 1.0 alike)."""
    nums = numbers(series, kinds)
    text = series.map(repr)
    text[kinds == NUMBER] = nums[kinds == NUMBER].map(repr)
    return kinds + ":" + text


def repeated_counts(values: pd.Series, what: str = "values") -> str:
    counts = values.value_counts().head(5)
    return f"repeated {what} (count): " + ", ".join(f"{k} ({n})" for k, n in counts.items())


# --- columns ------------------------------------------------------------------


def match_entry(entry: str, columns: List[Any]) -> List[Any]:
    """Columns a field list entry matches: whole name, case-insensitive; '*' is one or more characters."""
    regex = re.compile("^" + ".+".join(re.escape(p) for p in entry.split("*")) + "$", re.IGNORECASE | re.DOTALL)
    return [c for c in columns if regex.match(str(c))]


def id_column(df: pd.DataFrame) -> Optional[str]:
    lookup = {str(c).lower(): c for c in df.columns}
    for name in ID_COLUMNS:
        if name in lookup:
            return lookup[name]
    return None


def geometry_column(df: pd.DataFrame) -> Optional[str]:
    name = getattr(df, "_geometry_column_name", None)
    if name in df.columns:
        return name
    return "geometry" if "geometry" in df.columns else None


from . import checks  # noqa: E402,F401  (registers the checks)
