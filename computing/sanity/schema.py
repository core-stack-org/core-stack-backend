"""Load sanity configs and enforce the config grammar (see GRAMMAR.md).

A config that breaks the grammar raises ConfigError listing every problem,
each prefixed with the file and the rule it is in. Nothing is guessed or
skipped: an unknown key, a misplaced check or a value of the wrong type stops
the load, so a config can't silently check less than it appears to.
"""

import ast
from datetime import datetime
import keyword
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple, Union

import yaml

FORMS = ("vector", "excel")
APPLIES_TO = {
    "vector": frozenset({"vector"}),
    "excel": frozenset({"excel"}),
    "vector_and_excel": frozenset({"vector", "excel"}),
}

# Check and option keys, in the order the grammar requires them.
TABLE_CHECKS = ("require_all", "require_one_of", "unique_together", "distinct", "expression")
TABLE_OPTIONS = ("ignore_values", "min_rows", "suffix_min", "suffix_max")
COLUMN_CHECKS = (
    "data_type",
    "min_value",
    "max_value",
    "allowed_values",
    "not_null",
    "max_null_fraction",
    "unique",
)
COLUMN_OPTIONS = ("ignore_values", "allow_empty_strings", "date_formats")

# Which checks take each option.
OPTION_TAKERS = {
    "table": {
        "ignore_values": {"unique_together", "expression"},
        "min_rows": {"distinct"},
        "suffix_min": {"expression"},
        "suffix_max": {"expression"},
    },
    "column": {
        "ignore_values": {"min_value", "max_value", "max_null_fraction", "unique"},
        "allow_empty_strings": {"not_null", "max_null_fraction"},
        "date_formats": {"data_type"},
    },
}

DATA_TYPES = ("integer", "numeric", "string", "boolean", "date")
PLACEHOLDERS = {
    "year": r"(\d{4})",
    "yy": r"(\d{2})",
    "date": r"(\d{4}-\d{2}-\d{2})",
}
_SLOT = re.compile("\x00(\\d+)\x00")
IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
PLACEHOLDER = re.compile(r"\{([^{}]*)\}")


class ConfigError(ValueError):
    """A config breaks the grammar. .problems lists every problem found."""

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


# --- YAML loading -----------------------------------------------------------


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
            raise ConfigError(
                [f"line {key_node.start_mark.line + 1}: key '{key}' appears twice in one mapping"]
            )
        seen.add(key)
    return yaml.SafeLoader.construct_mapping(loader, node, deep=deep)


_UniqueKeyLoader.add_constructor(
    yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, _construct_mapping
)


def load_config(path: Union[str, Path]) -> Config:
    """Read and check a config file."""
    path = Path(path)
    text = path.read_text(encoding="utf-8-sig")
    return parse_config(text, source=path.name)


def parse_config(text: str, source: str = "<config>") -> Config:
    """Parse and check config YAML text."""
    try:
        data = yaml.load(text, Loader=_UniqueKeyLoader)
    except ConfigError as exc:
        raise ConfigError([f"{source}: {p}" for p in exc.problems]) from None
    except yaml.YAMLError as exc:
        raise ConfigError([f"{source}: not valid YAML: {exc}"]) from None
    return config_from_dict(data, source=source)


# --- grammar checks ---------------------------------------------------------


def _kind(value: Any) -> Optional[str]:
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, (int, float)):
        return "number"
    if isinstance(value, str):
        return "string"
    return None


def _check_order(keys: List[str], order: Sequence[str], where: str, problems: List[str]) -> None:
    known = [k for k in keys if k in order]
    expected = sorted(known, key=order.index)
    if known != expected:
        problems.append(f"{where}: keys must appear in the order {', '.join(expected)}")


def _check_glob(entry: Any, where: str, problems: List[str]) -> None:
    if not isinstance(entry, str) or not entry.strip():
        problems.append(f"{where}: field list entries must be non-empty strings, got {entry!r}")
        return
    if "{" in entry or "}" in entry:
        problems.append(
            f"{where}: '{entry}' has a placeholder; {{year}}, {{yy}} and {{date}} only work in expressions"
        )
    if "*" in entry and len(entry.replace("*", "")) < 2:
        problems.append(f"{where}: glob '{entry}' needs at least two literal characters")


def _check_field_list(value: Any, where: str, problems: List[str]) -> None:
    if not isinstance(value, list) or not value:
        problems.append(f"{where}: expected a non-empty list of names or globs, got {value!r}")
        return
    for entry in value:
        _check_glob(entry, where, problems)
    lowered = [str(e).lower() for e in value]
    repeated = sorted({e for e in lowered if lowered.count(e) > 1})
    if repeated:
        problems.append(f"{where}: listed more than once: {', '.join(repeated)}")


def _check_literal_list(value: Any, where: str, problems: List[str]) -> None:
    if not isinstance(value, list) or not value:
        problems.append(f"{where}: expected a non-empty list of values, got {value!r}")
        return
    bad = [v for v in value if _kind(v) is None]
    if bad:
        problems.append(f"{where}: list values must be numbers, strings or booleans, got {bad!r}")


def _is_number(value: Any) -> bool:
    return _kind(value) == "number"


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


# Expression scanning. Column names are backticked, or bare identifiers that
# may contain {placeholders}; identifiers after "." (methods) or before "("
# (functions) and Python keywords are not column names.
_TOKEN = re.compile(
    r"""
    (?P<string>'[^']*'|"[^"]*")
  | (?P<backtick>`[^`]*`)
  | (?P<name>(?<![A-Za-z0-9_])(?:[A-Za-z_]|\{[^{}\s]*\})(?:[A-Za-z0-9_]|\{[^{}\s]*\})*)
    """,
    re.VERBOSE,
)


@dataclass(frozen=True)
class Expression:
    source: str
    template: str  # the expression with column name i replaced by "\x00i\x00"
    names: Tuple[str, ...]  # column names as written, placeholders included
    placeholders: Tuple[str, ...]  # placeholder sequence shared by placeholder names
    # How each column name is used, by index into names (see _usage):
    numeric_slots: frozenset = frozenset()  # in arithmetic, or compared with a number
    text_slots: frozenset = frozenset()  # with .str or compared with a string
    compared_groups: Tuple[frozenset, ...] = ()  # names compared only with each other

    def names_for(self, suffix: Tuple[str, ...]) -> List[str]:
        return [fill_placeholders(name, suffix) for name in self.names]

    def render(self, identifiers: Sequence[str]) -> str:
        """The expression with column name i replaced by identifiers[i]."""
        return _SLOT.sub(lambda m: identifiers[int(m.group(1))], self.template)


def fill_placeholders(name: str, suffix: Tuple[str, ...]) -> str:
    values = iter(suffix)
    return PLACEHOLDER.sub(lambda m: next(values), name) if suffix and PLACEHOLDER.search(name) else name


def placeholder_regex(name: str) -> "re.Pattern":
    parts = []
    pos = 0
    for m in PLACEHOLDER.finditer(name):
        parts.append(re.escape(name[pos:m.start()]))
        parts.append(PLACEHOLDERS[m.group(1)])
        pos = m.end()
    parts.append(re.escape(name[pos:]))
    return re.compile("^" + "".join(parts) + "$", re.IGNORECASE)


def parse_expression(source: str) -> Expression:
    """Split an expression into a template and its column names. Raises ValueError."""
    names: List[str] = []
    out: List[str] = []
    pos = 0
    for m in _TOKEN.finditer(source):
        out.append(source[pos:m.start()])
        pos = m.end()
        text = m.group(0)
        if m.lastgroup == "string":
            out.append(text)
            continue
        if m.lastgroup == "backtick":
            name = text[1:-1]
        else:
            before = source[:m.start()].rstrip()
            after = source[m.end():].lstrip()
            if (
                before.endswith(".")
                or after.startswith("(")
                or keyword.iskeyword(text)
                or text in ("True", "False", "None")
            ):
                out.append(text)
                continue
            name = text
        if not name.strip():
            raise ValueError("empty column name in backticks")
        if name not in names:
            names.append(name)
        out.append(f"\x00{names.index(name)}\x00")
    out.append(source[pos:])
    template = "".join(out)

    sequences = set()
    for name in names:
        found = tuple(PLACEHOLDER.findall(name))
        unknown = [p for p in found if p not in PLACEHOLDERS]
        if unknown:
            raise ValueError(
                f"unknown placeholder {{{unknown[0]}}} in '{name}'; use {{year}}, {{yy}} or {{date}}"
            )
        if found:
            sequences.add(found)
    if len(sequences) > 1:
        raise ValueError(
            "every column name with placeholders must use the same placeholders in the same order, got "
            + "; ".join("".join("{" + p + "}" for p in s) for s in sorted(sequences))
        )
    placeholders = next(iter(sequences)) if sequences else ()

    probe = _SLOT.sub(lambda m: f"_c{m.group(1)}", template)
    try:
        tree = ast.parse(probe, mode="eval")
    except SyntaxError as exc:
        raise ValueError(f"not valid Python syntax: {exc.msg}") from None
    if not names:
        raise ValueError("names no column")
    numeric, text, groups = _usage(tree)
    return Expression(source, template, tuple(names), placeholders, numeric, text, groups)


_ARITHMETIC = (ast.Add, ast.Sub, ast.Mult, ast.Div, ast.FloorDiv, ast.Mod, ast.Pow)


def _usage(tree: ast.AST):
    """
    Which column names an expression uses as numbers and which as text, so
    the engine reads numeric text as numbers only where the expression
    treats it as a number. Names compared only with each other are grouped:
    they are read as numbers together or not at all.
    """
    numeric, text, groups = set(), set(), []

    def slot(node):
        if isinstance(node, ast.Name) and node.id.startswith("_c") and node.id[2:].isdigit():
            return int(node.id[2:])
        return None

    def kind(node):
        if isinstance(node, ast.Constant):
            if isinstance(node.value, str):
                return "text"
            if isinstance(node.value, (int, float)) and not isinstance(node.value, bool):
                return "number"
        if isinstance(node, ast.UnaryOp) and isinstance(node.op, (ast.USub, ast.UAdd)):
            return kind(node.operand)
        if isinstance(node, (ast.List, ast.Tuple, ast.Set)):
            kinds = {kind(e) for e in node.elts}
            return "text" if "text" in kinds else ("number" if "number" in kinds else None)
        if isinstance(node, ast.BinOp) and isinstance(node.op, _ARITHMETIC):
            return "number"
        if isinstance(node, ast.Call):
            return "number" if isinstance(node.func, ast.Name) else None
        return None

    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute) and slot(node.value) is not None:
            text.add(slot(node.value))
        elif isinstance(node, ast.BinOp) and isinstance(node.op, _ARITHMETIC):
            numeric.update(s for s in (slot(node.left), slot(node.right)) if s is not None)
        elif isinstance(node, ast.UnaryOp) and isinstance(node.op, (ast.USub, ast.UAdd)):
            if slot(node.operand) is not None:
                numeric.add(slot(node.operand))
        elif isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
            numeric.update(s for s in map(slot, node.args) if s is not None)
        elif isinstance(node, ast.Compare):
            operands = [node.left] + list(node.comparators)
            slots = {s for s in map(slot, operands) if s is not None}
            kinds = {kind(o) for o in operands}
            if "text" in kinds:
                text.update(slots)
            elif "number" in kinds:
                numeric.update(slots)
            elif len(slots) > 1:
                groups.append(frozenset(slots))
    return frozenset(numeric - text), frozenset(text), tuple(g - text for g in groups if g - text)


def _rule_from_dict(raw: Any, kind: str, index: int, source: str, problems: List[str]) -> Optional[Rule]:
    list_name = f"{kind}_rules"
    if not isinstance(raw, dict):
        problems.append(f"{source}: {list_name}[{index}]: expected a mapping, got {raw!r}")
        return None
    name = raw.get("name")
    where = f"{source}: {list_name} '{name}'" if isinstance(name, str) else f"{source}: {list_name}[{index}]"
    before = len(problems)

    checks_order, options_order = (
        (TABLE_CHECKS, TABLE_OPTIONS) if kind == "table" else (COLUMN_CHECKS, COLUMN_OPTIONS)
    )
    other_checks = COLUMN_CHECKS if kind == "table" else TABLE_CHECKS
    tail = () if kind == "table" else ("fields",)
    order = ("name", "applies_to") + checks_order + options_order + tail
    keys = list(raw)

    for key in keys:
        if key in order:
            continue
        if key in other_checks:
            right = "column_rules" if kind == "table" else "table_rules"
            problems.append(f"{where}: '{key}' is a {right[:-6]} check; move it to {right}")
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

    checks = {k: raw[k] for k in checks_order if k in raw}
    options = {k: raw[k] for k in options_order if k in raw}
    if not checks:
        problems.append(f"{where}: has no check; give it one of {', '.join(checks_order)}")

    # Check values.
    for key, value in checks.items():
        at = f"{where}: {key}"
        if key in ("require_all", "require_one_of", "distinct"):
            _check_field_list(value, at, problems)
        elif key == "unique_together":
            if not isinstance(value, list) or len(value) < 2:
                problems.append(f"{at}: needs a list of two or more exact column names; use the column check 'unique' for one")
            else:
                for entry in value:
                    if not isinstance(entry, str) or not entry.strip():
                        problems.append(f"{at}: names must be non-empty strings, got {entry!r}")
                    elif "*" in entry or "{" in entry:
                        problems.append(f"{at}: '{entry}' is a pattern; key columns must be exact names")
        elif key == "expression":
            if not isinstance(value, str) or not value.strip():
                problems.append(f"{at}: must be a non-empty string")
            else:
                try:
                    checks[key] = parse_expression(value)
                except ValueError as exc:
                    problems.append(f"{at}: {exc}")
        elif key == "data_type":
            if value not in DATA_TYPES:
                problems.append(f"{at}: must be one of {', '.join(DATA_TYPES)}, got {value!r}")
        elif key in ("min_value", "max_value"):
            if not _is_number(value):
                problems.append(f"{at}: must be a number, got {value!r}")
        elif key == "allowed_values":
            _check_literal_list(value, at, problems)
        elif key in ("not_null", "unique"):
            if value is not True:
                problems.append(f"{at}: the only allowed value is true; remove the key instead")
        elif key == "max_null_fraction":
            if not _is_number(value) or not 0 <= value <= 1:
                problems.append(f"{at}: must be a fraction from 0 to 1, got {value!r}")

    data_type = checks.get("data_type")
    if data_type in ("string", "boolean", "date") and ({"min_value", "max_value"} & set(checks)):
        problems.append(f"{where}: min_value/max_value can't apply to data_type {data_type}")
    if data_type in DATA_TYPES and isinstance(checks.get("allowed_values"), list):
        want = {"integer": "number", "numeric": "number", "string": "string", "boolean": "boolean",
                "date": "string"}[data_type]
        wrong = [v for v in checks["allowed_values"] if _kind(v) != want]
        if wrong:
            problems.append(f"{where}: allowed_values {wrong!r} don't match data_type {data_type}")
    if "not_null" in checks and "max_null_fraction" in checks:
        problems.append(f"{where}: use either not_null or max_null_fraction, not both")
    if _is_number(checks.get("min_value")) and _is_number(checks.get("max_value")):
        if checks["min_value"] > checks["max_value"]:
            problems.append(f"{where}: min_value {checks['min_value']} is above max_value {checks['max_value']}")

    # Check options.
    takers = OPTION_TAKERS[kind]
    for key, value in options.items():
        at = f"{where}: {key}"
        if not takers[key] & set(checks):
            problems.append(
                f"{at}: no check in this rule takes it (it applies to {', '.join(sorted(takers[key]))})"
            )
        if key == "ignore_values":
            _check_literal_list(value, at, problems)
        elif key == "allow_empty_strings":
            if not isinstance(value, bool):
                problems.append(f"{at}: must be true or false, got {value!r}")
        elif key == "date_formats":
            if checks.get("data_type") != "date":
                problems.append(f"{at}: only applies with data_type: date")
            if not isinstance(value, list) or not value:
                problems.append(f"{at}: expected a non-empty list of strptime formats, got {value!r}")
            else:
                for fmt in value:
                    if not isinstance(fmt, str) or "%" not in fmt:
                        problems.append(f"{at}: {fmt!r} is not a strptime format (e.g. \"%d/%m/%Y\")")
                    else:
                        try:
                            datetime(2001, 2, 3, 4, 5, 6, 7).strftime(fmt)
                        except ValueError as exc:
                            problems.append(f"{at}: {fmt!r} is not a valid format: {exc}")
        elif key in ("min_rows", "suffix_min", "suffix_max"):
            if not _is_int(value):
                problems.append(f"{at}: must be a whole number, got {value!r}")
    expression = checks.get("expression")
    if isinstance(expression, Expression) and ("suffix_min" in options or "suffix_max" in options):
        if "year" not in expression.placeholders:
            problems.append(f"{where}: suffix_min and suffix_max need a {{year}} in the expression's column names")
    if _is_int(options.get("suffix_min")) and _is_int(options.get("suffix_max")):
        if options["suffix_min"] > options["suffix_max"]:
            problems.append(f"{where}: suffix_min is above suffix_max")

    fields: Tuple[str, ...] = ()
    if kind == "column":
        if "fields" not in raw:
            problems.append(f"{where}: column rules need 'fields'")
        else:
            _check_field_list(raw["fields"], f"{where}: fields", problems)
            if isinstance(raw["fields"], list):
                fields = tuple(str(f) for f in raw["fields"])

    if len(problems) > before:
        return None
    return Rule(kind, name, applies_to, checks, options, fields)


def config_from_dict(data: Any, source: str = "<config>") -> Config:
    """Check a parsed config mapping against the grammar and build a Config."""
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
        if form in used and not any(
            form in r.forms and "require_all" in r.checks for r in rules["table"]
        ):
            problems.append(f"{source}: no require_all table rule applies to {form}")
    if "excel" in used and not sheet_names:
        problems.append(f"{source}: rules apply to excel but 'sheet_names' is missing")
    if sheet_names and "excel" not in used and not problems:
        problems.append(f"{source}: 'sheet_names' is given but no rule applies to excel")

    if problems:
        raise ConfigError(problems)
    return Config(
        layer_name=layer_name,
        sheet_names=tuple(sheet_names or ()),
        table_rules=tuple(rules["table"]),
        column_rules=tuple(rules["column"]),
        source=source,
    )
