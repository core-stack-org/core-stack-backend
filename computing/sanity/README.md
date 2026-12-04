# Data Sanity Framework

This module validates CoRE Stack layer outputs against YAML configs. It checks two forms of each layer:

- **vector**: the attribute table of a vector layer (GeoJSON, Shapefile, or anything `geopandas` reads);
- **excel**: the layer's sheet in a stats-generator workbook.

The same layer has different column names in the two forms (`min_elevation` in the vector, `min_elevation_in_m` in the sheet), so each rule says which form it applies to.

The goal is to catch data problems before a layer or workbook is shared: missing columns, wrong types, out-of-range values, unknown categories, repeated ids, parts that don't add up to their total, and columns copied into each other.

## Directory layout

```text
computing/sanity/
  configs/           # one YAML config per layer
  schema.py          # loads a config and enforces the rules below
  engine.py          # runs a config on one table and builds the report
  report.py          # formats a report as text
  run_validation.py  # entry points and the command line
  tests/             # unit tests
```

## Configs

A config has `layer_name`, the `sheet_names` it validates in a workbook, and two lists of rules:

- `table_rules` check the table as a whole: which columns must exist (`require_all`, `require_one_of`), keys made of several columns (`unique_together`), columns that must not be copies (`distinct`), and row-level relations between columns (`expression`).
- `column_rules` check each column their `fields` match: `data_type`, `min_value`, `max_value`, `allowed_values`, `not_null`, `max_null_fraction`, `unique`.

```yaml
layer_name: dem
sheet_names: [dem]

table_rules:
  - name: schema
    applies_to: vector
    require_all: [uid, min_elevation, max_elevation, mean_elevation]

  - name: elevation_order
    applies_to: vector
    expression: "min_elevation <= mean_elevation <= max_elevation"

column_rules:
  - name: elevation
    applies_to: vector
    data_type: numeric
    min_value: -500
    max_value: 9000
    not_null: true
    fields: ["*_elevation"]
```

Every rule has `name` and `applies_to` (`vector`, `excel` or `vector_and_excel`), then its checks, then its options; a column rule ends with `fields`. `sheet_names` is required when a rule applies to excel. `configs/dem.yaml` is a small finished example.

The rules that keep a config honest:

- **Every column must be covered.** On each form, every column has to be matched by some column rule, or the run fails and names the uncovered columns. A new column in a new layer version fails until someone decides how to check it.
- **A rule that matches nothing fails.** Each `fields` entry has to match a column, unless it is one of the alternatives in a `require_one_of` rule.
- **Every glob's matches are listed** in the report, so an over-broad glob is visible.
- **A config that breaks these rules doesn't load.** The loader lists every problem: unknown keys, misplaced checks, values of the wrong type, and options no check takes.

### Checks

| Table check | Options | Fails when |
|---|---|---|
| `require_all: [fields]` | | an entry matches no column |
| `require_one_of: [fields]` | | no entry matches a column |
| `unique_together: [names]` | `ignore_values` | two rows share a combination of the key columns (two or more exact names) |
| `distinct: [fields]` | `min_rows` (default 3) | two matched columns agree in every row where both are set |
| `expression: "..."` | `ignore_values`, `suffix_min`, `suffix_max` | a row makes it false |

| Column check | Options | Fails when, for a matched column |
|---|---|---|
| `data_type` (`integer`, `numeric`, `string`, `boolean`, `date`) | `date_formats` | a value has another type, checked per value: `5.0` is an integer, `"5"` is a string. Dates are text in one of `date_formats` (strptime), or ISO 8601 when none are given |
| `min_value`, `max_value` | `ignore_values` | a value is out of range; a string or boolean value fails too |
| `allowed_values` | | a value is outside the list (`0` matches `0.0`, not `"0"`) |
| `not_null: true` | `allow_empty_strings` | a value is null or blank |
| `max_null_fraction` (0 to 1) | `ignore_values`, `allow_empty_strings` | the share of null, blank or ignored values is above it |
| `unique: true` | `ignore_values` | two rows hold the same value |

- **Fields** are column names or globs, matched against the whole name, case-insensitively. `*` matches one or more characters; a glob needs at least two literal characters.
- **Skipped values:** checks skip nulls and the rule's `ignore_values` (e.g. `[-9999]`), and nothing else.
- **Empty tables:** a table with no rows, or a placeholder whose rows hold nothing but ids, fails once as `<layer>.<form>.empty` and no other check runs.
- **Check ids** are `<layer>.<form>.<rule>.<check>`, plus `<layer>.<form>.coverage` and `<layer>.<form>.<rule>.fields`. Two rules may share a name only when their forms don't overlap.

### Expressions

An expression is a `pandas.DataFrame.eval` expression (python engine) that is true for every row: arithmetic, comparisons (including chains like `0 <= a <= b`), `and`/`or`/`not`, `in` lists, math functions and `.str` methods. Column names that aren't valid identifiers go in backticks.

- A row is skipped when a column it names is null or holds an ignored value. A row that can't be evaluated (e.g. text compared with a number) is reported separately.
- Numeric text is used as a number where the expression uses it as one, once ignored values are set aside, so `"1957.0"` next to an ignored `"NA"` can be bounded. Text with a leading zero (`"09"`) stays text.
- Division by zero fails the comparison; guard it (`b == 0 or a / b <= 1`).
- A name may contain `{year}`, `{yy}` or `{date}`: the rule runs once per suffix found, e.g. `` `total_area_in_ha_{year}-{year}` ``. All names in an expression must use the same placeholders in the same order. `suffix_min`/`suffix_max` limit `{year}`.

## Running validation

From the repository root:

```bash
python -m computing.sanity.run_validation path/to/layer.geojson --rule dem --vector
python -m computing.sanity.run_validation path/to/workbook.xlsx --rule dem            # the config's sheet
python -m computing.sanity.run_validation path/to/workbook.xlsx --rule dem --sheet dem
python -m computing.sanity.run_validation path/to/workbook.xlsx --workbook            # every sheet
```

`--rule` takes a config file stem, a `layer_name` or a sheet name. Add `--json` for the full report. The exit status is 0 when everything passes, 1 when a check fails, and 2 when a config breaks the grammar.

From Python:

```python
from computing.sanity.run_validation import (
    run_layer_validation,
    run_excel_validation,
    run_excel_workbook_validation,
)

vector_report = run_layer_validation("data/layer.geojson", "dem")
sheet_report = run_excel_validation("data/output.xlsx", "dem")
workbook_report = run_excel_workbook_validation("data/output.xlsx")
```

In a workbook, sheets without a config get generic fallback rules: the id column must be set and numeric columns must hold numbers. Coverage isn't enforced for these.

Vector layers fetched from GeoServer WFS carry the feature id (`dumka_masalia_dem_vector.1`) as an `id` column. `run_validation.read_layer` drops it, because it isn't layer data.

## Reports

```python
{
    "layer": "dem",
    "form": "vector",
    "rows": 64,
    "status": "PASSED" or "FAILED",
    "results": [...],        # every check outcome, passed or failed
    "errors": [              # the failed ones
        {
            "rule": "dem.vector.elevation.min_value",   # <layer>.<form>.<rule>.<check>
            "field": "min_elevation",                     # column, suffix, pair or key
            "invalid_count": 2,
            "invalid_uids": ["12_307609", "12_308948"],    # every failing row's id
            "invalid_rows": [                               # the first 5, with the offending value
                {"row": "12_307609", "value": -600.0},      # (expressions: "values" of each named column;
                {"row": "12_308948", "value": "-12"},       #  no id column: "row N", counting from 1)
            ],
            "message": "1 value below -500; min_value is invalid for 1 string",
        }
    ],
    "matches": {"elevation": {"*_elevation": ["min_elevation", "max_elevation", "mean_elevation"]}},
    "uncovered": [],
}
```

Row ids come from the first column named (case-insensitively) `uid`, `mws uid`, `mws_id`, `vill_id`, `village_id`, `asset_id`, `pc11_village_id` or `objectid`.

## Adding or changing a config

Use the `sanity-config` skill (`.claude/skills/sanity-config/`). It fetches real prod data for a few tehsils, validates every config against it, and runs a mutation check that breaks the data once per check, to prove each check can fail. In short:

1. Read the pipeline code that writes the layer and the Excel export in `stats_generator/utils.py`, and note the columns, units and bounds.
2. Write the config: a `require_all` schema rule per form, then column rules until coverage passes, then table rules for the relations between columns.
3. Validate it on real data. Failures are either real data problems, which you report with row ids, or wrong rules. Check the pipeline before loosening a rule.
4. Run the mutation check.

**A config describes exactly what the current pipeline writes.** There are no optional columns: a column that is missing, or one that no rule checks, fails. So when a pipeline change adds, renames or removes an output column, update its config in the same PR. Layers produced before the change then fail until they are regenerated, which is how out-of-date layers show up. Where two versions of a pipeline (GEE and local) write different columns, fix the pipelines to agree rather than loosening the config.

## Tests

```bash
python -m unittest discover -s computing/sanity/tests -t .
```

The tests cover every load error and check, and check that every config in `configs/` loads.
