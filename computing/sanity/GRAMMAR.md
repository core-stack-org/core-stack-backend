# Sanity config grammar

Configs are often written by LLMs. The grammar exists so that a config which
checks nothing, or less than it appears to, fails loudly instead of passing.
Every rule below serves that: each column must be checked by some column
rule, a rule that matches nothing fails, and a broad glob is allowed but its
matches are always listed.

A config holds two lists of rules. `table_rules` check the table as a whole:
which columns exist and how columns relate. `column_rules` check each matched
column on its own. "Table" is the Excel sheet or the vector layer's attribute
table, whichever `applies_to` names. If a check can be answered from one
column alone, it's a column rule.

Example: [`examples/dem.yaml`](examples/dem.yaml). The loader is
`schema.py`, the checks run in `engine.py`, and `run_validation.py` is the
entry point (see the README).

## Grammar

EBNF. `{ X }` is zero or more, `[ X ]` is optional, `|` separates
alternatives. Keys appear in the order shown.

```ebnf
Config        = "layer_name:" Ident
                [ "sheet_names:" "[" Ident { "," Ident } "]" ]  (* required when a rule applies to excel *)
                "table_rules:" TableRule { TableRule }
                "column_rules:" ColumnRule { ColumnRule } ;

TableRule     = "-" "name:" Ident
                    "applies_to:" Form
                    TableChecks
                    TableOptions ;
TableChecks   = [ "require_all:" FieldList ]
                [ "require_one_of:" FieldList ]
                [ "unique_together:" KeyList ]
                [ "distinct:" FieldList ]
                [ "expression:" Expr ] ;              (* at least one *)
TableOptions  = [ "ignore_values:" List ]
                [ "min_rows:" Int ]
                [ "suffix_min:" Int ]
                [ "suffix_max:" Int ] ;

ColumnRule    = "-" "name:" Ident
                    "applies_to:" Form
                    ColumnChecks
                    ColumnOptions
                    "fields:" FieldList ;
ColumnChecks  = [ "data_type:" ( "integer" | "numeric" | "string" | "boolean" | "date" ) ]
                [ "min_value:" Num ]
                [ "max_value:" Num ]
                [ "allowed_values:" List ]
                [ "not_null:" "true" ]
                [ "max_null_fraction:" Fraction ]
                [ "unique:" "true" ] ;                (* at least one *)
ColumnOptions = [ "ignore_values:" List ]
                [ "allow_empty_strings:" Bool ]
                [ "date_formats:" "[" Str { "," Str } "]" ] ;   (* strptime formats; needs data_type: date *)

Form          = "vector" | "excel" | "vector_and_excel" ;
FieldList     = "[" Glob { "," Glob } "]" ;
KeyList       = "[" Name "," Name { "," Name } "]" ;  (* exact names, two or more *)
List          = "[" Lit { "," Lit } "]" ;
Fraction      = Num ;                                 (* 0 to 1 *)
Expr          = Str ;                                 (* see "Expressions" *)
Ident         = letter or "_", then letters, digits or "_" ;
```

## Table checks

| Check | Value | Options | Fails when |
|---|---|---|---|
| `require_all` | field list | | an entry matches no column |
| `require_one_of` | field list | | no entry matches a column |
| `unique_together` | key list | `ignore_values` | two rows share a combination of key values, or a key column is missing |
| `distinct` | field list | `min_rows` (default 3) | fewer than two columns match, or two matched columns agree in every row where both are set, over at least `min_rows` rows that aren't both 0 |
| `expression` | expression | `suffix_min`, `suffix_max`, `ignore_values` | a row makes it false |

## Column checks

| Check | Value | Options | Fails when, for a matched column |
|---|---|---|---|
| `data_type` | `integer`, `numeric`, `string`, `boolean`, `date` | `date_formats` | a value has another type. Checked per value; `5.0` is an integer, `"5"` is a string. A `date` is a datetime value or text in one of `date_formats` (Python strptime), or in ISO 8601 when there are none (`2017-06-25`, optionally with a time after `T` or a space) |
| `min_value` | number | `ignore_values` | a value is below it |
| `max_value` | number | `ignore_values` | a value is above it |
| `allowed_values` | list | | a value is outside the list |
| `not_null` | `true` | `allow_empty_strings` | a value is null or blank |
| `max_null_fraction` | 0 to 1 | `ignore_values`, `allow_empty_strings` | the share of null, blank or ignored values is above it |
| `unique` | `true` | `ignore_values` | two rows hold the same value |

`unique` looks at one column at a time. For a key made of several columns,
such as `(uid, swb_uid)`, use `unique_together`.

## Semantics

- A field list entry is a column name or a glob, matched against the whole name, case-insensitively. `*` matches one or more characters anywhere, so `rd*` selects `rd17-5-28` and `frth*` selects `frth0_2017`. Every other character is literal. A glob needs at least two literal characters, so `*` and `*a*` are rejected.
- Every run lists the columns each glob matched, so an over-broad glob is visible in the output.
- Only `require_all` and `require_one_of` check that columns exist. Other checks run on the columns that match.
- Each entry in a column rule's `fields` must match at least one column, or the rule fails. The one exception is an entry listed in a `require_one_of` rule for the same form, since only one of those alternatives exists.
- Coverage: on each form, every column must be matched by some column rule, or the run fails and names the uncovered columns. Table rules don't count, since they don't look at values. The vector `geometry` column is exempt. A column that appears in a new layer version therefore fails until someone decides about it.
- There are no optional columns. A config describes exactly what the current pipeline writes: change it in the same PR as a pipeline change that adds, renames or removes a column, and expect layers produced before that change to fail until they are regenerated. `require_one_of` is for alternatives the current pipeline really produces (e.g. two naming variants), not for older layer versions.
- A table with no data fails once, as `<layer_name>.<form>.empty`, and no other check runs: one with no rows, or a placeholder whose rows have nothing but ids (local-mode Excel generation writes one, with the MWS uids filled in, for a layer the tehsil doesn't have). (An empty layer over WFS has no columns either, so every check would otherwise fail on its own.)
- Checks skip null values and values in `ignore_values`. Nothing else is skipped: `min_value` and `max_value` are invalid for a string or boolean value (numeric text like `"5"` is a string), so such a value fails the bound; and a value of another kind fails `allowed_values`. Numeric text is text everywhere except inside expressions.
- `date_formats` lists the formats the layer's consumer actually parses (e.g. the Excel export's strptime list), so a format change that the consumer can't read fails here instead of silently dropping rows. strptime accepts unpadded numbers (`%m` matches `6`); the ISO default doesn't.
- Values are compared like with like: the number `0` matches `0.0` but not the string `"0"` or `false`.
- An option applies to every check in its rule that takes it.
- Each check reports as `<layer_name>.<form>.<rule name>.<check>`. Two rules may share a name only when their forms don't overlap. Coverage reports as `<layer_name>.<form>.coverage`, and a `fields` entry that matches nothing as `<layer_name>.<form>.<rule name>.fields`.
- Vector layers fetched from GeoServer WFS carry the feature id (`dumka_masalia_dem_vector.1`) as an `id` column. `run_validation.read_layer` drops it, since it isn't layer data.

## Expressions

An expression is any `pandas.DataFrame.eval` expression (python engine) that
gives true or false for each row. That covers arithmetic (`+ - * / ** %`),
comparisons including chains like `0 <= a <= b`, `and`/`or`/`not` and
`&`/`|`/`~`, `in` and `not in` with a list, string literals, the math
functions eval supports (`abs`, `sqrt`, `log`, ...) and `.str` methods.
Column names are bare when they're valid identifiers and in backticks
otherwise (`` `built-up_area_in_ha_{year}` ``). Names are resolved
case-insensitively.

- A row is skipped when any column it names is null or holds a value in
  `ignore_values`.
- A text column whose values are all numbers is compared as numbers, so
  `"5" + "5"` is 10, and a text `"-9999"` matches an ignored `-9999`. Values
  in `ignore_values` are set aside first, so `"1957.0"` next to an ignored
  `"NA"` is still a number: this is how to bound numeric text that uses a
  text sentinel. Text
  with a leading zero (`"09"`) is a code and stays text.
- Division by zero gives infinity or NaN, which fails a comparison; guard
  it in the expression (`b == 0 or a / b <= 1`).
- A row the expression can't be evaluated on (e.g. text compared with a
  number) is reported separately, with its id; the other rows are still
  checked.
- Numeric text is converted only where the expression uses it as a number:
  in arithmetic, in a plain function call like `abs()`, or compared with a
  number. A `.str` method's result, a comparison with a string, or a
  comparison between columns that aren't all numbers keeps text as text.

A column name may contain `{year}` (four digits), `{yy}` (two digits) or
`{date}` (`yyyy-mm-dd`). The rule then runs once per suffix found among the
columns those names match, and fails for a suffix where one of the names has
no column, or when no column matches at all. A suffix is the tuple of values
the placeholders capture, so every name with placeholders must use the same
placeholders in the same order (`x_{year}` and `y_{year}`, or
`` `x_{year}-{year}` `` and `` `y_{year}-{year}` ``). `suffix_min` and
`suffix_max` limit every `{year}` value, both ends included, and need a
`{year}` in the expression. Placeholders only work in expressions; a field
list can't contain `{` or `}`.

## Load errors

The loader reports every problem in a config at once, each with the file and
rule name.

- a mapping key given twice, a YAML merge key (`<<`), an unknown key, or keys out of the order above
- a rule with no check, or a table rule with `fields`, or a column rule without
- a check in the wrong list
- a check value of the wrong type, such as `max_value: "9000"` or `max_null_fraction: 50`
- `min_value` or `max_value` with `data_type` `string`, `boolean` or `date`, or `allowed_values` whose values don't match the rule's `data_type`
- `not_null` or `unique` with any value but `true`
- `min_value` above `max_value`, or `suffix_min` above `suffix_max`
- `not_null` and `max_null_fraction` in one rule
- a `unique_together` key list with one name or a glob
- a glob with fewer than two literal characters, a placeholder in a field list, or an entry listed twice
- an option no check in the rule takes
- an expression that isn't valid Python syntax, names no column, uses an unknown placeholder, or mixes placeholder sequences; `suffix_min`/`suffix_max` without `{year}`
- a form with no `require_all` rule
- rules for excel without `sheet_names`, or `sheet_names` with no rule for excel
- two rules with the same name whose forms overlap
