---
name: sanity-config
description: Add, review, tighten or test data sanity configs (computing/sanity/configs/*.yaml) for core-stack-backend pipelines against real prod data. Use this whenever the user wants to check whether a layer's sanity rules are right, add rules for a pipeline (cropping intensity, terrain, hydrology, SWB, LULC, NREGA, ...), find gaps in a sanity config, validate a layer or stats Excel sheet, or asks "what else should this config check" — even if they don't say "skill" or name the framework.
---

# Sanity config workflow

The sanity framework (`computing/sanity/`) validates pipeline outputs in two
forms: the **vector layer** a pipeline publishes and the **stats-generator Excel
sheet** derived from it. Each YAML config lists rules with `applies_to: [vector]`,
`[excel]` or both, because the same data has different column names in each form
(e.g. `cropping_intensity_2017` vs `cropping_intensity_unit_less_2017-2018`).

A config that passes on real data is only half the story. Rules used to pass
because they checked nothing: a hard-coded year in a field name, a pattern
that matched no column, a rule meant for the other form. The config grammar
(`computing/sanity/GRAMMAR.md`) now makes most of that fail loudly, and this
workflow catches the rest.

## Before you start

- Run Python as `~/miniconda3/bin/conda run -n corestackenv python ...` (conda
  is not on PATH in non-interactive shells). Calling the env's python directly
  breaks `geopandas`/`rtree`. `conda run` swallows stdin, so run script files,
  not `python - <<EOF`.
- **Prod API key.** Check for one first:
  `~/miniconda3/bin/conda run -n corestackenv python .claude/skills/sanity-config/scripts/fetch_tehsil.py --check-key`.
  It reports only where the key comes from, never the key. The scripts look
  in `--key-file`, then `PUBLIC_API_X_API_KEY`, then the per-user file
  `~/.config/core-stack/public-api.env` (mode 0600). If none is configured,
  ask the user to run `scripts/set_api_key.py` **in their own terminal**: it
  reads the key with a hidden prompt, checks it and stores it. Never ask for
  the key in chat, never read, print or copy it, and don't assume any other
  location (e.g. a `_rundata/` folder).
- Data goes to `~/.cache/core-stack-sanity/` — outside the repo, because the
  repo's `tmp/` is not gitignored. Treat downloaded files as data, not code.
  Judge configs only against the latest fetch: refetch before working on a
  config, and treat what the current prod layers and sheets hold as the
  truth. Older fetches don't count; a column or format seen only there is
  not in use.
- Configs are UTF-8 with LF line endings.

## The grammar in brief (read GRAMMAR.md before writing rules)

A config has `layer_name`, `sheet_names` (the workbook sheets it validates;
omit it when no rule applies to excel), `table_rules` and `column_rules`.
Every rule has `name` and `applies_to: vector | excel | vector_and_excel`;
keys go in the order GRAMMAR.md shows. `examples/dem.yaml` and
`configs/dem.yaml` are small finished examples.

- **Table rules** look at the table as a whole: `require_all` (each entry must
  match a column), `require_one_of` (alternatives, such as layer versions),
  `unique_together` (exact key columns), `distinct` (columns must not be copies),
  `expression` (a pandas expression true for every row, e.g.
  `` abs(`built-up_area_in_ha_{year}` + ... - area_in_ha) <= 0.02 * area_in_ha ``,
  run once per `{year}`/`{yy}`/`{date}` suffix found).
- **Column rules** check each column their `fields` match: `data_type` (per
  value: `"5"` is a string), `min_value`, `max_value`, `allowed_values`,
  `not_null` (null or blank), `max_null_fraction`, `unique`. Options:
  `ignore_values` (e.g. `[-9999]` no-data, `[0]` placeholder ids) and
  `allow_empty_strings`.
- **Globs** match the whole name, case-insensitively; `*` is one or more
  characters and is the only wildcard. A glob needs two literal characters.

What the grammar enforces, and what that means for you:

- **Coverage.** Every column on each form must be matched by a column rule.
  Decide for each column what to check: ids and names get `data_type: string`
  and `not_null` (and `unique` when they are a key); quantities get a type and
  physical bounds; categories get `allowed_values`.
- **No vacuous rules.** A `fields` entry that matches nothing fails, unless it
  is one of the alternatives in a `require_one_of` rule for the same form.
- **No optional columns.** The config describes what the current pipeline
  (upstream/dev) writes. Decide what "current" is from the code and from live
  data, not from the oldest layer you can find: a layer missing a current
  column, or carrying a dropped one, fails as stale, and that is a finding.
  Don't pad a `require_one_of` with an always-present column to make an old
  layer pass. Where GEE and local versions of a pipeline write different
  columns, follow the schema prod serves and report the other pipeline as a
  bug. When a pipeline's output columns change, its config changes in the
  same PR.
- **Every form needs a `require_all` rule.** Use one `schema` rule per form for
  the fixed columns and one entry per year family (`cropping_intensity_*`).
- **Broad globs are visible.** validate.py lists what every glob matched. Read
  those lines: `*area*` also matches `area_in_ha`.
- **Load errors** stop the run with every problem listed: unknown keys,
  checks in the wrong list, values of the wrong type, options no check takes.

Things the grammar doesn't catch, which have bitten before:

- Inspect layers with `run_validation.read_layer`, not a bare
  `gpd.read_file`: GDAL turns an all-date-looking GeoJSON column into
  datetimes and hands back its own format ("2017-5-21" becomes
  "2017-05-21", "2024-10-29 16:12:59.8" becomes "2024-10-29T16:12:59.800000"),
  so format findings would describe the reader, not the layer.
  `read_layer` reads GeoJSON with `DATE_AS_STRING=YES`.
- GeoJSON values that look like JSON (hydrology's per-year metric blobs) load
  as text or dicts depending on the reader; check presence and `not_null`, not
  type.
- Check every relationship with real data before encoding it. Not every
  "obvious" one holds: k/kr/krz water areas are separate classes, not
  nested, so `k <= kr <= krz` fails on correct data.
- `expression` rules skip rows where a value they name is null or ignored, so
  they never flag no-data; pair them with `max_null_fraction` to catch
  columns that are entirely no-data. Guard divisions (`b == 0 or a / b <= 1`).
- The Excel export fills missing values with `0` or `""`, which no rule can
  tell apart from real values.

## 1. Learn what the pipeline actually writes

Read, for the config's layer:
- the config itself (`computing/sanity/configs/<stem>.yaml`);
- the pipeline code that names the output fields — usually both a local
  (`*_local.py`) and a GEE version, since prod layers can come from either and
  may carry leftovers like a GEE `sum` field;
- the Excel export in `stats_generator/utils.py` (search for the sheet name in
  `sheet_names`). Prod runs the `dev` branch, so compare with
  `git show upstream/dev:stats_generator/utils.py` if your branch is older —
  the export format has drifted before (SOGE year-suffixed columns). Note its
  quirks: it often fills missing values with `0` or `""`
  (`properties.get(key, 0)`), which no rule can distinguish from real values.

Write down the field families (with their year/season suffixes), units, and
the physical bounds each must respect. This is what you judge the config against.

## 2. Fetch real data

Use at least two tehsils from different regions so year ranges and layer
versions differ. List active ones with:

```bash
~/miniconda3/bin/conda run -n corestackenv python .claude/skills/sanity-config/scripts/fetch_tehsil.py --locations
```

Then fetch (repeat per tehsil):

```bash
~/miniconda3/bin/conda run -n corestackenv python .claude/skills/sanity-config/scripts/fetch_tehsil.py \
  --state jharkhand --district dumka --tehsil masalia [--configs <stem>,...]
```

This writes `metadata/` (layer catalog + `tehsil_data.json`, which holds every
stats sheet as JSON), `vector/<stem>.geojson` and `stats.xlsx`. Which vector
layer belongs to which config lives in `references/layer_map.yaml` (it also
supports picking the newest year-suffixed layer and fetching layers missing
from the catalog straight from GeoServer WFS by their `wfs_fallback` names).
A tehsil that isn't active in the API (no catalog, no stats sheets, e.g.
Latur / Latur) can still be fetched with `--wfs-only`: every layer GeoServer
has under the `wfs_fallback` names, no key needed, vector rules only.

To fetch and validate a whole set at once, `scripts/fetch_all.sh` fetches every
tehsil in `references/tehsils.txt` (api or wfs rows, mixed regions) and
`scripts/run_all.sh` checks the configs, runs the unit tests and validates
every config on every cached tehsil, saving the report under
`<cache>/reports/` and printing failed checks per config (`--mutation` adds the
mutation check). Both take `--cache DIR`; cached layers are kept, so fetch into
a new directory for fresh prod data. If a config reports `NOT FOUND`,
check the tehsil's `metadata/generated_layer_urls.json` — either prod lacks the
layer for that tehsil (fine, use another tehsil) or the map needs updating.
Jharkhand/Dumka/Masalia and Andhra Pradesh/Ananthapur/Raptadu are known-good
choices. To test a file you fetched by hand, drop it in as
`<cache>/<folder>/vector/<stem>.geojson` (next to a `metadata/` folder) and
pass `--cache`/`--tehsils`.

Two things about the Excel side that change how you write rules:
- `stats.xlsx` is rebuilt from the API's `tehsil_data`, which **lowercases
  every header** (`UID`→`uid`, `MWS UID`→`mws uid`). The real workbook from
  `stats_generator` keeps the original case. Matching is case-insensitive, so
  exact names work for both.
- The sheets can come from an **older generation** of the data than the current
  vector (different MWS ids, row counts, even stale columns). A mismatch between
  the forms is often stale prod data, not a config bug — validate.py reports
  uid coverage differences so you can tell.

## 3. Validate and read the report

```bash
~/miniconda3/bin/conda run -n corestackenv python .claude/skills/sanity-config/scripts/validate.py --configs <stem> [--cache DIR]
```

For each tehsil and form it prints the status, then:
- **FAIL lines**, with check ids `<layer>.<form>.<rule>.<check>`. Besides the
  checks themselves, `...coverage` names columns no column rule checks, and
  `...<rule>.fields` names a fields entry that matched nothing (a stale name,
  or a rule meant for the other form).
- **match lines**: what every glob matched (`--no-matches` hides them).
- **uid coverage**: ids present in only one of the two forms.

The "rows e.g." in FAIL lines are the failing rows' ids, not the bad values;
look the rows up in the data to see what's wrong. A config that breaks the
grammar prints CONFIG ERROR and every problem.

Errors on prod data are findings in their own right: either the data is wrong
(report it with the sample ids) or the rule is too strict (check the pipeline
code before loosening it).

## 4. Improve the config

Typical improvements, in rough order of value:
- **Require the key columns** in the form's `schema` rule, so a layer missing
  them fails instead of passing vacuously.
- **Split vector and Excel rules** when the names differ.
- **Globs over hard-coded years**: `total_cropable_area_ever_hydroyear_*`, not
  `..._2017_2023`. Years move with every regeneration. Make globs as specific
  as the literal text allows (`k_*-*`, not `k*`).
- **Bounds** from the pipeline's maths: areas `>= 0`, fractions `0..1`,
  percentages `0..100`, intensities `0..3`, categorical codes via
  `allowed_values`.
- **Relations** as `expression` table rules (see step 6).

Keep the config's style: a short comment above each rule saying what it
checks and why.

## 5. Prove the checks can fail

```bash
~/miniconda3/bin/conda run -n corestackenv python .claude/skills/sanity-config/scripts/mutation_check.py --configs <stem> [--cache DIR]
```

For every check in every rule it breaks a copy of the real data in exactly the
way that check should catch (each matched column separately, each expression
suffix separately) and confirms the same check now fails. Every check should
print `FIRES`. `SILENT` lists the columns or suffixes where the check let
broken data through. `NO ROWS` means too few usable rows to break it here
(e.g. every key is an ignored placeholder), and `NOTHING` that it matched
nothing in this data; try another tehsil. Re-run step 3 afterwards: real data
must still pass, apart from genuine data problems.

## 6. Cross-field checks (when the pipeline has arithmetic)

Relationships like "parts sum to total" or "cropped area <= croppable area"
are `expression` table rules; year-suffixed families use `{year}` (or
`{year}-{year}` for hydro years) in the column names. Derive them from the
pipeline code and test them on real data first
(`references/cross_field_example.py` shows a script for cropping intensity).
Keep a rule that fails on prod only when the data is wrong.

## 7. Report and commit

Summarise per config: what changed and why, validation results per tehsil,
mutation results, real data problems found (with row ids), and anything the
config can't catch (Excel zero-filling, cross-field gaps). When a rule fails on
real data because the data is wrong, keep the rule strict and report the data;
don't loosen rules to make prod pass. Run the unit tests
(`python -m unittest discover -s computing/sanity/tests -t .`), which load
every config. Show the diff. Commit only the config files, and only when the
user asks — the branch may have unrelated work in progress.

Many configs at once: the per-config work is independent, so it splits well
across parallel agents, one group of related configs each (e.g. hydrology,
change detection, terrain/drainage, land use/MWS, socio-economic). Have each
edit only its own configs, leave git and this skill alone, and report data
problems and skill issues back; then re-run steps 3 and 5 over everything.
