# Typing the local drought pipeline: what it cost and what it showed

Question: does adding type annotations to `computing/drought/local` change how many properties are worth testing, or of what kind?
This file records the typing side (numbers and what the tools found). The property comparison is a separate step (see the end).

## The three states, each in git

| State | Where | Coverage (typed / typable) | Pyrefly `default` | Pyrefly `strict` | Typeguard on the maintainers' 107 tests |
| --- | --- | --- | --- | --- | --- |
| Untyped | `dev` (`acd58a75`) | 0 % (0 / 800) | 17 (12 errors, 5 warnings) | 631 (626 errors, 5 warnings; 614 are unannotated parameters or returns) | not applicable; 107 pass |
| `pyrefly infer`, as generated | first commit of `drought-types-annotated` (`2d3f16f9`) | 30.9 % (247 / 800) | 27 (21 errors, 6 warnings) | 511 (505 errors, 6 warnings) | 7 fail (six through one wrong annotation, `causality_columns`; one is `http=None`, see below) |
| Annotated and refined | tip of `drought-types-annotated` (`4c69dff1`) | 100 % (805 / 805, no `Any`) | 44 (38 errors, 6 warnings) | 49 (43 errors, 6 warnings) | 1 fails (a maintainers' test, see below) |

The commit hashes are those of the local branch when this was written; they change if the branch is rebased.

Every number in the table was measured on **Python 3.10.22** (production is Python 3.10) with NumPy 1.26.4, Shapely 2.0.2, SciPy 1.15.3, rasterio 1.4.4, Fiona 1.10.1,
typeguard 4.7.0 and Pyrefly 1.5.3 (`--python-version 3.10 --python-interpreter-path <that interpreter>`), in a clean environment outside the repository.
geopandas and pandas were not installed, so any Pyrefly error involving them is not counted. The modules are the 15 of `computing/drought/local`
(config, weeks, rules, grid, store, status, onset, rainfall, vegetation, moisture, cropland, classify, mws, pipeline, download), plus `arrays.py` on the typed branch (800 typable items on `dev`'s 15 modules, 805 with `arrays.py`).
Pyrefly counts include warnings; the split is given. There is no `pyrefly.toml` (the hydrology branch's sets `preset = "default"`; pass `--preset` on the command line here).

More errors on the typed code does not mean worse code: an unannotated parameter is `Any`, so the untyped code has less for Pyrefly to check.

Executable code is unchanged: with annotations, imports and new type names stripped, and tuple assignments split, the syntax tree of every module equals the one on `dev`.
The only functions or classes added are the `TypedDict`s and `Protocol`s, and the only assignments added are type aliases. On Python 3.10: untyped, the maintainers' 107 tests pass
(`python -m unittest` and `pytest`); typed, with typeguard, 106 pass and 1 fails (the known one), and the same 107 pass without it. All 16 modules import, at every one of the 17 commits.

Earlier measurements were made on a larger base: the scaffold branch `drought-pbt-tests` (`daa14344`), with 701 tests of a first-draft property suite.
There the inferred state had 13 failures under typeguard and the annotated state 1. The sections on typeguard below draw on both bases and say which.

## What `pyrefly infer` did

Run to a fixed point (four passes). It adds only what it can prove from the code: return types, parameters with defaults or one typed call site.
It left two thirds of the items untyped and got some wrong: `causality_columns -> list[...list[None]]`, `latitude_limit(kerala: int)` (the code and tests use floats),
`to_sinusoidal(coords: int)`, `layer_path(short_name: dict | int | str)`, `chirps_days_on_server(http: Session)`, bare `ndarray` everywhere (Pyrefly's `default` count went from 17 to 27), `Module[...]` (invalid, a NameError at import) and `typing.Self` (Python 3.11 and up; production is 3.10).

## What typeguard found

Typeguard checks every annotation against the real values during the tests. On the inferred state, with the larger suite of the scaffold branch, it found four wrong annotations (13 failing tests); with only the maintainers' tests on `dev` it finds the `causality_columns` one (6 tests) and the `http=None` test (7 failures in all).
During completion, on the scaffold branch's suite, the first typeguard run over the low-level modules had 40 failures, all over-narrow annotations, mostly in `rules.py`: the functions take lists, `np.bool_`
and plain ints, so their inputs had to be `ArrayLike`, not `float | NDArray`. A second pass found `_uint16` (called with a list) and `_ints`.

Remaining failure: `test_download.py::ChirpsListingTests::test_refused_listing_leaves_the_rest_for_the_next_run` passes `http=None` to `run_chirps`, annotated `Session`.
The listing function is mocked there, so the value is never used. The annotation was kept (the code needs a real session in production).

The functions of `download.py` that the maintainers' tests never reach were exercised separately under typeguard with realistic inputs (layer paths, composites,
CRS comparison, env file, manifests, granule parsing, GeoTIFF writing, the India mask and MODIS grid): no type errors.

## What Pyrefly still reports (44 at `default`)

Sorted by reading each message (not every case was run down), on the earlier scaffold-branch base, which gave the same total of 44. Untyped, the same check gave 17.

About 25 are limits of the tools, not of the code: 18 come from rasterio's `Window` offsets being typed `float`, which then fail in `range`, `np.zeros` and `np.full`
(`classify.py`, `cropland.py`, `grid.py`, `moisture.py`, `mws.py`, `vegetation.py`); 4 are missing SciPy stubs; 2 are a rasterio stub for `update_tags`/`bidx`
(`download.py`, `store.py`); 1 is a NumPy stub mismatch (`mws.py`). (Pyrefly's bundled stubs use NumPy 2 while the project pins NumPy 1.26.)

The other 19 are places where the types show a real inconsistency, not bugs that fail today:

- scalar-or-array unions (6): `rules.dry_weeks`, `dry_spell_in_window` and `dry_spell_weeks` return `NDArray | np.bool_` while `rainfall.season_dry_spells` and `mws.py` take arrays;
  overloads would remove them;
- Optional values that are never `None` when used but are not narrowed (9: `vegetation.py`, `cropland.py`, `onset.py`). These predate the annotations: the untyped code has the same nine;
- `classify.py` passes `list[str | None]` where `write_stack` takes `Sequence[str]` (1); `download.download_granule` is declared `Path` but Pyrefly cannot prove its retry loop always returns
  or raises (1); `pipeline.stage_list` has a redundant `str()` (2 warnings, one place).

Counts by kind can be regenerated with `pyrefly check --preset default --python-version 3.10 --python-interpreter-path <3.10 python> --output-format json <modules>`.

## Refinements after the first annotation pass

- `arrays.py`: `Scalar` and `ScalarOrArray` replace `float | NDArray[Any]` in onset, rainfall and cropland, so NumPy scalars (`np.float32`, `np.int64`) are accepted;
  checked under typeguard. This closes the gap described below.
- `config.py`: `Stage`, `Product` and `InputName` are `Literal` types, used by `pipeline` (`STAGES`, `stage_list`, `season_outputs`, `clear_outputs`),
  `status` (`STAGE_INPUTS`, `stage_can_run`, `stages_done`, the gap lists) and `Paths.modis`/`modis_layer`; `status.SeasonState` types the four states.
  Under typeguard an unknown stage or product is now a `TypeCheckError` where the code raises `KeyError` (or, for `stage_list`, a `ValueError` for strings, which stays).
- `grid.lonlat_at` and `sinusoidal_xy` have overloads: array in, arrays out. This removed the four Pyrefly errors where their result met `lookup_index`.
- The 19 module constants assigned as tuples got their types from declarations on the lines above (`NONE: int` ...), with no change to the assignments.

## What could not be added, and why

- Overloads for the `rules` functions (`dry_weeks`, `dry_spell_in_window`, `dry_spell_weeks`): whether an array comes back depends on the input's number of dimensions
  (a 1-D input gives a NumPy scalar), and NumPy's types cannot say that. A wrong overload would make typeguard fail on the tests' 1-D inputs. The shape contract stays in the tests.
- Dtypes on the 73 lines that use `NDArray[Any]`: typeguard checks that a value is an `ndarray` but not its dtype, so a dtype claim could not be verified at run time, and Pyrefly's
  rasterio stubs are mismatched (above). Where the code fixes a dtype it is already stated (`np.uint8` class codes, `np.float32` bands).
- Units (percent, percent x 100, millimetres) and the shape of `status.json` (a nested `TypedDict`): both would need casts or changes to the code that builds them.

## Annotations that are less accurate than they look

- Numpy scalars: `float | NDArray[Any]` rejected `np.float32` and `np.int64`, which the code accepts (only `np.float64` is a `float` subclass).
  Nothing in the tests passed them, so typeguard was silent; the refinement above fixed the annotations, but no test covers it.
- `rainfall.spi` fails with a `TypeError` when every argument is a scalar (it assigns into a 0-d result); the type cannot say "at least one array".
- `Granule` and `ModisGrid` are `Protocol`s describing `SimpleNamespace` values; typeguard checks them only loosely.

## To reproduce

    python -m pytest computing/drought/local --typeguard-packages=computing.drought.local   # needs pytest and typeguard
    pyrefly check --preset default --python-version 3.10 computing/drought/local/[a-z]*.py   # also --preset strict; skip test_*.py
    pyrefly coverage report --python-version 3.10 computing/drought/local/[a-z]*.py          # summary: n_typed, n_typable, n_any
    git diff dev -- computing/drought/local/*.py

## The baseline property list and what the types enforce

`property-table.csv` (this folder) lists every property of the nine scaffold folders at `drought-pbt-tests` (commit `daa14344`; this branch and `dev` do not have those folders), one row each:
area, id, file, status (written or stub), kind, whether the types enforce it, a note, and the description. It was extracted from the test files by script;
the kind and the types column were assigned by reading each description (by Claude; a spot check by a person is still to do).

533 properties, 31 written and 502 stubs. (Earlier figures of "about 620 tests" counted 91 self-checks of the scaffolding, which are not properties.
The first-draft suite, 201 written tests with no ids, is separate and not in the table.)

| Kind | Count | | Types enforce it? | Count |
| --- | --- | --- | --- | --- |
| example (pinned values) | 151 | | no | 519 |
| invariant | 124 | | part, static only: nine dtype claims and one key set (ST4) | 10 |
| oracle (equals a restatement) | 107 | | part, at run time: a dict's key and value types, or a closed set of names | 4 |
| metamorphic | 68 | | fully | 0 |
| stateful | 34 | | | |
| finding (defect or observation to pin) | 28 | | | |
| error case | 21 | | | |

"Part" means one clause of the description is a type claim (a dtype that is annotated but not checked by typeguard, the key and value types of a returned dict, a closed set of names),
while the main claim is about values. The 14 are in the CSV, with a note each. Two properties describe behaviour that the closed name sets now change: OC2 and PA2 expect a `KeyError`
for an unknown stage or product, which is now a type error.

### What the typing work found that no property in the list covers

- NumPy scalars (`np.float32`, `np.int64`) as inputs to the onset, rainfall, vegetation and cropland formulas: accepted by the code, rejected by the first annotations.
- `rainfall.spi` raises a `TypeError` when every argument is a scalar.
- Whether a `rules` function returns an array or a NumPy scalar depends on the number of dimensions of its input (the properties test values, not return kinds).
- Which functions accept lists, 0-d arrays and `np.bool_`: the annotations had to be widened to `ArrayLike` in `rules.py` for lists the tests pass (DW7 covers lists only for `dry_weeks`).

## Pilot: deriving the properties blind, for the severity rule

Question: if the properties are derived afresh from the code, does the typed code give a different list from the untyped code? This is a pilot on one area, the severity rule
(`rules.py`: `vci_class`, `mai_class`, `sown_class`, `rain_trigger`, `window_class`, `weekly_labels`, `season_counts`; `classify.py`: `window_classes`, `classify_arrays`,
`classify_season`, `publish`, `is_current`, `inputs_stamp` and the file-name helpers). I chose it because its functions take scalars, lists and arrays, which is where annotations should matter most.

**Method.** Four agents (Claude, the same model that wrote the table), each with its own copy of `computing/drought/local` exported with `git archive`: two of the typed code (`4c69dff1`) and two of
the untyped code (`acd58a75`). A copy has no git history, no property tests, no notes and no study files, and a stand-in settings module so that the package imports. Each agent was told to read only its
copy and to list the properties it would want a Hypothesis suite to pin (examples, invariants, oracle, metamorphic, stateful, error cases, findings), and was not told about typing or the comparison. Four other agents then matched each list
against the 58 `rules` rows of `property-table.csv` ("same", "partial" or none), seeing only the rows and one list, with no condition named. A last agent grouped the 128 properties that matched no row into clusters of the same claim.

| Run | Code | Properties | Same | Partial | No row | Rows touched (of 58) |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | typed | 87 | 30 | 23 | 34 | 47 |
| 4 | typed | 83 | 28 | 22 | 33 | 50 |
| 2 | untyped | 95 | 36 | 25 | 34 | 52 |
| 3 | untyped | 92 | 47 | 18 | 27 | 51 |

A row is touched when a derived property matched it as "same" or "partial". The matchers were not equally strict (the one for run 3 marked more as "same"), so the comparison uses rows touched, not the "same" counts.

**What it shows**

- Rows touched: typed 47 and 50, untyped 52 and 51. The two typed runs differ from each other by 3.
- Agreement between runs (Jaccard of the rows touched): 0.80 for the two typed runs, 0.87 for the two untyped runs, 0.83 to 0.92 for the four typed-against-untyped pairs. A typed run is no further from an untyped run than two runs of the same code are from each other.
- No row is touched only by typed runs. One row (IM9) is touched only by untyped runs. Three rows are touched by no run: IM7, IM10 and RT7.
- The typed lists are about 9 % shorter (85 properties on average against 93.5). With two runs each, I cannot say this is more than noise.
- 128 properties match no row (27 to 34 per run). They fall into 72 clusters: 29 were found by both conditions, 2 by both untyped runs only (class codes outside 0 to 2 are not validated; `inputs_stamp` raises on a missing file), and none by both typed runs only.
  The rest were found by one author (typed 28, untyped 13). Most are about `classify_season`, `publish`, `is_current`, `inputs_stamp` and `classify_arrays`, which the baseline table covers thinly, in both conditions.
- Of 12 clusters that are about types (accepted input types, dtypes, shapes, scalar or array return), typed authors wrote 9 and untyped authors 5, and only 2 were found by both conditions
  (`classify_arrays` needs a boolean `crop` mask: all four runs; inconsistent pixel shapes raise: one typed and one untyped run). The grouping agent judged these by hand and some are borderline.

**Reading.** For this area the typed code did not give a different list of properties, and no property that only typing produces was found twice. The type-level claims the agents wrote
(lists and float32 accepted, a string raises `ValueError`, a scalar gives a 0-d array, not a NumPy scalar) are the ones in the section above on what no property covers.
The measure of what types enforce stays the 14 of 533 in the table.

**Limits.** One area, two runs per condition. The table, the derivations and the matching come from the same model, so they are not independent. The agents were told to read only their copy, which was not enforced;
all four reported that they did. Only run 1 ran file-based checks (in temporary folders); the others read the file functions or used mocks, so those claims are unchecked against real files. The lists, the matches and the clusters are not
committed (they are in a scratch folder); the numbers above are what they gave.

## Still to do: the rest of the comparison

The blind derivation is done for one area (see the pilot above). Repeating it for the other eight areas, with more runs, would show whether the result holds. Then, once bodies are written
(on the property-test branches, so both states share the tests), plant deliberate faults and count what the tests alone, Pyrefly alone and the tests with typeguard each catch.
