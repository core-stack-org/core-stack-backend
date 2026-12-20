# VIIRS Annual Night-Time Lights Pipeline (`viirs_nightlights`)

This pipeline joins annual VIIRS Day/Night Band night-time radiance (`2012-2023`, `nW/cm2/sr`) to CoRE Stack geographic boundaries across all levels. Source: Earth Observation Group VNL via Development Data Lab SHRUG v2.2.

**Code links**: [indicators.py](indicators.py) (`192` lines) | [pipeline.py](pipeline.py) (`87` lines) | [viirs_nightlights_pipeline.yaml](viirs_nightlights_pipeline.yaml) | [System Architecture](../../../docs/multilevel_pipelines/OVERVIEW_AND_ARCHITECTURE.md) | [API Reference](../../../docs/multilevel_pipelines/API_AND_PARAMETER_REFERENCE.md)

## 1. Source Data and Spatial Aggregation

- **SQLite sidecar**: `data/base_resources/multilevel/viirs_nightlights.sqlite` (`596,173` source units x `98` columns covering `2012-2023` for both `median`-masked and `average_masked` composites + `pc11subdist_wide` + `pc11dist_wide`).
- **Why summary indicators use `median`-masked radiance**: Median-masked annual composites suppress temporary agricultural fires, gas flares, and stray light better than `average_masked`. Both series remain available under `detail_level="full"`.
- **Aggregation rules** ([viirs_aggregation_rules()](indicators.py)):
  - `viirs_<cat>_mean_<year>`: `weighted_mean` weighted by `viirs_num_cells`.
  - `viirs_<cat>_sum_<year>`, `viirs_num_cells`: allocated `sum` (`extensive_w <= 1.0`).
  - `viirs_<cat>_min_<year>` / `viirs_<cat>_max_<year>`: exact `min` / `max`.

## 2. Derived Indicators, Formulas, and Units

Computed in [derive_viirs_indicators()](indicators.py):

| Column | Formula / Rule | Unit |
| :--- | :--- | :--- |
| `viirs_latest_radiance` | Latest annual median-masked mean radiance (`2023`). | `nW/cm2/sr` |
| `viirs_latest_sum_allocated` | Latest annual median-masked summed radiance allocated to unit (`2023`). | `nW/cm2/sr` |
| `viirs_baseline_3yr_mean` | Mean median-masked radiance over the first 3 years (`2012-2014`). | `nW/cm2/sr` |
| `viirs_recent_3yr_mean` | Mean median-masked radiance over the latest 3 years (`2021-2023`). | `nW/cm2/sr` |
| `viirs_change_abs` | `viirs_recent_3yr_mean - viirs_baseline_3yr_mean`. | `nW/cm2/sr` |
| `viirs_change_pct` | `(viirs_change_abs / viirs_baseline_3yr_mean) * 100` (computed only when baseline `> 0.05 nW/cm2/sr` to avoid division blow-up on dark settlements). | `percent` |
| `viirs_trend_per_year` | OLS linear slope across `2012-2023`. | `nW/cm2/sr/year` |
| `viirs_peak_radiance` / `viirs_peak_year` | Highest annual median-masked mean radiance and its calendar year. | `nW/cm2/sr` / `year` |
| `viirs_is_lit` | `1` when `viirs_recent_3yr_mean >= 0.25 nW/cm2/sr`, else `0`. | `boolean` |
| `viirs_activity_tier` | From `viirs_recent_3yr_mean`: `< 0.5` `LOW`, `0.5–2.5` `MEDIUM`, `>= 2.5` `HIGH`. | `NA` |
| `viirs_<median\|average_masked>_<mean\|sum\|max\|min>_<year>` | Full 12-year series (`2012-2023`), included by default under `detail_level="full"`. | `nW/cm2/sr` |

- **Range validation**: Checks `viirs_latest_radiance` and `viirs_recent_3yr_mean >= -10.0 nW/cm2/sr` (small negative sensor noise near zero is physically possible in VIIRS background subtraction).

## 3. API, CLI, and Optional Reduction Parameters

- **Endpoint**: `POST /api/v1/generate_viirs_nightlights/`
- **Options**:
  - `detail_level`: `"full"` (default), `"compact"` (`12` summary columns), or `"raw"`.
  - `categories`: `"all"` (default), `["median"]`, or `["average_masked"]`.
  - `years`: `"all"` (default), `"latest"`, `"2020-2023"`, or an explicit list.
  - `stats`: `"all"` (default) or any subset of `["mean", "sum", "max", "min"]`.
- **CLI example**:
  ```bash
  python -m computing.misc.viirs_nightlights --level country --zoom 5 --detail-level compact
  ```

## 4. Known Caveats and References

- Small dark villages can have `viirs_change_pct = NULL` when `viirs_baseline_3yr_mean <= 0.05 nW/cm2/sr`; use `viirs_change_abs` and `viirs_trend_per_year` for newly electrified rural settlements.
- **References**:
  - Elvidge, C. D. et al. (2021). *Annual Time Series of Global VIIRS Nighttime Lights Derived from Monthly Averages: 2012 to 2019* (Earth Observation Group VNL v2). Remote Sensing 13(5): 922.
  - Henderson, J. V., Storeygard, A., and Weil, D. N. (2011). *Measuring Economic Growth from Outer Space*. American Economic Review 102(2): 994–1028.
  - Asher, S., Lunt, T., Matsuura, R., and Novosad, P. (2021). *SHRUG Open Data Platform*. World Bank Economic Review 35(4): 845–871.
  - SHRUG metadata: <https://docs.devdatalab.org/SHRUG-Metadata/Night-time%20lights/Tables/viirs-annual-metadata/>
