# MODIS VCF Historical Tree Canopy Cover Pipeline (`vcf_forest`)

This pipeline joins 20 years of annual MODIS Vegetation Continuous Fields (MOD44B `250 m`, `2001-2020`) percent tree canopy cover to CoRE Stack boundaries across all geographic levels. Source: NASA EOSDIS MODIS MOD44B V006 via Development Data Lab SHRUG v2.2.

**Code links**: [indicators.py](indicators.py) (`176` lines) | [pipeline.py](pipeline.py) (`87` lines) | [vcf_forest_pipeline.yaml](vcf_forest_pipeline.yaml) | [System Architecture](../../../docs/multilevel_pipelines/OVERVIEW_AND_ARCHITECTURE.md) | [API Reference](../../../docs/multilevel_pipelines/API_AND_PARAMETER_REFERENCE.md)

## 1. Source Data and Spatial Aggregation

- **SQLite sidecar**: `data/base_resources/multilevel/vcf_forest.sqlite` (`596,173` source units x `62` columns covering `2001-2020` + `pc11subdist_wide` + `pc11dist_wide`).
- **Role alongside CoRE Stack LULC**: CoRE Stack's 10 m LULC covers `2017-2025`. MODIS VCF provides the missing 20-year historical tree-canopy baseline (`2001-2020`) for watershed restoration and afforestation tracking.
- **Aggregation rules** ([vcf_aggregation_rules()](indicators.py)):
  - `vcf_mean_<year>`: `weighted_mean` weighted by `vcf_num_cells` (`250 m` MODIS pixel count).
  - `vcf_min_<year>` / `vcf_max_<year>`: exact `min` / `max`.
  - `vcf_num_cells`: allocated `sum` (`extensive_w <= 1.0`).

## 2. Derived Indicators, Formulas, and Units

Computed in [derive_vcf_indicators()](indicators.py):

| Column | Formula / Rule | Unit |
| :--- | :--- | :--- |
| `vcf_latest_mean` | Latest annual mean tree canopy cover (`2020`). | `percent` |
| `vcf_baseline_5yr_mean` | Mean tree canopy cover over `2001-2005`. | `percent` |
| `vcf_mid_5yr_mean` | Mean tree canopy cover over `2011-2015`. | `percent` |
| `vcf_recent_5yr_mean` | Mean tree canopy cover over `2016-2020`. | `percent` |
| `vcf_net_change_pp` | `vcf_recent_5yr_mean - vcf_baseline_5yr_mean` (percentage points). | `percent` |
| `vcf_trend_pp_per_year` | OLS linear annual trend slope across `2001-2020`. | `percent/year` |
| `vcf_peak_mean` / `vcf_trough_mean` | Highest and lowest annual mean canopy cover across `2001-2020`. | `percent` |
| `vcf_interannual_sd` | Standard deviation of annual mean canopy cover across `2001-2020`. | `percent` |
| `vcf_canopy_class` | From `vcf_recent_5yr_mean`: `< 10%` `SPARSE`, `10–40%` `OPEN`, `40–70%` `MODERATE`, `>= 70%` `DENSE`. | `NA` |
| `vcf_trajectory_class` | From `vcf_net_change_pp`: `> +2.0 pp` `GAIN`, `-2.0` to `+2.0 pp` `STABLE`, `< -2.0 pp` `LOSS`. | `NA` |
| `vcf_<mean\|min\|max>_<year>` | Full 20-year annual series (`2001-2020`), included by default under `detail_level="full"`. | `percent` |

- **Range validation**: Checks `vcf_latest_mean`, `vcf_recent_5yr_mean`, and `vcf_peak_mean` inside `[0.0, 100.0] percent`.

## 3. API, CLI, and Optional Reduction Parameters

- **Endpoint**: `POST /api/v1/generate_vcf_forest/`
- **Options**:
  - `detail_level`: `"full"` (default — `12` summary + `60` annual columns), `"compact"` (`12` summary columns), or `"raw"`.
  - `years`: `"all"` (default), `"latest"`, `"2015-2020"`, or an explicit list.
  - `stats`: `"all"` (default) or any subset of `["mean", "min", "max"]`.
- **CLI example**:
  ```bash
  python -m computing.misc.vcf_forest --level state --state SIKKIM --detail-level compact
  ```

## 4. Known Caveats and References

- MODIS MOD44B measures woody canopy cover at `250 m` resolution and does not separate natural forest from mature tree plantations or orchards.
- **References**:
  - DiMiceli, C. et al. (2015). *MOD44B MODIS/Terra Vegetation Continuous Fields Yearly L3 Global 250m SIN Grid V006*. NASA EOSDIS Land Processes DAAC.
  - Asher, S., Garg, T., and Novosad, P. (2020). *The Ecological Impact of Transportation Infrastructure*. Economic Journal 130(629): 1173–1199.
  - Asher, S., Lunt, T., Matsuura, R., and Novosad, P. (2021). *SHRUG Open Data Platform*. World Bank Economic Review 35(4): 845–871.
  - SHRUG metadata: <https://docs.devdatalab.org/SHRUG-Metadata/Forest%20cover/Tables/vcf-metadata/>
