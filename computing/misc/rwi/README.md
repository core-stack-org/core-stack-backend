# Relative Wealth Index and 2021 Population Pipeline (`rwi`)

This pipeline joins the 2021 Relative Wealth Index (`2.4 km` grid) and 2021 High Resolution Settlement Layer (`30 m` grid) satellite population estimates to CoRE Stack boundaries across all geographic levels. Source: Chi et al. (2022) and CIESIN HRSL via Development Data Lab SHRUG v2.2.

**Code links**: [indicators.py](indicators.py) (`127` lines) | [pipeline.py](pipeline.py) (`87` lines) | [rwi_pipeline.yaml](rwi_pipeline.yaml) | [System Architecture](../../../docs/multilevel_pipelines/OVERVIEW_AND_ARCHITECTURE.md) | [API Reference](../../../docs/multilevel_pipelines/API_AND_PARAMETER_REFERENCE.md)

## 1. Source Data and Spatial Aggregation

- **SQLite sidecar**: `data/base_resources/multilevel/rwi.sqlite` (`596,173` source units x `11` clean columns + `pc11subdist_wide` + `pc11dist_wide`).
- **Aggregation rules** ([rwi_aggregation_rules()](indicators.py)):
  - `rwi_mean`, `rwi_mean_error`: `weighted_mean` weighted by `rwi_num_cells` (`2.4 km` RWI pixel count).
  - `rwi_min`, `rwi_max`, `rwi_min_error`, `rwi_max_error`: exact `min` / `max`.
  - `pop_2021_sum`, `rwi_num_cells`, `rwi_error_num_cells`, `pop_2021_num_cells`: allocated `sum` (`extensive_w <= 1.0`, zero double-counting).

## 2. Derived Indicators, Formulas, and Units

Computed in [derive_rwi_indicators()](indicators.py):

| Column | Formula / Rule | Unit |
| :--- | :--- | :--- |
| `rwi_mean` | Mean Relative Wealth Index (standardized z-score: mean `0`, SD `1` across India). | `dimensionless` |
| `rwi_min` / `rwi_max` | Minimum and maximum RWI tile inside the geographic unit. | `dimensionless` |
| `rwi_spread` | `rwi_max - rwi_min` (internal spatial wealth inequality inside the unit). | `dimensionless` |
| `rwi_wealth_tier` | From `rwi_mean`: `< -0.35` `LOW`, `-0.35` to `0.35` `MEDIUM`, `> 0.35` `HIGH`. | `NA` |
| `pop_2021_sum` | Estimated 2021 HRSL satellite population allocated to the unit. | `count` |
| `pop_2021_density_km2` | `pop_2021_sum / area_km2` (using unsimplified `EPSG:7755` polygon area). | `persons/km2` |
| `rwi_mean_error`, `rwi_min_error`, `rwi_max_error` | Model prediction error of the RWI estimator (optional via `include_error_metrics`). | `dimensionless` |
| `rwi_num_cells`, `rwi_error_num_cells`, `pop_2021_num_cells` | Raster pixel counts inside the unit. | `count` |

- **Range validation**: Checks `rwi_mean` inside `[-5.0, 5.0]` and `pop_2021_sum >= 0.0`.

## 3. API, CLI, and Optional Reduction Parameters

- **Endpoint**: `POST /api/v1/generate_rwi/`
- **Options**:
  - `detail_level`: `"full"` (default — all `13` RWI, error, population, spread, density, and tier columns), `"compact"` (`6` core columns), or `"raw"` (`10` base source columns).
  - `include_error_metrics`: `true` (default) or `false` to omit the `4` model error columns.
- **CLI example**:
  ```bash
  python -m computing.misc.rwi --level district --state KERALA --district ALAPPUZHA
  ```

## 4. Known Caveats and References

- RWI values are standardized z-scores relative to India (`mean 0, SD 1`); they measure relative asset wealth, not direct monetary income in INR.
- Multi-village source units (SHRID2) allocate `pop_2021_sum` using Census 2011 shares so tehsil, district, and state sums do not double-count people.
- **References**:
  - Chi, G., Fang, H., Chatterjee, S., and Blumenstock, J. E. (2022). *Microestimates of wealth for all low- and middle-income countries*. PNAS 119(3): e2113658119.
  - CIESIN, Columbia University (2016; 2021 update). *High Resolution Settlement Layer (HRSL)*.
  - Asher, S., Lunt, T., Matsuura, R., and Novosad, P. (2021). *SHRUG Open Data Platform*. World Bank Economic Review 35(4): 845–871.
  - SHRUG metadata: <https://docs.devdatalab.org/SHRUG-Metadata/>
