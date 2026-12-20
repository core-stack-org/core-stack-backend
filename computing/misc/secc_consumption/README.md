# SECC 2012 Consumption and Poverty Pipeline (`secc_consumption`)

This pipeline joins small-area 2012 Socio-Economic and Caste Census (SECC) rural and urban household consumption (`INR/year`, 2012 prices) and poverty rates to CoRE Stack boundaries across all geographic levels. Source: SECC 2012 small-area estimates via Development Data Lab SHRUG v2.2.

**Code links**: [indicators.py](indicators.py) (`148` lines) | [pipeline.py](pipeline.py) (`87` lines) | [secc_consumption_pipeline.yaml](secc_consumption_pipeline.yaml) | [System Architecture](../../../docs/multilevel_pipelines/OVERVIEW_AND_ARCHITECTURE.md) | [API Reference](../../../docs/multilevel_pipelines/API_AND_PARAMETER_REFERENCE.md)

## 1. Source Data and Spatial Aggregation

- **SQLite sidecar**: `data/base_resources/multilevel/secc_consumption.sqlite` (`567,466` source units x `18` columns + `pc11subdist_wide` + `pc11dist_wide`).
- **Internal upstream diagnostic columns**: Upstream `_mean_p_miss`, `_core_p_miss`, `_target_weight_share`, and `_target_group_max_weight_share` are filtered out by [secc_aggregation_rules()](indicators.py) so user outputs contain only interpretable consumption and poverty indicators.
- **Aggregation rules**:
  - All consumption and poverty rate columns: `weighted_mean` weighted by `shrid_pc11_pca_tot_p` (Census 2011 total population) at `shrid_wide` level and by `village_row_count` when rolling up coded districts via `pc11dist_wide`.
  - `shrid_pc11_pca_tot_p`: allocated `sum` (`extensive_w <= 1.0`, zero double-counting).

## 2. Derived Indicators, Formulas, and Units

Computed in [derive_secc_indicators()](indicators.py):

| Column | Formula / Rule | Unit |
| :--- | :--- | :--- |
| `secc_cons_pc_combined` | Unified annual per-capita consumption (`rural` when rural-only, `urban` when urban-only, mean when both present). | `INR/year` |
| `secc_pov_rate_combined_pct` | Unified share of households below `31 INR/day` (2012 prices), expressed in percent (`0-100`). | `percent` |
| `secc_pov_rate_tend_combined_pct` | Unified share of households below the Tendulkar `33 INR/day` line (2012 prices), in percent (`0-100`). | `percent` |
| `secc_poverty_tier` | From `secc_pov_rate_tend_combined_pct`: `< 15%` `LOW`, `15–35%` `MEDIUM`, `>= 35%` `HIGH`. | `NA` |
| `secc_cons_pc_rural`, `secc_cons_rural` | Rural per-capita and household annual consumption (2012 INR). | `INR/year` |
| `secc_pov_rate_rural`, `secc_pov_rate_tend_rural` | Native rural poverty ratios (`0-1` scale). | `dimensionless` |
| `secc_cons_pc_urban`, `secc_cons_urban` | Urban per-capita and household annual consumption (2012 INR). | `INR/year` |
| `secc_pov_rate_urban`, `secc_pov_rate_tend_urban` | Native urban poverty ratios (`0-1` scale). | `dimensionless` |
| `shrid_pc11_pca_tot_p` | Census 2011 total population allocated to the geographic unit. | `count` |

- **Range validation**: Checks `secc_pov_rate_combined_pct` and `secc_pov_rate_tend_combined_pct` inside `[0.0, 100.0] percent` and `secc_cons_pc_combined >= 0.0`.

## 3. API, CLI, and Optional Reduction Parameters

- **Endpoint**: `POST /api/v1/generate_secc_consumption/`
- **Options**:
  - `detail_level`: `"full"` (default — all `13` columns), `"compact"` (`5` summary columns), or `"raw"` (`9` base source columns).
  - `sector`: `"both"` (default), `"rural"`, or `"urban"`.
- **CLI example**:
  ```bash
  python -m computing.misc.secc_consumption --state RAJASTHAN --district AJMER --block AJMER --sector rural
  ```

## 4. Known Caveats and References

- **Kerala exclusion in upstream SECC 2012 source**: The upstream SECC 2012 consumption table (SHRUG v2.2) contains `0` rows for Kerala (`pc11_state_id = 32`). For Kerala requests, this pipeline returns HTTP `200`, valid geometries, `matched_rows = 0`, and `secc_cons_status = "no_data"` without crashing (explicitly verified in [test_multilevel_api_40plus.py](../tests/test_multilevel_api_40plus.py)). Use [rwi](../rwi/README.md) for 2021 wealth coverage in Kerala.
- All Rupee values are in constant **2012 INR/year** (small-area estimates imputed from IHDS-II onto SECC 2012 assets).
- **References**:
  - Asher, S., Lunt, T., Matsuura, R., and Novosad, P. (2021). *SHRUG Open Data Platform*. World Bank Economic Review 35(4): 845–871.
  - SHRUG metadata: <https://docs.devdatalab.org/SHRUG-Metadata/SECC%20consumption/Tables/secc-cons-rural-metadata/>
