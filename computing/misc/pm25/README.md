# PM2.5 Air Pollution Pipeline (`pm25`)

This pipeline joins annual ground-level fine particulate matter (PM2.5) concentration (`1998-2020`, `ug/m3`) to CoRE Stack geographic boundaries across all levels. Source: WUSTL ACAG V5.GL.02 via Development Data Lab SHRUG v2.2.

**Code links**: [indicators.py](indicators.py) (`172` lines) | [pipeline.py](pipeline.py) (`84` lines) | [pm25_pipeline.yaml](pm25_pipeline.yaml) | [System Architecture](../../../docs/multilevel_pipelines/OVERVIEW_AND_ARCHITECTURE.md) | [API Reference](../../../docs/multilevel_pipelines/API_AND_PARAMETER_REFERENCE.md)

## 1. Source Data and Spatial Aggregation

- **SQLite sidecar**: `data/base_resources/multilevel/pm25.sqlite` (`596,173` source units x `71` columns + `pc11subdist_wide` + `pc11dist_wide`).
- **Aggregation rules** ([pm25_aggregation_rules()](indicators.py)):
  - `pm25_mean_<year>`: `weighted_mean` weighted by `pm25_num_cells` (raster pixel count).
  - `pm25_min_<year>` / `pm25_max_<year>`: exact `min` / `max` across contributing units.
  - `pm25_num_cells`: allocated `sum` (`extensive_w <= 1.0`, zero double-counting).

## 2. Derived Indicators, Formulas, and Units

Computed in [derive_pm25_indicators()](indicators.py):

| Column | Formula / Rule | Unit |
| :--- | :--- | :--- |
| `pm25_latest_mean` | Annual mean PM2.5 in latest available year (`2020`). | `ug/m3` |
| `pm25_baseline_5yr_mean` | Mean of annual means over the first 5 years (`1998-2002`). | `ug/m3` |
| `pm25_recent_5yr_mean` | Mean of annual means over the latest 5 years (`2016-2020`). | `ug/m3` |
| `pm25_change_abs` | `pm25_recent_5yr_mean - pm25_baseline_5yr_mean`. | `ug/m3` |
| `pm25_change_pct` | `(pm25_change_abs / pm25_baseline_5yr_mean) * 100` (when baseline `> 0`). | `percent` |
| `pm25_trend_per_year` | Ordinary least squares (OLS) linear slope across `1998-2020`. | `ug/m3/year` |
| `pm25_peak_mean` | Highest annual mean PM2.5 across `1998-2020`. | `ug/m3` |
| `pm25_peak_year` | Calendar year of `pm25_peak_mean`. | `year` |
| `pm25_years_above_naaqs_40` | Count of years with annual mean `> 40.0 ug/m3` (India NAAQS annual limit). | `count` |
| `pm25_years_above_who_5` | Count of years with annual mean `> 5.0 ug/m3` (WHO 2021 annual guideline). | `count` |
| `pm25_overall_max` | Maximum pixel-level PM2.5 across all years. | `ug/m3` |
| `pm25_risk_tier` | From `pm25_recent_5yr_mean`: `< 15` `LOW`, `15–40` `MODERATE`, `40–60` `HIGH`, `>= 60` `SEVERE`. | `NA` |
| `pm25_<mean\|min\|max>_<year>` | Full 23-year annual series (`1998-2020`), included by default under `detail_level="full"`. | `ug/m3` |

- **Range validation**: Checks `pm25_latest_mean`, `pm25_recent_5yr_mean`, and `pm25_overall_max` inside `[0.0, 1000.0] ug/m3`.

## 3. API, CLI, and Optional Reduction Parameters

- **Endpoint**: `POST /api/v1/generate_pm25/`
- **Options**:
  - `detail_level`: `"full"` (default — `13` summary + `69` annual columns), `"compact"` (`13` summary columns), or `"raw"` (`pm25_num_cells` + annual columns).
  - `years`: `"all"` (default), `"latest"`, `"2016-2020"`, or `[2018, 2019, 2020]`.
  - `stats`: `"all"` (default) or any subset of `["mean", "min", "max"]`.
- **CLI example**:
  ```bash
  python -m computing.misc.pm25 --state JHARKHAND --district BOKARO --block CHANDRAPURA --detail-level compact
  ```

## 4. Known Caveats and References

- Estimates come from satellite Aerosol Optical Depth (AOD) models calibrated to ground monitors; local micro-hotspots inside a village may exceed the annual mean.
- **References**:
  - van Donkelaar, A. et al. (2021). *Monthly Global Estimates of Fine Particulate Matter and Their Uncertainty* (WUSTL ACAG V5.GL.02). Environmental Science & Technology 55(22): 15287–15300.
  - Asher, S., Lunt, T., Matsuura, R., and Novosad, P. (2021). *SHRUG Open Data Platform*. World Bank Economic Review 35(4): 845–871.
  - SHRUG metadata: <https://docs.devdatalab.org/SHRUG-Metadata/PM2.5%20pollution/Tables/pm25-metadata/>
