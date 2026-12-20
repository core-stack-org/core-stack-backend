# Sixth Economic Census 2013 Pipeline (`economic_census`)

This pipeline joins Sixth Economic Census (`2013`) non-farm enterprise and employment counts to CoRE Stack boundaries across all geographic levels. Source: MoSPI Sixth Economic Census (2013) via Development Data Lab SHRUG v2.2.

**Code links**: [indicators.py](indicators.py) (`146` lines) | [pipeline.py](pipeline.py) (`87` lines) | [economic_census_pipeline.yaml](economic_census_pipeline.yaml) | [System Architecture](../../../docs/multilevel_pipelines/OVERVIEW_AND_ARCHITECTURE.md) | [API Reference](../../../docs/multilevel_pipelines/API_AND_PARAMETER_REFERENCE.md)

## 1. Source Data and Spatial Aggregation

- **SQLite sidecar**: `data/base_resources/multilevel/economic_census.sqlite` (`546,855` source units x `139` columns + `pc11subdist_wide` + `pc11dist_wide`).
- **Aggregation rules** ([ec13_aggregation_rules()](indicators.py)):
  - Every `ec13_*` enterprise and worker count column aggregates via allocated `sum` (`extensive_w <= 1.0`, zero double-counting when rolling up multi-village `shrid2` units or post-2011 split districts).
  - Internal `_mean_p_miss` / `_target_weight_share` diagnostic columns are omitted from output tables.

## 2. Derived Indicators, Formulas, and Units

Computed in [derive_ec13_indicators()](indicators.py):

| Column | Formula / Rule | Unit |
| :--- | :--- | :--- |
| `ec13_emp_all` | Total non-farm employment allocated to the unit (`2013`). | `count` |
| `ec13_count_all` | Total count of non-farm enterprises allocated to the unit (`2013`). | `count` |
| `ec13_female_emp_share_pct` | `(ec13_emp_f / ec13_emp_all) * 100`, clipped to `[0, 100]`. | `percent` |
| `ec13_female_owner_share_pct` | `(ec13_count_own_f / ec13_count_all) * 100`, clipped to `[0, 100]`. | `percent` |
| `ec13_hired_emp_share_pct` | `(ec13_emp_hired / ec13_emp_all) * 100`, clipped to `[0, 100]`. | `percent` |
| `ec13_private_emp_share_pct` | `(ec13_emp_priv / ec13_emp_all) * 100`, clipped to `[0, 100]`. | `percent` |
| `ec13_mean_firm_size` | `ec13_emp_all / ec13_count_all` (average workers per enterprise). | `count` |
| `ec13_enterprise_tier` | From `ec13_emp_all`: `< 25` `LOW`, `25–150` `MEDIUM`, `>= 150` `HIGH`. | `NA` |
| Core breakdown (`19` columns) | Gender (`emp_f`/`emp_m`), hired/unhired, public/private, owner gender, SC/ST/OBC ownership, and firm-size bins (`size20`, `size50`, `size100`, `size101`). | `count` |
| SHRIC industry breakdown (`ec13_<emp\|count>_shric_<id>`) | Detailed harmonized industry-group counts (included by default under `detail_level="full"`). | `count` |

- **Range validation**: Checks `ec13_emp_all >= 0.0` and `ec13_count_all >= 0.0`.

## 3. API, CLI, and Optional Reduction Parameters

- **Endpoint**: `POST /api/v1/generate_economic_census/`
- **Options**:
  - `detail_level`: `"full"` (default — `156` total columns with SHRIC breakdown), `"compact"` (`8` summary columns), or `"raw"`.
  - `include_industry_breakdown`: `true` (default) or `false` to omit the 100+ `ec13_*_shric_*` industry columns while keeping all `27` summary + core columns.
- **CLI example**:
  ```bash
  python -m computing.misc.economic_census --state GUJARAT --district AHMADABAD --block AHMADABAD --detail-level compact
  ```

## 4. Known Caveats and References

- The Sixth Economic Census covers **non-farm** establishments (manufacturing, trade, services, livestock/forestry enterprises) and excludes crop production and plantation agriculture.
- **References**:
  - Ministry of Statistics and Programme Implementation (MoSPI), Government of India (2016). *Sixth Economic Census (2013)*.
  - Asher, S., Lunt, T., Matsuura, R., and Novosad, P. (2021). *SHRUG Open Data Platform*. World Bank Economic Review 35(4): 845–871.
  - SHRUG metadata: <https://docs.devdatalab.org/SHRUG-Metadata/Economic%20Census/Tables/ec13-metadata/>
