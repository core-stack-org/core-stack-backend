# ABP Quarterly Trajectory & Delta Ranks Pipeline (`abp_block_trajectory`)

Multilevel longitudinal pipeline tracking **14 quarters** (`March 2023 Baseline` through `June 2026`), **13 quarters of official NITI Aayog Composite Scores**, and **12 quarters of Overall Delta Rankings & Zones (`Zone1`-`Zone6`)** across NITI Aayog Aspirational Blocks.

## Methodological Highlights

- **Fiscal-Year Reset Guard**: Cumulative annual screening KPIs (Hypertension & Diabetes) reset every April 1 (Q1 June drops ~46 pp vs Q4 March). Full-FY gains compare `March 2026` to `March 2023 Baseline` (or `March 2025` for the 13 newly added blocks), while `June 2026` is compared YoY against `June 2025`.
- **Antyodaya-Style Momentum Clustering**: Computes 1D `MiniBatchKMeans` indices/clusters for `cs_level`, `cs_momentum` (total gain + OLS slope/year), `rank_consistency` (median rank + Top-100 quarters), and `kpi_improvement_breadth` (% of KPIs improving + mean gain across all 5 themes), plus a 4-cluster multi-dimensional trajectory archetype (`ACCELERATING_LEADER`, `RAPID_CATCHUP_IMPROVER`, `STEADY_MID_PERFORMER`, `HIGH_PRIORITY_STAGNANT`).

## Usage

```bash
# CLI
python -m computing.misc.abp_block_trajectory --state JHARKHAND --granularity district --detail-level compact --only-aspirational
python -m computing.misc.abp_block_trajectory --level country --zoom 5 --quarters 2025-26

# HTTP API
POST /api/v1/generate_abp_block_trajectory/
{"state": "BIHAR", "granularity": "district", "quarters": "2025-26", "only_aspirational": true, "return_result": true}
```
