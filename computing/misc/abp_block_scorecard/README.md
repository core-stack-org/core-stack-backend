# ABP Block Scorecard & Clusters Pipeline (`abp_block_scorecard`)

Multilevel local-first CoRE Stack pipeline for NITI Aayog's **Aspirational Blocks Programme (ABP)** block scorecard (`https://abp.championsofchange.gov.in/`).

## Scope and Coverage

- **513 Aspirational Blocks** across 31 States/UTs (all 513 blocks including 29 West Bengal blocks via `ABP_KPI-Data.xlsx` March 2026 canonical FY 2025-26 full-year snapshot + June 2026 headline freshness).
- **Exact LGD village crosswalk**: `495 / 513` blocks mapped to `54,661` exact village polygons in `cs_admin_standard.gpkg` (isolating Aspirational Blocks inside multi-block revenue tehsils without contaminating sibling blocks).
- **Sparse-coverage integrity**: Non-aspirational areas are marked `NOT_ASPIRATIONAL_BLOCK` and never imputed. Higher rollups (`district`, `state`) report `abp_matched_blocks`, `abp_aspirational_village_share_pct`, and `PARTIAL_ASPIRATIONAL_COVERAGE`.

## Antyodaya-Style MiniBatchKMeans Clustering

1. **Feature Stage**: All 38 active KPIs + density-normalized social ratios (`shg_hh_per_village`, `banking_touchpoints_per_gp`) are polarity-aligned (LBW, SAM, MAM, groundwater extraction inverted), log1p-scaled for raw counts, and clustered with deterministic 1D `MiniBatchKMeans`. Ceiling-saturated indicators use 2-class (`LOW`/`HIGH`); constant `pm_kisan_aepb_pct` is kept raw and excluded from distorting the cluster mean.
2. **Category & Theme Stage**: Produces **11 sub-category indices/clusters**, **5 official NITI Aayog theme indices/clusters** (`health_nutrition`, `education`, `agriculture_water`, `basic_infrastructure`, `social_financial`), and **1 NITI theme-weighted overall index/cluster** (`30/30/20/15/5%`).
3. **Archetype Stage**: 4-cluster multi-dimensional `MiniBatchKMeans` across all 5 theme indices assigns an actionable development archetype (`BALANCED_HIGH_PERFORMER`, `INFRA_HEALTH_STRONG_EDU_GAP`, `MODERATE_EMERGING_MIXED`, `HIGH_PRIORITY_MULTI_DEFICIT`).

## Usage

```bash
# CLI
python -m computing.misc.abp_block_scorecard --state "ANDHRA PRADESH" --district "EAST GODAVARI" --block MAREDUMILLI --detail-level compact
python -m computing.misc.abp_block_scorecard --level state --state JHARKHAND --granularity district --only-aspirational

# HTTP API
POST /api/v1/generate_abp_block_scorecard/
{"state": "JHARKHAND", "district": "BOKARO", "block": "CHANDRAPURA", "detail_level": "compact", "return_result": true}
```
