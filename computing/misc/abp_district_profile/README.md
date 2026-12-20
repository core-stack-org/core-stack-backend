# Pan-India ABP District Development Profile Pipeline (`abp_district_profile`)

Pan-India multilevel pipeline serving NITI Aayog's **765-district multi-ministry development profile** (`660 / 660 = 100.0%` match across all districts in CoRE Stack's admin boundary) alongside Aspirational District flags (`112 ADs`) and embedded Aspirational Block summaries.

## Datasets & Polarity Fixes

- Combines **20 multi-ministry district indicators**: PMJAY (empanelled hospitals, Ayushman cards, hospital admissions), NFHS-5 (stunting, public institutional births, 4+ ANC visits, adolescent women anaemia), RHS (functional sub-centres & PHCs), UDISE+ (primary, upper-primary, and secondary dropout rates for boys & girls), SBM (ODF+ villages), JJM (household tap water %), CGWB (annual groundwater recharge in `ha-m`), and Mission Antyodaya (micro-irrigation & FPO/PACS village share).
- **Fixes NITI Aayog portal metadata bugs**: UDISE+ dropout indicators (6 columns) are properly inverted so `HIGH` `school_retention_equity_cat_cluster` means high retention / low dropout; CGWB groundwater recharge is treated as volume (`ha-m`) rather than a negative percentage.
- **Antyodaya-Style MiniBatchKMeans Clustering**: Produces **6 category indices/clusters**, **1 overall district development index/cluster**, state benchmark gaps, and **4 multi-dimensional district archetypes** (`ADVANCED_BALANCED_DISTRICT`, `HUMAN_DEV_STRONG_AGRI_GAP_DISTRICT`, `HEALTH_INFRA_MODERATE_NUTRITION_GAP_DISTRICT`, `HIGH_PRIORITY_MULTI_DEFICIT_DISTRICT`).

## Usage

```bash
# CLI
python -m computing.misc.abp_district_profile --level country --zoom 5 --detail-level compact
python -m computing.misc.abp_district_profile --level state --state ODISHA --granularity district

# HTTP API
POST /api/v1/generate_abp_district_profile/
{"level": "state", "state": "ODISHA", "granularity": "district", "detail_level": "compact", "return_result": true}
```
