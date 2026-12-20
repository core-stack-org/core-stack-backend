"""
Low-cost, zero-MCP one-call Place Dossier & self-describing Data Catalog for
CoRE Stack Public API v2.

Designed so humans, field NGOs, researchers (Python/R/Excel/QGIS), scripts, and
lightweight coding assistants can retrieve everything CoRE Stack knows about a
location or entity in **one deterministic authenticated HTTP call** — without
paying multi-turn MCP/LLM token overhead — while preserving every core benefit
of CoRE Stack:
- ``X-API-Key`` partner attribution & governance
- Demand-driven auto-precompute queuing when a geography lacks generated layers
- Hydrological MWS + Village + River Basin + Surface Waterbody + KYL + 40+
  thematic and multilevel socio-environmental datasets with explicit units and coded-field legends
- CC-BY-SA 4.0 & community Gram Sabha primary-data stewardship notices
- Direct CSV export and Landscape Explorer deep links.
"""

from __future__ import annotations

import csv
import io
import json
from pathlib import Path
import re
import threading
from typing import Any
from urllib.parse import urlencode

from utilities.gee_utils import valid_gee_text
from utilities.location_codes import build_point_location_codes
from utilities.openmeteo_format import (
    flat_kyl_indicator_payload,
    fortnight_structure_from_mws,
    tehsil_structure_from_dict,
)
from utilities.renderers import round_floats

from .aggregation import extract_mws_area_map, summarize_tehsil_payload
from .dataset_filters import (
    EXTRA_COVERAGE_DATASET_SPECS,
    TEHSIL_DATA_TYPE_DOCS,
    canonical_coverage_dataset_token,
    canonical_tehsil_data_token,
    compact_tehsil_payload,
    filter_kyl_indicator_payload,
    filter_tehsil_fields,
    filter_tehsil_mws_ids,
    filter_tehsil_payload,
    filter_tehsil_years,
    parse_fields_filter,
    parse_tehsil_data_filter,
    parse_years_filter,
)
from .location_code_service import (
    build_point_codes_with_admin,
    encode_entity_location_codes,
    get_tehsil_reference_point,
    record_geography_demand,
    resolve_location_code_full,
    resolve_locality_reference,
    resolve_request_coordinates,
)
from .views import (
    excel_file_exists,
    get_mws_json_from_kyl_indicator,
    get_mws_time_series_data,
    get_tehsil_json,
)

MAX_DOSSIER_BATCH_ITEMS = 50

_DATA_DICT_DIR = Path(__file__).resolve().parent / "data_dictionary"
_CATALOG_LOCK = threading.Lock()
_CATALOG_CACHE: tuple[tuple[tuple[str, int, int], ...], dict[str, dict]] | None = None

CORESTACK_GOVERNANCE_NOTICE = {
    "secondary_datasets_license": "CC-BY-SA 4.0",
    "software_license": "AGPL-3.0",
    "attribution": "CoRE Stack (core-stack.org) collaborative digital public good",
    "primary_community_data_notice": (
        "Primary ground datasets (Commons Connect resource mapping and NRM demands) "
        "belong to the village Gram Sabha / community; respect community consent, "
        "usage restrictions, and facilitator/steward acknowledgement."
    ),
    "multi_tehsil_overlap_note": (
        "Tehsils include all overlapping micro-watersheds; de-duplicate by unique "
        "MWS ID (uid / mws_id) when aggregating across multiple tehsils."
    ),
}

_PUBLIC_V2_ENDPOINTS_SUMMARY = [
    {
        "endpoint": "/api/v2/search/",
        "methods": ["GET", "POST"],
        "purpose": (
            "Universal Pan-India Indic fuzzy, phonetic, alias, location-code, ID, and "
            "pipeline search across states, districts, tehsils, GPs, villages, PIN codes, "
            "MWS, waterbodies, basins, facilities, and datasets (AllowAny; optional X-API-Key)."
        ),
    },
    {
        "endpoint": "/api/v2/nearby/",
        "methods": ["GET", "POST"],
        "purpose": (
            "Radial spatial lookup finding villages, GPs, MWS, waterbodies, PIN codes, "
            "and facilities within radius_km of a lat/lon, code, or place anchor."
        ),
    },
    {
        "endpoint": "/api/v2/place_dossier/",
        "methods": ["GET", "POST"],
        "purpose": (
            "One-call complete dossier for any free-text place/fuzzy query (q=), "
            "DIGIPIN, Open Location Code (Plus Code), CoRE Stack handle (CS-*), "
            "lat/lon, or full/partial state/district/tehsil/mws_id (JSON and output_format=csv)."
        ),
    },
    {
        "endpoint": "/api/v2/data_catalog/",
        "methods": ["GET"],
        "purpose": (
            "Self-describing dataset, variable, and unit catalog backed by CoRE Stack "
            "data dictionaries (supports fuzzy keyword & synonym ?search= or ?dataset=)."
        ),
    },
    {
        "endpoint": "/api/v2/resolve_location_code/",
        "methods": ["GET", "POST"],
        "purpose": (
            "Decode any OLC/Plus Code, locality short Plus Code, DIGIPIN (levels 1..10), "
            "or CS-* handle to Admin, MWS, Village, Waterbodies, and query links "
            "(pass include_data=true to include full dossier)."
        ),
    },
    {
        "endpoint": "/api/v2/location_codes/",
        "methods": ["GET", "POST"],
        "purpose": (
            "Encode coordinates, named entities, or GeoJSON polygons into ordered, "
            "area-weighted multi-resolution OLC and DIGIPIN cells."
        ),
    },
    {
        "endpoint": "/api/v2/list_tehsils/",
        "methods": ["GET"],
        "purpose": "Discover Pan-India tehsils, MWS counts, and dataset availability flags.",
    },
    {
        "endpoint": "/api/v2/get_state_summary/",
        "methods": ["GET"],
        "purpose": "Fetch one server-side area-weighted row per tehsil across a state or district.",
    },
    {
        "endpoint": "/api/v2/get_tehsil_data/",
        "methods": ["GET"],
        "purpose": (
            "Query precomputed tehsil sheets with data=, summary=tehsil, mws_id=, "
            "fields=, years=, limit=/offset=, and compact=true."
        ),
    },
    {
        "endpoint": "/api/v2/precompute_recommendations/",
        "methods": ["GET"],
        "purpose": "Inspect demand-driven geographies queued for background precomputation.",
    },
]


def _parse_bool(val: Any, default: bool = False) -> bool:
    if val is None:
        return default
    if isinstance(val, bool):
        return val
    low = str(val).strip().lower()
    if low == "":
        return default
    return low in ("true", "1", "yes", "y", "on")


def _parse_str_list(raw: Any) -> list[str]:
    if raw is None:
        return []
    if isinstance(raw, (list, tuple)):
        items = raw
    else:
        items = [raw]
    out: list[str] = []
    for item in items:
        if item is None:
            continue
        for part in str(item).split(","):
            s = part.strip()
            if s:
                out.append(s)
    return out


def _get_param_values(params_or_item: Any, key: str) -> list[str]:
    if hasattr(params_or_item, "getlist"):
        raw_list = params_or_item.getlist(key)
        return _parse_str_list(raw_list)
    return _parse_str_list(params_or_item.get(key))


def _get_param(params_or_item: Any, *keys: str) -> Any:
    for k in keys:
        val = params_or_item.get(k)
        if val is not None and str(val).strip() != "":
            return val
    return None


# ---------------------------------------------------------------------------
# Self-Describing Data Catalog (/api/v2/data_catalog/)
# ---------------------------------------------------------------------------


def _load_data_dictionaries() -> dict[str, dict]:
    """Load and mtime-cache CoRE Stack's JSON data dictionaries."""
    global _CATALOG_CACHE
    files = (
        "get_tehsil_data.json",
        "other_public_api.json",
        "waterbody_api.json",
        "india_wris_basins.json",
    )
    sig_parts = []
    for fname in files:
        fpath = _DATA_DICT_DIR / fname
        try:
            st = fpath.stat()
            sig_parts.append((fname, st.st_mtime_ns, st.st_size))
        except OSError:
            sig_parts.append((fname, 0, 0))
    sig = tuple(sig_parts)

    with _CATALOG_LOCK:
        if _CATALOG_CACHE is not None and _CATALOG_CACHE[0] == sig:
            return _CATALOG_CACHE[1]

    loaded: dict[str, dict] = {}
    for fname in files:
        fpath = _DATA_DICT_DIR / fname
        if not fpath.exists():
            continue
        try:
            loaded[fname] = json.loads(fpath.read_text(encoding="utf-8"))
        except Exception:
            loaded[fname] = {}

    with _CATALOG_LOCK:
        _CATALOG_CACHE = (sig, loaded)
    return loaded


def _build_catalog_entries() -> list[dict]:
    """Assemble unified catalog entries from sheet docs + JSON data dictionaries."""
    dicts = _load_data_dictionaries()
    tehsil_dd = dicts.get("get_tehsil_data.json") or {}
    other_dd = dicts.get("other_public_api.json") or {}
    wb_dd = dicts.get("waterbody_api.json") or {}
    basins_dd = dicts.get("india_wris_basins.json") or {}

    tehsil_by_canon: dict[str, tuple[str, dict]] = {}
    for raw_key, meta in tehsil_dd.items():
        if isinstance(meta, dict):
            tehsil_by_canon[canonical_tehsil_data_token(raw_key)] = (raw_key, meta)

    entries: list[dict] = []
    seen_keys: set[str] = set()

    for key, doc_desc in TEHSIL_DATA_TYPE_DOCS:
        if key == "all":
            continue
        seen_keys.add(key)
        raw_match = tehsil_by_canon.get(key)
        meta = raw_match[1] if raw_match else {}
        variables = meta.get("variables") if isinstance(meta.get("variables"), dict) else {}
        entries.append(
            {
                "key": key,
                "category": "tehsil_sheet",
                "name": meta.get("name") or key.replace("_", " ").title(),
                "description": meta.get("description") or doc_desc,
                "variable_count": len(variables),
                "variables": variables,
            }
        )

    # Extra non-sheet datasets tracked across CoRE Stack
    extra_meta_map = {
        "kyl_indicators": other_dd.get("get_mws_kyl_indicators") or {},
        "fortnight_hydrology": other_dd.get("get_mws_data") or {},
        "waterbodies": wb_dd.get("get_waterbodies_data_by_admin")
        or wb_dd.get("waterbodies")
        or (next(iter(wb_dd.values())) if isinstance(wb_dd, dict) and wb_dd else {}),
    }
    for key, doc_desc in EXTRA_COVERAGE_DATASET_SPECS:
        if key in seen_keys:
            continue
        seen_keys.add(key)
        meta = extra_meta_map.get(key) or {}
        if not isinstance(meta, dict):
            meta = {}
        variables = meta.get("variables") if isinstance(meta.get("variables"), dict) else {}
        entries.append(
            {
                "key": key,
                "category": "core_dataset",
                "name": meta.get("name") or key.replace("_", " ").title(),
                "description": meta.get("description") or doc_desc,
                "variable_count": len(variables),
                "variables": variables,
            }
        )

    # Include river basins reference count as a catalog resource
    basins_map = basins_dd.get("basins") if isinstance(basins_dd, dict) else None
    if isinstance(basins_map, dict):
        entries.append(
            {
                "key": "india_wris_basins",
                "category": "reference",
                "name": "India-WRIS River Basins & Sub-Basins",
                "description": (
                    f"Registry of {len(basins_map)} India-WRIS river basins and their "
                    "sub-basins mapped to overlapping SOI tehsils and micro-watersheds."
                ),
                "variable_count": len(basins_map),
                "variables": {},
            }
        )

    # Live multilevel socio-environmental datasets (served in place_dossier & /api/v1/generate_*)
    entries.extend(_multilevel_catalog_entries())

    return entries


_MULTILEVEL_DOSSIER_SPECS: tuple[tuple[str, str, str, str, str], ...] = (
    (
        "pm25",
        "PM2.5 Air Pollution (1998-2020)",
        "Annual ground-level PM2.5 concentration, 5-year baseline/recent change, OLS trend, and NAAQS/WHO exceedances. Source: WUSTL ACAG V5.GL.02 via SHRUG v2.2.",
        "pm25.sqlite",
        "pm25_num_cells",
    ),
    (
        "rwi",
        "Relative Wealth Index and Population 2021",
        "2021 Relative Wealth Index (2.4 km standardized z-score), wealth spread, and 30 m HRSL population density. Source: Chi et al. (2022) and CIESIN HRSL via SHRUG v2.2.",
        "rwi.sqlite",
        "rwi_num_cells",
    ),
    (
        "viirs_nightlights",
        "VIIRS Annual Night-Time Lights (2012-2023)",
        "Annual median- and average-masked VIIRS night-time radiance, 3-year growth, OLS trend, and settlement activity tier. Source: Earth Observation Group VNL via SHRUG v2.2.",
        "viirs_nightlights.sqlite",
        "viirs_num_cells",
    ),
    (
        "vcf_forest",
        "MODIS VCF Tree Cover (2001-2020)",
        "20-year MODIS 250 m historical percent tree canopy cover, baseline/mid/recent windows, and gain/loss trajectory. Source: NASA EOSDIS MODIS MOD44B V006 via SHRUG v2.2.",
        "vcf_forest.sqlite",
        "vcf_num_cells",
    ),
    (
        "secc_consumption",
        "SECC 2012 Consumption and Poverty",
        "2012 rural and urban per-capita consumption (INR/year) and 31/33 INR/day Tendulkar poverty rates. Source: SECC 2012 small-area estimates via SHRUG v2.2.",
        "secc_consumption.sqlite",
        "shrid_pc11_pca_tot_p",
    ),
    (
        "economic_census",
        "Sixth Economic Census 2013",
        "2013 non-farm enterprise and employment counts, female worker/owner shares, firm size, and SHRIC industry groups. Source: MoSPI Sixth Economic Census (2013) via SHRUG v2.2.",
        "economic_census.sqlite",
        "",
    ),
)


def _multilevel_indicator_handlers():
    from computing.misc.economic_census.indicators import (
        SUMMARY_COLUMN_META as EC13_META,
        derive_ec13_indicators,
        ec13_aggregation_rules,
    )
    from computing.misc.pm25.indicators import (
        SUMMARY_COLUMN_META as PM25_META,
        derive_pm25_indicators,
        pm25_aggregation_rules,
    )
    from computing.misc.rwi.indicators import (
        RWI_COLUMN_META,
        derive_rwi_indicators,
        rwi_aggregation_rules,
    )
    from computing.misc.secc_consumption.indicators import (
        SECC_COLUMN_META,
        derive_secc_indicators,
        secc_aggregation_rules,
    )
    from computing.misc.vcf_forest.indicators import (
        SUMMARY_COLUMN_META as VCF_META,
        derive_vcf_indicators,
        vcf_aggregation_rules,
    )
    from computing.misc.viirs_nightlights.indicators import (
        SUMMARY_COLUMN_META as VIIRS_META,
        derive_viirs_indicators,
        viirs_aggregation_rules,
    )

    return {
        "pm25": (PM25_META, pm25_aggregation_rules, derive_pm25_indicators),
        "rwi": (RWI_COLUMN_META, rwi_aggregation_rules, derive_rwi_indicators),
        "viirs_nightlights": (VIIRS_META, viirs_aggregation_rules, derive_viirs_indicators),
        "vcf_forest": (VCF_META, vcf_aggregation_rules, derive_vcf_indicators),
        "secc_consumption": (SECC_COLUMN_META, secc_aggregation_rules, derive_secc_indicators),
        "economic_census": (EC13_META, ec13_aggregation_rules, derive_ec13_indicators),
    }


_ABP_DOSSIER_SPECS: tuple[tuple[str, str, str, str, str], ...] = (
    (
        "abp_block_scorecard",
        "ABP Block Scorecard & Clusters (513 Aspirational Blocks)",
        "NITI Aayog Aspirational Blocks Programme 38+1 KPI scorecard (March 2026 FY25-26 + June 2026 freshness) with Antyodaya-style MiniBatchKMeans clusters across 11 sub-categories, 5 themes, and 4 archetypes. Sparse coverage: Aspirational Blocks only.",
        "data/base_resources/abp/abp_block_scorecard.sqlite",
        "abp_block",
    ),
    (
        "abp_block_trajectory",
        "ABP Quarterly Trajectory & Delta Ranks (2023-2026)",
        "14-quarter longitudinal ABP KPI progress, 13-quarter official Composite Scores, 12-quarter Delta Ranks & Zones, fiscal-year KPI gains, OLS slopes, and MiniBatchKMeans momentum archetypes. Sparse coverage: Aspirational Blocks only.",
        "data/base_resources/abp/abp_block_trajectory.sqlite",
        "abp_block",
    ),
    (
        "abp_district_profile",
        "Pan-India ABP District Profile & Clusters (765 Districts)",
        "Pan-India multi-ministry district profile (PMJAY, NFHS-5, RHS, UDISE+, SBM, JJM, CGWB, Mission Antyodaya) with 112 Aspirational District flags, embedded ABP block summaries, state gaps, and MiniBatchKMeans clusters.",
        "data/base_resources/abp/abp_district_profile.sqlite",
        "abp_district",
    ),
)


def _abp_indicator_handlers():
    from computing.misc.abp_block_scorecard.indicators import (
        SCORECARD_COLUMN_META,
        derive_abp_block_scorecard_indicators,
        scorecard_aggregation_rules,
    )
    from computing.misc.abp_block_trajectory.indicators import (
        SUMMARY_COLUMN_META as TRAJ_META,
        derive_abp_block_trajectory_indicators,
        trajectory_aggregation_rules,
    )
    from computing.misc.abp_district_profile.indicators import (
        DISTRICT_COLUMN_META,
        derive_abp_district_profile_indicators,
        district_profile_aggregation_rules,
    )

    return {
        "abp_block_scorecard": (SCORECARD_COLUMN_META, scorecard_aggregation_rules, derive_abp_block_scorecard_indicators),
        "abp_block_trajectory": (TRAJ_META, trajectory_aggregation_rules, derive_abp_block_trajectory_indicators),
        "abp_district_profile": (DISTRICT_COLUMN_META, district_profile_aggregation_rules, derive_abp_district_profile_indicators),
    }


def _multilevel_catalog_entries() -> list[dict]:
    try:
        handlers = _multilevel_indicator_handlers()
    except Exception:
        handlers = {}
    out: list[dict] = []
    for short_key, name, desc, _db, _wcol in _MULTILEVEL_DOSSIER_SPECS:
        if short_key not in handlers:
            continue
        meta_map = handlers[short_key][0]
        variables = {
            col: {"description": col_desc, "unit": col_unit}
            for col, (col_desc, col_unit) in meta_map.items()
        }
        out.append(
            {
                "key": short_key,
                "category": "multilevel",
                "name": name,
                "description": f"{desc} Endpoint: POST /api/v1/generate_{short_key}/.",
                "variable_count": len(variables),
                "variables": variables,
            }
        )
    try:
        abp_handlers = _abp_indicator_handlers()
    except Exception:
        abp_handlers = {}
    for short_key, name, desc, _db, _lvl in _ABP_DOSSIER_SPECS:
        if short_key not in abp_handlers:
            continue
        meta_map = abp_handlers[short_key][0]
        variables = {
            col: {"description": col_desc, "unit": col_unit}
            for col, (col_desc, col_unit) in meta_map.items()
        }
        out.append(
            {
                "key": short_key,
                "category": "multilevel",
                "name": name,
                "description": f"{desc} Endpoint: POST /api/v1/generate_{short_key}/.",
                "variable_count": len(variables),
                "variables": variables,
            }
        )
    return out


def _extract_multilevel_indicators_for_dossier(
    *,
    lat: float | None,
    lon: float | None,
    datasets_filter: list[str] | None = None,
) -> dict[str, Any] | None:
    """Fast read-only compact multilevel socio-environmental summary for a resolved coordinate."""
    if lat is None or lon is None:
        return None
    try:
        import sqlite3
        from django.conf import settings
        import geopandas as gpd
        import pandas as pd
        from shapely.geometry import Point
        from utilities.pipelines.data_paths import resolve_data_path, resolve_multilevel_resource
        from utilities.pipelines.multilevel import (
            METRIC_CRS,
            MultilevelScope,
            MultilevelSelection,
            _read_admin_by_bbox,
            aggregate_to_units,
        )
    except Exception:
        return None

    crosswalk_db = resolve_multilevel_resource("cs_admin_shrid_crosswalk.sqlite")
    if not crosswalk_db.is_file():
        return None

    admin_override = getattr(settings, "CS_ADMIN_STANDARD_GPKG_PATH", None)
    admin_path = Path(admin_override) if admin_override else resolve_data_path("data/base_resources/cs_admin_standard.gpkg")
    if not admin_path.is_file():
        return None

    # Guard against synthetic test GPKGs that do not match the real crosswalk's admin file signature
    try:
        with sqlite3.connect(f"file:{crosswalk_db.as_posix()}?mode=ro", uri=True) as conn:
            row = conn.execute("SELECT admin_size FROM crosswalk_metadata WHERE id = 1").fetchone()
        if not row or int(row[0]) != int(admin_path.stat().st_size):
            return None
    except Exception:
        return None

    pt = Point(float(lon), float(lat))
    eps = 0.001
    try:
        cand = _read_admin_by_bbox(
            admin_path,
            (float(lon) - eps, float(lat) - eps, float(lon) + eps, float(lat) + eps),
            columns=["fid", "state_name", "district_name", "TEHSIL", "village_id", "NAME"],
            include_geometry=True,
        )
    except Exception:
        return None
    if cand.empty:
        return None
    hits = cand[cand.geometry.covers(pt)]
    if hits.empty:
        hits = cand[cand.geometry.intersects(pt)]
    if hits.empty:
        return None

    unit_gdf = hits.iloc[[0]].copy()
    unit_gdf["unit_id"] = unit_gdf["fid"].astype(str)
    unit_gdf["area_km2"] = (unit_gdf.to_crs(METRIC_CRS).geometry.area / 1e6).round(4).to_numpy()
    weights = pd.DataFrame(
        {"unit_id": unit_gdf["unit_id"], "fid": unit_gdf["fid"].astype(int), "unit_area_weight": 1.0}
    )
    selection = MultilevelSelection(
        scope=MultilevelScope(level="village", lat=float(lat), lon=float(lon)),
        target_granularity="village",
        units_gdf=unit_gdf,
        unit_fid_weights=weights,
        admin_rows_count=1,
    )

    wanted = {t.strip().lower().removeprefix("shrug_") for t in (datasets_filter or []) if t.strip()}
    handlers = _multilevel_indicator_handlers()
    datasets_out: dict[str, dict[str, Any]] = {}
    units_out: dict[str, dict[str, str]] = {}
    provenance: dict[str, Any] = {}

    for short_key, _name, _desc, sqlite_name, weight_col in _MULTILEVEL_DOSSIER_SPECS:
        if wanted and short_key not in wanted:
            continue
        db_path = resolve_multilevel_resource(sqlite_name)
        if not db_path.is_file():
            continue
        meta_map, rules_fn, derive_fn = handlers[short_key]
        try:
            with sqlite3.connect(f"file:{db_path.as_posix()}?mode=ro", uri=True) as conn:
                avail = [r[1] for r in conn.execute('PRAGMA table_info("shrid_wide")').fetchall()]
            rules = rules_fn(avail)
            agg_df, _summary = aggregate_to_units(
                selection,
                dataset_sqlite=db_path,
                aggregation_rules=rules,
                weight_column=weight_col or None,
                crosswalk_path=crosswalk_db,
                select_columns=list(rules.keys()),
            )
            joined = unit_gdf.drop(columns=["geometry"]).merge(agg_df, on="unit_id", how="left")
            if not provenance and len(joined):
                r0 = joined.iloc[0]
                provenance = {
                    "primary_shrid2": r0.get("primary_shrid2"),
                    "match_method": r0.get("match_method"),
                    "match_confidence": r0.get("match_confidence"),
                }
            if not bool(joined.iloc[0].get("has_data")):
                continue
            enriched, selected_cols, _issues = derive_fn(joined, {"detail_level": "compact"})
            row0 = enriched.iloc[0]
            ds_vals: dict[str, Any] = {}
            ds_units: dict[str, str] = {}
            for col in selected_cols:
                val = row0.get(col)
                if pd.isna(val):
                    continue
                if hasattr(val, "item"):
                    val = val.item()
                ds_vals[col] = val
                if col in meta_map:
                    ds_units[col] = meta_map[col][1]
            if ds_vals:
                datasets_out[short_key] = ds_vals
                units_out[short_key] = ds_units
        except Exception:
            continue

    # Append ABP multilevel datasets (sparse 513 Aspirational Blocks + pan-India 765 Districts)
    abp_xwalk = resolve_data_path("data/base_resources/abp/cs_admin_abp_crosswalk.sqlite")
    if abp_xwalk.is_file():
        try:
            from utilities.pipelines.abp_multilevel import AbpPipelineSpec, aggregate_abp_to_units

            abp_handlers = _abp_indicator_handlers()
            for short_key, _name, _desc, rel_sqlite, entity_lvl in _ABP_DOSSIER_SPECS:
                if wanted and short_key not in wanted:
                    continue
                db_path = resolve_data_path(rel_sqlite)
                if not db_path.is_file() or short_key not in abp_handlers:
                    continue
                meta_map, rules_fn, derive_fn = abp_handlers[short_key]
                tbl = "block_wide" if entity_lvl == "abp_block" else "district_wide"
                try:
                    with sqlite3.connect(f"file:{db_path.as_posix()}?mode=ro", uri=True) as conn:
                        avail = [r[1] for r in conn.execute(f'PRAGMA table_info("{tbl}")').fetchall()]
                    rules = rules_fn(avail)
                    tmp_spec = AbpPipelineSpec(
                        name=short_key,
                        algorithm="",
                        algorithm_version="",
                        config_path=Path("."),
                        default_dataset_sqlite=rel_sqlite,
                        default_workspace=short_key,
                        entity_level=entity_lvl,
                        aggregation_rules_fn=rules_fn,
                        derive_and_filter_fn=derive_fn,
                        column_meta_fn=lambda c, m=meta_map: m.get(c, (None, None)),
                    )
                    agg_df, _summary = aggregate_abp_to_units(
                        selection,
                        spec=tmp_spec,
                        dataset_sqlite=db_path,
                        crosswalk_sqlite=abp_xwalk,
                        admin_gpkg=admin_path,
                        aggregation_rules=rules,
                    )
                    joined = unit_gdf.drop(columns=["geometry"]).merge(agg_df, on="unit_id", how="left")
                    if not len(joined) or not bool(joined.iloc[0].get("has_data")):
                        continue
                    enriched, selected_cols, _issues = derive_fn(joined, {"detail_level": "compact"})
                    row0 = enriched.iloc[0]
                    ds_vals: dict[str, Any] = {}
                    ds_units: dict[str, str] = {}
                    for col in selected_cols:
                        val = row0.get(col)
                        if pd.isna(val):
                            continue
                        if hasattr(val, "item"):
                            val = val.item()
                        ds_vals[col] = val
                        if col in meta_map:
                            ds_units[col] = meta_map[col][1]
                    if ds_vals:
                        datasets_out[short_key] = ds_vals
                        units_out[short_key] = ds_units
                except Exception:
                    continue
        except Exception:
            pass

    if not datasets_out:
        return None
    return {
        "scope": "village",
        "area_km2": float(unit_gdf["area_km2"].iloc[0]),
        **provenance,
        "datasets": datasets_out,
        "units": units_out,
    }


_CATALOG_SYNONYM_GROUPS: tuple[tuple[str, ...], ...] = (
    ("pm25", "pm2.5", "particulate", "air pollution", "pollution", "haze", "naaqs", "who"),
    ("rwi", "wealth", "relative wealth", "hrsl", "population density", "asset"),
    ("viirs", "nightlights", "nightlight", "night lights", "radiance", "luminosity", "electrification"),
    ("vcf", "tree cover", "forest cover", "canopy", "afforestation", "deforestation"),
    ("secc", "consumption", "poverty", "tendulkar", "expenditure", "income"),
    ("economic census", "ec13", "firms", "enterprises", "workers", "employment", "shric"),
    ("drought", "spei", "dry", "rainfall deficit", "moisture", "croppingdrought"),
    ("waterbody", "waterbodies", "pond", "lake", "tank", "swb", "reservoir", "zoi"),
    ("aquifer", "groundwater", "well", "watertable", "clart", "recharge"),
    ("lulc", "land use", "land cover", "cropping"),
    ("hydrology", "et", "evapotranspiration", "runoff", "precipitation", "water balance"),
    ("terrain", "slope", "elevation", "dem", "topography", "plain", "depression"),
    ("soil", "carbon", "erosion", "soil health", "soil type"),
    ("livestock", "cattle", "buffalo", "goat", "dairy"),
    ("antyodaya", "amenities", "sanitation", "facilities"),
    (
        "abp",
        "aspirational blocks",
        "aspirational districts",
        "niti aayog",
        "champions of change",
        "delta rank",
        "composite score",
        "pvtg",
        "bharatnet",
        "pmjay",
        "nfhs",
        "udise",
    ),
)


def _term_matches_text(term: str, haystack: str) -> bool:
    """Use word boundaries for short tokens/acronyms (rwi, et, who) to avoid substring noise."""
    if not term or not haystack:
        return False
    if len(term) <= 4 and " " not in term and "." not in term:
        return bool(re.search(rf"(?<![a-z0-9]){re.escape(term)}(?![a-z0-9])", haystack))
    return term in haystack


def _expand_catalog_terms(search_term: str) -> list[str]:
    clean = str(search_term or "").strip().lower()
    if not clean:
        return []
    terms = [clean]
    for grp in _CATALOG_SYNONYM_GROUPS:
        if any(_term_matches_text(g, clean) or clean == g for g in grp):
            for g in grp:
                if g not in terms:
                    terms.append(g)
    toks = [t for t in clean.split() if len(t) >= 3 and t not in terms]
    terms.extend(toks)
    return terms


def _fuzzy_score_text(query: str, text: str) -> float:
    if not query or not text:
        return 0.0
    low = text.lower()
    if _term_matches_text(query, low):
        return 100.0
    try:
        from rapidfuzz import fuzz

        q_toks = [t for t in re.split(r"[^a-z0-9.]+", query.lower()) if len(t) >= 3]
        t_toks = [t for t in re.split(r"[^a-z0-9.]+", low) if len(t) >= 3]
        if not q_toks or not t_toks:
            return 0.0
        if len(q_toks) > 1:
            avg_tok = sum(
                max((float(fuzz.ratio(qt, tt)) for tt in t_toks), default=0.0)
                for qt in q_toks
            ) / len(q_toks)
            return max(avg_tok, float(fuzz.partial_ratio(query.lower(), low)) * 0.85)
        return max(float(fuzz.ratio(q_toks[0], tt)) for tt in t_toks)
    except Exception:
        return 0.0


def build_data_catalog(
    *,
    datasets_raw: list[str] | str | None = None,
    search_raw: str | None = None,
    search: str | None = None,
    detail: str | None = None,
) -> dict:
    """
    Return CoRE Stack's self-describing dataset, variable, and unit catalog.

    Defaults to compact ``detail="summary"`` when unfiltered so callers can scan
    all datasets cheaply, and returns full variable definitions whenever
    ``datasets``, ``search``, or ``detail="full"`` is supplied. Supports fuzzy,
    multi-token, and synonym-expanded ranking on ``?search=``.
    """
    all_entries = _build_catalog_entries()
    dataset_tokens = _parse_str_list(datasets_raw)
    wanted_keys = {canonical_coverage_dataset_token(tok) for tok in dataset_tokens}
    search_term = str((search_raw if search_raw is not None else search) or "").strip().lower()
    expanded_terms = _expand_catalog_terms(search_term)
    detail_mode = str(detail or "").strip().lower()
    include_vars = (
        detail_mode == "full" or bool(wanted_keys) or bool(search_term)
    )

    scored_entries: list[tuple[float, int, dict]] = []
    for idx, entry in enumerate(all_entries):
        if wanted_keys and entry["key"] not in wanted_keys:
            continue

        vars_dict = entry.get("variables") or {}
        relevance = 100.0
        if search_term:
            haystack = " ".join(
                [
                    str(entry.get("key") or ""),
                    str(entry.get("name") or ""),
                    str(entry.get("description") or ""),
                ]
            ).lower()
            entry_score = 0.0
            if _term_matches_text(search_term, haystack):
                entry_score = 100.0
            else:
                syn_hits = [t for t in expanded_terms[1:] if _term_matches_text(t, haystack)]
                if syn_hits:
                    entry_score = max(entry_score, min(94.0, 82.0 + 4.0 * len(syn_hits)))
                elif len(search_term) >= 4:
                    fscore = _fuzzy_score_text(search_term, haystack)
                    if fscore >= 76.0:
                        entry_score = fscore * 0.9

            matched_vars = {}
            max_var_score = 0.0
            for vname, vmeta in vars_dict.items():
                if not isinstance(vmeta, dict):
                    continue
                v_haystack = " ".join(
                    [
                        str(vname),
                        str(vmeta.get("description") or ""),
                        str(vmeta.get("unit") or ""),
                    ]
                ).lower()
                v_sc = 0.0
                if _term_matches_text(search_term, v_haystack):
                    v_sc = 100.0
                else:
                    syn_vhits = [t for t in expanded_terms[1:] if _term_matches_text(t, v_haystack)]
                    if syn_vhits:
                        v_sc = 85.0
                    elif len(search_term) >= 4:
                        fv = _fuzzy_score_text(search_term, v_haystack)
                        if fv >= 80.0:
                            v_sc = fv * 0.85
                if v_sc > 0.0:
                    matched_vars[vname] = vmeta
                    max_var_score = max(max_var_score, v_sc)

            relevance = max(entry_score, max_var_score)
            if relevance < 68.0 and not matched_vars:
                continue
            out_vars = matched_vars if matched_vars else vars_dict
        else:
            out_vars = vars_dict

        out_entry: dict[str, Any] = {
            "key": entry["key"],
            "category": entry["category"],
            "name": entry["name"],
            "description": entry["description"],
            "variable_count": entry["variable_count"],
        }
        if include_vars:
            out_entry["matched_variable_count"] = len(out_vars)
            out_entry["variables"] = out_vars
        scored_entries.append((relevance, idx, out_entry))

    if search_term:
        scored_entries.sort(key=lambda item: (-item[0], item[1]))
    matched_entries = [item[2] for item in scored_entries]

    return {
        "total_datasets": len(all_entries),
        "returned_datasets": len(matched_entries),
        "detail": "full" if include_vars else "summary",
        "search": search_term or None,
        "datasets": matched_entries,
        "endpoints": list(_PUBLIC_V2_ENDPOINTS_SUMMARY),
        "llms_txt_url": "/llms.txt",
        "governance": dict(CORESTACK_GOVERNANCE_NOTICE),
    }


# ---------------------------------------------------------------------------
# One-Call Place / Entity Data Dossier (/api/v2/place_dossier/)
# ---------------------------------------------------------------------------


def _extract_tehsil_datasets_for_dossier(
    state: str,
    district: str,
    tehsil: str,
    *,
    mws_id: str | None = None,
    datasets_values: list[str] | None = None,
    fields_values: list[str] | None = None,
    years_values: list[str] | None = None,
    summary_mode: str = "auto",
    compact: bool = True,
    verified_geography: bool = True,
) -> tuple[dict | None, dict]:
    """
    Fetch & filter precomputed tehsil datasets for one MWS (or tehsil rollup).
    Returns ``(datasets_payload_or_none, datasets_status)``.
    """
    from .api import _normalize_zero_default_sheets

    # Check explicit skip ("none")
    if datasets_values and len(datasets_values) == 1 and datasets_values[0].lower() == "none":
        return None, {"generated": None, "skipped": True}

    _, file_exists = excel_file_exists(state, district, tehsil)
    if not file_exists:
        if verified_geography:
            record_geography_demand(
                state,
                district,
                tehsil,
                artifact_type="tehsil_excel",
                sample_query={"endpoint": "place_dossier_v2", "mws_id": mws_id},
            )
            return None, {
                "generated": False,
                "code": "DATA_NOT_GENERATED",
                "precompute_queued": True,
                "message": (
                    "Precomputed tehsil datasets are not yet available for this geography "
                    "and have been queued for background generation."
                ),
            }
        return None, {
            "generated": False,
            "code": "UNKNOWN_LOCATION",
            "precompute_queued": False,
            "message": "Geography was not recognized against verified SOI boundaries; demand was not queued.",
        }

    requested_sheets = parse_tehsil_data_filter(datasets_values or [])
    requested_fields = parse_fields_filter(fields_values or [])
    year_filter = parse_years_filter(years_values or [])

    json_data = get_tehsil_json(state, district, tehsil, False)
    json_data = _normalize_zero_default_sheets(json_data, requested_sheets)
    available_sheets = sorted(
        {canonical_tehsil_data_token(k) for k in (json_data or {}).keys()}
    )

    use_tehsil_summary = (
        summary_mode == "tehsil" or (summary_mode == "auto" and not mws_id)
    )
    uid_to_area = extract_mws_area_map(json_data) if use_tehsil_summary else None

    if requested_sheets and isinstance(json_data, dict):
        wanted = {canonical_tehsil_data_token(t) for t in requested_sheets}
        subset_json = {
            k: v
            for k, v in json_data.items()
            if canonical_tehsil_data_token(k) in wanted
        }
        payload = tehsil_structure_from_dict(subset_json)
    else:
        wanted = set()
        payload = filter_tehsil_payload(
            tehsil_structure_from_dict(json_data), requested_sheets
        )

    matched_sheets = payload.get("tehsil_data") or {}
    if not matched_sheets:
        return None, {
            "generated": True,
            "available_sheets": available_sheets,
            "missing_datasets": sorted(wanted) if wanted else [],
        }

    if wanted:
        matched_canon = {canonical_tehsil_data_token(k) for k in matched_sheets.keys()}
        partial_missing = sorted(wanted - matched_canon)
        if partial_missing:
            payload = {**payload, "missing_datasets": partial_missing}

    if mws_id and not use_tehsil_summary:
        payload = filter_tehsil_mws_ids(payload, [str(mws_id).strip()])

    if requested_fields:
        try:
            payload = filter_tehsil_fields(payload, requested_fields)
        except ValueError:
            pass

    if year_filter:
        payload = filter_tehsil_years(payload, year_filter)

    if use_tehsil_summary:
        payload = summarize_tehsil_payload(payload, uid_to_area=uid_to_area)
    elif compact:
        payload = compact_tehsil_payload(payload)

    return payload, {
        "generated": True,
        "aggregation_scope": "tehsil_summary" if use_tehsil_summary else "mws",
        "mws_id": mws_id if not use_tehsil_summary else None,
        "available_sheets": available_sheets,
        "returned_sheets": sorted((payload.get("tehsil_data") or {}).keys()),
    }


def build_place_dossier(
    params_or_item: Any,
    *,
    soi_path: str | None = None,
) -> tuple[dict | None, str | None, str | None, int]:
    """
    Assemble a complete one-call CoRE Stack Place Dossier from any query ``q``,
    DIGIPIN, Open Location Code (Plus Code), CoRE Stack handle, ``shrid2``,
    6-digit PIN code, ``lat,lon``, or full/partial ``state``/``district``/``tehsil``.
    """
    from .location_code_service import canonicalize_soi_admin_params

    q_raw = _get_param(params_or_item, "q", "query")
    code_raw = _get_param(params_or_item, "code", "location_code", "olc", "plus_code", "digipin")
    lat_raw = _get_param(params_or_item, "latitude", "lat")
    lon_raw = _get_param(params_or_item, "longitude", "lon")

    state_in = _get_param(params_or_item, "state")
    district_in = _get_param(params_or_item, "district")
    tehsil_in = _get_param(params_or_item, "tehsil", "block")
    mws_id_in = _get_param(params_or_item, "mws_id", "uid")
    village_id_in = _get_param(params_or_item, "village_id")

    datasets_values = _get_param_values(params_or_item, "datasets") or _get_param_values(
        params_or_item, "data"
    )
    fields_values = _get_param_values(params_or_item, "fields")
    years_values = _get_param_values(params_or_item, "years")
    kyl_fields_values = _get_param_values(params_or_item, "kyl_fields")

    include_kyl = _parse_bool(params_or_item.get("include_kyl"), default=True)
    include_wb = _parse_bool(params_or_item.get("include_waterbodies"), default=True)
    include_fortnight = _parse_bool(params_or_item.get("include_fortnight"), default=False)
    include_coverage = _parse_bool(params_or_item.get("include_coverage"), default=False)
    raw_inc_ml = params_or_item.get("include_multilevel")
    if raw_inc_ml is None:
        raw_inc_ml = params_or_item.get("include_indicators")
    if raw_inc_ml is None:
        raw_inc_ml = params_or_item.get("include_shrug")
    include_multilevel = _parse_bool(raw_inc_ml, default=True)
    multilevel_datasets_values = (
        _get_param_values(params_or_item, "multilevel_datasets")
        or _get_param_values(params_or_item, "indicator_datasets")
        or _get_param_values(params_or_item, "shrug_datasets")
    )
    compact = _parse_bool(params_or_item.get("compact"), default=True)

    summary_raw = str(params_or_item.get("summary") or "auto").strip().lower()
    if summary_raw not in ("auto", "mws", "tehsil"):
        return (
            None,
            f"Invalid 'summary' value '{summary_raw}'. Supported values: 'auto', 'mws', 'tehsil'.",
            "INVALID_PARAMETER",
            400,
        )

    try:
        wb_limit = int(params_or_item.get("waterbody_limit") or 5)
        wb_limit = max(1, min(wb_limit, 50))
    except (TypeError, ValueError):
        return None, "'waterbody_limit' must be an integer between 1 and 50.", "INVALID_PARAMETER", 400

    # Validate dataset/year filter syntax early so callers get crisp 400 errors
    if not (datasets_values and len(datasets_values) == 1 and datasets_values[0].lower() == "none"):
        try:
            parse_tehsil_data_filter(datasets_values)
            parse_fields_filter(fields_values)
            parse_years_filter(years_values)
        except ValueError as exc:
            return None, str(exc), "INVALID_PARAMETER", 400

    fuzzy_search_meta: dict[str, Any] | None = None
    partial_admin_mode = False
    verified_admin_geo = True

    if q_raw is not None and code_raw is None and (lat_raw is None or lon_raw is None):
        from utilities.fuzzy_search import search_anything
        from utilities.fuzzy_search.query_parser import parse_universal_query

        q_str = str(q_raw).strip()
        pq_pre = parse_universal_query(q_str)
        if pq_pre.query_kind == "coordinates" and pq_pre.lat is not None and pq_pre.lon is not None:
            lat_raw = pq_pre.lat
            lon_raw = pq_pre.lon
        elif pq_pre.query_kind == "location_code" and pq_pre.lat is not None and pq_pre.lon is not None:
            code_raw = (pq_pre.location_code or {}).get("canonical_code") or q_str
        else:
            s_res = search_anything(
                q_str,
                state=str(state_in).strip() if state_in else None,
                district=str(district_in).strip() if district_in else None,
                tehsil=str(tehsil_in).strip() if tehsil_in else None,
                limit=8,
                include_codes=True,
                include_nearby=False,
            )
            pq_s = s_res.get("parsed_query") or {}
            if pq_s.get("query_kind") == "coordinates" and pq_s.get("lat") is not None and pq_s.get("lon") is not None:
                lat_raw = pq_s["lat"]
                lon_raw = pq_s["lon"]
            elif pq_s.get("query_kind") == "location_code" and pq_s.get("lat") is not None:
                code_raw = (pq_s.get("location_code") or {}).get("canonical_code") or q_str
            else:
                cands = [
                    r
                    for r in (s_res.get("results") or [])
                    if r.get("entity_type") != "pipeline"
                ]
                if not cands:
                    return (
                        None,
                        f"No CoRE Stack location matched query {q_str!r}.",
                        "UNKNOWN_LOCATION",
                        404,
                    )
                top = cands[0]
                mm = top.get("match_meta") or {}
                conf = mm.get("confidence")
                if len(cands) > 1 and conf not in {"exact", "high"} and mm.get("tier") != "id_exact":
                    suggestions = [c.get("display_title") or c.get("name") for c in cands[:4]]
                    return (
                        None,
                        f"Ambiguous location query {q_str!r}. Closest matches: {', '.join(str(s) for s in suggestions)}.",
                        "AMBIGUOUS_LOCATION",
                        400,
                    )
                h = top.get("hierarchy") or {}
                tmeta = top.get("metadata") or {}
                etype = top.get("entity_type")
                centroid = top.get("centroid") or {}
                fuzzy_search_meta = {
                    "query": q_str,
                    "entity_type": etype,
                    "entity_id": top.get("entity_id"),
                    "display_title": top.get("display_title"),
                    "hierarchy": h,
                    "confidence": conf,
                    "method": mm.get("method"),
                    "score": mm.get("score"),
                    "shrid2": tmeta.get("primary_shrid2"),
                    "gp_id": str(top["entity_id"]) if etype == "gram_panchayat" else tmeta.get("gp_id"),
                    "gp_name": h.get("gp") or (top.get("name") if etype == "gram_panchayat" else None),
                    "pincode": str(top["entity_id"]) if etype == "pincode" else tmeta.get("pincode"),
                }
                if etype == "mws" and not mws_id_in:
                    mws_id_in = str(top["entity_id"])
                if etype == "village" and not village_id_in and tmeta.get("village_id") is not None:
                    village_id_in = str(tmeta["village_id"])
                if etype in {"basin", "sub_basin"}:
                    basin_info = {
                        "basin_name": top.get("name"),
                        "entity_type": etype,
                        "entity_id": top.get("entity_id"),
                        "bbox": top.get("bbox"),
                    }
                    if centroid.get("lat") is not None and centroid.get("lon") is not None:
                        lat_raw = centroid["lat"]
                        lon_raw = centroid["lon"]
                elif etype in {"state", "district"} or (
                    centroid.get("lat") is None or centroid.get("lon") is None
                ):
                    state_in = h.get("state") or state_in
                    district_in = h.get("district") or district_in
                    tehsil_in = h.get("tehsil") or tehsil_in
                else:
                    lat_raw = centroid["lat"]
                    lon_raw = centroid["lon"]
                    state_in = h.get("state") or state_in
                    district_in = h.get("district") or district_in
                    tehsil_in = h.get("tehsil") or tehsil_in

                if etype in {"basin", "sub_basin"} and not (state_in or district_in or tehsil_in) and not (
                    centroid.get("lat") is not None and centroid.get("lon") is not None
                ):
                    return (
                        {
                            "resolved_input": {"mode": "fuzzy_query", "fuzzy_match": fuzzy_search_meta},
                            "location_codes": top.get("location_codes"),
                            "place": {
                                "admin_details": None,
                                "basin": {"name": top.get("name"), "entity_id": top.get("entity_id"), "entity_type": etype, **tmeta},
                                "mws": None,
                                "village": None,
                                "waterbodies": None,
                                "intersecting_mws": None,
                                "intersecting_villages": None,
                                "intersecting_waterbodies": None,
                            },
                            "datasets_status": {"generated": None, "scope": etype},
                            "kyl_indicators": None,
                            "multilevel_indicators": None,
                            "datasets": None,
                            "fortnight_hydrology": None,
                            "precompute_status": "ready",
                            "links": {
                                "describe_basin_endpoint": f"/api/v2/describe_basin/?{urlencode({'basin': top.get('name') or ''})}",
                                "data_catalog_endpoint": "/api/v2/data_catalog/",
                                "llms_txt_url": "/llms.txt",
                            },
                            "governance": dict(CORESTACK_GOVERNANCE_NOTICE),
                        },
                        None,
                        None,
                        200,
                    )

    has_spatial_input = code_raw is not None or (lat_raw is not None and lon_raw is not None)
    has_any_admin = bool(state_in or district_in or tehsil_in)

    if not has_spatial_input and not has_any_admin:
        return (
            None,
            (
                "Provide a query 'q', location 'code' (OLC/Plus Code, DIGIPIN, or CS-* handle), "
                "'latitude' & 'longitude', or full/partial 'state'/'district'/'tehsil'."
            ),
            "MISSING_LOCATION",
            400,
        )

    # Canonicalize & optionally infer missing parent level(s) for admin inputs
    if not has_spatial_input and has_any_admin:
        c_st, c_dt, c_th, verified_admin_geo, _rmeta, sugg = canonicalize_soi_admin_params(
            state=state_in, district=district_in, tehsil=tehsil_in
        )
        if verified_admin_geo:
            if c_st:
                state_in = c_st.replace("_", " ").title()
            if c_dt and (district_in or tehsil_in):
                district_in = c_dt.replace("_", " ").title()
            if c_th and tehsil_in:
                tehsil_in = c_th.replace("_", " ").title()
        elif not (state_in and district_in and tehsil_in):
            hints = ", ".join(str(s.get("display_title") or s.get("entity_id")) for s in sugg[:4])
            msg = "Could not resolve the requested partial administrative geography."
            if hints:
                msg += f" Closest matches: {hints}."
            return None, msg, "UNKNOWN_LOCATION", 404

        if not tehsil_in:
            partial_admin_mode = True

    resolved_input: dict[str, Any] = {}
    location_codes: dict[str, Any] | None = None
    admin_details: dict[str, Any] | None = None
    mws_info: dict[str, Any] | None = None
    village_info: dict[str, Any] | None = None
    waterbodies_info: list[dict] | None = None
    intersecting_mws: list[dict] | None = None
    intersecting_villages: list[dict] | None = None
    intersecting_waterbodies: list[dict] | None = None
    basin_info: dict[str, Any] | None = None
    precompute_status = "ready"

    if has_spatial_input:
        if code_raw is not None:
            query_str = str(code_raw).strip()
            input_mode = "code"
        else:
            coord_input = (
                params_or_item
                if _get_param(params_or_item, "latitude", "lat") is not None
                else {"latitude": lat_raw, "longitude": lon_raw}
            )
            lat, lon, _p, err_msg, err_code = resolve_request_coordinates(
                coord_input, soi_path=soi_path
            )
            if err_msg is not None:
                return None, err_msg, err_code, 400
            query_str = f"{lat},{lon}"
            input_mode = "coordinates"

        resolved, err_msg, err_code, http_code = resolve_location_code_full(
            query_str,
            include_waterbodies=include_wb,
            waterbody_limit=wb_limit,
            soi_path=soi_path,
        )
        if resolved is None:
            return None, err_msg, err_code, http_code

        resolved_input = {
            "mode": "fuzzy_query" if fuzzy_search_meta else input_mode,
            "query": query_str,
            "decoded": resolved.get("decoded"),
        }
        if fuzzy_search_meta:
            resolved_input["fuzzy_match"] = fuzzy_search_meta
        location_codes = resolved.get("location_codes")
        admin_details = resolved.get("admin_details")
        if admin_details is None and state_in and district_in and tehsil_in:
            admin_details = {
                "State": str(state_in),
                "District": str(district_in),
                "Tehsil": str(tehsil_in),
            }
        mws_info = resolved.get("mws")
        village_info = resolved.get("village")
        waterbodies_info = resolved.get("waterbodies")
        intersecting_mws = resolved.get("intersecting_mws")
        intersecting_villages = resolved.get("intersecting_villages")
        intersecting_waterbodies = resolved.get("intersecting_waterbodies")
        precompute_status = resolved.get("precompute_status") or "ready"
        if isinstance(mws_info, dict):
            basin_info = mws_info.get("basin")
        if mws_id_in and not mws_info:
            mws_info = {"mws_id": str(mws_id_in).strip()}
    elif partial_admin_mode:
        st_s = str(state_in).strip()
        dist_s = str(district_in).strip() if district_in else None
        admin_details = {"State": st_s, "District": dist_s, "Tehsil": None}
        resolved_input = {
            "mode": "partial_admin_entity",
            "scope": "district" if dist_s else "state",
            "state": st_s,
            "district": dist_s,
        }
        if fuzzy_search_meta:
            resolved_input["fuzzy_match"] = fuzzy_search_meta
        ent_kind = "district" if dist_s else "state"
        encoded, _e_msg, _e_code, _e_http = encode_entity_location_codes(
            entity_type=ent_kind,
            state=st_s,
            district=dist_s,
            adaptive=include_coverage,
            max_cells=32,
            soi_path=soi_path,
        )
        if encoded and isinstance(encoded.get("location_codes"), dict):
            location_codes = encoded["location_codes"]
            if not include_coverage and "coverage" in location_codes:
                location_codes = {k: v for k, v in location_codes.items() if k != "coverage"}
        else:
            ref = resolve_locality_reference(
                f"{dist_s}, {st_s}" if dist_s else st_s,
                soi_path=soi_path,
            )
            if ref is not None:
                location_codes = build_point_codes_with_admin(
                    ref[0],
                    ref[1],
                    admin_details={"State": st_s, "District": dist_s or ""},
                    entity_type=ent_kind,
                    entity_id=".".join(
                        p for p in (valid_gee_text(st_s.lower()), valid_gee_text(dist_s.lower()) if dist_s else "") if p
                    ),
                    soi_path=soi_path,
                )
    else:
        st_s = str(state_in).strip()
        dist_s = str(district_in).strip()
        teh_s = str(tehsil_in).strip()
        admin_details = {"State": st_s, "District": dist_s, "Tehsil": teh_s}
        resolved_input = {
            "mode": "fuzzy_query" if fuzzy_search_meta else "admin_entity",
            "state": st_s,
            "district": dist_s,
            "tehsil": teh_s,
            "mws_id": str(mws_id_in).strip() if mws_id_in else None,
            "village_id": str(village_id_in).strip() if village_id_in else None,
        }
        if fuzzy_search_meta:
            resolved_input["fuzzy_match"] = fuzzy_search_meta
        if mws_id_in:
            mws_info = {"mws_id": str(mws_id_in).strip()}
        if village_id_in:
            village_info = {"village_id": str(village_id_in).strip()}

        # Try polygon-level location codes first, then fall back to tehsil centroid
        entity_type = "mws" if mws_id_in else ("village" if village_id_in else "tehsil")
        entity_id = (
            str(mws_id_in).strip()
            if mws_id_in
            else (str(village_id_in).strip() if village_id_in else None)
        )
        encoded, _e_msg, _e_code, _e_http = encode_entity_location_codes(
            entity_type=entity_type,
            state=st_s,
            district=dist_s,
            tehsil=teh_s,
            entity_id=entity_id,
            adaptive=include_coverage,
            max_cells=32,
            soi_path=soi_path,
        )
        if encoded and isinstance(encoded.get("location_codes"), dict):
            location_codes = encoded["location_codes"]
            if not include_coverage and "coverage" in location_codes:
                location_codes = {k: v for k, v in location_codes.items() if k != "coverage"}
        else:
            ref = get_tehsil_reference_point(st_s, dist_s, teh_s, soi_path=soi_path)
            if ref is None:
                ref = resolve_locality_reference(f"{teh_s}, {st_s}", soi_path=soi_path)
            if ref is not None:
                ref_lat, ref_lon, _label = ref
                location_codes = build_point_codes_with_admin(
                    ref_lat,
                    ref_lon,
                    admin_details=admin_details,
                    entity_type=entity_type,
                    entity_id=entity_id or f"{valid_gee_text(st_s.lower())}.{valid_gee_text(dist_s.lower())}.{valid_gee_text(teh_s.lower())}",
                    soi_path=soi_path,
                )

    # Optionally upgrade location_codes with polygon coverage for resolved MWS/Village
    resolved_mws_id = (
        str(mws_info.get("mws_id")).strip()
        if isinstance(mws_info, dict) and mws_info.get("mws_id")
        else (str(mws_id_in).strip() if mws_id_in else None)
    )
    if include_coverage and admin_details and (location_codes is None or "coverage" not in location_codes):
        cov_type = "mws" if resolved_mws_id else "tehsil"
        encoded, _em, _ec, _eh = encode_entity_location_codes(
            entity_type=cov_type,
            state=admin_details.get("State"),
            district=admin_details.get("District"),
            tehsil=admin_details.get("Tehsil"),
            entity_id=resolved_mws_id,
            adaptive=True,
            max_cells=32,
            soi_path=soi_path,
        )
        if encoded and isinstance(encoded.get("location_codes"), dict):
            location_codes = encoded["location_codes"]

    # Fetch KYL indicators, Tehsil/MWS datasets, and optional fortnight hydrology
    kyl_payload: dict | None = None
    datasets_payload: dict | None = None
    datasets_status: dict[str, Any] = {"generated": None}
    fortnight_payload: dict | None = None

    if admin_details and admin_details.get("State") and admin_details.get("District") and admin_details.get("Tehsil"):
        st_disp = admin_details["State"]
        dist_disp = admin_details["District"]
        teh_disp = admin_details["Tehsil"]
        st_slug = valid_gee_text(st_disp.lower())
        dist_slug = valid_gee_text(dist_disp.lower())
        teh_slug = valid_gee_text(teh_disp.lower())

        datasets_payload, datasets_status = _extract_tehsil_datasets_for_dossier(
            st_slug,
            dist_slug,
            teh_slug,
            mws_id=resolved_mws_id,
            datasets_values=datasets_values,
            fields_values=fields_values,
            years_values=years_values,
            summary_mode=summary_raw,
            compact=compact,
            verified_geography=verified_admin_geo,
        )
        if datasets_status.get("precompute_queued"):
            precompute_status = "queued"

        if include_kyl and resolved_mws_id and datasets_status.get("generated") is not False:
            try:
                _, excel_ok = excel_file_exists(st_slug, dist_slug, teh_slug)
                if excel_ok:
                    kyl_raw = get_mws_json_from_kyl_indicator(
                        st_slug, dist_slug, teh_slug, resolved_mws_id
                    )
                    if isinstance(kyl_raw, list) and kyl_raw:
                        kyl_payload = flat_kyl_indicator_payload(kyl_raw)
                        if kyl_fields_values:
                            try:
                                kyl_payload = filter_kyl_indicator_payload(
                                    kyl_payload, kyl_fields_values
                                )
                            except ValueError:
                                pass
            except Exception:
                kyl_payload = None

        if include_fortnight and resolved_mws_id:
            try:
                ts_raw = get_mws_time_series_data(
                    st_slug, dist_slug, teh_slug, resolved_mws_id
                )
                if isinstance(ts_raw, dict) and ts_raw.get("time_series"):
                    fortnight_payload = fortnight_structure_from_mws(ts_raw)
            except Exception:
                fortnight_payload = None

    elif admin_details and admin_details.get("State"):
        st_disp = admin_details["State"]
        dist_disp = admin_details.get("District")
        datasets_status = {
            "generated": None,
            "scope": "district" if dist_disp else "state",
            "state": st_disp,
            "district": dist_disp,
            "note": (
                "Macro administrative dossier. Query /api/v2/list_tehsils/ or "
                "/api/v2/get_state_summary/ for tehsil-level coverage and rollups."
            ),
        }
        try:
            from .inventory import list_tehsils_inventory

            datasets_payload = {
                "tehsil_inventory": list_tehsils_inventory(st_disp, district_name=dist_disp)
            }
        except Exception:
            datasets_payload = None

    # Live pan-India multilevel socio-environmental indicators (works on demand even without GEE tehsil sheets)
    multilevel_payload: dict[str, Any] | None = None
    if include_multilevel:
        decoded_in = resolved_input.get("decoded") if isinstance(resolved_input.get("decoded"), dict) else {}
        q_lat = decoded_in.get("latitude") or resolved_input.get("latitude")
        q_lon = decoded_in.get("longitude") or resolved_input.get("longitude")
        if q_lat is None and isinstance(location_codes, dict):
            q_lat = location_codes.get("anchor_lat") or location_codes.get("latitude")
            q_lon = location_codes.get("anchor_lon") or location_codes.get("longitude")
        multilevel_payload = _extract_multilevel_indicators_for_dossier(
            lat=q_lat,
            lon=q_lon,
            datasets_filter=multilevel_datasets_values or None,
        )

    # Build direct links back into CoRE Stack Explorer and APIs
    links: dict[str, Any] = {
        "data_catalog_endpoint": "/api/v2/data_catalog/",
        "llms_txt_url": "/llms.txt",
        "pipeline_endpoints": {
            short_key: f"/api/v1/generate_{short_key}/"
            for short_key, *_ in _MULTILEVEL_DOSSIER_SPECS
        },
    }
    olc_val = (location_codes or {}).get("olc")
    if admin_details and admin_details.get("State") and admin_details.get("District") and admin_details.get("Tehsil"):
        base_qs = urlencode(
            {
                "state": admin_details["State"],
                "district": admin_details["District"],
                "tehsil": admin_details["Tehsil"],
            }
        )
        explorer_params = {
            "state": admin_details["State"],
            "district": admin_details["District"],
            "tehsil": admin_details["Tehsil"],
        }
        if olc_val:
            explorer_params["code"] = olc_val
        links["landscape_explorer_url"] = (
            f"https://explorer.core-stack.org/explore_data?{urlencode(explorer_params)}"
        )
        links["generated_layers_endpoint"] = f"/api/v2/get_generated_layer_urls/?{base_qs}"
        if resolved_mws_id:
            mws_qs = urlencode(
                {
                    "state": admin_details["State"],
                    "district": admin_details["District"],
                    "tehsil": admin_details["Tehsil"],
                    "mws_id": resolved_mws_id,
                }
            )
            links["mws_report_endpoint"] = f"/api/v2/get_mws_report/?{mws_qs}"
    elif admin_details and admin_details.get("State"):
        q_admin = {"state": admin_details["State"]}
        if admin_details.get("District"):
            q_admin["district"] = admin_details["District"]
        if olc_val:
            q_admin["code"] = olc_val
        links["landscape_explorer_url"] = (
            f"https://explorer.core-stack.org/explore_data?{urlencode(q_admin)}"
        )
        links["list_tehsils_endpoint"] = f"/api/v2/list_tehsils/?{urlencode({k: v for k, v in q_admin.items() if k != 'code'})}"
        links["state_summary_endpoint"] = f"/api/v2/get_state_summary/?{urlencode({**{k: v for k, v in q_admin.items() if k != 'code'}, 'dataset': 'drought'})}"
    elif olc_val:
        links["landscape_explorer_url"] = (
            f"https://explorer.core-stack.org/explore_data?{urlencode({'code': olc_val})}"
        )

    dossier: dict[str, Any] = {
        "resolved_input": resolved_input,
        "location_codes": location_codes,
        "place": {
            "admin_details": admin_details,
            "basin": basin_info,
            "mws": mws_info,
            "village": village_info,
            "waterbodies": waterbodies_info,
            "intersecting_mws": intersecting_mws,
            "intersecting_villages": intersecting_villages,
            "intersecting_waterbodies": intersecting_waterbodies,
        },
        "datasets_status": datasets_status,
        "kyl_indicators": kyl_payload,
        "multilevel_indicators": multilevel_payload,
        "datasets": datasets_payload,
        "fortnight_hydrology": fortnight_payload,
        "precompute_status": precompute_status,
        "links": links,
        "governance": dict(CORESTACK_GOVERNANCE_NOTICE),
    }

    return round_floats(dossier, precision=6), None, None, 200


def batch_build_place_dossiers(
    body: dict,
    *,
    max_items: int = MAX_DOSSIER_BATCH_ITEMS,
    soi_path: str | None = None,
) -> dict:
    """Batch-build up to ``max_items`` place dossiers in one POST call."""
    if not isinstance(body, dict):
        raise ValueError("Request body must be a JSON object.")
    raw_items = body.get("items")
    if not isinstance(raw_items, list) or len(raw_items) == 0:
        raise ValueError("'items' must be a non-empty list of place query objects or location codes.")
    if len(raw_items) > max_items:
        raise ValueError(
            f"Too many items ({len(raw_items)}). Maximum allowed per batch dossier request is {max_items}."
        )

    # Top-level defaults shared across batch items unless overridden per item
    shared_defaults = {
        k: body[k]
        for k in (
            "datasets",
            "data",
            "fields",
            "years",
            "summary",
            "compact",
            "include_kyl",
            "kyl_fields",
            "include_waterbodies",
            "waterbody_limit",
            "include_fortnight",
            "include_coverage",
            "include_multilevel",
            "multilevel_datasets",
            "include_indicators",
            "indicator_datasets",
            "include_shrug",
            "shrug_datasets",
        )
        if k in body
    }

    results = []
    resolved_count = 0
    error_count = 0
    for idx, raw_item in enumerate(raw_items):
        if isinstance(raw_item, str):
            item_dict = {**shared_defaults, "code": raw_item}
            item_id = str(idx)
        elif isinstance(raw_item, dict):
            item_id = str(raw_item.get("id", idx))
            item_dict = {**shared_defaults, **raw_item}
        else:
            error_count += 1
            results.append(
                {
                    "id": str(idx),
                    "status": "error",
                    "code": "INVALID_ITEM",
                    "error": "Each item must be a location code string or query object.",
                }
            )
            continue

        dossier, err_msg, err_code, _http = build_place_dossier(
            item_dict, soi_path=soi_path
        )
        if dossier is None:
            error_count += 1
            results.append(
                {
                    "id": item_id,
                    "status": "error",
                    "code": err_code,
                    "error": err_msg,
                }
            )
        else:
            resolved_count += 1
            results.append(
                {
                    "id": item_id,
                    "status": "ok",
                    "dossier": dossier,
                }
            )

    return round_floats(
        {
            "total_items": len(raw_items),
            "resolved_count": resolved_count,
            "error_count": error_count,
            "results": results,
        },
        precision=6,
    )


# ---------------------------------------------------------------------------
# Direct Tidy CSV Export for Spreadsheets / R / pandas
# ---------------------------------------------------------------------------


def render_place_dossier_csv(dossier: dict) -> str:
    """
    Flatten a Place Dossier into a clean, self-describing tidy CSV table so
    researchers, NGOs, and spreadsheet users can consume everything directly
    without JSON parsing or an MCP server.
    """
    buf = io.StringIO()
    fieldnames = [
        "section",
        "dataset",
        "variable",
        "year",
        "value",
        "unit",
        "entity_id",
        "olc",
        "digipin",
        "core_stack_code",
        "state",
        "district",
        "tehsil",
    ]
    writer = csv.DictWriter(buf, fieldnames=fieldnames)
    writer.writeheader()

    lc = dossier.get("location_codes") or {}
    place = dossier.get("place") or {}
    admin = place.get("admin_details") or {}
    mws = place.get("mws") or {}
    village = place.get("village") or {}

    base_ctx = {
        "olc": lc.get("olc") or "",
        "digipin": lc.get("digipin") or "",
        "core_stack_code": lc.get("core_stack_code") or "",
        "state": admin.get("State") or "",
        "district": admin.get("District") or "",
        "tehsil": admin.get("Tehsil") or "",
    }
    primary_eid = (
        mws.get("mws_id")
        or village.get("village_id")
        or admin.get("Tehsil")
        or ""
    )

    def _emit(section: str, dataset: str, variable: str, value: Any, unit: str = "", year: str = "", entity_id: Any = None):
        if value is None:
            return
        writer.writerow(
            {
                **base_ctx,
                "section": section,
                "dataset": dataset,
                "variable": variable,
                "year": str(year) if year is not None else "",
                "value": value,
                "unit": unit or "",
                "entity_id": str(entity_id if entity_id is not None else primary_eid),
            }
        )

    # 1. Location codes & place metadata
    for k in ("olc", "short_olc_with_locality", "digipin", "digipin_display", "core_stack_code", "human_phrase"):
        if lc.get(k):
            _emit("location_codes", "location_codes", k, lc.get(k))
    if mws.get("mws_id"):
        _emit("place", "mws", "mws_id", mws.get("mws_id"))
    if village.get("village_name"):
        _emit("place", "village", "village_name", village.get("village_name"), entity_id=village.get("village_id"))

    # 2. KYL indicators
    kyl = dossier.get("kyl_indicators") or {}
    kyl_rows = kyl.get("indicators") if "indicators" in kyl else kyl.get("kyl_indicators")
    kyl_units = kyl.get("indicator_units") or kyl.get("kyl_units") or {}
    if isinstance(kyl_rows, dict):
        kyl_iter = [kyl_rows]
    elif isinstance(kyl_rows, list):
        kyl_iter = kyl_rows
    else:
        kyl_iter = []
    for row in kyl_iter:
        if not isinstance(row, dict):
            continue
        row_eid = row.get("mws_id") or row.get("uid") or primary_eid
        for k, v in row.items():
            if k in ("mws_id", "uid") or isinstance(v, (dict, list)):
                continue
            _emit("kyl_indicators", "kyl_indicators", k, v, unit=str(kyl_units.get(k) or ""), entity_id=row_eid)

    # 3. Precomputed tehsil / MWS datasets
    ds = dossier.get("datasets") or {}
    tehsil_data = ds.get("tehsil_data") or {}
    tehsil_units = ds.get("tehsil_units") or {}
    tehsil_time = ds.get("tehsil_time") or {}

    for sheet_name, sheet_val in tehsil_data.items():
        sheet_units = tehsil_units.get(sheet_name) or {}
        if isinstance(sheet_val, dict):
            rows_list = [sheet_val]
        elif isinstance(sheet_val, list):
            rows_list = sheet_val
        else:
            continue

        for row in rows_list:
            if not isinstance(row, dict):
                continue
            if "annual" in row and isinstance(row["annual"], dict):
                meta = row.get("metadata") if isinstance(row.get("metadata"), dict) else {}
                row_eid = meta.get("uid") or meta.get("mws_id") or primary_eid
                annual = row["annual"]
                times = annual.get("time") or tehsil_time.get(sheet_name) or []
                for k, series in annual.items():
                    if k == "time":
                        continue
                    unit_val = str(sheet_units.get(k) or "")
                    if isinstance(series, list):
                        for idx, val in enumerate(series):
                            yr = str(times[idx]) if idx < len(times) else str(idx)
                            _emit("datasets", sheet_name, k, val, unit=unit_val, year=yr, entity_id=row_eid)
                    elif not isinstance(series, dict):
                        _emit("datasets", sheet_name, k, series, unit=unit_val, entity_id=row_eid)
                for mk, mv in meta.items():
                    if mk not in ("uid", "mws_id") and not isinstance(mv, (dict, list)):
                        _emit("datasets", sheet_name, mk, mv, unit=str(sheet_units.get(mk) or ""), entity_id=row_eid)
            else:
                row_eid = row.get("uid") or row.get("mws_id") or primary_eid
                for k, v in row.items():
                    if k in ("uid", "mws_id") or isinstance(v, (dict, list)):
                        continue
                    _emit("datasets", sheet_name, k, v, unit=str(sheet_units.get(k) or ""), entity_id=row_eid)

    # 4. Live multilevel indicators (pm25, rwi, viirs_nightlights, vcf_forest, secc_consumption, economic_census)
    ml_block = dossier.get("multilevel_indicators") or {}
    ml_datasets = ml_block.get("datasets") or {}
    ml_units = ml_block.get("units") or {}
    ml_eid = ml_block.get("primary_shrid2") or primary_eid
    for ds_name, ds_vals in ml_datasets.items():
        if not isinstance(ds_vals, dict):
            continue
        ds_unit_map = ml_units.get(ds_name) or {}
        for var_name, val in ds_vals.items():
            if isinstance(val, (dict, list)):
                continue
            _emit(
                "multilevel_indicators",
                ds_name,
                var_name,
                val,
                unit=str(ds_unit_map.get(var_name) or ""),
                entity_id=ml_eid,
            )

    # 5. Waterbodies
    for wb in place.get("waterbodies") or []:
        if not isinstance(wb, dict):
            continue
        wb_id = wb.get("UID") or wb.get("wb_id") or ""
        if wb.get("distance_m") is not None:
            _emit("waterbodies", "nearest_waterbodies", "distance_m", wb.get("distance_m"), unit="m", entity_id=wb_id)
        if wb.get("waterbody_name"):
            _emit("waterbodies", "nearest_waterbodies", "waterbody_name", wb.get("waterbody_name"), entity_id=wb_id)

    return buf.getvalue()
