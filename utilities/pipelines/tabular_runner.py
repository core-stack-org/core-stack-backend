"""Shared runner for multilevel tabular local pipelines.

This module keeps reusable request parsing, caching, crosswalk joins,
weighted aggregation, ASD-STE100 README/metadata generation, GeoServer
publication, Layer DB registration, and CLI plumbing in one place so each
dataset pipeline stays small (200-400 lines across two readable files).
"""

from __future__ import annotations

import argparse
import json
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

import geopandas as gpd
import numpy as np
import pandas as pd

from computing.config_loader import DATA_DIR
from utilities.geoserver_sync_gate import should_skip_sync

from .admin import (
    ADMIN_COLUMN_DESCRIPTIONS,
    ADMIN_PRESENTATION_COLUMNS,
    AdminScope,
    admin_output_frame,
    resolve_registration_scope,
)
from .data_paths import resolve_data_path, resolve_multilevel_resource
from .gpkg import quote_identifier
from .multilevel import (
    MultilevelScope,
    aggregate_to_units,
    select_multilevel_scope,
)
from .outputs import (
    OutputBundle,
    dataframe_eda,
    friendly_datatype,
    input_signatures,
    layer_slug,
    scope_output_identity,
    slug,
    stable_hash,
    utc_now_text,
)
from .publish import publish_gpkg_layer
from .schema import (
    STATUS_MATCHED,
    STATUS_NO_DATA,
    STATUS_NO_VILLAGE_ID,
    OutputOptions,
    PublishOptions,
    ValidationIssue,
    coerce_bool,
    load_config,
    status_column_config,
)
from .unicode import normalize_unicode_frame

SHARED_COLUMN_METADATA: dict[str, tuple[str, str]] = {
    "index": (ADMIN_COLUMN_DESCRIPTIONS["index"], "dimensionless"),
    "state_id": (ADMIN_COLUMN_DESCRIPTIONS["state_id"], "NA"),
    "district_id": (ADMIN_COLUMN_DESCRIPTIONS["district_id"], "NA"),
    "tehsil_id": (ADMIN_COLUMN_DESCRIPTIONS["tehsil_id"], "NA"),
    "village_id": (ADMIN_COLUMN_DESCRIPTIONS["village_id"], "NA"),
    "state_name": (ADMIN_COLUMN_DESCRIPTIONS["state_name"], "NA"),
    "district_name": (ADMIN_COLUMN_DESCRIPTIONS["district_name"], "NA"),
    "tehsil_name": (ADMIN_COLUMN_DESCRIPTIONS["tehsil_name"], "NA"),
    "village_name": (ADMIN_COLUMN_DESCRIPTIONS["village_name"], "NA"),
    "unit_id": ("Unique identifier of the output geographic unit.", "NA"),
    "gp_id": ("Local Government Directory (LGD) Gram Panchayat code.", "NA"),
    "gp_name": ("Gram Panchayat name.", "NA"),
    "mws_id": ("CoRE Stack Microwatershed unique identifier.", "NA"),
    "area_km2": ("Metric polygon area computed in EPSG:7755.", "km2"),
    "primary_shrid2": ("Primary SHRID2 location identifier linked to this unit.", "NA"),
    "match_method": ("Crosswalk method that linked this unit to source records.", "NA"),
    "match_confidence": ("Crosswalk confidence class (HIGH, MEDIUM, LOW, or NONE).", "NA"),
    "matched_villages": ("Count of matched admin village rows inside this unit.", "count"),
    "total_villages": ("Total count of admin village rows inside this unit.", "count"),
    "olc_code": ("10-character Open Location Code (Plus Code) at the polygon interior anchor.", "NA"),
    "digipin_code": ("10-character India Post DIGIPIN at the polygon interior anchor.", "NA"),
    "digipin_display": ("Grouped 3-4-3 India Post DIGIPIN display string at the polygon interior anchor.", "NA"),
}


@dataclass(frozen=True)
class MultilevelPipelineSpec:
    """Declarative specification for one multilevel pipeline."""

    name: str
    algorithm: str
    algorithm_version: str
    config_path: Path
    default_dataset_sqlite: str
    default_workspace: str
    weight_column: str | None
    aggregation_rules_fn: Callable[[Sequence[str]], dict[str, str]]
    derive_and_filter_fn: Callable[
        [pd.DataFrame, Mapping[str, Any]],
        tuple[pd.DataFrame, list[str], list[ValidationIssue]],
    ]
    column_meta_fn: Callable[[str], tuple[str | None, str | None]]


def compute_ols_slope(years: Sequence[int], matrix: np.ndarray) -> np.ndarray:
    """Compute vectorized per-row OLS slope (units per year) ignoring NaNs."""

    x = np.asarray(years, dtype=np.float64)
    y = np.asarray(matrix, dtype=np.float64)
    valid = ~np.isnan(y)
    count = valid.sum(axis=1)
    x_valid = np.where(valid, x[None, :], 0.0)
    y_valid = np.where(valid, y, 0.0)
    safe_n = np.where(count > 0, count, 1.0)
    x_mean = x_valid.sum(axis=1) / safe_n
    y_mean = y_valid.sum(axis=1) / safe_n
    dx = np.where(valid, x[None, :] - x_mean[:, None], 0.0)
    dy = np.where(valid, y - y_mean[:, None], 0.0)
    denom = (dx * dx).sum(axis=1)
    numer = (dx * dy).sum(axis=1)
    slope = np.full(y.shape[0], np.nan, dtype=np.float64)
    ok = (count >= 2) & (denom > 0)
    slope[ok] = numer[ok] / denom[ok]
    return slope


def parse_year_filter(
    years_opt: Any,
    available_years: Sequence[int],
) -> list[int]:
    """Parse an optional ``years`` filter (all, latest, range, or explicit list)."""

    ordered = sorted(int(y) for y in available_years)
    if not ordered or years_opt is None:
        return ordered
    if isinstance(years_opt, str):
        text = years_opt.strip().lower()
        if text in {"", "all"}:
            return ordered
        if text == "latest":
            return [ordered[-1]]
        if "-" in text:
            parts = [int(p.strip()) for p in text.split("-", 1)]
            return [y for y in ordered if parts[0] <= y <= parts[1]]
        return [int(p.strip()) for p in text.split(",") if p.strip().isdigit() and int(p.strip()) in ordered]
    if isinstance(years_opt, int):
        return [years_opt] if years_opt in ordered else []
    if isinstance(years_opt, (list, tuple)):
        vals = [int(v) for v in years_opt]
        return [y for y in ordered if y in set(vals)]
    return ordered


def multilevel_api_request_payload(
    data: Mapping[str, Any],
    *,
    overwrite: bool = True,
) -> dict[str, Any]:
    """Normalize simple or multilevel/zoom API bodies into one standard payload."""

    body = dict(data or {})
    scope_in = dict(body["scope"]) if isinstance(body.get("scope"), Mapping) else {}
    scope_keys = (
        "level",
        "scope_level",
        "state",
        "state_name",
        "district",
        "district_name",
        "block",
        "block_name",
        "tehsil_name",
        "gp_id",
        "lgd_gp_code",
        "gp_name",
        "panchayat_name",
        "mws_id",
        "mws_uid",
        "uid",
        "mws_path",
        "roi_path",
        "geometry",
        "geojson",
        "village_id",
        "village_ids",
        "village",
        "village_name",
        "village_names",
        "shrid2",
        "shrid2s",
        "lat",
        "latitude",
        "lon",
        "lng",
        "longitude",
        "code",
        "location_code",
        "olc",
        "plus_code",
        "digipin",
        "bbox",
        "zoom",
        "zoom_level",
        "granularity",
        "output_granularity",
        "prefer_unit",
        "domain_unit",
        "simplify_tolerance",
        "q",
        "query",
        "pincode",
        "pin",
        "near",
        "radius_km",
        "radius",
    )
    for key in scope_keys:
        if key not in scope_in and body.get(key) is not None:
            scope_in[key] = body[key]

    scope = MultilevelScope.from_mapping(scope_in)
    if (
        scope.level not in {"country"}
        and not scope.state_name
        and not scope.district_name
        and not scope.tehsil_name
        and not scope.village_ids
        and not scope.village_names
        and not scope.shrid2s
        and not scope.gp_id
        and not scope.gp_name
        and not scope.mws_id
        and not scope.mws_path
        and not scope.geometry
        and scope.bbox is None
        and not scope.location_code
        and not scope.pincode
        and not scope.near
        and not scope.query
        and (scope.lat is None or scope.lon is None)
    ):
        raise ValueError(
            "Provide state/district/block, q, gp_id/gp_name, mws_id/mws_path/geometry, "
            "village_ids/village_name, shrid2, pincode, near, code/digipin/olc, lat/lon, bbox, or level='country'."
        )

    options = dict(body.get("options") or {})
    for opt_key in (
        "detail_level",
        "years",
        "stats",
        "categories",
        "sector",
        "min_match_confidence",
        "include_match_diagnostics",
        "include_location_codes",
        "include_error_metrics",
        "include_industry_breakdown",
        "theme",
        "quarters",
        "only_aspirational",
        "include_feature_scores",
        "include_quarterly_series",
        "include_kpi_deltas",
        "include_state_benchmarks",
    ):
        if opt_key not in options and body.get(opt_key) is not None:
            options[opt_key] = body[opt_key]

    publish = dict(body.get("publish") or {})
    for key, default in (
        ("sync_to_geoserver", False),
        ("overwrite", overwrite),
        ("register_layers", True),
        ("use_pregenerated", False),
    ):
        publish.setdefault(key, body.get(key, default))
    if should_skip_sync():
        publish["sync_to_geoserver"] = False

    return {
        "scope": asdict(scope),
        "options": options,
        "outputs": dict(body.get("outputs") or {}),
        "publish": publish,
        "return_result": coerce_bool(body.get("return_result"), False),
    }


def _safe_layer_slug(value: Any) -> str:
    try:
        return layer_slug(value)
    except Exception:
        return slug(value)


def _resolve_output_identity(
    prefix: str,
    scope: MultilevelScope,
    target_granularity: str,
    resolved_info: Mapping[str, Any],
) -> tuple[tuple[str, ...], str, AdminScope | None]:
    """Build deterministic directory parts and GeoPackage/GeoServer layer name."""

    st = resolved_info.get("state_name") or scope.state_name
    dt = resolved_info.get("district_name") or scope.district_name
    th = resolved_info.get("tehsil_name") or scope.tehsil_name
    lp = _safe_layer_slug(prefix)
    eff_level = str(resolved_info.get("entity_type") or scope.level)

    # Preserve standard CoRE Stack tehsil layer naming for tehsil-level village layers
    if eff_level == "tehsil" and target_granularity == "village" and st and dt and th:
        base_scope = AdminScope(level="tehsil", state_name=st, district_name=dt, tehsil_name=th)
        try:
            reg_scope = resolve_registration_scope(base_scope)
        except Exception:
            reg_scope = base_scope
        parts = tuple(p for p in (slug(st), slug(dt), slug(th)) if p)
        name = "_".join(
            p
            for p in (lp, _safe_layer_slug(reg_scope.district_name), _safe_layer_slug(reg_scope.tehsil_name))
            if p
        )
        return parts, name, reg_scope

    if eff_level == "state" and st:
        s_slug = slug(st)
        suffix = f"_{target_granularity}" if target_granularity != "state" else ""
        return (s_slug,), f"{lp}_{_safe_layer_slug(st)}{suffix}", None

    if eff_level == "district" and st and dt:
        suffix = f"_{target_granularity}" if target_granularity != "district" else ""
        return (slug(st), slug(dt)), f"{lp}_{_safe_layer_slug(dt)}{suffix}", None

    if eff_level == "tehsil" and st and dt and th:
        return (slug(st), slug(dt), slug(th)), f"{lp}_{_safe_layer_slug(dt)}_{_safe_layer_slug(th)}_{target_granularity}", None

    if eff_level == "gp":
        gp_token = slug(resolved_info.get("gp_id") or scope.gp_id or resolved_info.get("gp_name") or scope.gp_name or "gp")
        parts = tuple(p for p in (slug(st), slug(dt), slug(th), f"gp_{gp_token}") if p)
        return parts, f"{lp}_gp_{gp_token}_{target_granularity}", None

    if scope.level == "mws":
        mws_token = slug(scope.mws_id or "mws")
        return ("mws", mws_token), f"{lp}_mws_{mws_token}_{target_granularity}", None

    if scope.level == "country":
        return ("country", target_granularity), f"{lp}_india_{target_granularity}", None

    digest = stable_hash({"scope": asdict(scope), "granularity": target_granularity})[:10]
    return (scope.level, digest), f"{lp}_{scope.level}_{target_granularity}_{digest}", None


def _sqlite_columns(sqlite_path: Path, table_name: str = "shrid_wide") -> list[str]:
    import sqlite3

    with sqlite3.connect(f"file:{sqlite_path.as_posix()}?mode=ro", uri=True) as conn:
        return [r[1] for r in conn.execute(f"PRAGMA table_info({quote_identifier(table_name)})").fetchall()]


def _column_metadata_entries(
    frame: pd.DataFrame,
    spec: MultilevelPipelineSpec,
    status_col: str | None,
) -> list[dict[str, Any]]:
    entries: list[dict[str, Any]] = []
    for pos, col in enumerate(frame.columns):
        name = str(col)
        if name in SHARED_COLUMN_METADATA:
            desc, unit = SHARED_COLUMN_METADATA[name]
        elif status_col and name == status_col:
            desc = (
                "Row data availability: matched when source data joined, "
                f"{STATUS_NO_VILLAGE_ID} when the admin polygon lacks a village ID and crosswalk match, "
                f"or {STATUS_NO_DATA} when no source record exists."
            )
            unit = "NA"
        else:
            desc, unit = spec.column_meta_fn(name)
        entries.append(
            {
                "column": name,
                "datatype": friendly_datatype(frame.iloc[:, pos]),
                "unit": unit or "NA",
                "description": desc or f"{spec.name} attribute column.",
            }
        )
    return entries


def _build_readme_lines(
    *,
    config: Mapping[str, Any],
    spec: MultilevelPipelineSpec,
    result_name: str,
    scope: MultilevelScope,
    target_granularity: str,
    options: Mapping[str, Any],
    match_summary: Mapping[str, Any],
    issues: Sequence[ValidationIssue],
    column_entries: Sequence[Mapping[str, Any]],
    geoserver: Mapping[str, Any] | None,
) -> list[str]:
    source_meta = config.get("source_metadata") or {}
    readme_cfg = config.get("readme") or {}
    lines = [
        f"# {result_name}",
        "",
        f"Generated at: `{utc_now_text()}`",
        "",
        "## Summary",
        "",
        str(config.get("description") or "").strip(),
        "",
        "## Request and Resolution",
        "",
        f"- Requested level: `{scope.level}`",
        f"- Output granularity: `{target_granularity}`",
        f"- Zoom level: `{scope.zoom}`",
        f"- Detail level: `{options.get('detail_level', 'full')}`",
        f"- State: `{scope.state_name}`",
        f"- District: `{scope.district_name}`",
        f"- Tehsil: `{scope.tehsil_name}`",
        "",
        "## Data Quality and Crosswalk Match",
        "",
        f"- Output geographic units: `{match_summary.get('output_units', 0)}`",
        f"- Matched geographic units: `{match_summary.get('matched_units', 0)}`",
        f"- Underlying admin rows: `{match_summary.get('underlying_admin_rows', 0)}`",
        f"- Underlying matched admin rows: `{match_summary.get('underlying_matched_admin_rows', 0)}`",
        f"- Match methods: `{json.dumps(match_summary.get('method_counts', {}), sort_keys=True)}`",
        f"- Validation issues: `{len(issues)}`",
        "",
        "## Source and Citation",
        "",
        f"- Dataset: {source_meta.get('title', config.get('title', spec.name))}",
        f"- Release: {source_meta.get('release', 'SHRUG v2.2 (Pakora)')}",
        f"- Metadata URL: {source_meta.get('metadata_url', '')}",
        f"- Citation: {source_meta.get('citation', '')}",
        "",
        "## Column Reference",
        "",
        "| Column | Type | Unit | Description |",
        "| --- | --- | --- | --- |",
    ]
    for entry in column_entries:
        desc = str(entry.get("description") or "").replace("|", "\\|").replace("\n", " ")
        lines.append(
            f"| `{entry['column']}` | {entry.get('datatype', '')} | `{entry.get('unit', 'NA')}` | {desc} |"
        )
    lines.append("")
    if geoserver and (geoserver.get("wfs_url") or geoserver.get("wms_url")):
        lines.extend(
            [
                "## GeoServer Layer",
                "",
                f"- WFS GeoJSON: {geoserver.get('wfs_url')}",
                f"- WMS layer: {geoserver.get('wms_url')}",
                "",
            ]
        )
    if readme_cfg.get("cautions"):
        lines.extend(["## Cautions", ""])
        lines.extend([f"- {item}" for item in readme_cfg["cautions"]])
    return lines


def run_multilevel_pipeline(
    spec: MultilevelPipelineSpec,
    payload: Mapping[str, Any],
) -> dict[str, Any]:
    """Execute one multilevel pipeline and write its standard output bundle."""

    started = time.perf_counter()
    timings: dict[str, float] = {}
    config = load_config(spec.config_path)
    output_cfg = config["output"]
    sources_cfg = config.get("sources") or {}

    scope = MultilevelScope.from_mapping(payload)
    options = dict(payload.get("options") or {})
    options.setdefault("detail_level", "full")
    options.setdefault("min_match_confidence", "LOW")
    options.setdefault("include_match_diagnostics", True)

    outputs_cfg = dict(config.get("default_outputs") or {})
    if isinstance(payload.get("outputs"), Mapping):
        outputs_cfg.update(payload["outputs"])
    outputs = OutputOptions.from_mapping(outputs_cfg)
    publish = PublishOptions.from_mapping(payload.get("publish"))

    admin_gpkg = resolve_data_path(sources_cfg.get("admin_gpkg") or "data/base_resources/cs_admin_standard.gpkg")
    dataset_sqlite = resolve_data_path(sources_cfg.get("dataset_sqlite") or spec.default_dataset_sqlite)
    crosswalk_sqlite = resolve_data_path(
        sources_cfg.get("crosswalk_sqlite") or "data/base_resources/multilevel/cs_admin_shrid_crosswalk.sqlite"
    )

    t0 = time.perf_counter()
    include_geometry = outputs.gpkg or publish.sync_to_geoserver
    selection = select_multilevel_scope(scope, admin_gpkg=admin_gpkg, include_geometry=include_geometry)
    timings["select_scope_seconds"] = round(time.perf_counter() - t0, 3)

    output_parts, result_name, registration_scope = _resolve_output_identity(
        output_cfg["layer_prefix"],
        scope,
        selection.target_granularity,
        selection.resolved_scope_info,
    )
    out_root = resolve_data_path(output_cfg["root"]).joinpath(*output_parts)
    bundle = OutputBundle(out_root, result_name, directory_name=output_cfg["directory_name"])

    cache_key = stable_hash(
        {
            "algorithm": spec.algorithm,
            "version": spec.algorithm_version,
            "scope": asdict(scope),
            "granularity": selection.target_granularity,
            "options": options,
            "outputs": asdict(outputs),
            "publish": {k: v for k, v in asdict(publish).items() if k != "use_pregenerated"},
        }
    )
    signatures = input_signatures(
        {
            "pipeline_config": spec.config_path,
            "admin_gpkg": admin_gpkg,
            "dataset_sqlite": dataset_sqlite,
            "crosswalk_sqlite": crosswalk_sqlite,
        }
    )
    required_paths = tuple(
        k
        for k, flag in (
            ("links_path", True),
            ("run_metadata_path", outputs.metadata),
            ("gpkg_path", outputs.gpkg or (publish.sync_to_geoserver and outputs.geoserver)),
            ("readme_path", outputs.readme),
        )
        if flag
    )
    if publish.use_pregenerated:
        cached = bundle.cached_result(
            cache_key=cache_key,
            signatures=signatures,
            required_result_paths=required_paths,
        )
        if cached:
            cached["cache_hit"] = True
            return cached

    t0 = time.perf_counter()
    available_cols = _sqlite_columns(dataset_sqlite, "shrid_wide")
    agg_rules = spec.aggregation_rules_fn(available_cols)
    agg_frame, match_summary = aggregate_to_units(
        selection,
        dataset_sqlite=dataset_sqlite,
        aggregation_rules=agg_rules,
        weight_column=spec.weight_column,
        min_confidence=str(options.get("min_match_confidence", "LOW")),
        crosswalk_path=crosswalk_sqlite,
        select_columns=list(agg_rules.keys()),
    )
    timings["aggregate_seconds"] = round(time.perf_counter() - t0, 3)

    t0 = time.perf_counter()
    units = selection.units_gdf.copy()
    joined = units.merge(agg_frame, on="unit_id", how="left")
    enriched, value_columns, validation_issues = spec.derive_and_filter_fn(joined, options)

    status_name, status_outputs = status_column_config(config)
    if status_name:
        has_data = enriched["has_data"].fillna(False).astype(bool)
        if "village_id" in enriched.columns and selection.target_granularity == "village":
            enriched[status_name] = [
                STATUS_MATCHED if ok else (STATUS_NO_DATA if pd.notna(vid) else STATUS_NO_VILLAGE_ID)
                for ok, vid in zip(has_data, enriched["village_id"])
            ]
        else:
            enriched[status_name] = [STATUS_MATCHED if ok else STATUS_NO_DATA for ok in has_data]

    diag_cols: list[str] = []
    if coerce_bool(options.get("include_match_diagnostics"), True):
        diag_cols = [
            c
            for c in (
                "primary_shrid2",
                "match_method",
                "match_confidence",
                "matched_villages",
                "total_villages",
            )
            if c in enriched.columns
        ]

    loc_code_cols: list[str] = []
    if coerce_bool(options.get("include_location_codes"), False) and include_geometry and "geometry" in enriched.columns:
        from utilities.location_codes import (
            encode_digipin,
            encode_olc,
            format_digipin_display,
            interior_anchor_point,
        )

        olc_vals: list[str | None] = []
        dp_vals: list[str | None] = []
        dp_disp_vals: list[str | None] = []
        for geom in enriched["geometry"]:
            if geom is None or geom.is_empty:
                olc_vals.append(None)
                dp_vals.append(None)
                dp_disp_vals.append(None)
                continue
            lat_a, lon_a, *_ = interior_anchor_point(geom)
            olc_vals.append(encode_olc(lat_a, lon_a, 10))
            dp = encode_digipin(lat_a, lon_a, 10)
            dp_vals.append(dp)
            dp_disp_vals.append(format_digipin_display(dp) if dp else None)
        enriched["olc_code"] = olc_vals
        enriched["digipin_code"] = dp_vals
        enriched["digipin_display"] = dp_disp_vals
        loc_code_cols = ["olc_code", "digipin_code", "digipin_display"]

    ordered_values: list[str] = []
    if status_name and (not status_outputs or ({"gpkg", "geoserver"} & status_outputs)):
        ordered_values.append(status_name)
    for col in (*loc_code_cols, *diag_cols, *value_columns):
        if col in enriched.columns and col not in ordered_values:
            ordered_values.append(col)

    if selection.target_granularity == "village":
        output_gdf = admin_output_frame(enriched, value_columns=["area_km2", *ordered_values], include_geometry=include_geometry)
    else:
        lead_cols = [
            c
            for c in (
                "unit_id",
                "mws_id",
                "gp_id",
                "gp_name",
                "state_id",
                "district_id",
                "tehsil_id",
                "state_name",
                "district_name",
                "tehsil_name",
                "area_km2",
            )
            if c in enriched.columns
        ]
        keep_cols = list(dict.fromkeys([*lead_cols, *ordered_values]))
        if include_geometry and "geometry" in enriched.columns:
            keep_cols.append("geometry")
        output_gdf = enriched[keep_cols].copy()
        if include_geometry and not isinstance(output_gdf, gpd.GeoDataFrame):
            output_gdf = gpd.GeoDataFrame(output_gdf, geometry="geometry", crs="EPSG:4326")

    output_gdf = normalize_unicode_frame(output_gdf)
    tab_frame = pd.DataFrame(output_gdf.drop(columns=["geometry"], errors="ignore"))
    col_entries = _column_metadata_entries(tab_frame, spec, status_name)
    timings["derive_and_format_seconds"] = round(time.perf_counter() - t0, 3)

    paths: dict[str, str] = {}
    t0 = time.perf_counter()
    if outputs.gpkg or (publish.sync_to_geoserver and outputs.geoserver):
        paths["gpkg_path"] = bundle.write_gpkg({result_name: output_gdf}).as_posix()
    timings["write_local_outputs_seconds"] = round(time.perf_counter() - t0, 3)

    row_count = int(len(tab_frame))
    matched_units = int(match_summary.get("matched_units", 0))
    result: dict[str, Any] = {
        "status": "success",
        "pipeline": spec.name,
        "algorithm": spec.algorithm,
        "algorithm_version": spec.algorithm_version,
        "layer_name": result_name,
        "requested_level": scope.level,
        "output_granularity": selection.target_granularity,
        "detail_level": str(options.get("detail_level", "full")),
        "rows": row_count,
        "matched_rows": matched_units,
        "join_coverage": round(matched_units / row_count, 6) if row_count else 0.0,
        "column_count": int(len(tab_frame.columns)),
        "match_summary": match_summary,
        "validation_issues": [asdict(issue) for issue in validation_issues],
        "state_name": selection.resolved_scope_info.get("state_name") or scope.state_name,
        "district_name": selection.resolved_scope_info.get("district_name") or scope.district_name,
        "tehsil": selection.resolved_scope_info.get("tehsil_name") or scope.tehsil_name,
        "scope_resolution": dict(selection.resolved_scope_info or {}),
        "output_dir": bundle.path.as_posix(),
        "sync_to_geoserver": publish.sync_to_geoserver,
        "links_path": bundle.output_path(".links.json").as_posix(),
        **paths,
    }

    geoserver = None
    if publish.sync_to_geoserver and outputs.geoserver:
        t0 = time.perf_counter()
        workspace = publish.geoserver_workspace or output_cfg.get("geoserver_workspace") or spec.default_workspace
        gpkg_path = result.get("gpkg_path")
        if not gpkg_path:
            geoserver = {"ok": False, "status": "missing_gpkg", "workspace": workspace, "layer_name": result_name}
        else:
            try:
                gs_res = publish_gpkg_layer(
                    gpkg_path, workspace=workspace, layer_name=result_name, overwrite=publish.overwrite
                )
                geoserver = {**asdict(gs_res), "ok": True, "status": "published"}
            except Exception as exc:
                geoserver = {
                    "ok": False,
                    "status": "publish_failed",
                    "workspace": workspace,
                    "layer_name": result_name,
                    "error_type": exc.__class__.__name__,
                    "error": str(exc)[:500],
                }
        timings["publish_geoserver_seconds"] = round(time.perf_counter() - t0, 3)
    result["geoserver"] = geoserver

    published = bool(geoserver and geoserver.get("ok"))
    if publish.register_layers and registration_scope is not None and (published or result.get("gpkg_path")):
        from computing.utils import save_layer_info_to_db, update_layer_sync_status

        dataset_name = output_cfg.get("dataset_name", config.get("title", spec.name))
        layer_id = save_layer_info_to_db(
            state=registration_scope.state_name,
            district=registration_scope.district_name,
            block=registration_scope.tehsil_name,
            layer_name=result_name,
            asset_id="not applicable: local compute GeoServer layer" if published else result["gpkg_path"],
            dataset_name=dataset_name,
            algorithm=spec.algorithm,
            algorithm_version=spec.algorithm_version,
            misc={
                "is_generated_locally": True,
                "output_granularity": selection.target_granularity,
                "detail_level": options.get("detail_level", "full"),
            },
            is_override=publish.overwrite,
        )
        if layer_id is None:
            raise RuntimeError(f"Database registration failed for layer {result_name!r}.")
        if published and update_layer_sync_status(layer_id=layer_id, sync_to_geoserver=True) is None:
            raise RuntimeError(f"GeoServer sync status update failed for layer ID {layer_id}.")
        result["layer_id"] = layer_id
        result["layer_registration"] = {
            "ok": True,
            "status": "registered",
            "dataset": dataset_name,
            "layer_id": layer_id,
        }

    if outputs.readme:
        result["readme_path"] = bundle.write_readme(
            _build_readme_lines(
                config=config,
                spec=spec,
                result_name=result_name,
                scope=scope,
                target_granularity=selection.target_granularity,
                options=options,
                match_summary=match_summary,
                issues=validation_issues,
                column_entries=col_entries,
                geoserver=geoserver,
            )
        ).as_posix()

    bundle.write_links(
        {
            "local": {
                "gpkg_path": result.get("gpkg_path"),
                "layer_name": result_name,
                "readme_path": result.get("readme_path"),
            },
            "geoserver": geoserver,
        }
    )

    result["timings"] = timings
    result["elapsed_seconds"] = round(time.perf_counter() - started, 3)
    if outputs.metadata:
        result["run_metadata_path"] = bundle.write_metadata(
            {
                "request": dict(payload),
                "effective_outputs": asdict(outputs),
                "contextual_resolution": {
                    "requested_level": scope.level,
                    "target_granularity": selection.target_granularity,
                    "zoom": scope.zoom,
                    "simplify_tolerance_deg": selection.simplify_tolerance,
                    "scope_resolution": dict(selection.resolved_scope_info or {}),
                },
                "options": options,
                "result": result,
                "config_path": str(spec.config_path),
                "outputs": {
                    selection.target_granularity: {
                        "columns": col_entries,
                        "eda": dataframe_eda(tab_frame),
                    }
                },
            }
        ).as_posix()

    result["cache_manifest_path"] = bundle.write_cache_manifest(
        {
            "cache_key": cache_key,
            "input_signatures": signatures,
            "required_result_paths": required_paths,
            "result": result,
        }
    ).as_posix()
    return result


def build_cli_main(spec: MultilevelPipelineSpec, description: str) -> Callable[[], None]:
    """Create a standard multilevel CLI entrypoint for a local pipeline."""

    def main() -> None:
        parser = argparse.ArgumentParser(description=description)
        parser.add_argument("--level", default=None)
        parser.add_argument("--state", default=None)
        parser.add_argument("--district", default=None)
        parser.add_argument("--tehsil", "--block", dest="tehsil", default=None)
        parser.add_argument("--gp-id", default=None)
        parser.add_argument("--gp-name", default=None)
        parser.add_argument("--mws-id", default=None)
        parser.add_argument("--mws-path", default=None)
        parser.add_argument("--village-id", action="append", default=None)
        parser.add_argument("--village-name", action="append", default=None)
        parser.add_argument("--shrid2", action="append", default=None)
        parser.add_argument("--pincode", default=None)
        parser.add_argument("--near", default=None)
        parser.add_argument("--radius-km", type=float, default=None)
        parser.add_argument("--q", "--query", dest="q", default=None)
        parser.add_argument("--code", default=None, help="OLC/Plus Code, DIGIPIN, or CS-* handle")
        parser.add_argument("--lat", type=float, default=None)
        parser.add_argument("--lon", type=float, default=None)
        parser.add_argument("--bbox", default=None, help="minx,miny,maxx,maxy")
        parser.add_argument("--zoom", type=float, default=None)
        parser.add_argument("--granularity", default="auto")
        parser.add_argument("--prefer-unit", default="admin")
        parser.add_argument("--detail-level", default="full")
        parser.add_argument("--years", default="all")
        parser.add_argument("--include-location-codes", action="store_true")
        parser.add_argument("--no-geoserver", action="store_true")
        parser.add_argument("--no-register", action="store_true")
        args = parser.parse_args()

        payload = multilevel_api_request_payload(
            {
                "level": args.level,
                "state": args.state,
                "district": args.district,
                "tehsil_name": args.tehsil,
                "gp_id": args.gp_id,
                "gp_name": args.gp_name,
                "mws_id": args.mws_id,
                "mws_path": args.mws_path,
                "village_ids": args.village_id,
                "village_names": args.village_name,
                "shrid2s": args.shrid2,
                "pincode": args.pincode,
                "near": args.near,
                "radius_km": args.radius_km,
                "q": args.q,
                "code": args.code,
                "lat": args.lat,
                "lon": args.lon,
                "bbox": args.bbox,
                "zoom": args.zoom,
                "granularity": args.granularity,
                "prefer_unit": args.prefer_unit,
                "detail_level": args.detail_level,
                "years": args.years,
                "include_location_codes": args.include_location_codes,
                "sync_to_geoserver": not args.no_geoserver,
                "register_layers": not args.no_register,
            },
            overwrite=True,
        )
        result = run_multilevel_pipeline(spec, payload)
        print(json.dumps(result, indent=2, default=str))

    return main
