import os
import re
import requests, json
from django.conf import settings
from django.http import HttpResponse, Http404
from rest_framework.response import Response
import pandas as pd
import geopandas as gpd
from collections import defaultdict
from datetime import datetime
from functools import lru_cache
from computing.config_loader import resolve_stats_excel_base_dir
from nrm_app.settings import GEOSERVER_URL, EXCEL_PATH, BASE_DIR
import numpy as np
from shapely.geometry import Point, shape
from .models import LayerInfo
from django.http import HttpResponse
from rest_framework import status
from pathlib import Path
import pymannkendall as mk
import contextvars
import logging
import time

from . import local_layers
from .sheet_names import EXCEL_SHEET_BY_KEY

# Workspaces whose Excel writer reads another sheet from the workbook
# (via writer.book). Prerequisites must run before dependents.
WORKSPACE_DEPENDENCIES = {
    "forest_fringes": ("lulc_vector",),
    "tree_overall_vector": ("lulc_vector",),
}

# Sparse/entity sheets where each row represents an intersecting feature or
# event rather than a 1-row-per-MWS attribute record. Never pre-fill MWS UIDs
# when writing blank sheets for these, or downstream presence checks will
# miscount placeholder rows as present.
SPARSE_UID_SHEETS = frozenset(
    {
        EXCEL_SHEET_BY_KEY["factory_csr"],
        EXCEL_SHEET_BY_KEY["mining"],
        EXCEL_SHEET_BY_KEY["lcw_conflict"],
        EXCEL_SHEET_BY_KEY["green_credit"],
        EXCEL_SHEET_BY_KEY["agroecological"],
        EXCEL_SHEET_BY_KEY["canal"],
        EXCEL_SHEET_BY_KEY["river"],
        EXCEL_SHEET_BY_KEY["solar_power"],
        EXCEL_SHEET_BY_KEY["wind_power"],
        EXCEL_SHEET_BY_KEY["mws_intersect_swb"],
    }
)


def order_layers_for_dependencies(layers):
    """
    Stably order LayerInfo rows so prerequisite workspaces (e.g.
    ``lulc_vector``) are always processed before workspaces that read their
    sheets from the workbook (e.g. ``forest_fringes``,
    ``tree_overall_vector``).
    """
    layers = list(layers)
    if not layers:
        return layers

    by_ws = {}
    ws_order = []
    for layer in layers:
        ws = layer["workspace"]
        if ws not in by_ws:
            by_ws[ws] = []
            ws_order.append(ws)
        by_ws[ws].append(layer)

    ordered_ws = []
    visited = set()

    def visit(ws, stack):
        if ws in visited or ws not in by_ws or ws in stack:
            return
        stack.add(ws)
        for dep in WORKSPACE_DEPENDENCIES.get(ws, ()):
            visit(dep, stack)
        stack.remove(ws)
        visited.add(ws)
        ordered_ws.append(ws)

    for ws in ws_order:
        visit(ws, set())

    ordered = []
    for ws in ordered_ws:
        ordered.extend(by_ws[ws])
    return ordered


def expand_dependent_workspaces(workspaces, available_workspaces=None):
    """
    Return the requested workspaces plus any transitive downstream dependents
    declared in ``WORKSPACE_DEPENDENCIES`` (e.g. updating ``lulc_vector`` also
    includes ``forest_fringes`` and ``tree_overall_vector``).
    """
    selected = list(dict.fromkeys(workspaces))
    selected_set = set(selected)
    changed = True
    while changed:
        changed = False
        for ws, deps in sorted(WORKSPACE_DEPENDENCIES.items()):
            if ws in selected_set:
                continue
            if available_workspaces is not None and ws not in available_workspaces:
                continue
            if any(dep in selected_set for dep in deps):
                selected.append(ws)
                selected_set.add(ws)
                changed = True
    return selected

# Tehsil being processed; prefixed to every log line so runs over many
# tehsils (or parallel workers) stay readable.
_current_tehsil = contextvars.ContextVar("stats_tehsil", default="")


class _TehsilLogger(logging.LoggerAdapter):
    def process(self, msg, kwargs):
        tehsil = _current_tehsil.get()
        return (f"[{tehsil}] {msg}" if tehsil else msg), kwargs


logger = _TehsilLogger(logging.getLogger(__name__), {})


LAYER_INFO_FIELDS = (
    "id",
    "layer_name",
    "layer_type",
    "workspace",
    "excel_to_be_generated",
    "sheet_name",
    "can_be_absent",
    "start_year",
    "end_year",
    "style_name",
)


def _prod_backend_url() -> str:
    return getattr(settings, "PROD_BACKEND_URL", "").strip().rstrip("/")


def _fetch_layer_info_from_prod(
    *, layer_type=None, workspace=None, excel_to_be_generated=None
):
    prod_url = _prod_backend_url()
    endpoint = f"{prod_url}/api/v1/layer_info/"
    params = {}
    if layer_type is not None:
        params["layer_type"] = layer_type
    if workspace is not None:
        params["workspace"] = workspace
    if excel_to_be_generated is not None:
        params["excel_to_be_generated"] = "true" if excel_to_be_generated else "false"
    headers = {"X-Api-Key": getattr(settings, "PROD_BACKEND_API_KEY", "")}
    try:
        response = requests.get(endpoint, params=params, headers=headers, timeout=30)
        response.raise_for_status()
        payload = response.json()
    except (requests.RequestException, ValueError) as exc:
        raise RuntimeError(f"Failed to fetch LayerInfo from {endpoint}: {exc}") from exc

    if not isinstance(payload, dict) or not isinstance(payload.get("layers"), list):
        raise RuntimeError(f"LayerInfo API at {endpoint} returned an invalid response.")
    return payload["layers"]


def fetch_layers_for_excel_generation():
    """
    Fetch all vector layers where `excel_to_be_generated` is True.

    When PROD_BACKEND_URL is configured, reads from the prod LayerInfo API
    and raises on failure rather than falling back to the local database.
    """
    if _prod_backend_url():
        rows = _fetch_layer_info_from_prod(
            layer_type="vector", excel_to_be_generated=True
        )
        try:
            return [
                {
                    "layer_name": row["layer_name"],
                    "workspace": row["workspace"],
                    "start_year": row.get("start_year"),
                    "end_year": row.get("end_year"),
                }
                for row in rows
            ]
        except (KeyError, TypeError, AttributeError) as exc:
            raise RuntimeError(
                "LayerInfo API returned a malformed layer entry."
            ) from exc

    layers = LayerInfo.objects.filter(
        layer_type="vector", excel_to_be_generated=True
    ).values("layer_name", "workspace", "start_year", "end_year")
    return list(layers)


def fetch_drought_layer_years():
    """
    Fetch drought year strings from LayerInfo (layer_type='vector', workspace='drought').

    When PROD_BACKEND_URL is configured, reads from the prod LayerInfo API
    and raises on failure rather than falling back to the local database.
    """
    if _prod_backend_url():
        rows = _fetch_layer_info_from_prod(layer_type="vector", workspace="drought")
        if len(rows) != 1:
            raise RuntimeError(
                f"Expected 1 drought LayerInfo row from prod, got {len(rows)}."
            )
        row = rows[0]
        if not isinstance(row, dict):
            raise RuntimeError("LayerInfo API returned a malformed drought entry.")
        start_year = row.get("start_year")
        end_year = row.get("end_year")
        if start_year is None or end_year is None:
            raise RuntimeError(
                "Drought LayerInfo from prod is missing start_year/end_year."
            )
        return [str(year) for year in range(int(start_year), int(end_year) + 1)]

    layer = LayerInfo.objects.get(layer_type="vector", workspace="drought")
    return [str(year) for year in range(layer.start_year, layer.end_year + 1)]


def get_url(workspace, layer_name):
    """Construct the GeoServer WFS request URL for fetching GeoJSON data."""
    geojson_url = f"{GEOSERVER_URL}/{workspace}/ows?service=WFS&version=1.0.0&request=GetFeature&typeName={workspace}:{layer_name}&outputFormat=application/json"
    return geojson_url


def get_vector_layer_geoserver(
    state,
    district,
    block,
    specific_sheets=None,
    layer_source=None,
    xlsx_file=None,
    layers=None,
):
    """
    Writes the stats excel for a tehsil, one or more sheets per LayerInfo row.

    By default every layer is fetched from GeoServer. Pass `layer_source`
    (a stats_generator.local_layers.LocalLayerSource) to read locally
    generated layers instead; see generate_local_stats_excel(). `xlsx_file`
    overrides the output path.
    """
    if layers is None:
        layers = fetch_layers_for_excel_generation()
    layers = order_layers_for_dependencies(layers)
    local_mode = layer_source is not None
    run_started = time.monotonic()
    tehsil_token = _current_tehsil.set(f"{state}/{district}/{block}")
    logger.info(
        "Generating stats excel for %s/%s/%s (source=%s)",
        state,
        district,
        block,
        "local" if local_mode else "geoserver",
    )
    if xlsx_file is None:
        base_path = str(resolve_stats_excel_base_dir(EXCEL_PATH))
        district_path = os.path.join(
            base_path,
            state.replace(" ", "_").upper(),
            district.replace(" ", "_").upper(),
        )
        os.makedirs(district_path, exist_ok=True)
        xlsx_file = os.path.join(district_path, f"{district}_{block}.xlsx")

    if specific_sheets is None:
        workspaces_to_process = None
    elif isinstance(specific_sheets, str):
        workspaces_to_process = {specific_sheets}
    else:
        workspaces_to_process = set(specific_sheets)

    # Handle existing sheets when adding specific workspaces
    results = []
    file_exists = os.path.exists(xlsx_file)
    mode = "a" if file_exists else "w"

    shrub_df = None
    tree_df = None
    crop_df = None
    soge_dfs = []
    # Local mode only: which LayerInfo rows were processed, and per row which
    # sheets it wrote (to learn headers for blank sheets of other tehsils).
    processed_layers = []
    written_sheets = set()
    soge_keys = []
    soge_years_seen = set()

    # Use append mode with if_sheet_exists='replace'
    with pd.ExcelWriter(
        xlsx_file,
        engine="openpyxl",
        mode=mode,
        if_sheet_exists="replace" if mode == "a" else None,
    ) as writer:
        for layer in layers:
            workspace = layer["workspace"]

            if workspaces_to_process and workspace not in workspaces_to_process:
                continue

            start_year = layer.get("start_year")
            end_year = layer.get("end_year")

            if "{district}" in layer["layer_name"] and "{block}" in layer["layer_name"]:
                layer_name = layer["layer_name"].format(district=district, block=block)
            else:
                layer_name = layer["layer_name"]

            logger.info("Processing layer %s:%s", workspace, layer_name)
            layer_started = time.monotonic()

            geojson_data = None
            if local_mode:
                key = local_layers.layer_key(workspace, layer["layer_name"])
                processed_layers.append(key)
                if workspace == "soge":
                    # Local SOGE is one file per year; merged after the loop.
                    soge_keys.append(key)
                    years = [
                        (year, data)
                        for year, data in layer_source.fetch_years(
                            workspace, layer_name
                        )
                        if year not in soge_years_seen
                    ]
                    for year, data in years:
                        soge_years_seen.add(year)
                        soge_dfs.append(build_soge_df(data, year, layer_name))
                    results.append(
                        _layer_result(layer_source, layer_name, workspace, bool(years))
                    )
                    continue
                geojson_data = layer_source.fetch(workspace, layer_name)
                if geojson_data is None:
                    results.append(
                        _layer_result(layer_source, layer_name, workspace, False)
                    )
                    continue
                sheets_before = local_layers.sheet_snapshot(writer)
            else:
                try:
                    url = get_url(workspace, layer_name)
                    response = requests.get(url)
                    response.raise_for_status()
                    geojson_data = response.json()
                except requests.exceptions.RequestException as e:
                    logger.error("Failed to fetch %s:%s: %s", workspace, layer_name, e)
                    results.append(
                        {
                            "layer": layer_name,
                            "status": "failed",
                            "workspace": workspace,
                        }
                    )
                    continue

            # Process the data based on workspace
            try:
                if workspace == "terrain":
                    create_excel_for_terrain(geojson_data, xlsx_file, writer)
                elif (
                    workspace == "terrain_lulc"
                    and layer_name == f"{district}_{block}_lulc_slope"
                ):
                    create_excel_for_terrain_lulc_slope(geojson_data, xlsx_file, writer)
                elif (
                    workspace == "terrain_lulc"
                    and layer_name == f"{district}_{block}_lulc_plain"
                ):
                    create_excel_for_terrain_lulc_plain(geojson_data, xlsx_file, writer)
                elif workspace == "swb":
                    create_excel_for_swb(
                        geojson_data, xlsx_file, writer, start_year, end_year
                    )
                    create_excel_for_mws_intersect_swb(geojson_data, writer)
                elif workspace == "nrega_assets":
                    mws_lay_name = f"deltaG_well_depth_{district}_{block}"
                    if local_mode:
                        mws_geojson_datas = layer_source.fetch(
                            "mws_layers", mws_lay_name
                        )
                        if mws_geojson_datas is None:
                            logger.warning(
                                "Skipping nrega_assets for %s/%s: MWS layer %s unavailable",
                                district,
                                block,
                                mws_lay_name,
                            )
                            results.append(
                                _layer_result(
                                    layer_source, layer_name, workspace, False
                                )
                            )
                            continue
                    else:
                        mws_file_url = get_url("mws_layers", mws_lay_name)

                        try:
                            response = requests.get(mws_file_url)
                            response.raise_for_status()
                            mws_geojson_datas = response.json()
                        except requests.exceptions.RequestException as e:
                            logger.error(
                                "Failed to fetch MWS data %s: %s", mws_lay_name, e
                            )
                            continue

                    create_excel_for_nrega_assets(
                        geojson_data,
                        mws_geojson_datas,
                        xlsx_file,
                        writer,
                        start_year,
                        end_year,
                    )
                    try:
                        fetch_village_asset_count(
                            state,
                            district,
                            block,
                            writer,
                            xlsx_file,
                            start_year,
                            end_year,
                            layer_source=layer_source,
                        )
                    except Exception:
                        logger.exception(
                            "Village NREGA asset count failed for %s/%s",
                            district,
                            block,
                        )

                elif workspace == "crop_intensity":
                    create_excel_crop_inten(
                        geojson_data, xlsx_file, writer, start_year, end_year
                    )
                elif workspace in {f"cropping_drought", "drought"}:
                    create_excel_crop_drou(
                        geojson_data, xlsx_file, writer, start_year, end_year
                    )
                elif (
                    workspace == "mws_layers"
                    and layer_name == f"deltaG_well_depth_{district}_{block}"
                ):
                    parsed_data_annual_mws = parse_geojson_annual_mws(geojson_data)
                    create_excel_annual_mws(parsed_data_annual_mws, xlsx_file, writer)
                    try:
                        create_excel_mws_inters_villages(
                            geojson_data,
                            xlsx_file,
                            writer,
                            district,
                            block,
                            layer_source=layer_source,
                        )
                    except Exception:
                        logger.exception(
                            "MWS x village intersection failed for %s/%s",
                            district,
                            block,
                        )
                elif (
                    workspace == "mws_layers"
                    and layer_name == f"deltaG_fortnight_{district}_{block}"
                ):
                    processed_data = [
                        process_feature(feature) for feature in geojson_data["features"]
                    ]
                    create_excel_seas_mws(
                        processed_data, xlsx_file, writer, start_year, end_year
                    )
                elif workspace == "panchayat_boundaries":
                    create_excel_for_village_boun(geojson_data, writer)
                    create_excel_for_village_gp_mapping(geojson_data, writer)

                elif workspace == "drought_causality":
                    create_excel_for_drought_causality(
                        geojson_data, xlsx_file, writer, start_year, end_year
                    )
                elif workspace == "tree_ccd_vector":
                    create_excel_for_ccd(
                        geojson_data, xlsx_file, writer, start_year, end_year
                    )
                elif workspace == "canopy_height_vector":
                    create_excel_for_ch(
                        geojson_data, xlsx_file, writer, start_year, end_year
                    )
                elif workspace == "tree_overall_vector":
                    create_excel_for_overall_tree_change(
                        geojson_data, xlsx_file, writer
                    )
                elif (
                    workspace == "change_detection"
                    and layer_name == f"change_vector_{district}_{block}_Afforestation"
                ):
                    create_excel_chan_detection_afforestation(
                        geojson_data, xlsx_file, writer
                    )
                elif (
                    workspace == "change_detection"
                    and layer_name == f"change_vector_{district}_{block}_CropIntensity"
                ):
                    create_excel_chan_detection_cropintensity(
                        geojson_data, xlsx_file, writer
                    )
                elif (
                    workspace == "change_detection"
                    and layer_name == f"change_vector_{district}_{block}_Deforestation"
                ):
                    create_excel_chan_detection_deforestation(
                        geojson_data, xlsx_file, writer
                    )
                elif (
                    workspace == "change_detection"
                    and layer_name == f"change_vector_{district}_{block}_Degradation"
                ):
                    create_excel_chan_detection_degradation(
                        geojson_data, xlsx_file, writer
                    )
                elif (
                    workspace == "change_detection"
                    and layer_name == f"change_vector_{district}_{block}_Urbanization"
                ):
                    create_excel_chan_detection_urbanization(
                        geojson_data, xlsx_file, writer
                    )
                elif (
                    workspace == "change_detection"
                    and layer_name == f"change_vector_{district}_{block}_ShrubChange"
                ):
                    create_excel_change_detection_ShrubChange(geojson_data, writer)
                elif workspace == "restoration":
                    create_excel_for_restoration(geojson_data, xlsx_file, writer)
                elif workspace == "aquifer":
                    create_excel_for_aquifer(geojson_data, writer)
                elif workspace == "soge":
                    soge_dfs.append(build_soge_df(geojson_data, start_year, layer_name))
                elif workspace == "lcw":
                    create_excel_for_lcw(geojson_data, writer)
                elif workspace == "agroecological":
                    create_excel_for_agroecological(geojson_data, writer)
                elif workspace == "factory_csr":
                    create_excel_for_factory_csr(geojson_data, writer)
                elif workspace == "green_credit":
                    create_excel_for_green_credit(geojson_data, writer)
                elif workspace == "mining":
                    create_excel_for_mining(geojson_data, writer)
                elif workspace == "stream_order":
                    create_excel_for_stream_order(geojson_data, writer)
                elif workspace == "mws_connectivity":
                    create_excel_for_mws_connectivity(geojson_data, writer)
                elif workspace == "mws":
                    create_excel_for_mws(geojson_data, writer)
                elif workspace == "facilities_proximity":
                    create_excel_for_facilities(geojson_data, writer)
                elif workspace == "dem":
                    create_excel_for_dem(geojson_data, writer)
                elif workspace == "canal":
                    create_excel_for_canal(geojson_data, writer)
                elif workspace == "river":
                    create_excel_for_river(geojson_data, writer)
                elif workspace == "lulc_vector":
                    create_excel_for_lulc_vector(
                        geojson_data, writer, start_year, end_year
                    )
                elif workspace == "drainage_density":
                    create_excel_for_drainage_density(geojson_data, writer)
                elif workspace == "antyodaya_2020":
                    create_excel_for_antyodaya_20(geojson_data, writer)
                elif workspace == "livestocks":
                    create_excel_for_livestock(geojson_data, writer)
                elif workspace == "soil_type":
                    create_excel_for_soil_type(geojson_data, writer)
                elif workspace == "soil_health_vector":
                    create_excel_for_soil_health(geojson_data, writer)
                elif workspace == "forest_fringes":
                    create_excel_for_forest_fringe(geojson_data, writer)
                elif workspace == "tree_in_grassland":
                    create_excel_for_tree_in_grassland(geojson_data, writer)
                elif (
                    workspace == "ndvi_timeseries"
                    and layer_name == f"ndvi_timeseries_{district}_{block}_shrub"
                ):
                    shrub_df = create_excel_for_ndvi(geojson_data, "shrub_trend")
                elif (
                    workspace == "ndvi_timeseries"
                    and layer_name == f"ndvi_timeseries_{district}_{block}_tree"
                ):
                    tree_df = create_excel_for_ndvi(geojson_data, "tree_trend")
                elif (
                    workspace == "ndvi_timeseries"
                    and layer_name == f"ndvi_timeseries_{district}_{block}_crop"
                ):
                    crop_df = create_excel_for_ndvi(geojson_data, "crop_trend")
                elif workspace == "forest_fire":
                    create_excel_for_forest_fire(geojson_data, writer)
                elif workspace == "solar_power":
                    _create_excel_for_power_tracker(
                        geojson_data, writer, "solar_power", "solar power"
                    )
                elif workspace == "wind_power":
                    _create_excel_for_power_tracker(
                        geojson_data, writer, "wind_power", "wind power"
                    )

            except Exception:
                if not local_mode:
                    raise
                # Local mode: a writer crashing on this layer's data (e.g. an
                # empty file) costs only this layer; its sheets are written
                # blank afterwards instead of failing the whole tehsil.
                logger.exception(
                    "Writing sheets for %s:%s failed; they will be left blank",
                    workspace,
                    layer_name,
                )
                results.append(
                    {
                        **_layer_result(layer_source, layer_name, workspace, False),
                        "status": "failed",
                    }
                )
                continue
            if local_mode:
                written = local_layers.sheets_written_since(sheets_before, writer)
                written_sheets.update(written)
                local_layers.sheet_templates.learn(
                    key,
                    {s: local_layers.sheet_header(writer, s) for s in written},
                )
                results.append(_layer_result(layer_source, layer_name, workspace, True))
            else:
                results.append(
                    {"layer": layer_name, "status": "success", "workspace": workspace}
                )
            logger.info(
                "Done %s:%s in %.1fs",
                workspace,
                layer_name,
                time.monotonic() - layer_started,
            )
        if soge_dfs:
            if local_mode:
                sheets_before = local_layers.sheet_snapshot(writer)
            create_excel_for_soge(soge_dfs, writer)
            if local_mode:
                written = local_layers.sheets_written_since(sheets_before, writer)
                written_sheets.update(written)
                headers = {s: local_layers.sheet_header(writer, s) for s in written}
                for key in soge_keys:
                    local_layers.sheet_templates.learn(key, headers)
        if local_mode:
            _write_blank_sheets(
                writer,
                layer_source,
                processed_layers,
                written_sheets=written_sheets,
            )
        ndvi_df = None
        if shrub_df is not None:
            ndvi_df = shrub_df
        if tree_df is not None:
            if ndvi_df is None:
                ndvi_df = tree_df
            else:
                ndvi_df = ndvi_df.merge(tree_df, on="UID", how="outer")
        if crop_df is not None:
            if ndvi_df is None:
                ndvi_df = crop_df
            else:
                ndvi_df = ndvi_df.merge(crop_df, on="UID", how="outer")
        if ndvi_df is not None:
            ndvi_df.to_excel(writer, sheet_name=EXCEL_SHEET_BY_KEY["ndvi"], index=False)
            if hasattr(writer, "book") and "ndvi_shrub" in writer.book.sheetnames:
                del writer.book["ndvi_shrub"]
                if hasattr(writer, "sheets") and "ndvi_shrub" in writer.sheets:
                    del writer.sheets["ndvi_shrub"]
                logger.info("Deleted existing 'ndvi_shrub' sheet")
    failed = [r["layer"] for r in results if r["status"] != "success"]
    logger.info(
        "Stats excel for %s/%s/%s written to %s in %.1fs: %d/%d layers ok%s",
        state,
        district,
        block,
        xlsx_file,
        time.monotonic() - run_started,
        len(results) - len(failed),
        len(results),
        f"; not available: {', '.join(failed)}" if failed else "",
    )
    _current_tehsil.reset(tehsil_token)
    return results


def _layer_result(layer_source, layer_name, workspace, ok):
    return {
        "layer": layer_name,
        "workspace": workspace,
        "status": "success" if ok else "missing",
        "origin": layer_source.origins.get(layer_name, local_layers.ORIGIN_MISSING),
        "path": layer_source.paths.get(layer_name, ""),
    }


def _write_blank_sheets(writer, layer_source, layer_keys, written_sheets=None):
    """
    Local mode: every sheet a layer normally produces must exist. Sheets a layer
    did not write here (data unavailable, or its writer failed) are added with
    the column headers learned from other tehsils, values left blank; a UID
    column is pre-filled with the tehsil's MWS ids only for 1-row-per-MWS
    attribute sheets (never for sparse/entity sheets in SPARSE_UID_SHEETS).
    """
    skip = (
        set(writer.book.sheetnames)
        if written_sheets is None
        else set(written_sheets)
    )
    uids = None
    for key in dict.fromkeys(layer_keys):
        sheets = local_layers.sheet_templates.get(key)
        if not sheets:
            logger.warning(
                "No header template yet for %s; its sheets are omitted "
                "(learned once any tehsil has this layer)",
                key,
            )
            continue
        for sheet_name, columns in sheets.items():
            if sheet_name in skip:
                continue
            df = pd.DataFrame(columns=columns)
            if "UID" in columns and sheet_name not in SPARSE_UID_SHEETS:
                if uids is None:
                    uids = layer_source.mws_uids()
                df = pd.DataFrame({"UID": uids}).reindex(columns=columns)
            df.to_excel(writer, sheet_name=sheet_name, index=False)
            skip.add(sheet_name)
            logger.info(
                "Wrote blank sheet '%s' for %s (%d rows)", sheet_name, key, len(df)
            )


def _create_excel_for_power_tracker(geojson_data, writer, layer_key, label):
    """Write a solar or wind power tracker GeoJSON layer to its Excel sheet."""
    logger.debug("inside %s excel generation", label)
    try:
        features = geojson_data["features"]
        df_data = [feature.get("properties", {}) for feature in features]
        df = pd.DataFrame(df_data)
        exclude_cols = [
            "fid",
            "Country/Area",
            "State/Province",
            "Wiki URL",
            "Latitude",
            "Longitude",
            "Project Name in Local Language / Script",
            "Operator Name in Local Language / Script",
            "Owner Name in Local Language / Script",
        ]
        df = df.drop(columns=exclude_cols, errors="ignore")
        df.rename(
            columns={"uid": "UID"},
            inplace=True,
        )
        if "Date Last Researched" in df.columns:
            parsed_dates = pd.to_datetime(df["Date Last Researched"], errors="coerce")
            df["Date Last Researched"] = parsed_dates.dt.strftime("%Y-%m-%d").where(
                parsed_dates.notna(), df["Date Last Researched"]
            )
        if "Start year" in df.columns:
            numeric_years = pd.to_numeric(df["Start year"], errors="coerce")
            valid_years = numeric_years.dropna()
            if (
                not valid_years.empty
                and np.isfinite(valid_years).all()
                and (valid_years % 1 == 0).all()
                and numeric_years.notna().sum() == df["Start year"].notna().sum()
            ):
                df["Start year"] = numeric_years.astype("Int64")
        priority_cols = ["UID"]
        priority_cols = [c for c in priority_cols if c in df.columns]
        other_cols = [c for c in df.columns if c not in priority_cols]
        new_order = priority_cols + other_cols
        df = df[new_order]
        numeric_cols = df.select_dtypes(include=["int64", "float64"]).columns
        df[numeric_cols] = df[numeric_cols].round(2)
        df.to_excel(writer, sheet_name=EXCEL_SHEET_BY_KEY[layer_key], index=False)
        logger.info("Excel file created for %s", label)
    except Exception:
        logger.exception("error while generating excel for %s", label)


def create_excel_for_forest_fire(geojson_data, writer):
    logger.debug("inside forest fire excel generation")
    try:
        features = geojson_data.get("features") or []
        fire_cols = [
            "fire_count_per_year",
            "fire_frp_max_in_MW",
            "fire_frp_mean_in_MW",
        ]
        if not features:
            df = pd.DataFrame(columns=["UID", *fire_cols])
            df.to_excel(
                writer, sheet_name=EXCEL_SHEET_BY_KEY["forest_fire"], index=False
            )
            logger.info("Excel file created for forest fire (0 features)")
            return

        df_data = [feature.get("properties", {}) for feature in features]
        df = pd.DataFrame(df_data)
        exclude_cols = ["id"]
        df = df.drop(columns=exclude_cols, errors="ignore")
        df.rename(
            columns={
                "uid": "UID",
                "fire_count_per_year": "fire_count_per_year",
                "fire_frp_max": "fire_frp_max_in_MW",
                "fire_frp_mean": "fire_frp_mean_in_MW",
            },
            inplace=True,
        )
        priority_cols = ["UID"]
        priority_cols = [c for c in priority_cols if c in df.columns]
        other_cols = [c for c in df.columns if c not in priority_cols]
        new_order = priority_cols + other_cols
        df = df[new_order]
        for col in fire_cols:
            if col in df.columns:
                df[col] = df[col].replace([-9999, -9999.0], 0).fillna(0)
        df = df.fillna(0)
        numeric_cols = df.select_dtypes(include=["int64", "float64"]).columns
        df[numeric_cols] = df[numeric_cols].round(2)
        df.to_excel(writer, sheet_name=EXCEL_SHEET_BY_KEY["forest_fire"], index=False)
        logger.info("Excel file created for forest fire")
    except Exception as e:
        logger.exception("error while generating excel for forest fire")


def create_excel_for_tree_in_grassland(geojson_data, writer):
    logger.debug("inside tree in grassland excel generation")
    try:
        features = geojson_data["features"]
        df_data = [feature.get("properties", {}) for feature in features]
        df = pd.DataFrame(df_data)
        exclude_cols = ["id"]
        df = df.drop(columns=exclude_cols, errors="ignore")
        df.rename(
            columns={"uid": "UID"},
            inplace=True,
        )
        priority_cols = [
            "UID",
            "area_in_ha",
            "shrubland_area_in_ha",
            "isolated_shrub_area_in_ha",
            "shrubs_trees_area_in_ha",
            "tree_in_shrubs_trees_area_in_ha",
            "tree_loss_in_tree_in_shrub_area_in_ha",
        ]
        priority_cols = [c for c in priority_cols if c in df.columns]
        other_cols = [c for c in df.columns if c not in priority_cols]
        new_order = priority_cols + other_cols
        df = df[new_order]
        df = df.fillna(-9999)
        numeric_cols = df.select_dtypes(include=["int64", "float64"]).columns
        df[numeric_cols] = df[numeric_cols].round(2)
        df.to_excel(
            writer, sheet_name=EXCEL_SHEET_BY_KEY["tree_in_grassland"], index=False
        )
        logger.info("Excel file created for tree in grassland")
    except Exception as e:
        logger.exception(
            f"Error occurred while generating excel for tree in grassland {e} "
        )


def create_excel_for_forest_fringe(geojson_data, writer):
    logger.debug("inside forest fringe excel generation")
    try:
        features = geojson_data["features"]
        df_data = [feature.get("properties", {}) for feature in features]
        df = pd.DataFrame(df_data)
        exclude_cols = ["id"]
        df = df.drop(columns=exclude_cols, errors="ignore")
        df.rename(columns={"uid": "UID"}, inplace=True)
        try:
            wb = writer.book
            if "lulc_vector" in wb.sheetnames:
                ws = wb["lulc_vector"]
                headers = [cell.value for cell in ws[1]]
                header_idx = {h: i for i, h in enumerate(headers)}
                uid_idx = header_idx["UID"]
                years = range(2017, 2020)
                tree_forest_cols = [f"tree_forest_area_in_ha_{y}" for y in years]
                tree_forest_idxs = [
                    header_idx[c] for c in tree_forest_cols if c in header_idx
                ]
                missing = [c for c in tree_forest_cols if c not in header_idx]
                if missing:
                    logger.warning("Missing lulc columns: %s", missing)
                lulc_rows = []
                for row in ws.iter_rows(min_row=2, values_only=True):
                    tree_forest_sum = sum((row[i] or 0) for i in tree_forest_idxs)
                    area_under_tree_cover = tree_forest_sum / 3
                    lulc_rows.append(
                        {
                            "UID": row[uid_idx],
                            "area_under_tree_cover": area_under_tree_cover,
                        }
                    )
                lulc_df = pd.DataFrame(
                    lulc_rows, columns=["UID", "area_under_tree_cover"]
                )
                if "UID" in df.columns:
                    df = df.merge(lulc_df, on="UID", how="left")

            else:
                logger.warning("lulc_vector sheet not found")
        except Exception as e:
            logger.exception(f"error get while calculating area_under_tree_cover {e}")
        priority_cols = ["UID", "mws_area_in_ha"]
        priority_cols = [c for c in priority_cols if c in df.columns]
        other_cols = [c for c in df.columns if c not in priority_cols]
        new_order = priority_cols + other_cols
        df = df[new_order]
        df = df.fillna(-9999)
        numeric_cols = df.select_dtypes(include=["int64", "float64"]).columns
        df[numeric_cols] = df[numeric_cols].round(2)
        df.to_excel(
            writer, sheet_name=EXCEL_SHEET_BY_KEY["forest_fringes"], index=False
        )
        logger.info("Excel file created for forest fringes")
    except Exception as e:
        logger.exception(
            f"Error occurred while generating excel for forest fringes {e} "
        )


def create_excel_for_ndvi(data, trend_column):
    logger.debug(f"Inside {trend_column} excel generation")
    try:
        features = data["features"]
        df_data = [feature.get("properties", {}) for feature in features]
        df = pd.DataFrame(df_data)
        df.rename(columns={"uid": "UID"}, inplace=True)
        ndvi_columns = [col for col in df.columns if col != "UID"]
        df[ndvi_columns] = df[ndvi_columns].apply(pd.to_numeric, errors="coerce")
        trend_results = []
        for _, row in df.iterrows():
            ndvi_values = row[ndvi_columns].dropna().to_numpy(dtype=float)
            if len(ndvi_values) < 2:
                trend = "No trend"
                slope = -9999
                mean = -9999
            else:
                result = mk.original_test(ndvi_values)
                trend = result.trend.capitalize()
                slope = round(result.slope, 8)
                mean = round(ndvi_values.mean(), 8)
            trend_results.append(
                {
                    "UID": row["UID"],
                    trend_column: trend,
                    f"{trend_column.replace('_trend', '')}_slope": slope,
                    f"{trend_column.replace('_trend', '')}_mean": mean,
                }
            )
        return pd.DataFrame(
            trend_results,
            columns=[
                "UID",
                trend_column,
                f"{trend_column.replace('_trend', '')}_slope",
                f"{trend_column.replace('_trend', '')}_mean",
            ],
        )
    except Exception as e:
        logger.exception(f"Error occurred while generating " f"{trend_column}: {e}")
        return pd.DataFrame(columns=["UID", trend_column])


def create_excel_for_soil_health(data, writer):
    logger.debug("Inside excel generation of Soil health")
    try:
        features = data["features"]
        df_data = [feature.get("properties", {}) for feature in features]
        df = pd.DataFrame(df_data)
        exclude_cols = [
            "STATE",
            "District",
            "TEHSIL",
            "bacode",
            "sbcode",
            "wsconc",
            "N_count",
            "K_count",
            "P_count",
            "OC_OLM_count",
            "OC_count",
            "id",
        ]
        df = df.drop(columns=exclude_cols, errors="ignore")

        # Rename nutrient columns
        df.rename(
            columns={
                **{
                    col: f"{col}_in_kg_per_ha"
                    for col in df.columns
                    if col.startswith(
                        ("N_p", "K_p", "P_p", "N_mean", "K_mean", "P_mean")
                    )
                },
                **{
                    col: f"{col}_in_percent"
                    for col in df.columns
                    if col.startswith(("OC_mean", "OC_p", "OC_OLM_mean", "OC_OLM_p"))
                },
                "crop_cover_area": "area_under_cropping_in_ha",
                "tree_shrub_area": "area_under_tree_cover_in_ha",
                "uid": "UID",
            },
            inplace=True,
        )

        priority_cols = [
            "UID",
            "area_in_ha",
            "area_under_cropping_in_ha",
            "area_under_tree_cover_in_ha",
        ]
        priority_cols = [
            c for c in priority_cols if c in df.columns
        ]  # keep only existing ones
        other_cols = [c for c in df.columns if c not in priority_cols]

        new_order = priority_cols + other_cols
        df = df[new_order]
        numeric_cols = df.select_dtypes(include=["int64", "float64"]).columns
        df[numeric_cols] = df[numeric_cols].round(2)
        df.to_excel(writer, sheet_name=EXCEL_SHEET_BY_KEY["soil_health"], index=False)
        logger.info("Excel file created for soil_health")
    except Exception as e:
        logger.exception("Issue while generating excel for Soil Health")


def create_excel_for_soil_type(data, writer):
    logger.debug("Inside excel generation of Soil Type")
    try:
        features = data["features"]
        df_data = [feature.get("properties", {}) for feature in features]
        df = pd.DataFrame(df_data)
        exclude_cols = [
            "STATE",
            "District",
            "TEHSIL",
            "bacode",
            "sbcode",
            "wsconc",
            "id",
        ]
        df = df.drop(columns=exclude_cols, errors="ignore")

        rename_cols = {
            "uid": "UID",
            "available_water_capacity": "available_water_capacity_in_mm_per_m",
            "subsoil_bulk_density": "subsoil_bulk_density_in_kg_per_dm3",
            "subsoil_exchange_capacity": "subsoil_exchange_capacity_in_cmol_per_kg",
            "topsoil_bulk_density": "topsoil_bulk_density_in_kg_per_dm3",
            "topsoil_exchange_capacity": "topsoil_exchange_capacity_in_cmol_per_kg",
        }
        df = df.rename(columns=rename_cols)
        numeric_cols = df.select_dtypes(include=["int64", "float64"]).columns
        df[numeric_cols] = df[numeric_cols].round(2)

        priority_cols = [
            "UID",
            "area_in_ha",
        ]
        priority_cols = [c for c in priority_cols if c in df.columns]
        other_cols = [c for c in df.columns if c not in priority_cols]

        new_order = priority_cols + other_cols
        df = df[new_order]

        df.to_excel(writer, sheet_name=EXCEL_SHEET_BY_KEY["soil_type"], index=False)
        logger.info("Excel file created for soil_type")
    except Exception as e:
        logger.exception("issue while generating excel for Soil Type")


def create_excel_for_livestock(data, writer):
    try:
        features = data.get("features", [])
        df_data = [feature.get("properties", {}) for feature in features]
        df = pd.DataFrame(df_data)

        # Columns to exclude
        exclude_cols = [
            "cattle_female",
            "cattle_male",
            "buffalo_female",
            "buffalo_male",
            "sheep_female",
            "sheep_male",
            "goat_female",
            "goat_male",
            "pig_female",
            "pig_male",
        ]
        df = df.drop(columns=exclude_cols, errors="ignore")

        if "village_id" in df.columns:
            df = df[
                df["village_id"].notna()
                & (df["village_id"].astype(str).str.strip() != "")
                & (df["village_id"] != 0)
            ]
        rename_cols = {
            "livestock_status": "data_availability_status",
        }
        df = df.rename(columns=rename_cols)

        df.to_excel(writer, sheet_name=EXCEL_SHEET_BY_KEY["livestock"], index=False)
        logger.info("Excel file created for livestock")
    except Exception as e:
        logger.exception(f"Error in getting livestock data: {e}")


def create_excel_for_antyodaya_20(data, writer):
    try:
        features = data.get("features", [])
        df_data = [feature.get("properties", {}) for feature in features]
        df = pd.DataFrame(df_data)

        if "village_id" in df.columns:
            df = df[
                df["village_id"].notna()
                & (df["village_id"].astype(str).str.strip() != "")
                & (df["village_id"] != 0)
            ]

        exclude_cols = [
            # "shg_pen_feat_value",
            "shg_fed_feat_value",
            "pg_pen_feat_value",
            "fpo_feat_value",
            "pds_util_feat_value",
            "bpl_cov_feat_value",
            "nfsa_cov_feat_value",
            "pension_cov_feat_value",
            "panchayat_bhawan_feat_value",
            "post_office_feat_value",
            "rep_training_feat_value",
            "rep_orientation_feat_value",
            "info_board_feat_value",
            "public_library_feat_value",
            "bank_feat_value",
            "atm_feat_value",
            "bank_correspondent_feat_value",
            "shg_credit_feat_value",
            "jan_dhan_pen_feat_value",
            "electrification_rate_feat_value",
            "electricity_supply_to_msme_feat_value",
            "clean_energy_penetration_feat_value",
            "all_weather_road_feat_value",
            "internal_pucca_road_feat_value",
            "public_transport_feat_value",
            "railway_station_feat_value",
            "pucca_housing_rate_feat_value",
            "housing_scheme_coverage_feat_value",
            "pmay_demand_met_feat_value",
            "ujjwala_coverage_feat_value",
            "awc_infra_enrollment_coverage_feat_value",
            "maternal_health_care_access_feat_value",
            "child_nutrition_development_feat_value",
            "newborn_health_outcomes_feat_value",
            "health_schemes_utilization_feat_value",
            "piped_water_coverage_feat_value",
            "sanitation_coverage_feat_value",
            "drainage_quality_feat_value",
            "waste_disposal_feat_value",
            "biogas_waste_recycling_feat_value",
            "cottage_units_available_feat_value",
            "cottage_industry_participation_feat_value",
            "handloom_feat_value",
            "handicrafts_feat_value",
            "farm_employment_feat_value",
            "community_forest_feat_value",
            "minor_forest_production_feat_value",
            "forest_dependence_feat_value",
            "common_pastures_feat_value",
            "alternative_farming_feat_value",
            "fisheries_aquaculture_feat_value",
            "veterinary_services_feat_value",
            "development_projects_feat_value",
            "milk_routes_feat_value",
            "land_utilization_feat_value",
            "irrigation_infra_watershed_dev_feat_value",
            "nrega_nrm_exp_feat_value",
            "modern_irrigation_feat_value",
            "organic_farming_feat_value",
            "agri_inputs_availability_feat_value",
            "agri_risk_support_feat_value",
            "soil_testing_adoption_feat_value",
            "market_access_feat_value",
            "food_storage_feat_value",
        ]
        df = df.drop(columns=exclude_cols, errors="ignore")
        rename_cols = {
            "antyodaya_status": "data_availability_status",
        }
        df = df.rename(columns=rename_cols)
        numeric_cols = df.select_dtypes(include=["number"]).columns
        df[numeric_cols] = df[numeric_cols].round(2)

        df.to_excel(writer, sheet_name=EXCEL_SHEET_BY_KEY["antyodaya"], index=False)
        logger.info("Excel file created for antyodaya")
    except Exception as e:
        logger.exception(f"Error in getting antyodaya data: {e}")


def create_excel_for_drainage_density(data, writer):
    import ast

    logger.debug("Inside create_excel_for Drainage Density")
    df_data = []
    features = data["features"]

    for feature in features:
        properties = feature["properties"]
        row = {
            "UID": properties.get("uid", ""),
            "area_in_ha": properties.get("area_in_ha", ""),
            "drainage_density_weighted_in_km_per_km2": properties.get(
                "drainage_density_weighted", ""
            ),
            "drainage_density_std_in_km_per_km2": properties.get(
                "drainage_density_std", ""
            ),
            "stream_order_length_in_km": sum(
                ast.literal_eval(properties.get("stream_length_km", ""))
            ),
        }

        df_data.append(row)

    df = pd.DataFrame(df_data)
    df = df.sort_values(["UID"])
    numeric_cols = df.select_dtypes(include=["int64", "float64"]).columns
    df[numeric_cols] = df[numeric_cols].round(2)
    df.to_excel(writer, sheet_name=EXCEL_SHEET_BY_KEY["drainage_density"], index=False)
    logger.info("Excel file created for Drainage Density")


def create_excel_for_lulc_vector(data, writer, start_year, end_year):
    df_data = []
    features = data["features"]

    columns = [
        "barrenlands_area_",
        "built-up_area_",
        "cropland_area_",
        "doubly_cropped_area_",
        "triply_cropped_area_",
        "tree_forest_area_",
        "shrub_scrub_area_",
        "single_kharif_cropped_area_",
        "single_non_kharif_cropped_area_",
        "k_water_area_",
        "kr_water_area_",
        "krz_water_area_",
        "plantation_area_",
    ]

    # Auto-detect populated years from features so 2025 (2025-2026) is included
    # when present and trailing all-null years (e.g. an empty 2026) are omitted.
    detected_years = set()
    for feature in features:
        props = feature.get("properties") or {}
        for k, v in props.items():
            if v is None:
                continue
            for prefix in columns:
                if k.startswith(prefix):
                    tail = k[len(prefix) :]
                    if tail.isdigit() and len(tail) == 4:
                        detected_years.add(int(tail))
                    break

    if detected_years:
        min_y = min(detected_years)
        max_y = max(detected_years)
        eff_start = min(start_year, min_y) if start_year else min_y
        eff_end = max_y
        years = list(range(eff_start, eff_end + 1))
    else:
        years = list(range(start_year, end_year + 1))

    # Only include plantation_area_ when present in features (LULC v4 13-class)
    has_plantation = any(
        any(
            (f.get("properties") or {}).get(f"plantation_area_{y}") is not None
            for y in years
        )
        for f in features
    )
    active_columns = (
        columns if has_plantation else [c for c in columns if c != "plantation_area_"]
    )

    for feature in features:
        properties = feature["properties"]

        row = {
            "UID": properties.get("uid", ""),
            "area_in_ha": properties.get("area_in_ha", ""),
        }
        for year in years:
            for column in active_columns:
                row[f"{column}in_ha_{year}"] = properties.get(f"{column}{year}")

        df_data.append(row)

    df = pd.DataFrame(df_data)
    df = df.sort_values(["UID"])
    numeric_cols = df.select_dtypes(include=["int64", "float64"]).columns
    df[numeric_cols] = df[numeric_cols].round(2)
    df.to_excel(writer, sheet_name=EXCEL_SHEET_BY_KEY["lulc_vector"], index=False)
    logger.info("Excel file created for lulc vector")


def create_excel_for_canal(data, writer):
    logger.debug("Inside create_excel_for Canal")
    try:
        df_data = []
        features = data.get("features") or []

        for feature in features:
            properties = feature.get("properties") or {}
            row = {
                "UID": properties.get("uid", ""),
                "project_name": properties.get("prjname", ""),
                "canal_code": properties.get("cancode", ""),
                "canal_name": properties.get("canname", ""),
            }

            df_data.append(row)

        columns = ["UID", "project_name", "canal_code", "canal_name"]
        if df_data:
            df = pd.DataFrame(df_data, columns=columns)
            df = df.sort_values(["UID"])
        else:
            df = pd.DataFrame(columns=columns)
        df.to_excel(writer, sheet_name=EXCEL_SHEET_BY_KEY["canal"], index=False)
        logger.info("Excel file created for canal")
    except Exception as e:
        logger.exception("Canal Layer not found")


def create_excel_for_river(data, writer):
    logger.debug("Inside create_excel_for River")
    try:
        df_data = []
        features = data.get("features") or []

        for feature in features:
            properties = feature.get("properties") or {}
            row = {
                "UID": properties.get("uid", ""),
                "river_name": properties.get("rivname", ""),
            }

            df_data.append(row)

        columns = ["UID", "river_name"]
        if df_data:
            df = pd.DataFrame(df_data, columns=columns)
            df = df.sort_values(["UID"])
        else:
            df = pd.DataFrame(columns=columns)
        df.to_excel(writer, sheet_name=EXCEL_SHEET_BY_KEY["river"], index=False)
        logger.info("Excel file created for river")
    except Exception as e:
        logger.exception("River Layer not found")


def create_excel_for_dem(data, writer):
    logger.debug("Inside create_excel_for DEM")

    df_data = []
    features = data["features"]

    for feature in features:
        properties = feature["properties"]

        row = {
            "UID": properties.get("uid", ""),
            "min_elevation_in_m": properties.get("min_elevation", ""),
            "max_elevation_in_m": properties.get("max_elevation", ""),
            "mean_elevation_in_m": properties.get("mean_elevation", ""),
        }

        df_data.append(row)

    df = pd.DataFrame(df_data)
    df = df.sort_values(["UID"])
    numeric_cols = df.select_dtypes(include=["int64", "float64"]).columns
    df[numeric_cols] = df[numeric_cols].round(2)
    df.to_excel(writer, sheet_name=EXCEL_SHEET_BY_KEY["dem"], index=False)
    logger.info("Excel file created for dem")


def create_excel_for_mws_intersect_swb(swb_geojson, writer):
    logger.debug("Inside create_excel_for_mws_intersect_swb")
    rows = []

    for swb_feature in swb_geojson.get("features") or []:
        swb_props = swb_feature.get("properties") or {}
        swb_geom = shape(swb_feature["geometry"])
        centroid = swb_geom.centroid
        lon, lat = centroid.x, centroid.y
        uid = swb_props.get("MWS_UID")
        if uid:
            parts = uid.split("_")
            num_uid_parts_is = [
                f"{parts[i]}_{parts[i + 1]}" for i in range(0, len(parts) - 1, 2)
            ]
            if len(parts) % 2 == 1:  # Check for an unpaired last part
                num_uid_parts_is.append(parts[-1])
        else:
            uid = swb_props.get("mws_uid_list")
            if not uid:
                continue
            num_uid_parts_is = uid.split("|")
        for num_uid_part in num_uid_parts_is:
            rows.append(
                {
                    "UID": num_uid_part,
                    "SWB_UID": swb_props.get("UID", swb_props.get("wb_id")),
                    "Waterbodies_name": swb_props.get("water_body_name"),
                    "Latitude": lat,
                    "Longitude": lon,
                }
            )

    columns = ["UID", "SWB_UID", "Waterbodies_name", "Latitude", "Longitude"]
    df = pd.DataFrame(rows, columns=columns)
    df.to_excel(writer, sheet_name=EXCEL_SHEET_BY_KEY["mws_intersect_swb"], index=False)
    logger.info("Excel sheet 'mws_intersect_swb' created successfully")


def create_excel_for_facilities(data, writer):
    try:
        features = data["features"]
        df_data = [feature["properties"] for feature in features]

        df = pd.DataFrame(df_data)
        if "village_id" in df.columns:
            df = df[
                df["village_id"].notna()
                & (df["village_id"].astype(str).str.strip() != "")
                & (df["village_id"] != 0)
            ]
        exclude_cols = [
            "l2_essential_education_selected_l3",
            "l2_essential_education_facility_uid",
            "l3_school_primary_facility_uid",
            "l3_school_primary_inside_scope",
            "l3_school_upper_primary_facility_uid",
            "l3_school_upper_primary_inside_scope",
            "l3_school_secondary_facility_uid",
            "l3_school_secondary_inside_scope",
            "l2_higher_education_selected_l3",
            "l2_higher_education_facility_uid",
            "l3_school_higher_secondary_facility_uid",
            "l3_school_higher_secondary_inside_scope",
            "l3_college_facility_uid",
            "l3_college_inside_scope",
            "l3_universities_facility_uid",
            "l3_universities_inside_scope",
            "l2_essential_health_selected_l3",
            "l2_essential_health_facility_uid",
            "l3_health_sub_cen_facility_uid",
            "l3_health_sub_cen_inside_scope",
            "l3_health_phc_facility_uid",
            "l3_health_phc_inside_scope",
            "l2_advanced_health_selected_l3",
            "l2_advanced_health_facility_uid",
            "l3_health_chc_facility_uid",
            "l3_health_chc_inside_scope",
            "l3_health_dis_h_facility_uid",
            "l3_health_dis_h_inside_scope",
            "l3_health_s_t_h_facility_uid",
            "l3_health_s_t_h_inside_scope",
            "l2_essential_services_selected_l3",
            "l2_essential_services_facility_uid",
            "l3_pds_facility_uid",
            "l3_pds_inside_scope",
            "l2_financial_inclusion_selected_l3",
            "l2_financial_inclusion_facility_uid",
            "l3_csc_facility_uid",
            "l3_csc_inside_scope",
            "l3_bank_mitra_facility_uid",
            "l3_bank_mitra_inside_scope",
            "l3_bank_branch_facility_uid",
            "l3_bank_branch_inside_scope",
            "l3_bank_atm_facility_uid",
            "l3_bank_atm_inside_scope",
            "l2_apmc_access_selected_l3",
            "l2_apmc_access_facility_uid",
            "l3_apmc_facility_uid",
            "l3_apmc_inside_scope",
            "l3_agri_industry_markets_trading_facility_uid",
            "l3_agri_industry_markets_trading_inside_scope",
            "l2_post_harvest_selected_l3",
            "l2_post_harvest_facility_uid",
            "l3_agri_industry_storage_warehousing_facility_uid",
            "l3_agri_industry_storage_warehousing_inside_scope",
            "l3_agri_industry_distribution_utilities_facility_uid",
            "l3_agri_industry_distribution_utilities_inside_scope",
            "l3_agri_industry_agri_processing_facility_uid",
            "l3_agri_industry_agri_processing_inside_scope",
            "l3_agri_industry_industrial_manufacturing_facility_uid",
            "l3_agri_industry_industrial_manufacturing_inside_scope",
            "l2_cooperative_selected_l3",
            "l2_cooperative_facility_uid",
            "l3_agri_industry_co_operatives_societies_facility_uid",
            "l3_agri_industry_co_operatives_societies_inside_scope",
            "l2_livestock_selected_l3",
            "l2_livestock_facility_uid",
            "l3_agri_industry_dairy_animal_husbandry_facility_uid",
            "l3_agri_industry_dairy_animal_husbandry_inside_scope",
            "l2_agri_support_infra_selected_l3",
            "l2_agri_support_infra_facility_uid",
            "l3_agri_industry_agri_support_infrastructure_facility_uid",
            "l3_agri_industry_agri_support_infrastructure_inside_scope",
            "facilities_layer_kind",
            "title",
        ]

        df = df.drop(columns=exclude_cols, errors="ignore")
        rename_cols = {
            "facilities_status": "data_availability_status",
            "l2_essential_education_distance_km": "essential_education_cat_distance_in_km",
            "l2_essential_education_selected_l3_label": "essential_education_facility_label",
            "l3_school_primary_distance_km": "school_primary_distance_in_km",
            "l3_school_upper_primary_distance_km": "school_upper_primary_distance_in_km",
            "l3_school_secondary_distance_km": "school_secondary_distance_in_km",
            "l2_higher_education_distance_km": "higher_education_cat_distance_in_km",
            "l2_higher_education_selected_l3_label": "higher_education_facility_label",
            "l3_school_higher_secondary_distance_km": "school_higher_secondary_distance_in_km",
            "l3_college_distance_km": "college_distance_in_km",
            "l3_universities_distance_km": "universities_distance_in_km",
            "l2_essential_health_distance_km": "essential_health_cat_distance_in_km",
            "l2_essential_health_selected_l3_label": "essential_health_facility_label",
            "l3_health_sub_cen_distance_km": "health_sub_cen_distance_in_km",
            "l3_health_phc_distance_km": "health_phc_distance_in_km",
            "l2_advanced_health_distance_km": "advanced_health_cat_distance_in_km",
            "l2_advanced_health_selected_l3_label": "advanced_health_facility_label",
            "l3_health_chc_distance_km": "health_chc_distance_in_km",
            "l3_health_dis_h_distance_km": "health_dis_h_distance_in_km",
            "l3_health_s_t_h_distance_km": "health_s_t_h_distance_in_km",
            "l2_essential_services_distance_km": "essential_services_cat_distance_in_km",
            "l2_essential_services_selected_l3_label": "essential_services_facility_label",
            "l3_pds_distance_km": "pds_distance_in_km",
            "l2_financial_inclusion_distance_km": "financial_inclusion_cat_distance_in_km",
            "l2_financial_inclusion_selected_l3_label": "financial_inclusion_facility_label",
            "l3_csc_distance_km": "csc_distance_in_km",
            "l3_bank_mitra_distance_km": "bank_mitra_distance_in_km",
            "l3_bank_branch_distance_km": "bank_branch_distance_in_km",
            "l3_bank_atm_distance_km": "bank_atm_distance_in_km",
            "l2_apmc_access_distance_km": "apmc_markets_cat_distance_in_km",
            "l2_apmc_access_selected_l3_label": "apmc_markets_facility_label",
            "l3_apmc_distance_km": "apmc_markets_distance_in_km",
            "l3_agri_industry_markets_trading_distance_km": "agri_industry_markets_trading_distance_in_km",
            "l2_post_harvest_distance_km": "post_harvest_cat_distance_in_km",
            "l2_post_harvest_selected_l3_label": "post_harvest_facility_label",
            "l3_agri_industry_storage_warehousing_distance_km": "agri_industry_storage_warehousing_distance_in_km",
            "l3_agri_industry_distribution_utilities_distance_km": "agri_industry_distribution_utilities_distance_in_km",
            "l3_agri_industry_agri_processing_distance_km": "agri_industry_agri_processing_distance_in_km",
            "l3_agri_industry_industrial_manufacturing_distance_km": "agri_industry_industrial_manufacturing_distance_in_km",
            "l2_cooperative_distance_km": "cooperative_cat_distance_in_km",
            "l2_cooperative_selected_l3_label": "cooperative_facility_label",
            "l3_agri_industry_co_operatives_societies_distance_km": "agri_industry_co_operatives_societies_distance_in_km",
            "l2_livestock_distance_km": "livestock_cat_distance_in_km",
            "l2_livestock_selected_l3_label": "livestock_facility_label",
            "l3_agri_industry_dairy_animal_husbandry_distance_km": "agri_industry_dairy_animal_husbandry_distance_in_km",
            "l2_agri_support_infra_distance_km": "agri_support_infra_cat_distance_in_km",
            "l2_agri_support_infra_selected_l3_label": "agri_support_infra_facility_label",
            "l3_agri_industry_agri_support_infrastructure_distance_km": "agri_industry_agri_support_infrastructure_distance_in_km",
        }
        df = df.rename(columns=rename_cols)
        numeric_cols = df.select_dtypes(include=["int64", "float64"]).columns
        df[numeric_cols] = df[numeric_cols].round(2)
        df.to_excel(
            writer, sheet_name=EXCEL_SHEET_BY_KEY["facilities_proximity"], index=False
        )

        logger.info("Excel file created for facilities_proximity")
    except Exception as e:
        logger.exception("facilities_proximity Layer not found")


def create_excel_for_mws(data, writer):
    df_data = []
    features = data["features"]

    for feature in features:
        properties = feature["properties"]
        row = {
            "UID": properties.get("uid", ""),
            "area_in_ha": properties.get("area_in_ha", ""),
            "watershed_code": properties.get("wsconc", ""),
            "basin_code": properties.get("bacode", ""),
            "sub_basin_code": properties.get("sbcode", ""),
        }

        df_data.append(row)

    df = pd.DataFrame(df_data)
    df = df.sort_values(["UID"])
    df.to_excel(writer, sheet_name=EXCEL_SHEET_BY_KEY["mws"], index=False)
    logger.info("Excel file created for mws")


def create_excel_for_mws_connectivity(data, writer):
    """
    direction_map = {
                      '0': 'No Direction',
                      '1': 'North-East',
                      '2': 'East',
                      '3': 'South-East',
                      '4': 'South',
                      '5': 'South-West',
                      '6': 'West',
                      '7': 'North-West',
                      '8': 'North'
                    }
    """
    df_data = []
    features = data["features"]

    for feature in features:
        properties = feature["properties"]
        row = {
            "UID": properties["uid"],
            "direction": properties["direction"],
            "downstream_mws": properties["downstream"],
            "upstream_mws": properties["upstream"],
        }

        df_data.append(row)
    df = pd.DataFrame(df_data)
    df.replace("", "unknown", inplace=True)
    df = df.sort_values(["UID"])
    df.to_excel(writer, sheet_name=EXCEL_SHEET_BY_KEY["mws_connectivity"], index=False)
    logger.info("Excel file created for mws_connectivity")


def create_excel_for_stream_order(data, writer):
    df_data = []
    features = data["features"]

    for feature in features:
        properties = feature["properties"]
        row = {
            "UID": properties["uid"],
            "order_1_area_percent": properties["1"],
            "order_2_area_percent": properties["2"],
            "order_3_area_percent": properties["3"],
            "order_4_area_percent": properties["4"],
            "order_5_area_percent": properties["5"],
            "order_6_area_percent": properties["6"],
            "order_7_area_percent": properties["7"],
            "order_8_area_percent": properties["8"],
            "order_9_area_percent": properties["9"],
            "order_10_area_percent": properties["10"],
            "order_11_area_percent": properties["11"],
        }

        df_data.append(row)
    df = pd.DataFrame(df_data)
    df.replace("", "unknown", inplace=True)
    df = df.sort_values(["UID"])
    df.to_excel(writer, sheet_name=EXCEL_SHEET_BY_KEY["stream_order"], index=False)
    logger.info("Excel file created for stream order")


def create_excel_for_mining(data, writer):
    try:
        df_data = []
        features = data.get("features") or []

        for feature in features:
            properties = feature.get("properties") or {}
            row = {
                "UID": properties.get("uid"),
                "division": properties.get("company_na"),
                "proposal": properties.get("proposal"),
                "sector_moefcc": properties.get("sector_moe"),
                "village": properties.get("village"),
            }

            df_data.append(row)
        columns = ["UID", "division", "proposal", "sector_moefcc", "village"]
        if df_data:
            df = pd.DataFrame(df_data)
            df.replace("", "unknown", inplace=True)
            df = df.sort_values(["UID"])
        else:
            df = pd.DataFrame(columns=columns)
        df.to_excel(writer, sheet_name=EXCEL_SHEET_BY_KEY["mining"], index=False)
        logger.info("Excel file created for mining")
    except Exception as e:
        logger.exception("Mining Layer not found")


def create_excel_for_green_credit(data, writer):
    try:
        df_data = []
        features = data.get("features") or []

        for feature in features:
            properties = feature.get("properties") or {}
            land_info = properties.get("land_info")
            if land_info is None:
                land_info = properties.get("land_area")
            row = {
                "UID": properties.get("uid"),
                "division": properties.get("division"),
                # "parcel_id": properties.get("parcel_id"),
                "land_info": land_info,
                "kml_url": properties.get("kml_url"),
            }

            df_data.append(row)
        columns = ["UID", "division", "land_info", "kml_url"]
        if df_data:
            df = pd.DataFrame(df_data, columns=columns)
            df = df.sort_values(["UID"])
        else:
            df = pd.DataFrame(columns=columns)
        df.to_excel(writer, sheet_name=EXCEL_SHEET_BY_KEY["green_credit"], index=False)
        logger.info("Excel file created for green_credit")
    except Exception as e:
        logger.exception("green credit Layer not found")


def create_excel_for_factory_csr(data, writer):
    try:
        df_data = []
        features = data.get("features") or []

        for feature in features:
            properties = feature.get("properties") or {}
            row = {
                "UID": properties.get("uid"),
                "Company_Name": properties.get("COMPANY NA"),
                "ADDRESS": properties.get("ADDRESS"),
                "LOCATION T": properties.get("LOCATION T"),
            }

            df_data.append(row)
        columns = ["UID", "Company_Name", "ADDRESS", "LOCATION T"]
        if df_data:
            df = pd.DataFrame(df_data, columns=columns)
            df = df.sort_values(["UID"])
        else:
            df = pd.DataFrame(columns=columns)
        df.to_excel(writer, sheet_name=EXCEL_SHEET_BY_KEY["factory_csr"], index=False)
        logger.info("Excel file created for factory_csr")
    except Exception as e:
        logger.exception("factory csr Layer not found")


def create_excel_for_agroecological(data, writer):
    try:
        df_data = []
        features = data.get("features") or []

        for feature in features:
            properties = feature.get("properties") or {}
            row = {
                "UID": properties.get("uid"),
                "organization_name": properties.get("organization_name"),
                "organization_type": properties.get("organization_type"),
                "created_at": properties.get("created_at"),
                "contact_person": properties.get("contact_person"),
                "email": properties.get("email"),
                "domains": properties.get("domains"),
            }

            df_data.append(row)
        columns = [
            "UID",
            "organization_name",
            "organization_type",
            "created_at",
            "contact_person",
            "email",
            "domains",
        ]
        if df_data:
            df = pd.DataFrame(df_data, columns=columns)
            df = df.sort_values(["UID"])
        else:
            df = pd.DataFrame(columns=columns)
        df.to_excel(
            writer, sheet_name=EXCEL_SHEET_BY_KEY["agroecological"], index=False
        )
        logger.info("Excel file created for agroecological")
    except Exception as e:
        logger.exception("agroecological Layer not found")


def create_excel_for_lcw(data, writer):
    try:
        df_data = []
        features = data.get("features") or []

        for feature in features:
            properties = feature.get("properties") or {}
            row = {
                "UID": properties.get("uid"),
                "title_of_conflict": properties.get("Title of Conflict"),
                "link_to_conflict": properties.get("Link to conflict"),
            }

            df_data.append(row)
        columns = ["UID", "title_of_conflict", "link_to_conflict"]
        if df_data:
            df = pd.DataFrame(df_data, columns=columns)
            df = df.sort_values(["UID"])
        else:
            df = pd.DataFrame(columns=columns)
        df.to_excel(writer, sheet_name=EXCEL_SHEET_BY_KEY["lcw_conflict"], index=False)
        logger.info("Excel file created for lcw_conflict")
    except Exception as e:
        logger.exception("lcw Layer not found")


def build_soge_df(data, year=None, layer_name=None):
    if year is None and layer_name:
        match = re.search(r"_(\d{4})$", layer_name)
        year = int(match.group(1)) if match else None
    suffix = f"_{year}" if year else ""

    df_data = []
    for feature in data["features"]:
        properties = feature["properties"]
        df_data.append(
            {
                "UID": properties["uid"],
                "area_in_ha": properties["area_in_ha"],
                "state": properties["soge_state"],
                "district": properties["soge_district"],
                "block": properties["soge_block"],
                "st_length": properties["st_length"],
                "st_area": properties["st_area"],
                f"soge_dev_percent{suffix}": properties["sgw_dev_pe"],
                f"class_name{suffix}": properties["class"],
                f"extraction_for_irrigation_in_ham{suffix}": properties["agwd_irr"],
                f"extraction_for_domestic_and_industrial_in_ham{suffix}": properties[
                    "agwd_dom_i"
                ],
                f"total_extraction_in_ham{suffix}": properties["agwd_tot"],
                f"groundwater_recharge_in_ham{suffix}": properties["ar_gwr_tot"],
                f"natural_discharge_in_ham{suffix}": properties["nat_discharge"],
                f"groundwater_availability_in_ham{suffix}": properties["na_gwa"],
            }
        )
    return year or 0, pd.DataFrame(df_data)


def create_excel_for_soge(soge_dfs, writer):
    """Merges the per-year SOGE dataframes on UID and writes the soge_vector sheet."""
    # LayerInfo rows come newest-first; order columns oldest to newest.
    soge_dfs = [df for _, df in sorted(soge_dfs, key=lambda item: item[0])]
    df = soge_dfs[0]
    for other in soge_dfs[1:]:
        df = df.merge(
            other.drop(
                columns=[
                    "area_in_ha",
                    "state",
                    "district",
                    "block",
                    "st_length",
                    "st_area",
                ]
            ),
            on="UID",
            how="outer",
        )
    df = df.sort_values(["UID"])

    ## for roundoff all numeric value upto 2 decimal
    numeric_cols = df.select_dtypes(include=["int64", "float64"]).columns
    df[numeric_cols] = df[numeric_cols].round(2)

    df.to_excel(writer, sheet_name=EXCEL_SHEET_BY_KEY["soge_vector"], index=False)
    logger.info(f"Excel file created for soge_vector")


def create_excel_for_aquifer(data, writer):
    df_data = []
    features = data["features"]

    for feature in features:
        properties = feature["properties"]
        if properties.get("aquifer_class", "") == "Hard-Rock":
            aquifer_class = "Hard Rock"
        else:
            aquifer_class = "Alluvium"
        row = {
            "UID": properties.get("uid", ""),
            "area_in_ha": properties.get("area_in_ha", ""),
            "aquifer_class": aquifer_class,
            "principle_aq_Alluvium_percent": properties.get(
                "principle_aq_Alluvium_percent", "0"
            ),
            "principle_aq_Banded Gneissic Complex_percent": properties.get(
                "principle_aq_Banded Gneissic Complex_percent", "0"
            ),
            "principle_aq_Basalt_percent": properties.get(
                "principle_aq_Basalt_percent", "0"
            ),
            "principle_aq_Charnockite_percent": properties.get(
                "principle_aq_Charnockite_percent", "0"
            ),
            "principle_aq_Gneiss_percent": properties.get(
                "principle_aq_Gneiss_percent", "0"
            ),
            "principle_aq_Granite_percent": properties.get(
                "principle_aq_Granite_percent", "0"
            ),
            "principle_aq_Intrusive_percent": properties.get(
                "principle_aq_Intrusive_percent", "0"
            ),
            "principle_aq_Khondalite_percent": properties.get(
                "principle_aq_Khondalite_percent", "0"
            ),
            "principle_aq_Laterite_percent": properties.get(
                "principle_aq_Laterite_percent", "0"
            ),
            "principle_aq_Limestone_percent": properties.get(
                "principle_aq_Limestone_percent", "0"
            ),
            "principle_aq_Quartzite_percent": properties.get(
                "principle_aq_Quartzite_percent", "0"
            ),
            "principle_aq_Sandstone_percent": properties.get(
                "principle_aq_Sandstone_percent", "0"
            ),
            "principle_aq_Schist_percent": properties.get(
                "principle_aq_Schist_percent", "0"
            ),
            "principle_aq_Shale_percent": properties.get(
                "principle_aq_Shale_percent", "0"
            ),
            "principle_aq_None_percent": properties.get(
                "principle_aq_None_percent", "0"
            ),
        }

        df_data.append(row)

    df = pd.DataFrame(df_data)
    # Round numeric values
    numeric_cols = df.select_dtypes(include=["number"]).columns
    df[numeric_cols] = df[numeric_cols].round(2)
    df = df.sort_values(["UID"])
    df.to_excel(writer, sheet_name=EXCEL_SHEET_BY_KEY["aquifer_vector"], index=False)
    logger.info("Excel file created for aquifer_vector")


def create_excel_for_restoration(data, xlsx_file, writer):
    df_data = []
    features = data["features"]

    for feature in features:
        properties = feature["properties"]
        row = {
            "UID": properties["uid"],
            "area_in_ha": properties["area_in_ha"],
            "wide_scale_restoration_area_in_ha": properties["Wide-scale Restoration"],
            "protection_area_in_ha": properties["Protection"],
            "mosaic_restoration_area_in_ha": properties["Mosaic Restoration"],
            "excluded_areas_in_ha": properties["Excluded Areas"],
        }

        df_data.append(row)
    df = pd.DataFrame(df_data)
    df = df.sort_values(["UID"])

    ## for roundoff all numeric value upto 2 decimal
    numeric_cols = df.select_dtypes(include=["int64", "float64"]).columns
    df[numeric_cols] = df[numeric_cols].round(2)

    df.to_excel(
        writer, sheet_name=EXCEL_SHEET_BY_KEY["restoration_vector"], index=False
    )
    logger.info(f"Excel file created for restoration_vector")


def create_excel_for_overall_tree_change(data, xlsx_file, writer):
    df_data = []
    features = data["features"]

    for feature in features:
        properties = feature["properties"]
        row = {
            "uid": properties["uid"],
            "area_in_ha": properties["area_in_ha"],
            "afforestation_area_in_ha": properties["Afforestation"],
            "deforestation_area_in_ha": properties["Deforestation"],
            "degradation_area_in_ha": properties["Degradation"],
            "improvement_area_in_ha": properties["Improvement"],
            "missing_data_in_ha": properties["Missing Data"],
            "no_change_area_in_ha": properties["No_Change"],
            "partially_degraded_area_in_ha": properties["Partially_Degraded"],
        }

        df_data.append(row)
    df = pd.DataFrame(df_data)
    try:
        wb = writer.book

        if "lulc_vector" in wb.sheetnames:
            ws = wb["lulc_vector"]

            headers = [cell.value for cell in ws[1]]
            header_idx = {h: i for i, h in enumerate(headers)}

            uid_idx = header_idx["UID"]

            years = range(2017, 2020)

            tree_forest_cols = [f"tree_forest_area_in_ha_{y}" for y in years]

            tree_forest_idxs = [
                header_idx[c] for c in tree_forest_cols if c in header_idx
            ]

            missing = [c for c in tree_forest_cols if c not in header_idx]
            if missing:
                logger.warning("Missing lulc columns: %s", missing)

            lulc_rows = []
            for row in ws.iter_rows(min_row=2, values_only=True):
                # Tree cover
                tree_forest_sum = sum((row[i] or 0) for i in tree_forest_idxs)
                area_under_tree_cover = tree_forest_sum / 3

                lulc_rows.append(
                    {
                        "uid": row[uid_idx],
                        "area_under_tree_cover": area_under_tree_cover,
                    }
                )

            lulc_df = pd.DataFrame(
                lulc_rows, columns=["uid", "area_under_tree_cover"]
            )

            if "uid" in df.columns:
                df = df.merge(lulc_df, on="uid", how="left")

    except Exception as e:
        logger.exception("Error while reading lulc_vector sheet")

    # Rename columns
    df.rename(
        columns={
            "uid": "UID",
            "area_under_tree_cover": "area_under_tree_cover_in_ha",
        },
        inplace=True,
    )
    df["degradation_in_percent"] = (
        df["degradation_area_in_ha"] / df["area_under_tree_cover_in_ha"]
    ) * 100

    df["improvement_in_percent"] = (
        df["improvement_area_in_ha"] / df["area_under_tree_cover_in_ha"]
    ) * 100

    df = df.sort_values(["UID"])

    ## for roundoff all numeric value upto 2 decimal
    numeric_cols = df.select_dtypes(include=["int64", "float64"]).columns
    df[numeric_cols] = df[numeric_cols].round(2)

    df.to_excel(
        writer, sheet_name=EXCEL_SHEET_BY_KEY["overall_tree_change"], index=False
    )
    logger.info(f"Excel file created for overall_tree_change")


def create_excel_for_ccd(data, xlsx_file, writer, start_year, end_year):
    df_data = []
    features = data["features"]
    for feature in features:
        properties = feature["properties"]

        row = {
            "UID": properties["uid"],
            "area_in_ha": properties["area_in_ha"],
        }

        for year in range(start_year, end_year + 1):
            row["high_density_area_in_ha_" + str(year)] = properties.get(
                "High_Density_" + str(year), None
            )
            row["low_density_area_in_ha_" + str(year)] = properties.get(
                "Low_Density_" + str(year), None
            )
            row["missing_data_area_in_ha_" + str(year)] = properties.get(
                "Missing_Data_" + str(year), None
            )

        df_data.append(row)

    df = pd.DataFrame(df_data)
    df = df.sort_values(["UID"])

    ## for roundoff all numeric value upto 2 decimal
    numeric_cols = df.select_dtypes(include=["int64", "float64"]).columns
    df[numeric_cols] = df[numeric_cols].round(2)

    df.to_excel(
        writer, sheet_name=EXCEL_SHEET_BY_KEY["canopy_cover_density"], index=False
    )
    logger.info(f"Excel file created for Canopy_Cover_Density")


def create_excel_for_ch(data, xlsx_file, writer, start_year, end_year):
    df_data = []
    features = data["features"]
    for feature in features:
        properties = feature["properties"]

        row = {
            "UID": properties["uid"],
            "area_in_ha": properties["area_in_ha"],
        }

        for year in range(start_year, end_year + 1):
            row["short_trees_area_in_ha_" + str(year)] = properties.get(
                "Short_Trees_" + str(year), None
            )
            row["medium_trees_area_in_ha_" + str(year)] = properties.get(
                "Medium_Height_Trees_" + str(year), None
            )
            row["tall_trees_area_in_ha_" + str(year)] = properties.get(
                "Tall_Trees_" + str(year), None
            )
            row["missing_data_area_in_ha_" + str(year)] = properties.get(
                "Missing_Data_" + str(year), None
            )

        df_data.append(row)

    df = pd.DataFrame(df_data)
    df = df.sort_values(["UID"])

    ## for roundoff all numeric value upto 2 decimal
    numeric_cols = df.select_dtypes(include=["int64", "float64"]).columns
    df[numeric_cols] = df[numeric_cols].round(2)

    df.to_excel(writer, sheet_name=EXCEL_SHEET_BY_KEY["canopy_height"], index=False)
    logger.info(f"Excel file created for Canopy_height")


def create_excel_for_drought_causality(data, xlsx_file, writer, start_year, end_year):
    df_data = []
    features = data["features"]
    for feature in features:
        properties = feature["properties"]

        row = {
            "UID": properties["uid"],
            "area_in_ha": properties["area_in_ha"],
        }

        for year in range(start_year, end_year + 1):
            # Local layers use the long names; layers made by the GEE task, se_mo_ and mild_.
            row["severe_moderate_drought_causality_" + str(year)] = _drought_property(
                properties,
                f"severe_moderate_drought_causality_{year}",
                f"se_mo_{year}",
                None,
            )
            row["mild_drought_causality_" + str(year)] = _drought_property(
                properties, f"mild_drought_causality_{year}", f"mild_{year}", None
            )

        df_data.append(row)

    df = pd.DataFrame(df_data)
    df = df.sort_values(["UID"])

    ## for roundoff all numeric value upto 2 decimal
    numeric_cols = df.select_dtypes(include=["int64", "float64"]).columns
    df[numeric_cols] = df[numeric_cols].round(2)

    df.to_excel(writer, sheet_name=EXCEL_SHEET_BY_KEY["drought_causality"], index=False)
    logger.info(f"Excel file created for drought_causality")


def create_excel_chan_detection_afforestation(data, xlsx_file, writer):
    df_data = []
    features = data["features"]

    for feature in features:
        properties = feature["properties"]
        uid = properties.get("uid", "Unknown")
        df_data.append(
            {
                "UID": uid,
                "area_in_ha": properties.get("area_in_ha", None),
                "barren_to_forest_area_in_ha": properties.get("ba_fo", None),
                "built_up_to_forest_area_in_ha": properties.get("bu_fo", None),
                "farm_to_forest_area_in_ha": properties.get("fa_fo", None),
                "forest_to_forest_area_in_ha": properties.get("fo_fo", None),
                "scrub_land_to_forest_area_in_ha": properties.get("sc_fo", None),
                "total_afforestation_area_in_ha": properties.get("total_aff", None),
            }
        )

    df = pd.DataFrame(df_data)
    df = df.sort_values(["UID"])

    ## for roundoff all numeric value upto 2 decimal
    numeric_cols = df.select_dtypes(include=["int64", "float64"]).columns
    df[numeric_cols] = df[numeric_cols].round(2)

    df.to_excel(
        writer,
        sheet_name=EXCEL_SHEET_BY_KEY["change_detection_tree_cover_increase"],
        index=False,
    )
    logger.info(f"Excel file created for change_detection_afforestation")


def create_excel_chan_detection_cropintensity(data, xlsx_file, writer):
    df_data = []
    features = data["features"]

    for feature in features:
        properties = feature["properties"]
        uid = properties.get("uid", "Unknown")
        df_data.append(
            {
                "UID": uid,
                "area_in_ha": properties.get("area_in_ha", None),
                "single_to_single_area_in_ha": properties.get("si_si", None),
                "single_to_double_area_in_ha": properties.get("si_do", None),
                "single_to_triple_area_in_ha": properties.get("si_tr", None),
                "double_to_single_area_in_ha": properties.get("do_si", None),
                "double_to_double_area_in_ha": properties.get("do_do", None),
                "double_to_triple_area_in_ha": properties.get("do_tr", None),
                "triple_to_single_area_in_ha": properties.get("tr_si", None),
                "triple_to_double_area_in_ha": properties.get("tr_do", None),
                "triple_to_triple_area_in_ha": properties.get("tr_tr", None),
                "total_change_crop_intensity_area_in_ha": properties.get(
                    "total_chan", properties.get("total_change", None)
                ),
            }
        )

    df = pd.DataFrame(df_data)
    df = df.sort_values(["UID"])

    ## for roundoff all numeric value upto 2 decimal
    numeric_cols = df.select_dtypes(include=["int64", "float64"]).columns
    df[numeric_cols] = df[numeric_cols].round(2)

    df.to_excel(
        writer,
        sheet_name=EXCEL_SHEET_BY_KEY["change_detection_cropintensity"],
        index=False,
    )
    logger.info(f"Excel file created for change_detection_cropintensity")


def create_excel_chan_detection_deforestation(data, xlsx_file, writer):
    df_data = []
    features = data["features"]

    for feature in features:
        properties = feature["properties"]
        uid = properties.get("uid", "Unknown")
        df_data.append(
            {
                "UID": uid,
                "area_in_ha": properties.get("area_in_ha", None),
                "forest_to_barren_area_in_ha": properties.get("fo_ba", None),
                "forest_to_built_up_area_in_ha": properties.get("fo_bu", None),
                "forest_to_farm_area_in_ha": properties.get("fo_fa", None),
                "forest_to_forest_area_in_ha": properties.get("fo_fo", None),
                "forest_to_scrub_land_area_in_ha": properties.get("fo_sc", None),
                "total_deforestation_area_in_ha": properties.get("total_def", None),
            }
        )

    df = pd.DataFrame(df_data)
    df = df.sort_values(["UID"])

    ## for roundoff all numeric value upto 2 decimal
    numeric_cols = df.select_dtypes(include=["int64", "float64"]).columns
    df[numeric_cols] = df[numeric_cols].round(2)

    df.to_excel(
        writer,
        sheet_name=EXCEL_SHEET_BY_KEY["change_detection_tree_cover_decrease"],
        index=False,
    )
    logger.info(f"Excel file created for change_detection_deforestation")


def create_excel_chan_detection_degradation(data, xlsx_file, writer):
    df_data = []
    features = data["features"]

    for feature in features:
        properties = feature["properties"]
        uid = properties.get("uid", "Unknown")
        df_data.append(
            {
                "UID": uid,
                "area_in_ha": properties.get("area_in_ha", None),
                "farm_to_barren_area_in_ha": properties.get("f_ba", None),
                "farm_to_built_up_area_in_ha": properties.get("f_bu", None),
                "farm_to_farm_area_in_ha": properties.get("f_f", None),
                "farm_to_scrub_land_area_in_ha": properties.get("f_sc", None),
                "total_degradation_area_in_ha": properties.get("total_deg", None),
            }
        )

    df = pd.DataFrame(df_data)
    df = df.sort_values(["UID"])

    ## for roundoff all numeric value upto 2 decimal
    numeric_cols = df.select_dtypes(include=["int64", "float64"]).columns
    df[numeric_cols] = df[numeric_cols].round(2)

    df.to_excel(
        writer,
        sheet_name=EXCEL_SHEET_BY_KEY["change_detection_degradation"],
        index=False,
    )
    logger.info(f"Excel file created for change_detection_degradation")


def create_excel_chan_detection_urbanization(data, xlsx_file, writer):
    df_data = []
    features = data["features"]

    for feature in features:
        properties = feature["properties"]
        uid = properties.get("uid", "Unknown")
        df_data.append(
            {
                "UID": uid,
                "area_in_ha": properties.get("area_in_ha", None),
                "barren_shrub_to_built_up_area_in_ha": properties.get("b_bu", None),
                "built_up_to_built_up_area_in_ha": properties.get("bu_bu", None),
                "tree_farm_to_built_up_area_in_ha": properties.get("tr_bu", None),
                "water_to_built_up_area_in_ha": properties.get("w_bu", None),
                "total_urbanization_area_in_ha": properties.get("total_urb", None),
            }
        )

    df = pd.DataFrame(df_data)
    df = df.sort_values(["UID"])

    ## for roundoff all numeric value upto 2 decimal
    numeric_cols = df.select_dtypes(include=["int64", "float64"]).columns
    df[numeric_cols] = df[numeric_cols].round(2)

    df.to_excel(
        writer,
        sheet_name=EXCEL_SHEET_BY_KEY["change_detection_urbanization"],
        index=False,
    )
    logger.info(f"Excel file created for change_detection_urbanization")


def create_excel_change_detection_ShrubChange(data, writer):
    df_data = []
    features = data["features"]

    for feature in features:
        properties = feature["properties"]
        uid = properties.get("uid", "Unknown")
        df_data.append(
            {
                "UID": uid,
                "area_in_ha": properties.get("area_in_ha", None),
                "shrub_to_shrub_area_in_ha": properties.get("sh_sh", None),
                "shrub_to_farm_area_in_ha": properties.get("sh_fa", None),
                "shrub_to_tree_area_in_ha": properties.get("sh_tr", None),
                "shrub_to_built_up_area_in_ha": properties.get("sh_bu", None),
                "shrub_to_water_area_in_ha": properties.get("sh_wa", None),
                "shrub_to_barren_area_in_ha": properties.get("sh_ba", None),
                "total_change_area_in_ha": properties.get("total_change", None),
            }
        )

    df = pd.DataFrame(df_data)
    df = df.sort_values(["UID"])

    ## for roundoff all numeric value upto 2 decimal
    numeric_cols = df.select_dtypes(include=["int64", "float64"]).columns
    df[numeric_cols] = df[numeric_cols].round(2)

    df.to_excel(
        writer,
        sheet_name=EXCEL_SHEET_BY_KEY["change_detection_shrubchange"],
        index=False,
    )
    logger.info(f"Excel file created for change_detection_shrubchange")


def create_excel_mws_inters_villages(
    mws_geojson, xlsx_file, writer, district, block, layer_source=None
):
    logger.debug("Inside create_excel_mws_inters_villages")
    admin_layer_name = district + "_" + block
    if layer_source is not None:
        village_geojson = layer_source.fetch("panchayat_boundaries", admin_layer_name)
        if village_geojson is None:
            logger.warning(
                "Skipping mws_intersect_villages: panchayat boundaries %s unavailable",
                admin_layer_name,
            )
            return
    else:
        admin_file_url = get_url("panchayat_boundaries", admin_layer_name)

        response = requests.get(admin_file_url)
        if response.status_code != 200:
            logger.error(f"Error fetching data: {response.status_code}")
            return

        village_geojson = response.json()

    def calculate_intersection_area_ha(village_geom, mws_geom, mws_area_ha):
        if village_geom.intersects(mws_geom):
            intersection = village_geom.intersection(mws_geom)
            if mws_geom.area == 0:
                return 0
            # ratio of intersection to full MWS geometry area (both in degrees²)
            ratio = intersection.area / mws_geom.area
            return ratio * mws_area_ha
        return 0

    mws_villages_dict = {}

    for mws_feature in mws_geojson["features"]:
        mws_uid = mws_feature["properties"]["uid"]
        mws_area = mws_feature["properties"]["area_in_ha"]
        mws_geom = shape(mws_feature["geometry"])
        village_ids = set()
        village_details = {}

        for village_feature in village_geojson["features"]:
            village_id = village_feature["properties"]["vill_ID"]
            if village_id == 0:
                continue

            village_geom = shape(village_feature["geometry"])
            area_intersected_ha = calculate_intersection_area_ha(
                village_geom, mws_geom, mws_area
            )
            if area_intersected_ha > 0:
                village_ids.add(village_id)
                percentage_of_area = (
                    (area_intersected_ha / mws_area) * 100 if mws_area > 0 else 0
                )
                village_details[village_id] = {
                    "area_intersect": round(area_intersected_ha, 2),
                    "percentage_of_area": round(percentage_of_area, 2),
                }

        if village_ids:
            mws_villages_dict[mws_uid] = {
                "area_in_ha": mws_area,
                "village_ids": list(village_ids),
                "village_details": village_details,
            }

    data = [
        {
            "MWS UID": mws_uid,
            "area_in_ha": values["area_in_ha"],
            "Village IDs": values["village_ids"],
            "Village Details": values["village_details"],
        }
        for mws_uid, values in mws_villages_dict.items()
    ]

    df = pd.DataFrame(data)
    numeric_cols = df.select_dtypes(include=["int64", "float64"]).columns
    df[numeric_cols] = df[numeric_cols].round(2)
    df.to_excel(
        writer, sheet_name=EXCEL_SHEET_BY_KEY["mws_intersect_villages"], index=False
    )
    logger.info("The data has been saved to mws_intersect_villages")


# def create_excel_village_inters_mwss(mws_geojson, xlsx_file, writer, district, block):
#     print("Inside create_excel_village_inters_mwss")
#     admin_layer_name = district + '_' + block
#     admin_file_url = get_url('panchayat_boundaries', admin_layer_name)

#     response = requests.get(admin_file_url)
#     if response.status_code != 200:
#         print(f"Error fetching data: {response.status_code}")
#         return
#     village_geojson = response.json()

#     def calculate_intersection_area(village_geom: BaseGeometry, mws_geom: BaseGeometry) :
#         try:
#             # Check for empty geometries
#             if village_geom.is_empty or mws_geom.is_empty:
#                 return 0.0

#             # Fix invalid geometries if needed
#             if not village_geom.is_valid:
#                 village_geom = village_geom.buffer(0)
#             if not mws_geom.is_valid:
#                 mws_geom = mws_geom.buffer(0)

#             # Calculate intersection
#             if village_geom.intersects(mws_geom):
#                 intersection = village_geom.intersection(mws_geom)
#                 return intersection.area if not intersection.is_empty else 0.0

#             return 0.0

#         except Exception as e:
#             print(f"Error calculating intersection area: {e}")
#             return 0.0


#     data = []

#     processed_villages = set()

#     for village_feature in village_geojson['features']:
#         village_id = village_feature['properties']['vill_ID']
#         village_name = village_feature['properties']['vill_name']

#         village_key = (village_id, village_name)

#         if village_key in processed_villages:
#             continue
#         processed_villages.add(village_key)

#         village_geom = shape(village_feature['geometry'])

#         mws_uids = []
#         intersection_areas = []

#         for mws_feature in mws_geojson['features']:
#             mws_geom = shape(mws_feature['geometry'])
#             area_intersected = calculate_intersection_area(village_geom, mws_geom)
#             if area_intersected > 0:
#                 mws_uids.append(mws_feature['properties']['uid'])
#                 intersection_areas.append(area_intersected)

#         data.append({
#             'Village ID': village_id,
#             'Village Name': village_name,
#             'MWS UIDs': mws_uids,
#         })

#     df = pd.DataFrame(data)

#      ## for roundoff all numeric value upto 2 decimal
#     numeric_cols = df.select_dtypes(include=['int64', 'float64']).columns
#     df[numeric_cols] = df[numeric_cols].round(2)

#     df.to_excel(writer, sheet_name='village_intersect_mwss', index=False)
#     print("Excel created for village_intersect_mwss")


def create_excel_for_terrain(data, output_file, writer):
    logger.debug("Inside create_excel_for_terrain function")
    df_data = []

    terrain_description = {
        0: "Broad Sloppy and Hilly",
        1: "Mostly Plains",
        2: "Mostly Hills and Valleys",
        3: "Broad Plains and Slopes",
    }

    features = data["features"]

    for feature in features:
        properties = feature["properties"]
        row = {
            "UID": properties["uid"],
            "area_in_ha": properties["area_in_ha"],
            "terrain_cluster_id": properties.get(
                "terrainClu", properties.get("terrainClusters")
            ),
            "terrain_description": terrain_description.get(
                properties.get("terrainClu", properties.get("terrainClusters"))
            ),
            "hill_slope_area_percent": properties.get(
                "hill_slope", properties.get("hill_slopes_area")
            ),
            "plain_area_percent": properties["plain_area"],
            "ridge_area_percent": properties["ridge_area"],
            "slopy_area_percent": properties["slopy_area"],
            "valley_area_percent": properties.get(
                "valley_are", properties.get("valley_area")
            ),
        }

        df_data.append(row)

    df = pd.DataFrame(df_data)
    df = df.sort_values(["UID"])

    ## for roundoff all numeric value upto 2 decimal
    numeric_cols = df.select_dtypes(include=["int64", "float64"]).columns
    df[numeric_cols] = df[numeric_cols].round(2)

    df.to_excel(writer, sheet_name=EXCEL_SHEET_BY_KEY["terrain"], index=False)
    logger.info(f"Excel file created for terrain vector")


def create_excel_for_terrain_lulc_slope(data, output_file, writer):
    df_data = []

    terrain_description = {
        0: "Broad Sloppy and Hilly",
        1: "Mostly Plains",
        2: "Mostly Hills and Valleys",
        3: "Broad Plains and Slopes",
    }

    features = data["features"]

    for feature in features:
        properties = feature["properties"]
        row = {
            "UID": properties["uid"],
            "area_in_ha": properties["area_in_ha"],
            "terrain_cluster_id": properties.get(
                "terrain_cl", properties.get("terrain_cluster")
            ),
            "terrain_description": terrain_description.get(
                properties.get("terrain_cl", properties.get("terrain_cluster"))
            ),
            "cluster_name": properties["clust_name"],
            "barren_area_percent": properties["barren"],
            "forests_area_percent": properties["forests"],
            "shrub_scrubs_area_percent": properties.get(
                "shrub_scru", properties.get("shrub_scrub")
            ),
            "single_kharif_area_percent": properties.get(
                "sing_khari", properties.get("sing_kharif")
            ),
            "single_non_kharif_area_percent": properties.get(
                "sing_non_k", properties.get("sing_non_kharif")
            ),
            "double_cropping_area_percent": properties["double"],
            "triple_cropping_area_percent": properties["triple"],
        }

        df_data.append(row)
    df = pd.DataFrame(df_data)
    df = df.sort_values(["UID"])

    ## for roundoff all numeric value upto 2 decimal
    numeric_cols = df.select_dtypes(include=["int64", "float64"]).columns
    df[numeric_cols] = df[numeric_cols].round(2)

    df.to_excel(
        writer, sheet_name=EXCEL_SHEET_BY_KEY["terrain_lulc_slope"], index=False
    )
    logger.info("Excel file created for terrain_lulc_slope")


def create_excel_for_terrain_lulc_plain(data, output_file, writer):
    df_data = []

    terrain_description = {
        0: "Broad Sloppy and Hilly",
        1: "Mostly Plains",
        2: "Mostly Hills and Valleys",
        3: "Broad Plains and Slopes",
    }

    features = data["features"]

    for feature in features:
        properties = feature["properties"]
        row = {
            "UID": properties["uid"],
            "area_in_ha": properties["area_in_ha"],
            "terrain_cluster_id": properties.get(
                "terrain_cl", properties.get("terrain_cluster")
            ),
            "terrain_description": terrain_description.get(
                properties.get("terrain_cl", properties.get("terrain_cluster"))
            ),
            "cluster_name": properties["clust_name"],
            "barren_area_percent": properties["barren"],
            "forests_area_percent": properties["forest"],
            "shrub_scrubs_area_percent": properties.get(
                "shrubs_scr", properties.get("shrubs_scrubs")
            ),
            "single_non_kharif_area_percent": properties.get(
                "sing_non_k", properties.get("sing_non_kharif_crop")
            ),
            "single_kharif_area_percent": properties["sing_crop"],
            "double_cropping_area_percent": properties.get(
                "double_cro", properties.get("double_crop")
            ),
            "triple_cropping_area_percent": properties.get(
                "triple_cro", properties.get("triple_crop")
            ),
        }

        df_data.append(row)

    df = pd.DataFrame(df_data)
    df = df.sort_values(["UID"])

    numeric_cols = df.select_dtypes(include=["int64", "float64"]).columns
    df[numeric_cols] = df[numeric_cols].round(2)

    df.to_excel(
        writer, sheet_name=EXCEL_SHEET_BY_KEY["terrain_lulc_plain"], index=False
    )
    logger.info("Excel file created for terrain_lulc_plain")


def _swb_ored_area(properties, years):
    """
    Union ("ored") extent of a waterbody in ha. Falls back, like
    computing.surface_water_bodies.area_utils.add_area_ored_to_gdf, to
    area_<yy-yy> * 100 / k_<yy-yy> (the year's area is its kharif extent)
    for features without area_ored.
    """
    try:
        area_ored = float(properties.get("area_ored") or 0)
    except (TypeError, ValueError):
        area_ored = 0
    if area_ored > 0:
        return area_ored
    for year in reversed(list(years)):
        short_year = f"{str(year)[-2:]}-{str(year + 1)[-2:]}"
        try:
            area = float(properties.get(f"area_{short_year}") or 0)
            kharif = float(properties.get(f"k_{short_year}") or 0)
        except (TypeError, ValueError):
            continue
        if area > 0 and kharif > 0:
            return area * 100 / kharif
    return 0


def create_excel_for_swb(data, output_file, writer, start_year, end_year):
    df_data = []
    features = data.get("features", [])

    for feature in features:
        properties = feature.get("properties", {})
        uid = properties.get("MWS_UID")
        if uid:
            parts = uid.split("_")
            num_uid_parts_is = [
                f"{parts[i]}_{parts[i + 1]}" for i in range(0, len(parts) - 1, 2)
            ]
            if len(parts) % 2 == 1:  # Check for an unpaired last part
                num_uid_parts_is.append(parts[-1])
        else:
            uid = properties.get("mws_uid_list")
            num_uid_parts_is = uid.split("|")

        def calculate_area(base_area, percentage):
            if not base_area or not percentage:
                return 0
            return base_area * (percentage / 100)

        # Generate years dynamically based on start_year and end_year
        years = range(start_year, end_year + 1)

        # k_/kr_/krz_ are percentages of the waterbody's union extent
        # (area_ored), not of that year's area (see swb1.py), so seasonal
        # hectares = area_ored * pct / 100.
        ored_area = _swb_ored_area(properties, years)

        for num_uid_part in num_uid_parts_is:
            row = {"UID": num_uid_part}

            for year in years:
                short_year = f"{str(year)[-2:]}-{str(year + 1)[-2:]}"

                # Construct keys dynamically using the shortened year format
                total_area_key = f"area_{short_year}"
                kharif_key = f"k_{short_year}"
                rabi_key = f"kr_{short_year}"
                zaid_key = f"krz_{short_year}"

                # Get values from properties
                total_area = properties.get(total_area_key, 0)
                kharif_percentage = properties.get(kharif_key, 0)
                rabi_percentage = properties.get(rabi_key, 0)
                zaid_percentage = properties.get(zaid_key, 0)

                # Calculate areas
                row[f"total_area_in_ha_{year}-{year + 1}"] = total_area / len(
                    num_uid_parts_is
                )
                row[f"kharif_area_in_ha_{year}-{year + 1}"] = calculate_area(
                    ored_area, kharif_percentage
                ) / len(num_uid_parts_is)
                row[f"rabi_area_in_ha_{year}-{year + 1}"] = calculate_area(
                    ored_area, rabi_percentage
                ) / len(num_uid_parts_is)
                row[f"zaid_area_in_ha_{year}-{year + 1}"] = calculate_area(
                    ored_area, zaid_percentage
                ) / len(num_uid_parts_is)

            # Add total SWB area
            row["total_swb_area_in_ha"] = properties.get("area_ored", 0) / len(
                num_uid_parts_is
            )
            df_data.append(row)

    df = pd.DataFrame(df_data)
    agg_dict = {col: "sum" for col in df.columns if col != "UID"}
    grouped_df = df.groupby("UID").agg(agg_dict).reset_index()

    df = grouped_df.sort_values(["UID"])

    numeric_cols = df.select_dtypes(include=["int64", "float64"]).columns
    df[numeric_cols] = df[numeric_cols].round(2)

    df.to_excel(
        writer, sheet_name=EXCEL_SHEET_BY_KEY["surfacewaterbodies_annual"], index=False
    )
    logger.info("Excel file created for surfaceWaterBodies_annual")


def create_excel_for_nrega_assets(
    nrega_data, mws_data, output_file, writer, start_year, end_year
):
    workCategoryMapping = {
        "SWC - Landscape level impact": "Soil and water conservation",
        "Agri Impact - HH, Community": "Land restoration",
        "Plantation": "Plantations",
        "Irrigation - Site level impact": "Irrigation on farms",
        "Irrigation Site level - Non RWH": "Other farm works",
        "Household Livelihood": "Off-farm livelihood assets",
        "Others - HH, Community": "Community assets",
    }

    mws = gpd.GeoDataFrame.from_features(mws_data["features"])
    nrega = gpd.GeoDataFrame.from_features(nrega_data["features"])

    # Set CRS if available in JSON
    if "crs" in mws_data:
        mws.set_crs(mws_data["crs"]["properties"]["name"], inplace=True)
    if "crs" in nrega_data:
        nrega.set_crs(nrega_data["crs"]["properties"]["name"], inplace=True)

    joined = gpd.sjoin(nrega, mws, how="inner", predicate="within")
    counts = {}

    df_data = []
    valid_years = range(start_year, end_year)

    date_formats = [
        "%d-%b-%y %H:%M:%S.%f",
        "%d-%b-%y %H:%M:%S",
        "%d-%m-%y %H:%M:%S.%f",
        "%d-%m-%y %H:%M:%S",
        "%d-%b-%Y %H:%M:%S.%f",
        "%d-%b-%Y %H:%M:%S",
        "%d-%m-%Y %H:%M:%S.%f",
        "%d-%m-%Y %H:%M:%S",
        "%Y-%m-%d %H:%M:%S.%f",
        "%Y-%m-%d %H:%M:%S",
        "%Y/%m/%d %H:%M:%S.%f",
        "%Y/%m/%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%SZ",
    ]

    for _, row in joined.iterrows():
        creation_t = row.get("creation_t", row.get("creation_time"))
        work_category = row.get("WorkCatego", row.get("WorkCategory"))
        mws_id = row["uid"]

        if isinstance(creation_t, pd.Timestamp):
            creation_t = creation_t.strftime("%d-%m-%Y %H:%M:%S")

        date_obj = None
        for date_format in date_formats:
            try:
                date_obj = datetime.strptime(creation_t, date_format)
                break
            except ValueError:
                continue

        if date_obj is None:
            continue

        year = date_obj.year
        if year < 100:
            year += 2000

        if year not in valid_years:
            continue

        category = workCategoryMapping.get(work_category, "Others - HH, Community")

        if mws_id not in counts:
            counts[mws_id] = {
                year: {cat: 0 for cat in workCategoryMapping.values()}
                for year in range(start_year, end_year)
            }

        if category not in counts[mws_id][year]:
            counts[mws_id][year][category] = 0
        counts[mws_id][year][category] += 1

    for mws_id, year_data in counts.items():
        row = {"mws_id": mws_id}
        for year, categories in year_data.items():
            for category in workCategoryMapping.values():
                count = categories.get(category, 0)
                row[f"{category}_count_{year}"] = count
        df_data.append(row)

    if not df_data:
        logger.warning("No data was collected for the DataFrame.")
    else:
        logger.info(f"Collected {len(df_data)} rows of data for the DataFrame.")

    if df_data:
        df = pd.DataFrame(df_data)
        df.to_excel(writer, sheet_name=EXCEL_SHEET_BY_KEY["nrega_annual"], index=False)
        logger.info("Excel file created for nrega_annual")
        return "successfully created"
    else:
        logger.warning("No data available to write to Excel.")


def create_excel_village_nrega_assets(
    result_df, output_file, writer, all_villages_df, start_year, end_year
):
    workCategoryMapping = {
        "SWC - Landscape level impact": "Soil and water conservation",
        "Agri Impact - HH,  Community": "Land restoration",
        "Plantation": "Plantations",
        "Irrigation - Site level impact": "Irrigation on farms",
        "Irrigation Site level - Non RWH": "Other farm works",
        "Household Livelihood": "Off-farm livelihood assets",
        "Others - HH, Community": "Community assets",
    }

    # start_year, end_year = 2017, 2022
    year_range = range(start_year, end_year + 1)

    # Initialize all-zero DataFrame for all villages
    rows = []
    for _, row in all_villages_df.iterrows():
        base_row = {"vill_id": row["vill_ID"], "vill_name": row["vill_name"]}
        for year in year_range:
            for cat in workCategoryMapping.values():
                base_row[f"{cat}_count_{year}"] = 0
        rows.append(base_row)

    final_df = pd.DataFrame(rows)

    # Fill counts from assets
    for _, row in result_df.iterrows():
        creation_t = row["creation_t"]
        try:
            date_obj = pd.to_datetime(creation_t, errors="coerce")
            if pd.isnull(date_obj):
                continue
        except:
            continue

        year = date_obj.year
        if year not in year_range:
            continue

        category = workCategoryMapping.get(
            row.get("WorkCatego", row.get("WorkCategory"))
        )
        if not category:
            continue

        mask = (final_df["vill_id"] == row["vill_ID"]) & (
            final_df["vill_name"] == row["vill_name"]
        )
        col_name = f"{category}_count_{year}"
        final_df.loc[mask, col_name] += 1

    # Sort columns for clean layout
    id_cols = ["vill_id", "vill_name"]
    category_cols = sorted(
        [col for col in final_df.columns if col not in id_cols],
        key=lambda x: (int(x.split("_")[-1]), x),
    )
    final_df = final_df[id_cols + category_cols]

    # Save to Excel
    final_df = final_df.drop_duplicates(subset=["vill_id", "vill_name"])
    final_df.to_excel(
        writer, sheet_name=EXCEL_SHEET_BY_KEY["nrega_assets_village"], index=False
    )
    logger.info("Excel file created successfully with all villages.")


def fetch_village_asset_count(
    state, district, block, writer, output_file, start_year, end_year, layer_source=None
):
    # 1. Read village data
    if layer_source is not None:
        village_gdf = layer_source.village_gdf()
    else:
        village_gdf = gpd.read_file(
            get_url("panchayat_boundaries", f"{district}_{block}")
        )
    village_gdf = village_gdf[["vill_ID", "vill_name", "geometry"]].copy()
    logger.info("Village data loaded")

    # 2. Get NREGA data with timeout to prevent hanging
    try:
        if layer_source is not None:
            nrega_json = layer_source.fetch("nrega_assets", f"{district}_{block}")
            if nrega_json is None:
                raise FileNotFoundError(f"nrega_assets {district}_{block} unavailable")
        else:
            nrega_url = get_url("nrega_assets", f"{district}_{block}")
            logger.info(f"Fetching: {nrega_url}")

            # Add timeout to prevent hanging
            response = requests.get(nrega_url, timeout=120)
            nrega_json = response.json()
        logger.info("NREGA data fetched successfully")

    except Exception as e:
        logger.warning(f"Failed to get NREGA data: {e}")
        # Return villages with "No Asset" if API fails
        result_df = village_gdf[["vill_ID", "vill_name"]].copy()
        result_df["Asset ID"] = "No Asset"
        result_df["creation_t"] = "No Asset"
        result_df["WorkCatego"] = "No Asset"
        create_excel_village_nrega_assets(
            result_df,
            output_file,
            writer,
            village_gdf[["vill_ID", "vill_name"]],
            start_year,
            end_year,
        )
        return result_df, village_gdf[["vill_ID", "vill_name"]]

    # 3. Process asset features
    points_data = []
    features = nrega_json.get("features", [])
    logger.info(f"Processing {len(features)} features")

    for feature in features:
        try:
            point = Point(feature["geometry"]["coordinates"])
            properties = feature["properties"]
            points_data.append(
                {
                    "geometry": point,
                    "Asset ID": properties.get("Asset ID", "MISSING"),
                    "creation_t": properties.get(
                        "creation_t", properties.get("creation_time")
                    ),
                    "WorkCatego": properties.get(
                        "WorkCatego", properties.get("WorkCategory")
                    ),
                }
            )
        except:
            continue

    # If no valid points, return no assets
    if not points_data:
        logger.warning("No valid asset points found")
        result_df = village_gdf[["vill_ID", "vill_name"]].copy()
        result_df["Asset ID"] = "No Asset"
        result_df["creation_t"] = "No Asset"
        result_df["WorkCatego"] = "No Asset"
        create_excel_village_nrega_assets(
            result_df,
            output_file,
            writer,
            village_gdf[["vill_ID", "vill_name"]],
            start_year,
            end_year,
        )
        return result_df, village_gdf[["vill_ID", "vill_name"]]

    logger.info("Asset points created")

    # 4. Create points GeoDataFrame and match CRS
    points_gdf = gpd.GeoDataFrame(points_data, geometry="geometry")
    if village_gdf.crs != points_gdf.crs:
        points_gdf.set_crs(village_gdf.crs, inplace=True)

    # 5. Find which village each asset belongs to
    joined_gdf = gpd.sjoin(points_gdf, village_gdf, how="inner", predicate="within")

    # 6. Get asset + village info
    result_df = joined_gdf[
        ["vill_ID", "vill_name", "Asset ID", "creation_t", "WorkCatego"]
    ].copy()

    # 7. Add villages that have no assets
    villages_with_assets = result_df["vill_ID"].unique()
    no_asset_villages = village_gdf[
        ~village_gdf["vill_ID"].isin(villages_with_assets)
    ].copy()
    no_asset_villages["Asset ID"] = "No Asset"
    no_asset_villages["creation_t"] = "No Asset"
    no_asset_villages["WorkCatego"] = "No Asset"

    result_df = pd.concat(
        [
            result_df,
            no_asset_villages[
                ["vill_ID", "vill_name", "Asset ID", "creation_t", "WorkCatego"]
            ],
        ],
        ignore_index=True,
    )

    logger.info("Processing complete")

    # 8. Create Excel file
    create_excel_village_nrega_assets(
        result_df,
        output_file,
        writer,
        village_gdf[["vill_ID", "vill_name"]],
        start_year,
        end_year,
    )

    return result_df, village_gdf[["vill_ID", "vill_name"]]


def analyze_results(village_asset_count, village_gdf):
    villages_with_counts = village_gdf.merge(
        village_asset_count, on="vill_ID", how="left"
    )
    villages_with_counts["asset_count"] = villages_with_counts["asset_count"].fillna(0)
    return villages_with_counts


def create_excel_crop_inten(data, output_file, writer, start_year, end_year):
    df_data = []

    features = data["features"]
    for feature in features:
        properties = feature.get("properties", {})
        uid = properties.get("uid", "Unknown")
        row = {"UID": uid, "area_in_ha": properties.get("area_in_ha", 0)}

        # Process each year in range using new key naming convention
        for year in range(start_year, end_year + 1):
            cropping_key = f"cropping_intensity_{year}"
            single_c_key = f"single_cropped_area_{year}"
            single_k_key = f"single_kharif_cropped_area_{year}"
            single_n_key = f"single_non_kharif_cropped_area_{year}"
            doubly_c_key = f"doubly_cropped_area_{year}"
            triply_c_key = f"triply_cropped_area_{year}"

            row[f"cropping_intensity_unit_less_{year}-{year + 1}"] = properties.get(
                cropping_key, 0
            )
            row[f"single_cropped_area_in_ha_{year}-{year + 1}"] = properties.get(
                single_c_key, 0
            )
            row[f"single_kharif_cropped_area_in_ha_{year}-{year + 1}"] = properties.get(
                single_k_key, 0
            )
            row[f"single_non_kharif_cropped_area_in_ha_{year}-{year + 1}"] = (
                properties.get(single_n_key, 0)
            )
            row[f"doubly_cropped_area_in_ha_{year}-{year + 1}"] = properties.get(
                doubly_c_key, 0
            )
            row[f"triply_cropped_area_in_ha_{year}-{year + 1}"] = properties.get(
                triply_c_key, 0
            )

        croppable_area_key = f"total_cropable_area_ever_hydroyear_2017_{end_year}"
        croppable_area = properties.get(croppable_area_key)
        if croppable_area is None:
            croppable_area = properties.get("sum", 0) / 10000
        row["sum_area_in_ha"] = croppable_area
        df_data.append(row)

    # Create and format DataFrame
    df = pd.DataFrame(df_data)
    df = df.sort_values(["UID"])

    # Round numeric columns
    numeric_cols = df.select_dtypes(include=["int64", "float64"]).columns
    df[numeric_cols] = df[numeric_cols].round(2)

    # Write to Excel
    df.to_excel(
        writer, sheet_name=EXCEL_SHEET_BY_KEY["croppingintensity_annual"], index=False
    )
    logger.info("Excel file created for cropping intensity.")


def _drought_property(properties, long_key, short_key, default):
    """A drought (or drought causality) layer property under its long name, else its short name."""
    if long_key in properties:
        return properties[long_key]
    return properties.get(short_key, default)


def create_excel_crop_drou(data, output_file, writer, start_year, end_year):
    df_data = []

    features = data["features"]
    for feature in features:
        properties = feature.get("properties", {})
        row = {"UID": properties.get("uid", "Unknown ID")}

        for year in range(start_year, end_year + 1):
            # Local layers use the long names of the GEE yearly asset; layers made by the GEE task
            # have the short names of its merge.
            def value(long_name, short_name, default="0"):
                return _drought_property(
                    properties, f"{long_name}_{year}", f"{short_name}_{year}", default
                )

            # Get drought levels (drought_labels) and count occurrences
            drlb_value = value("drought_labels", "drlb", "") or ""
            row[f"No_Drought_in_weeks_{year}"] = drlb_value.count("0")
            row[f"Mild_in_weeks_{year}"] = drlb_value.count("1")
            row[f"Moderate_in_weeks_{year}"] = drlb_value.count("2")
            row[f"Severe_in_weeks_{year}"] = drlb_value.count("3")

            # Add other properties
            row[f"drysp_unit_4_weeks_{year}"] = value("dryspell_length", "drysp")
            row[f"kharif_cropped_sqkm_{year}"] = value("kharif_cropped_sqkm", "kh_cr")
            row[f"monsoon_onset_{year}"] = value("monsoon_onset", "m_ons")
            row[f"kharif_cropped_area_percent_{year}"] = value(
                "percent_of_area_cropped_kharif", "pcr_k"
            )
            row[f"total_weeks_{year}"] = value("total_weeks", "t_wks")

        df_data.append(row)

    # Create DataFrame
    df = pd.DataFrame(df_data)
    df = df.sort_values(["UID"])

    ## for roundoff all numeric value upto 2 decimal
    numeric_cols = df.select_dtypes(include=["int64", "float64"]).columns
    df[numeric_cols] = df[numeric_cols].round(2)

    # Write to Excel
    df.to_excel(
        writer, sheet_name=EXCEL_SHEET_BY_KEY["croppingdrought_kharif"], index=False
    )
    logger.info("Excel file created for cropping drought.")


def parse_geojson_annual_mws(data):
    features = data["features"]

    all_data = defaultdict(lambda: defaultdict(dict))

    for feature in features:
        properties = feature["properties"]
        uid = properties.get("uid", "Unknown")

        for key, value in properties.items():
            if isinstance(key, str) and isinstance(value, str):
                if key.startswith("20") and len(key) == 9:
                    year = key
                    try:
                        # Attempt to parse the value as JSON
                        year_data = json.loads(value.replace("'", '"'))
                        all_data[uid][year] = year_data
                    except Exception as e:
                        logger.debug(f"Couldn't parse data for {uid}, {key}: {e}")

    return all_data


def create_excel_annual_mws(data, output_file, writer):
    df_data = []
    year_columns = ["Precipitation", "ET", "RunOff", "DeltaG", "G"]

    for uid, years in data.items():
        row = {"UID": uid}

        for year, metrics in years.items():
            start_year = year[:4]
            end_year = str(int(start_year) + 1)
            formatted_year = f"{start_year}-{end_year}"

            for col in year_columns:
                # if col == "WellDepth":
                # column_name = f"{col}_in_m_{formatted_year}"
                # row[column_name] = metrics.get(col, "N/A")
                # else:
                column_name = f"{col}_in_mm_{formatted_year}"
                row[column_name] = metrics.get(col, "N/A")

        df_data.append(row)

    df = pd.DataFrame(df_data)
    df = df.sort_values(["UID"])

    ## for roundoff all numeric value upto 2 decimal
    numeric_cols = df.select_dtypes(include=["int64", "float64"]).columns
    df[numeric_cols] = df[numeric_cols].round(2)

    df.to_excel(
        writer, sheet_name=EXCEL_SHEET_BY_KEY["hydrological_annual"], index=False
    )
    logger.info("Excel file created for hydrological_annual")


def parse_json_seas_mws(file_path):
    with open(file_path, "r") as file:
        data = json.load(file)
    return data


def get_season(month):
    if month in (3, 4, 5, 6):
        return "zaid"
    elif month in (7, 8, 9, 10):
        return "kharif"
    elif month in (11, 12, 1, 2):
        return "rabi"


def process_feature(feature):
    uid = feature["properties"]["uid"]
    results = {
        "UID": uid,
        "precipitation": {"kharif": {}, "rabi": {}, "zaid": {}},
        "et": {"kharif": {}, "rabi": {}, "zaid": {}},
        "runoff": {"kharif": {}, "rabi": {}, "zaid": {}},
        "delta g": {"kharif": {}, "rabi": {}, "zaid": {}},
        "g": {"kharif": {}, "rabi": {}, "zaid": {}},
    }

    variable_mapping = {
        "Precipitation": "precipitation",
        "ET": "et",
        "RunOff": "runoff",
        "DeltaG": "delta g",
        "G": "g",
    }

    for key, value in feature["properties"].items():
        if key.startswith("20"):
            try:
                date = datetime.strptime(key, "%Y-%m-%d")
                year = date.year
                month = date.month
                season = get_season(month)
                if season == "rabi":
                    current_year = year - 1 if month in (1, 2) else year
                elif season == "zaid":
                    current_year = year - 1 if month in (3, 4, 5, 6) else year
                else:
                    current_year = year
                data = json.loads(value)

                for json_var, result_var in variable_mapping.items():
                    if json_var in data:
                        if current_year not in results[result_var][season]:
                            results[result_var][season][current_year] = 0.0
                        results[result_var][season][current_year] += float(
                            data[json_var]
                        )

            except (ValueError, json.JSONDecodeError) as e:
                logger.debug(f"Error processing data for date {key}: {e}")
                continue
    return results


def create_excel_seas_mws(processed_data, output_file, writer, start_year, end_year):
    variables = ["precipitation", "et", "runoff", "delta g", "g"]
    seasons = ["kharif", "rabi", "zaid"]

    data = {"UID": []}
    for variable in variables:
        for year in range(start_year, end_year + 1):
            for season in seasons:
                end_to_year = year + 1
                column_name = f"{variable}_{season}_in_mm_{year}-{end_to_year}"
                data[column_name] = []

    for feature_data in processed_data:
        data["UID"].append(feature_data["UID"])
        for variable in variables:
            for year in range(start_year, end_year + 1):
                for season in seasons:
                    end_to_year = year + 1
                    column_name = f"{variable}_{season}_in_mm_{year}-{end_to_year}"
                    value = feature_data[variable].get(season, {}).get(year, 0.0)
                    data[column_name].append(value)

    df = pd.DataFrame(data)
    df = df.sort_values("UID")

    ## for roundoff all numeric value upto 2 decimal
    numeric_cols = df.select_dtypes(include=["int64", "float64"]).columns
    df[numeric_cols] = df[numeric_cols].round(2)

    df.to_excel(
        writer, sheet_name=EXCEL_SHEET_BY_KEY["hydrological_seasonal"], index=False
    )
    logger.info(f"Excel file created hydrological_seasonal")


def create_excel_for_village_boun(old_geojson, writer):
    results = []

    village_data = {}

    for feature in old_geojson["features"]:
        properties = feature["properties"]

        # Extract properties
        state_census_ID = properties.get("state_cen", None)
        dist_census_ID = properties.get("dist_cen", None)
        block_census_ID = properties.get("block_cen", None)
        village_id = properties.get("vill_ID", None)
        village_name = properties.get("vill_name", None)

        # Initialize village data using village_id as the key
        if village_id is not None:
            key = (village_id, village_name)
            if key not in village_data:
                village_data[key] = {
                    "village_name": village_name,
                    "TOT_P": 0,
                    "P_LIT": 0,
                    "P_SC": 0,
                    "P_ST": 0,
                    "state_census_ID": state_census_ID,
                    "dist_census_ID": dist_census_ID,
                    "block_census_ID": block_census_ID,
                    "geometry": feature["geometry"],
                }

        village_data[key]["TOT_P"] += properties.get("TOT_P", 0)
        village_data[key]["P_LIT"] += properties.get("P_LIT", 0)
        village_data[key]["P_SC"] += properties.get("P_SC", 0)
        village_data[key]["P_ST"] += properties.get("P_ST", 0)

    for (village_id, village_name), data in village_data.items():
        total_popu = data["TOT_P"]
        literacy_rate = data["P_LIT"] * 100 / total_popu if total_popu > 0 else 0.0
        total_SC_popu = data["P_SC"]
        total_ST_popu = data["P_ST"]
        sc_perce = (data["P_SC"] * 100 / total_popu) if total_popu > 0 else 0.0
        st_perce = (data["P_ST"] * 100 / total_popu) if total_popu > 0 else 0.0

        if (
            village_id == 0
            and total_popu <= 0
            and total_SC_popu <= 0
            and total_ST_popu <= 0
            and literacy_rate <= 0
            and sc_perce <= 0
            and st_perce <= 0
        ):
            continue
        results.append(
            {
                "state_census_ID": data["state_census_ID"],
                "dist_census_ID": data["dist_census_ID"],
                "block_census_ID": data["block_census_ID"],
                "village_id": village_id,
                "village_name": village_name,
                "total_population_count": total_popu,
                "total_SC_population_count": total_SC_popu,
                "total_ST_population_count": total_ST_popu,
                "literacy_rate_percent": literacy_rate,
                "SC_percent": sc_perce,
                "ST_percent": st_perce,
            }
        )

    results_df = pd.DataFrame(results)
    results_df.to_excel(
        writer, sheet_name=EXCEL_SHEET_BY_KEY["social_economic_indicator"], index=False
    )

    logger.info(f"Excel file created for social_economic_indicator")


VILLAGE_GP_MAPPING_CSV = os.path.join(
    BASE_DIR, "data/village_gp", "core_stack_gp_village_mapping.csv"
)


def _resolve_village_gp_mapping_csv():
    from computing.config_loader import DATA_DIR

    candidates = (
        DATA_DIR / "base_layers" / "village_gp" / "core_stack_gp_village_mapping.csv",
        DATA_DIR / "village_gp" / "core_stack_gp_village_mapping.csv",
        Path(VILLAGE_GP_MAPPING_CSV),
    )
    for candidate in candidates:
        if candidate.exists():
            return str(candidate)
    return VILLAGE_GP_MAPPING_CSV


@lru_cache(maxsize=1)
def _load_village_gp_source():
    """Read the Pan-India village-GP mapping once"""
    source_df = pd.read_csv(
        _resolve_village_gp_mapping_csv(),
        usecols=["village_id", "village_name", "gp_id", "gp_name"],
        dtype=str,
    )
    # Convert to numeric so IDs match the integer/float values from geojson
    source_df["village_id"] = pd.to_numeric(source_df["village_id"], errors="coerce")
    source_df["gp_id"] = pd.to_numeric(source_df["gp_id"], errors="coerce")
    return source_df


def create_excel_for_village_gp_mapping(geojson_data, writer):
    """
    Scenarios covered (our villages = villages in social_economic_indicator or panchayat boundary):
          1. Our village with a known GP in source      -> village + GP row
          2. Our village with no known GP in source     -> village row, GP empty
             (village absent from source OR present with an empty gp_id)
          3. Village NOT in our data but in one of our GPs (GP expansion)-> village + GP row
    """
    logger.debug("Inside excel generation of village_gp_mapping")
    try:
        source_df = _load_village_gp_source()
        village_props = pd.DataFrame(
            [
                {
                    "village_id": feature.get("properties", {}).get("vill_ID"),
                    "village_name": feature.get("properties", {}).get("vill_name"),
                }
                for feature in geojson_data["features"]
            ],
            columns=["village_id", "village_name"],
        )
        indicator_village_ids = village_props["village_id"]

        # Scenario 1: source records for our villages that have a GP.
        matched_villages = source_df[
            source_df["village_id"].isin(indicator_village_ids)
            & source_df["gp_id"].notna()
        ]
        matched_village_ids = set(matched_villages["village_id"])
        unmatched_village_ids = set(indicator_village_ids) - matched_village_ids
        known_gp_ids = set(matched_villages["gp_id"])

        # Scenario 1: villages from our data that have a known GP
        # LGD_village_id mirrors village_id (both come from source).
        scenario1_df = matched_villages[
            ["village_id", "village_name", "gp_id", "gp_name"]
        ].copy()
        scenario1_df["LGD_village_id"] = scenario1_df["village_id"]

        # Scenario 3: GP expansion – villages in identified GPs but NOT in our original data.
        # but LGD_village_id retains the real source village_id.
        expansion_villages = source_df[
            source_df["gp_id"].isin(known_gp_ids)
            & ~source_df["village_id"].isin(indicator_village_ids)
        ].copy()
        expansion_villages["LGD_village_id"] = expansion_villages["village_id"]
        expansion_villages["village_id"] = "Unknown"

        # Scenario 2: villages from our data that don't have a GP in the source.
        # LGD_village_id is "Unknown" as these villages are absent from the source.
        unmatched_df = village_props[
            village_props["village_id"].isin(unmatched_village_ids)
        ].assign(gp_id="Unknown", gp_name="Unknown", LGD_village_id="Unknown")

        output_cols = [
            "village_id",
            "village_name",
            "gp_id",
            "gp_name",
            "LGD_village_id",
        ]
        mapping_df = pd.concat(
            [
                scenario1_df[output_cols],
                expansion_villages[output_cols],
                unmatched_df[output_cols],
            ],
            ignore_index=True,
        )
        # Validation summary
        final_real_village_ids = set(
            mapping_df.loc[mapping_df["village_id"] != "Unknown", "village_id"].dropna()
        )
        missing_original_villages = set(indicator_village_ids) - final_real_village_ids
        expanded_villages_count = len(expansion_villages)

        # Write IDs as integers to match social_economic_indicator.
        # LGD_village_id is cast the same way: numeric where available, "Unknown" otherwise.
        mapping_df["village_id"] = pd.to_numeric(
            mapping_df["village_id"], errors="coerce"
        ).astype("Int64")
        mapping_df["LGD_village_id"] = (
            pd.to_numeric(mapping_df["LGD_village_id"], errors="coerce")
            .astype("Int64")
            .astype(str)
            .replace("<NA>", "Unknown")
        )
        mapping_df["gp_id"] = mapping_df["gp_id"].fillna("Unknown").astype(str)

        mapping_df = mapping_df.sort_values(
            by=["gp_id", "village_id"], na_position="last"
        ).reset_index(drop=True)

        mapping_df.to_excel(
            writer, sheet_name=EXCEL_SHEET_BY_KEY["village_gp"], index=False
        )

        logger.info(
            f"village_gp_mapping summary: original villages={len(indicator_village_ids)}, "
            f"found in source={len(matched_village_ids)}, "
            f"not found in source={len(unmatched_village_ids)}, "
            f"relevant GPs={len(known_gp_ids)}, "
            f"added through GP expansion={expanded_villages_count}, "
            f"final rows={len(mapping_df)}"
        )
        if missing_original_villages:
            logger.warning(
                "Villages missing from village_gp_mapping: "
                f"{sorted(missing_original_villages)}"
            )
        logger.info("Excel file created for village_gp_mapping")
    except Exception as e:
        logger.exception(
            f"Error occurred while generating excel for village_gp_mapping {e}"
        )


def download_layers_excel_file(state, district, block, compute="gee"):
    """
    Returns the stats excel, generating it first if it does not exist.
    compute="local" generates it from locally generated layers
    (see generate_local_stats_excel) instead of GeoServer.
    """
    base_path = str(resolve_stats_excel_base_dir(EXCEL_PATH))
    state_path = os.path.join(base_path, state.upper())
    district_path = os.path.join(state_path, district.upper())
    filename = f"{district}_{block}.xlsx"
    file_path = os.path.join(district_path, filename)

    output_dir = Path(file_path).parent
    output_dir.mkdir(parents=True, exist_ok=True)

    if not os.path.exists(file_path):
        try:
            if compute == "local":
                generated = generate_local_stats_excel(state, district, block)
            else:
                generated = get_vector_layer_geoserver(state, district, block)
            if not generated:
                return Response(
                    {
                        "status": "error",
                        "message": "Failed to generate vector layer from GeoServer.",
                    },
                    status=status.HTTP_500_INTERNAL_SERVER_ERROR,
                )
            if not os.path.exists(file_path):
                return Response(
                    {"status": "error", "message": "Failed to generate Excel file."},
                    status=status.HTTP_500_INTERNAL_SERVER_ERROR,
                )

        except Exception as e:
            return Response(
                {
                    "status": "error",
                    "message": f"Error during file generation: {str(e)}",
                },
                status=status.HTTP_500_INTERNAL_SERVER_ERROR,
            )
    else:
        logger.info(f"Excel file already exists at: {file_path}")

    # Single file reading logic - only written once!
    if os.path.exists(file_path):
        try:
            with open(file_path, "rb") as file:
                response = HttpResponse(
                    file.read(),
                    content_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                )
                response["Content-Disposition"] = f"attachment; filename={filename}"
                return response
        except Exception as e:
            return Response(
                {"status": "error", "message": f"Error reading file: {str(e)}"},
                status=status.HTTP_500_INTERNAL_SERVER_ERROR,
            )
    else:
        return Response(
            {"status": "error", "message": "Failed to locate Excel file."},
            status=status.HTTP_404_NOT_FOUND,
        )


def generate_local_stats_excel(
    state,
    district,
    block,
    *,
    is_active=None,
    geoserver_fallback=True,
    specific_sheets=None,
    xlsx_file=None,
    layers=None,
):
    """
    Builds the stats excel from locally generated layers (paths from
    computing/config.yaml). A layer missing locally is fetched from GeoServer
    when the tehsil is active (and geoserver_fallback is on); otherwise its
    sheets are written with blank columns. Output goes to the same
    data/stats_excel_files/<STATE>/<DISTRICT>/<district>_<block>.xlsx as the
    GeoServer flow. Returns per-layer results with an `origin` of
    local / geoserver / missing.
    """
    if is_active is None:
        is_active = local_layers.is_active_location(state, district, block)
    source = local_layers.LocalLayerSource(
        state,
        district,
        block,
        is_active=is_active,
        geoserver_fallback=geoserver_fallback,
    )
    return get_vector_layer_geoserver(
        local_layers.slug(state),
        local_layers.slug(district),
        local_layers.slug(block),
        specific_sheets=specific_sheets,
        layer_source=source,
        xlsx_file=xlsx_file,
        layers=layers,
    )


def generate_stats_excel_file(state, district, block, compute="gee"):
    """
    Deletes existing Excel layer file and forces regeneration.
    Then returns the newly generated file.

    compute="local" builds the layer sheets from locally generated layers
    (see generate_local_stats_excel) instead of GeoServer.
    """
    base_path = str(resolve_stats_excel_base_dir(EXCEL_PATH))
    state_path = os.path.join(base_path, state.upper())
    district_path = os.path.join(state_path, district.upper())
    filename = f"{district}_{block}.xlsx"
    file_path = os.path.join(district_path, filename)

    try:
        # Create directory if it doesn't exist
        output_dir = Path(file_path).parent
        output_dir.mkdir(parents=True, exist_ok=True)

        # ALWAYS delete existing file if it exists
        if os.path.exists(file_path):
            os.remove(file_path)

        from .mws_indicators import generate_mws_data_for_kyl_filters
        from .village_indicators import get_generate_filter_data_village
        from public_api.views import get_tehsil_json

        if compute == "local":
            generate_local_stats_excel(state, district, block)
        else:
            get_vector_layer_geoserver(state, district, block)
        get_tehsil_json(state, district, block, 1)
        generate_mws_data_for_kyl_filters(state, district, block, "json", 1)
        get_generate_filter_data_village(state, district, block, 1)

        if not os.path.exists(file_path):
            return Response(
                {
                    "status": "error",
                    "message": "Excel file generation completed but file not found.",
                },
                status=status.HTTP_500_INTERNAL_SERVER_ERROR,
            )

        # Return the newly generated file
        with open(file_path, "rb") as file:
            response = HttpResponse(
                file.read(),
                content_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            )
            response["Content-Disposition"] = f"attachment; filename={filename}"
            return response

    except Exception as e:
        return Response(
            {"status": "error", "message": f"Failed to generate stats excel: {str(e)}"},
            status=status.HTTP_500_INTERNAL_SERVER_ERROR,
        )


def add_sheets_to_excel(state, district, block, sheets):
    try:
        sheets_to_add = [sheet.strip() for sheet in sheets.split(",") if sheet.strip()]
        results = []

        for sheet in sheets_to_add:
            r = get_vector_layer_geoserver(state, district, block, sheet)
            results.append(r)

        from .mws_indicators import generate_mws_data_for_kyl_filters
        from .village_indicators import get_generate_filter_data_village

        from public_api.views import get_tehsil_json

        get_tehsil_json(state, district, block, 1)
        generate_mws_data_for_kyl_filters(state, district, block, "json", 1)
        get_generate_filter_data_village(state, district, block, 1)

        successful = [r for r in results if r["status"] == "success"]
        failed = [r for r in results if r["status"] == "failed"]

        response_data = {
            "status": "success" if successful else "failed",
            "message": f"Stats data added info. {len(successful)} successful, {len(failed)} failed.",
        }

        return response_data

    except Exception as e:
        return {
            "status": "error",
            "message": str(e),
        }
