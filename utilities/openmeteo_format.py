"""
Open-Meteo-style API payloads: aligned time arrays + units, shared across apps.
"""
import ast
import json
import math
import re

from stats_generator.kyl_legends import indicator_legends_for_keys
from utilities.renderers import round_floats

YEAR_SUFFIX_RE = re.compile(
    r"^(?P<metric>.+)_(?P<period>\d{2}-\d{2}|\d{4}[-_]\d{4}|\d{4}-\d{2}|\d{4})$"
)

# Cumulative hydroyear total (one value per range, not a per-year time series).
HYDROYEAR_CUMULATIVE_RE = re.compile(
    r"^(?P<metric>.+_ever_hydroyear)_(?P<start>\d{4})_(?P<end>\d{4})$"
)

UNIT_KEYWORDS = [
    ("precipitation", "mm"),
    ("rainfall", "mm"),
    ("runoff", "mm"),
    ("evapotranspiration", "mm"),
    ("et", "mm"),
    ("percentage", "%"),
    ("percent", "%"),
    ("area", "ha"),
    ("count", "number"),
    ("total", "number"),
    ("ratio", "ratio"),
    ("intensity", "ratio"),
    ("ndvi", "index"),
    ("ndmi", "index"),
    ("drought", "index"),
]

# Strip from annual / tehsil metric keys; unit moves to *_units maps.
# Longer suffixes must come first so they are not truncated by a shorter match.
METRIC_UNIT_SUFFIXES = (
    ("_in_km_per_km2", "km/km2"),
    ("_in_percent", "%"),
    ("_in_weeks", "weeks"),
    ("_in_mm", "mm"),
    ("_in_ha", "ha"),
    ("_in_km", "km"),
    ("_in_m", "m"),
    ("_sqkm", "sqkm"),
    ("_count", "count"),
    ("_percent", "%"),
)

# Keys that still embed a unit token after suffix stripping.
METRIC_KEY_RENAMES = {
    "drysp_unit_4_weeks": "dry_spell",
    "cropping_intensity_unit_less": "cropping_intensity",
}

METADATA_FIELD_UNITS = {
    "uid": "id",
    "mws_id": "id",
    "mws_uid": "id",
    "unique_id": "id",
    "waterbody_id": "id",
    "vill_id": "id",
    "village_id": "id",
    "vill_name": "name",
    "village_name": "name",
    "waterbody_name": "name",
    "water_body_name": "name",
    "area": "ha",
    "area_ored": "ha",
    "sum": "ha",
    "sum_area": "ha",
    "total_swb_area": "ha",
    "zoi": "m",
    "zoi_wb": "m",
    "zoi_radius": "m",
    "zoi_area": "ha",
    "latitude": "degrees",
    "longitude": "degrees",
    "latitude_dec": "degrees",
    "longitude_dec": "degrees",
    "max_depth_water_body_fully_filled": "m",
}

HYDROYEAR_CUMULATIVE_FIELD_UNITS = {
    "total_cropable_area_ever_hydroyear": "ha",
}

ANNUAL_METRIC_UNIT_OVERRIDES = {
    "g": "mm",
    "deltag": "mm",
    "delta_g": "mm",
    "welldepth": "m",
    "no_drought": "weeks",
    "mild": "weeks",
    "moderate": "weeks",
    "severe": "weeks",
    "dry_spell": "weeks",
    "drysp_unit_4_weeks": "weeks",
    "total_weeks": "weeks",
    "monsoon_onset": "iso8601",
    "kharif_cropped": "sqkm",
    "kharif_cropped_area": "% of 2017-2024 normal kharif area",
    "cropping_intensity": "ratio",
    "severe_moderate_drought_causality": "category",
    "mild_drought_causality": "category",
    "total_cropable_area_ever_hydroyear": "ha",
}


def _keyword_matches(keyword, metric):
    """Match keyword as an underscore-/dot-delimited token, not a raw substring.

    Prevents short tokens like ``et`` from matching inside ``market``, ``budget``,
    ``veterinary``, ``internet``, ``details``, ``penetration``, etc. (Antyodaya).
    """
    return re.search(rf"(^|[_.]){re.escape(keyword)}([_.]|$)", metric) is not None


def _infer_unit(metric_name):
    metric = str(metric_name).strip().lower()
    if metric in ANNUAL_METRIC_UNIT_OVERRIDES:
        return ANNUAL_METRIC_UNIT_OVERRIDES[metric]
    # Antyodaya / village indicator conventions.
    if metric.endswith(("_feat_cluster", "_feat_value", "_cat_cluster", "_cat_value")):
        return "value"
    if metric.startswith("is_") or metric.startswith("availability_of_"):
        return "value"
    if metric == "g" or metric.startswith("g_"):
        return "mm"
    if "delta_g" in metric or "deltag" in metric:
        return "mm"
    if metric.endswith("_weeks") or metric == "total_weeks":
        return "weeks"
    if "onset" in metric:
        return "iso8601"
    if "sqkm" in metric:
        return "sqkm"
    for keyword, unit in UNIT_KEYWORDS:
        if _keyword_matches(keyword, metric):
            return unit
    return "value"


def _split_metric_unit_suffix(metric):
    """Return (metric_without_unit_suffix, unit). Always lowercase."""
    m = str(metric).strip().lower()
    unit = None
    for suffix, suffix_unit in METRIC_UNIT_SUFFIXES:
        if m.endswith(suffix):
            m = m[: -len(suffix)]
            unit = suffix_unit
            break
    m = METRIC_KEY_RENAMES.get(m, m)
    if m in ANNUAL_METRIC_UNIT_OVERRIDES:
        return m, ANNUAL_METRIC_UNIT_OVERRIDES[m]
    if unit is not None:
        return m, unit
    return m, _infer_unit(m)


def _metadata_key_without_unit(key):
    """Strip unit suffixes from metadata keys without lowercasing identifiers like UID.

    Returns ``(key, unit, renamed)``. ``renamed`` is True when the key changed so
    the caller can keep the suffix-derived unit instead of re-inferring from the
    shortened name (e.g. ``drainage_density_weighted_in_km_per_km2`` → km/km2).
    """
    original = str(key)
    lower = original.strip().lower()
    stripped, unit = _split_metric_unit_suffix(lower)
    if stripped != lower:
        return stripped, unit, True
    renamed = METRIC_KEY_RENAMES.get(lower)
    if renamed:
        return renamed, unit, True
    return original, unit, False


# Exact column names from KYL JSON (lowercase); anything else falls back to _infer_unit().
KYL_INDICATOR_UNIT_OVERRIDES = {
    "mws_id": "id",
    "terraincluster_id": "id",
    "avg_precipitation": "mm",
    "kharif_annual_rainfall_ratio": "ratio",
    "trend_annual_rainfall": "code",
    "monsoon_onset_day_range": "days",
    "cropping_intensity_trend": "code",
    "cropping_intensity_trend_value": "ratio/year",
    "cropping_intensity_avg": "ratio",
    # Average annual share of land cropped in any year of the period (sum_area_in_ha).
    "avg_single_cropped": "% of cropped area",
    "avg_double_cropped": "% of cropped area",
    "avg_triple_cropped": "% of cropped area",
    # Average annual seasonal surface-water area as % of seasonal cropped area.
    # Denominators: Kharif = single-kharif + double + triple; Rabi =
    # single-non-kharif + double + triple; Zaid = triple-cropped area only.
    "avg_water_surface_to_cropped_area_kharif": "%",
    "avg_water_surface_to_cropped_area_rabi": "%",
    "avg_water_surface_to_cropped_area_zaid": "%",
    # Average annual share of that year's observed surface-water area
    # (total_area_in_ha_<year>, not total waterbody capacity).
    "avg_kharif_surface_water_mws": "% of that year's water area",
    "avg_rabi_surface_water_mws": "% of that year's water area",
    "avg_zaid_surface_water_mws": "% of that year's water area",
    "trend_swb": "code",
    "trend_water_surface_area_value": "ha/year",
    "trend_g": "code",
    "drought_category": "category",
    "avg_number_dry_spell": "count",
    "avg_runoff": "mm",
    "total_nrega_assets": "count",
    "mws_intersect_villages": "list",
    "degradation_land_area": "ha",
    "increase_in_tree_cover": "ha",
    "decrease_in_tree_cover": "ha",
    # Total area (ha) where cropping intensity changed between the first and
    # last 3-year composites: counts BOTH decreases (do->si, tr->si, tr->do)
    # and increases (si->do, si->tr, do->tr).
    "cropping_intensity_change_area": "ha",
    "urbanization_area": "ha",
    "lulc_slope_category": "category",
    "lulc_plain_category": "category",
    "area_wide_scale_restoration": "ha",
    "area_protection": "ha",
    "aquifer_class": "class",
    "soge_class": "class",
    "lcw_conflict": "flag",
    "mining": "flag",
    "green_credit": "flag",
    "factory_csr": "flag",
    # Terrain, hydrology & water infrastructure (IMP-15)
    "relief": "m",
    "mean_elevation": "m",
    "relative_mean_elevation": "m",
    "drainage_density": "km/km²",
    "canal_available": "boolean",
    "river_available": "boolean",
    "mws_intersect_swb": "list",
    # Canopy, forest & shrubland (IMP-15)
    "forest_to_farm": "ha",
    "degradation_in_forests": "ha",
    "trees_in_forest_loss": "ha",
    "trees_in_forest_fringe_loss": "ha",
    "trees_in_grassland_loss": "ha",
    "reduction_in_shrubland_cover": "ha",
    "reduction_canopy_density_height": "%",
    "increase_canopy_density_height": "%",
    "shrub_trend": "code",
    # Soil health & soil type (IMP-15)
    "nitrogen_levels": "kg/ha",
    "phosphoros_levels": "kg/ha",
    "potassium_levels": "kg/ha",
    "organic_carbon": "%",
    "organic_carbon_tree_cover": "%",
    "soil_ph": "pH",
    "soil_drainage": "code",
    "soil_texture": "code",
    # Proximity & socioeconomic indicators (IMP-15)
    "distance_to_bank": "km",
    "dist_to_coops": "km",
    "shg_penetration": "score",
    "max_livestock_score": "score",
}


# Legacy KYL indicator keys renamed to clearer canonical names on output,
# so already-cached KYL JSON files on disk serve the corrected name immediately.
KYL_INDICATOR_KEY_RENAMES = {
    "degradation_cropping_intensity": "cropping_intensity_change_area",
    "avg_wsr_ratio_kharif": "avg_water_surface_to_cropped_area_kharif",
    "avg_wsr_ratio_rabi": "avg_water_surface_to_cropped_area_rabi",
    "avg_wsr_ratio_zaid": "avg_water_surface_to_cropped_area_zaid",
}


def indicator_unit_for_key(key):
    """Unit label for a flat indicator column name (KYL & similar tabular APIs)."""
    k = str(key).strip().lower()
    k = KYL_INDICATOR_KEY_RENAMES.get(k, k)
    if k in KYL_INDICATOR_UNIT_OVERRIDES:
        return KYL_INDICATOR_UNIT_OVERRIDES[k]
    name, unit = _split_metric_unit_suffix(k)
    if name in KYL_INDICATOR_UNIT_OVERRIDES:
        return KYL_INDICATOR_UNIT_OVERRIDES[name]
    return unit


def _canonicalize_indicator_row(row):
    """Rename legacy/unit-embedded KYL keys and attach canonical units."""
    if not isinstance(row, dict):
        return {}, {}
    out = {}
    units = {}
    for key, value in row.items():
        raw_lower = str(key).strip().lower()
        lower = KYL_INDICATOR_KEY_RENAMES.get(raw_lower, raw_lower)
        if lower in KYL_INDICATOR_UNIT_OVERRIDES:
            new_key, unit = lower, KYL_INDICATOR_UNIT_OVERRIDES[lower]
        else:
            new_key, unit = _split_metric_unit_suffix(lower)
            if new_key in KYL_INDICATOR_UNIT_OVERRIDES:
                unit = KYL_INDICATOR_UNIT_OVERRIDES[new_key]
        if raw_lower in KYL_INDICATOR_KEY_RENAMES and new_key in out:
            continue
        out[new_key] = value
        units[new_key] = unit
    return out, units


def flat_kyl_indicator_payload(rows):
    """
    Tabular KYL indicators (not time series): one or more flat rows +
    parallel unit map + code legends for coded/classed indicators.

    ``rows`` is a list of dicts (typically one row per ``mws_id``).
    """
    if not isinstance(rows, list):
        rows = []
    if len(rows) == 0:
        return {"indicators": [], "indicator_units": {}, "indicator_legends": {}}

    normalized_rows = []
    indicator_units = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        canonical_row, units = _canonicalize_indicator_row(row)
        normalized_rows.append(canonical_row)
        indicator_units.update(units)

    if len(normalized_rows) == 0:
        return {"indicators": [], "indicator_units": {}, "indicator_legends": {}}
    indicator_legends = indicator_legends_for_keys(indicator_units.keys())
    if len(normalized_rows) == 1:
        return round_floats(
            {
                "indicators": normalized_rows[0],
                "indicator_units": indicator_units,
                "indicator_legends": indicator_legends,
            },
            precision=2,
        )
    return round_floats(
        {
            "indicators": normalized_rows,
            "indicator_units": indicator_units,
            "indicator_legends": indicator_legends,
        },
        precision=2,
    )


# get_generated_layer_urls: list of GeoServer layers (no time-series axes).
GENERATED_LAYER_FIELD_UNITS = {
    "layer_name": "name",
    "dataset_name": "name",
    "layer_type": "vector|raster|point|custom",
    "layer_url": "geoserver_wfs_or_wcs_url_or_signed_download_url",
    "layer_version": "version_label",
    "style_url": "style_url_or_empty",
    "gee_asset_path": "earth_engine_asset_id_or_null",
    "source": "geoserver|local",
    "delivery": "wfs|wcs|download",
    "format": "file_format_or_null",
    "expires_at": "iso8601_or_null_if_never",
}


def _public_layer_entry(layer):
    if not isinstance(layer, dict):
        return layer
    asset = str(layer.get("gee_asset_path") or "")
    return {**layer, "gee_asset_path": asset if asset.startswith("projects/") else None}


def flat_generated_layers_payload(layers):
    """Flat catalog of generated layers with field semantics (not annual/hourly bundles)."""
    if not isinstance(layers, list):
        layers = []
    layers = [_public_layer_entry(layer) for layer in layers]
    return round_floats(
        {
            "layers": layers,
            "layer_field_units": dict(GENERATED_LAYER_FIELD_UNITS),
        },
        precision=2,
    )


# get_active_locations: hierarchical state → district → block/tehsil (not time series).
ACTIVE_LOCATION_FIELD_HINTS = {
    "label": "display_name",
    "value": "ordinal_code_in_ui_list",
    "state_id": "state_identifier",
    "district_id": "district_identifier",
    "block_id": "block_tehsil_identifier",
    "district": "districts_under_state",
    "blocks": "blocks_tehsils_under_district",
}


def flat_active_locations_payload(locations):
    """Nested admin tree with explicit field semantics (no annual/hourly placeholders)."""
    if isinstance(locations, dict):
        locations = [locations]
    elif not isinstance(locations, list):
        locations = []
    return round_floats(
        {
            "locations": locations,
            "location_field_hints": dict(ACTIVE_LOCATION_FIELD_HINTS),
        },
        precision=2,
    )


TEHSIL_LIST_FIELD_HINTS = {
    "tehsil_id": "soi_tehsil_identifier",
    "tehsil": "exact_tehsil_name_for_dataset_routes",
    "district_id": "soi_district_identifier",
    "district": "exact_district_name_for_dataset_routes",
    "app_enabled": "enabled_in_core_stack_app_kyl_ui",
    "mws_count": "number_of_micro_watersheds_in_tehsil_overlap_included",
    "layer_count": "number_of_servable_geospatial_layers",
    "datasets": "boolean_availability_flag_per_dataset_key",
}


DATASET_COVERAGE_FIELD_HINTS = {
    "dataset": "canonical_dataset_key",
    "total_tehsils": "total_soi_tehsils_in_scope",
    "available_tehsils": "tehsils_with_dataset_available",
    "missing_tehsils": "tehsils_without_dataset",
    "coverage_pct": "percentage_of_tehsils_with_dataset",
    "available": "boolean_dataset_availability_for_tehsil",
    "mws_count": "number_of_micro_watersheds_in_tehsil_overlap_included",
}


STATE_SUMMARY_FIELD_HINTS = {
    "tehsil_id": "soi_tehsil_identifier",
    "tehsil": "exact_soi_tehsil_name",
    "district_id": "soi_district_identifier",
    "district": "exact_soi_district_name",
    "mws_count": "number_of_overlapping_micro_watersheds_aggregated",
    "total_mws_area_ha": "sum_of_overlapping_mws_areas_in_tehsil_ha",
    "time": "shared_annual_time_axis_when_identical_across_tehsils",
    "units": "unit_for_each_aggregated_field",
    "aggregation_methods": "aggregation_rule_applied_per_field",
}


BASIN_LIST_FIELD_HINTS = {
    "basin_code": "india_wris_river_basin_code",
    "basin_name": "canonical_india_wris_river_basin_name",
    "sub_basin_code": "india_wris_sub_basin_code",
    "sub_basin_name": "canonical_india_wris_sub_basin_name",
    "sub_basin_count": "number_of_sub_basins_in_basin",
    "tehsil_count": "number_of_overlapping_tehsils_in_scope",
    "unique_mws_count": "deduplicated_micro_watershed_count_in_scope",
    "total_area_ha": "deduplicated_mws_area_sum_in_hectares",
    "states": "states_spanned_by_basin_or_sub_basin",
}


BASIN_TEHSIL_LIST_FIELD_HINTS = {
    "basin_code": "india_wris_river_basin_code",
    "basin_name": "canonical_india_wris_river_basin_name",
    "sub_basin_code": "india_wris_sub_basin_code_when_filtered",
    "sub_basin_name": "canonical_india_wris_sub_basin_name_when_filtered",
    "match_info": "how_query_was_resolved_exact_code_alias_or_fuzzy",
    "tehsil_id": "soi_tehsil_identifier",
    "tehsil": "exact_tehsil_name_for_dataset_routes",
    "district_id": "soi_district_identifier",
    "district": "exact_district_name_for_dataset_routes",
    "state_id": "soi_state_identifier",
    "state": "exact_state_name_for_dataset_routes",
    "mws_count_in_basin": "micro_watersheds_of_tehsil_lying_in_requested_basin_or_sub_basin",
    "total_tehsil_mws_count": "total_micro_watersheds_in_tehsil",
    "mws_share_pct": "percentage_of_tehsil_micro_watersheds_in_requested_basin_or_sub_basin",
    "area_in_basin_ha": "sum_of_in_basin_mws_areas_for_tehsil_ha",
    "unique_mws_count": "deduplicated_micro_watershed_count_across_filtered_scope",
    "total_area_ha": "deduplicated_mws_area_sum_across_filtered_scope_ha",
}


VILLAGE_BY_LATLON_FIELD_HINTS = {
    "State": "state_name",
    "District": "district_name",
    "Tehsil": "tehsil_or_block_name",
    "village_id": "village_identifier_for_geometry_and_dataset_routes",
    "village_name": "village_name",
    "location_codes": "olc_plus_code_and_digipin_location_bundle",
}


BATCH_ADMIN_LATLON_FIELD_HINTS = {
    "id": "caller_supplied_point_identifier_or_0_based_index",
    "status": "ok_or_error_for_this_point",
    "admin_details": "soi_state_district_tehsil_names_for_dataset_routes",
    "location_codes": "olc_plus_code_and_digipin_location_bundle",
    "tehsils_touched": "distinct_tehsils_resolved_for_this_batch",
}


BATCH_MWS_LATLON_FIELD_HINTS = {
    "id": "caller_supplied_point_identifier_or_0_based_index",
    "status": "ok_or_error_for_this_point",
    "admin_details": "soi_state_district_tehsil_names_for_dataset_routes",
    "mws_id": "micro_watershed_uid_containing_point",
    "watershed_code": "india_wris_watershed_code_when_available",
    "basin": "india_wris_river_basin_and_sub_basin_for_point",
    "location_codes": "olc_plus_code_and_digipin_location_bundle",
    "tehsils_touched": "distinct_tehsils_resolved_for_this_batch",
}


BATCH_VILLAGE_LATLON_FIELD_HINTS = {
    "id": "caller_supplied_point_identifier_or_0_based_index",
    "status": "ok_or_error_for_this_point",
    "admin_details": "soi_state_district_tehsil_names_for_dataset_routes",
    "village_id": "village_identifier_containing_point",
    "village_name": "village_name_containing_point",
    "location_codes": "olc_plus_code_and_digipin_location_bundle",
    "tehsils_touched": "distinct_tehsils_loaded_for_this_batch",
}


BATCH_WATERBODY_LATLON_FIELD_HINTS = {
    "id": "caller_supplied_point_identifier_or_0_based_index",
    "status": "ok_or_error_for_this_point",
    "location": "soi_state_district_tehsil_names_for_dataset_routes",
    "waterbodies": "nearest_surface_waterbodies_sorted_by_geodesic_distance",
    "location_codes": "olc_plus_code_and_digipin_location_bundle",
    "tehsils_touched": "distinct_tehsils_loaded_for_this_batch",
}


ADMIN_DETAIL_FIELD_HINTS = {
    "State": "state_name",
    "District": "district_name",
    "Tehsil": "tehsil_or_block_name",
    "location_codes": "olc_plus_code_and_digipin_location_bundle",
}


def flat_admin_detail_payload(data):
    """Flat admin details for lat/lon lookup (no metadata/annual wrappers)."""
    if isinstance(data, dict) and isinstance(data.get("metadata"), dict):
        data = data.get("metadata")
    if not isinstance(data, dict):
        data = {}
    admin_details = {
        "State": data.get("State"),
        "District": data.get("District"),
        "Tehsil": data.get("Tehsil"),
    }
    return round_floats(
        {
            "admin_details": admin_details,
            "admin_field_hints": dict(ADMIN_DETAIL_FIELD_HINTS),
        },
        precision=2,
    )


MWS_BY_LATLON_FIELD_HINTS = {
    "uid": "mws_identifier",
    "State": "state_name",
    "District": "district_name",
    "Tehsil": "tehsil_or_block_name",
    "location_codes": "olc_plus_code_and_digipin_location_bundle",
}


def flat_mws_by_latlon_payload(data):
    """Flat MWS id + admin details for lat/lon lookup (no annual/hourly blocks)."""
    if isinstance(data, dict) and isinstance(data.get("metadata"), dict):
        merged = dict(data.get("metadata"))
        if "uid" in data and "uid" not in merged:
            merged["uid"] = data.get("uid")
        data = merged
    if not isinstance(data, dict):
        data = {}
    mws_details = {
        "uid": data.get("uid") or data.get("mws_id"),
        "State": data.get("State"),
        "District": data.get("District"),
        "Tehsil": data.get("Tehsil"),
    }
    return round_floats(
        {
            "mws_details": mws_details,
            "mws_field_hints": dict(MWS_BY_LATLON_FIELD_HINTS),
        },
        precision=2,
    )


MWS_REPORT_FIELD_HINTS = {
    "Mws_report_url": "mws_pdf_or_html_report_url",
}


def flat_mws_report_url_payload(data):
    """Flat MWS report URL payload (no metadata/annual wrappers)."""
    if isinstance(data, dict) and isinstance(data.get("metadata"), dict):
        data = data.get("metadata")
    if not isinstance(data, dict):
        data = {}
    report = {"Mws_report_url": data.get("Mws_report_url")}
    return round_floats(
        {
            "report": report,
            "report_field_hints": dict(MWS_REPORT_FIELD_HINTS),
        },
        precision=2,
    )


MWS_GEOMETRY_FIELD_HINTS = {
    "uid": "mws_identifier",
    "state": "normalized_state_name",
    "district": "normalized_district_name",
    "tehsil": "normalized_tehsil_name",
    "geometry": "geojson_geometry_object",
    "location_codes": "olc_plus_code_and_digipin_location_bundle",
}


def flat_mws_geometry_payload(data):
    """Flat MWS geometry payload for a single uid."""
    if isinstance(data, dict) and isinstance(data.get("metadata"), dict):
        merged = dict(data.get("metadata"))
        if "geometry" in data and "geometry" not in merged:
            merged["geometry"] = data.get("geometry")
        data = merged
    if not isinstance(data, dict):
        data = {}
    geometry_data = {
        "uid": data.get("uid"),
        "state": data.get("state"),
        "district": data.get("district"),
        "tehsil": data.get("tehsil"),
        "geometry": data.get("geometry"),
    }
    return round_floats(
        {
            "mws_geometry": geometry_data,
            "mws_geometry_field_hints": dict(MWS_GEOMETRY_FIELD_HINTS),
        },
        precision=2,
    )


VILLAGE_GEOMETRY_FIELD_HINTS = {
    "village_id": "vill_ID_from_layer",
    "village_name": "vill_name_from_layer",
    "state": "normalized_state_name",
    "district": "normalized_district_name",
    "tehsil": "normalized_tehsil_name",
    "geometry": "geojson_geometry_object",
}


def flat_village_geometries_payload(rows):
    """Flat village geometry payload for one or more villages."""
    if not isinstance(rows, list):
        rows = []
    return round_floats(
        {
            "villages": rows,
            "village_field_hints": dict(VILLAGE_GEOMETRY_FIELD_HINTS),
        },
        precision=2,
    )


_SENSITIVE_ECHO_KEYS = {
    "api_key",
    "apikey",
    "x-api-key",
    "x_api_key",
    "key",
    "token",
    "access_token",
    "secret",
    "password",
    "authorization",
    "sig",
    "signature",
    "regenerate",
}


def echo_query_params(request):
    """Return a sanitized dict of query parameters from ``request`` for response echo."""
    if request is None:
        return {}
    params = getattr(request, "query_params", None)
    if params is None:
        params = getattr(request, "GET", None)
    if params is None:
        return {}

    echo = {}
    keys = params.keys() if hasattr(params, "keys") else []
    for key in keys:
        k_str = str(key).strip()
        if not k_str or k_str.lower() in _SENSITIVE_ECHO_KEYS:
            continue
        if hasattr(params, "getlist"):
            values = [str(v).strip() for v in params.getlist(key) if str(v).strip()]
        else:
            raw = params.get(key)
            values = [str(raw).strip()] if raw is not None and str(raw).strip() else []
        if not values:
            continue
        echo[k_str] = values[0] if len(values) == 1 else values
    return echo


def error_envelope(message, details=None, request_params=None):
    payload = {"status": "error", "error_message": message, "error": message}
    if request_params is not None:
        payload["request"] = request_params
    if details is not None:
        payload["details"] = details
    return round_floats(payload, precision=2)


def success_envelope(data_block, request_params=None):
    envelope = {"status": "success", "error_message": None}
    if request_params is not None:
        envelope["request"] = request_params
    envelope["data"] = data_block
    return round_floats(envelope, precision=2)


def _period_sort_key(period_label):
    token = str(period_label).split("-")[0]
    if len(token) == 2:
        return int(f"20{token}")
    return int(token)


def _normalize_period_label(period):
    """Return agricultural-year start (e.g. 2017-2018 → 2017, 17-18 → 2017)."""
    if len(period) == 5 and period[2] == "-":
        return str(2000 + int(period[:2]))
    if len(period) == 7 and period[4] == "-":
        return period[:4]
    if len(period) == 9 and period[4] in "-_":
        return period[:4]
    if len(period) == 4:
        return period
    return period


def _metadata_unit_for_key(key):
    k = _normalize_key_name(key)
    if k in METADATA_FIELD_UNITS:
        return METADATA_FIELD_UNITS[k]
    return _infer_unit(k)


def _metadata_units_map(metadata):
    if not isinstance(metadata, dict):
        return {}
    return {k: _metadata_unit_for_key(k) for k in sorted(metadata.keys())}


def _merge_sheet_units(sheet_units, extra_units):
    for key, unit in extra_units.items():
        sheet_units.setdefault(key, unit)


def _has_timeseries_keys(payload):
    if not isinstance(payload, dict):
        return False
    return any(YEAR_SUFFIX_RE.match(str(key)) for key in payload.keys())


def _decode_fortnight_series(value):
    """Decode a {date: value} timeseries from dict/JSON-string payloads."""
    decoded = _safe_json_dict(value) if not isinstance(value, dict) else value
    if not isinstance(decoded, dict):
        return None

    out = {}
    for key, val in decoded.items():
        if not re.match(r"^\d{4}-\d{2}-\d{2}$", str(key)):
            return None
        out[str(key)] = val
    return out


def _is_normalized_map_shape(data):
    if not isinstance(data, dict):
        return False
    keys = set(data.keys())
    return keys <= {"keys", "values"} or keys <= {"time", "values"}


def _coerce_metadata_entry(key, value):
    """Normalize metadata values: parse dict strings ('...' / \"...\") to keys/values."""
    field = _normalize_key_name(key)
    unit = _infer_unit(field)

    if isinstance(value, str):
        parsed = _safe_json_dict(value)
        if isinstance(parsed, dict):
            if _has_timeseries_keys(parsed):
                return annual_structure_from_dict(parsed)
            coerced, _ = _normalize_map_value(parsed, field, unit)
            return coerced
        return value

    if isinstance(value, dict):
        if _is_normalized_map_shape(value):
            return value
        if _has_timeseries_keys(value):
            return annual_structure_from_dict(value)
        if _looks_like_iso_date_map(value) or any(
            not YEAR_SUFFIX_RE.match(str(k)) for k in value.keys()
        ):
            coerced, _ = _normalize_map_value(value, field, unit)
            return coerced
        return {k: _coerce_metadata_entry(k, v) for k, v in value.items()}

    if isinstance(value, list):
        return [_coerce_metadata_entry(key, v) for v in value]

    return value


def _sanitize_dict_strings(obj, field_name=""):
    """Final pass: no dict payloads left as raw quoted strings in API output."""
    if isinstance(obj, str):
        coerced, map_units = _normalize_map_value(
            obj, field_name, _infer_unit(field_name)
        )
        if map_units:
            return coerced
        return obj
    if isinstance(obj, dict):
        return {
            k: _sanitize_dict_strings(v, _normalize_key_name(k))
            for k, v in obj.items()
        }
    if isinstance(obj, list):
        return [_sanitize_dict_strings(v, field_name) for v in obj]
    return obj


def _finalize_openmeteo_block(block):
    return round_floats(_sanitize_dict_strings(block), precision=2)


def _hydroyear_cumulative_field(key):
    match = HYDROYEAR_CUMULATIVE_RE.match(str(key))
    if not match:
        return None
    return _normalize_key_name(match.group("metric"))


def _rename_waterbody_zoi_radius(props):
    """Normalize raw ZOI radius keys (``zoi`` / ``zoi_wb``) to ``zoi_radius`` (meters)."""
    out = {}
    for k, v in props.items():
        lk = str(k).strip().lower()
        if lk in ("zoi", "zoi_wb"):
            if "zoi_radius" not in out or out["zoi_radius"] in (None, ""):
                out["zoi_radius"] = v
            continue
        out[k] = v
    return out


def waterbody_structure_from_dict(item):
    """Flatten waterbody + zoi_properties into one Open-Meteo annual block.

    Preserves waterbody properties over overlapping ZOI keys (deduplicating
    case-variants of ``UID``) and normalizes the ZOI buffer radius key
    (``zoi`` / ``zoi_wb``) to ``zoi_radius`` (unit ``m``).
    """
    if not isinstance(item, dict):
        return annual_structure_from_dict(item)

    wb_props = {k: v for k, v in item.items() if k != "zoi_properties"}
    zoi = item.get("zoi_properties")

    flat = {}
    seen_lower = {}

    def _put(key, val, *, overwrite=True):
        lk = str(key).strip().lower()
        existing_key = seen_lower.get(lk)
        if existing_key is not None:
            if not overwrite and flat.get(existing_key) not in (None, ""):
                return
            if existing_key != key:
                flat.pop(existing_key, None)
        seen_lower[lk] = key
        flat[key] = val

    # Apply ZOI properties first so waterbody properties win on shared keys (e.g. UID/MWS_UID),
    # while ZOI-only fields (zoi_radius, zoi_area, cropping intensity, etc.) are preserved.
    if isinstance(zoi, dict):
        for k, v in _rename_waterbody_zoi_radius(zoi).items():
            _put(k, v, overwrite=True)
    elif zoi is not None:
        _put("zoi_properties", zoi, overwrite=True)

    for k, v in _rename_waterbody_zoi_radius(wb_props).items():
        _put(k, v, overwrite=True)

    # Canonicalize uid casing to UID when present
    if "uid" in seen_lower and seen_lower["uid"] != "UID":
        uid_val = flat.pop(seen_lower["uid"])
        flat["UID"] = uid_val

    return annual_structure_from_dict(flat)


def annual_structure_from_dict(item):
    """Fold metric_2017, metric_17-18, etc. into annual.time + aligned arrays."""
    if not isinstance(item, dict):
        return _finalize_openmeteo_block(
            {
                "metadata": item,
                "metadata_units": {},
                "annual": {"time": []},
                "annual_units": {"time": "agricultural_year"},
            }
        )

    grouped = {}
    metric_units = {}
    metadata = {}
    metadata_units_extra = {}

    for key, value in item.items():
        hydro_metric = _hydroyear_cumulative_field(key)
        if hydro_metric:
            metadata[hydro_metric] = value
            metadata_units_extra[hydro_metric] = HYDROYEAR_CUMULATIVE_FIELD_UNITS.get(
                hydro_metric, "ha"
            )
            continue

        match = YEAR_SUFFIX_RE.match(key)
        if not match:
            meta_key, suffix_unit, renamed = _metadata_key_without_unit(key)
            metadata[meta_key] = _coerce_metadata_entry(meta_key, value)
            if renamed:
                metadata_units_extra[meta_key] = METADATA_FIELD_UNITS.get(
                    meta_key, suffix_unit
                )
            continue

        metric_raw = _normalize_key_name(match.group("metric"))
        metric, unit = _split_metric_unit_suffix(metric_raw)
        period_raw = match.group("period")
        period_label = _normalize_period_label(period_raw)
        normalized_value, value_units = _normalize_map_value(value, metric, unit)
        grouped.setdefault(period_label, {})[metric] = normalized_value
        if value_units:
            _merge_sheet_units(metric_units, value_units)
        metric_units.setdefault(metric, unit)

    metadata_units = _metadata_units_map(metadata)
    metadata_units.update(metadata_units_extra)

    if not grouped:
        return _finalize_openmeteo_block(
            {
                "metadata": metadata,
                "metadata_units": metadata_units,
                "annual": {"time": []},
                "annual_units": {"time": "agricultural_year"},
            }
        )

    periods = sorted(grouped.keys(), key=_period_sort_key)
    metric_names = sorted({m for period in periods for m in grouped[period].keys()})

    annual = {"time": periods}
    annual_units = {"time": "agricultural_year"}
    fortnight = {"time": []}
    fortnight_units = {"time": "iso8601", "time_step": "14_days"}

    for metric in metric_names:
        values = [grouped[period].get(metric) for period in periods]
        decoded_series = [_decode_fortnight_series(v) for v in values]

        # If a metric is date-value timeseries (like NDVI), expose it as fortnight data.
        if any(series is not None for series in decoded_series) and all(
            series is not None or raw is None
            for series, raw in zip(decoded_series, values)
        ):
            flat_points = []
            for series in decoded_series:
                if not series:
                    continue
                for date_key, metric_value in series.items():
                    flat_points.append((date_key, metric_value))
            flat_points.sort(key=lambda x: x[0])

            fortnight["time"].extend([point[0] for point in flat_points])
            fortnight[metric] = [point[1] for point in flat_points]
            fortnight_units[metric] = metric_units.get(metric) or _infer_unit(metric)
            continue

        annual[metric] = values

    # Drop trailing empty periods (e.g. a placeholder 2026 column with all nulls)
    annual_metric_keys = [k for k in annual.keys() if k != "time"]
    while (
        annual_metric_keys
        and len(annual["time"]) > 1
        and all(annual[k][-1] is None for k in annual_metric_keys)
    ):
        annual["time"].pop()
        for k in annual_metric_keys:
            annual[k].pop()

    _merge_sheet_units(annual_units, metric_units)

    response = {
        "metadata": metadata,
        "metadata_units": metadata_units,
        "annual": annual,
        "annual_units": annual_units,
    }
    if len(fortnight["time"]) > 0:
        response["fortnight"] = fortnight
        response["fortnight_units"] = fortnight_units

    return _finalize_openmeteo_block(response)


def _convert_nested_timeseries(value):
    if isinstance(value, str):
        parsed = _safe_json_dict(value)
        if isinstance(parsed, dict):
            return _coerce_metadata_entry("", parsed)
        return value
    if isinstance(value, dict):
        if _has_timeseries_keys(value):
            return annual_structure_from_dict(value)
        return {k: _convert_nested_timeseries(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_convert_nested_timeseries(v) for v in value]
    return value


def _safe_json_dict(value):
    """Parse dict payloads stored as JSON, single-quoted, or backslash-escaped strings."""
    if isinstance(value, dict):
        return value
    if not isinstance(value, str):
        return None
    text = value.strip()
    if not text or not text.startswith("{") or not text.endswith("}"):
        return None
    candidates = (text, text.replace("'", '"'), text.replace('\\"', '"'))
    for candidate in candidates:
        try:
            parsed = json.loads(candidate)
        except Exception:
            continue
        if isinstance(parsed, dict):
            return parsed
    try:
        parsed = ast.literal_eval(text)
    except Exception:
        return None
    if isinstance(parsed, dict):
        return parsed
    return None


def _looks_like_iso_date_map(data):
    if not isinstance(data, dict) or len(data) == 0:
        return False
    return all(re.match(r"^\d{4}-\d{2}-\d{2}$", str(k)) for k in data.keys())


def _to_float_or_none(value):
    try:
        if value is None:
            return None
        return float(value)
    except Exception:
        return None


def _normalize_key_name(key):
    k = str(key).strip().lower().replace(" ", "_")
    k = k.replace("block", "tehsil")
    k = k.replace("afforestation", "tree_cover_increase")
    k = k.replace("deforestation", "tree_cover_decrease")
    if k == "deltag" or k.startswith("deltag_"):
        k = k.replace("deltag", "delta_g", 1)
    return k


def _normalize_row_keys_for_annual(row):
    if not isinstance(row, dict):
        return row
    return {_normalize_key_name(k): v for k, v in row.items()}


def _split_key_unit(key):
    return _split_metric_unit_suffix(key)


def _stringify_precise_coord(value):
    f = _to_float_or_none(value)
    if f is None:
        return value
    return f"{f:.7f}"


def _ensure_code_string(value):
    if value is None:
        return None
    if isinstance(value, str):
        return value
    as_float = _to_float_or_none(value)
    if as_float is not None and as_float.is_integer():
        return str(int(as_float))
    return str(value)


def _dict_to_keys_values(data):
    keys = list(data.keys())
    return {
        "keys": [str(k) for k in keys],
        "values": [data.get(k) for k in keys],
    }


def _map_field_units(field_name, value_unit):
    return {
        f"{field_name}.keys": "label",
        f"{field_name}.values": value_unit,
    }


def _normalize_map_value(value, field_name="", value_unit="value"):
    if _is_normalized_map_shape(value):
        return value, {}
    parsed_map = value if isinstance(value, dict) else _safe_json_dict(value)
    if not isinstance(parsed_map, dict):
        return value, {}
    if _is_normalized_map_shape(parsed_map):
        return parsed_map, {}
    if _looks_like_iso_date_map(parsed_map):
        items = sorted(parsed_map.items(), key=lambda x: str(x[0]))
        normalized = {
            "time": [str(k) for k, _ in items],
            "values": [v for _, v in items],
        }
        unit = "index" if "ndvi" in field_name else value_unit
        return normalized, {
            f"{field_name}.time": "iso8601",
            f"{field_name}.values": unit,
        }
    return _dict_to_keys_values(parsed_map), _map_field_units(field_name, value_unit)


def _extract_stream_order_arrays(row):
    pairs = []
    drop_keys = []
    for key, value in row.items():
        m = re.match(
            r"^(?:stream_order[_\-\s]*|order_)(\d+)(?:_area(?:_percent)?|_percent|_km)?$",
            key,
        )
        if m:
            pairs.append((int(m.group(1)), value))
            drop_keys.append(key)
    if not pairs:
        return row
    pairs.sort(key=lambda x: x[0])
    for key in drop_keys:
        row.pop(key, None)
    row["order"] = [str(k) for k, _ in pairs]
    row["value"] = [v for _, v in pairs]
    return row


def _extract_aquifer_arrays(row):
    pairs = []
    drop_keys = []
    for key, value in row.items():
        m = re.match(r"^princip(?:le|al)_aq_(.+?)(?:_percent)?$", key)
        if m:
            cls = m.group(1).replace("_", " ")
            pairs.append((cls, value))
            drop_keys.append(key)
    if not pairs:
        return row
    for key in drop_keys:
        row.pop(key, None)
    row["aquifer_classes"] = [k for k, _ in pairs]
    row["aquifer_percentages"] = [v for _, v in pairs]
    return row


def _normalize_tehsil_row(sheet_name, row):
    if not isinstance(row, dict):
        return row, {}

    out = {}
    units = {}
    for raw_key, raw_value in row.items():
        key = _normalize_key_name(raw_key)
        key, unit = _split_key_unit(key)

        value, map_units = _normalize_map_value(raw_value, key, unit)
        if map_units:
            out[key] = value
            _merge_sheet_units(units, map_units)
            units.setdefault(key, unit)
            continue

        if sheet_name == "mws_intersect_swb" and key in {"latitude", "longitude"}:
            value = _stringify_precise_coord(value)
        if sheet_name == "facilities_proximity" and key in {"censuscode2001", "censuscode2011"}:
            value = _ensure_code_string(value)
            unit = "id"

        out[key] = value
        if key not in units:
            units[key] = METADATA_FIELD_UNITS.get(key, unit)

    if sheet_name == "stream_order":
        out = _extract_stream_order_arrays(out)
        for unit_key in list(units.keys()):
            if re.match(
                r"^(?:stream_order[_\-\s]*|order_)(\d+)(?:_area(?:_percent)?|_percent|_km)?$",
                unit_key,
            ):
                units.pop(unit_key, None)
        units["order"] = "order"
        units["value"] = "%"
    if sheet_name == "aquifer_vector":
        out = _extract_aquifer_arrays(out)
        units["aquifer_classes"] = "class"
        units["aquifer_percentages"] = "%"

    if sheet_name == "facilities_proximity":
        for key in list(out.keys()):
            if "distance" in key or "proximity" in key or key.endswith("_km"):
                units[key] = "km"
    if sheet_name == "drought_causality":
        units["severe_moderate_drought_causality"] = "category"
        units["mild_drought_causality"] = "category"

    return out, units


_NATURAL_SPLIT_RE = re.compile(r"(\d+)")


def _natural_id_tokens(value):
    text = str(value or "").strip()
    return tuple(
        (0, int(part)) if part.isdigit() else (1, part.lower())
        for part in _NATURAL_SPLIT_RE.split(text)
        if part
    )


def _tehsil_row_sort_key(row):
    if not isinstance(row, dict):
        return (1, ())
    sources = (
        [row.get("metadata"), row] if isinstance(row.get("metadata"), dict) else [row]
    )
    for src in sources:
        for key in ("uid", "UID", "mws_id", "MWS_ID", "vill_id", "vill_ID", "village_id"):
            val = src.get(key)
            if val is not None and str(val).strip():
                return (0, _natural_id_tokens(val))
    return (1, ())


def _sort_dict_keys_with_priority(mapping, priority_keys=("uid", "mws_id", "vill_id", "time")):
    if not isinstance(mapping, dict):
        return mapping
    priority_rank = {k: idx for idx, k in enumerate(priority_keys)}
    return {
        k: mapping[k]
        for k in sorted(
            mapping.keys(),
            key=lambda key: (priority_rank.get(str(key).lower(), len(priority_rank)), str(key).lower()),
        )
    }


# Sheet-level and field-level definitions/legends returned alongside *_units
# in get_tehsil_data and get_state_summary when those sheets/fields are present.
_SHEET_LEVEL_METADATA_KEYS = frozenset({"lulc_classes"})

TEHSIL_SHEET_FIELD_METADATA = {
    "croppingdrought_kharif": {
        "kharif_cropped_area": {
            "unit": "% of 2017-2024 normal kharif area",
            "formula": "(season kharif-sown share / 2017-2024 mean kharif-sown share) * 100",
            "notes": (
                "Values can legitimately exceed 100% in above-normal sowing years "
                "(e.g. 117% = 17% above the 2017-2024 average). Per the Drought "
                "Manual (§3.2.3.1), <= 75% is severe, < 85% is moderate, and "
                ">= 85% is normal. In legacy GEE-generated drought layers, the "
                "denominator was area ever sown in Kharif rather than the "
                "2017-2024 average."
            ),
        },
    },
    "lulc_vector": {
        "time": {
            "notes": (
                "Agricultural years 2017-2018 through 2025-2026 "
                "(indexed by start year 2017-2025)."
            ),
        },
        "lulc_classes": {
            "notes": "LULC v4 Level 3 class areas in hectares (ha).",
            "legend": {
                "1": "Built-up",
                "2": "Kharif water",
                "3": "Kharif+Rabi water",
                "4": "Kharif+Rabi+Zaid water",
                "5": "Cropland",
                "6": "Trees/Forest",
                "7": "Barren land",
                "8": "Single Kharif crop",
                "9": "Single Non-Kharif crop",
                "10": "Double crop",
                "11": "Triple/Annual/Perennial crop",
                "12": "Shrubs/Scrubs",
            },
        },
    },
}


def tehsil_field_metadata_for_sheet(sheet_name, field_keys=None):
    """Return field definitions/legends for one canonical tehsil sheet.

    When ``field_keys`` is provided, field-specific entries are kept only if
    that field is present in ``field_keys``; sheet-level entries (e.g.
    ``lulc_classes``) are kept whenever ``field_keys`` is non-empty.
    """
    spec = TEHSIL_SHEET_FIELD_METADATA.get(_normalize_key_name(sheet_name))
    if not spec:
        return {}
    if field_keys is None:
        return json.loads(json.dumps(spec))
    present = {str(k).lower() for k in field_keys}
    if not present:
        return {}
    out = {}
    for key, meta in spec.items():
        if key in _SHEET_LEVEL_METADATA_KEYS or key.lower() in present:
            out[key] = json.loads(json.dumps(meta))
    return out


def tehsil_field_metadata_for_sheets(tehsil_units):
    """Return ``{sheet: field_metadata}`` for sheets in ``tehsil_units``."""
    out = {}
    for sheet, unit_map in (tehsil_units or {}).items():
        keys = unit_map.keys() if isinstance(unit_map, dict) else ()
        meta = tehsil_field_metadata_for_sheet(sheet, keys)
        if meta:
            out[sheet] = meta
    return out


def tehsil_structure_from_dict(payload):
    """Normalize tehsil sheet payloads into deterministically sorted sheets, rows, and units."""
    if not isinstance(payload, dict):
        return {"tehsil_data": {}, "tehsil_units": {}}

    tehsil_data = {}
    tehsil_units = {}
    sorted_items = sorted(
        payload.items(), key=lambda kv: _normalize_key_name(kv[0])
    )
    for sheet_name, rows in sorted_items:
        normalized_sheet = _normalize_key_name(sheet_name)
        if normalized_sheet == "canopy_height":
            normalized_sheet = "canopy_height"
        if not isinstance(rows, list):
            tehsil_data[normalized_sheet] = rows
            tehsil_units[normalized_sheet] = {}
            continue

        normalized_rows = []
        sheet_units = {}
        for row in rows:
            normalized_keys_row = _normalize_row_keys_for_annual(row)
            if _has_timeseries_keys(normalized_keys_row):
                annual_block = annual_structure_from_dict(normalized_keys_row)
                if isinstance(annual_block.get("metadata"), dict):
                    annual_block["metadata"] = _sort_dict_keys_with_priority(
                        annual_block["metadata"]
                    )
                if isinstance(annual_block.get("metadata_units"), dict):
                    annual_block["metadata_units"] = _sort_dict_keys_with_priority(
                        annual_block["metadata_units"]
                    )
                if isinstance(annual_block.get("annual_units"), dict):
                    annual_block["annual_units"] = _sort_dict_keys_with_priority(
                        annual_block["annual_units"]
                    )
                normalized_rows.append(annual_block)
                _merge_sheet_units(sheet_units, annual_block.get("annual_units", {}))
                _merge_sheet_units(
                    sheet_units, annual_block.get("metadata_units", {})
                )
                continue
            normalized_row, row_units = _normalize_tehsil_row(normalized_sheet, row)
            if isinstance(normalized_row, dict):
                normalized_row = _sort_dict_keys_with_priority(normalized_row)
            normalized_rows.append(normalized_row)
            _merge_sheet_units(sheet_units, row_units)

        normalized_rows.sort(key=_tehsil_row_sort_key)
        tehsil_data[normalized_sheet] = normalized_rows
        tehsil_units[normalized_sheet] = _sort_dict_keys_with_priority(sheet_units)

    result = {
        "tehsil_data": tehsil_data,
        "tehsil_units": tehsil_units,
    }
    field_metadata = tehsil_field_metadata_for_sheets(tehsil_units)
    if field_metadata:
        result["tehsil_field_metadata"] = field_metadata
    return _finalize_openmeteo_block(result)


def fortnight_structure_from_mws(payload):
    """GeoServer MWS JSON (14-day / fortnightly steps) -> aligned arrays (Open-Meteo-style keys).

    Each ``time_series`` row is one period (14 days); ``date`` is the period start (ISO).
    """
    fortnight_units = {
        "time": "iso8601",
        "time_step": "14_days",
        "et": "mm",
        "runoff": "mm",
        "precipitation": "mm",
    }
    if not isinstance(payload, dict):
        return round_floats(
            {
                "metadata": payload,
                "fortnight": {"time": []},
                "fortnight_units": fortnight_units,
            },
            precision=2,
        )

    if not isinstance(payload.get("time_series"), list):
        return round_floats(
            {
                "metadata": payload,
                "fortnight": {"time": []},
                "fortnight_units": fortnight_units,
            },
            precision=2,
        )

    rows = payload.get("time_series", [])
    fortnight = _sanitize_fortnight_block(
        {
            "time": [row.get("date") for row in rows],
            "et": [row.get("et") for row in rows],
            "runoff": [row.get("runoff") for row in rows],
            "precipitation": [row.get("precipitation") for row in rows],
        }
    )
    return round_floats(
        {
            "metadata": {"mws_id": payload.get("mws_id")},
            "fortnight": fortnight,
            "fortnight_units": fortnight_units,
        },
        precision=2,
    )


def _coerce_optional_number(value):
    """Coerce numeric fortnight value to float/int, or None if missing/invalid (never '')."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        if math.isnan(value) or math.isinf(value):
            return None
        return value
    if isinstance(value, str):
        stripped = value.strip()
        if not stripped:
            return None
        try:
            num = float(stripped)
        except ValueError:
            return None
        if math.isnan(num) or math.isinf(num):
            return None
        return num
    return None


def _sanitize_fortnight_block(fortnight):
    """Sanitize numeric series (no '' in number arrays) and drop trailing all-null periods."""
    if not isinstance(fortnight, dict):
        return fortnight
    times = fortnight.get("time")
    if not isinstance(times, list):
        return fortnight
    metric_keys = [k for k, v in fortnight.items() if k != "time" and isinstance(v, list)]
    sanitized = {"time": list(times)}
    for k, v in fortnight.items():
        if k == "time":
            continue
        if k in metric_keys:
            sanitized[k] = [_coerce_optional_number(item) for item in v]
        else:
            sanitized[k] = v
    if metric_keys:
        n = len(sanitized["time"])
        if all(len(sanitized[k]) == n for k in metric_keys):
            while n > 0 and all(sanitized[k][n - 1] is None for k in metric_keys):
                n -= 1
            if n != len(sanitized["time"]):
                sanitized["time"] = sanitized["time"][:n]
                for k in metric_keys:
                    sanitized[k] = sanitized[k][:n]
    return sanitized


# Backwards compatibility for imports; returns fortnight keys only.
hourly_structure_from_mws = fortnight_structure_from_mws


def legacy_hourly_to_fortnight_inner_block(inner):
    """Mongo / old clients may still store ``hourly`` / ``hourly_units``; expose ``fortnight``."""
    if not isinstance(inner, dict):
        return inner
    migrated = dict(inner)
    if "fortnight" not in migrated and "hourly" in migrated:
        migrated["fortnight"] = migrated.pop("hourly")
        if "hourly_units" in migrated:
            migrated["fortnight_units"] = migrated.pop("hourly_units")
    if isinstance(migrated.get("fortnight"), dict):
        migrated["fortnight"] = _sanitize_fortnight_block(migrated["fortnight"])
    return migrated


def metadata_only(payload):
    """Non time-series responses: metadata + empty hourly placeholders (unused axis)."""
    if isinstance(payload, dict):
        meta = dict(payload)
    else:
        meta = {"value": payload}
    return round_floats(
        {
            "metadata": meta,
            "hourly": {"time": []},
            "hourly_units": {"time": "iso8601"},
        },
        precision=2,
    )


def normalize_payload(payload):
    """
    Best-effort Open-Meteo shape for arbitrary API results.
    """
    if isinstance(payload, dict) and "metadata" in payload and (
        ("fortnight" in payload and isinstance(payload.get("fortnight"), dict))
        or ("hourly" in payload and isinstance(payload.get("hourly"), dict))
        or ("annual" in payload and isinstance(payload.get("annual"), dict))
    ):
        return round_floats(legacy_hourly_to_fortnight_inner_block(payload), precision=2)
    if isinstance(payload, dict) and isinstance(
        payload.get("time_series"), list
    ):
        return fortnight_structure_from_mws(payload)
    if isinstance(payload, list):
        normalized_items = []
        for x in payload:
            if isinstance(x, dict):
                normalized_items.append(annual_structure_from_dict(x))
            else:
                normalized_items.append(metadata_only(x))
        return round_floats(
            {
                "metadata": {"items": normalized_items},
                "hourly": {"time": []},
                "hourly_units": {"time": "iso8601"},
            },
            precision=2,
        )
    if isinstance(payload, dict):
        return annual_structure_from_dict(payload)
    return metadata_only(payload)
