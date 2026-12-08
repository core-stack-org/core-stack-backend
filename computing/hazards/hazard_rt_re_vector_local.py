"""
Generic local runner: per-MWS yearly resistance / resilience class areas.

Every hazard (drought, rainfall, high wind, forest fire) writes the same band
layout from GEE, so one runner serves all of them. Only the input raster,
output folder and GeoServer workspace differ; those live in HAZARD_CONFIGS.

Input per hazard: one pan-India GeoTIFF of the yearly class bands
(``resistance_class_<year>``, ``resilience_class_<year>``), path from
config.yaml base layers. If the bands have no names, they are read as
[resistance_class_y, resilience_class_y, ...] from ``fallback_start_year``.
Unscored pixels may be nodata or 0; only classes >= 1 are counted.
"""

import logging
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

from computing.config_loader import (
    DROUGHT_RT_RE_RASTER_DIR,
    FIRE_RT_RE_RASTER_DIR,
    HIGH_WIND_RT_RE_RASTER_DIR,
    LOCAL_DROUGHT_RT_RE_OUTPUT,
    LOCAL_FIRE_RT_RE_OUTPUT,
    LOCAL_HIGH_WIND_RT_RE_OUTPUT,
    LOCAL_RAINFALL_RT_RE_OUTPUT,
    RAINFALL_RT_RE_RASTER_DIR,
)
from computing.hazards.hazard_class_area_local import (
    RESISTANCE_RESILIENCE_METRICS,
    compute_yearly_class_areas_for_micro_watersheds,
)
from computing.local_compute_helper import (
    PRECOMPUTED_TEHSIL_WATERSHED_DIR as PRECOMPUTED_TEHSIL_MICRO_WATERSHED_DIR,
    build_output_vector_path,
    get_roi,
    queue_local_vector_for_geoserver,
    write_vector_output,
)
from computing.models import Dataset
from computing.utils import save_layer_info_to_db
from utilities.gee_utils import valid_gee_text

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class HazardConfig:
    # Pan-India GeoTIFF of the yearly class bands (config.yaml base layer).
    raster_path: Path
    # Base output dir (from config.yaml derived_layers).
    output_dir: Path
    # Output layer is "<asset_suffix>_<layer_suffix>".
    layer_suffix: str
    geoserver_workspace: str
    # Dataset row name; only used when sync_layer_metadata=True.
    dataset_name: str
    algorithm: str
    # First year of a raster with no band names (bands are then read as
    # [resistance_class_y, resilience_class_y, ...] from this year). 2004 is
    # the default start_year of every GEE hazard pipeline.
    fallback_start_year: Optional[int] = 2004


# One entry per hazard.
HAZARD_CONFIGS = {
    "drought": HazardConfig(
        raster_path=DROUGHT_RT_RE_RASTER_DIR,
        output_dir=LOCAL_DROUGHT_RT_RE_OUTPUT,
        layer_suffix="drought_rt_re",
        geoserver_workspace="drought_rt_re",
        dataset_name="Drought Resistance Resilience",
        algorithm="local_drought_rt_re_class_area",
    ),
    "rainfall": HazardConfig(
        raster_path=RAINFALL_RT_RE_RASTER_DIR,
        output_dir=LOCAL_RAINFALL_RT_RE_OUTPUT,
        layer_suffix="rainfall_rt_re",
        geoserver_workspace="rainfall_rt_re",
        dataset_name="Rainfall Resistance Resilience",
        algorithm="local_rainfall_rt_re_class_area",
    ),
    "high_wind": HazardConfig(
        raster_path=HIGH_WIND_RT_RE_RASTER_DIR,
        output_dir=LOCAL_HIGH_WIND_RT_RE_OUTPUT,
        layer_suffix="high_wind_rt_re",
        geoserver_workspace="high_wind_rt_re",
        dataset_name="High Wind Resistance Resilience",
        algorithm="local_high_wind_rt_re_class_area",
    ),
    "forest_fire": HazardConfig(
        raster_path=FIRE_RT_RE_RASTER_DIR,
        output_dir=LOCAL_FIRE_RT_RE_OUTPUT,
        layer_suffix="forest_fire_rt_re",
        geoserver_workspace="forest_fire_rt_re",
        dataset_name="Forest Fire Resistance Resilience",
        algorithm="local_forest_fire_rt_re_class_area",
    ),
}


def _save_hazard_layer_metadata(
    config,
    state,
    district,
    block,
    layer_name,
    asset_id,
    start_year,
    end_year,
):
    """
    Persist the ``Layer`` row for a locally generated tehsil hazard GPKG.

    If the local ``Dataset`` table does not yet have a seed row for
    ``config.dataset_name``, create it once (vector layer in the hazard's
    GeoServer workspace) and retry so bulk runs do not crash on a fresh DB.
    """
    save_kwargs = {
        "state": state,
        "district": district,
        "block": block,
        "layer_name": layer_name,
        "asset_id": asset_id,
        "dataset_name": config.dataset_name,
        "misc": {
            "start_year": start_year,
            "end_year": end_year,
            "is_generated_locally": True,
        },
        "algorithm": config.algorithm,
        "algorithm_version": "local-1.0",
    }
    try:
        return save_layer_info_to_db(**save_kwargs)
    except Dataset.DoesNotExist:
        # Auto-seed the Dataset row locally when running before manual DB seeding.
        logger.info(
            "Dataset '%s' missing in local DB; creating vector Dataset row for workspace '%s'.",
            config.dataset_name,
            config.geoserver_workspace,
        )
        Dataset.objects.get_or_create(
            name=config.dataset_name,
            defaults={
                "layer_type": "vector",
                "workspace": config.geoserver_workspace,
                "is_active": True,
            },
        )
        return save_layer_info_to_db(**save_kwargs)


def run_hazard_rt_re_vector_local(
    hazard,
    state=None,
    district=None,
    block=None,
    start_year=None,
    end_year=None,
    asset_suffix=None,
    roi=None,
    raster_path=None,
    precomputed_roi_dir=PRECOMPUTED_TEHSIL_MICRO_WATERSHED_DIR,
    push_to_geoserver=True,
    sync_layer_metadata=True,
):
    """
    Writes one GPKG per tehsil (or custom ROI) with yearly class areas per MWS
    and optionally publishes it. Returns True on success.

    hazard: a key of HAZARD_CONFIGS. raster_path overrides the configured
    pan-India raster (handy for tests / one-off runs).
    """
    if hazard not in HAZARD_CONFIGS:
        raise ValueError(f"Unknown hazard '{hazard}'. Use one of {list(HAZARD_CONFIGS)}.")
    config = HAZARD_CONFIGS[hazard]

    # Same slugging as the other local pipelines.
    if state and district and block:
        state = str(state).strip().lower()
        district = str(district).strip().lower()
        block = str(block).strip().lower()

    # Tehsil MWS when state/district/block are given, else the custom ROI file.
    asset_suffix, micro_watersheds_gdf = get_roi(
        asset_suffix,
        block,
        district,
        roi,
        state,
        precomputed_roi_dir=precomputed_roi_dir,
    )
    asset_suffix = valid_gee_text(str(asset_suffix).strip().lower())

    # One pan-India raster covers every tehsil.
    raster_paths = [str(raster_path or config.raster_path)]
    logger.info("Using %s Rt/Re raster: %s", hazard, raster_paths[0])

    # Core step: ha per class per year for each micro-watershed.
    result_gdf = compute_yearly_class_areas_for_micro_watersheds(
        micro_watersheds_gdf=micro_watersheds_gdf,
        raster_paths=raster_paths,
        metrics=RESISTANCE_RESILIENCE_METRICS,
        start_year=start_year,
        end_year=end_year,
        fallback_start_year=config.fallback_start_year,
    )

    # Write <output_dir>/<state>/<district>/<block>/<asset_suffix>_<suffix>.gpkg
    # (custom ROIs go to <output_dir>/<asset_suffix>/).
    layer_name = f"{asset_suffix}_{config.layer_suffix}"
    output_path = build_output_vector_path(
        layer_name=layer_name,
        state=state,
        district=district,
        block=block,
        output_base_dir=config.output_dir,
        custom_subdir=asset_suffix,
    )
    asset_id = write_vector_output(
        gdf=result_gdf,
        output_path=output_path,
        layer_name=layer_name,
    )
    logger.info("Saved %s Rt/Re vector: %s", hazard, asset_id)

    # Persist the Layer row in Postgres so bulk skip_existing and pending
    # GeoServer sync track this tehsil across all-India runs.
    layer_id = None
    if sync_layer_metadata and state and district and block:
        layer_id = _save_hazard_layer_metadata(
            config=config,
            state=state,
            district=district,
            block=block,
            layer_name=layer_name,
            asset_id=asset_id,
            start_year=start_year,
            end_year=end_year,
        )

    if not push_to_geoserver:
        return True

    # Publishing is queued; 202 means the job was accepted.
    response = queue_local_vector_for_geoserver(
        path=os.path.splitext(asset_id)[0],
        layer_name=layer_name,
        workspace=config.geoserver_workspace,
        file_type="gpkg",
        layer_id=layer_id,
    )
    logger.info("GeoServer response for %s: %s", layer_name, response)
    return isinstance(response, dict) and response.get("status_code") == 202
