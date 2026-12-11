"""
Generic local runner: per-MWS yearly resistance / resilience class areas.

Every hazard (drought, rainfall, high wind, forest fire) writes the same band
layout from GEE, so one runner serves all of them. Only the input raster name,
output folder and GeoServer workspace differ; those live in HAZARD_CONFIGS.

Input per hazard: AEZ GeoTIFFs exported from the hazard's GEE yearly metrics
asset, saved as ``<raster_dir>/<raster_filename with aez filled in>``. When
exporting from GEE:
  * export only the class bands, as Int16 (the asset mixes float and Int16),
  * set a nodata value (e.g. ``formatOptions={"noData": -9999}``) so unscored
    pixels aren't read as class 0,
  * keep the band names (they become the GeoTIFF band descriptions).
"""

import logging
import os
from dataclasses import dataclass
from pathlib import Path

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
    compute_yearly_class_areas_for_watersheds,
    resolve_aez_raster_paths,
)
from computing.local_compute_helper import (
    PRECOMPUTED_TEHSIL_WATERSHED_DIR,
    build_output_vector_path,
    get_roi,
    queue_local_vector_for_geoserver,
    write_vector_output,
)
from computing.utils import save_layer_info_to_db
from utilities.gee_utils import valid_gee_text

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class HazardConfig:
    # Folder holding the AEZ GeoTIFFs exported from GEE.
    raster_dir: Path
    # File name per AEZ; must contain "{aez}". Matches the GEE asset name.
    raster_filename: str
    # Base output dir (from config.yaml derived_layers).
    output_dir: Path
    # Output layer is "<asset_suffix>_<layer_suffix>".
    layer_suffix: str
    geoserver_workspace: str
    # Dataset row name; only used when sync_layer_metadata=True.
    dataset_name: str
    algorithm: str


# One entry per hazard. raster_filename follows each GEE pipeline's
# OUTPUT_DESC so the exported file keeps the asset's name.
HAZARD_CONFIGS = {
    "drought": HazardConfig(
        raster_dir=DROUGHT_RT_RE_RASTER_DIR,
        raster_filename="Drought_Metrics_AEZ_{aez}.tif",
        output_dir=LOCAL_DROUGHT_RT_RE_OUTPUT,
        layer_suffix="drought_rt_re",
        geoserver_workspace="drought_rt_re",
        dataset_name="Drought Resistance Resilience",
        algorithm="local_drought_rt_re_class_area",
    ),
    "rainfall": HazardConfig(
        raster_dir=RAINFALL_RT_RE_RASTER_DIR,
        raster_filename="Rain_Metrics_{aez}.tif",
        output_dir=LOCAL_RAINFALL_RT_RE_OUTPUT,
        layer_suffix="rainfall_rt_re",
        geoserver_workspace="rainfall_rt_re",
        dataset_name="Rainfall Resistance Resilience",
        algorithm="local_rainfall_rt_re_class_area",
    ),
    "high_wind": HazardConfig(
        raster_dir=HIGH_WIND_RT_RE_RASTER_DIR,
        raster_filename="wind_metrics_harmonized_kNDVI_AEZ_{aez}.tif",
        output_dir=LOCAL_HIGH_WIND_RT_RE_OUTPUT,
        layer_suffix="high_wind_rt_re",
        geoserver_workspace="high_wind_rt_re",
        dataset_name="High Wind Resistance Resilience",
        algorithm="local_high_wind_rt_re_class_area",
    ),
    "forest_fire": HazardConfig(
        raster_dir=FIRE_RT_RE_RASTER_DIR,
        raster_filename="fire_metrics_harmonized_kNDVI_AEZ_{aez}.tif",
        output_dir=LOCAL_FIRE_RT_RE_OUTPUT,
        layer_suffix="forest_fire_rt_re",
        geoserver_workspace="forest_fire_rt_re",
        dataset_name="Forest Fire Resistance Resilience",
        algorithm="local_forest_fire_rt_re_class_area",
    ),
}


def run_hazard_rt_re_vector_local(
    hazard,
    state=None,
    district=None,
    block=None,
    start_year=None,
    end_year=None,
    asset_suffix=None,
    roi=None,
    raster_dir=None,
    precomputed_roi_dir=PRECOMPUTED_TEHSIL_WATERSHED_DIR,
    push_to_geoserver=True,
    sync_layer_metadata=False,
):
    """
    Writes one GPKG per tehsil (or custom ROI) with yearly class areas per MWS
    and optionally publishes it. Returns True on success.

    hazard: a key of HAZARD_CONFIGS. raster_dir overrides the configured input
    folder (handy for tests / one-off runs).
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
    asset_suffix, watersheds_gdf = get_roi(
        asset_suffix,
        block,
        district,
        roi,
        state,
        precomputed_roi_dir=precomputed_roi_dir,
    )
    asset_suffix = valid_gee_text(str(asset_suffix).strip().lower())

    # Every AEZ raster the tehsil touches (a tehsil can span AEZs).
    raster_paths = resolve_aez_raster_paths(
        roi_gdf=watersheds_gdf,
        raster_dir=raster_dir or config.raster_dir,
        filename_template=config.raster_filename,
    )
    logger.info("Using %s Rt/Re rasters: %s", hazard, raster_paths)

    # Core step: ha per class per year for each MWS.
    result_gdf = compute_yearly_class_areas_for_watersheds(
        watersheds_gdf=watersheds_gdf,
        raster_paths=raster_paths,
        metrics=RESISTANCE_RESILIENCE_METRICS,
        start_year=start_year,
        end_year=end_year,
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

    # Layer row in the DB (needs a Dataset row named config.dataset_name).
    layer_id = None
    if sync_layer_metadata and state and district and block:
        layer_id = save_layer_info_to_db(
            state=state,
            district=district,
            block=block,
            layer_name=layer_name,
            asset_id=asset_id,
            dataset_name=config.dataset_name,
            misc={
                "start_year": start_year,
                "end_year": end_year,
                "is_generated_locally": True,
            },
            algorithm=config.algorithm,
            algorithm_version="local-1.0",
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
