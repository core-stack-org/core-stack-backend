import datetime
import json
import inspect
import logging
import os
import re
from pathlib import Path

import requests
from django.conf import settings
from django.core.files.storage import FileSystemStorage
from rest_framework import status
from rest_framework.decorators import (
    api_view,
    authentication_classes,
    parser_classes,
    permission_classes,
    schema,
)
from rest_framework.parsers import MultiPartParser, FormParser
from rest_framework.permissions import AllowAny
from rest_framework.response import Response

from computing.STAC_specs.stac_collection import STACConfig, sanitize_text
from computing.change_detection.change_detection import (
    get_change_detection as get_change_detection_gee_task,
)
from computing.change_detection.change_detection_local import (
    get_change_detection as get_change_detection_local_task,
)
from computing.change_detection.change_detection_vector import (
    vectorise_change_detection as vectorise_change_detection_gee_task,
)
from computing.change_detection.change_detection_vector_local import (
    vectorise_change_detection as vectorise_change_detection_local_task,
)
from computing.layer_dependency.layer_generation_in_order import (
    layer_generate_map,
    normalize_compute as _normalize_layer_order_compute,
    validate_layer_map_request,
)
from computing.misc.drainage_lines import (
    clip_drainage_lines as clip_drainage_lines_gee_task,
)
from computing.misc.drainage_lines_local_compute import (
    clip_drainage_lines as clip_drainage_lines_local_task,
)
from computing.STAC_specs.stac_collection import STACConfig, sanitize_text
from nrm_app.settings import BASE_DIR, LOCAL_COMPUTE_API_URL
from utilities.auth_check_decorator import api_security_check
from utilities.constants import KML_PATH
from utilities.gee_utils import check_gee_task_status, download_gee_layer
from utilities.pipelines import api_request_payload, multilevel_api_request_payload
from utilities.geoserver_sync_gate import parse_bool
from utilities.layer_generation_mode import (
    require_local_tehsil_boundaries,
    sync_layer_generation_if_enabled,
)
from utilities.layer_generation_logging import (
    layer_generation_api_logging,
)
from .STAC_specs.stac_collection import generate_stac_collection_task
from .clart.clart import generate_clart_layer
from .clart.fes_clart_to_geoserver import generate_fes_clart_layer
from .crop_grid.crop_grid import create_crop_grids
from .cropping_intensity.cropping_intensity import generate_cropping_intensity
from .cropping_intensity.cropping_intensity_local import (
    generate_cropping_intensity as generate_cropping_intensity_local_task,
)
from .forest_fire.forest_fire import generate_forest_fire_layer
from .soil_health.soil_health import soil_health_local
from .soil_type.soil_type_local import generate_soil_type_local

from .drought.drought import calculate_drought
from .drought.drought_local_compute import (
    calculate_drought_local,
    missing_drought_mws_layers,
)
from .drought.drought_pan_india import (
    download_drought_inputs as download_drought_inputs_task,
    generate_drought_pan_india as generate_drought_pan_india_task,
)
from .drought.local import status as drought_status
from .drought.local.config import FIRST_SEASON as DROUGHT_FIRST_SEASON
from .drought.local.config import Paths as DroughtPaths
from .drought.local.download import PRODUCTS as DROUGHT_INPUT_PRODUCTS
from .drought.local.download import download_in_progress as drought_download_in_progress
from .drought.local.download import folders_not_writable as drought_inputs_not_writable
from .drought.local.pipeline import STAGES as DROUGHT_STAGES
from .drought.local.pipeline import stage_list as drought_stage_list
from .drought.local.store import not_writable as drought_not_writable
from .drought.local.store import run_in_progress as drought_run_in_progress
from .drought.drought_causality import drought_causality
from .drought.drought_causality_local import (
    drought_causality_local,
    seasons_without_causality,
)
from .et_downscale.et_downscale import generate_et_downscale
from .forest_fringe.forest_fringe import generate_forest_fringe_degradation
from .local_compute_helper import (
    get_compute_mode as _get_compute_mode,
)
from .local_compute_helper import (
    select_compute_task as _select_compute_task,
)
from .lulc.clip_lulc import clip_lulc as clip_lulc_gee_task
from .lulc.clip_lulc_local import clip_lulc_local as clip_lulc_local_task
from .lulc.lulc_vector import vectorise_lulc as vectorise_lulc_gee_task
from .lulc.lulc_vector_local import vectorise_lulc as vectorise_lulc_local_task
from .lulc.river_basin_lulc.lulc_v2_river_basin import lulc_river_basin_v2
from .lulc.river_basin_lulc.lulc_v3_river_basin_using_v2 import lulc_river_basin_v3
from .lulc.tehsil_level.lulc_v2 import generate_lulc_v2_tehsil
from .lulc.tehsil_level.lulc_v3 import generate_lulc_v3_tehsil
from .lulc.v4.temporal_correction import runner as temporal_correction
from .lulc.v4.temporal_correction.tasks import (
    lulc_temporal_correction_incremental as lulc_temporal_correction_incremental_task,
    lulc_temporal_correction_six_year as lulc_temporal_correction_six_year_task,
)
from .config_loader import (
    DATA_DIR as CONFIG_DATA_DIR,
    LULC_TEMPORAL_CORRECTION_INPUT_DIR,
    LULC_TEMPORAL_CORRECTION_OUTPUT_DIR,
)
from .lulc_X_terrain.lulc_on_plain_cluster import (
    lulc_on_plain_cluster as lulc_on_plain_cluster_gee_task,
)
from .lulc_X_terrain.lulc_on_plain_cluster_local import (
    lulc_on_plain_cluster_local as lulc_on_plain_cluster_local_task,
)
from .lulc_X_terrain.lulc_on_slope_cluster import (
    lulc_on_slope_cluster as lulc_on_slope_cluster_gee_task,
)
from .lulc_X_terrain.lulc_on_slope_cluster_local import (
    lulc_on_slope_cluster_local as lulc_on_slope_cluster_local_task,
)
from .misc.admin_boundary import generate_tehsil_shape_file_data
from .misc.agroecological_space import generate_agroecological_data
from .misc.agroecological_space_local_compute import (
    generate_agroecological_data_local as generate_agroecological_data_local_task,
)
from .misc.antyodaya import generate_antyodaya_layer_task
from .misc.aquifer_vector import (
    generate_aquifer_vector as generate_aquifer_vector_gee_task,
)
from .misc.aquifer_vector_local import (
    generate_aquifer_vector as generate_aquifer_vector_local_task,
)
from .misc.canal_layer import canal_vector
from .misc.canal_local_compute import canal_vector as canal_vector_local_task
from .misc.catchment_area import generate_catchment_area_singleflow
from .misc.catchment_area_local_compute import (
    generate_catchment_area_singleflow_local as generate_catchment_area_singleflow_local_task,
)
from .misc.digital_elevation_model import generate_dem_layer
from .misc.digital_elevation_model_local import (
    generate_febdem_raster_vector_clip as generate_febdem_raster_vector_clip_local_task,
)
from .misc.distancetonearestdrainage import generate_distance_to_nearest_drainage_line
from .misc.distancetonearestdrainage_local_compute import (
    generate_distance_to_nearest_drainage_line_local as generate_distance_to_nearest_drainage_line_local_task,
)
from .misc.drainage_density_local_compute import (
    drainage_density as drainage_density_vector_local_task,
)
from .misc.facilities.pipeline import generate_facilities_proximity_task
from .misc.factory_csr import generate_factory_csr_data
from .misc.factory_csr_local_compute import (
    generate_factory_csr_data_local as generate_factory_csr_data_local_task,
)
from .misc.green_credit import generate_green_credit_data
from .misc.green_credit_local_compute import (
    generate_green_credit_data_local as generate_green_credit_data_local_task,
)
from .misc.lcw_conflict import generate_lcw_conflict_data
from .misc.lcw_conflict_local_compute import (
    generate_lcw_conflict_data_local as generate_lcw_conflict_data_local_task,
)
from .misc.livestocks.pipeline import generate_livestocks_layer_task
from .misc.mining_data import generate_mining_data
from .misc.mining_data_local_compute import (
    generate_mining_data_local as generate_mining_data_local_task,
)
from .misc.naturaldepression import generate_natural_depression_data
from .misc.naturaldepression_local_compute import (
    generate_natural_depression_data_local as generate_natural_depression_data_local_task,
)
from .misc.ndvi_time_series import ndvi_timeseries
from .misc.nrega import clip_nrega_district_block
from .misc.nrega_local_compute import (
    generate_nrega_data_local as generate_nrega_data_local_task,
)
from .misc.restoration_opportunity import generate_restoration_opportunity
from .misc.restoration_opportunity_local_compute import (
    generate_restoration_opportunity_local as generate_restoration_opportunity_local_task,
)
from .misc.river_local_compute import river_vector as river_vector_local_task
from .misc.slope_percentage import generate_slope_percentage_data
from .misc.slope_percentage_local_compute import (
    generate_slope_percentage_data_local as generate_slope_percentage_data_local_task,
)
from .misc.soge_vector import generate_soge_vector
from .misc.soge_vector_local_compute import (
    generate_soge_vector_local as generate_soge_vector_local_task,
)
from .misc.stream_order import generate_stream_order
from .misc.stream_order_local_compute import (
    generate_stream_order_local as generate_stream_order_local_task,
)
from .mws.generate_hydrology import generate_hydrology as generate_hydrology_gee_task
from .mws.generate_hydrology_local import (
    generate_hydrology_base_layer as generate_hydrology_base_layer_task,
    generate_hydrology as generate_hydrology_local_task,
    missing_hydrology_base_layers,
    base_layer_already_done,
    tehsil_layer_already_done,
)
from .mws.et_download import et_download as et_download_task
from .mws.runoff_gpu import generate_runoff_gpu as generate_runoff_gpu_task
from .mws.runoff_gpu import runoff_already_done
from .mws import hydrology_records
from .mws.mws import mws_layer
from .mws.mws_centroid import generate_mws_centroid_data
from .mws.mws_centroid_local_compute import (
    generate_mws_centroid_data_local as generate_mws_centroid_data_local_task,
)
from .mws.mws_connectivity import (
    generate_mws_connectivity_data as generate_mws_connectivity_gee_task,
)
from .mws.mws_connectivity_local_compute import (
    mws_connectivity_vector as generate_mws_connectivity_local_task,
)
from .plantation.site_suitability import site_suitability
from .hazards.hazards import (
    generate_spei_pipeline,
    run_drought_resistance_resilience,
    run_rainfall_resistance_resilience,
    run_forest_fire_resistance_resilience,
    run_high_wind_resistance_resilience,
)
from .surface_water_bodies.merge_swb_ponds import merge_swb_ponds
from .surface_water_bodies.swb import generate_swb_layer as generate_swb_gee_task
from .surface_water_bodies.swb_local import (
    generate_swb_layer as generate_swb_local_task,
)
from .terrain_descriptor.terrain_clusters import (
    generate_terrain_clusters as generate_terrain_clusters_gee_task,
)
from .terrain_descriptor.terrain_clusters_local import (
    generate_terrain_clusters as generate_terrain_clusters_local_task,
)
from .terrain_descriptor.terrain_compute_all_local import (
    generate_terrain_compute_all as generate_terrain_compute_all_task,
)
from .terrain_descriptor.terrain_raster_fabdem import (
    generate_terrain_raster_clip as generate_terrain_raster_clip_gee_task,
)
from .terrain_descriptor.terrain_raster_fabdem_local import (
    generate_terrain_raster_clip as generate_terrain_raster_clip_local_task,
)
from .tree_health.gee.canopy_height import tree_health_ch_raster
from .tree_health.gee.canopy_height_vector import tree_health_ch_vector
from .tree_health.gee.ccd import tree_health_ccd_raster
from .tree_health.gee.ccd_vector import tree_health_ccd_vector
from .tree_health.gee.overall_change import tree_health_overall_change_raster
from .tree_health.gee.overall_change_vector import tree_health_overall_change_vector
from .tree_health.local.canopy_height_local import tree_health_ch_raster_local
from .tree_health.local.canopy_height_vector_local import tree_health_ch_vector_local
from .tree_health.local.ccd_local import tree_health_ccd_raster_local
from .tree_health.local.ccd_vector_local import tree_health_ccd_vector_local

from .tree_health.ltp_stp.generate_ltp_stp_change_local import (
    generate_ltp_stp_change_local,
)
from .tree_health.ltp_stp.generate_ltp_stp_local import generate_ltp_stp_local

from .tree_health.local.overall_change_local import (
    tree_health_overall_change_raster_local,
)
from .tree_health.local.overall_change_vector_local import (
    tree_health_overall_change_vector_local,
)
from .tree_in_grassland.tree_in_grassland import generate_tree_in_grassland_layer
from .tree_in_grassland.tree_in_grassland_local_compute import (
    generate_tree_in_grassland_local,
)
from .forest_fringe.forest_fringe_local_compute import generate_forest_fringe_local
from .utils import (
    Geoserver,
    kml_to_shp,
    save_layer_info_to_db,
    update_layer_sync_status,
)
from .views import (
    layer_status,
    get_layers_of_workspace,
    missing_layer_for_all_workspace,
    clear_layer_cache,
    check_missing_excel_files,
)
from .zoi_layers.zoi import generate_zoi
from .zoi_layers.zoi_local import generate_zoi as generate_zoi_local
from .mws.mws_connectivity import generate_mws_connectivity_data
from .mws.mws_centroid import generate_mws_centroid_data
from .misc.facilities.pipeline import generate_facilities_proximity_task
from .misc.antyodaya import generate_antyodaya_layer_task
from .misc.livestocks import generate_livestocks_layer_task
from .misc.pm25 import generate_pm25_layer_task, run_pm25_request
from .misc.rwi import generate_rwi_layer_task, run_rwi_request
from .misc.viirs_nightlights import (
    generate_viirs_nightlights_layer_task,
    run_viirs_nightlights_request,
)
from .misc.vcf_forest import generate_vcf_forest_layer_task, run_vcf_forest_request
from .misc.secc_consumption import (
    generate_secc_consumption_layer_task,
    run_secc_consumption_request,
)
from .misc.economic_census import (
    generate_economic_census_layer_task,
    run_economic_census_request,
)
from .misc.abp_block_scorecard import (
    generate_abp_block_scorecard_layer_task,
    run_abp_block_scorecard_request,
)
from .misc.abp_block_trajectory import (
    generate_abp_block_trajectory_layer_task,
    run_abp_block_trajectory_request,
)
from .misc.abp_district_profile import (
    generate_abp_district_profile_layer_task,
    run_abp_district_profile_request,
)
from .misc.digital_elevation_model import generate_dem_layer
from .misc.canal_layer import canal_vector
from .STAC_specs.stac_collection import generate_stac_collection_task
from .farm_boundaries.farm_boundary import (
    build_farm_boundary_map,
    update_existing_parquet,
)
from .forest_fire.forest_fire_local_compute import generate_forest_fire_local
from .hazards.drought_sensitivity.drought_rt_re_vector_local import (
    drought_rt_re_vector_local,
)
from .hazards.forestfire_sensitivity.forest_fire_rt_re_vector_local import (
    forest_fire_rt_re_vector_local,
)
from .hazards.rainfall_sensitivity.rainfall_rt_re_vector_local import (
    rainfall_rt_re_vector_local,
)
from .hazards.high_wind_sensitivity.high_wind_rt_re_vector_local import (
    high_wind_rt_re_vector_local,
)


@api_security_check(allowed_methods="POST")
@schema(None)
def generate_farm_boundaries(request):
    print("Inside generate_farm_boundaries API.")
    try:
        state = request.data.get("state", "").lower().strip()
        district = request.data.get("district", "").lower().strip()
        block = request.data.get("block", "").lower().strip()
        start_year = request.data.get("start_year")
        end_year = request.data.get("end_year")
        update = request.data.get("update", False)
        update_type = request.data.get("update_type", "")

        if not all([state, district, block]):
            return Response(
                {"Error": "state, district, block are required."},
                status=status.HTTP_400_BAD_REQUEST,
            )
        if not update:
            build_farm_boundary_map.apply_async(
                kwargs={
                    "state": state,
                    "district": district,
                    "block": block,
                    "start_year": start_year,
                    "end_year": end_year,
                },
                queue="nrm",
            )
        else:
            update_existing_parquet.apply_async(
                kwargs={
                    "state": state,
                    "district": district,
                    "block": block,
                    "update_type": update_type,
                    "start_year": start_year,
                    "end_year": end_year,
                },
                queue="nrm",
            )

        msg = f"Farm boundary pipeline initiated for {start_year} to {end_year}"

        return Response({"Success": msg}, status=status.HTTP_200_OK)
    except Exception as e:
        print("Exception in generate_farm_boundaries api :: ", e)
        return Response(
            {"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR
        )


logger = logging.getLogger(__name__)


class HeavyWorkerUnavailable(RuntimeError):
    """Raised when a heavy-queue endpoint is called without a heavy worker."""


def _heavy_queue():
    """Queue for long, serialized tasks; raises when no heavy worker runs here.

    The heavy worker (celery-heavy) only exists on deployments started with
    compose.sh --gpu. Queueing to it elsewhere would leave the task waiting
    forever, so fail fast with an explanation instead.
    """
    if not getattr(settings, "HEAVY_WORKER_ENABLED", False):
        raise HeavyWorkerUnavailable(
            "This endpoint runs on the serialized heavy worker "
            "(celery-heavy), which is not enabled on this deployment. Start "
            "the stack with './installation/docker/compose.sh --gpu up -d' on "
            "a machine that runs long local-compute jobs, or set "
            "HEAVY_WORKER_ENABLED=True in .env.core-stack-docker."
        )
    return getattr(settings, "HEAVY_TASK_QUEUE", "heavy")


def _get_pan_india_flag(request):
    value = request.data.get(
        "pan_india",
        request.data.get(
            "pan-india",
            request.data.get("panIndia", False),
        ),
    )
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in {"1", "true", "yes", "y"}


def _has_any_payload_field(request, fields):
    return any(field in request.data for field in fields)


PAN_INDIA_PAYLOAD_FIELDS = ("pan_india", "pan-india", "panIndia")
PAN_INDIA_LOCATION_FIELDS = ("state", "district", "block", "tehsil", "year")


def _resolve_computing_admin_names(
    state=None,
    district=None,
    block=None,
    *,
    source="soi",
    lowercase=False,
):
    """Canonicalize fuzzy/misspelled admin names or infer missing parents via fuzzy_search."""
    st = str(state).strip() if state is not None and str(state).strip() else None
    dt = str(district).strip() if district is not None and str(district).strip() else None
    bl = str(block).strip() if block is not None and str(block).strip() else None
    if st or dt or bl:
        try:
            from utilities.fuzzy_search import resolve_admin_hierarchy_fuzzy

            res = resolve_admin_hierarchy_fuzzy(
                state=st,
                district=dt,
                tehsil=bl,
                source=source,
            )
            if res.get("resolved"):
                st = res.get("state") or st
                dt = res.get("district") or dt
                bl = res.get("tehsil") or bl
        except Exception:
            pass
    if lowercase:
        return (
            st.lower() if st else st,
            dt.lower() if dt else dt,
            bl.lower() if bl else bl,
        )
    return st, dt, bl


@api_security_check(allowed_methods="POST")
@schema(None)
@sync_layer_generation_if_enabled
def generate_admin_boundary(request):
    logger.info("Inside generate_block_layer API.")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        gee_account_id = request.data.get("gee_account_id")
        generate_tehsil_shape_file_data.apply_async(
            args=[state, district, block, gee_account_id], queue="nrm"
        )
        return Response(
            {"Success": "Successfully initiated"}, status=status.HTTP_200_OK
        )
    except Exception as e:
        logger.exception("Exception in generate_block_layer api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_security_check(allowed_methods="POST")
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def generate_nrega_layer(request):
    logger.info("Inside generate_nrega_layer API.")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        gee_account_id = request.data.get("gee_account_id")
        compute = _get_compute_mode(request)
        task = _select_compute_task(
            compute,
            clip_nrega_district_block,
            generate_nrega_data_local_task,
        )
        task.apply_async(
            kwargs={
                "state": state,
                "district": district,
                "block": block,
                "gee_account_id": gee_account_id,
            },
            queue="nrm",
        )
        return Response(
            {"Success": "Successfully initiated"}, status=status.HTTP_200_OK
        )
    except Exception as e:
        logger.exception("Exception in generate_nrega_layer api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def generate_drainage_layer(request):
    logger.info("Inside generate_drainage_layer API.")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        gee_account_id = request.data.get("gee_account_id")
        compute = _get_compute_mode(request)
        task = _select_compute_task(
            compute,
            clip_drainage_lines_gee_task,
            clip_drainage_lines_local_task,
        )
        task.apply_async(
            kwargs={
                "state": state,
                "district": district,
                "block": block,
                "gee_account_id": gee_account_id,
            },
            queue="nrm",
        )
        return Response(
            {"Success": "Successfully initiated"}, status=status.HTTP_200_OK
        )
    except ValueError as e:
        logger.warning("Invalid request in generate_drainage_layer api: %s", e)
        return Response({"Exception": str(e)}, status=status.HTTP_400_BAD_REQUEST)
    except Exception as e:
        logger.exception("Exception in generate_drainage_layer api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
def create_workspace(request):
    logger.info("Inside create_workspace API.")
    try:
        workspace = request.data.get("workspace_name")
        logger.info("workspace: %s", workspace)
        geo = Geoserver()
        response = geo.create_workspace(workspace)
        logger.info("Response: %s", response)
        return Response({"Success": response}, status=status.HTTP_201_CREATED)
    except Exception as e:
        logger.exception("Exception in create_workspace api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
def delete_layer(request):
    logger.info("Inside delete_layer API.")
    try:
        workspace = request.data.get("workspace")
        layer_name = request.data.get("layer_name")
        geo = Geoserver()
        response = geo.delete_layer(layer_name, workspace)
        logger.info("Response: %s", response)
        return Response({"Success": response}, status=status.HTTP_200_OK)
    except Exception as e:
        logger.exception("Exception in delete_layer api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


# Lowercased SOI names, e.g. "k.v.v.b. puram", "atmakur(m)", "lahul & spiti",
# or already formatted ("west_champaran"). Starting with a letter or digit
# means a name can never be "." or "..".
LOCATION_NAME = re.compile(r"[a-z0-9][a-z0-9 ._&()-]*")


def _location_path_error(**names):
    """Location names become folder and file names, so only allow name characters."""
    for field, value in names.items():
        if not LOCATION_NAME.fullmatch(value):
            return Response(
                {
                    "error": f"{field} may only contain letters, digits, spaces"
                    " and . _ & ( ) -"
                },
                status=status.HTTP_400_BAD_REQUEST,
            )
    return None


@api_view(["POST"])
@schema(None)
def upload_kml(request):
    logger.info("Inside upload_kml API.")
    try:
        req_body = request.POST.dict()
        state = req_body.get("state").lower()
        district = req_body.get("district").lower()
        block = req_body.get("block").lower()
        if error := _location_path_error(state=state, district=district, block=block):
            return error
        kml_file = request.FILES["file"]

        fs = FileSystemStorage(KML_PATH)
        filename = fs.save(kml_file.name, kml_file)

        kml_to_shp(state, district, block, KML_PATH + filename)

        return Response(
            {"Success": "Successfully uploaded"}, status=status.HTTP_201_CREATED
        )
    except Exception as e:
        logger.exception("Exception in upload_kml api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_security_check(allowed_methods="POST")
@schema(None)
@sync_layer_generation_if_enabled
def generate_mws_layer(request):
    logger.info("Inside generate_mws_layer")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
        )
        gee_account_id = request.data.get("gee_account_id")
        mws_layer.apply_async(
            args=[state, district, block, gee_account_id], queue="nrm"
        )
        return Response(
            {"Success": "Successfully initiated"}, status=status.HTTP_200_OK
        )
    except Exception as e:
        logger.exception("Exception in generate_mws_layer api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_security_check(allowed_methods="POST")
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def generate_fortnightly_hydrology(request):
    logger.info("Inside generate_fortnightly_hydrology")
    try:
        return _generate_tehsil_hydrology(request, is_annual=False)
    except ValueError as e:
        logger.warning("Invalid request in generate_fortnightly_hydrology api: %s", e)
        return Response({"Exception": str(e)}, status=status.HTTP_400_BAD_REQUEST)
    except Exception as e:
        logger.exception("Exception in generate_fortnightly_hydrology api")
        return Response(
            {"Exception": str(e)},
            status=status.HTTP_500_INTERNAL_SERVER_ERROR,
        )


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def generate_annual_hydrology(request):
    logger.info("Inside generate_annual_hydrology")
    try:
        return _generate_tehsil_hydrology(request, is_annual=True)
    except ValueError as e:
        logger.warning("Invalid request in generate_annual_hydrology api: %s", e)
        return Response({"Exception": str(e)}, status=status.HTTP_400_BAD_REQUEST)
    except Exception as e:
        logger.exception("Exception in generate_annual_hydrology api")
        return Response(
            {"Exception": str(e)},
            status=status.HTTP_500_INTERNAL_SERVER_ERROR,
        )


def _generate_tehsil_hydrology(request, is_annual):
    compute = _get_compute_mode(request)
    if _has_any_payload_field(request, PAN_INDIA_PAYLOAD_FIELDS):
        raise ValueError(
            "Do not pass pan_india to the tehsil hydrology API. "
            "Use /api/v1/pan-india/hydrology_fortnightly/ or "
            "/api/v1/pan-india/hydrology_annual/ for Pan-India generation."
        )

    state, district, block = _resolve_computing_admin_names(
        request.data.get("state"),
        request.data.get("district"),
        request.data.get("block") or request.data.get("tehsil"),
    )
    if not all([state, district, block]):
        raise ValueError("state, district, and block are required")

    if request.data.get("start_year") is None or request.data.get("end_year") is None:
        raise ValueError("start_year and end_year are required")
    start_year = int(request.data.get("start_year"))
    end_year = int(request.data.get("end_year"))
    if end_year < start_year:
        raise ValueError("end_year must be greater than or equal to start_year")

    if compute == "gee":
        task = generate_hydrology_gee_task.apply_async(
            kwargs={
                "state": state,
                "district": district,
                "block": block,
                "start_year": start_year,
                "end_year": end_year,
                "gee_account_id": request.data.get("gee_account_id"),
                "is_annual": is_annual,
            },
            queue="nrm",
        )
        source = "gee"
        success = "hydrology GEE task initiated"
    else:
        if start_year != 2017:
            raise ValueError(
                "Local hydrology clipping must start from start_year=2017 because "
                "the fortnightly cadence and cumulative G are anchored at 2017-07-01"
            )
        overwrite = parse_bool(request.data.get("overwrite", False))
        # A tehsil layer already cut from the current base layers is not queued again
        # unless overwrite is asked.
        if not overwrite:
            done = tehsil_layer_already_done(
                state=state, district=district, block=block, start_year=start_year,
                end_year=end_year, is_annual=is_annual,
            )
            if done:
                hydrology_records.log_already_done(
                    what="hydrology_tehsil", key=done["layer_name"], record_path=done["record"],
                    created=done["created"], source="api",
                )
                return Response(done, status=status.HTTP_200_OK)
        _ensure_local_hydrology_base_layers(start_year, end_year, is_annual)
        task = generate_hydrology_local_task.apply_async(
            kwargs={
                "state": state,
                "district": district,
                "block": block,
                "start_year": start_year,
                "end_year": end_year,
                "is_annual": is_annual,
                "pan_india": False,
                "overwrite": overwrite,
            },
            queue="nrm",
        )
        source = "base_layer_clip"
        success = "hydrology clipping task initiated"

    return Response(
        {
            "Success": success,
            "task_id": task.id,
            "compute": compute,
            "scope": "tehsil",
            "source": source,
            "start_year": start_year,
            "end_year": end_year,
            "is_annual": bool(is_annual),
        },
        status=status.HTTP_200_OK,
    )


def _ensure_local_hydrology_base_layers(start_year, end_year, is_annual):
    missing_layers = missing_hydrology_base_layers(
        start_year=start_year,
        end_year=end_year,
        is_annual=is_annual,
    )
    if not missing_layers:
        return

    period = "annual" if is_annual else "fortnightly"
    endpoint = (
        "/api/v1/pan-india/hydrology_annual/"
        if is_annual
        else "/api/v1/pan-india/hydrology_fortnightly/"
    )
    missing_summary = ", ".join(
        f"{layer['year_key']} ({layer.get('reason', 'missing')})" for layer in missing_layers
    )
    raise ValueError(
        f"Missing or out-of-date Pan-India hydrology {period} base layer(s) for "
        f"requested year(s): {missing_summary}. Generate them first "
        f"using {endpoint}; Celery task was not queued."
    )


def _generate_pan_india_hydrology_base_layer(request, is_annual):
    compute = _get_compute_mode(request, default="local")
    if compute != "local":
        raise ValueError("Pan-India hydrology generation supports compute='local' only")
    if _has_any_payload_field(request, PAN_INDIA_PAYLOAD_FIELDS):
        raise ValueError(
            "Do not pass pan_india to the Pan-India hydrology API; "
            "the /api/v1/pan-india/ route already defines the scope."
        )
    forbidden_fields = [
        field for field in PAN_INDIA_LOCATION_FIELDS if field in request.data
    ]
    if forbidden_fields:
        raise ValueError(
            "Pan-India hydrology API accepts only compute, start_year, "
            "end_year, and overwrite; do not pass "
            f"{', '.join(forbidden_fields)}"
        )

    if request.data.get("start_year") is None or request.data.get("end_year") is None:
        raise ValueError("start_year and end_year are required")
    start_year = int(request.data.get("start_year"))
    end_year = int(request.data.get("end_year"))
    if end_year <= start_year:
        raise ValueError("end_year must be greater than start_year")
    if end_year != start_year + 1:
        raise ValueError(
            "Hydrology base-layer generation supports one hydrological year "
            "at a time; use end_year=start_year+1"
        )
    overwrite = parse_bool(request.data.get("overwrite", False))
    # A base layer already built from the current runoff is not queued again unless
    # overwrite is asked.
    if not overwrite:
        done = base_layer_already_done(
            start_year=start_year, end_year=end_year, is_annual=is_annual
        )
        if done:
            hydrology_records.log_already_done(
                what=f"hydrology_base_layer_{'annual' if is_annual else 'fortnightly'}",
                key=done["year_key"], record_path=done["record"],
                created=done["created"], source="api",
            )
            return Response(done, status=status.HTTP_200_OK)
    task = generate_hydrology_base_layer_task.apply_async(
        kwargs={
            "start_year": start_year,
            "end_year": end_year,
            "is_annual": is_annual,
            "overwrite": overwrite,
        },
        queue=_heavy_queue(),
    )
    return Response(
        {
            "Success": "Pan-India hydrology task initiated",
            "task_id": task.id,
            "compute": compute,
            "scope": "pan_india",
            "start_year": start_year,
            "end_year": end_year,
            "year_key": f"{start_year}_{end_year}",
            "is_annual": bool(is_annual),
        },
        status=status.HTTP_200_OK,
    )


@api_view(["POST"])
@schema(None)
def generate_pan_india_fortnightly_hydrology(request):
    logger.info("Inside generate_pan_india_fortnightly_hydrology")
    try:
        return _generate_pan_india_hydrology_base_layer(request, is_annual=False)
    except HeavyWorkerUnavailable as e:
        logger.warning(
            "Heavy worker unavailable in generate_pan_india_fortnightly_hydrology api: %s",
            e,
        )
        return Response(
            {"Exception": str(e)},
            status=status.HTTP_503_SERVICE_UNAVAILABLE,
        )
    except ValueError as e:
        logger.warning(
            "Invalid request in generate_pan_india_fortnightly_hydrology api: %s", e
        )
        return Response({"Exception": str(e)}, status=status.HTTP_400_BAD_REQUEST)
    except Exception as e:
        logger.exception("Exception in generate_pan_india_fortnightly_hydrology api")
        return Response(
            {"Exception": str(e)},
            status=status.HTTP_500_INTERNAL_SERVER_ERROR,
        )


@api_view(["POST"])
@schema(None)
def generate_pan_india_annual_hydrology(request):
    logger.info("Inside generate_pan_india_annual_hydrology")
    try:
        return _generate_pan_india_hydrology_base_layer(request, is_annual=True)
    except HeavyWorkerUnavailable as e:
        logger.warning(
            "Heavy worker unavailable in generate_pan_india_annual_hydrology api: %s", e
        )
        return Response(
            {"Exception": str(e)},
            status=status.HTTP_503_SERVICE_UNAVAILABLE,
        )
    except ValueError as e:
        logger.warning(
            "Invalid request in generate_pan_india_annual_hydrology api: %s", e
        )
        return Response({"Exception": str(e)}, status=status.HTTP_400_BAD_REQUEST)
    except Exception as e:
        logger.exception("Exception in generate_pan_india_annual_hydrology api")
        return Response(
            {"Exception": str(e)},
            status=status.HTTP_500_INTERNAL_SERVER_ERROR,
        )


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries(default_compute="local")
def generate_runoff_gpu(request):
    try:
        compute = _get_compute_mode(request, default="local")
        if compute != "local":
            raise ValueError("runoff_gpu currently supports compute='local' only")

        state_r, district_r, tehsil_r = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("tehsil") or request.data.get("block"),
            lowercase=False,
        )
        pan_india = _get_pan_india_flag(request)
        overwrite = parse_bool(request.data.get("overwrite", False))
        request_kwargs = {
            "state": state_r,
            "district": district_r,
            "tehsil": tehsil_r,
            "pan_india": pan_india,
            "start_date": request.data.get("start_date"),
            "end_date": request.data.get("end_date"),
            "start_year": request.data.get("start_year"),
            "end_year": request.data.get("end_year"),
        }
        # Runoff already made by the current method from the current inputs is not queued
        # again unless overwrite is asked.
        if not overwrite:
            done = runoff_already_done(**request_kwargs)
            if done:
                hydrology_records.log_already_done(
                    what="runoff_gpu", key=done["annual_key"], record_path=done["record"],
                    created=done["created"], source="api",
                )
                return Response(done, status=status.HTTP_200_OK)
        task = generate_runoff_gpu_task.apply_async(
            kwargs={**request_kwargs, "overwrite": overwrite},
            queue=_heavy_queue(),
        )
        return Response(
            {
                "Success": "runoff_gpu task initiated",
                "task_id": task.id,
            },
            status=status.HTTP_200_OK,
        )
    except HeavyWorkerUnavailable as e:
        logger.warning("Heavy worker unavailable in generate_runoff_gpu api: %s", e)
        return Response(
            {"Exception": str(e)},
            status=status.HTTP_503_SERVICE_UNAVAILABLE,
        )
    except ValueError as e:
        logger.warning("Invalid request in generate_runoff_gpu api: %s", e)
        return Response({"Exception": str(e)}, status=status.HTTP_400_BAD_REQUEST)
    except Exception as e:
        logger.exception("Exception in generate_runoff_gpu api")
        return Response(
            {"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR
        )


@api_view(["POST"])
@schema(None)
def et_download(request):
    try:
        compute = _get_compute_mode(request, default="local")
        if compute != "local":
            raise ValueError("et_download currently supports compute='local' only")

        pan_india = _get_pan_india_flag(request)
        task = et_download_task.apply_async(
            kwargs={
                "pan_india": pan_india,
                "start_date": request.data.get("start_date"),
                "end_date": request.data.get("end_date"),
                "start_year": request.data.get("start_year"),
                "end_year": request.data.get("end_year"),
                "overwrite": parse_bool(request.data.get("overwrite", False)),
                "patch_fill": request.data.get("patch_fill", True),
            },
            queue=_heavy_queue(),
        )
        return Response(
            {
                "Success": "et_download task initiated",
                "task_id": task.id,
            },
            status=status.HTTP_200_OK,
        )
    except HeavyWorkerUnavailable as e:
        logger.warning("Heavy worker unavailable in et_download api: %s", e)
        return Response(
            {"Exception": str(e)},
            status=status.HTTP_503_SERVICE_UNAVAILABLE,
        )
    except ValueError as e:
        logger.warning("Invalid request in et_download api: %s", e)
        return Response({"Exception": str(e)}, status=status.HTTP_400_BAD_REQUEST)
    except Exception as e:
        logger.exception("Exception in et_download api")
        return Response(
            {"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR
        )


@api_view(["POST"])
@schema(None)
@sync_layer_generation_if_enabled
def lulc_for_tehsil(request):
    logger.info("Inside lulc_v3 api.")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        start_year = request.data.get("start_year")
        end_year = request.data.get("end_year")
        gee_account_id = request.data.get("gee_account_id")
        version = request.data.get("version")
        if version == "v2":
            generate_lulc_v2_tehsil.apply_async(
                args=[state, district, block, start_year, end_year, gee_account_id],
                queue="nrm",
            )
            return Response(
                {"Success": "generate_lulc_v2_tehsil task initiated"},
                status=status.HTTP_200_OK,
            )
        else:
            generate_lulc_v3_tehsil.apply_async(
                args=[state, district, block, start_year, end_year, gee_account_id],
                queue="nrm",
            )
            return Response(
                {"Success": "generate_lulc_v3_tehsil task initiated"},
                status=status.HTTP_200_OK,
            )
    except Exception as e:
        logger.exception("Exception in lulc_for_tehsil api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@sync_layer_generation_if_enabled
def lulc_v2_river_basin(request):
    """
        To generate LULC v2 layers on river basin.
    Args:
        request:
            basin_object_id: object id of river basin (from "projects/corestack-datasets/assets/datasets/CGWB_basin" dataset)
            start_year: start year for layer generation
            end_year: end year for layer generation
    Returns:
        Response: Success/Exception
    """
    logger.info("Inside lulc_v2_river_basin")
    try:
        basin_object_id = request.data.get("basin_object_id")
        start_year = request.data.get("start_year")
        end_year = request.data.get("end_year")
        lulc_river_basin_v2.apply_async(
            args=[basin_object_id, start_year, end_year], queue="nrm"
        )
        return Response({"Success": "lulc_v2_river_basin"}, status=status.HTTP_200_OK)
    except Exception as e:
        logger.exception("Exception in lulc_v2_river_basin api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@sync_layer_generation_if_enabled
def lulc_v3_river_basin(request):
    """
        To generate LULC v3 layers on river basin.
    Args:
        request:
            basin_object_id: object id of river basin (from "projects/corestack-datasets/assets/datasets/CGWB_basin" dataset)
            start_year: start year for layer generation
            end_year: end year for layer generation
    Returns:
        Response: Success/Exception
    """
    logger.info("Inside lulc_v3_river_basin")
    try:
        basin_object_id = request.data.get("basin_object_id")
        start_year = request.data.get("start_year")
        end_year = request.data.get("end_year")
        gee_account_id = request.data.get("gee_account_id")
        lulc_river_basin_v3.apply_async(
            args=[basin_object_id, start_year, end_year, gee_account_id], queue="nrm"
        )
        return Response({"Success": "lulc_v3_river_basin"}, status=status.HTTP_200_OK)
    except Exception as e:
        logger.exception("Exception in lulc_v3_river_basin api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def lulc_clip(request):
    logger.info("Inside lulc_clip api.")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        start_year = request.data.get("start_year")
        end_year = request.data.get("end_year")
        gee_account_id = request.data.get("gee_account_id")
        compute = _get_compute_mode(request)
        task = _select_compute_task(
            compute,
            clip_lulc_gee_task,
            clip_lulc_local_task,
        )
        task.apply_async(
            args=[state, district, block, start_year, end_year, gee_account_id],
            queue="nrm",
        )
        return Response(
            {"Success": "LULC v3 task initiated"}, status=status.HTTP_200_OK
        )
    except ValueError as e:
        logger.warning("Invalid request in lulc_clip api: %s", e)
        return Response({"Exception": str(e)}, status=status.HTTP_400_BAD_REQUEST)
    except Exception as e:
        logger.exception("Exception in lulc_clip api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def lulc_vector(request):
    logger.info("Inside lulc_vector")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        start_year = request.data.get("start_year")
        end_year = request.data.get("end_year")
        gee_account_id = request.data.get("gee_account_id")
        compute = _get_compute_mode(request)
        task = _select_compute_task(
            compute,
            vectorise_lulc_gee_task,
            vectorise_lulc_local_task,
        )
        task.apply_async(
            args=[state, district, block, start_year, end_year, gee_account_id],
            queue="nrm",
        )
        return Response(
            {"Success": "lulc_vector task initiated"},
            status=status.HTTP_200_OK,
        )
    except ValueError as e:
        logger.warning("Invalid request in lulc_vector api: %s", e)
        return Response({"Exception": str(e)}, status=status.HTTP_400_BAD_REQUEST)
    except Exception as e:
        logger.exception("Exception in lulc_vector api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
def get_gee_layer(request):
    logger.info("Inside get_gee_layer")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        response = download_gee_layer(state, district, block)

        return Response({"Success": response}, status=status.HTTP_200_OK)
    except Exception as e:
        logger.exception("Exception in get_gee_layer api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def generate_ci_layer(request):
    logger.info("Inside generate_cropping_intensity_layer")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
        )
        start_year = request.data.get("start_year")
        end_year = request.data.get("end_year")
        gee_account_id = request.data.get("gee_account_id")
        compute = _get_compute_mode(request)
        task = _select_compute_task(
            compute,
            generate_cropping_intensity,
            generate_cropping_intensity_local_task,
        )
        task.apply_async(
            kwargs={
                "state": state,
                "district": district,
                "block": block,
                "start_year": start_year,
                "end_year": end_year,
                "gee_account_id": gee_account_id,
            },
            queue="nrm",
        )
        return Response(
            {"Success": "Cropping Intensity task initiated"},
            status=status.HTTP_200_OK,
        )
    except ValueError as e:
        logger.warning(
            "Invalid request in generate_cropping_intensity_layer api: %s", e
        )
        return Response({"Exception": str(e)}, status=status.HTTP_400_BAD_REQUEST)
    except Exception as e:
        logger.exception("Exception in generate_cropping_intensity_layer api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def generate_swb(request):
    logger.info("Inside generate_swf")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
        )
        roi = request.data.get("roi")
        roi_path = request.data.get("roi_path")
        asset_suffix = request.data.get("asset_suffix")
        start_year = request.data.get("start_year")
        end_year = request.data.get("end_year")
        gee_account_id = request.data.get("gee_account_id")
        compute = _get_compute_mode(request)
        task = _select_compute_task(
            compute,
            generate_swb_gee_task,
            generate_swb_local_task,
        )
        task_kwargs = {
            "state": state,
            "district": district,
            "block": block,
            "start_year": start_year,
            "end_year": end_year,
            "gee_account_id": gee_account_id,
        }
        if compute == "local":
            task_kwargs.update(
                {
                    "roi": roi,
                    "roi_path": roi_path,
                    "asset_suffix": asset_suffix,
                }
            )
        task.apply_async(kwargs=task_kwargs, queue="nrm")
        return Response(
            {"Success": "Generate swb task initiated"}, status=status.HTTP_200_OK
        )
    except ValueError as e:
        logger.warning("Invalid request in generate_swf api: %s", e)
        return Response({"Exception": str(e)}, status=status.HTTP_400_BAD_REQUEST)
    except Exception as e:
        logger.exception("Exception in generate_swf api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def generate_drought_layer(request):
    logger.info("Inside generate_drought_layer")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
        )
        start_year = request.data.get("start_year")
        end_year = request.data.get("end_year")
        gee_account_id = request.data.get("gee_account_id")
        compute = _get_compute_mode(request)
        if compute == "local":
            if not all([state, district, block]):
                raise ValueError("state, district, and block are required")
            missing = missing_drought_mws_layers(start_year, end_year)
            if missing:
                raise ValueError(
                    "Missing pan-India drought MWS layer(s) for "
                    f"{', '.join(map(str, missing))}. Make them first with "
                    "utilities/scripts/generate_drought_layer.py --stages mws; "
                    "Celery task was not queued."
                )
        task = _select_compute_task(compute, calculate_drought, calculate_drought_local)
        task.apply_async(
            kwargs={
                "state": state,
                "district": district,
                "block": block,
                "start_year": start_year,
                "end_year": end_year,
                "gee_account_id": gee_account_id,
            },
            queue="nrm",
        )
        return Response(
            {"Success": "generate_drought_layer task initiated"},
            status=status.HTTP_200_OK,
        )
    except (ValueError, FileNotFoundError) as e:
        logger.warning("Invalid request in generate_drought_layer api: %s", e)
        return Response({"Exception": str(e)}, status=status.HTTP_400_BAD_REQUEST)
    except Exception as e:
        logger.exception("Exception in generate_drought_layer api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


def _payload_list(value):
    """A list from a JSON list or a comma-separated string; None when not given."""
    if value in (None, "", []):
        return None
    if isinstance(value, (list, tuple)):
        return [str(v).strip().lower() for v in value if str(v).strip()]
    return [v.strip().lower() for v in str(value).split(",") if v.strip()]


def _payload_flag(value):
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in {"1", "true", "yes", "y"}


def _check_pan_india_drought_payload(request, name):
    compute = _get_compute_mode(request, default="local")
    if compute != "local":
        raise ValueError(f"{name} supports compute='local' only")
    if _has_any_payload_field(request, PAN_INDIA_PAYLOAD_FIELDS):
        raise ValueError(
            f"Do not pass pan_india to the {name} API; the /api/v1/pan-india/ route already defines the scope."
        )
    forbidden_fields = [
        field for field in PAN_INDIA_LOCATION_FIELDS if field in request.data
    ]
    if forbidden_fields:
        raise ValueError(
            f"The {name} API is pan-India; do not pass {', '.join(forbidden_fields)}"
        )
    return compute


@api_view(["POST"])
@schema(None)
def download_pan_india_drought_inputs(request):
    logger.info("Inside download_pan_india_drought_inputs")
    try:
        compute = _check_pan_india_drought_payload(request, "drought input download")
        products = _payload_list(request.data.get("products"))
        if products:
            unknown = sorted(set(products) - set(DROUGHT_INPUT_PRODUCTS))
            if unknown:
                raise ValueError(
                    f"unknown product(s): {', '.join(unknown)}; available: {', '.join(DROUGHT_INPUT_PRODUCTS)}"
                )
        end_year = request.data.get("end_year")
        end_year = int(end_year) if end_year not in (None, "") else None
        dry_run = _payload_flag(request.data.get("dry_run", False))
        queue = _heavy_queue()
        if drought_download_in_progress():
            return Response(
                {
                    "Exception": "A drought input download is already running; wait for it to finish."
                },
                status=status.HTTP_409_CONFLICT,
            )
        message = None if dry_run else drought_inputs_not_writable()
        if message:
            return Response(
                {"Exception": message}, status=status.HTTP_500_INTERNAL_SERVER_ERROR
            )
        task = download_drought_inputs_task.apply_async(
            kwargs={"products": products, "end_year": end_year, "dry_run": dry_run},
            queue=queue,
        )
        return Response(
            {
                "Success": "Pan-India drought input download initiated",
                "task_id": task.id,
                "compute": compute,
                "scope": "pan_india",
                "products": products or list(DROUGHT_INPUT_PRODUCTS),
                "end_year": end_year,
                "dry_run": dry_run,
            },
            status=status.HTTP_200_OK,
        )
    except HeavyWorkerUnavailable as e:
        logger.warning(
            "Heavy worker unavailable in download_pan_india_drought_inputs api: %s", e
        )
        return Response(
            {"Exception": str(e)}, status=status.HTTP_503_SERVICE_UNAVAILABLE
        )
    except ValueError as e:
        logger.warning(
            "Invalid request in download_pan_india_drought_inputs api: %s", e
        )
        return Response({"Exception": str(e)}, status=status.HTTP_400_BAD_REQUEST)
    except Exception as e:
        logger.exception("Exception in download_pan_india_drought_inputs api")
        return Response(
            {"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR
        )


@api_view(["POST"])
@schema(None)
def generate_pan_india_drought(request):
    logger.info("Inside generate_pan_india_drought")
    try:
        compute = _check_pan_india_drought_payload(request, "pan-India drought")
        start_year = request.data.get("start_year")
        end_year = request.data.get("end_year")
        start_year = (
            int(start_year) if start_year not in (None, "") else DROUGHT_FIRST_SEASON
        )
        end_year = (
            int(end_year) if end_year not in (None, "") else datetime.date.today().year
        )
        if start_year < DROUGHT_FIRST_SEASON:
            raise ValueError(f"start_year must be {DROUGHT_FIRST_SEASON} or later")
        if end_year < start_year:
            raise ValueError("end_year must be greater than or equal to start_year")
        stages = _payload_list(request.data.get("stages"))
        stages = drought_stage_list(stages) if stages else list(DROUGHT_STAGES)
        rerun_stages = _payload_list(request.data.get("rerun_stages"))
        rerun_stages = drought_stage_list(rerun_stages) if rerun_stages else []
        if set(rerun_stages) - set(stages):
            raise ValueError("rerun_stages must be among the stages run")
        queue = _heavy_queue()

        paths = DroughtPaths.build()
        if drought_run_in_progress(paths):
            return Response(
                {
                    "Exception": "A pan-India drought run is already going; wait for it to finish."
                },
                status=status.HTTP_409_CONFLICT,
            )
        message = drought_not_writable(paths.base)
        if message:
            return Response(
                {"Exception": message}, status=status.HTTP_500_INTERNAL_SERVER_ERROR
            )
        seasons = list(range(start_year, end_year + 1))
        drought_status._listdir.cache_clear()  # see the input folders as they are now
        ready = [
            s
            for s in seasons
            if any(drought_status.stage_can_run(paths, stage, s) for stage in stages)
        ]
        waiting = {
            season: detail
            for season, state, detail in drought_status.season_states(paths, seasons)
            if season not in ready
        }
        if not ready:
            raise ValueError(
                "No requested season has its inputs yet; Celery task was not queued. "
                + "; ".join(f"{season}: {detail}" for season, detail in waiting.items())
            )
        task = generate_drought_pan_india_task.apply_async(
            kwargs={"seasons": ready, "stages": stages, "rerun_stages": rerun_stages},
            queue=queue,
        )
        return Response(
            {
                "Success": "Pan-India drought layer task initiated",
                "task_id": task.id,
                "compute": compute,
                "scope": "pan_india",
                "seasons": ready,
                "waiting": waiting,
                "stages": stages,
                "rerun_stages": rerun_stages,
            },
            status=status.HTTP_200_OK,
        )
    except HeavyWorkerUnavailable as e:
        logger.warning(
            "Heavy worker unavailable in generate_pan_india_drought api: %s", e
        )
        return Response(
            {"Exception": str(e)}, status=status.HTTP_503_SERVICE_UNAVAILABLE
        )
    except ValueError as e:
        logger.warning("Invalid request in generate_pan_india_drought api: %s", e)
        return Response({"Exception": str(e)}, status=status.HTTP_400_BAD_REQUEST)
    except Exception as e:
        logger.exception("Exception in generate_pan_india_drought api")
        return Response(
            {"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR
        )


def _data_dir_payload(request, field, default):
    """A folder from the payload, relative to DATA_DIR or absolute inside it; default when not given."""
    value = request.data.get(field)
    if value in (None, ""):
        return default
    path = Path(str(value)).expanduser()
    if not path.is_absolute():
        path = CONFIG_DATA_DIR / path
    path = path.resolve()
    if path != CONFIG_DATA_DIR and CONFIG_DATA_DIR not in path.parents:
        raise ValueError(f"{field} must be a folder inside {CONFIG_DATA_DIR}")
    return path


def _temporal_correction_request(request):
    """(compute, input_dir, output_dir, workers) from a temporal-correction request."""
    compute = _check_pan_india_drought_payload(request, "LULC temporal correction")
    input_dir = _data_dir_payload(request, "input_dir", LULC_TEMPORAL_CORRECTION_INPUT_DIR)
    output_dir = _data_dir_payload(request, "output_dir", LULC_TEMPORAL_CORRECTION_OUTPUT_DIR)
    temporal_correction.check_folders(input_dir, output_dir)
    workers = request.data.get("workers")
    workers = int(workers) if workers not in (None, "") else temporal_correction.DEFAULT_WORKERS
    max_workers = os.cpu_count() or 1
    if not 1 <= workers <= max_workers:
        raise ValueError(f"workers must be between 1 and {max_workers}")
    return compute, input_dir, output_dir, workers


def _temporal_correction_busy(output_dir):
    if temporal_correction.run_in_progress(output_dir):
        return Response(
            {"Exception": f"A temporal-correction run is already writing into {output_dir}; wait for it to finish."},
            status=status.HTTP_409_CONFLICT,
        )
    return None


@api_view(["POST"])
@schema(None)
def generate_pan_india_lulc_temporal_correction_six_year(request):
    """Correct six raw LULC v4 years as one window (years Y..Y+4 final, Y+5 provisional).

    Payload (all optional): start_year (default: the earliest input year), input_dir and
    output_dir (inside DATA_DIR; default: the config.yaml folders), workers (default 6),
    overwrite (needed when the output folder already holds any of the six years).
    """
    logger.info("Inside generate_pan_india_lulc_temporal_correction_six_year")
    try:
        compute, input_dir, output_dir, workers = _temporal_correction_request(request)
        start_year = request.data.get("start_year")
        start_year = int(start_year) if start_year not in (None, "") else None
        overwrite = _payload_flag(request.data.get("overwrite", False))
        queue = _heavy_queue()
        busy = _temporal_correction_busy(output_dir)
        if busy:
            return busy
        plan = temporal_correction.plan_six_year(input_dir, start_year)
        existing = sorted(set(plan["years"]) & set(temporal_correction.year_states(output_dir)))
        if existing and not overwrite:
            raise ValueError(
                f"{output_dir} already holds corrected {existing}; pass overwrite=true to redo the six-year run"
            )
        task = lulc_temporal_correction_six_year_task.apply_async(
            kwargs={
                "input_dir": str(input_dir),
                "output_dir": str(output_dir),
                "start_year": plan["years"][0],
                "workers": workers,
            },
            queue=queue,
        )
        return Response(
            {
                "Success": "Pan-India LULC temporal correction (six-year) task initiated",
                "task_id": task.id,
                "compute": compute,
                "scope": "pan_india",
                "input_dir": str(input_dir),
                "output_dir": str(output_dir),
                "years": plan["years"],
                "final": plan["years"][:-1],
                "provisional": plan["years"][-1],
                "workers": workers,
            },
            status=status.HTTP_200_OK,
        )
    except HeavyWorkerUnavailable as e:
        logger.warning("Heavy worker unavailable in generate_pan_india_lulc_temporal_correction_six_year api: %s", e)
        return Response({"Exception": str(e)}, status=status.HTTP_503_SERVICE_UNAVAILABLE)
    except ValueError as e:
        logger.warning("Invalid request in generate_pan_india_lulc_temporal_correction_six_year api: %s", e)
        return Response({"Exception": str(e)}, status=status.HTTP_400_BAD_REQUEST)
    except Exception as e:
        logger.exception("Exception in generate_pan_india_lulc_temporal_correction_six_year api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
def generate_pan_india_lulc_temporal_correction_incremental(request):
    """Finalise the oldest provisional year N from corrected N-1, raw N and raw N+1; raw N+1 is
    written uncorrected as the new provisional year. Run the six-year API first.

    Payload (all optional): all (true: finalise every year whose next raw year exists),
    input_dir and output_dir (inside DATA_DIR; default: the config.yaml folders), workers.
    """
    logger.info("Inside generate_pan_india_lulc_temporal_correction_incremental")
    try:
        compute, input_dir, output_dir, workers = _temporal_correction_request(request)
        all_years = _payload_flag(request.data.get("all", False))
        queue = _heavy_queue()
        busy = _temporal_correction_busy(output_dir)
        if busy:
            return busy
        plan = temporal_correction.plan_incremental(input_dir, output_dir, all_years)
        task = lulc_temporal_correction_incremental_task.apply_async(
            kwargs={
                "input_dir": str(input_dir),
                "output_dir": str(output_dir),
                "all_years": all_years,
                "workers": workers,
            },
            queue=queue,
        )
        return Response(
            {
                "Success": "Pan-India LULC temporal correction (incremental) task initiated",
                "task_id": task.id,
                "compute": compute,
                "scope": "pan_india",
                "input_dir": str(input_dir),
                "output_dir": str(output_dir),
                "finalising": plan["steps"],
                "provisional": plan["provisional"],
                "workers": workers,
            },
            status=status.HTTP_200_OK,
        )
    except HeavyWorkerUnavailable as e:
        logger.warning("Heavy worker unavailable in generate_pan_india_lulc_temporal_correction_incremental api: %s", e)
        return Response({"Exception": str(e)}, status=status.HTTP_503_SERVICE_UNAVAILABLE)
    except ValueError as e:
        logger.warning("Invalid request in generate_pan_india_lulc_temporal_correction_incremental api: %s", e)
        return Response({"Exception": str(e)}, status=status.HTTP_400_BAD_REQUEST)
    except Exception as e:
        logger.exception("Exception in generate_pan_india_lulc_temporal_correction_incremental api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def generate_terrain_descriptor(request):
    logger.info("Inside generate_terrain_descriptor")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=False,
        )
        gee_account_id = request.data.get("gee_account_id")
        compute = _get_compute_mode(request)
        task = _select_compute_task(
            compute,
            generate_terrain_clusters_gee_task,
            generate_terrain_clusters_local_task,
        )
        task.apply_async(args=[state, district, block, gee_account_id], queue="nrm")
        return Response(
            {"Success": "generate_terrain_descriptor task initiated"},
            status=status.HTTP_200_OK,
        )
    except ValueError as e:
        logger.warning("Invalid request in generate_terrain_descriptor api: %s", e)
        return Response({"Exception": str(e)}, status=status.HTTP_400_BAD_REQUEST)
    except Exception as e:
        logger.exception("Exception in generate_terrain_descriptor api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@sync_layer_generation_if_enabled
def generate_terrain_compute_all(request):
    logger.info("Inside generate_terrain_compute_all")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=False,
        )
        if block is None or str(block).strip().lower() in {"", "null", "none"}:
            raise ValueError(
                "block is null. Please provide a block value for terrain compute-all."
            )
        start_year = request.data.get("start_year")
        end_year = request.data.get("end_year")
        gee_account_id = request.data.get("gee_account_id")
        generate_terrain_compute_all_task.apply_async(
            args=[state, district, block, start_year, end_year, gee_account_id],
            queue="nrm",
        )
        return Response(
            {"Success": "generate_terrain_compute_all task initiated"},
            status=status.HTTP_200_OK,
        )
    except ValueError as e:
        logger.warning("Invalid request in generate_terrain_compute_all api: %s", e)
        return Response({"Exception": str(e)}, status=status.HTTP_400_BAD_REQUEST)
    except Exception as e:
        logger.exception("Exception in generate_terrain_compute_all api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def generate_terrain_raster(request):
    logger.info("Inside generate_terrain_raster")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=False,
        )
        gee_account_id = request.data.get("gee_account_id")
        compute = _get_compute_mode(request)
        task = _select_compute_task(
            compute,
            generate_terrain_raster_clip_gee_task,
            generate_terrain_raster_clip_local_task,
        )
        task.apply_async(
            kwargs={
                "state": state,
                "district": district,
                "block": block,
                "gee_account_id": gee_account_id,
            },
            queue="nrm",
        )

        return Response(
            {"Success": "generate_terrain_raster task initiated"},
            status=status.HTTP_200_OK,
        )
    except ValueError as e:
        logger.warning("Invalid request in generate_terrain_raster api: %s", e)
        return Response({"Exception": str(e)}, status=status.HTTP_400_BAD_REQUEST)
    except Exception as e:
        logger.exception("Exception in generate_terrain_raster api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def terrain_lulc_slope_cluster(request):
    logger.info("Inside terrain_lulc_slope_cluster")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=False,
        )
        start_year = int(request.data.get("start_year"))
        end_year = int(request.data.get("end_year"))
        gee_account_id = request.data.get("gee_account_id")
        compute = _get_compute_mode(request)
        task = _select_compute_task(
            compute,
            lulc_on_slope_cluster_gee_task,
            lulc_on_slope_cluster_local_task,
        )
        task.apply_async(
            args=[state, district, block, start_year, end_year, gee_account_id],
            queue="nrm",
        )
        return Response(
            {"Success": "terrain_lulc_slope_cluster task initiated"},
            status=status.HTTP_200_OK,
        )
    except ValueError as e:
        logger.warning("Invalid request in terrain_lulc_slope_cluster api: %s", e)
        return Response({"Exception": str(e)}, status=status.HTTP_400_BAD_REQUEST)
    except Exception as e:
        logger.exception("Exception in terrain_lulc_slope_cluster api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def terrain_lulc_plain_cluster(request):
    logger.info("Inside terrain_lulc_plain_cluster")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=False,
        )
        start_year = int(request.data.get("start_year"))
        end_year = int(request.data.get("end_year"))
        gee_account_id = request.data.get("gee_account_id")
        compute = _get_compute_mode(request)
        task = _select_compute_task(
            compute,
            lulc_on_plain_cluster_gee_task,
            lulc_on_plain_cluster_local_task,
        )
        task.apply_async(
            args=[state, district, block, start_year, end_year, gee_account_id],
            queue="nrm",
        )
        return Response(
            {"Success": "terrain_lulc_plain_cluster task initiated"},
            status=status.HTTP_200_OK,
        )
    except ValueError as e:
        logger.warning("Invalid request in terrain_lulc_plain_cluster api: %s", e)
        return Response({"Exception": str(e)}, status=status.HTTP_400_BAD_REQUEST)
    except Exception as e:
        logger.exception("Exception in terrain_lulc_plain_cluster api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@sync_layer_generation_if_enabled
def generate_clart(request):
    logger.info("Inside generate_clart")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        gee_account_id = request.data.get("gee_account_id")
        generate_clart_layer.apply_async(
            args=[state, district, block, gee_account_id], queue="nrm"
        )
        return Response(
            {"Success": "generate_clart task initiated"},
            status=status.HTTP_200_OK,
        )
    except Exception as e:
        logger.exception("Exception in generate_clart api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def change_detection(request):
    logger.info("Inside change_detection")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        start_year = int(request.data.get("start_year"))
        end_year = int(request.data.get("end_year"))
        gee_account_id = request.data.get("gee_account_id")
        compute = _get_compute_mode(request)
        task = _select_compute_task(
            compute,
            get_change_detection_gee_task,
            get_change_detection_local_task,
        )
        task.apply_async(
            args=[state, district, block, start_year, end_year, gee_account_id],
            queue="nrm",
        )
        return Response(
            {"Success": "change_detection task initiated"},
            status=status.HTTP_200_OK,
        )
    except ValueError as e:
        logger.warning("Invalid request in change_detection api: %s", e)
        return Response({"Exception": str(e)}, status=status.HTTP_400_BAD_REQUEST)
    except Exception as e:
        logger.exception("Exception in change_detection api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def change_detection_vector(request):
    logger.info("Inside change_detection_vector")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        start_year = int(request.data.get("start_year"))
        end_year = int(request.data.get("end_year"))
        gee_account_id = request.data.get("gee_account_id")
        compute = _get_compute_mode(request)
        task = _select_compute_task(
            compute,
            vectorise_change_detection_gee_task,
            vectorise_change_detection_local_task,
        )
        logger.info("Selected task: %s", task)
        task.apply_async(
            args=[state, district, block, start_year, end_year, gee_account_id],
            queue="nrm",
        )
        return Response(
            {"Success": "change_detection_vector task initiated"},
            status=status.HTTP_200_OK,
        )
    except ValueError as e:
        logger.warning("Invalid request in change_detection_vector api: %s", e)
        return Response({"Exception": str(e)}, status=status.HTTP_400_BAD_REQUEST)
    except Exception as e:
        logger.exception("Exception in change_detection_vector api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@sync_layer_generation_if_enabled
def crop_grid(request):
    logger.info("Inside crop_grid api")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        gee_account_id = request.data.get("gee_account_id")
        create_crop_grids.apply_async(
            args=[state, district, block, gee_account_id], queue="nrm"
        )
        return Response(
            {"Success": "crop_grid task initiated"},
            status=status.HTTP_200_OK,
        )
    except Exception as e:
        logger.exception("Exception in crop_grid api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def mws_drought_causality(request):
    """Drought causality layer of a tehsil. compute "gee" (default) runs the GEE task; "local" cuts
    the tehsil out of the pan-India MWS drought layers, which hold drought causality."""
    logger.info("Inside Drought Causality API")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=False,
        )
        if not all([state, district, block]):
            raise ValueError("state, district, and block are required")
        state, district, block = (str(v).strip().lower() for v in (state, district, block))
        start_year = request.data.get("start_year")
        end_year = request.data.get("end_year")
        gee_account_id = request.data.get("gee_account_id")
        compute = _get_compute_mode(request)
        if compute == "local":
            missing = missing_drought_mws_layers(start_year, end_year)
            if missing:
                raise ValueError(
                    "Missing pan-India drought MWS layer(s) for "
                    f"{', '.join(map(str, missing))}. Make them first with "
                    "utilities/scripts/generate_drought_layer.py --stages mws; "
                    "Celery task was not queued."
                )
            without = seasons_without_causality(start_year, end_year)
            if without:
                raise ValueError(
                    "The pan-India drought MWS layer(s) for "
                    f"{', '.join(map(str, without))} were made before drought causality was added. "
                    "Make them again with utilities/scripts/generate_drought_layer.py --stages mws; "
                    "Celery task was not queued."
                )
            drought_causality_local.apply_async(
                kwargs={"state": state, "district": district, "block": block,
                        "start_year": start_year, "end_year": end_year},
                queue="nrm",
            )
        else:
            if start_year in (None, "") or end_year in (None, ""):
                raise ValueError("start_year and end_year are required")
            drought_causality.apply_async(
                args=[state, district, block, int(start_year), int(end_year), gee_account_id],
                queue="nrm",
            )
        return Response(
            {"Success": "Drought Causality task initiated", "compute": compute},
            status=status.HTTP_200_OK,
        )
    except (ValueError, FileNotFoundError) as e:
        logger.warning("Invalid request in Drought Causality api: %s", e)
        return Response({"Exception": str(e)}, status=status.HTTP_400_BAD_REQUEST)
    except Exception as e:
        logger.exception("Exception in Drought Causality api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def tree_health_raster(request):
    logger.info("Inside tree_health_change API")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        start_year = request.data.get("start_year")
        end_year = request.data.get("end_year")
        gee_account_id = request.data.get("gee_account_id")

        compute = _get_compute_mode(request)
        task_kwargs = {
            "state": state,
            "district": district,
            "block": block,
            "start_year": start_year,
            "end_year": end_year,
        }
        if not compute == "local":
            task_kwargs.update(
                {
                    "gee_account_id": gee_account_id,
                }
            )
        ccd_task = _select_compute_task(
            compute,
            tree_health_ccd_raster,
            tree_health_ccd_raster_local,
        )

        ccd_task.apply_async(
            kwargs=task_kwargs,
            queue="nrm",
        )

        ch_task = _select_compute_task(
            compute,
            tree_health_ch_raster,
            tree_health_ch_raster_local,
        )
        ch_task.apply_async(
            kwargs=task_kwargs,
            queue="nrm",
        )
        overall_task = _select_compute_task(
            compute,
            tree_health_overall_change_raster,
            tree_health_overall_change_raster_local,
        )
        overall_task.apply_async(
            kwargs=task_kwargs,
            queue="nrm",
        )

        return Response(
            {"Success": "tree_health task initiated"},
            status=status.HTTP_200_OK,
        )
    except Exception as e:
        logger.exception("Exception in change_detection api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_security_check(allowed_methods="POST")
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def tree_health_vector(request):
    logger.info("Inside Overall_change_vector")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        start_year = request.data.get("start_year")
        end_year = request.data.get("end_year")
        gee_account_id = request.data.get("gee_account_id")

        compute = _get_compute_mode(request)

        task_kwargs = {
            "state": state,
            "district": district,
            "block": block,
            "start_year": start_year,
            "end_year": end_year,
        }
        if not compute == "local":
            task_kwargs.update(
                {
                    "gee_account_id": gee_account_id,
                }
            )

        ccd_task = _select_compute_task(
            compute,
            tree_health_ccd_vector,
            tree_health_ccd_vector_local,
        )
        logger.info("Selected task: %s", ccd_task)

        ccd_task.apply_async(
            kwargs=task_kwargs,
            queue="nrm",
        )

        ch_task = _select_compute_task(
            compute,
            tree_health_ch_vector,
            tree_health_ch_vector_local,
        )
        logger.info("Selected task: %s", ch_task)

        ch_task.apply_async(
            kwargs=task_kwargs,
            queue="nrm",
        )

        overall_task = _select_compute_task(
            compute,
            tree_health_overall_change_vector,
            tree_health_overall_change_vector_local,
        )
        logger.info("Selected task: %s", overall_task)

        task_kwargs = {"state": state, "district": district, "block": block}
        if not compute == "local":
            task_kwargs.update(
                {
                    "gee_account_id": gee_account_id,
                }
            )

        overall_task.apply_async(
            kwargs=task_kwargs,
            queue="nrm",
        )

        return Response(
            {"Success": "Overall_change_vector task initiated"},
            status=status.HTTP_200_OK,
        )
    except Exception as e:
        logger.exception("Exception in Overall_change_vector api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
def gee_task_status(request):
    logger.info("Inside gee_task_status API.")
    try:
        task_id = request.data.get("task_id")
        response = check_gee_task_status(task_id)
        return Response({"Response": response}, status=status.HTTP_200_OK)
    except Exception as e:
        logger.exception("Exception in gee_task_status api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def stream_order(request):
    logger.info("Inside stream_order_vector api")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        gee_account_id = request.data.get("gee_account_id")
        compute = _get_compute_mode(request)
        task = _select_compute_task(
            compute,
            generate_stream_order,
            generate_stream_order_local_task,
        )
        task.apply_async(
            kwargs={
                "state": state,
                "district": district,
                "block": block,
                "gee_account_id": gee_account_id,
            },
            queue="nrm",
        )
        return Response(
            {"Success": "stream_order_vector task initiated"},
            status=status.HTTP_200_OK,
        )
    except ValueError as e:
        logger.warning("Invalid request in stream_order_vector api: %s", e)
        return Response({"Exception": str(e)}, status=status.HTTP_400_BAD_REQUEST)
    except Exception as e:
        logger.exception("Exception in stream_order_vector api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def restoration_opportunity(request):
    logger.info("Inside restoration_opportunity api")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        gee_account_id = request.data.get("gee_account_id")
        compute = _get_compute_mode(request)
        task = _select_compute_task(
            compute,
            generate_restoration_opportunity,
            generate_restoration_opportunity_local_task,
        )
        task.apply_async(args=[state, district, block, gee_account_id], queue="nrm")
        return Response(
            {"Success": "restoration_opportunity task initiated"},
            status=status.HTTP_200_OK,
        )
    except Exception as e:
        logger.exception("Exception in restoration_opportunity api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@sync_layer_generation_if_enabled
def plantation_site_suitability(request):
    logger.info("Inside plantation_site_suitability API")
    try:
        project_id = request.data.get("project_id")
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        start_year = request.data.get("start_year")
        end_year = request.data.get("end_year")
        gee_account_id = (
            request.data.get("gee_account_id")
            if request.data.get("gee_account_id")
            else None
        )
        site_suitability.apply_async(
            args=[
                project_id,
                start_year,
                end_year,
                state,
                district,
                block,
                gee_account_id,
            ],
            queue="nrm",
        )
        return Response(
            {"Success": "Plantation_site_suitability task initiated"},
            status=status.HTTP_200_OK,
        )
    except Exception as e:
        logger.exception("Exception in Plantation_site_suitability api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def aquifer_vector(request):
    logger.info("Inside Aquifer vector layer api")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        gee_account_id = request.data.get("gee_account_id")
        compute = _get_compute_mode(request)
        task = _select_compute_task(
            compute,
            generate_aquifer_vector_gee_task,
            generate_aquifer_vector_local_task,
        )
        task.apply_async(args=[state, district, block, gee_account_id], queue="nrm")
        return Response(
            {"Success": "aquifer vector task initiated"},
            status=status.HTTP_200_OK,
        )
    except ValueError as e:
        logger.warning("Invalid request in aquifer vector api: %s", e)
        return Response({"Exception": str(e)}, status=status.HTTP_400_BAD_REQUEST)
    except Exception as e:
        logger.exception("Exception in aquifer vector api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def soge_vector(request):
    logger.info("Inside soge vector layer api")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        gee_account_id = request.data.get("gee_account_id")
        compute = _get_compute_mode(request)
        task = _select_compute_task(
            compute,
            generate_soge_vector,
            generate_soge_vector_local_task,
        )
        task.apply_async(args=[state, district, block, gee_account_id], queue="nrm")
        return Response(
            {"Success": "SOGE vector task initiated"},
            status=status.HTTP_200_OK,
        )
    except Exception as e:
        logger.exception("Exception in SOGE vector api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@parser_classes([MultiPartParser, FormParser])
@sync_layer_generation_if_enabled
def fes_clart_upload_layer(request):
    try:
        logger.info("Inside upload_fes_clart_layer API")
        state = request.data.get("state", "").lower()
        district = request.data.get("district", "").lower()
        block = request.data.get("block", "").lower()
        gee_account_id = request.data.get("gee_account_id").lower()
        uploaded_file = request.FILES.get("clart_file")

        if error := _location_path_error(state=state, district=district, block=block):
            return error

        if not uploaded_file:
            return Response(
                {"error": "No file provided"}, status=status.HTTP_400_BAD_REQUEST
            )

        # Save file to temp location
        file_extension = os.path.splitext(uploaded_file.name)[1]
        filename = f"{district.strip().replace(' ', '_')}_{block.strip().replace(' ', '_')}_clart_fes{file_extension}"

        temp_upload_dir = os.path.join(
            BASE_DIR,
            "data",
            "fes_clart_file",
            state.strip().replace(" ", "_"),
            district.strip().replace(" ", "_"),
        )
        os.makedirs(temp_upload_dir, exist_ok=True)
        file_path = os.path.join(temp_upload_dir, filename)

        with open(file_path, "wb+") as destination:
            for chunk in uploaded_file.chunks():
                destination.write(chunk)

        # Pass file path to the task
        generate_fes_clart_layer.apply_async(
            args=[state, district, block, file_path, gee_account_id],
            queue="nrm",
        )

        return Response(
            {"success": "Fes clart task Initiated"}, status=status.HTTP_200_OK
        )

    except Exception as e:
        logger.exception("Exception in clart upload_geoserver_layer API")
        return Response({"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@sync_layer_generation_if_enabled
def swb_pond_merging(request):
    logger.info("Inside merge_swb_ponds API.")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        gee_account_id = request.data.get("gee_account_id")
        merge_swb_ponds.apply_async(
            args=[state, district, block, gee_account_id], queue="nrm"
        )
        return Response(
            {"Success": "Successfully initiated"}, status=status.HTTP_200_OK
        )
    except Exception as e:
        logger.exception("Exception in merge_swb_ponds api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
def lulc_farm_boundary(request):
    logger.info("Inside lulc_farm_boundary api")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )

        headers = {"Content-Type": "application/json"}
        payload = {"state": state, "district": district, "block": block}

        response = requests.post(
            LOCAL_COMPUTE_API_URL + "farm-boundary/",
            headers=headers,
            json=payload,
        )
        response.raise_for_status()
        data = response.json()
        logger.info("Request data: %s", data)

        return Response({"Success": "lulc_farm_boundary task initiated"}, status=200)

    except requests.exceptions.HTTPError as e:
        return Response(
            {
                "error": "External API returned an error",
                "details": str(e),
                "status_code": e.response.status_code,
                "url": e.response.url,
                "response_text": e.response.text,
            },
            status=status.HTTP_502_BAD_GATEWAY,
        )
    except requests.exceptions.RequestException as e:
        return Response(
            {"error": "Request to external API failed", "details": str(e)}, status=502
        )
    except Exception as e:
        return Response({"error": "Unhandled error", "details": str(e)}, status=500)


@api_view(["POST"])
@schema(None)
def ponds_compute(request):
    logger.info("Inside ponds_compute api")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )

        headers = {"Content-Type": "application/json"}
        payload = {"state": state, "district": district, "block": block}

        response = requests.post(
            LOCAL_COMPUTE_API_URL + "ponds/",
            headers=headers,
            json=payload,
        )
        response.raise_for_status()
        data = response.json()
        logger.info("Request data: %s", data)

        return Response({"Success": "ponds_compute task initiated"}, status=200)

    except requests.exceptions.HTTPError as e:
        return Response(
            {
                "error": "External API returned an error",
                "details": str(e),
                "status_code": e.response.status_code,
                "url": e.response.url,
                "response_text": e.response.text,
            },
            status=status.HTTP_502_BAD_GATEWAY,
        )
    except requests.exceptions.RequestException as e:
        return Response(
            {"error": "Request to external API failed", "details": str(e)}, status=502
        )
    except Exception as e:
        return Response({"error": "Unhandled error", "details": str(e)}, status=500)


@api_view(["POST"])
@schema(None)
def wells_compute(request):
    logger.info("Inside wells_compute api")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )

        headers = {"Content-Type": "application/json"}
        payload = {"state": state, "district": district, "block": block}

        response = requests.post(
            LOCAL_COMPUTE_API_URL + "wells/",
            headers=headers,
            json=payload,
        )
        response.raise_for_status()
        data = response.json()
        logger.info("Request data: %s", data)

        return Response({"Success": "wells_compute task initiated"}, status=200)

    except requests.exceptions.HTTPError as e:
        return Response(
            {
                "error": "External API returned an error",
                "details": str(e),
                "status_code": e.response.status_code,
                "url": e.response.url,
                "response_text": e.response.text,
            },
            status=status.HTTP_502_BAD_GATEWAY,
        )
    except requests.exceptions.RequestException as e:
        return Response(
            {"error": "Request to external API failed", "details": str(e)}, status=502
        )
    except Exception as e:
        return Response({"error": "Unhandled error", "details": str(e)}, status=500)


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def generate_layer_in_order(request):
    logger.info("inside generate_layer_order_first")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        map_order = request.data.get("map")
        gee_account_id = request.data.get("gee_account_id")
        start_year = request.data.get("start_year")
        end_year = request.data.get("end_year")
        compute = _normalize_layer_order_compute(request.data.get("compute") or "gee")
        start_year = int(start_year) if start_year is not None else None
        end_year = int(end_year) if end_year is not None else None

        logger.info(
            f"generate_layer_in_order requested: state={state}, district={district}, "
            f"block={block}, map={map_order}, compute={compute}"
        )

        validation_errors = validate_layer_map_request(map_order, compute=compute)
        if validation_errors:
            logger.error(
                f"generate_layer_in_order validation failed for map={map_order}, "
                f"compute={compute}: {'; '.join(validation_errors)}"
            )
            return Response(
                {"Exception": "; ".join(validation_errors)},
                status=status.HTTP_400_BAD_REQUEST,
            )

        layer_generate_map.apply_async(
            kwargs={
                "state": state,
                "district": district,
                "block": block,
                "map_order": map_order,
                "gee_account_id": gee_account_id,
                "start_year": start_year,
                "end_year": end_year,
                "compute": compute,
                "skip_existing": not parse_bool(request.data.get("regenerate_all")),
            },
            queue="nrm",
        )
        return Response(
            {"Success": "Successfully initiated"}, status=status.HTTP_200_OK
        )
    except ValueError as e:
        logger.warning(f"Invalid request in generate_layer_in_order api: {e}")
        return Response({"Exception": str(e)}, status=status.HTTP_400_BAD_REQUEST)
    except Exception as e:
        logger.exception("Exception in generate_layer_in_order api")
        return Response(
            {"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR
        )


@api_view(["POST"])
@schema(None)
def layer_status_dashboard(request):
    logger.info("inside layer_staus_dashboard")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        result = layer_status(state, district, block)
        return Response(
            {"result": result},
            status=status.HTTP_200_OK,
        )
    except Exception as e:
        logger.exception("Exception in layer_status_dashboard api")
        return Response(
            {"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR
        )


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def generate_lcw(request):
    logger.info("Inside generate_lcw_conflict_data API.")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        gee_account_id = request.data.get("gee_account_id")
        compute = _get_compute_mode(request)
        task = _select_compute_task(
            compute,
            generate_lcw_conflict_data,
            generate_lcw_conflict_data_local_task,
        )
        task.apply_async(args=[state, district, block, gee_account_id], queue="nrm")
        return Response(
            {"Success": "Successfully initiated"}, status=status.HTTP_200_OK
        )
    except Exception as e:
        logger.exception("Exception in generate_lcw_conflict_data api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def generate_agroecological(request):
    logger.info("Inside generate_agroecological_data API.")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        gee_account_id = request.data.get("gee_account_id")
        compute = _get_compute_mode(request)
        task = _select_compute_task(
            compute,
            generate_agroecological_data,
            generate_agroecological_data_local_task,
        )
        task.apply_async(args=[state, district, block, gee_account_id], queue="nrm")
        return Response(
            {"Success": "Successfully initiated"}, status=status.HTTP_200_OK
        )
    except Exception as e:
        logger.exception("Exception in generate_agroecological_data api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def generate_factory_csr(request):
    logger.info("Inside generate_factory_csr_to_gee API.")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        gee_account_id = request.data.get("gee_account_id")
        compute = _get_compute_mode(request)
        task = _select_compute_task(
            compute,
            generate_factory_csr_data,
            generate_factory_csr_data_local_task,
        )
        task.apply_async(args=[state, district, block, gee_account_id], queue="nrm")
        return Response(
            {"Success": "Successfully initiated"}, status=status.HTTP_200_OK
        )
    except Exception as e:
        logger.exception("Exception in generate_factory_csr_to_gee api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def generate_green_credit(request):
    logger.info("Inside generate_green_credit_to_gee API.")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        gee_account_id = request.data.get("gee_account_id")
        compute = _get_compute_mode(request)
        task = _select_compute_task(
            compute,
            generate_green_credit_data,
            generate_green_credit_data_local_task,
        )
        task.apply_async(args=[state, district, block, gee_account_id], queue="nrm")
        return Response(
            {"Success": "Successfully initiated"}, status=status.HTTP_200_OK
        )
    except Exception as e:
        logger.exception("Exception in generate_green_credit_to_gee api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def generate_mining(request):
    logger.info("Inside generate_mining_to_gee API.")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        gee_account_id = request.data.get("gee_account_id")
        compute = _get_compute_mode(request)
        task = _select_compute_task(
            compute,
            generate_mining_data,
            generate_mining_data_local_task,
        )
        task.apply_async(args=[state, district, block, gee_account_id], queue="nrm")
        return Response(
            {"Success": "Successfully initiated"}, status=status.HTTP_200_OK
        )
    except Exception as e:
        logger.exception("Exception in generate_mining_to_gee api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["GET"])
@schema(None)
def get_layers_for_workspace(request):
    logger.info("inside get_layers_of_workspace API")
    try:
        workspace = request.query_params.get("workspace").lower()
        result = get_layers_of_workspace(workspace)
        return Response({"result": result}, status=status.HTTP_200_OK)
    except Exception as e:
        logger.exception("Exception in get_layers_for_workspace api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def generate_natural_depression(request):
    logger.info("Inside generate_natural_depression_to_gee API.")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        gee_account_id = request.data.get("gee_account_id")
        compute = _get_compute_mode(request)
        task = _select_compute_task(
            compute,
            generate_natural_depression_data,
            generate_natural_depression_data_local_task,
        )
        task.apply_async(args=[state, district, block, gee_account_id], queue="nrm")
        return Response(
            {"Success": "Successfully initiated"}, status=status.HTTP_200_OK
        )
    except Exception as e:
        logger.exception("Exception in generate_natural_depression_to_gee api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def generate_distance_nearest_upstream_DL(request):
    logger.info("Inside generate_distance_nearest_upstream_DL_to_gee API.")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        gee_account_id = request.data.get("gee_account_id")
        compute = _get_compute_mode(request)
        task = _select_compute_task(
            compute,
            generate_distance_to_nearest_drainage_line,
            generate_distance_to_nearest_drainage_line_local_task,
        )
        task.apply_async(args=[state, district, block, gee_account_id], queue="nrm")
        return Response(
            {"Success": "Successfully initiated"}, status=status.HTTP_200_OK
        )
    except Exception as e:
        logger.exception(
            "Exception in generate_distance_nearest_upstream_DL_to_gee api"
        )
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def generate_catchment_area_SF(request):
    logger.info("Inside generate_catchment_area_SF_to_gee API.")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        gee_account_id = request.data.get("gee_account_id")
        compute = _get_compute_mode(request)
        task = _select_compute_task(
            compute,
            generate_catchment_area_singleflow,
            generate_catchment_area_singleflow_local_task,
        )
        task.apply_async(args=[state, district, block, gee_account_id], queue="nrm")
        return Response(
            {"Success": "Successfully initiated"}, status=status.HTTP_200_OK
        )
    except Exception as e:
        logger.exception("Exception in generate_catchment_area_SF_to_gee api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def generate_slope_percentage(request):
    logger.info("Inside generate_slope_percentage_to_gee API.")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        gee_account_id = request.data.get("gee_account_id")
        compute = _get_compute_mode(request)
        task = _select_compute_task(
            compute,
            generate_slope_percentage_data,
            generate_slope_percentage_data_local_task,
        )
        task.apply_async(args=[state, district, block, gee_account_id], queue="nrm")
        return Response(
            {"Success": "Successfully initiated"}, status=status.HTTP_200_OK
        )
    except Exception as e:
        logger.exception("Exception in generate_slope_percentage_to_gee api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@sync_layer_generation_if_enabled
def generate_ndvi_timeseries(request):
    logger.info("Inside generate_ndvi_timeseries API.")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        start_year = request.data.get("start_year")
        end_year = request.data.get("end_year")
        gee_account_id = request.data.get("gee_account_id")
        mws_count = request.data.get("mws_count") or 150
        chunk_size = request.data.get("chunk_size") or 100

        ndvi_timeseries.apply_async(
            kwargs={
                "state": state,
                "district": district,
                "block": block,
                "start_year": start_year,
                "end_year": end_year,
                "gee_account_id": gee_account_id,
                "mws_count": mws_count,
                "chunk_size": chunk_size,
            },
            queue="nrm",
        )
        return Response(
            {"Success": "Successfully initiated generate_ndvi_timeseries"},
            status=status.HTTP_200_OK,
        )
    except Exception as e:
        logger.exception("Exception in generate_ndvi_timeseries api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def generate_zoi_to_gee(request):
    logger.info("Inside generate zoi layers")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=False,
        )
        gee_account_id = request.data.get("gee_account_id")
        start_date = request.data.get("start_date") or request.data.get("startDate")
        end_date = request.data.get("end_date") or request.data.get("endDate")
        start_year = request.data.get("start_year") or request.data.get("startYear")
        end_year = request.data.get("end_year") or request.data.get("endYear")

        if not state or not district or not block:
            return Response(
                {"error": "state, district, and block are required."},
                status=status.HTTP_400_BAD_REQUEST,
            )

        # Allow start_year/end_year as hydrological-year shorthand.
        if not start_date and start_year is not None:
            start_date = f"{int(start_year)}-07-01"
        if not end_date and end_year is not None:
            end_date = f"{int(end_year) + 1}-06-30"

        if not start_date or not end_date:
            return Response(
                {
                    "error": (
                        "start_date and end_date are required (YYYY-MM-DD), "
                        "or provide start_year and end_year (hydrological years)."
                    )
                },
                status=status.HTTP_400_BAD_REQUEST,
            )

        from computing.zoi_layers.zoi import _resolve_zoi_time_window

        try:
            start_date, end_date, _, _ = _resolve_zoi_time_window(start_date, end_date)
        except ValueError as exc:
            return Response({"error": str(exc)}, status=status.HTTP_400_BAD_REQUEST)

        state = state.lower()
        district = district.lower()
        block = block.lower()

        compute = _normalize_layer_order_compute(request.data.get("compute") or "gee")
        task = generate_zoi_local if compute == "local" else generate_zoi
        task_kwargs = {
            "state": state,
            "district": district,
            "block": block,
            "gee_account_id": gee_account_id,
            "start_date": start_date,
            "end_date": end_date,
        }
        if compute == "local":
            task_kwargs["run_ndvi"] = parse_bool(request.data.get("run_ndvi", False))
            task_kwargs["fast_ndvi"] = parse_bool(request.data.get("fast_ndvi", False))

        task.apply_async(
            kwargs=task_kwargs,
            queue="nrm" if compute == "local" else "waterbody",
        )

        return Response(
            {
                "Success": "Successfully initiated",
                "start_date": start_date,
                "end_date": end_date,
            },
            status=status.HTTP_200_OK,
        )
    except Exception as e:
        logger.exception("Exception in generate_zoi_to_gee api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def generate_mws_connectivity(request):
    logger.info("Inside generate_mws_connectivity API.")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        gee_account_id = request.data.get("gee_account_id")

        compute = _get_compute_mode(request)
        task = _select_compute_task(
            compute,
            generate_mws_connectivity_gee_task,
            generate_mws_connectivity_local_task,
        )
        task.apply_async(
            kwargs={
                "state": state,
                "district": district,
                "block": block,
                "gee_account_id": gee_account_id,
            },
            queue="nrm",
        )
        return Response(
            {"Success": "Successfully initiated"}, status=status.HTTP_200_OK
        )
    except ValueError as e:
        logger.warning("Invalid request in generate_mws_connectivity api: %s", e)
        return Response({"Exception": str(e)}, status=status.HTTP_400_BAD_REQUEST)
    except Exception as e:
        logger.exception("Exception in generate_mws_connectivity api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def generate_mws_centroid(request):
    logger.info("Inside generate_mws_centroid API.")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        gee_account_id = request.data.get("gee_account_id")
        compute = _get_compute_mode(request)
        task = _select_compute_task(
            compute,
            generate_mws_centroid_data,
            generate_mws_centroid_data_local_task,
        )
        task.apply_async(args=[state, district, block, gee_account_id], queue="nrm")
        return Response(
            {"Success": "Successfully initiated"}, status=status.HTTP_200_OK
        )
    except Exception as e:
        logger.exception("Exception in generate_mws_centroid api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@sync_layer_generation_if_enabled
def generate_facilities_proximity(request):
    logger.info("Inside generate_facilities_proximity API.")
    try:
        payload = api_request_payload(
            (
                request.data.dict()
                if hasattr(request.data, "dict")
                else dict(request.data)
            ),
            overwrite=True,
        )
        generate_facilities_proximity_task.apply_async(
            kwargs={"payload": payload},
            queue="nrm",
        )
        return Response(
            {"Success": "Successfully initiated", "request": payload},
            status=status.HTTP_200_OK,
        )
    except ValueError as e:
        return Response({"error": str(e)}, status=status.HTTP_400_BAD_REQUEST)
    except Exception as e:
        logger.exception("Exception in generate_facilities_proximity api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@sync_layer_generation_if_enabled
def generate_antyodaya(request):
    logger.info("Inside generate_antyodaya API.")
    try:
        payload = api_request_payload(
            (
                request.data.dict()
                if hasattr(request.data, "dict")
                else dict(request.data)
            ),
            overwrite=True,
        )
        generate_antyodaya_layer_task.apply_async(
            kwargs={"payload": payload},
            queue="nrm",
        )
        return Response(
            {"Success": "Successfully initiated", "request": payload},
            status=status.HTTP_200_OK,
        )
    except ValueError as e:
        return Response({"error": str(e)}, status=status.HTTP_400_BAD_REQUEST)
    except Exception as e:
        logger.exception("Exception in generate_antyodaya api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@sync_layer_generation_if_enabled
def generate_livestocks(request):
    logger.info("Inside generate_livestocks API.")
    try:
        payload = api_request_payload(
            (
                request.data.dict()
                if hasattr(request.data, "dict")
                else dict(request.data)
            ),
            overwrite=True,
        )
        generate_livestocks_layer_task.apply_async(
            kwargs={"payload": payload},
            queue="nrm",
        )
        return Response(
            {"Success": "Successfully initiated", "request": payload},
            status=status.HTTP_200_OK,
        )
    except ValueError as e:
        return Response({"error": str(e)}, status=status.HTTP_400_BAD_REQUEST)
    except Exception as e:
        logger.exception("Exception in generate_livestocks api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


def _dispatch_multilevel_api(request, task_fn, run_fn, api_label):
    logger.info("Inside %s API.", api_label)
    try:
        from django.conf import settings as dj_settings

        raw_body = (
            request.data.dict()
            if hasattr(request.data, "dict")
            else dict(request.data)
        )
        if getattr(dj_settings, "CORESTACK_LOCAL_MODE", False):
            raw_body.setdefault("return_result", True)
            raw_body.setdefault("sync_to_geoserver", False)
            raw_body.setdefault("register_layers", False)
        payload = multilevel_api_request_payload(raw_body, overwrite=True)
        if payload.get("return_result"):
            result = run_fn(payload)
            return Response(
                {"Success": "Completed", "request": payload, "result": result},
                status=status.HTTP_200_OK,
            )
        task_fn.apply_async(kwargs={"payload": payload}, queue="nrm")
        return Response(
            {"Success": "Successfully initiated", "request": payload},
            status=status.HTTP_200_OK,
        )
    except ValueError as e:
        return Response({"error": str(e)}, status=status.HTTP_400_BAD_REQUEST)
    except Exception as e:
        logger.exception("Exception in %s api", api_label)
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@sync_layer_generation_if_enabled
def generate_pm25(request):
    return _dispatch_multilevel_api(
        request, generate_pm25_layer_task, run_pm25_request, "generate_pm25"
    )


@api_view(["POST"])
@schema(None)
@sync_layer_generation_if_enabled
def generate_rwi(request):
    return _dispatch_multilevel_api(
        request,
        generate_rwi_layer_task,
        run_rwi_request,
        "generate_rwi",
    )


@api_view(["POST"])
@schema(None)
@sync_layer_generation_if_enabled
def generate_viirs_nightlights(request):
    return _dispatch_multilevel_api(
        request,
        generate_viirs_nightlights_layer_task,
        run_viirs_nightlights_request,
        "generate_viirs_nightlights",
    )


@api_view(["POST"])
@schema(None)
@sync_layer_generation_if_enabled
def generate_vcf_forest(request):
    return _dispatch_multilevel_api(
        request,
        generate_vcf_forest_layer_task,
        run_vcf_forest_request,
        "generate_vcf_forest",
    )


@api_view(["POST"])
@schema(None)
@sync_layer_generation_if_enabled
def generate_secc_consumption(request):
    return _dispatch_multilevel_api(
        request,
        generate_secc_consumption_layer_task,
        run_secc_consumption_request,
        "generate_secc_consumption",
    )


@api_view(["POST"])
@schema(None)
@sync_layer_generation_if_enabled
def generate_economic_census(request):
    return _dispatch_multilevel_api(
        request,
        generate_economic_census_layer_task,
        run_economic_census_request,
        "generate_economic_census",
    )


@api_view(["POST"])
@schema(None)
@sync_layer_generation_if_enabled
def generate_abp_block_scorecard(request):
    return _dispatch_multilevel_api(
        request,
        generate_abp_block_scorecard_layer_task,
        run_abp_block_scorecard_request,
        "generate_abp_block_scorecard",
    )


@api_view(["POST"])
@schema(None)
@sync_layer_generation_if_enabled
def generate_abp_block_trajectory(request):
    return _dispatch_multilevel_api(
        request,
        generate_abp_block_trajectory_layer_task,
        run_abp_block_trajectory_request,
        "generate_abp_block_trajectory",
    )


@api_view(["POST"])
@schema(None)
@sync_layer_generation_if_enabled
def generate_abp_district_profile(request):
    return _dispatch_multilevel_api(
        request,
        generate_abp_district_profile_layer_task,
        run_abp_district_profile_request,
        "generate_abp_district_profile",
    )


@api_view(["POST"])
@schema(None)
@sync_layer_generation_if_enabled
def et_downscale(request):
    logger.info("Inside generate_et_downscale API.")
    try:
        state, district, tehsil = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        start_year = request.data.get("start_year")
        end_year = request.data.get("end_year")
        gee_account_id = request.data.get("gee_account_id")
        application = request.data.get("application") or "all"

        generate_et_downscale.apply_async(
            kwargs={
                "state": state,
                "district": district,
                "tehsil": tehsil,
                "start_year": start_year,
                "end_year": end_year,
                "gee_account_id": gee_account_id,
                "application": application,
            },
            queue="nrm",
        )
        return Response(
            {"Success": "Successfully initiated"}, status=status.HTTP_200_OK
        )
    except Exception as e:
        logger.exception("Exception in generate_et_downscale api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@sync_layer_generation_if_enabled
def generate_stac_collection(request):
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=False,
        )
        layer_name = request.data.get("layer_name")
        layer_type = request.data.get("layer_type")
        start_year = request.data.get("start_year", "")
        end_year = request.data.get("end_year", "")
        upload_to_s3 = request.data.get("upload_to_s3", False)
        overwrite = parse_bool(request.data.get("overwrite", False))
        overwrite_metadata = parse_bool(request.data.get("overwrite_metadata", False))

        if not all([state, district, block, layer_name, layer_type]):
            return Response(
                {
                    "error": "state, district, block, layer_name, and layer_type are required"
                },
                status=status.HTTP_400_BAD_REQUEST,
            )

        if layer_type not in ("raster", "vector"):
            return Response(
                {"error": "layer_type must be 'raster' or 'vector'"},
                status=status.HTTP_400_BAD_REQUEST,
            )

        generate_stac_collection_task.apply_async(
            kwargs={
                "layer_type": layer_type,
                "state": state,
                "district": district,
                "block": block,
                "layer_name": layer_name,
                "start_year": start_year,
                "end_year": end_year,
                "upload_to_s3": upload_to_s3,
                "overwrite": overwrite,
                "overwrite_metadata": overwrite_metadata,
            },
            queue="nrm",
        )
        return Response(
            {"Success": "STAC collection generation initiated"},
            status=status.HTTP_200_OK,
        )
    except Exception as e:
        logger.exception("Exception in generate_stac_collection api")
        return Response(
            {"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR
        )


# ---------------------------------------------------------------------------
# STAC catalog read helpers
# ---------------------------------------------------------------------------

_STAC_ROOT = STACConfig().stac_files_dir
_TEHSIL = "tehsil_wise"


def _read_json(path):
    if not os.path.exists(path):
        return None
    with open(path) as f:
        return json.load(f)


@api_view(["GET"])
@schema(None)
def get_stac_catalog(request):
    state, district, block = _resolve_computing_admin_names(
        request.query_params.get("state"),
        request.query_params.get("district"),
        request.query_params.get("block") or request.query_params.get("tehsil"),
        lowercase=True,
    )
    state = sanitize_text(state) if state else ""
    district = sanitize_text(district) if district else ""
    block = sanitize_text(block) if block else ""

    base = STACConfig().stac_files_dir

    if not state:
        path = os.path.join(base, "catalog.json")
    elif not district:
        path = os.path.join(base, _TEHSIL, state, "collection.json")
    elif not block:
        path = os.path.join(base, _TEHSIL, state, district, "collection.json")
    else:
        path = os.path.join(base, _TEHSIL, state, district, block, "collection.json")

    data = _read_json(path)
    if data is None:
        return Response(
            {"error": f"Catalog not found at requested scope"},
            status=status.HTTP_404_NOT_FOUND,
        )

    from django.http import JsonResponse

    return JsonResponse(data, content_type="application/geo+json")


@api_view(["GET"])
@schema(None)
def stac_root_catalog(request):
    data = _read_json(os.path.join(_STAC_ROOT, "catalog.json"))
    if data is None:
        return Response(
            {"error": "Root catalog not found"}, status=status.HTTP_404_NOT_FOUND
        )
    return Response(data)


@api_view(["GET"])
@schema(None)
def stac_state_collection(request, state):
    state_c, _, _ = _resolve_computing_admin_names(state=state, lowercase=True)
    path = os.path.join(_STAC_ROOT, _TEHSIL, sanitize_text(state_c or state), "collection.json")
    if not os.path.exists(path):
        path = os.path.join(_STAC_ROOT, _TEHSIL, (state_c or state).lower(), "collection.json")
    if not os.path.exists(path):
        path = os.path.join(_STAC_ROOT, _TEHSIL, state.lower(), "collection.json")
    data = _read_json(path)
    if data is None:
        return Response(
            {"error": f"State collection not found: {state}"},
            status=status.HTTP_404_NOT_FOUND,
        )
    return Response(data)


@api_view(["GET"])
@schema(None)
def stac_district_collection(request, state, district):
    state_c, district_c, _ = _resolve_computing_admin_names(
        state=state, district=district, lowercase=True
    )
    path = os.path.join(
        _STAC_ROOT,
        _TEHSIL,
        sanitize_text(state_c or state),
        sanitize_text(district_c or district),
        "collection.json",
    )
    if not os.path.exists(path):
        path = os.path.join(
            _STAC_ROOT,
            _TEHSIL,
            (state_c or state).lower(),
            (district_c or district).lower(),
            "collection.json",
        )
    if not os.path.exists(path):
        path = os.path.join(
            _STAC_ROOT, _TEHSIL, state.lower(), district.lower(), "collection.json"
        )
    data = _read_json(path)
    if data is None:
        return Response(
            {"error": f"District collection not found: {district}"},
            status=status.HTTP_404_NOT_FOUND,
        )
    return Response(data)


@api_view(["GET"])
@schema(None)
def stac_block_collection(request, state, district, block):
    state_c, district_c, block_c = _resolve_computing_admin_names(
        state=state, district=district, block=block, lowercase=True
    )
    path = os.path.join(
        _STAC_ROOT,
        _TEHSIL,
        sanitize_text(state_c or state),
        sanitize_text(district_c or district),
        sanitize_text(block_c or block),
        "collection.json",
    )
    if not os.path.exists(path):
        path = os.path.join(
            _STAC_ROOT,
            _TEHSIL,
            (state_c or state).lower(),
            (district_c or district).lower(),
            (block_c or block).lower(),
            "collection.json",
        )
    if not os.path.exists(path):
        path = os.path.join(
            _STAC_ROOT, _TEHSIL, state.lower(), district.lower(), block.lower(), "collection.json"
        )
    data = _read_json(path)
    if data is None:
        return Response(
            {"error": f"Block collection not found: {block}"},
            status=status.HTTP_404_NOT_FOUND,
        )
    return Response(data)


@api_view(["GET"])
@schema(None)
def stac_item(request, state, district, block, item_id):
    state_c, district_c, block_c = _resolve_computing_admin_names(
        state=state, district=district, block=block, lowercase=True
    )
    path = os.path.join(
        _STAC_ROOT,
        _TEHSIL,
        sanitize_text(state_c or state),
        sanitize_text(district_c or district),
        sanitize_text(block_c or block),
        item_id,
        f"{item_id}.json",
    )
    if not os.path.exists(path):
        path = os.path.join(
            _STAC_ROOT,
            _TEHSIL,
            (state_c or state).lower(),
            (district_c or district).lower(),
            (block_c or block).lower(),
            item_id,
            f"{item_id}.json",
        )
    if not os.path.exists(path):
        path = os.path.join(
            _STAC_ROOT,
            _TEHSIL,
            state.lower(),
            district.lower(),
            block.lower(),
            item_id,
            f"{item_id}.json",
        )
    data = _read_json(path)
    if data is None:
        return Response(
            {"error": f"Item not found: {item_id}"}, status=status.HTTP_404_NOT_FOUND
        )
    return Response(data)


@api_view(["POST"])
@authentication_classes([])
@permission_classes([AllowAny])
@schema(None)
def update_layer_sync_remote(request):
    """
    Called by a local compute instance to update sync/STAC flags on a layer
    record in this (prod) backend.
    """

    api_key = getattr(settings, "PROD_BACKEND_API_KEY", "")
    if api_key and request.headers.get("X-Api-Key") != api_key:
        return Response({"error": "Unauthorized"}, status=status.HTTP_401_UNAUTHORIZED)

    try:
        d = request.data
        layer_id = d.get("layer_id")
        if layer_id is None:
            return Response(
                {"error": "layer_id is required"}, status=status.HTTP_400_BAD_REQUEST
            )

        result = update_layer_sync_status(
            layer_id=layer_id,
            sync_to_geoserver=d.get("sync_to_geoserver"),
            is_stac_specs_generated=d.get("is_stac_specs_generated"),
            skip_stac=parse_bool(d.get("skip_stac", False)),
        )
        return Response({"layer_id": result}, status=status.HTTP_200_OK)
    except Exception as e:
        return Response({"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@authentication_classes([])
@permission_classes([AllowAny])
@schema(None)
def sync_layer_remote(request):
    """
    Called by a local compute instance to persist a layer record on this (prod) backend.
    Validates the request API key against PROD_BACKEND_API_KEY before writing.
    """
    api_key = getattr(settings, "PROD_BACKEND_API_KEY", "")
    if api_key and request.headers.get("X-Api-Key") != api_key:
        return Response({"error": "Unauthorized"}, status=status.HTTP_401_UNAUTHORIZED)

    try:
        d = request.data
        layer_id = save_layer_info_to_db(
            state=d["state"],
            district=d["district"],
            block=d["block"],
            layer_name=d["layer_name"],
            asset_id=d["asset_id"],
            dataset_name=d["dataset_name"],
            sync_to_geoserver=d.get("sync_to_geoserver", False),
            layer_version=d.get("layer_version", "1.0"),
            algorithm=d.get("algorithm"),
            algorithm_version=d.get("algorithm_version", "1.0"),
            misc=d.get("misc"),
            is_override=d.get("is_override", False),
        )
        if layer_id is None:
            return Response(
                {
                    "error": "Failed to save layer — check state/district/block exist on this server."
                },
                status=status.HTTP_400_BAD_REQUEST,
            )
        return Response({"layer_id": layer_id}, status=status.HTTP_201_CREATED)
    except KeyError as e:
        return Response(
            {"error": f"Missing field: {e}"}, status=status.HTTP_400_BAD_REQUEST
        )
    except Exception as e:
        return Response({"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["GET"])
@authentication_classes([])
@permission_classes([AllowAny])
@schema(None)
def unsynced_local_layers(request):
    """
    Called by a local compute instance. Lists locally generated layers that are
    not on GeoServer yet and whose tehsil is active on this (prod) backend.
    Validates the request API key against PROD_BACKEND_API_KEY.
    """
    api_key = getattr(settings, "PROD_BACKEND_API_KEY", "")
    if api_key and request.headers.get("X-Api-Key") != api_key:
        return Response({"error": "Unauthorized"}, status=status.HTTP_401_UNAUTHORIZED)

    from computing.pending_geoserver_sync import (
        serialize_unsynced_layers,
        unsynced_gee_layers_queryset,
        unsynced_local_layers_queryset,
    )

    queryset_for = (
        unsynced_gee_layers_queryset
        if request.query_params.get("source") == "gee"
        else unsynced_local_layers_queryset
    )
    force = parse_bool(request.query_params.get("force", False))
    try:
        st_u, dt_u, bl_u = _resolve_computing_admin_names(
            request.query_params.get("state"),
            request.query_params.get("district"),
            request.query_params.get("block") or request.query_params.get("tehsil"),
            lowercase=False,
        )
        queryset = queryset_for(
            st_u,
            dt_u,
            bl_u,
            request.query_params.get("layer_type"),
            force,
        )
    except ValueError as e:
        return Response({"error": str(e)}, status=status.HTTP_400_BAD_REQUEST)
    return Response({"layers": serialize_unsynced_layers(queryset)})


@api_view(["POST"])
@authentication_classes([])
@permission_classes([AllowAny])
@schema(None)
def sync_local_layers_to_geoserver(request):
    """
    Run on the local compute instance. Queues the GeoServer push of locally
    generated and GEE-generated layers of active tehsils; all fields are
    optional. GEE layers are reported under the "gee" key of the response.
    Body: {"state", "district", "block", "layer_type", "dry_run",
    "source": "all" | "local" | "gee", "gee_account_id", "force",
    "skip_boundaries"}. ``force`` re-pushes layers already marked as synced;
    ``skip_boundaries`` leaves the tehsil admin/MWS boundaries alone.
    Requires the X-Api-Key header to match PROD_BACKEND_API_KEY.
    """
    api_key = getattr(settings, "PROD_BACKEND_API_KEY", "")
    if not api_key or request.headers.get("X-Api-Key") != api_key:
        return Response({"error": "Unauthorized"}, status=status.HTTP_401_UNAUTHORIZED)

    from computing.pending_geoserver_sync import queue_unsynced_layers

    d = request.data
    swap_stac = (
        parse_bool(d.get("swap_stac_to_geoserver"))
        if "swap_stac_to_geoserver" in d and d.get("swap_stac_to_geoserver") is not None
        else None
    )
    upload_stac_to_s3 = (
        parse_bool(d.get("upload_stac_to_s3"))
        if "upload_stac_to_s3" in d and d.get("upload_stac_to_s3") is not None
        else None
    )
    try:
        summary = queue_unsynced_layers(
            d.get("state"),
            d.get("district"),
            d.get("block"),
            layer_type=d.get("layer_type"),
            dry_run=parse_bool(d.get("dry_run", False)),
            source=d.get("source", "all"),
            gee_account_id=d.get("gee_account_id"),
            force=parse_bool(d.get("force", False)),
            sync_boundaries=not parse_bool(d.get("skip_boundaries", False)),
            skip_stac=parse_bool(d.get("skip_stac", True)),
            swap_stac_to_geoserver=swap_stac,
            upload_stac_to_s3=upload_stac_to_s3,
        )
    except ValueError as e:
        return Response({"error": str(e)}, status=status.HTTP_400_BAD_REQUEST)
    except Exception as e:
        logger.exception("sync_local_layers_to_geoserver failed")
        return Response({"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)
    return Response(summary, status=status.HTTP_200_OK)


@api_view(["GET"])
@schema(None)
def missing_layers(request):
    try:
        result = missing_layer_for_all_workspace()
        return Response({"result": result}, status=status.HTTP_200_OK)
    except Exception as e:
        logger.exception("Exception in get_layers_for_workspace api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["GET"])
@schema(None)
def refresh_layer_cache(request, workspace=None):
    clear_layer_cache(workspace)
    return Response({"message": f"Cache cleared for: {workspace or 'all workspaces'}"})


@api_view(["POST"])
@schema(None)
@sync_layer_generation_if_enabled
def generate_fabdem_layer(request):
    logger.info("Inside generate DEM raster and vector layer API.")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        gee_account_id = request.data.get("gee_account_id")
        generate_dem_layer.apply_async(
            args=[state, district, block, gee_account_id], queue="nrm"
        )
        return Response(
            {"Success": "Successfully initiated"}, status=status.HTTP_200_OK
        )
    except Exception as e:
        logger.exception("Exception in generate DEM raster and vector layer")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@sync_layer_generation_if_enabled
def generate_spei(request):
    logger.info("Inside generate_spei API.")
    try:
        aez = request.data.get("aez")
        start_year = request.data.get("start_year")
        end_year = request.data.get("end_year")
        gee_account_id = request.data.get("gee_account_id")
        overwrite = parse_bool(request.data.get("overwrite", False))

        generate_spei_pipeline.apply_async(
            args=[aez, start_year, end_year, gee_account_id, overwrite], queue="nrm"
        )
        return Response(
            {"Success": "Successfully initiated generate_spei task"},
            status=status.HTTP_200_OK,
        )
    except Exception as e:
        logger.exception("Exception in generate_spei api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@sync_layer_generation_if_enabled
def drought_resilience_resistance(request):
    logger.info("Inside drought_resilience_resistance API.")
    try:
        aez = request.data.get("aez")
        start_year = request.data.get("start_year")
        end_year = request.data.get("end_year")
        gee_account_id = request.data.get("gee_account_id")

        run_drought_resistance_resilience.apply_async(
            args=[aez, start_year, end_year, gee_account_id], queue="nrm"
        )
        return Response(
            {
                "Success": "Successfully drought_resilience_resistance generate_spei task"
            },
            status=status.HTTP_200_OK,
        )
    except Exception as e:
        logger.exception("Exception in drought_resilience_resistance api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@sync_layer_generation_if_enabled
def rainfall_resilience_resistance(request):
    logger.info("Inside rainfall_resilience_resistance API.")
    try:
        aez = request.data.get("aez")
        start_year = request.data.get("start_year")
        end_year = request.data.get("end_year")
        gee_account_id = request.data.get("gee_account_id")

        run_rainfall_resistance_resilience.apply_async(
            args=[aez, start_year, end_year, gee_account_id], queue="nrm"
        )
        return Response(
            {
                "Success": "Successfully rainfall_resilience_resistance generate_spei task"
            },
            status=status.HTTP_200_OK,
        )
    except Exception as e:
        logger.exception("Exception in rainfall_resilience_resistance api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@sync_layer_generation_if_enabled
def forest_fire_resilience_resistance(request):
    logger.info("Inside forest_fire_resilience_resistance API.")
    try:
        aez = request.data.get("aez")
        start_year = request.data.get("start_year")
        end_year = request.data.get("end_year")
        gee_account_id = request.data.get("gee_account_id")

        run_forest_fire_resistance_resilience.apply_async(
            args=[aez, start_year, end_year, gee_account_id], queue="nrm"
        )
        return Response(
            {"Success": "Successfully forest_fire_resilience_resistance task"},
            status=status.HTTP_200_OK,
        )
    except Exception as e:
        logger.exception("Exception in forest_fire_resilience_resistance api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@sync_layer_generation_if_enabled
def high_wind_resilience_resistance(request):
    logger.info("Inside run_high_wind_resistance_resilience API.")
    try:
        aez = request.data.get("aez")
        start_year = request.data.get("start_year")
        end_year = request.data.get("end_year")
        gee_account_id = request.data.get("gee_account_id")

        run_high_wind_resistance_resilience.apply_async(
            args=[aez, start_year, end_year, gee_account_id], queue="nrm"
        )
        return Response(
            {"Success": "Successfully run_high_wind_resistance_resilience task"},
            status=status.HTTP_200_OK,
        )
    except Exception as e:
        logger.exception("Exception in run_high_wind_resistance_resilience api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def generate_fabdem_raster_vector(request):
    logger.info("Inside generate DEM raster layer API.")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        gee_account_id = request.data.get("gee_account_id")
        compute = _get_compute_mode(request)
        task = _select_compute_task(
            compute,
            None,
            generate_febdem_raster_vector_clip_local_task,
        )
        if task is None:
            return Response(
                {"Error": "GEE execution not supported for this module."},
                status=status.HTTP_400_BAD_REQUEST,
            )
        task.apply_async(args=[state, district, block, gee_account_id], queue="nrm")
        return Response(
            {"Success": "Successfully initiated"}, status=status.HTTP_200_OK
        )
    except Exception as e:
        logger.exception("Exception in generate DEM raster layer")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def generate_canal_vector(request):
    logger.info("Inside generate canal vector layer API.")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        gee_account_id = request.data.get("gee_account_id")
        compute = _get_compute_mode(request)
        task = _select_compute_task(
            compute,
            canal_vector,
            canal_vector_local_task,
        )
        if task is None:
            return Response(
                {"Error": "GEE execution not supported for this module."},
                status=status.HTTP_400_BAD_REQUEST,
            )
        task.apply_async(args=[state, district, block, gee_account_id], queue="nrm")
        return Response(
            {"Success": f"Successfully initiated {compute} task"},
            status=status.HTTP_200_OK,
        )
    except Exception as e:
        logger.exception("Exception in generate canal vector layer")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def generate_river_data(request):
    logger.info("Inside river data API.")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        gee_account_id = request.data.get("gee_account_id")
        compute = _get_compute_mode(request)
        task = _select_compute_task(
            compute,
            None,
            river_vector_local_task,
        )
        if task is None:
            return Response(
                {"Error": "GEE execution not supported for this module."},
                status=status.HTTP_400_BAD_REQUEST,
            )
        task.apply_async(args=[state, district, block, gee_account_id], queue="nrm")
        return Response(
            {"Success": f"Successfully initiated {compute} task"},
            status=status.HTTP_200_OK,
        )
    except Exception as e:
        logger.exception("Exception in river data api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def generate_drainage_density_data(request):
    logger.info("Inside river data API.")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        gee_account_id = request.data.get("gee_account_id")
        compute = _get_compute_mode(request)
        task = _select_compute_task(
            compute,
            None,
            drainage_density_vector_local_task,
        )
        if task is None:
            return Response(
                {"Error": "GEE execution not supported for this module."},
                status=status.HTTP_400_BAD_REQUEST,
            )
        task.apply_async(args=[state, district, block, gee_account_id], queue="nrm")
        return Response(
            {"Success": f"Successfully initiated {compute} task"},
            status=status.HTTP_200_OK,
        )
    except Exception as e:
        logger.exception("Exception in river data api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def generate_tree_in_grassland(request):
    logger.info("Inside generate_tree_in_grassland API.")
    try:
        location = {
            field: request.data.get(field) for field in ("state", "district", "block")
        }
        missing_fields = [field for field, value in location.items() if not value]
        if missing_fields:
            return Response(
                {"Exception": f"Missing required fields: {', '.join(missing_fields)}"},
                status=status.HTTP_400_BAD_REQUEST,
            )

        compute = _normalize_layer_order_compute(request.data.get("compute") or "gee")
        task = (
            generate_tree_in_grassland_local
            if compute == "local"
            else generate_tree_in_grassland_layer
        )
        kwargs = {field: value.lower() for field, value in location.items()}
        if compute == "gee":
            kwargs.update(
                start_year=request.data.get("start_year"),
                end_year=request.data.get("end_year"),
                gee_account_id=request.data.get("gee_account_id"),
            )
        task.apply_async(kwargs=kwargs, queue="nrm")
        return Response(
            {"Success": f"Tree in Grassland {compute} task initiated"},
            status=status.HTTP_200_OK,
        )
    except ValueError as e:
        return Response({"Exception": str(e)}, status=status.HTTP_400_BAD_REQUEST)
    except Exception as e:
        logger.exception("Exception in generate_tree_in_grassland api")
        return Response(
            {"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR
        )


@api_view(["POST"])
@schema(None)
@sync_layer_generation_if_enabled
def forest_fringe_degradation(request):
    logger.info("Inside forest_fringe_degradation API.")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        gee_account_id = request.data.get("gee_account_id")
        generate_forest_fringe_degradation.apply_async(
            kwargs={
                "state": state,
                "district": district,
                "block": block,
                "gee_account_id": gee_account_id,
            },
            queue="nrm",
        )
        return Response(
            {"Success": "Forest Fringe task initiated"},
            status=status.HTTP_200_OK,
        )
    except Exception as e:
        logger.exception("Exception in generate_forest_fringe api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@sync_layer_generation_if_enabled
def generate_forest_fire(request):
    logger.info("Inside generate_forest_fire API.")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )
        start_year = request.data.get("start_year")
        end_year = request.data.get("end_year")
        gee_account_id = request.data.get("gee_account_id")
        compute = _get_compute_mode(request)
        task = _select_compute_task(
            compute,
            generate_forest_fire_layer,
            generate_forest_fire_local,
        )
        task.apply_async(
            kwargs={
                "state": state,
                "district": district,
                "block": block,
                "start_year": start_year,
                "end_year": end_year,
                "gee_account_id": gee_account_id,
            },
            queue="nrm",
        )
        return Response(
            {"Success": "forest_fire task initiated"},
            status=status.HTTP_200_OK,
        )
    except Exception as e:
        logger.exception("Exception in generate_forest_fire api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["GET"])
@schema(None)
def missing_excel(request):
    try:
        result = check_missing_excel_files()
        return Response({"result": result}, status=status.HTTP_200_OK)
    except Exception as e:
        logger.exception("Exception in missing_excel api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries(default_compute="local")
@sync_layer_generation_if_enabled
def generate_soil_health(request):
    logger.info("Inside generate_soil_health API.")
    try:
        state, district, block = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
            lowercase=True,
        )

        soil_health_local.apply_async(args=[state, district, block], queue="nrm")
        return Response(
            {"Success": f"Successfully initiated generate_soil_health task"},
            status=status.HTTP_200_OK,
        )
    except Exception as e:
        logger.exception("Exception in generate_soil_health api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries()
@sync_layer_generation_if_enabled
def generate_soil_type(request):
    try:
        st, dt, bl = _resolve_computing_admin_names(
            request.data.get("state"),
            request.data.get("district"),
            request.data.get("block") or request.data.get("tehsil"),
        )
        location = {"state": st, "district": dt, "block": bl}
        compute = request.data.get("compute")
        missing_fields = [field for field, value in location.items() if not value]
        if not compute:
            missing_fields.append("compute")
        if missing_fields:
            return Response(
                {"Exception": f"Missing required fields: {', '.join(missing_fields)}"},
                status=status.HTTP_400_BAD_REQUEST,
            )
        if compute.lower() != "local":
            return Response(
                {"Exception": "Soil type only supports compute=local"},
                status=status.HTTP_400_BAD_REQUEST,
            )

        generate_soil_type_local.apply_async(
            kwargs={field: value.lower() for field, value in location.items()},
            queue="nrm",
        )
        return Response(
            {"Success": "Successfully initiated generate_soil_type task"},
            status=status.HTTP_200_OK,
        )
    except Exception as e:
        logger.exception("Exception in generate_soil_type api")
        return Response(
            {"Exception": str(e)},
            status=status.HTTP_500_INTERNAL_SERVER_ERROR,
        )


@api_view(["POST"])
@schema(None)
@sync_layer_generation_if_enabled
def generate_ltp_stp(request):
    logger.info("Inside generate_ltp_stp API.")
    try:
        start_year = request.data.get("start_year")
        end_year = request.data.get("end_year")

        generate_ltp_stp_local.apply_async(args=[start_year, end_year], queue="nrm")
        return Response(
            {"Success": f"Successfully initiated generate_ltp_stp task"},
            status=status.HTTP_200_OK,
        )
    except Exception as e:
        logger.exception("Exception in generate_ltp_stp api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@sync_layer_generation_if_enabled
def generate_ltp_stp_change(request):
    logger.info("Inside generate_ltp_stp API.")
    try:
        start_year = request.data.get("start_year")
        end_year = request.data.get("end_year")

        generate_ltp_stp_change_local.apply_async(
            args=[start_year, end_year], queue="nrm"
        )
        return Response(
            {"Success": f"Successfully initiated generate_ltp_stp task"},
            status=status.HTTP_200_OK,
        )
    except Exception as e:
        logger.exception("Exception in generate_ltp_stp api")
        return Response({"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries(default_compute="local")
@sync_layer_generation_if_enabled
def generate_forest_fringe(request):
    logger.info("Inside generate_forest_fringe API.")
    try:
        location = {
            field: request.data.get(field) for field in ("state", "district", "block")
        }
        missing_fields = [field for field, value in location.items() if not value]
        if missing_fields:
            return Response(
                {"Exception": f"Missing required fields: {', '.join(missing_fields)}"},
                status=status.HTTP_400_BAD_REQUEST,
            )
        generate_forest_fringe_local.apply_async(
            kwargs={field: value.lower() for field, value in location.items()},
            queue="nrm",
        )
        return Response(
            {"Success": "Successfully initiated generate_forest_fringe task"},
            status=status.HTTP_200_OK,
        )
    except Exception as e:
        logger.exception("Exception in generate_forest_fringe api")
        return Response(
            {"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR
        )


def _enqueue_hazard_rt_re_task(request, task, api_name):
    """
    Validate tehsil arguments and enqueue a local hazard Rt/Re class-area task.
    Accepts optional ``start_year`` and ``end_year`` overrides in request body.
    """
    logger.info("Inside %s API.", api_name)
    try:
        location = {
            field: request.data.get(field) for field in ("state", "district", "block")
        }
        missing_fields = [field for field, value in location.items() if not value]
        if missing_fields:
            return Response(
                {"Exception": f"Missing required fields: {', '.join(missing_fields)}"},
                status=status.HTTP_400_BAD_REQUEST,
            )

        kwargs = {
            field: str(value).strip().lower() for field, value in location.items()
        }
        for year_field in ("start_year", "end_year"):
            if request.data.get(year_field) is not None:
                # Reject non-integer years with a 400 instead of a 500.
                try:
                    kwargs[year_field] = int(request.data.get(year_field))
                except (TypeError, ValueError):
                    return Response(
                        {"Exception": f"{year_field} must be an integer year"},
                        status=status.HTTP_400_BAD_REQUEST,
                    )

        task.apply_async(kwargs=kwargs, queue="nrm")
        return Response(
            {"Success": f"Successfully initiated {api_name} task"},
            status=status.HTTP_200_OK,
        )
    except Exception as e:
        logger.exception("Exception in %s api", api_name)
        return Response(
            {"Exception": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR
        )


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries(default_compute="local")
@sync_layer_generation_if_enabled
def generate_drought_rt_re(request):
    """Trigger local per-MWS drought resistance/resilience time-series generation."""
    return _enqueue_hazard_rt_re_task(
        request, drought_rt_re_vector_local, "generate_drought_rt_re"
    )


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries(default_compute="local")
@sync_layer_generation_if_enabled
def generate_forest_fire_rt_re(request):
    """Trigger local per-MWS forest fire resistance/resilience time-series generation."""
    return _enqueue_hazard_rt_re_task(
        request, forest_fire_rt_re_vector_local, "generate_forest_fire_rt_re"
    )


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries(default_compute="local")
@sync_layer_generation_if_enabled
def generate_rainfall_rt_re(request):
    """Trigger local per-MWS extreme rainfall resistance/resilience time-series generation."""
    return _enqueue_hazard_rt_re_task(
        request, rainfall_rt_re_vector_local, "generate_rainfall_rt_re"
    )


@api_view(["POST"])
@schema(None)
@require_local_tehsil_boundaries(default_compute="local")
@sync_layer_generation_if_enabled
def generate_high_wind_rt_re(request):
    """Trigger local per-MWS high wind resistance/resilience time-series generation."""
    return _enqueue_hazard_rt_re_task(
        request, high_wind_rt_re_vector_local, "generate_high_wind_rt_re"
    )
