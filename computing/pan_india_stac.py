"""Pan-India STAC generation (GeoServer URLs for active, local serving URLs for inactive)
and zero-GeoServer-load URL swapping upon tehsil activation.

Key properties:
- Reads raster/vector metadata directly from local disk on the compute host
  (``LocalFileMetadataReader``), putting zero load on GeoServer / EC2.
- Uses GeoServer WCS/WFS URLs for active tehsils and non-expiring (``exp=0``)
  HMAC-signed local download URLs (``public_api.local_layer_serving``) for
  non-active tehsils.
- When a tehsil is later activated and synced to GeoServer, ``swap_activated_tehsils``
  rewrites only the ``data`` asset ``href``/``type`` in place (0 GeoServer hits)
  and performs one targeted S3 upload per tehsil.
"""

from __future__ import annotations

import logging
import os
import re
from collections import defaultdict
from concurrent.futures import ProcessPoolExecutor, as_completed
from multiprocessing import get_context
from pathlib import Path
from typing import Iterable

from django.conf import settings
from django.db import connections

from computing import config_loader
from computing.models import Layer
from computing.pending_geoserver_sync import _resolve_local_path
from computing.STAC_specs import constants as stac_constants
from computing.STAC_specs.stac_collection import (
    STACCollectionGenerator,
    STACConfig,
    sanitize_text,
)
from computing.stac_layer_resolution import stac_task_kwargs_for_layer
from public_api.local_layer_serving import (
    build_local_layer_download_url,
    build_local_path_download_url,
)
from utilities.geoserver_sync_gate import fetch_active_tehsil_keys, _key as _tehsil_key

logger = logging.getLogger(__name__)
_WORKER_GENERATORS: dict[tuple[str, str, str], STACCollectionGenerator] = {}


def _existing_local_file(layer: Layer) -> str | None:
    raw = getattr(layer, "gee_asset_path", None)
    if not raw or str(raw).startswith("projects/"):
        return None
    entry = {
        "state": getattr(layer.state, "state_name", "") if layer.state_id else "",
        "district": getattr(layer.district, "district_name", "") if layer.district_id else "",
        "block": getattr(layer.block, "tehsil_name", "") if layer.block_id else "",
        "workspace": getattr(layer.dataset, "workspace", "") if layer.dataset_id else "",
        "layer_type": getattr(layer.dataset, "layer_type", "") if layer.dataset_id else "",
    }
    resolved = _resolve_local_path(str(raw), entry=entry)
    if resolved and os.path.isfile(resolved):
        return resolved
    for ext in (".gpkg", ".tif", ".tiff", ".geojson"):
        cand = f"{resolved}{ext}"
        if os.path.isfile(cand):
            return cand
    return None


def _build_non_expiring_local_url(layer: Layer) -> str | None:
    """Sign a permanent (exp=0) local download URL for STAC."""
    orig_ttl = getattr(settings, "LOCAL_LAYER_URL_TTL_SECONDS", 0)
    try:
        # Force exp=0 for static STAC catalogs even if API TTL is non-zero
        settings.LOCAL_LAYER_URL_TTL_SECONDS = 0
        return build_local_layer_download_url(layer)
    finally:
        settings.LOCAL_LAYER_URL_TTL_SECONDS = orig_ttl


def _build_non_expiring_local_url_for_path(
    raw_path: str,
    *,
    state: str = "",
    district: str = "",
    block: str = "",
    workspace: str = "",
    layer_type: str = "",
) -> str | None:
    """Sign a permanent (exp=0) local download URL directly from a disk path."""
    orig_ttl = getattr(settings, "LOCAL_LAYER_URL_TTL_SECONDS", 0)
    try:
        settings.LOCAL_LAYER_URL_TTL_SECONDS = 0
        return build_local_path_download_url(
            raw_path,
            state=state,
            district=district,
            block=block,
            workspace=workspace,
            layer_type=layer_type,
        )
    finally:
        settings.LOCAL_LAYER_URL_TTL_SECONDS = orig_ttl


# Declarative mapping from local compute disk directories under
# ``<DATA_DIR>/layers/<state>/<district>/<block>/`` to STAC ``layer_mapping.csv``
# layer names. Used by ``--from-disk`` so Pan-India STAC builds do not depend on
# a local Postgres ``Layer`` table (the authoritative DB lives on EC2).
DISK_LAYER_SPECS: tuple[dict, ...] = (
    {
        "rel_dir": "SOGE_vector",
        "stac_layer_name": "stage_of_groundwater_extraction_vector",
        "layer_type": "vector",
        "workspace": "soge",
        "group": "soge",
        "pattern": re.compile(r"^soge_vector_.*_(?P<year>\d{4})\.gpkg$"),
        "pick": "latest_year",
    },
    {
        "rel_dir": "agroecological",
        "stac_layer_name": "agroecological_vector",
        "layer_type": "vector",
        "workspace": "agroecological",
        "group": "agroecological",
        "pattern": re.compile(r".*_agroecological\.gpkg$"),
    },
    {
        "rel_dir": "antyodaya20",
        "stac_layer_name": "antyodaya_2020_vector",
        "layer_type": "vector",
        "workspace": "antyodaya_2020",
        "group": "antyodaya",
        "pattern": re.compile(r"^antyodaya20_.*\.gpkg$"),
    },
    {
        "rel_dir": "aquifer_vector",
        "stac_layer_name": "aquifer_vector",
        "layer_type": "vector",
        "workspace": "aquifer",
        "group": "aquifer",
        "pattern": re.compile(r"^aquifer_vector_.*\.gpkg$"),
    },
    {
        "rel_dir": "canal",
        "stac_layer_name": "canal_vector",
        "layer_type": "vector",
        "workspace": "canal",
        "group": "canal",
        "pattern": re.compile(r".*_canal_vector\.gpkg$"),
    },
    {
        "rel_dir": "catchment_area_singleflow",
        "stac_layer_name": "catchment_area_singleflow_raster",
        "layer_type": "raster",
        "workspace": "catchment_area_singleflow",
        "group": "catchment_area",
        "pattern": re.compile(r"^catchment_area_.*_raster\.tif$"),
    },
    {
        "rel_dir": "change_detection/change_detection_local",
        "stac_layer_name": "change_tree_cover_gain_raster",
        "layer_type": "raster",
        "workspace": "change_detection",
        "group": "change_detection",
        "pattern": re.compile(r"^change_.*_Afforestation.*\.tif$"),
    },
    {
        "rel_dir": "change_detection/change_detection_local",
        "stac_layer_name": "change_tree_cover_loss_raster",
        "layer_type": "raster",
        "workspace": "change_detection",
        "group": "change_detection",
        "pattern": re.compile(r"^change_.*_Deforestation.*\.tif$"),
    },
    {
        "rel_dir": "change_detection/change_detection_local",
        "stac_layer_name": "change_cropping_reduction_raster",
        "layer_type": "raster",
        "workspace": "change_detection",
        "group": "change_detection",
        "pattern": re.compile(r"^change_.*_Degradation.*\.tif$"),
    },
    {
        "rel_dir": "change_detection/change_detection_local",
        "stac_layer_name": "change_urbanization_raster",
        "layer_type": "raster",
        "workspace": "change_detection",
        "group": "change_detection",
        "pattern": re.compile(r"^change_.*_Urbanization.*\.tif$"),
    },
    {
        "rel_dir": "change_detection/change_detection_local",
        "stac_layer_name": "change_cropping_intensity_raster",
        "layer_type": "raster",
        "workspace": "change_detection",
        "group": "change_detection",
        "pattern": re.compile(r"^change_.*_CropIntensity.*\.tif$"),
    },
    {
        "rel_dir": "change_detection/change_detection_local",
        "stac_layer_name": "change_raster_ShrubChange",
        "layer_type": "raster",
        "workspace": "change_detection",
        "group": "change_detection",
        "pattern": re.compile(r"^change_.*_ShrubChange.*\.tif$"),
    },
    {
        "rel_dir": "change_detection/change_detection_vector_local",
        "stac_layer_name": "change_tree_cover_gain_vector",
        "layer_type": "vector",
        "workspace": "change_detection",
        "group": "change_detection",
        "pattern": re.compile(r"^change_vector_.*_Afforestation.*\.gpkg$"),
    },
    {
        "rel_dir": "change_detection/change_detection_vector_local",
        "stac_layer_name": "change_tree_cover_loss_vector",
        "layer_type": "vector",
        "workspace": "change_detection",
        "group": "change_detection",
        "pattern": re.compile(r"^change_vector_.*_Deforestation.*\.gpkg$"),
    },
    {
        "rel_dir": "change_detection/change_detection_vector_local",
        "stac_layer_name": "change_cropping_reduction_vector",
        "layer_type": "vector",
        "workspace": "change_detection",
        "group": "change_detection",
        "pattern": re.compile(r"^change_vector_.*_Degradation.*\.gpkg$"),
    },
    {
        "rel_dir": "change_detection/change_detection_vector_local",
        "stac_layer_name": "change_urbanization_vector",
        "layer_type": "vector",
        "workspace": "change_detection",
        "group": "change_detection",
        "pattern": re.compile(r"^change_vector_.*_Urbanization.*\.gpkg$"),
    },
    {
        "rel_dir": "change_detection/change_detection_vector_local",
        "stac_layer_name": "change_cropping_intensity_vector",
        "layer_type": "vector",
        "workspace": "change_detection",
        "group": "change_detection",
        "pattern": re.compile(r"^change_vector_.*_CropIntensity.*\.gpkg$"),
    },
    {
        "rel_dir": "change_detection/change_detection_vector_local",
        "stac_layer_name": "change_vector_ShrubChange",
        "layer_type": "vector",
        "workspace": "change_detection",
        "group": "change_detection",
        "pattern": re.compile(r"^change_vector_.*_ShrubChange.*\.gpkg$"),
    },
    {
        "rel_dir": "cropping_intensity",
        "stac_layer_name": "cropping_intensity_vector",
        "layer_type": "vector",
        "workspace": "crop_intensity",
        "group": "cropping_intensity",
        "pattern": re.compile(r".*_intensity\.gpkg$"),
        "exclude": re.compile(r"_ZOI\.gpkg$"),
    },
    {
        "rel_dir": "distance_nearest_upstream_DL",
        "stac_layer_name": "distance_to_upstream_drainage_line_raster",
        "layer_type": "raster",
        "workspace": "distance_nearest_upstream_DL",
        "group": "distance_to_drainage_line",
        "pattern": re.compile(r"^distance_to_drainage_line_.*_raster\.tif$"),
    },
    {
        "rel_dir": "drainage_density",
        "stac_layer_name": "drainage_density_vector",
        "layer_type": "vector",
        "workspace": "drainage_density",
        "group": "drainage_density",
        "pattern": re.compile(r".*_drainage_density\.gpkg$"),
    },
    {
        "rel_dir": "drainage_lines",
        "stac_layer_name": "drainage_lines_vector",
        "layer_type": "vector",
        "workspace": "drainage",
        "group": "drainage_lines",
        "pattern": re.compile(r".*\.gpkg$"),
    },
    {
        "rel_dir": "drought",
        "stac_layer_name": "drought_frequency_vector",
        "layer_type": "vector",
        "workspace": "cropping_drought",
        "group": "drought",
        "pattern": re.compile(r".*_drought\.gpkg$"),
    },
    {
        "rel_dir": "drought_causality",
        "stac_layer_name": "drought_causality_vector",
        "layer_type": "vector",
        "workspace": "drought_causality",
        "group": "drought_causality",
        "pattern": re.compile(r".*_drought_causality\.gpkg$"),
    },
    {
        "rel_dir": "fabdem",
        "stac_layer_name": "dem_raster",
        "layer_type": "raster",
        "workspace": "dem",
        "group": "dem",
        "pattern": re.compile(r".*_dem_raster\.tif$"),
    },
    {
        "rel_dir": "fabdem",
        "stac_layer_name": "dem_vector",
        "layer_type": "vector",
        "workspace": "dem",
        "group": "dem",
        "pattern": re.compile(r".*_dem_vector\.gpkg$"),
    },
    {
        "rel_dir": "facilities",
        "stac_layer_name": "facilities_proximity_vector",
        "layer_type": "vector",
        "workspace": "facilities_proximity",
        "group": "facilities",
        "pattern": re.compile(r"^facilities_.*\.gpkg$"),
        "exclude": re.compile(r"\.facility_points\.gpkg$"),
    },
    {
        "rel_dir": "factory_csr",
        "stac_layer_name": "factory_csr_vector",
        "layer_type": "vector",
        "workspace": "factory_csr",
        "group": "factory_csr",
        "pattern": re.compile(r".*_factory_csr\.gpkg$"),
    },
    {
        "rel_dir": "forest_fire",
        "stac_layer_name": "forest_fire_vector",
        "layer_type": "vector",
        "workspace": "forest_fire",
        "group": "forest_fire",
        "pattern": re.compile(r".*_forest_fire\.gpkg$"),
    },
    {
        "rel_dir": "forest_fringe",
        "stac_layer_name": "forest_fringe_vector",
        "layer_type": "vector",
        "workspace": "forest_fringes",
        "group": "forest_fringe",
        "pattern": re.compile(r".*_forest_fringe\.gpkg$"),
    },
    {
        "rel_dir": "green_credit",
        "stac_layer_name": "green_credits_vector",
        "layer_type": "vector",
        "workspace": "green_credit",
        "group": "green_credit",
        "pattern": re.compile(r".*_green_credit\.gpkg$"),
    },
    {
        "rel_dir": "hydrology",
        "stac_layer_name": "water_balance_fortnightly_vector",
        "layer_type": "vector",
        "workspace": "mws_layers",
        "group": "hydrology",
        "pattern": re.compile(r"^deltaG_fortnight_.*\.gpkg$"),
    },
    {
        "rel_dir": "hydrology",
        "stac_layer_name": "change_in_well_depth_vector",
        "layer_type": "vector",
        "workspace": "mws_layers",
        "group": "hydrology",
        "pattern": re.compile(r"^deltaG_well_depth_.*\.gpkg$"),
    },
    {
        "rel_dir": "lcw_conflict",
        "stac_layer_name": "lcw_conflict_vector",
        "layer_type": "vector",
        "workspace": "lcw",
        "group": "lcw_conflict",
        "pattern": re.compile(r".*_lcw_conflict\.gpkg$"),
    },
    {
        "rel_dir": "livestocks20",
        "stac_layer_name": "livestocks_vector",
        "layer_type": "vector",
        "workspace": "livestocks",
        "group": "livestocks",
        "pattern": re.compile(r"^livestocks_.*\.gpkg$"),
    },
    {
        "rel_dir": "pm25",
        "stac_layer_name": "pm25",
        "layer_type": "vector",
        "workspace": "pm25",
        "group": "pm25",
        "pattern": re.compile(r"^pm25_.*\.gpkg$"),
    },
    {
        "rel_dir": "rwi",
        "stac_layer_name": "rwi",
        "layer_type": "vector",
        "workspace": "rwi",
        "group": "rwi",
        "pattern": re.compile(r"^rwi_.*\.gpkg$"),
    },
    {
        "rel_dir": "viirs_nightlights",
        "stac_layer_name": "viirs_nightlights",
        "layer_type": "vector",
        "workspace": "viirs_nightlights",
        "group": "viirs_nightlights",
        "pattern": re.compile(r"^viirs_.*\.gpkg$"),
    },
    {
        "rel_dir": "vcf_forest",
        "stac_layer_name": "vcf_forest",
        "layer_type": "vector",
        "workspace": "vcf_forest",
        "group": "vcf_forest",
        "pattern": re.compile(r"^vcf_.*\.gpkg$"),
    },
    {
        "rel_dir": "secc_consumption",
        "stac_layer_name": "secc_consumption",
        "layer_type": "vector",
        "workspace": "secc_consumption",
        "group": "secc_consumption",
        "pattern": re.compile(r"^secc_cons_.*\.gpkg$"),
    },
    {
        "rel_dir": "economic_census13",
        "stac_layer_name": "economic_census",
        "layer_type": "vector",
        "workspace": "economic_census",
        "group": "economic_census",
        "pattern": re.compile(r"^ec13_.*\.gpkg$"),
    },
    {
        "rel_dir": "abp_block_scorecard",
        "stac_layer_name": "abp_block_scorecard",
        "layer_type": "vector",
        "workspace": "abp_block_scorecard",
        "group": "abp",
        "pattern": re.compile(r"^abp_scorecard_.*\.gpkg$"),
    },
    {
        "rel_dir": "abp_block_trajectory",
        "stac_layer_name": "abp_block_trajectory",
        "layer_type": "vector",
        "workspace": "abp_block_trajectory",
        "group": "abp",
        "pattern": re.compile(r"^abp_trajectory_.*\.gpkg$"),
    },
    {
        "rel_dir": "abp_district_profile",
        "stac_layer_name": "abp_district_profile",
        "layer_type": "vector",
        "workspace": "abp_district_profile",
        "group": "abp",
        "pattern": re.compile(r"^abp_district_.*\.gpkg$"),
    },
    {
        "rel_dir": "lulc/lulc_v4_local",
        "stac_layer_name": "land_use_land_cover_raster",
        "layer_type": "raster",
        "workspace": "LULC_level_3",
        "group": "lulc",
        "pattern": re.compile(
            r".*_(?P<year>\d{4})-\d{2}-\d{2}_\d{4}-\d{2}-\d{2}_LULCmap_10m\.tif$"
        ),
        "multi_year": True,
    },
    {
        "rel_dir": "lulc/lulc_vector_local",
        "stac_layer_name": "land_use_land_cover_vector",
        "layer_type": "vector",
        "workspace": "lulc_vector",
        "group": "lulc",
        "pattern": re.compile(r"^lulc_vector_.*\.gpkg$"),
    },
    {
        "rel_dir": "lulc_X_terrain/lulc_plain_clusters_local",
        "stac_layer_name": "lulcXplain_vector",
        "layer_type": "vector",
        "workspace": "terrain_lulc",
        "group": "lulc_x_terrain",
        "pattern": re.compile(r".*_lulc_plain\.gpkg$"),
    },
    {
        "rel_dir": "lulc_X_terrain/lulc_slope_clusters_local",
        "stac_layer_name": "lulcXslope_vector",
        "layer_type": "vector",
        "workspace": "terrain_lulc",
        "group": "lulc_x_terrain",
        "pattern": re.compile(r".*_lulc_slope\.gpkg$"),
    },
    {
        "rel_dir": "natural_depression",
        "stac_layer_name": "natural_depressions_raster",
        "layer_type": "raster",
        "workspace": "natural_depression",
        "group": "natural_depression",
        "pattern": re.compile(r"^natural_depression_.*_raster\.tif$"),
    },
    {
        "rel_dir": "nrega_assets",
        "stac_layer_name": "nrega_vector",
        "layer_type": "vector",
        "workspace": "nrega_assets",
        "group": "nrega",
        "pattern": re.compile(r".*\.gpkg$"),
        "prefer_prefix": "nrega_",
    },
    {
        "rel_dir": "restoration_opportunity",
        "stac_layer_name": "wri_restoration_raster",
        "layer_type": "raster",
        "workspace": "restoration",
        "group": "restoration",
        "pattern": re.compile(r"^restoration_.*_raster\.tif$"),
    },
    {
        "rel_dir": "restoration_opportunity",
        "stac_layer_name": "restoration_vector",
        "layer_type": "vector",
        "workspace": "restoration",
        "group": "restoration",
        "pattern": re.compile(r"^restoration_.*_vector\.gpkg$"),
    },
    {
        "rel_dir": "river",
        "stac_layer_name": "river_vector",
        "layer_type": "vector",
        "workspace": "river",
        "group": "river",
        "pattern": re.compile(r".*_river_vector\.gpkg$"),
    },
    {
        "rel_dir": "site_suitability",
        "stac_layer_name": "site_suitability_raster",
        "layer_type": "raster",
        "workspace": "plantation",
        "group": "site_suitability",
        "pattern": re.compile(r".*_site_suitability_raster\.tif$"),
    },
    {
        "rel_dir": "slope_percentage",
        "stac_layer_name": "slope_percentage_raster",
        "layer_type": "raster",
        "workspace": "slope_percentage",
        "group": "slope_percentage",
        "pattern": re.compile(r".*_slope_percentage_raster\.tif$"),
    },
    {
        "rel_dir": "soil_health",
        "stac_layer_name": "soil_health_vector",
        "layer_type": "vector",
        "workspace": "soil_health_vector",
        "group": "soil_health",
        "pattern": re.compile(r".*_soil_health_vector\.gpkg$"),
    },
    {
        "rel_dir": "soil_health",
        "stac_layer_name": "soil_health_raster_K",
        "layer_type": "raster",
        "workspace": "soil_health_raster",
        "group": "soil_health",
        "pattern": re.compile(r".*_soil_health_raster_K\.tif$"),
    },
    {
        "rel_dir": "soil_health",
        "stac_layer_name": "soil_health_raster_N",
        "layer_type": "raster",
        "workspace": "soil_health_raster",
        "group": "soil_health",
        "pattern": re.compile(r".*_soil_health_raster_N\.tif$"),
    },
    {
        "rel_dir": "soil_health",
        "stac_layer_name": "soil_health_raster_OC",
        "layer_type": "raster",
        "workspace": "soil_health_raster",
        "group": "soil_health",
        "pattern": re.compile(r".*_soil_health_raster_OC\.tif$"),
    },
    {
        "rel_dir": "soil_health",
        "stac_layer_name": "soil_health_raster_OC_OLM",
        "layer_type": "raster",
        "workspace": "soil_health_raster",
        "group": "soil_health",
        "pattern": re.compile(r".*_soil_health_raster_OC_OLM\.tif$"),
    },
    {
        "rel_dir": "soil_health",
        "stac_layer_name": "soil_health_raster_P",
        "layer_type": "raster",
        "workspace": "soil_health_raster",
        "group": "soil_health",
        "pattern": re.compile(r".*_soil_health_raster_P\.tif$"),
    },
    {
        "rel_dir": "soil_type",
        "stac_layer_name": "soil_type_vector",
        "layer_type": "vector",
        "workspace": "soil_type",
        "group": "soil_type",
        "pattern": re.compile(r"^soil_type_.*\.gpkg$"),
    },
    {
        "rel_dir": "stream_order",
        "stac_layer_name": "stream_order_raster",
        "layer_type": "raster",
        "workspace": "stream_order",
        "group": "stream_order",
        "pattern": re.compile(r"^stream_order_.*_raster\.tif$"),
    },
    {
        "rel_dir": "stream_order",
        "stac_layer_name": "stream_order_vector",
        "layer_type": "vector",
        "workspace": "stream_order",
        "group": "stream_order",
        "pattern": re.compile(r"^stream_order_.*_vector\.gpkg$"),
    },
    {
        "rel_dir": "surface_water_bodies",
        "stac_layer_name": "surface_water_bodies_vector",
        "layer_type": "vector",
        "workspace": "swb",
        "group": "surface_water_bodies",
        "pattern": re.compile(r"^surface_waterbodies_.*\.gpkg$"),
    },
    {
        "rel_dir": "terrain/fabdem_local",
        "stac_layer_name": "terrain_raster",
        "layer_type": "raster",
        "workspace": "terrain",
        "group": "terrain",
        "pattern": re.compile(r".*_terrain_raster\.tif$"),
    },
    {
        "rel_dir": "terrain/terrain_clusters_local",
        "stac_layer_name": "terrain_vector",
        "layer_type": "vector",
        "workspace": "terrain",
        "group": "terrain",
        "pattern": re.compile(r".*_cluster\.gpkg$"),
    },
    {
        "rel_dir": "tree_health",
        "stac_layer_name": "tree_canopy_cover_density_raster",
        "layer_type": "raster",
        "workspace": "tree_ccd_raster",
        "group": "tree_health",
        "pattern": re.compile(r"^ccd_raster_.*_(?P<year>\d{4})\.tif$"),
        "multi_year": True,
    },
    {
        "rel_dir": "tree_health",
        "stac_layer_name": "tree_canopy_height_raster",
        "layer_type": "raster",
        "workspace": "tree_ch_raster",
        "group": "tree_health",
        "pattern": re.compile(r"^ch_raster_.*_(?P<year>\d{4})\.tif$"),
        "multi_year": True,
    },
    {
        "rel_dir": "tree_health",
        "stac_layer_name": "ccd_vector_2017_2023",
        "layer_type": "vector",
        "workspace": "tree_ccd_vector",
        "group": "tree_health",
        "pattern": re.compile(r"^ccd_vector_.*\.gpkg$"),
    },
    {
        "rel_dir": "tree_health",
        "stac_layer_name": "ch_vector_2017_2023",
        "layer_type": "vector",
        "workspace": "canopy_height_vector",
        "group": "tree_health",
        "pattern": re.compile(r"^ch_vector_.*\.gpkg$"),
    },
    {
        "rel_dir": "tree_health",
        "stac_layer_name": "tree_cover_change_raster",
        "layer_type": "raster",
        "workspace": "tree_overall_raster",
        "group": "tree_health",
        "pattern": re.compile(r"^overall_change_raster_.*\.tif$"),
    },
    {
        "rel_dir": "tree_health",
        "stac_layer_name": "tree_cover_change_vector",
        "layer_type": "vector",
        "workspace": "tree_overall_vector",
        "group": "tree_health",
        "pattern": re.compile(r"^overall_change_vector_.*\.gpkg$"),
    },
    {
        "rel_dir": "tree_in_grassland",
        "stac_layer_name": "tree_in_grassland_vector",
        "layer_type": "vector",
        "workspace": "tree_in_grassland",
        "group": "tree_in_grassland",
        "pattern": re.compile(r".*_tree_in_grassland\.gpkg$"),
    },
    {
        "rel_dir": "zoi",
        "stac_layer_name": "swb_waterbodies_ZoI_vector",
        "layer_type": "vector",
        "workspace": "swb",
        "group": "zoi",
        "pattern": re.compile(r"^waterbodies_zoi_.*\.gpkg$"),
    },
)

_ADMIN_BOUNDARY_SPEC = {
    "base_subdir": "base_layers/admin-boundary/output",
    "stac_layer_name": "admin_boundaries_vector",
    "layer_type": "vector",
    "workspace": "panchayat_boundaries",
    "group": "admin_boundary",
    "pattern": re.compile(r".*\.(geojson|gpkg)$"),
}


def _spec_matches_layer_filter(spec: dict, layer_type_filter: str | None) -> bool:
    if not layer_type_filter:
        return True
    needle = re.sub(r"[^a-z0-9]", "", layer_type_filter.lower())
    candidates = [
        spec["stac_layer_name"],
        spec.get("group", ""),
        spec.get("workspace", ""),
        spec.get("rel_dir", "").split("/")[0],
    ]
    return any(re.sub(r"[^a-z0-9]", "", c.lower()) == needle for c in candidates if c)


def _select_matching_files(folder: str, spec: dict) -> list[tuple[str, str]]:
    """Return list of ``(year_str, full_path)`` matching ``spec`` inside ``folder``."""
    if not os.path.isdir(folder):
        return []
    pattern = spec["pattern"]
    exclude = spec.get("exclude")
    matches = []
    try:
        entries = list(os.scandir(folder))
    except OSError:
        return []
    for entry in entries:
        if not entry.is_file():
            continue
        name = entry.name
        if exclude and exclude.search(name):
            continue
        m = pattern.match(name)
        if not m:
            continue
        year = m.groupdict().get("year") or ""
        matches.append((year, name, entry.path))
    if not matches:
        return []

    if spec.get("multi_year"):
        by_year: dict[str, tuple[str, str]] = {}
        for year, name, path in sorted(matches, key=lambda x: (x[0], x[1])):
            by_year[year] = (year, path)
        return [by_year[y] for y in sorted(by_year.keys())]

    if spec.get("pick") == "latest_year":
        matches.sort(key=lambda x: (int(x[0]) if x[0].isdigit() else 0, x[1]))
        return [("", matches[-1][2])]

    prefer_prefix = spec.get("prefer_prefix")
    if prefer_prefix:
        preferred = [x for x in matches if x[1].startswith(prefer_prefix)]
        if preferred:
            matches = preferred

    # Prefer .geojson over .gpkg for admin boundaries if both exist; otherwise latest sorted name
    if spec.get("stac_layer_name") == "admin_boundaries_vector":
        geojsons = [x for x in matches if x[1].endswith(".geojson")]
        if geojsons:
            matches = geojsons

    matches.sort(key=lambda x: x[1])
    return [("", matches[-1][2])]


def plan_pan_india_stac_from_disk(
    *,
    mode: str = "auto",
    state=None,
    district=None,
    block=None,
    layer_type=None,
    limit_tehsils: int | None = None,
    active_keys: frozenset | None = None,
    skip_thumbnails: bool = True,
    local_thumbnails: bool = False,
    data_dir: str | None = None,
):
    """Discover Pan-India STAC targets directly from ``<DATA_DIR>/layers/`` on disk.

    Does not query the local Django ``Layer`` table (useful on compute hosts
    whose authoritative DB lives on EC2). Active tehsil membership is still
    resolved via ``fetch_active_tehsil_keys()`` (1 lightweight prod API call).
    """
    if mode not in ("auto", "local", "geoserver"):
        raise ValueError(f"Unsupported mode: {mode!r}")
    if limit_tehsils is not None and limit_tehsils <= 0:
        raise ValueError("--limit-tehsils must be positive.")

    if active_keys is None:
        active_keys = fetch_active_tehsil_keys()

    root_data = Path(data_dir or config_loader.DATA_DIR)
    layers_root = root_data / "layers"
    if not layers_root.is_dir():
        raise ValueError(f"Layers directory does not exist: {layers_root}")

    state_filter = re.sub(r"[^a-z0-9]", "", str(state).lower()) if state else None
    dist_filter = re.sub(r"[^a-z0-9]", "", str(district).lower()) if district else None
    blk_filter = re.sub(r"[^a-z0-9]", "", str(block).lower()) if block else None

    active_specs = [
        s for s in DISK_LAYER_SPECS if _spec_matches_layer_filter(s, layer_type)
    ]
    include_admin = _spec_matches_layer_filter(_ADMIN_BOUNDARY_SPEC, layer_type)
    if layer_type and not active_specs and not include_admin:
        raise ValueError(f"Unknown --layer-type for --from-disk: {layer_type!r}")

    tehsil_dirs: list[tuple[str, str, str, str]] = []
    for st_entry in sorted(os.scandir(layers_root), key=lambda e: e.name):
        if not st_entry.is_dir():
            continue
        if state_filter and re.sub(r"[^a-z0-9]", "", st_entry.name.lower()) != state_filter:
            continue
        for dist_entry in sorted(os.scandir(st_entry.path), key=lambda e: e.name):
            if not dist_entry.is_dir():
                continue
            if dist_filter and re.sub(r"[^a-z0-9]", "", dist_entry.name.lower()) != dist_filter:
                continue
            for blk_entry in sorted(os.scandir(dist_entry.path), key=lambda e: e.name):
                if not blk_entry.is_dir():
                    continue
                if blk_filter and re.sub(r"[^a-z0-9]", "", blk_entry.name.lower()) != blk_filter:
                    continue
                tehsil_dirs.append((st_entry.name, dist_entry.name, blk_entry.name, blk_entry.path))

    tehsil_plans = []
    skipped = []
    layers_found = 0
    tehsils_found = 0

    for st, dist, blk, blk_path in tehsil_dirs:
        is_active = _tehsil_key(st, dist, blk) in active_keys
        if mode == "geoserver" and not is_active:
            continue
        use_local_url = (mode == "local") or (mode == "auto" and not is_active)

        targets = []
        for spec in active_specs:
            folder = os.path.join(blk_path, spec["rel_dir"])
            for year, full_path in _select_matching_files(folder, spec):
                layers_found += 1
                local_url = None
                if use_local_url:
                    local_url = _build_non_expiring_local_url_for_path(
                        full_path,
                        state=st,
                        district=dist,
                        block=blk,
                        workspace=spec["workspace"],
                        layer_type=spec["layer_type"],
                    )
                    if not local_url:
                        skipped.append(
                            {
                                "path": full_path,
                                "reason": "local layer serving URL not configured",
                            }
                        )
                        continue
                targets.append(
                    {
                        "layer_type": spec["layer_type"],
                        "layer_name": spec["stac_layer_name"],
                        "start_year": year,
                        "end_year": year,
                        "layer_ids": [],
                        "local_path": full_path,
                        "local_download_url": local_url,
                        "skip_thumbnail": bool(
                            skip_thumbnails or use_local_url or local_thumbnails
                        ),
                        "local_thumbnail": bool(local_thumbnails),
                        "preserve_existing_thumbnail": True,
                        # Always read metadata locally in --from-disk (0 GeoServer load)
                        "local_only": True,
                    }
                )

        if include_admin:
            admin_dir = os.path.join(
                str(root_data),
                _ADMIN_BOUNDARY_SPEC["base_subdir"],
                st,
                dist,
                blk,
            )
            for year, full_path in _select_matching_files(admin_dir, _ADMIN_BOUNDARY_SPEC):
                layers_found += 1
                local_url = None
                if use_local_url:
                    local_url = _build_non_expiring_local_url_for_path(
                        full_path,
                        state=st,
                        district=dist,
                        block=blk,
                        workspace=_ADMIN_BOUNDARY_SPEC["workspace"],
                        layer_type=_ADMIN_BOUNDARY_SPEC["layer_type"],
                    )
                    if not local_url:
                        skipped.append(
                            {
                                "path": full_path,
                                "reason": "local layer serving URL not configured",
                            }
                        )
                        continue
                targets.append(
                    {
                        "layer_type": _ADMIN_BOUNDARY_SPEC["layer_type"],
                        "layer_name": _ADMIN_BOUNDARY_SPEC["stac_layer_name"],
                        "start_year": "",
                        "end_year": "",
                        "layer_ids": [],
                        "local_path": full_path,
                        "local_download_url": local_url,
                        "skip_thumbnail": bool(
                            skip_thumbnails or use_local_url or local_thumbnails
                        ),
                        "local_thumbnail": bool(local_thumbnails),
                        "preserve_existing_thumbnail": True,
                        "local_only": True,
                    }
                )

        if not targets:
            continue

        tehsils_found += 1
        if limit_tehsils is None or len(tehsil_plans) < limit_tehsils:
            tehsil_plans.append(
                {
                    "state": st,
                    "district": dist,
                    "block": blk,
                    "asset_source": "local" if use_local_url else "geoserver",
                    "targets": targets,
                }
            )

    return {
        "mode": mode,
        "source": "disk",
        "layers_found": layers_found,
        "tehsils_found": tehsils_found,
        "tehsil_plans": tehsil_plans,
        "skipped": skipped,
    }


def pan_india_stac_layers_queryset(
    *,
    state=None,
    district=None,
    block=None,
    layer_type=None,
    only_unsynced_stac=True,
    only_local=True,
):
    """Query locally generated layers across India (both active and non-active tehsils)."""
    queryset = Layer.objects.select_related("dataset", "state", "district", "block")
    if only_local:
        queryset = queryset.filter(misc__is_generated_locally=True)
    if only_unsynced_stac:
        queryset = queryset.filter(is_stac_specs_generated=False)
    if layer_type:
        from computing.bulk_layer_generation import get_layer_sync_filter

        dataset_names, layer_name_prefix = get_layer_sync_filter(layer_type)
        queryset = queryset.filter(dataset__name__in=dataset_names)
        if layer_name_prefix:
            queryset = queryset.filter(layer_name__startswith=layer_name_prefix)
    if state:
        queryset = queryset.filter(state__state_name__iexact=state)
    if district:
        queryset = queryset.filter(district__district_name__iexact=district)
    if block:
        queryset = queryset.filter(block__tehsil_name__iexact=block)
    return queryset.order_by(
        "state__state_name",
        "district__district_name",
        "block__tehsil_name",
        "dataset__name",
        "layer_name",
        "id",
    )


def plan_pan_india_stac(
    *,
    mode: str = "auto",
    state=None,
    district=None,
    block=None,
    layer_type=None,
    force: bool = False,
    limit_tehsils: int | None = None,
    active_keys: frozenset | None = None,
    skip_thumbnails: bool = True,
    local_thumbnails: bool = False,
):
    """Plan Pan-India STAC targets per tehsil.

    ``mode``:
    - ``auto``: active tehsils get GeoServer WCS/WFS URLs; non-active tehsils
      get non-expiring local serving URLs (both reading metadata locally!).
    - ``local``: force local serving URLs for all selected tehsils.
    - ``geoserver``: force GeoServer URLs (active tehsils only).
    """
    if mode not in ("auto", "local", "geoserver"):
        raise ValueError(f"Unsupported mode: {mode!r}")
    if limit_tehsils is not None and limit_tehsils <= 0:
        raise ValueError("--limit-tehsils must be positive.")

    if active_keys is None:
        active_keys = fetch_active_tehsil_keys()

    qs = pan_india_stac_layers_queryset(
        state=state,
        district=district,
        block=block,
        layer_type=layer_type,
        only_unsynced_stac=not force,
        only_local=True,
    )

    grouped = defaultdict(dict)
    skipped = []
    layers_found = 0

    for layer in qs:
        layers_found += 1
        task_kwargs = stac_task_kwargs_for_layer(layer)
        if task_kwargs is None:
            skipped.append({"layer_id": layer.id, "reason": "no STAC mapping"})
            continue

        t_state = task_kwargs["state"]
        t_dist = task_kwargs["district"]
        t_block = task_kwargs["block"]
        is_active = _tehsil_key(t_state, t_dist, t_block) in active_keys

        if mode == "geoserver" and not is_active:
            continue

        use_local_url = (mode == "local") or (mode == "auto" and not is_active)
        local_path = _existing_local_file(layer)
        if use_local_url and not local_path:
            skipped.append({"layer_id": layer.id, "reason": "local file missing"})
            continue

        local_url = _build_non_expiring_local_url(layer) if use_local_url else None
        if use_local_url and not local_url:
            skipped.append(
                {
                    "layer_id": layer.id,
                    "reason": "local layer serving URL not configured",
                }
            )
            continue

        tehsil_key = (t_state, t_dist, t_block, "local" if use_local_url else "geoserver")
        dedup_key = (
            task_kwargs["layer_type"],
            task_kwargs["layer_name"],
            task_kwargs["start_year"],
            task_kwargs["end_year"],
        )
        existing = grouped[tehsil_key].get(dedup_key)
        if existing is None:
            grouped[tehsil_key][dedup_key] = {
                "layer_type": task_kwargs["layer_type"],
                "layer_name": task_kwargs["layer_name"],
                "start_year": task_kwargs["start_year"],
                "end_year": task_kwargs["end_year"],
                "layer_ids": [layer.id],
                "local_path": local_path,
                "local_download_url": local_url,
                "skip_thumbnail": bool(skip_thumbnails or use_local_url or local_thumbnails),
                "local_thumbnail": bool(local_thumbnails and local_path),
                "preserve_existing_thumbnail": True,
                "local_only": bool(use_local_url),
            }
        else:
            existing["layer_ids"].append(layer.id)

    sorted_keys = sorted(grouped.keys())
    if limit_tehsils is not None:
        sorted_keys = sorted_keys[:limit_tehsils]

    tehsil_plans = [
        {
            "state": st,
            "district": dist,
            "block": blk,
            "asset_source": src,
            "targets": list(grouped[(st, dist, blk, src)].values()),
        }
        for (st, dist, blk, src) in sorted_keys
    ]
    return {
        "mode": mode,
        "layers_found": layers_found,
        "tehsils_found": len(grouped),
        "tehsil_plans": tehsil_plans,
        "skipped": skipped,
    }


def _get_worker_generator(config: STACConfig) -> STACCollectionGenerator:
    key = (config.local_data_dir, config.stac_files_dir, config.thumbnail_dir)
    gen = _WORKER_GENERATORS.get(key)
    if gen is None:
        gen = STACCollectionGenerator(config=config)
        _WORKER_GENERATORS[key] = gen
    return gen


def _worker_build_tehsil(payload):
    """ProcessPool worker: build items + block collection.json in O(N) for one tehsil."""
    tp, overwrite, upload_to_s3, mark_db, config = payload
    gen = _get_worker_generator(config)
    res = gen.sync_tehsil_layers(
        state=tp["state"],
        district=tp["district"],
        block=tp["block"],
        targets=tp["targets"],
        upload_to_s3=bool(upload_to_s3),
        overwrite=overwrite,
        overwrite_metadata=False,
        batch_write=True,
        update_parents=False,
        mark_db=mark_db,
    )
    return {**res, "asset_source": tp["asset_source"]}


def sync_pan_india_stac(
    *,
    mode: str = "auto",
    state=None,
    district=None,
    block=None,
    layer_type=None,
    force: bool = False,
    from_disk: bool = False,
    data_dir: str | None = None,
    upload_to_s3: bool = False,
    overwrite: bool = False,
    overwrite_metadata: bool = False,
    dry_run: bool = True,
    limit_tehsils: int | None = None,
    skip_thumbnails: bool = True,
    local_thumbnails: bool = False,
    workers: int = 1,
    output_dir: str | None = None,
    active_keys: frozenset | None = None,
    generator: STACCollectionGenerator | None = None,
):
    """Build Pan-India STAC items in O(N) per tehsil, optionally parallelized across local workers."""
    if workers < 1:
        raise ValueError("--workers must be >= 1.")

    if from_disk:
        plan = plan_pan_india_stac_from_disk(
            mode=mode,
            state=state,
            district=district,
            block=block,
            layer_type=layer_type,
            limit_tehsils=limit_tehsils,
            active_keys=active_keys,
            skip_thumbnails=skip_thumbnails,
            local_thumbnails=local_thumbnails,
            data_dir=data_dir,
        )
    else:
        plan = plan_pan_india_stac(
            mode=mode,
            state=state,
            district=district,
            block=block,
            layer_type=layer_type,
            force=force,
            limit_tehsils=limit_tehsils,
            active_keys=active_keys,
            skip_thumbnails=skip_thumbnails,
            local_thumbnails=local_thumbnails,
        )
    tehsil_plans = plan["tehsil_plans"]
    config = generator.config if generator is not None else STACConfig.for_local_pan_india(output_dir=output_dir)
    summary = {
        **plan,
        "output_dir": config.local_data_dir,
        "catalog_dir": config.stac_files_dir,
        "thumbnail_dir": config.thumbnail_dir,
        "upload_to_s3": bool(upload_to_s3),
        "workers": int(workers),
        "local_thumbnails": bool(local_thumbnails),
        "tehsils_selected": len(tehsil_plans),
        "tehsils_processed": 0,
        "targets_built": 0,
        "targets_failed": 0,
        "s3_sync_failures": 0,
        "tehsil_results": [],
    }
    if dry_run or not tehsil_plans:
        return summary

    generator = generator or STACCollectionGenerator(config=config)
    if overwrite_metadata:
        generator.metadata.refresh_metadata()

    # Only flip prod DB is_stac_specs_generated=True when actually syncing to S3.
    mark_db = bool(upload_to_s3 and not from_disk)
    touched_blocks = []
    total_selected = len(tehsil_plans)

    if workers > 1 and len(tehsil_plans) > 1:
        # Ensure all metadata CSVs are cached on disk once before forking workers
        generator.metadata._read_or_fetch_csv(
            generator.config.layer_map_csv,
            stac_constants.LAYER_MAP_GITHUB_URL,
            overwrite_metadata=False,
        )
        generator.metadata._read_or_fetch_csv(
            generator.config.layer_desc_csv,
            stac_constants.LAYER_DESC_GITHUB_URL,
            overwrite_metadata=False,
        )
        generator.metadata._read_or_fetch_csv(
            generator.config.column_desc_csv,
            stac_constants.VECTOR_COLUMN_DESC_GITHUB_URL,
            overwrite_metadata=False,
        )
        connections.close_all()
        worker_payloads = [
            (tp, overwrite, False, False, generator.config)
            for tp in tehsil_plans
        ]
        ctx = get_context("fork")
        with ProcessPoolExecutor(max_workers=workers, mp_context=ctx) as ex:
            futs = [ex.submit(_worker_build_tehsil, p) for p in worker_payloads]
            for fut in as_completed(futs):
                res = fut.result()
                summary["tehsils_processed"] += 1
                summary["targets_built"] += len(res["built"])
                summary["targets_failed"] += len(res["failed"])
                summary["tehsil_results"].append(res)
                if res["built"] and res.get("bbox"):
                    touched_blocks.append(
                        (
                            res["state_slug"],
                            res["district_slug"],
                            res["block_slug"],
                            res["bbox"],
                        )
                    )
                if (
                    summary["tehsils_processed"] % 50 == 0
                    or summary["tehsils_processed"] == total_selected
                ):
                    print(
                        f"[sync_pan_india_stac] progress: "
                        f"{summary['tehsils_processed']}/{total_selected} tehsils "
                        f"(built={summary['targets_built']} failed={summary['targets_failed']})",
                        flush=True,
                    )
        parent_paths = generator.catalog_mgr.reconcile_parents(touched_blocks)
        if upload_to_s3 and touched_blocks:
            upload_targets = list(parent_paths)
            for st_s, d_s, b_s, _ in touched_blocks:
                upload_targets.append(generator.catalog_mgr._block_dir(st_s, d_s, b_s))
            if local_thumbnails and os.path.isdir(generator.config.thumbnail_dir):
                upload_targets.append(generator.config.thumbnail_dir)
            synced = bool(generator._sync_s3(paths=sorted(set(upload_targets))))
            if not synced:
                summary["s3_sync_failures"] += 1
            elif mark_db:
                from computing.STAC_specs.stac_collection import _mark_layer_stac_generated

                for res in summary["tehsil_results"]:
                    for entry in res["built"]:
                        for lid in entry.get("layer_ids") or []:
                            if lid:
                                _mark_layer_stac_generated(lid)
    else:
        for tp in tehsil_plans:
            res = generator.sync_tehsil_layers(
                state=tp["state"],
                district=tp["district"],
                block=tp["block"],
                targets=tp["targets"],
                upload_to_s3=bool(upload_to_s3),
                overwrite=overwrite,
                overwrite_metadata=False,
                batch_write=True,
                update_parents=False,
                mark_db=mark_db,
            )
            summary["tehsils_processed"] += 1
            summary["targets_built"] += len(res["built"])
            summary["targets_failed"] += len(res["failed"])
            if upload_to_s3 and res["built"] and res["s3_synced"] is False:
                summary["s3_sync_failures"] += 1
            summary["tehsil_results"].append({**res, "asset_source": tp["asset_source"]})
            if res["built"] and res.get("bbox"):
                touched_blocks.append(
                    (
                        res["state_slug"],
                        res["district_slug"],
                        res["block_slug"],
                        res["bbox"],
                    )
                )
        parent_paths = generator.catalog_mgr.reconcile_parents(touched_blocks)
        if upload_to_s3 and parent_paths:
            if not generator._sync_s3(paths=sorted(set(parent_paths))):
                summary["s3_sync_failures"] += 1

    return summary


def swap_activated_tehsils_stac(
    locations: Iterable,
    *,
    upload_to_s3: bool = False,
    keep_local_alternate: bool = True,
    dry_run: bool = True,
    output_dir: str | None = None,
    generator: STACCollectionGenerator | None = None,
):
    """Swap local-serving STAC URLs to GeoServer URLs for newly activated tehsils."""
    generator = generator or STACCollectionGenerator(
        config=STACConfig.for_local_pan_india(output_dir=output_dir)
    )
    results = []
    total_swapped = 0
    total_already = 0
    total_skipped = 0
    s3_failures = 0

    for loc in locations:
        res = generator.swap_tehsil_urls_to_geoserver(
            loc.state,
            loc.district,
            loc.block,
            upload_to_s3=bool(upload_to_s3),
            keep_local_alternate=keep_local_alternate,
            dry_run=dry_run,
        )
        total_swapped += len(res["swapped"])
        total_already += res["already_geoserver"]
        total_skipped += len(res["skipped"])
        if upload_to_s3 and not dry_run and res["swapped"] and res["s3_synced"] is False:
            s3_failures += 1
        if res["swapped"] or res["skipped"]:
            results.append(res)

    return {
        "tehsils_checked": len(list(locations)) if not isinstance(locations, list) else len(locations),
        "tehsils_with_swaps": sum(1 for r in results if r["swapped"]),
        "items_swapped": total_swapped,
        "items_already_geoserver": total_already,
        "items_skipped": total_skipped,
        "s3_failures": s3_failures,
        "results": results,
    }
