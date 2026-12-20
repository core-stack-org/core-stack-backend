# import
from enum import IntEnum

from nrm_app.settings import (
    GCS_BUCKET_NAME as SETTINGS_GCS_BUCKET_NAME,
    GEE_STORAGE_PROJECT,
    GEE_STORAGE_PROJECT_HELPER,
    GEOSERVER_URL,
    ARCHIVE_DATA_DIR,
    BASE_DATA_DIR,
)

from computing.config_loader import (
    ADMIN_BOUNDARY_INPUT_DIR as _ADMIN_BOUNDARY_INPUT_DIR,
    ADMIN_BOUNDARY_OUTPUT_DIR as _ADMIN_BOUNDARY_OUTPUT_DIR,
    DATA_DIR as _DATA_DIR,
    SOI_TEHSIL_PATH as _SOI_TEHSIL_PATH,
)

# Directory Path (resolved from DATA_DIR, see computing/config_loader.py)
ADMIN_BOUNDARY_INPUT_DIR = str(_ADMIN_BOUNDARY_INPUT_DIR)
ADMIN_BOUNDARY_OUTPUT_DIR = str(_ADMIN_BOUNDARY_OUTPUT_DIR)

# Canonical local pipeline resources. Runtime pipelines read these defaults
# directly; their YAML `sources` entries are optional test overrides.
BASE_RESOURCES_DIR = str(_DATA_DIR / "base_resources")
ADMIN_BOUNDARY_GPKG = f"{BASE_RESOURCES_DIR}/cs_admin_standard.gpkg"
FACILITIES_GPKG = f"{BASE_RESOURCES_DIR}/cs_pan_india_facilities.gpkg"
ANTYODAYA_2020_CSV = f"{BASE_RESOURCES_DIR}/cs_antyodaya_2020_cluster_analysis.csv"
LIVESTOCK_CENSUS_20_CSV = f"{BASE_RESOURCES_DIR}/cs_livestock_census_20.csv"
MULTILEVEL_RESOURCES_DIR = f"{BASE_RESOURCES_DIR}/multilevel"
SHRID_KEYS_SQLITE = f"{MULTILEVEL_RESOURCES_DIR}/shrid_keys.sqlite"
ADMIN_SHRID_CROSSWALK_SQLITE = f"{MULTILEVEL_RESOURCES_DIR}/cs_admin_shrid_crosswalk.sqlite"
PM25_SQLITE = f"{MULTILEVEL_RESOURCES_DIR}/pm25.sqlite"
RWI_SQLITE = f"{MULTILEVEL_RESOURCES_DIR}/rwi.sqlite"
VIIRS_NIGHTLIGHTS_SQLITE = f"{MULTILEVEL_RESOURCES_DIR}/viirs_nightlights.sqlite"
VCF_FOREST_SQLITE = f"{MULTILEVEL_RESOURCES_DIR}/vcf_forest.sqlite"
SECC_CONSUMPTION_SQLITE = f"{MULTILEVEL_RESOURCES_DIR}/secc_consumption.sqlite"
ECONOMIC_CENSUS_SQLITE = f"{MULTILEVEL_RESOURCES_DIR}/economic_census.sqlite"
ABP_RESOURCES_DIR = f"{BASE_RESOURCES_DIR}/abp"
ADMIN_ABP_CROSSWALK_SQLITE = f"{ABP_RESOURCES_DIR}/cs_admin_abp_crosswalk.sqlite"
ABP_BLOCK_SCORECARD_SQLITE = f"{ABP_RESOURCES_DIR}/abp_block_scorecard.sqlite"
ABP_BLOCK_TRAJECTORY_SQLITE = f"{ABP_RESOURCES_DIR}/abp_block_trajectory.sqlite"
ABP_DISTRICT_PROFILE_SQLITE = f"{ABP_RESOURCES_DIR}/abp_district_profile.sqlite"

NREGA_ASSETS_INPUT_DIR = "data/nrega_assets/input"
NREGA_ASSETS_OUTPUT_DIR = "data/nrega_assets/output"

MERGE_MWS_PATH = "data/merge_mws"

RASTERS_PATH = "data/rasters"
CROP_GRID_PATH = "data/crop_grid"
FARM_BOUNDARIES_PATH = f"{ARCHIVE_DATA_DIR}/farm_boundaries"
LOCAL_ET_RASTERS_PATH = f"{ARCHIVE_DATA_DIR}"

KML_PATH = "data/kml/"
SHAPEFILE_DIR = "data/kml/shapefiles"

DRAINAGE_LINES_SHAPEFILES = "data/drainage_lines/input"
BASIN_BOUNDARIES = "data/drainage_lines/input/basin_boundaries"
DRAINAGE_LINES_OUTPUT = "data/drainage_lines/output"
DRAINAGE_DENSITY_OUTPUT = "data/drainage_density"

LITHOLOGY_PATH = "data/lithology/"
SITE_DATA_PATH = "data/site_data"

WHATSAPP_MEDIA_PATH = "data/whatsapp_media/"


# MARK: ODK URLs
ODK_BASE_URL = "https://odk.core-stack.org/v1/projects/"
ODK_URL_SESSION = "https://odk.core-stack.org/v1/sessions"
ODK_PROJECT_ID = "2"

# Resource Mapping
ODK_URL_settlement = (
    ODK_BASE_URL
    + ODK_PROJECT_ID
    + "/forms/Add_Settlements_form%20_V1.0.1.svc/Submissions"
)
ODK_URL_well = (
    ODK_BASE_URL + ODK_PROJECT_ID + "/forms/Add_well_form_V1.0.1.svc/Submissions"
)
ODK_URL_waterbody = (
    ODK_BASE_URL + ODK_PROJECT_ID + "/forms/Add_Waterbodies_Form_V1.0.3.svc/Submissions"
)

ODK_URL_crop = ODK_BASE_URL + ODK_PROJECT_ID + "/forms/crop_form_V1.0.0.svc/Submissions"

# Planning Forms
ODK_URL_gw = (
    ODK_BASE_URL
    + ODK_PROJECT_ID
    + "/forms/NRM_form_propose_new_recharge_structure_V1.0.0.svc/Submissions"
)
ODK_URL_swb = (
    ODK_BASE_URL
    + ODK_PROJECT_ID
    + "/forms/NRM_form_NRM_form_Waterbody_Screen_V1.0.0.svc/Submissions"
)
ODK_URL_agri = (
    ODK_BASE_URL + ODK_PROJECT_ID + "/forms/NRM_form_Agri_Screen_V1.0.0.svc/Submissions"
)
ODK_URL_livelihood = (
    ODK_BASE_URL + ODK_PROJECT_ID + "/forms/NRM%20Livelihood%20Form.svc/Submissions"
)

# Maintenance forms
ODK_URL_WATERBODY_MAINTENANCE = (
    ODK_BASE_URL
    + ODK_PROJECT_ID
    + "/forms/Propose_Maintenance_on_Existing_Water_Recharge_Structures_V1.1.1.svc/Submissions"
)
ODK_URL_RS_WATERBODY_MAINTENANCE = (
    ODK_BASE_URL
    + ODK_PROJECT_ID
    + "/forms/PM_Remote_Sensed_Surface_Water_structure_V1.0.0.svc/Submissions"
)
ODK_URL_GW_MAINTENANCE = (
    ODK_BASE_URL
    + ODK_PROJECT_ID
    + "/forms/NRM_form_NRM_form_Waterbody_Screen_V1.0.0.svc/Submissions"
)
ODK_URL_AGRI_MAINTENANCE = (
    ODK_BASE_URL
    + ODK_PROJECT_ID
    + "/forms/Propose_Maintenance_on_Existing_Irrigation_Structures_V1.1.1.svc/Submissions"
)

# MARK: Sync Offline ODK URLs
ODK_SYNC_URL_SETTLEMENT = (
    ODK_BASE_URL + ODK_PROJECT_ID + "/forms/Add_Settlements_form%20_V1.0.1/submissions"
)
ODK_SYNC_URL_WELL = (
    ODK_BASE_URL + ODK_PROJECT_ID + "/forms/Add_well_form_V1.0.1/submissions"
)
ODK_SYNC_URL_WATER_STRUCTURES = (
    ODK_BASE_URL + ODK_PROJECT_ID + "/forms/Add_Waterbodies_Form_V1.0.3/submissions"
)

ODK_SYNC_URL_CROP = (
    ODK_BASE_URL + ODK_PROJECT_ID + "/forms/crop_form_V1.0.0/submissions"
)

ODK_SYNC_URL_RECHARGE_STRUCTURE = (
    ODK_BASE_URL
    + ODK_PROJECT_ID
    + "/forms/NRM_form_propose_new_recharge_structure_V1.0.0/submissions"
)

ODK_SYNC_URL_IRRIGATION_STRUCTURE = (
    ODK_BASE_URL + ODK_PROJECT_ID + "/forms/NRM_form_Agri_Screen_V1.0.0/submissions"
)

ODK_SYNC_URL_LIVELIHOOD = (
    ODK_BASE_URL + ODK_PROJECT_ID + "/forms/NRM%20Livelihood%20Form/submissions"
)

ODK_SYNC_URL_AGROHORTICULTURE = (
    ODK_BASE_URL + ODK_PROJECT_ID + "/forms/Agrohorticulture/submissions"
)

ODK_SYNC_URL_RS_WATERBODY_MAINTENANCE = (
    ODK_BASE_URL
    + ODK_PROJECT_ID
    + "/forms/PM_Remote_Sensed_Surface_Water_structure_V1.0.0/submissions"
)

ODK_SYNC_URL_WATER_STRUCTURES_MAINTENANCE = (
    ODK_BASE_URL
    + ODK_PROJECT_ID
    + "/forms/NRM_form_NRM_form_Waterbody_Screen_V1.0.0/submissions"
)

ODK_SYNC_URL_GW_MAINTENANCE = (
    ODK_BASE_URL
    + ODK_PROJECT_ID
    + "/forms/Propose_Maintenance_on_Existing_Water_Recharge_Structures_V1.1.1/submissions"
)

ODK_SYNC_URL_AGRI_MAINTENANCE = (
    ODK_BASE_URL
    + ODK_PROJECT_ID
    + "/forms/Propose_Maintenance_on_Existing_Irrigation_Structures_V1.1.1/submissions"
)

ODK_SYNC_URL_GW_FEEDBACK = (
    ODK_BASE_URL
    + ODK_PROJECT_ID
    + "/forms/nrm_groundwater_analysis_feedback_form_V1.0.0/submissions"
)

ODK_SYNC_URL_SWB_FEEDBACK = (
    ODK_BASE_URL
    + ODK_PROJECT_ID
    + "/forms/nrm_waterbody_analysis_feedback_form_V1.0.0/submissions"
)

ODK_SYNC_URL_AGRI_FEEDBACK = (
    ODK_BASE_URL
    + ODK_PROJECT_ID
    + "/forms/nrm_agri_analysis_feedback_form_V1.0.0/submissions"
)

# MARK: GEE Paths
GCS_BUCKET_NAME = SETTINGS_GCS_BUCKET_NAME or "core_stack"

GEE_LITHOLOGY_ASSET_PATH = "projects/ee-corestackdev/assets/apps/mws/"

GEE_ASSET_PATH = f"projects/{GEE_STORAGE_PROJECT}/assets/apps/mws/"
GEE_HELPER_PATH = f"projects/{GEE_STORAGE_PROJECT_HELPER}/assets/apps/mws/"

GEE_PATH_PLANTATION = f"projects/{GEE_STORAGE_PROJECT}/assets/apps/plantation/"
GEE_PATH_PLANTATION_HELPER = (
    f"projects/{GEE_STORAGE_PROJECT_HELPER}/assets/apps/plantation/"
)

GEE_BASE_PATH = f"projects/{GEE_STORAGE_PROJECT}/assets/apps"
GEE_HELPER_BASE_PATH = f"projects/{GEE_STORAGE_PROJECT_HELPER}/assets/apps"

GEE_DATASET_PATH = "projects/corestack-datasets/assets/datasets"
AQUIFER_DATASET_PATH = "projects/corestack-datasets/assets/datasets/Aquifer_vector"
PAN_INDIA_DRAINAGE_LINES_DATASET = (
    "projects/corestack-datasets/assets/datasets/drainage-line/pan_india_drainage_lines"
)
GEE_EXT_DATASET_PATH = "projects/ext-datasets/assets/datasets"
AGROECOLOGICAL_PAN_INDIA_DATASET = (
    "projects/ext-datasets/assets/datasets/Agroecological_space_pan_india"
)

GEE_FACILITIES_DATASET_PATH = (
    "projects/corestack-datasets/assets/datasets/pan_india_facilities"
)

GEE_PATHS = {
    "MWS": {
        "GEE_ASSET_PATH": GEE_BASE_PATH + "/mws/",
        "GEE_HELPER_PATH": GEE_HELPER_BASE_PATH + "/mws/",
    },
    "PLANTATION": {
        "GEE_ASSET_PATH": GEE_BASE_PATH + "/plantation/",
        "GEE_HELPER_PATH": GEE_HELPER_BASE_PATH + "/plantation/",
    },
    "WATERBODY": {
        "GEE_ASSET_PATH": GEE_BASE_PATH + "/waterbody/",
        "GEE_HELPER_PATH": GEE_HELPER_BASE_PATH + "waterbody/",
        "GEE_ASSET_FOLDER": "waterbody/",
    },
}

LULC_V2_RIVER_BASIN_OUTPUT_PATH = (
    "projects/corestack-datasets/assets/datasets/lulc_v2_river_basin/"
)
PAN_INDIA_RIVER_BASIN_LULC_V3_BASE_PATH = (
    "projects/corestack-datasets/assets/datasets/LULC_v3_river_basin/pan_india_lulc_v3"
)
LULC_V3_OUTPUT_ASSET_PATH = "projects/corestack-datasets/assets/datasets/lulc_v3/"
PAN_INDIA_LULC_V3_DATASET = (
    "projects/corestack-datasets/assets/datasets/LULC_v3_river_basin/pan_india_lulc_v3_"
)
PAN_INDIA_LULC_V4_DATASET = (
    "projects/corestack-datasets/assets/datasets/lulc_v4/pan_india/lulc_v4_"
)
PAN_INDIA_LULC_PATH = "projects/corestack-datasets/assets/datasets/LULC_v3_river_basin/pan_india_lulc_v3_2023_2024"


class LulcClass(IntEnum):
    BACKGROUND = 0
    BUILT_UP = 1
    KHARIF_WATER = 2
    KHARIF_RABI_WATER = 3
    KHARIF_RABI_ZAID_WATER = 4
    CROPS = 5
    TREES = 6
    BARREN_LAND = 7
    SINGLE_KHARIF = 8
    SINGLE_NON_KHARIF = 9
    DOUBLE_CROPPING = 10
    TRIPLE_ANNUAL_PERENNIAL = 11
    SHRUBS_SCRUBS = 12
    PLANTATION = 13


# Moderation Constants
filter_query_updated = "$filter=__system/submissionDate ge 2025-11-28T00:00:00.000Z"
filter_query_edited = "$filter=__system/submissionDate lt 2025-11-28T00:00:00.000Z and __system/updatedAt ge 2025-11-28T00:00:00.000Z"
filter_query = (
    "$filter=(day(__system/submissionDate) ge 14 "
    "and month(__system/submissionDate) ge 12 "
    "and year(__system/submissionDate) ge 2025) "
    "or (day(__system/updatedAt) ge 14 "
    "and month(__system/updatedAt) ge 12 "
    "and year(__system/updatedAt) eq 2025)"
)
project_id = 2

# demand vaidator constants
DRAINAGE_LINES_ASSET = (
    "projects/corestack-datasets/assets/datasets/drainage-line/pan_india_drainage_lines"
)
GLOBAL_DRAINAGE_EPS_M = 10.0
GEOSERVER_BASE = (
    GEOSERVER_URL or "https://geoserver.core-stack.org:8443/geoserver/"
).rstrip("/") + "/"
WORKSPACE_URL_END = "wms?service=WMS&request=GetCapabilities"
WORKS_WORKSPACE = "works"
RESOURCES_WORKSPACE = "resources"
LULC_ASSET = "projects/corestack-datasets/assets/datasets/LULC_v3_river_basin/pan_india_lulc_v3_2024_2025"
SRTM_DIGITAL_ELEVATION = "USGS/SRTMGL1_003"
CATCHMENT_ASSET = "projects/ext-datasets/assets/datasets/catchment_area_multiflow"
STREAM_ORDER_ASSET = (
    "projects/corestack-datasets/assets/datasets/Stream_Order_Raster_India"
)

# Datasets
INDIA_LINEAMENTS = "projects/ee-harshita-om/assets/india_lineaments"
CHIRPS_PPT = "UCSB-CHG/CHIRPS/DAILY"
MODIS_TERRA_NET_ET_GAP_FILLED_8_DAY = "MODIS/061/MOD16A2GF"
MODIS_TERRA_SURFACE_REFLECTANCE = "MODIS/061/MOD09A1"
CGWB_BASIN = "projects/corestack-datasets/assets/datasets/CGWB_basin"
SENTINEL2_LEVEL_1C_TOA = "COPERNICUS/S2_HARMONIZED"
LAND_COVER_CLASSIFICATION_10_METER = "GOOGLE/DYNAMICWORLD/V1"
SENTINEL1_GRD = "COPERNICUS/S1_GRD"
DEM_OF_90_M_RESOLUTION = "CGIAR/SRTM90_V4"
CROPLAND_DATASET_PATH = "projects/ee-indiasat/assets/Rasterized_Groundtruth/L2_TrainingData_SAR_TimeSeries_1Year"
LANDSAT7_T1_CALIBERATED_TOA = "LANDSAT/LE07/C02/T1_TOA"
LANDSAT8_T1_CALIBERATED_TOA = "LANDSAT/LC08/C02/T1_TOA"
VEGETATION_INDEX_OF_16_DAY = "MODIS/061/MOD13Q1"
PAN_INDIA_L3_LULC_CLUSTERS = (
    "projects/ee-indiasat/assets/L3_LULC_Clusters/Final_Level3_PanIndia_Clusters"
)
AEZ = "projects/ext-datasets/assets/datasets/Agro_Ecological_Zones"
FACILITIES_DATASET_NAME = "Facilities Proximity"
LCW_PAN_INDIA_DATASET = "projects/ext-datasets/assets/datasets/lcw_conflict_pan_india"
MINING_PAN_INDIA_DATASET = "projects/ext-datasets/assets/datasets/Mining_data_pan_india"
FACTORY_PAN_INDIA_DATASET = (
    "projects/ext-datasets/assets/datasets/Factory_CSR_pan_india"
)
# Folder in the NREGA bucket holding the latest scraped district geojsons.
NREGA_S3_PREFIX = "nrega_04_2026"

GREEN_CREDIT_PAN_INDIA_DATASET = (
    "projects/ext-datasets/assets/datasets/Green_credit_pan_india"
)
HARMONIZED_LANDSAT_SENTINEL = "NASA/HLS/HLSL30/v002"
NBAR_MSI = "NASA/HLS/HLSS30/v002"
SOGE_DATASET = "projects/corestack-datasets/assets/datasets/SOGE_vector_2020"
WRI_LAND_RESTORATION_DATASET = (
    "projects/corestack-datasets/assets/datasets/WRI/LandscapeRestorationOpportunities"
)
MWS_DATASET = (
    "projects/corestack-datasets/assets/datasets/hydrological_boundaries/microwatershed"
)
MWS_CONNECTIVITY_DATASET = (
    "projects/corestack-datasets/assets/datasets/India_mws_connectivity"
)
ET_FLDAS_BOUNDING_BOX = "projects/corestack-datasets-alpha/assets/datasets/ET_FLDAS/ET_fortnight/Hydro_20200111_20200124"
ET_FLDAS_ANNUAL = (
    "projects/corestack-datasets-alpha/assets/datasets/ET_FLDAS/ET_annual/ET_"
)
ET_FLDAS_FORTNIGHT = (
    "projects/corestack-datasets-alpha/assets/datasets/ET_FLDAS/ET_fortnight/Hydro_"
)
GLDAS = "NASA/FLDAS/NOAH01/C/GL/M/V001"
JAXA_PPT = "JAXA/GPM_L3/GSMaP/v6/operational"
GLOBAL_HYDROLOGIC_SOIL_GROUPS = "projects/ext-datasets/assets/datasets/HYSOGs250m"
PRINCIPAL_AQUIFER = "projects/ext-datasets/assets/datasets/principalAquifer"
INDIA_SAT_LULC_V3_PAN_INDIA = "/LULC_v3_river_basin/pan_india_lulc_v3_"
ROAD_DRRP = "projects/ext-datasets/assets/datasets/Road_DRRP/"
WWF_HYDROSHEDS_DRAINAGE_DIRECTION = "WWF/HydroSHEDS/03DIR"
PAN_INDIA_RASTER_FABDEM = "projects/corestack-datasets/assets/datasets/terrain/pan_india_terrain_raster_fabdem"
SOI_TEHSIL = str(_SOI_TEHSIL_PATH)
AEZ_GEOJSON = f"{BASE_DATA_DIR}/AEZ_GeoJSON.geojson"
FABDEM = "projects/sat-io/open-datasets/FABDEM"
WATERREJUVENATION = "projects/ee-corestackdev/assets/apps/waterrej/proj1"
WATERREJ_LULCFORM = "projects/ee-corestackdev/assets/apps/waterrej/lulcfrom"
WATER_REJ_GEE_ASSET = "projects/ee-corestackdev/assets/apps/waterbody/"

DISTANCE_TO_UPSTREAM_DL = (
    "projects/ext-datasets/assets/datasets/distance_to_nearest_upstream_DL_raster"
)
SLOPE_PERCENTAGE = "projects/ext-datasets/assets/datasets/slope_percentage_fabdem"
NATURAL_DEPRESSION_EXTERNAL_DATASET = (
    "projects/ext-datasets/assets/datasets/Natural_depression_raster"
)
PAN_INDIA_MWS_PATH = "projects/corestack-datasets/assets/datasets/hydrological_boundaries/microwatershed"
NATURAL_DEPRESSION = (
    "projects/corestack-datasets/assets/datasets/Natural_depression_raster"
)
CATCHMENT_AREA = "projects/ext-datasets/assets/datasets/catchment_area_singleflow"

# CRS
CRS_4326 = "EPSG:4326"

# Algorithm
DROUGHT_ALGORITHM = "MOD09A1-NDVI/NDWI"

# workspace
FACILITIES_GEOSERVER_WORKSPACE = "facilities_proximity"
ANTYODAYA_GEOSERVER_WORKSPACE = "antyodaya_2020"
LIVESTOCK_GEOSERVER_WORKSPACE = "livestocks"
PM25_GEOSERVER_WORKSPACE = "pm25"
RWI_GEOSERVER_WORKSPACE = "rwi"
VIIRS_GEOSERVER_WORKSPACE = "viirs_nightlights"
VCF_GEOSERVER_WORKSPACE = "vcf_forest"
SECC_CONS_GEOSERVER_WORKSPACE = "secc_consumption"
EC13_GEOSERVER_WORKSPACE = "economic_census"
ABP_BLOCK_SCORECARD_GEOSERVER_WORKSPACE = "abp_block_scorecard"
ABP_BLOCK_TRAJECTORY_GEOSERVER_WORKSPACE = "abp_block_trajectory"
ABP_DISTRICT_PROFILE_GEOSERVER_WORKSPACE = "abp_district_profile"

# other
FIRST_COMPUTING_API_PATH = "/api/v1/generate_block_layer/"
WBC = "projects/ext-datasets/assets/datasets/WBC/WBC_"
WATERREJUVENATION_PROJECT = GEE_STORAGE_PROJECT

# Plantation
ANNUAL_PPT = "projects/ee-plantationsitescores/assets/AnnualPrecipitation"
MEAN_ANNUAL_TEMP = "projects/ee-plantationsitescores/assets/MeanAnnualTemp"
ARDITY_INDEX = "projects/ee-plantationsitescores/assets/India-AridityIndex"
REFERENCE_ET = "projects/ee-plantationsitescores/assets/ReferenceEvapotranspiration"
AWC = "projects/ee-plantationsitescores/assets/Raster-AWC_CLASS"
TOPOSOILPH = "projects/ee-plantationsitescores/assets/Raster-T_PH_H2O"
TOPOSOILBD = "projects/ee-plantationsitescores/assets/Raster-T_BULK_DEN"
TOPOSOILOC = "projects/ee-plantationsitescores/assets/Raster-T_OC"
TOPOSOILEC = "projects/ee-plantationsitescores/assets/Raster-T_CEC_SOIL"
TOPOSOILTEXTURE = "projects/ee-plantationsitescores/assets/Raster-T_TEXTURE"
SUBSOILPH = "projects/ee-plantationsitescores/assets/Raster-S_PH_H2O"
SUBSOILBD = "projects/ee-plantationsitescores/assets/Raster-S_BULK_DEN"
SUBSOILOC = "projects/ee-plantationsitescores/assets/Raster-S_OC"
SUBSOILEC = "projects/ee-plantationsitescores/assets/Raster-S_CEC_SOIL"
SUBSOILTEXTURE = "projects/ee-plantationsitescores/assets/Raster-S_USDA_TEX_CLASS"
RASTER_DRAINAGE = "projects/ee-plantationsitescores/assets/Raster-Drainage"
PLANTATION_SITE_SCORE = "projects/ee-plantationsitescores/assets/so_thinned2"

# TREE HEALTH
CCD_RASTER = "projects/corestack-trees/assets/tree_characteristics/modal_ccd_"
CH_RASTER = "projects/corestack-trees/assets/tree_characteristics/modal_ch_"
TREE_OVERALL_CHANGE = (
    "projects/corestack-trees/assets/tree_characteristics/overall_change_2017_2023"
)
LTP_STP_CHANGE = (
    "projects/corestack-trees/assets/tree_characteristics/ltp_stp_change_2017_2024"
)

CANAL_PAN_INDIA_ASSET = "projects/ext-datasets/assets/datasets/Canal_pan_india"
SOI_DISTRICT = "projects/ext-datasets/assets/datasets/SOI_districts"


# Hazard
SPEI3_ASSET_GEE_PATH = (
    "projects/corestack-datasets-alpha/assets/datasets/SPEI_updated/SPEI3"
)
HYBRID_TREE_MASK_GEE_PATH = (
    "projects/corestack-trees/assets/hazards/tree_mask/Hybrid_Tree_AEZ_"
)

DROUGHT_RT_RE_OUTPUT_GEE_PATH = "projects/corestack-trees/assets/hazards/drought_Rt_Re"
WIND_INDEX_OUTPUT_GEE_PATH = "projects/corestack-trees/assets/hazards/wind_index"
WIND_RT_RE_OUTPUT_GEE_PATH = "projects/corestack-trees/assets/hazards/wind_Rt_Re"

FIRE_INDEX_OUTPUT_GEE_PATH = "projects/corestack-trees/assets/hazards/fire_index"
FIRE_RT_RE_OUTPUT_GEE_PATH = "projects/corestack-trees/assets/hazards/fire_Rt_Re"

RAIN_INDEX_OUTPUT_GEE_PATH = "projects/corestack-trees/assets/hazards/rainfall_index"
RAIN_RT_RE_OUTPUT_GEE_PATH = "projects/corestack-trees/assets/hazards/rainfall_Rt_Re"
