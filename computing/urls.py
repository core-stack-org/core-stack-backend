from django.urls import path
from . import api
from .views import layer_status

urlpatterns = [
    path("create_workspace/", api.create_workspace, name="create_workspace"),
    path(
        "generate_block_layer/",
        api.generate_admin_boundary,
        name="generate_block_layer",
    ),
    path("delete_layer/", api.delete_layer, name="delete_layer"),
    path("upload_kml/", api.upload_kml, name="upload_kml"),
    path("generate_mws_layer/", api.generate_mws_layer, name="generate_mws_layer"),
    path(
        "hydrology_fortnightly/",
        api.generate_fortnightly_hydrology,
        name="hydrology_fortnightly",
    ),
    path("hydrology_annual/", api.generate_annual_hydrology, name="hydrology_annual"),
    path(
        "pan-india/hydrology_fortnightly/",
        api.generate_pan_india_fortnightly_hydrology,
        name="pan_india_hydrology_fortnightly",
    ),
    path(
        "pan-india/hydrology_annual/",
        api.generate_pan_india_annual_hydrology,
        name="pan_india_hydrology_annual",
    ),
    path(
        "pan-india/drought_inputs/",
        api.download_pan_india_drought_inputs,
        name="pan_india_drought_inputs",
    ),
    path(
        "pan-india/drought/",
        api.generate_pan_india_drought,
        name="pan_india_drought",
    ),
    path(
        "pan-india/lulc_temporal_correction_six_year/",
        api.generate_pan_india_lulc_temporal_correction_six_year,
        name="pan_india_lulc_temporal_correction_six_year",
    ),
    path(
        "pan-india/lulc_temporal_correction_incremental/",
        api.generate_pan_india_lulc_temporal_correction_incremental,
        name="pan_india_lulc_temporal_correction_incremental",
    ),
    path("runoff_gpu/", api.generate_runoff_gpu, name="runoff_gpu"),
    path("et_download/", api.et_download, name="et_download"),
    path("lulc_for_tehsil/", api.lulc_for_tehsil, name="lulc_for_tehsil"),
    path("lulc_v2_river_basin/", api.lulc_v2_river_basin, name="lulc_v2_river_basin"),
    path("lulc_v3_river_basin/", api.lulc_v3_river_basin, name="lulc_v3_river_basin"),
    path("lulc_clip/", api.lulc_clip, name="lulc_clip"),
    path("lulc_vector/", api.lulc_vector, name="lulc_vector"),
    path("lulc_farm_boundary/", api.lulc_farm_boundary, name="lulc_farm_boundary"),
    path("get_gee_layer/", api.get_gee_layer, name="get_gee_layer"),
    path("generate_ci_layer/", api.generate_ci_layer, name="generate_ci_layer"),
    path("generate_swb/", api.generate_swb, name="generate_swb"),
    path(
        "generate_drought_layer/",
        api.generate_drought_layer,
        name="generate_drought_layer",
    ),
    path(
        "generate_terrain_descriptor/",
        api.generate_terrain_descriptor,
        name="generate_terrain_descriptor",
    ),
    path(
        "generate_terrain_compute_all/",
        api.generate_terrain_compute_all,
        name="generate_terrain_compute_all",
    ),
    path(
        "generate_terrain_raster/",
        api.generate_terrain_raster,
        name="generate_terrain_raster",
    ),
    path(
        "terrain_lulc_slope_cluster/",
        api.terrain_lulc_slope_cluster,
        name="terrain_lulc_slope_cluster",
    ),
    path(
        "terrain_lulc_plain_cluster/",
        api.terrain_lulc_plain_cluster,
        name="terrain_lulc_plain_cluster",
    ),
    path("generate_clart/", api.generate_clart, name="generate_clart"),
    path("change_detection/", api.change_detection, name="change_detection"),
    path(
        "change_detection_vector/",
        api.change_detection_vector,
        name="change_detection_vector",
    ),
    path("crop_grid/", api.crop_grid, name="crop_grid"),
    path(
        "generate_farm_boundaries/",
        api.generate_farm_boundaries,
        name="generate_farm_boundaries",
    ),
    path("tree_health_raster/", api.tree_health_raster, name="tree_health_raster"),
    path("tree_health_vector/", api.tree_health_vector, name="tree_health_vector"),
    path("stream_order/", api.stream_order, name="stream_order"),
    path(
        "mws_drought_causality/",
        api.mws_drought_causality,
        name="mws_drought_causality",
    ),
    path("gee_task_status/", api.gee_task_status, name="gee_task_status"),
    path(
        "generate_nrega_layer/", api.generate_nrega_layer, name="generate_nrega_layer"
    ),
    path(
        "generate_drainage_layer/",
        api.generate_drainage_layer,
        name="generate_drainage_layer",
    ),
    path(
        "plantation_site_suitability/",
        api.plantation_site_suitability,
        name="plantation_site_suitability",
    ),
    path(
        "restoration_opportunity/",
        api.restoration_opportunity,
        name="restoration_opportunity",
    ),
    path("aquifer_vector/", api.aquifer_vector, name="aquifer_vector"),
    path("soge_vector/", api.soge_vector, name="soge_vector"),
    path("fes_clart_layer/", api.fes_clart_upload_layer, name="fes_clart_layer"),
    path("generate_ponds/", api.ponds_compute, name="ponds_compute"),
    path("generate_wells/", api.wells_compute, name="wells_compute"),
    path(
        "merge_swb_ponds/",
        api.swb_pond_merging,
        name="merge_swb_ponds",
    ),
    path(
        "generate_layer_in_order/",
        api.generate_layer_in_order,
        name="generate_layer_in_order",
    ),
    path(
        "layer_status_dashboard/",
        api.layer_status_dashboard,
        name="layer_staus_dashboard",
    ),
    path("generate_lcw/", api.generate_lcw, name="generate_lcw_data"),
    path(
        "generate_agroecological/",
        api.generate_agroecological,
        name="generate_agroecological_data",
    ),
    path(
        "generate_factory_csr/",
        api.generate_factory_csr,
        name="generate_factory_csr_data",
    ),
    path(
        "generate_green_credit/",
        api.generate_green_credit,
        name="generate_green_credit_data",
    ),
    path(
        "generate_mining/",
        api.generate_mining,
        name="generate_mining_data",
    ),
    path(
        "get_layers_in_workspace/",
        api.get_layers_for_workspace,
        name="get_layers_in_workspace",
    ),
    path(
        "generate_natural_depression/",
        api.generate_natural_depression,
        name="generate_natural_depression_data",
    ),
    path(
        "generate_distance_nearest_DL/",
        api.generate_distance_nearest_upstream_DL,
        name="generate_distance_nearest_DL_data",
    ),
    path(
        "generate_catchment_area_singleflow/",
        api.generate_catchment_area_SF,
        name="generate_catchment_area_singleflow_data",
    ),
    path(
        "generate_slope_percentage/",
        api.generate_slope_percentage,
        name="generate_slope_percentage",
    ),
    path(
        "generate_ndvi_timeseries/",
        api.generate_ndvi_timeseries,
        name="generate_ndvi_timeseries",
    ),
    path(
        "generate_zoi_data/",
        api.generate_zoi_to_gee,
        name="generate_zoi_data",
    ),
    path(
        "generate_mws_connectivity_data/",
        api.generate_mws_connectivity,
        name="generate_mws_connectivity_data",
    ),
    path(
        "generate_mws_centroid/",
        api.generate_mws_centroid,
        name="generate-mws-centroid",
    ),
    path(
        "generate_facilities_proximity/",
        api.generate_facilities_proximity,
        name="generate_facilities_proximity",
    ),
    path(
        "generate_antyodaya/",
        api.generate_antyodaya,
        name="generate_antyodaya",
    ),
    path(
        "generate_livestocks/",
        api.generate_livestocks,
        name="generate_livestocks",
    ),
    path("generate_pm25/", api.generate_pm25, name="generate_pm25"),
    path("generate_rwi/", api.generate_rwi, name="generate_rwi"),
    path("generate_viirs_nightlights/", api.generate_viirs_nightlights, name="generate_viirs_nightlights"),
    path("generate_vcf_forest/", api.generate_vcf_forest, name="generate_vcf_forest"),
    path("generate_secc_consumption/", api.generate_secc_consumption, name="generate_secc_consumption"),
    path("generate_economic_census/", api.generate_economic_census, name="generate_economic_census"),
    path(
        "generate_stac_collection/",
        api.generate_stac_collection,
        name="generate_stac_collection",
    ),
    path(
        "get_stac_catalog/",
        api.get_stac_catalog,
        name="get_stac_catalog",
    ),
    path(
        "stac/",
        api.stac_root_catalog,
        name="stac_root_catalog",
    ),
    path(
        "stac/<str:state>/",
        api.stac_state_collection,
        name="stac_state_collection",
    ),
    path(
        "stac/<str:state>/<str:district>/",
        api.stac_district_collection,
        name="stac_district_collection",
    ),
    path(
        "stac/<str:state>/<str:district>/<str:block>/",
        api.stac_block_collection,
        name="stac_block_collection",
    ),
    path(
        "stac/<str:state>/<str:district>/<str:block>/items/<str:item_id>/",
        api.stac_item,
        name="stac_item",
    ),
    path("sync_layer_remote/", api.sync_layer_remote, name="sync_layer_remote"),
    path(
        "update_layer_sync_remote/",
        api.update_layer_sync_remote,
        name="update_layer_sync_remote",
    ),
    path(
        "sync_local_layers_to_geoserver/",
        api.sync_local_layers_to_geoserver,
        name="sync_local_layers_to_geoserver",
    ),
    path(
        "unsynced_local_layers/",
        api.unsynced_local_layers,
        name="unsynced_local_layers",
    ),
    path("missing_layers/", api.missing_layers, name="missing_layer"),
    path(
        "generate_fabdem_layer/",
        api.generate_fabdem_layer,
        name="generate-fab-dem-layer",
    ),
    path(
        "generate_canal_vector/",
        api.generate_canal_vector,
        name="generate-canal-vector",
    ),
    path("refresh_cache/", api.refresh_layer_cache, name="refresh_cache"),
    path(
        "refresh_cache/<str:workspace>/", api.refresh_layer_cache, name="refresh_cache"
    ),
    path("spei/", api.generate_spei, name="spei"),
    path(
        "drought_resilience_resistance/",
        api.drought_resilience_resistance,
        name="drought_resilience_resistance",
    ),
    path(
        "rainfall_resilience_resistance/",
        api.rainfall_resilience_resistance,
        name="rainfall_resilience_resistance",
    ),
    path(
        "forest_fire_resilience_resistance/",
        api.forest_fire_resilience_resistance,
        name="forest_fire_resilience_resistance",
    ),
    path(
        "high_wind_resilience_resistance/",
        api.high_wind_resilience_resistance,
        name="high_wind_resilience_resistance",
    ),
    path(
        "generate_dem_raster_vector/",
        api.generate_fabdem_raster_vector,
        name="generate-dem-raster-vector",
    ),
    path(
        "generate_canal_vector/",
        api.generate_canal_vector,
        name="generate-canal-vector",
    ),
    path(
        "generate_river_data/",
        api.generate_river_data,
        name="generate-river-data",
    ),
    path(
        "generate_density_vector/",
        api.generate_drainage_density_data,
        name="generate-drainage-density-vector",
    ),
    path(
        "generate_antyodaya/",
        api.generate_antyodaya,
        name="generate_antyodaya",
    ),
    path(
        "generate_livestocks/",
        api.generate_livestocks,
        name="generate_livestocks",
    ),
    path("generate_pm25/", api.generate_pm25, name="generate_pm25"),
    path("generate_rwi/", api.generate_rwi, name="generate_rwi"),
    path("generate_viirs_nightlights/", api.generate_viirs_nightlights, name="generate_viirs_nightlights"),
    path("generate_vcf_forest/", api.generate_vcf_forest, name="generate_vcf_forest"),
    path("generate_secc_consumption/", api.generate_secc_consumption, name="generate_secc_consumption"),
    path("generate_economic_census/", api.generate_economic_census, name="generate_economic_census"),
    path(
        "generate_soil_health/",
        api.generate_soil_health,
        name="generate_soil_health",
    ),
    path(
        "generate_soil_type/",
        api.generate_soil_type,
        name="generate_soil_type",
    ),
    path(
        "generate_ltp_stp/",
        api.generate_ltp_stp,
        name="generate_ltp_stp",
    ),
    path(
        "generate_ltp_stp_change/",
        api.generate_ltp_stp_change,
        name="generate_ltp_stp_change",
    ),
    path("missing_excel/", api.missing_excel, name="missing_excel"),
    path(
        "generate_tree_in_grassland/",
        api.generate_tree_in_grassland,
        name="generate_tree_in_grassland",
    ),
    path(
        "forest_fringe_degradation/",
        api.forest_fringe_degradation,
        name="forest_fringe_degradation",
    ),
    path(
        "generate_forest_fire/",
        api.generate_forest_fire,
        name="generate_forest_fire",
    ),
    path(
        "generate_et_downscale/",
        api.et_downscale,
        name="et_downscale",
    ),
    path(
        "generate_forest_fringe/",
        api.generate_forest_fringe,
        name="generate_forest_fringe",
    ),
    # Local per-MWS yearly hazard resistance / resilience class-area endpoints.
    path(
        "generate_drought_rt_re/",
        api.generate_drought_rt_re,
        name="generate_drought_rt_re",
    ),
    path(
        "generate_forest_fire_rt_re/",
        api.generate_forest_fire_rt_re,
        name="generate_forest_fire_rt_re",
    ),
    path(
        "generate_rainfall_rt_re/",
        api.generate_rainfall_rt_re,
        name="generate_rainfall_rt_re",
    ),
    path(
        "generate_high_wind_rt_re/",
        api.generate_high_wind_rt_re,
        name="generate_high_wind_rt_re",
    ),
]
