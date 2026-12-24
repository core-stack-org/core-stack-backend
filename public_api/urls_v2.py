from django.urls import path
from . import api

urlpatterns = [
    path(
        "geocode/",
        api.geocode_v2,
        name="geocode_v2",
    ),
    path(
        "get_admin_details_by_latlon/",
        api.get_admin_details_by_lat_lon_v2,
        name="get_admin_details_by_lat_lon_v2",
    ),
    path(
        "get_mwsid_by_latlon/",
        api.get_mws_by_lat_lon_v2,
        name="get_mwsid_by_latlon_v2",
    ),
    path(
        "get_villageid_by_latlon/",
        api.get_village_by_lat_lon_v2,
        name="get_villageid_by_latlon_v2",
    ),
    path("get_tehsil_data/", api.generate_tehsil_data_v2, name="get_tehsil_data_v2"),
    path("get_mws_data/", api.get_mws_data_v2, name="get-mws-data-v2"),
    path(
        "get_mws_kyl_indicators/",
        api.get_mws_json_by_kyl_indicator_v2,
        name="get_mws_kyl_indicators_v2",
    ),
    path(
        "get_generated_layer_urls/",
        api.get_generated_layer_urls_v2,
        name="get_generated_layer_urls_v2",
    ),
    path("get_mws_report/", api.get_mws_report_urls_v2, name="get_mws_report_urls_v2"),
    path("get_mws_geometries/", api.get_mws_geometries_v2, name="get_mws_geometries_v2"),
    path(
        "get_village_geometries/",
        api.get_village_geometries_api_v2,
        name="get_village_geometries_v2",
    ),
    path(
        "get_active_locations/",
        api.generate_active_locations_v2,
        name="get_active_locations_v2",
    ),
    path(
        "list_tehsils/",
        api.list_tehsils_v2,
        name="list_tehsils_v2",
    ),
    path(
        "get_dataset_coverage/",
        api.get_dataset_coverage_v2,
        name="get_dataset_coverage_v2",
    ),
    path(
        "get_state_summary/",
        api.get_state_summary_v2,
        name="get_state_summary_v2",
    ),
    path(
        "list_basins/",
        api.list_basins_v2,
        name="list_basins_v2",
    ),
    path(
        "describe_basin/",
        api.describe_basin_v2,
        name="describe_basin_v2",
    ),
]
