from django.urls import path

from .api import (
    get_waterbodies_by_admin_and_uid_v2,
    get_waterbodies_by_latlon_v2,
    get_waterbody_geometries_v2,
)

urlpatterns = [
    path(
        "get_waterbodies_data_by_admin/",
        get_waterbodies_by_admin_and_uid_v2,
        name="generate_waterbodies_data_v2",
    ),
    path(
        "get_waterbodies_by_latlon/",
        get_waterbodies_by_latlon_v2,
        name="get_waterbodies_by_latlon_v2",
    ),
    path(
        "get_waterbody_geometries/",
        get_waterbody_geometries_v2,
        name="get_waterbody_geometries_v2",
    ),
]
