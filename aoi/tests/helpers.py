"""Shared test fixtures: a temporary data and base-layer tree, and small layers."""

import shutil
import tempfile
from pathlib import Path

import geopandas as gpd
import numpy as np
import rasterio
from django.core.cache import cache
from django.test import override_settings
from rasterio.transform import from_origin
from shapely.geometry import LineString, Polygon, box

from aoi import registry

# A 0.01° square near Delhi, about 1.09 km²; its edges fall on the 0.001° grid
# of the test rasters, so pixel counts are exact.
X0, Y0, D = 77.20, 28.60, 0.01


def square(x=X0, y=Y0, d=D) -> dict:
    return {
        "type": "Polygon",
        "coordinates": [[[x, y], [x + d, y], [x + d, y + d], [x, y + d], [x, y]]],
    }


TEST_REGISTRY = """
version: 1
layers:
  - id: cat_raster
    title: Categories
    category: land
    aoi: {method: raster_clip, categorical: true, classes: {1: One, 2: Two}}
    inputs:
      - path: base_layers/cat_{year}.tif
        years: 2020-2021
  - id: dem_raster
    title: Elevation
    category: terrain
    aoi: {method: raster_clip}
    inputs:
      - path: base_layers/dem.tif
  - id: rivers
    title: Rivers
    category: water
    aoi: {method: vector_clip}
    inputs:
      - path: base_layers/rivers.geojson
  - id: missing_layer
    title: Not on disk
    category: water
    aoi: {method: vector_clip}
    inputs:
      - path: base_layers/nothing_here.geojson
  - id: derived
    title: Needs elevation
    category: terrain
    depends_on: [dem_raster]
    aoi: {method: raster_clip}
    inputs:
      - path: base_layers/dem.tif
overlap:
  villages:
    path: base_resources/villages.gpkg
    layer: cs_admin_standard
  watersheds:
    path: base_layers/mws.fgb
"""


class TempDataMixin:
    """Each test gets its own data/ and base-layer folders and layer list."""

    def setUp(self):
        super().setUp()
        self.tmp = Path(tempfile.mkdtemp(prefix="aoi-test-"))
        self.data_dir = self.tmp / "data"
        self.base_dir = self.tmp / "base"
        (self.base_dir / "base_layers").mkdir(parents=True)
        (self.base_dir / "base_resources").mkdir(parents=True)
        registry_path = self.tmp / "layer_registry.yaml"
        registry_path.write_text(TEST_REGISTRY)
        overrides = override_settings(
            AIRFLOW_API_BASE="",  # the local runner, whatever .env says
            AOI_DATA_DIR=self.data_dir,
            AOI_OUTPUT_DIR=self.data_dir / "aoi",
            AOI_TMP_DIR=self.data_dir / "aoi_tmp",
            AOI_BASE_ROOT=self.base_dir,
            AOI_REGISTRY_PATH=registry_path,
            AOI_ACCEL_REDIRECT_PREFIX="",
        )
        overrides.enable()
        self.addCleanup(overrides.disable)
        self.addCleanup(shutil.rmtree, self.tmp, True)
        registry._load.cache_clear()
        self.addCleanup(registry._load.cache_clear)
        cache.clear()

    # --- Base layers ---------------------------------------------------------------
    def write_layers(self):
        """Rasters on a 0.001° grid over 77.0–77.5 E, 28.4–28.9 N, and vectors."""
        layers = self.base_dir / "base_layers"
        transform = from_origin(77.0, 28.9, 0.001, 0.001)
        cols = np.arange(500)
        categories = np.where(cols < 205, 1, 2).astype("uint8")  # split at 77.205 E
        categories = np.broadcast_to(categories, (500, 500)).copy()
        profile = {
            "driver": "GTiff", "height": 500, "width": 500, "count": 1,
            "crs": "EPSG:4326", "transform": transform,
        }
        with rasterio.open(layers / "cat_2020.tif", "w", dtype="uint8", nodata=0, **profile) as dst:
            dst.write(categories, 1)
        elevation = np.broadcast_to(np.arange(500, dtype="float32")[:, None], (500, 500)).copy()
        with rasterio.open(layers / "dem.tif", "w", dtype="float32", nodata=-9999, **profile) as dst:
            dst.write(elevation, 1)

        rivers = gpd.GeoDataFrame(
            {"name": ["through", "far away"], "fid": [7, 8]},
            geometry=[LineString([(77.19, 28.605), (77.22, 28.605)]),
                      LineString([(80.0, 20.0), (80.1, 20.1)])],
            crs="EPSG:4326",
        )
        rivers.to_file(layers / "rivers.geojson", driver="GeoJSON")

        # Two villages split the square at 77.205 E; a third lies elsewhere.
        villages = gpd.GeoDataFrame(
            {
                "state_name": ["DELHI", "DELHI", "BIHAR"],
                "district_name": ["New Delhi", "New Delhi", "Patna"],
                "TEHSIL": ["Chanakyapuri", "Chanakyapuri", "Patna Rural"],
                "NAME": ["West", "East", "Elsewhere"],
                "village_id": [1, 2, 3],
                "pc11_village_id": [11, 12, 13],
            },
            geometry=[box(77.15, 28.55, 77.205, 28.65), box(77.205, 28.55, 77.25, 28.65),
                      box(85.0, 25.0, 85.1, 25.1)],
            crs="EPSG:4326",
        )
        villages.to_file(self.base_dir / "base_resources" / "villages.gpkg",
                         layer="cs_admin_standard", driver="GPKG")

        # One watershed covers the square's southern half.
        watersheds = gpd.GeoDataFrame(
            {"uid": ["12_1"]},
            geometry=[Polygon([(77.1, 28.5), (77.3, 28.5), (77.3, 28.605), (77.1, 28.605)])],
            crs="EPSG:4326",
        )
        watersheds.to_file(layers / "mws.fgb", driver="FlatGeobuf")
