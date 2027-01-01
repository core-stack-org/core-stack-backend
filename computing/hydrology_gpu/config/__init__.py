import os

try:
    from django.conf import settings
except ModuleNotFoundError:
    settings = None

from computing.config_loader import (
    DATA_DIR,
    LULC_BASE_DIR,
    LULC_VERSION,
    RUNOFF_SLOPE_RASTER_PATH,
    SOIL_RASTER_PATH,
    TERRAIN_RASTER_PATH,
)


def _env_or_setting(name: str, default: str = "") -> str:
    value = None
    if settings is not None:
        try:
            value = getattr(settings, name, None)
        except Exception:
            value = None
    if value in (None, ""):
        value = os.environ.get(name, default)
    return str(value or "").strip()


DATA_ROOT = DATA_DIR

# Optional. Do not commit a real project id; use env/settings when needed.
GEE_PROJECT_NAME = _env_or_setting("GEE_PROJECT_NAME")
GEE_SCALE = 30

# API/Celery wrappers set these per request before running hydrology.
BOUNDARY_GEOJSON_PATH = ""
MICROWATERSHEDS_PATH = BOUNDARY_GEOJSON_PATH
# Reference grid of the run (the terrain raster, or its clip for a smaller area).
DEMFILE_PATH = ""
# Slope gradient in m/m, read onto the DEMFILE_PATH grid.
SLOPE_PATH = str(RUNOFF_SLOPE_RASTER_PATH)
SOIL_PATH = str(SOIL_RASTER_PATH)
LULC_PATH = str(LULC_BASE_DIR / f"lulc_{LULC_VERSION}_2024_2025.tif")
LULC_SOURCE = f"indiasat{LULC_VERSION}"
INDIASATV3_LULC_PATH = LULC_PATH

RAINFALL_FOLDER = ""
RUNOFFS_FOLDER = ""
TIMESERIES_VECTOR = ""
# The rain of the days before the run (for a run from July 1: June 26-30, from the previous
# year's archive) that sets the antecedent moisture of its first 5 days:
# {"zarr_path": <archive>, "dates": ["YYYY-MM-DD", ...]}, or None for no runoff on those days.
# Set per run by hydrology_gpu.runoff.modify_cfg.
LEAD_IN_RAINFALL = None

ARG_START_DATE = "2017-07-01"
ARG_END_DATE = "2025-06-18"
TILE_SIZE = None
