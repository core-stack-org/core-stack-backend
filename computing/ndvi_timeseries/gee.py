"""
Step 1 (GEE -> Direct Google Drive Export): AEZ-wise continuous fortnightly NDVI.

Completely independent of Step 2 (`local.py`) and uses NO GEE Asset storage and
NO Google Cloud Storage (GCS):
  1. Authenticates via browser-based OAuth (`ee.Authenticate()` +
     `ee.Initialize(project=project_name)`), following
     `computing.et_downscale.et_downscale_AEZ`, because AEZ-scale rasters
     (~19 GB per AEZ per year) exceed manageable GEE Asset storage quota and
     GEE service accounts cannot export directly into a user's Google Drive.
  2. For each target AEZ (`ae_regcode`) and hydrological year, builds the
     continuous 14-day sequence anchored at `2017-07-01` (padded by +/-4
     fortnights across year boundaries).
  3. Pairs 16-day median HLS (`HLSL30` + `HLSS30`) NDVI with 16-day median MODIS
     (`MOD13Q1`) NDVI, fits a per-pixel linear regression
     (`NDVI_lsc = scale * NDVI_modis + offset`), gap-fills missing HLS pixels
     with clear/marginal MODIS predictions, and linearly interpolates remaining
     gaps over a +/-120-day window.
  4. Trims padding slots back to the target year's continuous fortnights,
     quantizes unmasked NDVI to `int16` (`round(clamp(NDVI, -1, 1) * 10000)`),
     clips to the AEZ boundary, sets outside-AEZ / missing pixels to `-32768`
     (`NDVI_NODATA`), and exports directly to Google Drive via
     `ee.batch.Export.image.toDrive`.
"""

from __future__ import annotations

import datetime as dt
import logging
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Tuple, Union

import ee
import geopandas as gpd

from computing.config_loader import AEZ_VECTOR_PATH
from computing.local_compute_helper import (
    load_precomputed_watersheds,
    resolve_indexed_vector_path,
)
from computing.ndvi_timeseries.common import (
    DEFAULT_DRIVE_FOLDER_PREFIX,
    DEFAULT_GEE_DRIVE_PROJECT,
    DEFAULT_PAD_FORTNIGHTS,
    FORTNIGHT_DAYS,
    NDVI_NODATA,
    NDVI_SCALE,
    RASTER_CRS,
    RASTER_SCALE_M,
    aez_drive_folder_name,
    aez_image_name,
    padded_fortnight_dates,
    resolve_overlapping_aez_codes,
    validate_year_range,
    year_key,
)
from computing.ndvi_timeseries.hls_interpolated_ndvi import (
    get_padded_ndvi_timeseries,
    quantize_ndvi_to_int16,
)
from utilities.constants import AEZ
from utilities.gee_utils import check_task_status

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Browser-Based GEE + Google Drive Authentication & AEZ Discovery
# ---------------------------------------------------------------------------


def initialize_gee_and_drive(
    project_name: str = DEFAULT_GEE_DRIVE_PROJECT,
) -> None:
    """
    Authenticate the logged-in user via browser OAuth and initialize Earth Engine.

    AEZ-level NDVI rasters (~19 GB per AEZ per year) are too large to store as
    intermediate GEE Assets, and GEE service accounts cannot export directly to
    a user's Google Drive. Following `computing.et_downscale.et_downscale_AEZ`,
    this uses browser-based authentication (`ee.Authenticate()` +
    `ee.Initialize(project=project_name)`).
    """
    if not project_name or not str(project_name).strip():
        raise ValueError("project_name is required to initialize Earth Engine.")
    project = str(project_name).strip()
    try:
        ee.Authenticate()
        ee.Initialize(project=project)
        logger.info(
            "Google Earth Engine initialized for Drive export (project=%s).",
            project,
        )
        print(f"Google Earth Engine initialized successfully (project={project}).")
    except Exception as exc:
        print(f"Error initializing GEE for project '{project}': {exc}")
        print("Please authenticate your Google Earth Engine account.")
        raise


def list_all_aez_codes(
    aez_vector_path: Union[str, Path] = AEZ_VECTOR_PATH,
) -> List[int]:
    """Return all distinct `ae_regcode` integers from local AEZ vector or GEE."""
    aez_path = resolve_indexed_vector_path(Path(aez_vector_path))
    if aez_path.is_file():
        gdf = gpd.read_file(aez_path)
        return sorted({int(v) for v in gdf["ae_regcode"].dropna().tolist()})
    codes = ee.FeatureCollection(AEZ).aggregate_array("ae_regcode").distinct().getInfo()
    return sorted(int(v) for v in codes if v is not None)


# ---------------------------------------------------------------------------
# AEZ Stacked int16 NDVI Image Builder
# ---------------------------------------------------------------------------


def build_aez_ndvi_image(
    aez_no: int,
    year: int,
    *,
    pad_fortnights: int = DEFAULT_PAD_FORTNIGHTS,
    apply_hls_fmask: bool = False,
) -> Tuple[ee.Image, List[str], List[str], ee.Geometry]:
    """
    Build the continuous fortnightly `int16` (`NDVI * 10000`, `NoData = -32768`)
    stacked multi-band image for `(aez_no, year)` using the reusable
    `hls_interpolated_ndvi.get_padded_ndvi_timeseries` pipeline.
    """
    aez_no = int(aez_no)
    aez_geom = (
        ee.FeatureCollection(AEZ)
        .filter(ee.Filter.eq("ae_regcode", aez_no))
        .geometry()
    )

    all_dates, target_dates = padded_fortnight_dates(
        year, pad_fortnights=pad_fortnights
    )
    ndvi_ic = get_padded_ndvi_timeseries(
        slot_dates=all_dates,
        roi=aez_geom,
        target_dates=target_dates,
        apply_hls_fmask=apply_hls_fmask,
    )

    band_names = [f"ndvi_{d}" for d in target_dates]
    start_ms = int(
        dt.datetime.fromisoformat(f"{target_dates[0]}T00:00:00+00:00").timestamp() * 1000
    )
    end_ms = int(
        (
            dt.datetime.fromisoformat(f"{target_dates[-1]}T00:00:00+00:00")
            + dt.timedelta(days=FORTNIGHT_DAYS)
        ).timestamp()
        * 1000
    )

    # Stack 26/27 fortnight bands, quantize float [-1, 1] -> int16 [-10000, 10000],
    # clip once to the AEZ polygon, and explicitly write -32768 (`NDVI_NODATA`) on
    # outside-AEZ / missing pixels so exported GeoTIFFs never default to 0.
    stacked = ee.Image(
        quantize_ndvi_to_int16(ndvi_ic.toBands().rename(band_names), scale=NDVI_SCALE)
        .clip(aez_geom)
        .unmask(NDVI_NODATA, False)
        .toInt16()
        .set(
            {
                "ae_regcode": aez_no,
                "start_year": int(year),
                "end_year": int(year) + 1,
                "year_key": year_key(year),
                "start_date": target_dates[0],
                "end_date": target_dates[-1],
                "band_dates": ",".join(target_dates),
                "ndvi_scale": NDVI_SCALE,
                "nodata": NDVI_NODATA,
                "system:time_start": start_ms,
                "system:time_end": end_ms,
            }
        )
    )
    return stacked, band_names, target_dates, aez_geom


# ---------------------------------------------------------------------------
# Direct Google Drive Export Orchestration
# ---------------------------------------------------------------------------


def export_aez_raster_to_drive(
    *,
    image: ee.Image,
    description: str,
    folder: str,
    file_name_prefix: str,
    region: ee.Geometry,
    scale: int = RASTER_SCALE_M,
    crs: str = RASTER_CRS,
    max_pixels: float = 1e13,
    nodata: int = NDVI_NODATA,
) -> Optional[str]:
    """
    Start a direct `ee.batch.Export.image.toDrive` GeoTIFF export task.

    Passes `region` (`aez_geom`) explicitly because `build_aez_ndvi_image` uses
    `.unmask(NDVI_NODATA, False)` (unbounded footprint so pixels outside the AEZ
    polygon inside the GeoTIFF bounding box get `-32768` rather than `0`), and
    records `-32768` in the GeoTIFF `NODATA` tag via `formatOptions`.
    """
    export_kwargs = {
        "image": image,
        "description": description[:100],
        "folder": folder,
        "fileNamePrefix": file_name_prefix,
        "region": region,
        "fileFormat": "GeoTIFF",
        "scale": scale,
        "crs": crs,
        "maxPixels": max_pixels,
        "formatOptions": {"noData": nodata},
    }
    task = ee.batch.Export.image.toDrive(**export_kwargs)
    task.start()
    task_id = task.status().get("id")
    print(
        f"  Drive export task started -> {folder}/{file_name_prefix} (task_id={task_id})"
    )
    return task_id


def generate_aez_ndvi_rasters_on_gee(
    *,
    start_year: int = 2017,
    end_year: Optional[int] = None,
    aez_no: Optional[int] = None,
    aez_nos: Optional[Sequence[int]] = None,
    all_aez: bool = False,
    state: Optional[str] = None,
    district: Optional[str] = None,
    block: Optional[str] = None,
    project_name: str = DEFAULT_GEE_DRIVE_PROJECT,
    drive_folder: Optional[str] = None,
    drive_folder_prefix: str = DEFAULT_DRIVE_FOLDER_PREFIX,
    pad_fortnights: int = DEFAULT_PAD_FORTNIGHTS,
    apply_hls_fmask: bool = False,
    wait_for_export: bool = False,
) -> dict:
    """
    STEP 1 (GEE -> Google Drive): Compute AEZ-wise continuous fortnightly `int16`
    (`NDVI * 10000`, `NoData = -32768`) NDVI rasters on GEE and export them
    directly to Google Drive as GeoTIFFs (using browser-based OAuth authentication
    instead of a service account, saving ~19 GB/year of GEE Asset quota).

    By default (`wait_for_export=False`), submits all `Export.image.toDrive`
    tasks and returns immediately; set `wait_for_export=True` to block via
    `utilities.gee_utils.check_task_status` until exports complete.

    Target AEZ(s) can be chosen via:
      - `aez_no=2` (single AEZ)
      - `aez_nos=[2, 6]` (specific AEZs)
      - `all_aez=True` (all AEZs across Pan-India)
      - `state, district, block` (auto-detects the AEZ(s) covering that tehsil)
    """
    sy, ey = validate_year_range(start_year, end_year)
    initialize_gee_and_drive(project_name)

    if aez_nos is not None:
        target_aezs = [int(a) for a in aez_nos]
    elif aez_no is not None:
        target_aezs = [int(aez_no)]
    elif all_aez:
        target_aezs = list_all_aez_codes()
    elif state and district and block:
        gdf, _ = load_precomputed_watersheds(
            state=str(state).strip().lower(),
            district=str(district).strip().lower(),
            block=str(block).strip().lower(),
        )
        target_aezs = resolve_overlapping_aez_codes(gdf)
    else:
        raise ValueError(
            "Provide aez_no, aez_nos, all_aez=True, or (state, district, block)."
        )

    task_ids: List[str] = []
    drive_exports: List[Dict[str, Union[int, str, None]]] = []
    drive_folders: List[str] = []

    for year in range(sy, ey + 1):
        for code in target_aezs:
            stem = aez_image_name(code, year)
            folder_name = (
                str(drive_folder).strip()
                if drive_folder
                else aez_drive_folder_name(code, prefix=drive_folder_prefix)
            )
            if folder_name not in drive_folders:
                drive_folders.append(folder_name)

            img, _, _, aez_geom = build_aez_ndvi_image(
                aez_no=code,
                year=year,
                pad_fortnights=pad_fortnights,
                apply_hls_fmask=apply_hls_fmask,
            )
            task_id = export_aez_raster_to_drive(
                image=img,
                description=stem[:100],
                folder=folder_name,
                file_name_prefix=stem,
                region=aez_geom,
                scale=RASTER_SCALE_M,
                crs=RASTER_CRS,
                nodata=NDVI_NODATA,
            )
            if task_id:
                task_ids.append(task_id)
            drive_exports.append(
                {
                    "aez_no": code,
                    "year": year,
                    "year_key": year_key(year),
                    "drive_folder": folder_name,
                    "file_name_prefix": stem,
                    "task_id": task_id,
                }
            )

    # Pass a copy because `check_task_status` removes finished IDs in place
    if wait_for_export and task_ids:
        check_task_status(list(task_ids))

    return {
        "aez_nos": target_aezs,
        "start_year": sy,
        "end_year": ey,
        "project_name": str(project_name).strip(),
        "drive_folders": drive_folders,
        "task_ids": task_ids,
        "drive_exports": drive_exports,
    }
