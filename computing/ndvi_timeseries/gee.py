"""
Step 1 (GEE Only): AEZ-wise continuous fortnightly NDVI GEE Asset generation.

Completely independent of Step 2 (`local.py`) and uses NO Google Cloud Storage (GCS):
  1. For each target AEZ (`ae_regcode`) and hydrological year, builds the
     continuous 14-day sequence anchored at `2017-07-01` (padded by +/-4
     fortnights across year boundaries).
  2. Pairs 16-day median HLS (`HLSL30` + `HLSS30`) NDVI with 16-day median MODIS
     (`MOD13Q1`) NDVI, fits a per-pixel linear regression
     (`NDVI_lsc = scale * NDVI_modis + offset`), gap-fills missing HLS pixels
     with clear/marginal MODIS predictions, and linearly interpolates remaining
     gaps over a +/-120-day window.
  3. Trims padding slots back to the target year's continuous fortnights,
     quantizes unmasked NDVI to `int16` (`round(clamp(NDVI, -1, 1) * 10000)`),
     clips to the AEZ boundary, sets outside-AEZ / missing pixels to `-32768`
     (`NDVI_NODATA`), and exports directly to a year-wise GEE `ee.ImageCollection`:
     `{base_folder_id}/ndvi_{year}_{year+1}/ndvi_AEZ_{aez}_{year}_{year+1}`.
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
    DEFAULT_GEE_FOLDER_SUBPATH,
    DEFAULT_PAD_FORTNIGHTS,
    FORTNIGHT_DAYS,
    NDVI_NODATA,
    NDVI_SCALE,
    RASTER_CRS,
    RASTER_SCALE_M,
    aez_image_name,
    padded_fortnight_dates,
    resolve_overlapping_aez_codes,
    validate_year_range,
    year_collection_name,
    year_key,
)
from computing.ndvi_timeseries.hls_interpolated_ndvi import (
    get_padded_ndvi_timeseries,
    quantize_ndvi_to_int16,
)
from gee_computing.models import GEEAccount
from nrm_app.celery import app
from nrm_app.settings import GEE_STORAGE_PROJECT
from utilities.constants import AEZ
from utilities.gee_utils import (
    check_task_status,
    ee_initialize,
    export_raster_asset_to_gee,
    is_gee_asset_exists,
    normalize_gee_asset_id,
)

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# GEE Initialization, AEZ Discovery & ImageCollection Management
# ---------------------------------------------------------------------------


def _init_ee(account_id: Optional[int] = None) -> None:
    """
    Initialize Earth Engine safely with `strict=True`.

    `utilities.gee_utils.ee_initialize(None)` treats an explicit `None` as a
    blank ID instead of falling back to `GEE_DEFAULT_ACCOUNT_ID`. Calling
    `ee_initialize(strict=True)` when `account_id` is omitted uses the default
    configured account and surfaces credential errors immediately.
    """
    if account_id is None:
        ee_initialize(strict=True)
    else:
        ee_initialize(account_id=account_id, strict=True)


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


def resolve_gee_base_folder_id(
    base_folder_id: Optional[str] = None,
    gee_account_id: Optional[int] = None,
) -> str:
    """Resolve and normalize the parent GEE folder holding year-wise ImageCollections."""
    if base_folder_id:
        return normalize_gee_asset_id(base_folder_id)
    if GEE_STORAGE_PROJECT:
        return normalize_gee_asset_id(
            f"projects/{GEE_STORAGE_PROJECT}/assets/{DEFAULT_GEE_FOLDER_SUBPATH}"
        )
    if gee_account_id is not None:
        acct = GEEAccount.objects.get(pk=gee_account_id)
        return normalize_gee_asset_id(
            f"projects/{acct.name}/assets/{DEFAULT_GEE_FOLDER_SUBPATH}"
        )
    raise ValueError(
        "Provide base_folder_id or configure GEE_STORAGE_PROJECT / gee_account_id."
    )


def resolve_year_image_collection_id(
    year: int,
    base_folder_id: Optional[str] = None,
    gee_account_id: Optional[int] = None,
) -> str:
    """Resolve the year-wise GEE `ee.ImageCollection` path (`.../ndvi_YYYY_YYYY+1`)."""
    root = resolve_gee_base_folder_id(base_folder_id, gee_account_id)
    return normalize_gee_asset_id(f"{root}/{year_collection_name(year)}")


def ensure_gee_image_collection(collection_id: str) -> str:
    """
    Create parent GEE folders and `collection_id` as an `IMAGE_COLLECTION` if missing.

    Because every AEZ image inside a year-wise collection (`ndvi_YYYY_YYYY+1`) shares
    the exact same 26/27 fortnight band names and `int16` dtype, each yearly
    `ee.ImageCollection` is completely homogeneous and can be `.mosaic()`ed directly.
    """
    collection_id = normalize_gee_asset_id(collection_id)
    try:
        info = ee.data.getAsset(collection_id)
        if "COLLECTION" not in str(info.get("type", "")).upper():
            raise ValueError(
                f"Asset '{collection_id}' exists with type '{info.get('type')}', "
                "expected IMAGE_COLLECTION."
            )
        return collection_id
    except ValueError:
        raise
    except Exception:
        pass

    # Create any missing intermediate folders beneath `projects/<project>/assets/`
    parts = collection_id.split("/")
    for end_i in range(parts.index("assets") + 2, len(parts)):
        folder_id = "/".join(parts[:end_i])
        try:
            folder_info = ee.data.getAsset(folder_id)
            asset_type = str(folder_info.get("type", "")).upper()
            if "FOLDER" not in asset_type:
                # If an empty ImageCollection exists at the parent path from an
                # earlier layout, replace it cleanly with a Folder; never delete
                # if it contains any child assets.
                children = ee.data.listAssets({"parent": folder_id}).get("assets", [])
                if "COLLECTION" in asset_type and not children:
                    ee.data.deleteAsset(folder_id)
                    ee.data.createAsset({"type": "FOLDER"}, folder_id)
                    logger.info(
                        "Replaced empty ImageCollection with Folder: %s", folder_id
                    )
                else:
                    raise ValueError(
                        f"Parent path '{folder_id}' exists with type '{asset_type}' "
                        f"({len(children)} child assets); expected FOLDER."
                    )
        except ValueError:
            raise
        except Exception:
            ee.data.createAsset({"type": "FOLDER"}, folder_id)

    try:
        ee.data.createAsset({"type": "IMAGE_COLLECTION"}, collection_id)
        logger.info("Created GEE ImageCollection: %s", collection_id)
    except Exception:
        ee.data.getAsset(collection_id)

    return collection_id


def load_aez_ndvi_collection(collection_id: str) -> ee.ImageCollection:
    """
    Helper to load the AEZ `ee.ImageCollection` on GEE with `-32768` (`NDVI_NODATA`)
    masked out so `.mosaic()` across adjacent AEZs works seamlessly in GEE scripts.
    """
    ic = ee.ImageCollection(normalize_gee_asset_id(collection_id))
    return ic.map(
        lambda img: ee.Image(
            ee.Image(img)
            .updateMask(ee.Image(img).neq(NDVI_NODATA))
            .copyProperties(img, img.propertyNames())
        )
    )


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
    # outside-AEZ / missing pixels so any later GeoTIFF export never defaults to 0.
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
# GEE Asset Export Orchestration
# ---------------------------------------------------------------------------


def generate_aez_ndvi_rasters_on_gee(
    *,
    start_year: int,
    end_year: Optional[int] = None,
    aez_no: Optional[int] = None,
    aez_nos: Optional[Sequence[int]] = None,
    all_aez: bool = False,
    state: Optional[str] = None,
    district: Optional[str] = None,
    block: Optional[str] = None,
    base_folder_id: Optional[str] = None,
    collection_id: Optional[str] = None,
    gee_account_id: Optional[int] = None,
    pad_fortnights: int = DEFAULT_PAD_FORTNIGHTS,
    apply_hls_fmask: bool = False,
    wait_for_export: bool = True,
    overwrite: bool = False,
) -> dict:
    """
    STEP 1 (GEE Only): Create AEZ-wise continuous fortnightly `int16` (`NDVI * 10000`)
    NDVI raster assets inside **year-wise** GEE `ee.ImageCollection`s:
    `{base_folder_id}/ndvi_{year}_{year+1}/ndvi_AEZ_{aez}_{year}_{year+1}`.

    Set `wait_for_export=False` to submit all `toAsset` tasks and return immediately,
    or `wait_for_export=True` to wait via `utilities.gee_utils.check_task_status`.

    Target AEZ(s) can be chosen via:
      - `aez_no=2` (single AEZ)
      - `aez_nos=[2, 6]` (specific AEZs)
      - `all_aez=True` (all AEZs across Pan-India)
      - `state, district, block` (auto-detects the AEZ(s) covering that tehsil)
    """
    sy, ey = validate_year_range(start_year, end_year)
    _init_ee(gee_account_id)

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

    folder_root = resolve_gee_base_folder_id(
        base_folder_id or collection_id, gee_account_id
    )

    image_collections: Dict[str, str] = {}
    task_ids: List[str] = []
    submitted_assets: List[str] = []
    skipped_assets: List[str] = []

    for year in range(sy, ey + 1):
        yk = year_key(year)
        year_ic_id = ensure_gee_image_collection(f"{folder_root}/{year_collection_name(year)}")
        image_collections[yk] = year_ic_id

        for code in target_aezs:
            stem = aez_image_name(code, year)
            asset_id = f"{year_ic_id}/{stem}"

            exists = is_gee_asset_exists(asset_id)
            if exists and overwrite:
                ee.data.deleteAsset(asset_id)
                exists = False

            if exists:
                skipped_assets.append(asset_id)
                continue

            img, _, _, aez_geom = build_aez_ndvi_image(
                aez_no=code,
                year=year,
                pad_fortnights=pad_fortnights,
                apply_hls_fmask=apply_hls_fmask,
            )
            task_id = export_raster_asset_to_gee(
                image=img,
                description=stem[:100],
                asset_id=asset_id,
                scale=RASTER_SCALE_M,
                region=aez_geom,
                pyramiding_policy={".default": "mean"},
                crs=RASTER_CRS,
            )
            if task_id:
                task_ids.append(task_id)
                submitted_assets.append(asset_id)

    # Pass a copy because `check_task_status` removes finished IDs in place
    if wait_for_export and task_ids:
        check_task_status(list(task_ids))

    return {
        "aez_nos": target_aezs,
        "start_year": sy,
        "end_year": ey,
        "base_folder_id": folder_root,
        "image_collections": image_collections,
        "task_ids": task_ids,
        "submitted_assets": submitted_assets,
        "skipped_existing_assets": skipped_assets,
        "gee_assets": sorted({*skipped_assets, *submitted_assets}),
    }


@app.task(bind=True)
def generate_aez_ndvi_rasters_on_gee_task(self, **kwargs):
    """Celery task wrapper for Step 1 (`generate_aez_ndvi_rasters_on_gee`)."""
    _ = self
    return generate_aez_ndvi_rasters_on_gee(**kwargs)
