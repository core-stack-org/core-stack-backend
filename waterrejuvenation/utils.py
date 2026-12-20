from computing.plantation.utils.harmonized_ndvi import Get_Padded_NDVI_TS_Image
from computing.utils import sync_project_fc_to_geoserver

from projects.models import Project
from utilities.constants import (
    GEE_PATHS,
    PAN_INDIA_LULC_V3_DATASET,
    WATER_REJ_GEE_ASSET,
    WATERREJUVENATION_PROJECT,
)
from utilities.gee_utils import (
    ee_initialize,
    get_distance_between_two_lan_long,
    get_gee_asset_path,
    check_task_status,
    gdf_to_ee_fc,
    sync_raster_to_gcs,
    sync_raster_gcs_to_geoserver,
    make_asset_public,
    is_gee_asset_exists,
    get_gee_dir_path,
    valid_gee_text,
)
import numpy as np
from django.conf import settings
from nrm_app.settings import GEOSERVER_URL, MEDIA_ROOT


import time
import ee
import logging

logger = logging.getLogger(__name__)
from datetime import datetime
from nrm_app.settings import water_classes
import pandas as pd
import math

import os
import requests
import json

# utils.py

EXPECTED_EXCEL_HEADERS = {
    "sr no.",
    "name of ngo",
    "state",
    "district",
    "taluka",
    "village",
    "name of the waterbody",
    "latitude",
    "longitude",
    "silt excavated as per app",
    "intervention_year",
}


def get_filtered_mws_layer_name(
    project_name, layer_name, project_id=WATERREJUVENATION_PROJECT
):
    WATER_REJ_GEE_ASSET = f"projects/{project_id}/assets/apps/waterbody/"
    return (
        WATER_REJ_GEE_ASSET
        + str(project_name.lower())
        + "/"
        + str(layer_name)
        + "_"
        + str(project_name.lower())
    )


def gen_proj_roi(project_name):
    return WATER_REJ_GEE_ASSET + str(project_name)


def wait_for_task_completion(task):
    print(f"Waiting for task '{task.config.get('description')}' to finish...")
    while task.active():
        print(f"  Task state: {task.state}")
        time.sleep(30)  # Wait 30 seconds before checking again
    print(f"  Final task state: {task.state}")
    return task.state == "COMPLETED"


def get_nearest_waterbody(lat, lon, waterbodies_asset_id):
    """
    Find the nearest waterbody to a given lat/lon point using a GEE asset.

    Parameters:
    - lat (float): Latitude of the point.
    - lon (float): Longitude of the point.
    - waterbodies_asset_id (str): GEE Asset ID for the waterbodies FeatureCollection.

    Returns:
    - dict: Properties of the nearest waterbody feature.
    """
    # Load waterbodies FeatureCollection from GEE asset

    waterbodies_fc = ee.FeatureCollection(waterbodies_asset_id)

    # Create a point geometry from the provided lat/lon
    point = ee.Geometry.Point([lon, lat])

    # Add distance to each waterbody polygon feature
    waterbodies_with_dist = waterbodies_fc.map(
        lambda f: f.set("distance", f.geometry().distance(point))
    )

    # Sort by distance and get the closest feature
    nearest_waterbody = waterbodies_with_dist.sort("distance").first()

    # Get the properties of the nearest waterbody
    nearest_info = nearest_waterbody.getInfo()

    # Return the properties of the nearest waterbody
    return nearest_info["properties"]


def get_waterbody_id_for_lat_long(excel_hash, water_body_asset_id):
    ee_initialize()
    from waterrejuvenation.models import WaterbodiesDesiltingLog

    desilt_log = WaterbodiesDesiltingLog.objects.filter(excel_hash=excel_hash)
    for d in desilt_log:
        print(d.closest_wb_lat, d.closest_wb_long)
        if d.closest_wb_long and d.closest_wb_lat:
            prop = get_nearest_waterbody(
                d.closest_wb_lat, d.closest_wb_long, water_body_asset_id
            )
        d.waterbody_id = prop["MWS_UID"]
        d.save()

    return "Success"


def get_water_mask(year):
    # Define your water classes
    water_classes = [2, 3, 4]
    image = ee.Image(PAN_INDIA_LULC_V3_DATASET + year)
    water_mask = (
        image.select("predicted_label")
        .remap(water_classes, [1] * len(water_classes), 0)
        .rename("water")
        .set("year", year)
    )
    return water_mask


def fine_closest_wb_pixel(lon, lat):
    ee_initialize()


def find_nearest_water_pixel(lat, lon, distance_threshold, start_year=None, end_year=None):
    """
    Finds the nearest water pixel within a given threshold.

    Parameters:
        lat (float): Latitude of the input location.
        lon (float): Longitude of the input location.
        distance_threshold (float): Maximum distance (in meters) to consider.
        start_year (int): First hydrological year start (required).
        end_year (int): Last hydrological year start (required).

    Returns:
        dict: {
            'success': bool,
            'latitude': float (if success),
            'longitude': float (if success),
            'distance_m': float (if success)
        }
    """
    if start_year is None or end_year is None:
        raise ValueError(
            "start_year and end_year are required for find_nearest_water_pixel."
        )
    start_year = int(start_year)
    end_year = int(end_year)
    if start_year > end_year:
        raise ValueError("start_year must be less than or equal to end_year.")

    lulc_year_ids = [f"{y}_{y + 1}" for y in range(start_year, end_year + 1)]

    print("Given lat long")
    print(f"-----{lat}----{lon}---")
    point = ee.Geometry.Point([lon, lat])

    # Create water masks from each LULC year
    water_masks = []
    for year in lulc_year_ids:
        image = ee.Image(f"{PAN_INDIA_LULC_V3_DATASET}{year}")
        water_mask = (
            image.select("predicted_label")
            .remap(water_classes, [1] * len(water_classes), 0)
            .rename("water")
        )
        water_masks.append(water_mask)

    # Combine water masks across years to get union of water pixels
    water_union = ee.ImageCollection(water_masks).sum()
    water_binary = water_union.gte(2).selfMask()

    # Compute distance to nearest water pixel (in meters)
    distance_img = (
        water_binary.fastDistanceTransform(30).sqrt().multiply(30).rename("distance")
    )
    distance_to_water = distance_img.reduceRegion(
        reducer=ee.Reducer.min(), geometry=point, scale=10, maxPixels=1e9
    ).get("distance")

    # Convert EE object to native value
    distance_value = ee.Number(distance_to_water).getInfo()
    print(distance_value)
    if distance_value is None or distance_value > distance_threshold:
        return {"success": False}

    # Buffer the point to extract nearby water pixels
    buffer = point.buffer(distance_value + 30)

    # Get coordinates of the closest water pixel
    vector_fc = water_binary.reduceToVectors(
        geometry=buffer,
        geometryType="centroid",
        scale=10,
        labelProperty="water",
        maxPixels=1e8,
    )

    first_feature = ee.Feature(vector_fc.first())
    coords = first_feature.geometry().coordinates()
    coords_list = coords.getInfo()

    # Convert EE List to Python list

    print(coords_list)
    return {
        "success": True,
        "latitude": coords_list[1],
        "longitude": coords_list[0],
        "distance_m": distance_value,
    }


def clean(val):
    return "N/A" if pd.isna(val) or str(val).strip() == "" else val


def generate_water_mask_lulc(years):
    water_masks = [get_water_mask(year) for year in years]

    # Convert to image collection
    water_collection = ee.ImageCollection(water_masks)

    # Sum across years
    water_sum = water_collection.reduce(ee.Reducer.sum())

    # Final mask: where water was present in at least 2 years
    final_water_mask = water_sum.gte(2)
    return final_water_mask


def clip_lulc_output(mws_asset_id, proj_id, gee_project_id):

    mws = ee.FeatureCollection(mws_asset_id)
    try:

        clipped_geom = mws.simplify(100)
        print(f"Geometry simplified with tolerance {100} meters.")
    except Exception as e:
        print(f"Geometry simplification failed: {e}")
        clipped_geom = mws.bounds().buffer(1000)
        print(f"Using buffered bounding box with buffer {100} meters.")

    proj_obj = Project.objects.get(pk=proj_id)
    lulc_asset_id_base = get_filtered_mws_layer_name(
        proj_obj.name, "clipped_lulc_filtered_mws", gee_project_id
    )
    PAN_INDIA_LULC_BASE_PATH = (
        "projects/ee-corestackdev/assets/datasets/LULC_v3_river_basin/pan_india_lulc_v3"
    )
    for year in years:
        start, end = year.split("_")[0], year.split("_")[1]
        start_date = f"{start}-07-01"
        end_date = f"{end}-06-30"
        asset_id = f"{lulc_asset_id_base}_{start_date}_{end_date}_LULCmap_10m"
        delete_asset_on_GEE(asset_id)
        lulc_path = f"{PAN_INDIA_LULC_BASE_PATH}_{year}"  # Adjust this according to your naming convention
        lulc = ee.Image(lulc_path)

        # Clip the LULC image to the MWS boundary
        lulc_clipped = lulc.clipToCollection(mws)

        # Define export task
        description = f"lulc_clipped_task_{year}"

        print(asset_id)
        task = ee.batch.Export.image.toAsset(
            image=lulc_clipped,
            description=description,
            assetId=asset_id,
            region=clipped_geom,
            scale=10,
            maxPixels=1e13,
        )
        #  #
        task.start()
        wait_for_task_completion(task)
        make_asset_public(asset_id)
        gcs_file_name = (
            "raster_" + str(proj_obj.name) + "_" + str(proj_obj.id) + "_" + str(year)
        )
        layer_name = (
            "clipped_lulc_filtered_mws_"
            + str(proj_obj.name)
            + "_"
            + str(proj_obj.id)
            + "_"
            + str(year)
        )
        image = ee.Image(asset_id)
        task_id = sync_raster_to_gcs(image, 10, gcs_file_name)

        task_id_list = check_task_status([task_id])
        print("task_id_list sync to gcs ", task_id_list)

        sync_raster_gcs_to_geoserver(
            "waterrej", gcs_file_name, layer_name, "lulc_level_1_style"
        )


def delete_asset_on_GEE(asset_id):
    try:
        ee.data.deleteAsset(asset_id)
        logger.info(f"Deleted existing asset: {asset_id}")
    except Exception as e:
        logger.info(f"No existing asset to delete or error occurred: {e}")


def create_ring(feature):
    geom = feature.geometry()  # can be point or polygon
    zoi = ee.Number(feature.get("zoi_wb"))
    waterbody_name = feature.get("waterbody_name")
    impactfull = feature.get("impactful")
    uid = ee.Algorithms.If(
        feature.get("UID"),
        feature.get("UID"),
        ee.Algorithms.If(
            feature.get("uid"),
            feature.get("uid"),
            feature.get("MWS_UID"),
        ),
    )

    # Make circle buffer from centroid
    centroid = geom.centroid()
    circle = centroid.buffer(zoi)

    zoi_area = calculate_zoi_area(zoi)

    return ee.Feature(circle).set(
        {
            "zoi": zoi,
            "waterbody_name": waterbody_name,
            "impactfull": impactfull,
            "UID": uid,
            "zoi_area": zoi_area,
        }
    )


def get_all_asset_name(project_id):
    proj_obj = Project.objects.get(pk=project_id)


def extract_feature_info(fc):
    """
    Extracts a list of (ndmis, lat, lon, uid, waterbody_name) tuples from a FeatureCollection.
    Handles:
    - Geometry-based lat/lon
    - Properties UID and waterbody_name
    - NDMI values from '100m_NDMI' to '1500m_NDMI'
    """
    distances = list(range(100, 1600, 50))
    ndmi_keys = [f"{d}m_NDMI" for d in distances]

    def parse_feature(feature):
        coords = ee.Feature(feature).geometry().coordinates()
        lon = coords.get(0)
        lat = coords.get(1)
        ndmi_values = [feature.get(k) for k in ndmi_keys]

        return ee.Feature(feature).set(
            {"lon": lon, "lat": lat, "ndmis": ee.List(ndmi_values)}
        )

    # Apply parsing function
    parsed_fc = fc.map(parse_feature)

    # Extract final arrays
    ndmis = parsed_fc.aggregate_array("ndmis").getInfo()
    lats = parsed_fc.aggregate_array("lat").getInfo()
    lons = parsed_fc.aggregate_array("lon").getInfo()
    uids = parsed_fc.aggregate_array("UID").getInfo()
    names = parsed_fc.aggregate_array("waterbody_name").getInfo()

    return ndmis, lats, lons, uids, names


def calculate_zoi_area(zoi):
    area_sqm = ee.Number(zoi).pow(2).multiply(math.pi)  # area in square meters
    area_hectares = area_sqm.divide(10_000)
    return ee.Number.parse(area_hectares.format("%.2f"))


def is_nan_value(value):
    return (
        value is None
        or (isinstance(value, float) and math.isnan(value))
        or pd.isna(value)
    )


def id_text(value):
    """Normalize an identifier value to a clean string."""
    if is_nan_value(value):
        return None
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    if isinstance(value, int):
        text = str(value)
    else:
        text = str(value).strip()
    if not text or text.upper() in ("N/A", "NAN", "NONE"):
        return None
    if text.endswith(".0"):
        stem = text[:-2]
        if stem.replace("_", "").isdigit():
            text = stem
    if "e" in text.lower():
        try:
            as_float = float(text)
            if as_float.is_integer():
                text = str(int(as_float))
        except ValueError:
            pass
    return text


def format_waterbody_uid_value(mws_uid, uid):
    """
    Restore SWB UID format: <MWS_UID>_<index>, e.g. 25_34833_101.

    GEE/pandas may coerce this to a number (12129065580), dropping the underscore
    before the per-waterbody index (12129065_580).
    """
    mws_str = id_text(mws_uid)
    uid_str = id_text(uid)
    if not uid_str:
        return None, mws_str
    if "_" in uid_str:
        return uid_str, mws_str
    if not mws_str:
        return uid_str, mws_str

    mws_digits = mws_str.replace("_", "")
    uid_digits = uid_str.replace("_", "")
    if uid_digits.startswith(mws_digits) and len(uid_digits) > len(mws_digits):
        suffix = uid_digits[len(mws_digits) :]
        if suffix.isdigit():
            return f"{mws_str}_{suffix}", mws_str
    return uid_str, mws_str


def ensure_uid_on_fc(fc):
    """Ensure every feature has a canonical UID for NDVI / merge steps."""

    def ensure_uid(feature):
        uid = ee.Algorithms.If(
            feature.get("UID"),
            feature.get("UID"),
            ee.Algorithms.If(
                feature.get("uid"),
                feature.get("uid"),
                ee.Algorithms.If(
                    feature.get("MWS_UID"),
                    feature.get("MWS_UID"),
                    feature.get("system:index"),
                ),
            ),
        )
        return feature.set("UID", uid)

    return fc.map(ensure_uid)


def resolve_zoi_ndvi_input(
    asset_folder_list, app_type, asset_suffix, zoi_roi=None
):
    """
    Pick polygons for ZOI NDVI: prefer cropping_intensity_zoi, else zoi_ rings.
    """
    if zoi_roi:
        fc = ee.FeatureCollection(zoi_roi)
        count = fc.size().getInfo()
        logger.info("NDVI input: explicit roi (%s features)", count)
        if count == 0:
            raise ValueError(f"NDVI input roi is empty: {zoi_roi}")
        return ensure_uid_on_fc(fc)

    base = get_gee_dir_path(
        asset_folder_list, asset_path=GEE_PATHS[app_type]["GEE_ASSET_PATH"]
    )
    ci_asset = base + f"cropping_intensity_zoi_{asset_suffix}"
    zoi_asset = base + f"zoi_{asset_suffix}"

    ci_fc = ee.FeatureCollection(ci_asset)
    ci_size = ci_fc.size().getInfo()
    if ci_size > 0:
        logger.info(
            "NDVI input: cropping_intensity_zoi (%s features) from %s",
            ci_size,
            ci_asset,
        )
        return ensure_uid_on_fc(ci_fc)

    zoi_fc = ee.FeatureCollection(zoi_asset)
    zoi_size = zoi_fc.size().getInfo()
    logger.info(
        "NDVI input: fallback zoi_ (%s features) from %s",
        zoi_size,
        zoi_asset,
    )
    if zoi_size == 0:
        raise ValueError(
            f"No ZOI features for NDVI (tried {ci_asset} and {zoi_asset})"
        )
    return ensure_uid_on_fc(zoi_fc)


def get_ndvi_data(suitability_vector, start_year, end_year, description, asset_id):
    """
    Extracts and exports NDVI data for a set of features by aggregating NDVI values
    into a per-feature dictionary {date: NDVI} over the specified time range.

    Each feature is stored as a single row, with NDVI values stored as a JSON string
    in a property called NDVI_<year>.

    Args:
        suitability_vector (ee.FeatureCollection): Features to calculate NDVI over.
        start_year (int): Start of the NDVI analysis range.
        end_year (int): End of the NDVI analysis range.
        description (str): Description to use in the export task name.
        asset_id (str): Base asset ID to export the result to.

    Returns:
        ee.FeatureCollection: Merged NDVI time series across years.
    """
    suitability_vector = ensure_uid_on_fc(suitability_vector)
    feature_count = suitability_vector.size().getInfo()
    print("total")
    print(feature_count)
    if feature_count == 0:
        raise ValueError("Cannot generate NDVI: suitability vector has 0 features")

    task_ids = []
    asset_ids = []
    # Loop over each year
    while start_year <= end_year:
        start_date = f"{start_year}-07-01"
        end_date = f"{start_year+1}-06-30"

        # Define export task details
        ndvi_description = f"ndvi_{start_year}_{description}"
        ndvi_asset_id = f"{asset_id}_ndvi_{start_year}"

        # Remove previous asset if it exists to avoid overwrite issues
        if is_gee_asset_exists(ndvi_asset_id):
            ee.data.deleteAsset(ndvi_asset_id)

        # Get NDVI image collection (with 'gapfilled_NDVI_lsc' band)
        ndvi = Get_Padded_NDVI_TS_Image(
            start_date, end_date, suitability_vector.bounds()
        )

        def map_image(image):
            date_str = image.date().format("YYYY-MM-dd")

            # Compute mean NDVI for all features at once
            reduced = image.reduceRegions(
                collection=suitability_vector,
                reducer=ee.Reducer.mean(),
                scale=10,
            )

            # Add NDVI value and image date to each feature
            def annotate(feature):
                ndvi_val = ee.Algorithms.If(
                    ee.Algorithms.IsEqual(feature.get("gapfilled_NDVI_lsc"), None),
                    -9999,
                    feature.get("gapfilled_NDVI_lsc"),
                )
                return feature.set("ndvi_date", date_str).set("ndvi", ndvi_val)

            return reduced.map(annotate)

        # Map image-wise extraction and flatten to a single FeatureCollection
        all_ndvi = ndvi.map(map_image).flatten()

        # Reconstruct one row per input polygon with NDVI_<year> JSON property
        def build_feature(input_feature):
            uid = input_feature.get("UID")
            filtered = all_ndvi.filter(ee.Filter.eq("UID", uid))
            date_ndvi_list = filtered.aggregate_array("ndvi_date").zip(
                filtered.aggregate_array("ndvi")
            )
            ndvi_dict = ee.Dictionary(date_ndvi_list.flatten())
            ndvi_json = ee.String.encodeJSON(ndvi_dict)
            return input_feature.set(f"NDVI_{start_year}", ndvi_json)

        merged_fc = suitability_vector.map(build_feature)

        # Export as single-row-per-feature collection
        try:
            task = ee.batch.Export.table.toAsset(
                collection=merged_fc,
                description=ndvi_description,
                assetId=ndvi_asset_id,
            )
            task.start()
            print(f"Started export for {start_year}")
            asset_ids.append(ndvi_asset_id)
            task_ids.append(task.status()["id"])
        except Exception as e:
            print("Export error:", e)

        start_year += 1

    check_task_status(task_ids)

    # Merge year-wise outputs into a single collection
    return merge_assets_chunked_on_year(asset_ids)


def merge_assets_chunked_on_year(chunk_assets):
    def merge_features(feature):
        # Get the unique ID of the current feature
        uid = feature.get("UID")
        matched_features = []
        for i in range(1, len(chunk_assets)):
            # Find the matching feature in the second collection
            matched_feature = ee.Feature(
                ee.FeatureCollection(chunk_assets[i])
                .filter(ee.Filter.eq("UID", uid))
                .first()
            )
            matched_features.append(matched_feature)

        merged_properties = feature.toDictionary()
        for f in matched_features:
            # Combine properties from both features
            merged_properties = merged_properties.combine(
                f.toDictionary(), overwrite=False
            )

        # Return a new feature with merged properties
        return ee.Feature(feature.geometry(), merged_properties)

    # Map the merge function over the first feature collection
    merged_fc = ee.FeatureCollection(chunk_assets[0]).map(merge_features)
    return merged_fc


def get_ndvi_for_zoi(
    zoi_asset_path,
    asset_suffix,
    asset_folder,
    proj_id=None,
    app_type="WATER_REJ",
    start_year=None,
    end_year=None,
):
    if start_year is None or end_year is None:
        raise ValueError(
            "start_year and end_year are required for get_ndvi_for_zoi."
        )
    proj_obj = Project.objects.get(pk=proj_id)
    asset_suffix_ndvi = f"zoi_ndvi_{proj_obj.name}_{proj_obj.id}"
    ndvi_asset_path = (
        get_gee_dir_path(
            asset_folder, asset_path=GEE_PATHS["WATER_REJ"]["GEE_ASSET_PATH"]
        )
        + asset_suffix_ndvi
    )

    zoi_collections = resolve_zoi_ndvi_input(
        asset_folder, app_type, f"{proj_obj.name}_{proj_obj.id}".lower(), zoi_roi=zoi_asset_path
    )

    fc = get_ndvi_data(
        zoi_collections, start_year, end_year, asset_suffix_ndvi, ndvi_asset_path
    )
    task = ee.batch.Export.table.toAsset(
        collection=fc, description=asset_suffix_ndvi, assetId=ndvi_asset_path
    )
    task.start()
    wait_for_task_completion(task)
    return ndvi_asset_path


def generate_draught_with_mws(draught_asset_id, mws_fc, proj_id):
    proj_obj = Project.objects.get(pk=proj_id)
    ee_initialize("")

    # Load FeatureCollections
    mw_fc = ee.FeatureCollection(mws_asset_id)
    draught_fc = ee.FeatureCollection(draught_asset_id)

    # Define spatial filter (intersects)
    spatial_filter = ee.Filter.intersects(
        leftField=".geo",  # geometry field of left collection
        rightField=".geo",
        maxError=1,
    )

    # Define the join
    join = ee.Join.inner()

    # Apply the join
    joined = join.apply(mw_fc, draught_fc, spatial_filter)

    # Convert joined result into a proper FeatureCollection
    # by merging properties from both
    def merge_features(feature):
        left = ee.Feature(feature.get("primary"))
        right = ee.Feature(feature.get("secondary"))
        return left.copyProperties(right)

    final_fc = ee.FeatureCollection(joined.map(merge_features))
    layer_name = "WaterRejapp_mws_" + str(proj_obj.name) + "_" + str(proj_obj.id)
    sync_project_fc_to_geoserver(final_fc, proj_obj.name, layer_name, "waterrej")


def _waterbody_area_ha(feature):
    """Area in hectares; use geometry when area_ored is missing or non-numeric."""
    geom_area_ha = ee.Number(feature.geometry().area(maxError=1)).divide(10000)
    raw_area = feature.get("area_ored")
    # Water-rej exports may store area_ored as a string; coerce before numeric ops.
    stored_str = ee.String(ee.Algorithms.If(raw_area, raw_area, "0"))
    is_na = stored_str.compareTo("N/A").eq(0)
    safe_str = ee.String(ee.Algorithms.If(is_na, "0", stored_str))
    stored_numeric = ee.Number.parse(safe_str)
    return ee.Number(
        ee.Algorithms.If(stored_numeric.gt(0), stored_numeric, geom_area_ha)
    )


def compute_zoi(feature):

    area_of_wb = _waterbody_area_ha(feature)

    # logistic_weight
    def logistic_weight(x, x0=0.2, k=50):
        return ee.Number(1).divide(
            ee.Number(1).add((ee.Number(-k).multiply(x.subtract(x0))).exp())
        )

    # y_small_bodies
    def y_small_bodies(area):
        return ee.Number(126.84).multiply(area.add(0.05).log()).add(383.57)

    # y_large_bodies
    def y_large_bodies(area):
        return ee.Number(140).multiply(area.add(0.05).log()).add(500)

    s = logistic_weight(area_of_wb)

    zoi = (
        (ee.Number(1).subtract(s))
        .multiply(y_small_bodies(area_of_wb))
        .add(s.multiply(y_large_bodies(area_of_wb)).round())
    )

    return feature.set("zoi_wb", zoi)


def generate_zoi_ring_layer(zoi_fc, proj_id):
    from computing.water_rejuvenation.water_rejuventation import export_and_wait

    proj_obj = Project.objects.get(pk=proj_id)
    asset_folder = [proj_obj.name]
    zoi_fc = ee.FeatureCollection(zoi_fc)
    asset_suffix_zoi = f"zoi_layer_{proj_obj.name}_{proj_obj.id}"
    zoi_asset_id = (
        get_gee_dir_path(
            asset_folder, asset_path=GEE_PATHS["WATER_REJ"]["GEE_ASSET_PATH"]
        )
        + asset_suffix_zoi
    )
    try:
        delete_asset_on_GEE(zoi_asset_id)
    except Exception:
        print("ZOI asset not present, skipping delete.")
    export_and_wait(zoi_fc, asset_suffix_zoi, zoi_asset_id)

    # Step 7: Create ZOI Rings
    zoi_rings = (
        ee.FeatureCollection(zoi_asset_id)
        .filter(ee.Filter.gt("zoi_wb", 0))
        .map(create_ring)
    )
    asset_suffix_zoi_ring = f"zoi_ring_{proj_obj.name}_{proj_obj.id}"
    zoi_ring_asset_id = (
        get_gee_dir_path(
            asset_folder, asset_path=GEE_PATHS["WATER_REJ"]["GEE_ASSET_PATH"]
        )
        + asset_suffix_zoi_ring
    )
    delete_asset_on_GEE(zoi_ring_asset_id)
    export_and_wait(zoi_rings, "zoi_single_ring_export", zoi_ring_asset_id)
    return zoi_ring_asset_id


def add_on_drainage_flag(swb_fc, dl_asset_id):
    """
    Adds a boolean flag 'on_drainage_line' to each feature in swb_fc
    indicating whether it intersects with any feature in dl_fc.

    Args:
        swb_fc (ee.FeatureCollection): SWB polygons/points/lines
        dl_fc (ee.FeatureCollection): Drainage line geometries

    Returns:
        ee.FeatureCollection: SWB FC with added property 'on_drainage_line'
    """

    dl_fc = ee.FeatureCollection(dl_asset_id).filterBounds(swb_fc.geometry())

    # Map over each SWB feature
    def set_flag(feature):
        intersects = dl_fc.filterBounds(feature.geometry()).size().gt(0)
        return feature.set("on_drainage_line", intersects)

    return swb_fc.map(set_flag)


class WaterbodyLayerNotFoundError(Exception):
    """Raised when the requested waterbody GeoServer layer(s) do not exist."""

    def __init__(self, layers, message=None):
        self.layers = list(layers)
        self.code = "DATA_NOT_GENERATED"
        layer_list = ", ".join(self.layers)
        super().__init__(
            message or f"Waterbody layer not generated on GeoServer: {layer_list}"
        )


class WaterbodyGeoServerError(Exception):
    """Raised when GeoServer cannot be reached or returns an upstream failure."""


def _is_geoserver_missing_layer_response(status_code, body_text):
    """Detect GeoServer WFS responses indicating a missing/unknown layer."""
    if status_code == 404:
        return True
    lower_body = (body_text or "").lower()
    missing_markers = (
        "serviceexception",
        "exceptionreport",
        "unknown",
        "featuretype",
        "could not locate",
        "no such",
        "does not exist",
        "not found",
    )
    if status_code == 400:
        return True
    return any(marker in lower_body for marker in missing_markers)


def resolve_waterbody_merged_path(state_norm, district_l, block_l):
    """
    Resolve the cached ``{district}_{block}_merged_data.json`` path.

    Prefers ``{DATA_DIR}/stats_excel_files`` (matching Docker's
    ``CORESTACK_HOST_DATA_DIR`` mount) and falls back to ``MEDIA_ROOT``.
    When ``settings.MEDIA_ROOT`` has been explicitly overridden away from the
    default (e.g. in tests), that override takes priority.
    """
    from computing.config_loader import DATA_DIR

    configured_media = getattr(settings, "MEDIA_ROOT", None) or MEDIA_ROOT
    fname = f"{district_l}_{block_l}_merged_data.json"
    rel_parts = ("stats_excel_files", state_norm, district_l.upper(), fname)

    media_path = os.path.normpath(os.path.join(str(configured_media), *rel_parts))
    data_path = os.path.normpath(os.path.join(str(DATA_DIR), *rel_parts))

    if os.path.normpath(str(configured_media)) != os.path.normpath(str(MEDIA_ROOT)):
        candidates = [media_path, data_path]
    else:
        candidates = [data_path, media_path]

    for candidate in candidates:
        if os.path.exists(candidate):
            return candidate
    return candidates[0]


def _extract_feature_uid(props):
    """Extract and normalize a waterbody UID from feature properties."""
    if not isinstance(props, dict):
        return None
    raw_uid = None
    for candidate in ("UID", "uid", "Uid", "ID", "id", "Id"):
        if candidate in props and props[candidate] not in (None, ""):
            raw_uid = props[candidate]
            break
    if raw_uid is None:
        for k, v in props.items():
            lk = str(k).strip().lower()
            if (lk.endswith("uid") or lk == "wb_id") and v not in (None, ""):
                raw_uid = v
                break
    if raw_uid is None:
        return None

    mws_uid = props.get("MWS_UID") or props.get("mws_uid")
    formatted_uid, _ = format_waterbody_uid_value(mws_uid, raw_uid)
    return formatted_uid or id_text(raw_uid)


def _fetch_wfs_geojson(wfs_url, timeout=60):
    """Fetch a GeoServer WFS GeoJSON FeatureCollection and classify errors."""
    try:
        resp = requests.get(wfs_url, timeout=timeout)
    except requests.exceptions.RequestException as exc:
        return "upstream_error", str(exc)

    status_code = getattr(resp, "status_code", None)
    body_text = getattr(resp, "text", "") or ""
    if status_code is not None and status_code >= 500:
        return "upstream_error", f"GeoServer HTTP {status_code}"
    if status_code is not None and status_code >= 400:
        if _is_geoserver_missing_layer_response(status_code, body_text):
            return "not_found", None
        return "upstream_error", f"GeoServer HTTP {status_code}"

    try:
        data = resp.json()
    except Exception as exc:
        if _is_geoserver_missing_layer_response(status_code, body_text):
            return "not_found", None
        return "upstream_error", f"Invalid GeoServer response: {exc}"

    if not isinstance(data, dict):
        return "upstream_error", "Unexpected non-object GeoServer JSON response."

    return "ok", data


def _fetch_waterbody_layer_geojson(
    *,
    state_slug,
    district_l,
    block_l,
    layer_name,
    local_rel_path,
    max_features=50000,
    uid="",
    include_geom=False,
):
    """
    Fetch a waterbody/ZOI layer from GeoServer WFS, falling back to local
    layer serving (in-process or signed ``/api/v1/query_local_layer/``) when
    the layer is not published on GeoServer.
    """
    from public_api.local_layer_serving import (
        LocalLayerNotFound,
        LocalLayerUpstreamError,
        fetch_local_layer_features,
    )

    geoserver_base = (
        getattr(settings, "GEOSERVER_URL", "") or GEOSERVER_URL or ""
    ).rstrip("/")

    wfs_status = "not_found"
    wfs_result = None
    if geoserver_base:
        wfs_url = (
            f"{geoserver_base}/swb/ows"
            f"?service=WFS&version=1.0.0&request=GetFeature"
            f"&typeName=swb:{layer_name}"
            f"&maxFeatures={max_features}&outputFormat=application/json"
        )
        wfs_status, wfs_result = _fetch_wfs_geojson(wfs_url, timeout=60)
        if wfs_status == "ok":
            return "ok", wfs_result

    if wfs_status == "not_found":
        try:
            local_fc = fetch_local_layer_features(
                local_rel_path,
                state=state_slug,
                district=district_l,
                block=block_l,
                workspace="swb",
                layer_type="vector",
                uid=uid or "",
                include_geom=include_geom,
                timeout=60,
            )
            return "ok", local_fc
        except LocalLayerNotFound:
            return "not_found", None
        except LocalLayerUpstreamError as exc:
            return "upstream_error", str(exc)

    return wfs_status, wfs_result


def get_merged_waterbodies_with_zoi(
    state=None, district=None, block=None, max_features=50000, regenerate=False
):
    """
    Fetch standard and ZOI waterbodies layers, merge by normalized UID, and
    save a single cached JSON.

    - standard layer: ``swb:surface_waterbodies_{district}_{block}``
      (local fallback: ``{DATA_DIR}/layers/{state}/{district}/{block}/surface_water_bodies/surface_waterbodies_{district}_{block}.gpkg``)
    - zoi layer: ``swb:waterbodies_zoi_{district}_{block}``
      (local fallback: ``{DATA_DIR}/layers/{state}/{district}/{block}/zoi/waterbodies_zoi_{district}_{block}.gpkg``)

    Returns:
      merged_dict  (UID -> { ...waterbody props..., "zoi_properties": {...} })
    """
    if not district or not block:
        raise ValueError("district and block are required!")

    # normalize with valid_gee_text so multi-word names match GeoServer & local layers
    state_slug = valid_gee_text(str(state or "UNKNOWN_STATE").strip().lower())
    state = state_slug.upper()
    district_l = valid_gee_text(str(district).strip().lower())
    block_l = valid_gee_text(str(block).strip().lower())

    merged_path = resolve_waterbody_merged_path(state, district_l, block_l)
    os.makedirs(os.path.dirname(merged_path), exist_ok=True)

    # Try to use cached merged if exists
    if not regenerate and os.path.exists(merged_path):
        try:
            with open(merged_path, "r", encoding="utf-8") as f:
                print("Serving cached merged data")
                return json.load(f)
        except Exception:
            # fallthrough and re-generate
            pass

    standard_layer = f"surface_waterbodies_{district_l}_{block_l}"
    zoi_layer = f"waterbodies_zoi_{district_l}_{block_l}"
    standard_qualified = f"swb:{standard_layer}"
    zoi_qualified = f"swb:{zoi_layer}"

    standard_local = (
        f"{state_slug}/{district_l}/{block_l}/surface_water_bodies/{standard_layer}.gpkg"
    )
    zoi_local = f"{state_slug}/{district_l}/{block_l}/zoi/{zoi_layer}.gpkg"

    def _to_uid_map(fc):
        uid_map = {}
        for feat in (fc or {}).get("features", []):
            props = feat.get("properties", {}) or {}
            uid = _extract_feature_uid(props)
            if not uid:
                continue
            uid_map[str(uid)] = props
        return uid_map

    # Fetch both layers (GeoServer WFS first, local .gpkg fallback)
    standard_status, standard_fc = _fetch_waterbody_layer_geojson(
        state_slug=state_slug,
        district_l=district_l,
        block_l=block_l,
        layer_name=standard_layer,
        local_rel_path=standard_local,
        max_features=max_features,
        include_geom=False,
    )
    zoi_status, zoi_fc = _fetch_waterbody_layer_geojson(
        state_slug=state_slug,
        district_l=district_l,
        block_l=block_l,
        layer_name=zoi_layer,
        local_rel_path=zoi_local,
        max_features=max_features,
        include_geom=False,
    )

    standard_map = _to_uid_map(standard_fc) if standard_status == "ok" else None
    zoi_map = _to_uid_map(zoi_fc) if zoi_status == "ok" else None

    # If both failed, distinguish missing layer (404) from upstream failure (502)
    if standard_map is None and zoi_map is None:
        print(" Both standard and ZOI fetch failed.")
        if standard_status == "not_found" and zoi_status == "not_found":
            raise WaterbodyLayerNotFoundError([standard_qualified, zoi_qualified])
        errors = [
            err
            for st, err in (
                (standard_status, standard_fc),
                (zoi_status, zoi_fc),
            )
            if st == "upstream_error" and err
        ]
        raise WaterbodyGeoServerError(
            "; ".join(errors) or "GeoServer request failed for waterbody layers."
        )

    # Merge: union of normalized UIDs from both maps so every waterbody ID is
    # returned (with zoi_properties attached when a ZOI exists, else None).
    merged = {}
    uids = set()
    if standard_map:
        uids.update(standard_map.keys())
    if zoi_map:
        uids.update(zoi_map.keys())

    for uid in sorted(uids):
        wb_props = standard_map.get(uid) if standard_map else None
        zoi_props = zoi_map.get(uid) if zoi_map else None

        if wb_props is None:
            merged[uid] = {"UID": uid}
        else:
            merged[uid] = dict(wb_props)
            if "UID" not in merged[uid] or merged[uid]["UID"] in (None, ""):
                merged[uid]["UID"] = uid

        merged[uid]["zoi_properties"] = (
            dict(zoi_props) if zoi_props is not None else None
        )

    # Save merged file
    with open(merged_path, "w", encoding="utf-8") as f:
        json.dump(merged, f, indent=2, ensure_ascii=False)

    print(f"Saved merged → {merged_path} ({len(merged)} UIDs)")
    return merged


def _extract_waterbody_bbox_and_anchor(geom):
    """Extract (bbox, anchor_lat, anchor_lon) with a strictly interior polygon anchor."""
    if not isinstance(geom, dict):
        return None, None, None
    try:
        from shapely.geometry import shape

        shp = shape(geom)
        if not shp.is_empty:
            minx, miny, maxx, maxy = (float(v) for v in shp.bounds)
            if shp.geom_type == "Point":
                clat, clon = float(shp.y), float(shp.x)
            else:
                c = shp.centroid
                pt = c if shp.covers(c) else shp.representative_point()
                clat, clon = float(pt.y), float(pt.x)
            if -180.0 <= clon <= 180.0 and -90.0 <= clat <= 90.0:
                return (
                    (round(minx, 6), round(miny, 6), round(maxx, 6), round(maxy, 6)),
                    round(clat, 6),
                    round(clon, 6),
                )
    except Exception:
        pass

    coords = geom.get("coordinates")
    if not coords:
        return None, None, None
    minx = miny = float("inf")
    maxx = maxy = float("-inf")
    stack = [coords]
    while stack:
        node = stack.pop()
        if isinstance(node, (list, tuple)) and node:
            if (
                isinstance(node[0], (int, float))
                and len(node) >= 2
                and isinstance(node[1], (int, float))
            ):
                lon, lat = float(node[0]), float(node[1])
                if -180.0 <= lon <= 180.0 and -90.0 <= lat <= 90.0:
                    if lon < minx:
                        minx = lon
                    if lon > maxx:
                        maxx = lon
                    if lat < miny:
                        miny = lat
                    if lat > maxy:
                        maxy = lat
            else:
                stack.extend(node)
    if minx <= maxx and miny <= maxy:
        return (
            (round(minx, 6), round(miny, 6), round(maxx, 6), round(maxy, 6)),
            round((miny + maxy) * 0.5, 6),
            round((minx + maxx) * 0.5, 6),
        )
    return None, None, None


def _register_waterbodies_geojson_in_gazetteer(features, state, district, tehsil):
    """Best-effort deduplicated runtime indexing of fetched waterbodies with OLC/DIGIPIN."""
    try:
        if not features:
            return 0
        from utilities.fuzzy_search.gazetteer import get_gazetteer

        st_disp = str(state or "").replace("_", " ").strip()
        dt_disp = str(district or "").replace("_", " ").strip()
        th_disp = str(tehsil or "").replace("_", " ").strip()

        entities = []
        for feat in features:
            if not isinstance(feat, dict):
                continue
            props = feat.get("properties") or {}
            uid_s = _extract_feature_uid(props)
            if not uid_s:
                continue
            bbox, clat, clon = _extract_waterbody_bbox_and_anchor(feat.get("geometry"))
            if bbox is None or clat is None or clon is None:
                continue

            raw_name = None
            for nk in ("waterbody_name", "water_body_name", "water_body_loc_name"):
                cand = props.get(nk)
                if cand is not None and not is_nan_value(cand):
                    s = str(cand).strip()
                    if s and s.upper() not in ("N/A", "NAN", "NONE", "NULL"):
                        raw_name = s
                        break
            name_str = raw_name or f"Waterbody {uid_s}"

            vname = ""
            for vk in ("covering_village_names", "village_name", "Village Name"):
                vc = props.get(vk)
                if vc is not None and not is_nan_value(vc):
                    vs = str(vc).strip()
                    if vs and vs.upper() not in ("N/A", "NAN", "NONE", "NULL"):
                        vname = vs
                        break

            st_f = st_disp or str(props.get("State Name") or props.get("state_name") or "").strip()
            dt_f = dt_disp or str(props.get("District Name") or props.get("district_name") or "").strip()
            th_f = th_disp or str(props.get("Block/Tehsil Name") or props.get("tehsil_name") or "").strip()

            ctx = ", ".join(p for p in (vname, th_f, dt_f, st_f) if p)
            display_title = f"{name_str} ({ctx})" if ctx else f"{name_str} (UID {uid_s})"

            alias_bits = [uid_s, f"wb:{uid_s}", f"waterbody:{uid_s}", f"CS-WB:{uid_s}"]
            extra_ids = []
            for ak in ("wb_id", "unique_id", "census_id"):
                av = id_text(props.get(ak))
                if av and av != uid_s:
                    alias_bits.append(av)
                    extra_ids.append(("waterbody_id", av))
            if vname:
                alias_bits.append(vname.lower())

            meta = {
                "waterbody_id": uid_s,
                "mws_uid": props.get("MWS_UID") or props.get("mws_uid"),
                "mws_uid_list": props.get("mws_uid_list"),
                "area_ored": props.get("area_ored"),
                "village_name": vname or None,
                "source": "runtime_swb",
            }
            entities.append(
                {
                    "entity_type": "waterbody",
                    "entity_id": uid_s,
                    "name": name_str,
                    "display_title": display_title,
                    "aliases_text": " | ".join(dict.fromkeys(alias_bits)),
                    "state_name": st_f,
                    "district_name": dt_f,
                    "tehsil_name": th_f,
                    "bbox": bbox,
                    "centroid_lat": clat,
                    "centroid_lon": clon,
                    "extra_ids": extra_ids,
                    "metadata": meta,
                }
            )
        if not entities:
            return 0
        return get_gazetteer().register_runtime_entities(entities)
    except Exception:
        return 0


def get_waterbody_geometries_data(
    state, district, block, *, uid=None, layer="waterbody", max_features=50000
):
    """
    Fetch waterbody polygon geometries (``layer='waterbody'``) or ZOI buffer
    ring geometries (``layer='zoi'``) as a GeoJSON FeatureCollection.

    Checks GeoServer WFS first and falls back to local layer serving
    (in-process or signed ``/api/v1/query_local_layer/``).
    """
    from public_api.views import json_safe_geojson

    layer_norm = str(layer or "waterbody").strip().lower()
    if layer_norm not in ("waterbody", "zoi"):
        raise ValueError("Invalid 'layer' parameter. Use 'waterbody' or 'zoi'.")

    state_slug = valid_gee_text(str(state or "").strip().lower())
    district_l = valid_gee_text(str(district or "").strip().lower())
    block_l = valid_gee_text(str(block or "").strip().lower())

    if layer_norm == "zoi":
        layer_name = f"waterbodies_zoi_{district_l}_{block_l}"
        local_rel_path = f"{state_slug}/{district_l}/{block_l}/zoi/{layer_name}.gpkg"
    else:
        layer_name = f"surface_waterbodies_{district_l}_{block_l}"
        local_rel_path = (
            f"{state_slug}/{district_l}/{block_l}/surface_water_bodies/{layer_name}.gpkg"
        )

    qualified_layer = f"swb:{layer_name}"
    fetch_status, fc = _fetch_waterbody_layer_geojson(
        state_slug=state_slug,
        district_l=district_l,
        block_l=block_l,
        layer_name=layer_name,
        local_rel_path=local_rel_path,
        max_features=max_features,
        uid=uid or "",
        include_geom=True,
    )
    if fetch_status == "not_found":
        raise WaterbodyLayerNotFoundError([qualified_layer])
    if fetch_status != "ok":
        raise WaterbodyGeoServerError(
            fc or f"GeoServer request failed for {qualified_layer}."
        )

    wanted_uid = id_text(uid) if uid else None
    wanted_digits = wanted_uid.replace("_", "") if wanted_uid else None

    features = []
    raw_matched_features = []
    for feat in (fc or {}).get("features", []):
        if not isinstance(feat, dict):
            continue
        props = dict(feat.get("properties") or {})
        feat_uid = _extract_feature_uid(props)
        if wanted_uid is not None:
            if feat_uid is None:
                continue
            if (
                feat_uid != wanted_uid
                and feat_uid.replace("_", "") != wanted_digits
            ):
                continue

        if layer_norm == "waterbody":
            raw_matched_features.append(feat)

        clean_props = {}
        if feat_uid is not None:
            clean_props["UID"] = feat_uid
        if layer_norm == "zoi":
            zoi_val = props.get("zoi_radius")
            if zoi_val is None:
                zoi_val = props.get("zoi")
            if zoi_val is None:
                zoi_val = props.get("zoi_wb")
            if zoi_val is not None:
                clean_props["zoi_radius"] = zoi_val
            if props.get("zoi_area") is not None:
                clean_props["zoi_area"] = props.get("zoi_area")
            if props.get("waterbody_name") is not None:
                clean_props["waterbody_name"] = props.get("waterbody_name")
        else:
            if props.get("MWS_UID") is not None:
                clean_props["MWS_UID"] = props.get("MWS_UID")
            elif props.get("mws_uid") is not None:
                clean_props["MWS_UID"] = props.get("mws_uid")
            if props.get("mws_uid_list") is not None:
                clean_props["mws_uid_list"] = props.get("mws_uid_list")
            if props.get("waterbody_name") is not None:
                clean_props["waterbody_name"] = props.get("waterbody_name")
            if props.get("area_ored") is not None:
                clean_props["area_ored"] = props.get("area_ored")

        features.append(
            {
                "type": "Feature",
                "properties": clean_props,
                "geometry": feat.get("geometry"),
            }
        )

    safe_fc = json_safe_geojson(
        {
            "type": "FeatureCollection",
            "features": features,
        }
    )
    if layer_norm == "waterbody" and raw_matched_features:
        _register_waterbodies_geojson_in_gazetteer(
            raw_matched_features, state, district, block
        )
    return safe_fc


_WGS84_GEOD = None


def _get_wgs84_geod():
    global _WGS84_GEOD
    if _WGS84_GEOD is None:
        from pyproj import Geod

        _WGS84_GEOD = Geod(ellps="WGS84")
    return _WGS84_GEOD


WATERBODY_NEAREST_FIELD_UNITS = {
    "UID": "id",
    "MWS_UID": "id",
    "mws_uid_list": "id_list",
    "waterbody_name": "name",
    "area": "ha",
    "distance_m": "m",
    "distance_km": "km",
    "latitude": "degrees",
    "longitude": "degrees",
}


def get_nearest_waterbodies_by_latlon(
    state, district, block, *, lat, lon, limit=5, max_features=50000
):
    """Return the closest ``limit`` waterbodies in a tehsil to ``(lat, lon)``.

    Computes exact geodesic distance (meters and kilometers) from ``(lat, lon)``
    to the nearest point on each waterbody polygon boundary (``0`` if the point
    lies inside or on the waterbody polygon).
    """
    from shapely.geometry import Point, shape
    from shapely.ops import nearest_points

    fc = get_waterbody_geometries_data(
        state=state,
        district=district,
        block=block,
        layer="waterbody",
        max_features=max_features,
    )
    query_pt = Point(float(lon), float(lat))
    geod = _get_wgs84_geod()

    candidates = []
    for feat in (fc or {}).get("features", []):
        if not isinstance(feat, dict):
            continue
        raw_geom = feat.get("geometry")
        if not raw_geom:
            continue
        try:
            geom = shape(raw_geom)
        except Exception:
            continue
        if geom.is_empty:
            continue

        if geom.covers(query_pt):
            dist_m = 0.0
        else:
            _, nearest_pt = nearest_points(query_pt, geom)
            _, _, dist_m = geod.inv(
                float(lon), float(lat), float(nearest_pt.x), float(nearest_pt.y)
            )
            dist_m = abs(float(dist_m))

        centroid = geom.centroid
        props = feat.get("properties") or {}
        record = {}
        if props.get("UID") is not None:
            record["UID"] = props["UID"]
        if props.get("MWS_UID") is not None:
            record["MWS_UID"] = props["MWS_UID"]
        if props.get("mws_uid_list") is not None:
            record["mws_uid_list"] = props["mws_uid_list"]
        if props.get("waterbody_name") is not None:
            record["waterbody_name"] = props["waterbody_name"]
        if props.get("area_ored") is not None:
            try:
                record["area"] = round(float(props["area_ored"]), 2)
            except (TypeError, ValueError):
                record["area"] = props["area_ored"]
        record["distance_m"] = round(dist_m, 2)
        record["distance_km"] = round(dist_m / 1000.0, 2)
        record["latitude"] = round(float(centroid.y), 6)
        record["longitude"] = round(float(centroid.x), 6)
        candidates.append((dist_m, str(record.get("UID") or ""), record))

    candidates.sort(key=lambda item: (item[0], item[1]))
    top_items = [item[2] for item in candidates[: int(limit)]]

    present_keys = set()
    for item in top_items:
        present_keys.update(item.keys())
    if present_keys:
        units = {
            k: v
            for k, v in WATERBODY_NEAREST_FIELD_UNITS.items()
            if k in present_keys
        }
    else:
        units = {
            k: v
            for k, v in WATERBODY_NEAREST_FIELD_UNITS.items()
            if k != "mws_uid_list"
        }

    return top_items, units


def validate_excel_headers(file_obj, expected_headers):
    try:
        df = pd.read_excel(file_obj, nrows=0)

        uploaded_headers = {str(col).strip().lower() for col in df.columns}

        missing = expected_headers - uploaded_headers
        extra = uploaded_headers - expected_headers

        if missing:
            return (False, f"Missing required columns: {', '.join(sorted(missing))}")

        return True, None

    except Exception as e:
        return False, f"Invalid Excel file format: {str(e)}"