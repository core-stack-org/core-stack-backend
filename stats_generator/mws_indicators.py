import os
import requests, json
import pandas as pd
import pymannkendall as mk
import numpy as np
import ast
from computing.config_loader import resolve_stats_excel_base_dir
from nrm_app.settings import EXCEL_PATH
from .utils import fetch_drought_layer_years, get_url
from rest_framework.response import Response
from rest_framework import status
from django.http import HttpResponse
from .kyl_legends import (
    AQUIFER_CLASS_TO_ID,
    SOGE_CLASS_TO_ID,
    SOIL_DRAINAGE_LABEL_TO_CODE,
    SOIL_TEXTURE_LABEL_TO_CODE,
    TREND_LABEL_TO_CODE,
    TREND_LABEL_TO_STR_CODE,
)

import re


SURFACE_WATER_PERCENT_FIELDS = (
    "avg_kharif_surface_water_mws",
    "avg_rabi_surface_water_mws",
    "avg_zaid_surface_water_mws",
)

WATER_TO_CROPPED_PERCENT_FIELDS = (
    "avg_water_surface_to_cropped_area_kharif",
    "avg_water_surface_to_cropped_area_rabi",
    "avg_water_surface_to_cropped_area_zaid",
)

NULLABLE_KYL_FIELDS = (
    SURFACE_WATER_PERCENT_FIELDS + WATER_TO_CROPPED_PERCENT_FIELDS
)


def compute_avg_season_water_to_cropped_percent(
    df_swb_annual_mws_data, df_crp_intensity_mws_data, season
):
    """Return mean annual ``(season_water_area / season_cropped_area) * 100``.

    Computed per hydrological year and averaged across years with valid
    positive seasonal cropped area (avoids dividing by number of years twice).
    Seasonal cropped area denominators:
      - kharif: single_kharif + doubly + triply cropped area
      - rabi:   single_non_kharif + doubly + triply cropped area
      - zaid:   triply cropped area only (small/often zero, so values can be
                large or None when no triple-cropped area exists)
    """
    if (
        df_swb_annual_mws_data is None
        or df_swb_annual_mws_data.empty
        or df_crp_intensity_mws_data is None
        or df_crp_intensity_mws_data.empty
    ):
        return None

    swb_row = df_swb_annual_mws_data.iloc[0]
    crp_row = df_crp_intensity_mws_data.iloc[0]
    season_pattern = re.compile(rf"{re.escape(season)}_area_in_ha_(\d{{4}}-\d{{4}})")
    years = [
        m.group(1)
        for col in df_swb_annual_mws_data.columns
        if (m := season_pattern.fullmatch(col))
    ]

    yearly_percents = []
    for year in years:
        swb_col = f"{season}_area_in_ha_{year}"
        swb_area = pd.to_numeric(swb_row[swb_col], errors="coerce")
        if pd.isna(swb_area):
            continue

        if season == "kharif":
            crop_cols = (
                f"single_kharif_cropped_area_in_ha_{year}",
                f"doubly_cropped_area_in_ha_{year}",
                f"triply_cropped_area_in_ha_{year}",
            )
        elif season == "rabi":
            crop_cols = (
                f"single_non_kharif_cropped_area_in_ha_{year}",
                f"doubly_cropped_area_in_ha_{year}",
                f"triply_cropped_area_in_ha_{year}",
            )
        elif season == "zaid":
            crop_cols = (f"triply_cropped_area_in_ha_{year}",)
        else:
            raise ValueError(f"Unsupported season: {season}")

        present_crop_cols = [
            c for c in crop_cols if c in df_crp_intensity_mws_data.columns
        ]
        if not present_crop_cols:
            continue

        crop_vals = [
            pd.to_numeric(crp_row[c], errors="coerce") for c in present_crop_cols
        ]
        valid_crop_vals = [float(v) for v in crop_vals if not pd.isna(v)]
        if not valid_crop_vals:
            continue
        cropped_area = sum(valid_crop_vals)
        if cropped_area <= 0:
            continue

        yearly_percents.append((float(swb_area) / cropped_area) * 100)

    if not yearly_percents:
        return None
    return round(float(sum(yearly_percents) / len(yearly_percents)), 4)


def compute_avg_season_surface_water_percent(df_swb_annual_mws_data, season):
    """Return mean annual ``(season_area / total_area) * 100`` across years with data.

    The denominator is ``total_area_in_ha_<year>`` (that year's observed
    surface-water area in the MWS, not total waterbody capacity). Returns
    ``None`` when no year has valid non-zero water area or the input is empty.
    """
    if df_swb_annual_mws_data is None or df_swb_annual_mws_data.empty:
        return None

    row = df_swb_annual_mws_data.iloc[0]
    # Discover years from the "total_area_in_ha_<year>" columns,
    # so newly added years are picked up automatically.
    years = [
        m.group(1)
        for col in df_swb_annual_mws_data.columns
        if (m := re.fullmatch(r"total_area_in_ha_(\d{4}-\d{4})", col))
    ]

    yearly_percents = []
    for year in years:
        total_col = f"total_area_in_ha_{year}"
        season_col = f"{season}_area_in_ha_{year}"
        if season_col not in df_swb_annual_mws_data.columns:
            continue
        total_area = pd.to_numeric(row[total_col], errors="coerce")
        season_area = pd.to_numeric(row[season_col], errors="coerce")
        # skip years with missing data or zero water (avoid divide-by-zero)
        if pd.isna(total_area) or pd.isna(season_area) or total_area == 0:
            continue
        yearly_percents.append((season_area / total_area) * 100)

    if not yearly_percents:
        return None
    return round(float(sum(yearly_percents) / len(yearly_percents)), 4)


def _prepare_kyl_results_df(results):
    """Build KYL results DataFrame, preserving None/NaN on nullable fields."""
    results_df = pd.DataFrame(results)
    nullable_cols = [
        col for col in NULLABLE_KYL_FIELDS if col in results_df.columns
    ]
    non_nullable_cols = [
        col for col in results_df.columns if col not in nullable_cols
    ]
    if non_nullable_cols:
        results_df[non_nullable_cols] = results_df[non_nullable_cols].fillna(-9999)
    return results_df


def _kyl_df_to_json_records(results_df):
    """Convert KYL results DataFrame to JSON-safe dicts (NaN -> None on nullable cols)."""
    nullable_cols = set(NULLABLE_KYL_FIELDS)
    records = results_df.to_dict(orient="records")
    for record in records:
        for col in nullable_cols:
            if col in record and record[col] is not None and pd.isna(record[col]):
                record[col] = None
    return records


def create_geojson_for_all_mws(existing_geojson_path, df, new_geojson_path):
    with open(existing_geojson_path) as f:
        existing_data = json.load(f)

    features = []

    for _, row in df.iterrows():
        uid = row["mws_id"]
        geometry = None

        for feature in existing_data["features"]:
            if feature["properties"].get("uid") == uid:
                geometry = feature["geometry"]
                break

        if geometry is None:
            print(
                f"No geometry found for uid: {uid}. Using default geometry (e.g., None)."
            )
            geometry = {"type": "Point", "coordinates": [0, 0]}

        properties = {
            k: (
                None
                if k in NULLABLE_KYL_FIELDS
                and v is not None
                and pd.isna(v)
                else v
            )
            for k, v in row.to_dict().items()
        }

        new_feature = {
            "type": "Feature",
            "geometry": geometry,
            "properties": properties,
        }
        features.append(new_feature)

    new_feature_collection = {"type": "FeatureCollection", "features": features}

    with open(new_geojson_path, "w") as f:
        json.dump(new_feature_collection, f)


def generate_mws_data_for_kyl_filters(
    state, district, block, file_type, regenerate=None
):
    state_folder = state.replace(" ", "_").upper()
    district_folder = district.replace(" ", "_").upper()
    file_xl_path = os.path.join(
        str(resolve_stats_excel_base_dir(EXCEL_PATH)),
        state_folder,
        district_folder,
        f"{district}_{block}",
    )
    if regenerate:
        file_path = None
    else:
        file_path = get_mws_KYL_filter_data(state, district, block, file_type)
    if not file_path:
        try:
            sheets = {
                "hydrological_annual": -1,
                "terrain": -1,
                "croppingIntensity_annual": -1,
                "surfaceWaterBodies_annual": -1,
                "croppingDrought_kharif": -1,
                "nrega_annual": -1,
                "mws_intersect_villages": -1,
                "change_detection_degradation": -1,
                "change_detection_afforestation": -1,
                "change_detection_deforestation": -1,
                "change_detection_urbanization": -1,
                "change_detection_cropintensity": -1,
                "facilities_proximity": -1,
                "terrain_lulc_slope": -1,
                "terrain_lulc_plain": -1,
                "restoration_vector": -1,
                "aquifer_vector": -1,
                "soge_vector": -1,
                "lcw_conflict": -1,
                "factory_csr": -1,
                "mining": -1,
                "green_credit": -1,
                "mws_intersect_swb": -1,
                "dem": -1,
                "canal": -1,
                "river": -1,
                "lulc_vector": -1,
                "drainage_density": -1,
                "overall_tree_change": -1,
                "soil_health": -1,
                "soil_type": -1,
                "change_detection_shrubchange": -1,
                "mws_connectivity": -1,
                "ndvi": -1,
                "forest_fringes": -1,
                "hydrological_seasonal": -1,
                "tree_in_grassland": -1,
                "antyodaya": -1,
                "forest_fire": -1,
                "livestock": -1,
            }

            try:
                with pd.ExcelFile(file_xl_path + ".xlsx") as xl:
                    available_sheets = xl.sheet_names  # Get list of available sheets

                    # Try to parse each sheet if it exists
                    for sheet_name in sheets.keys():
                        if sheet_name in available_sheets:
                            try:
                                sheets[sheet_name] = xl.parse(sheet_name)
                            except Exception as e:
                                print(f"Error parsing sheet {sheet_name}: {e}")
                                sheets[sheet_name] = -1
                        else:
                            print(f"Sheet {sheet_name} not found in Excel file")
                            sheets[sheet_name] = -1

            except Exception as e:
                print(f"Error reading Excel file: {e}")
                # Return all sheets as -1 if the file can't be read
                return {k: -1 for k in sheets.keys()}

            results = []
            df_hydrological_annual = sheets["hydrological_annual"]
            drought_years = fetch_drought_layer_years()

            for specific_mws_id in df_hydrological_annual["UID"].unique():
                hydro_annual_mws_data = df_hydrological_annual[
                    df_hydrological_annual["UID"] == specific_mws_id
                ]
                precipitation_columns = hydro_annual_mws_data.filter(
                    like="Precipitation"
                )  # Avg_precipitation
                total_percipitation_column = precipitation_columns.shape[1]
                sum_precipitation = precipitation_columns.sum(axis=1).sum()
                avg_percipitation = round(
                    sum_precipitation / total_percipitation_column, 4
                )

                rainfall_T = precipitation_columns.squeeze().tolist()
                result = mk.original_test(rainfall_T)
                rainfall_trend = TREND_LABEL_TO_STR_CODE.get(result.trend, "-1")
                try:
                    terrain_vector_mws_data = sheets["terrain"][
                        sheets["terrain"]["UID"] == specific_mws_id
                    ]
                    terrainCluster_ID = terrain_vector_mws_data.get(
                        "terrain_cluster_id", None
                    ).iloc[
                        0
                    ]  # terrain
                except:
                    terrainCluster_ID = -9999

                try:
                    df_crp_intensity_mws_data = sheets["croppingIntensity_annual"][
                        sheets["croppingIntensity_annual"]["UID"] == specific_mws_id
                    ]
                    df_crp_intensity_mws_data = df_crp_intensity_mws_data.fillna(0)

                    crp_Intensity_columns = df_crp_intensity_mws_data.filter(
                        like="cropping_intensity_unit_less"
                    )  # cropping_intensity_avg
                    total_crp_Intensity_column = crp_Intensity_columns.shape[1]
                    sum_crp_Intensity = crp_Intensity_columns.sum(axis=1).sum()
                    cropping_intensity_avg = round(
                        (
                            sum_crp_Intensity / total_crp_Intensity_column
                            if total_crp_Intensity_column > 0
                            else 0
                        ),
                        4,
                    )

                    ######### Cropping Intensity Trend  #################
                    crp_intensity_T = df_crp_intensity_mws_data.filter(
                        like="cropping_intensity_unit_less"
                    ).dropna()  # Drop rows with NaN for trend calculation
                    crp_intensity_T = crp_intensity_T.squeeze().tolist()[:-3]
                    result = mk.original_test(crp_intensity_T)

                    def sens_slope(data):
                        slopes = []
                        for i in range(len(data) - 1):
                            for j in range(i + 1, len(data)):
                                s = (data[j] - data[i]) / (j - i)
                                slopes.append(s)
                        return np.median(slopes)

                    cropping_intensity_trend_value = sens_slope(crp_intensity_T)
                    cropping_intensity_trend = TREND_LABEL_TO_STR_CODE.get(
                        result.trend, "-1"
                    )

                    # Total cropped area, replace NaN with 0 for these columns as well
                    total_cropped_area = df_crp_intensity_mws_data.iloc[0][
                        "sum_area_in_ha"
                    ]

                    # Handle single-cropped area calculation
                    single_crop_columns = df_crp_intensity_mws_data.filter(
                        like="single_cropped_area"
                    )  # avg_single_cropped
                    total_single_crop_column = single_crop_columns.shape[1]
                    sum_single_crop = single_crop_columns.sum(axis=1).sum()
                    percent_single_crop = (
                        sum_single_crop * 100 / total_cropped_area
                        if total_cropped_area > 0
                        else 0
                    )
                    avg_single_cropped = round(
                        (
                            percent_single_crop / total_single_crop_column
                            if total_single_crop_column > 0
                            else 0
                        ),
                        4,
                    )

                    # Handle doubly-cropped area calculation
                    double_crop_columns = df_crp_intensity_mws_data.filter(
                        like="doubly_cropped_area"
                    )  # avg_double_cropped
                    total_double_crop_column = double_crop_columns.shape[1]
                    sum_double_crop = double_crop_columns.sum(axis=1).sum()
                    percent_double_crop = (
                        sum_double_crop * 100 / total_cropped_area
                        if total_cropped_area > 0
                        else 0
                    )
                    avg_double_cropped = round(
                        (
                            percent_double_crop / total_double_crop_column
                            if total_double_crop_column > 0
                            else 0
                        ),
                        4,
                    )

                    # Handle triply-cropped area calculation
                    triply_crop_columns = df_crp_intensity_mws_data.filter(
                        like="triply_cropped_area"
                    )  # avg_triply_cropped
                    total_triply_crop_column = triply_crop_columns.shape[1]
                    sum_triply_crop = triply_crop_columns.sum(axis=1).sum()
                    percent_triply_crop = (
                        sum_triply_crop * 100 / total_cropped_area
                        if total_cropped_area > 0
                        else 0
                    )
                    avg_triply_cropped = round(
                        (
                            percent_triply_crop / total_triply_crop_column
                            if total_triply_crop_column > 0
                            else 0
                        ),
                        4,
                    )

                except Exception as e:
                    # Handle exception and ensure all variables are set
                    cropping_intensity_avg = -9999
                    cropping_intensity_trend = -9999
                    cropping_intensity_trend_value = -9999
                    avg_single_cropped = -9999
                    avg_double_cropped = -9999
                    avg_triply_cropped = -9999

                    print(f"Error occurred: {e}")

                ############### Kharif Average Rainfall ################
                kharif_annual_rainfall_ratio = -9999
                try:
                    df_hydrological_seasonal_mws_data = sheets["hydrological_seasonal"][
                        sheets["hydrological_seasonal"]["UID"] == specific_mws_id
                    ]

                    kharif_precipitation_columns = (
                        df_hydrological_seasonal_mws_data.filter(
                            like="precipitation_kharif_in_mm"
                        )
                    )

                    total_kharif_precipitation_columns = (
                        kharif_precipitation_columns.shape[1]
                    )

                    sum_kharif_precipitation = kharif_precipitation_columns.sum(
                        axis=1
                    ).sum()

                    avg_kharif_rainfall = round(
                        sum_kharif_precipitation / total_kharif_precipitation_columns, 4
                    )
                    kharif_annual_rainfall_ratio = (
                        round(avg_kharif_rainfall / avg_percipitation, 4)
                        if avg_percipitation not in (0, -9999)
                        and avg_kharif_rainfall != -9999
                        else -9999
                    )

                except Exception as e:
                    print(f"Error while fetching Kharif average rainfall: {e}")
                    kharif_annual_rainfall_ratio = -9999

                ##################### SWB #####################
                avg_water_surface_to_cropped_area_kharif = None
                avg_water_surface_to_cropped_area_rabi = None
                avg_water_surface_to_cropped_area_zaid = None
                try:
                    df_swb_annual_mws_data = sheets["surfaceWaterBodies_annual"][
                        sheets["surfaceWaterBodies_annual"]["UID"] == specific_mws_id
                    ]
                    df_crp_intensity_mws_data = sheets["croppingIntensity_annual"][
                        sheets["croppingIntensity_annual"]["UID"] == specific_mws_id
                    ]
                    avg_water_surface_to_cropped_area_kharif = (
                        compute_avg_season_water_to_cropped_percent(
                            df_swb_annual_mws_data, df_crp_intensity_mws_data, "kharif"
                        )
                    )
                    avg_water_surface_to_cropped_area_rabi = (
                        compute_avg_season_water_to_cropped_percent(
                            df_swb_annual_mws_data, df_crp_intensity_mws_data, "rabi"
                        )
                    )
                    avg_water_surface_to_cropped_area_zaid = (
                        compute_avg_season_water_to_cropped_percent(
                            df_swb_annual_mws_data, df_crp_intensity_mws_data, "zaid"
                        )
                    )

                except Exception as e:
                    avg_water_surface_to_cropped_area_kharif = None
                    avg_water_surface_to_cropped_area_rabi = None
                    avg_water_surface_to_cropped_area_zaid = None
                    print(f"Error occurred: {e}")

                ############ Swb_average
                seasonal_water_yearly = {}

                avg_kharif_surface_water_mws = -9999
                avg_rabi_surface_water_mws = -9999
                avg_zaid_surface_water_mws = -9999
                try:
                    df_swb_annual_mws_data = sheets["surfaceWaterBodies_annual"][
                        sheets["surfaceWaterBodies_annual"]["UID"] == specific_mws_id
                    ]
                    if not df_swb_annual_mws_data.empty:
                        row = df_swb_annual_mws_data.iloc[0]

                        # Discover years from the "total_area_in_ha_<year>" columns,
                        # so newly added years are picked up automatically.
                        years = [
                            m.group(1)
                            for col in df_swb_annual_mws_data.columns
                            if (m := re.fullmatch(r"total_area_in_ha_(\d{4}-\d{4})", col))
                        ]
                            # Store year-wise seasonal water surface areas for chart generation
                        for year in years:
                            total_col = f"total_area_in_ha_{year}"
                            kharif_col = f"kharif_area_in_ha_{year}"
                            rabi_col = f"rabi_area_in_ha_{year}"
                            zaid_col = f"zaid_area_in_ha_{year}"

                            def get_numeric_value(column):
                                if column not in df_swb_annual_mws_data.columns:
                                    return None

                                value = pd.to_numeric(row[column], errors="coerce")

                                if pd.isna(value):
                                    return None

                                return float(value)

                            seasonal_water_yearly[year] = {
                                "total": get_numeric_value(total_col),
                                "kharif": get_numeric_value(kharif_col),
                                "rabi": get_numeric_value(rabi_col),
                                "zaid": get_numeric_value(zaid_col),
                            }

                        def avg_season_percent(season):
                            yearly_percents = []
                            for year in years:
                                total_col = f"total_area_in_ha_{year}"
                                season_col = f"{season}_area_in_ha_{year}"
                                if season_col not in df_swb_annual_mws_data.columns:
                                    continue
                                total_area = pd.to_numeric(row[total_col], errors="coerce")
                                season_area = pd.to_numeric(row[season_col], errors="coerce")
                                # skip years with missing data or zero water (avoid divide-by-zero)
                                if pd.isna(total_area) or pd.isna(season_area) or total_area == 0:
                                    continue
                                yearly_percents.append((season_area / total_area) * 100)
                            if not yearly_percents:
                                return 0
                            return round(sum(yearly_percents) / len(yearly_percents), 4)

                        avg_kharif_surface_water_mws = avg_season_percent("kharif")
                        avg_rabi_surface_water_mws = avg_season_percent("rabi")
                        avg_zaid_surface_water_mws = avg_season_percent("zaid")
                    else:
                        avg_kharif_surface_water_mws = (
                            avg_rabi_surface_water_mws
                        ) = avg_zaid_surface_water_mws = 0

                except Exception:
                    avg_kharif_surface_water_mws = (
                        avg_rabi_surface_water_mws
                    ) = avg_zaid_surface_water_mws = None

                ###################### Mean of Kharif and Rabi Water Surface Area ######################
                mean_kharif_water_surface_area = -9999
                mean_rabi_water_surface_area = -9999
                mean_kharif_rabi_ratio = -9999
                try:
                    df_swb_annual_mws_data = sheets["surfaceWaterBodies_annual"][
                        sheets["surfaceWaterBodies_annual"]["UID"] == specific_mws_id
                    ]
                    try:

                        # Mean Kharif water surface area across all years
                        kharif_area_columns = df_swb_annual_mws_data.filter(
                            like="kharif_area_in_ha"
                        )

                        mean_kharif_water_surface_area = round(
                            kharif_area_columns.mean(axis=1).iloc[0],
                            (
                                4
                                if not kharif_area_columns.empty
                                and not df_swb_annual_mws_data.empty
                                else -9999
                            ),
                        )
                    except Exception as e:
                        print(f"Error calculating mean Kharif water surface area: {e}")
                        mean_kharif_water_surface_area = -9999

                    try:

                        # Mean Rabi water surface area across all years
                        rabi_area_columns = df_swb_annual_mws_data.filter(
                            like="rabi_area_in_ha"
                        )

                        mean_rabi_water_surface_area = round(
                            rabi_area_columns.mean(axis=1).iloc[0],
                            (
                                4
                                if not rabi_area_columns.empty
                                and not df_swb_annual_mws_data.empty
                                else -9999
                            ),
                        )

                    except Exception as e:
                        print(f"Error calculating mean Rabi water surface area: {e}")
                        mean_rabi_water_surface_area = -9999

                    # ---------------- Mean Kharif-Rabi Ratio ----------------
                    try:
                        if (
                            mean_kharif_water_surface_area != -9999
                            and mean_rabi_water_surface_area != -9999
                            and mean_kharif_water_surface_area > 0
                        ):
                            mean_kharif_rabi_ratio = round(
                                mean_rabi_water_surface_area
                                / mean_kharif_water_surface_area,
                                4,
                            )
                        else:
                            mean_kharif_rabi_ratio = -9999

                    except Exception as e:
                        print(f"Error calculating mean Kharif-Rabi ratio: {e}")
                        mean_kharif_rabi_ratio = -9999

                except Exception as e:
                    print(
                        f"Error while calculating mean Kharif-Rabi water surface area ratio: {e}"
                    )
                    mean_kharif_water_surface_area = -9999
                    mean_rabi_water_surface_area = -9999
                    mean_kharif_rabi_ratio = -9999

                ################# SWB Trend ######################
                trend_swb = -9999
                try:
                    df_swb_annual_mws_data = sheets["surfaceWaterBodies_annual"][
                        sheets["surfaceWaterBodies_annual"]["UID"] == specific_mws_id
                    ]
                    swb_T = df_swb_annual_mws_data.filter(
                        like="total_area_in_ha"
                    ).dropna()  # Drop rows with NaN for trend calculation
                    swb_T = swb_T.iloc[0].dropna().tolist()
                    result = mk.original_test(swb_T)

                    trend_swb = TREND_LABEL_TO_STR_CODE.get(result.trend, "-1")
                except:
                    trend_swb = -9999

                    ################# Numeric Water Surface Area Trend #################
                trend_water_surface_area_value = -9999
                try:
                    df_swb_annual_mws_data = sheets["surfaceWaterBodies_annual"][
                        sheets["surfaceWaterBodies_annual"]["UID"] == specific_mws_id
                    ]

                    swb_area_columns = df_swb_annual_mws_data.filter(
                        like="total_area_in_ha"
                    )

                    swb_area_values = (
                        pd.to_numeric(swb_area_columns.iloc[0], errors="coerce")
                        .dropna()
                        .tolist()
                    )

                    if len(swb_area_values) >= 2:
                        slopes = []

                        for i in range(len(swb_area_values) - 1):
                            for j in range(i + 1, len(swb_area_values)):
                                slope = (swb_area_values[j] - swb_area_values[i]) / (
                                    j - i
                                )

                                slopes.append(slope)

                        trend_water_surface_area_value = float(np.median(slopes))
                    else:
                        trend_water_surface_area_value = -9999

                except Exception as e:
                    print(f"Error calculating numeric water surface area trend: {e}")
                    trend_water_surface_area_value = -9999

                ######### G Trend  #################
                trend_g = -9999
                try:
                    G_Trend = (
                        hydro_annual_mws_data.filter(like="G")
                        .drop(
                            columns=hydro_annual_mws_data.filter(like="DeltaG").columns
                        )
                        .dropna()
                    )
                    G_Trend = G_Trend.squeeze().tolist()
                    result = mk.original_test(G_Trend)

                    def sens_slope(data):
                        slopes = []
                        for i in range(len(data) - 1):
                            for j in range(i + 1, len(data)):
                                s = (data[j] - data[i]) / (j - i)
                                slopes.append(s)
                        return np.median(slopes)

                    trend_g_value = sens_slope(G_Trend)
                    trend_g = TREND_LABEL_TO_STR_CODE.get(result.trend, "-1")
                except:
                    trend_g = -9999

                #########  drought_category  ##############
                monsoon_onset_day_range = -9999
                drought_category = -9999
                avg_dry_spell_in_weeks = -9999
                max_dry_spell_weeks = -9999
                max_drought_weeks = -9999
                try:
                    years = drought_years

                    df_crpDrought_mws_data = sheets["croppingDrought_kharif"][
                        sheets["croppingDrought_kharif"]["UID"] == specific_mws_id
                    ]

                    # ---------------- drought_category ----------------
                    try:
                        monsoon_onset_columns = df_crpDrought_mws_data.filter(
                            like="monsoon_onset"
                        )
                        monsoon_onset_days = [
                            pd.to_datetime(value).dayofyear
                            for value in monsoon_onset_columns.iloc[0]
                            if pd.notna(value)
                        ]

                        max_monsoon_onset_day = (
                            max(monsoon_onset_days) if monsoon_onset_days else 0
                        )
                        min_monsoon_onset_day = (
                            min(monsoon_onset_days) if monsoon_onset_days else 0
                        )

                        monsoon_onset_day_range = (
                            max_monsoon_onset_day - min_monsoon_onset_day
                            if monsoon_onset_days
                            else -9999
                        )

                        severe_columns = df_crpDrought_mws_data.filter(
                            like="Severe_in_weeks"
                        )
                        moderate_columns = df_crpDrought_mws_data.filter(
                            like="Moderate_in_weeks"
                        )

                        max_drought_weeks_severe = severe_columns.max(axis=1).iloc[0]
                        max_drought_weeks_moderate = moderate_columns.max(axis=1).iloc[
                            0
                        ]

                        max_drought_weeks = (
                            max_drought_weeks_severe + max_drought_weeks_moderate
                        )

                        sum_moderate_severe = {
                            year: (
                                1
                                if (
                                    df_crpDrought_mws_data.iloc[0][
                                        f"Moderate_in_weeks_{year}"
                                    ]
                                    + df_crpDrought_mws_data.iloc[0][
                                        f"Severe_in_weeks_{year}"
                                    ]
                                )
                                >= 5
                                else 0
                            )
                            for year in years
                        }
                        sum_of_values = sum(sum_moderate_severe.values())
                        drought_category = None
                        if sum_of_values >= 2:
                            drought_category = 2
                        else:
                            drought_category = sum_of_values
                    except Exception as e:
                        print(f"Error while calculating drought category: {e}")
                        drought_category = -9999

                    # ---------------- max_drought_weeks ----------------
                    max_drought_weeks = -9999
                    try:
                        severe_columns = df_crpDrought_mws_data.filter(
                            like="Severe_in_weeks"
                        )

                        moderate_columns = df_crpDrought_mws_data.filter(
                            like="Moderate_in_weeks"
                        )

                        max_drought_weeks_severe = severe_columns.max(axis=1).iloc[0]
                        max_drought_weeks_moderate = moderate_columns.max(axis=1).iloc[
                            0
                        ]

                        max_drought_weeks = (
                            max_drought_weeks_severe + max_drought_weeks_moderate
                        )

                    except Exception as e:
                        print(f"Error while calculating max drought weeks: {e}")
                        max_drought_weeks = -9999

                    ########   avg_dry_spell_in_weeks
                    avg_dry_spell_in_weeks = -9999
                    try:
                        dryspell_columns = df_crpDrought_mws_data.filter(
                            like="drysp_unit_4_weeks"
                        )  # avg_dry_spell_in_weeks
                        total_dryspell_column = dryspell_columns.shape[1]
                        sum_dryspell = dryspell_columns.sum(axis=1).sum()
                        avg_dry_spell_in_weeks = round(
                            (
                                sum_dryspell / total_dryspell_column
                                if total_dryspell_column > 0
                                else 0
                            ),
                            4,
                        )
                    except Exception as e:
                        print(f"Error while calculating average dry spell: {e}")
                        avg_dry_spell_in_weeks = -9999

                    ################# Max Dry Spell Weeks #################
                    max_dry_spell_weeks = -9999
                    try:
                        dryspell_columns = df_crpDrought_mws_data.filter(
                            like="drysp_unit_4_weeks"
                        )

                        dryspell_values = dryspell_columns.apply(
                            pd.to_numeric, errors="coerce"
                        )

                        max_dry_spell_weeks = (
                            dryspell_values.max(axis=1).iloc[0]
                            if not dryspell_values.empty
                            else -9999
                        )

                    except Exception as e:
                        print(f"Error calculating maximum dry spell weeks: {e}")
                        max_dry_spell_weeks = -9999

                except Exception as e:
                    drought_category = -9999
                    avg_dry_spell_in_weeks = -9999
                    max_dry_spell_weeks = -9999
                    max_drought_weeks = -9999

                ################# avg_runoff
                runoff_columns = hydro_annual_mws_data.filter(
                    like="RunOff"
                )  # avg_runoff
                total_runoff_column = runoff_columns.shape[1]
                sum_runoff = runoff_columns.sum(axis=1).sum()
                avg_runoff = sum_runoff / total_runoff_column

                ############## Nrega Asset ##########################
                nrega_count = {
                    "irrigation": -9999,
                    "swc": -9999,
                    "plantations": -9999,
                }
                nrega_assets_sum = -9999
                try:
                    df_nrega_assets_mws_data = sheets["nrega_annual"][
                        sheets["nrega_annual"]["mws_id"] == specific_mws_id
                    ]
                    nrega_count = {}
                    irrigation_columns = df_nrega_assets_mws_data.filter(
                        like="Irrigation on farms_count"
                    )
                    swc_columns = df_nrega_assets_mws_data.filter(
                        like="Soil and water conservation_count"
                    )
                    plantations_columns = df_nrega_assets_mws_data.filter(
                        like="Plantations_count"
                    )
                    nrega_count["irrigation"] = (
                        irrigation_columns.select_dtypes(include="number").sum().sum()
                    )
                    nrega_count["swc"] = (
                        swc_columns.select_dtypes(include="number").sum().sum()
                    )
                    nrega_count["plantations"] = (
                        plantations_columns.select_dtypes(include="number").sum().sum()
                    )
                    nrega_assets_sum = (
                        df_nrega_assets_mws_data.iloc[:, 1:]
                        .select_dtypes(include="number")
                        .sum()
                        .sum()
                    )
                except:
                    nrega_count = {
                        "irrigation": -9999,
                        "swc": -9999,
                        "plantations": -9999,
                    }
                    nrega_assets_sum = -9999

                ############ MWS Intersect Villages  ########################
                mws_intersect_villages = []
                try:
                    df_mws_inters_villages_mws_data = sheets["mws_intersect_villages"][
                        sheets["mws_intersect_villages"]["MWS UID"] == specific_mws_id
                    ]
                    mws_intersect_villages = df_mws_inters_villages_mws_data.get(
                        "Village IDs", None
                    ).iloc[0]
                    mws_intersect_villages = ast.literal_eval(mws_intersect_villages)
                except:
                    mws_intersect_villages = []

                ############  Change Detection Degradation  ###################
                degradation_land_area = -9999
                change_in_cropping_intensity_area = -9999
                cropping_to_shrub_area = -9999
                
                try:
                    df_change_degr_detection_mws_data = sheets[
                        "change_detection_degradation"
                    ][sheets["change_detection_degradation"]["UID"] == specific_mws_id]

                    df_change_crp_detection_mws_data = sheets[
                        "change_detection_cropintensity"
                    ][
                        sheets["change_detection_cropintensity"]["UID"]
                        == specific_mws_id
                    ]

                    ########### Cropping to Shrub Area #####################
                    try:
                        cropping_to_shrub_area = df_change_degr_detection_mws_data[
                            "farm_to_scrub_land_area_in_ha"
                        ].iloc[0]

                    except:
                        cropping_to_shrub_area = -9999

                    ########### Degradation Land area #####################
                    try:
                        degr_sum = (
                            df_change_degr_detection_mws_data[
                                [
                                    "farm_to_barren_area_in_ha",
                                    "farm_to_scrub_land_area_in_ha",
                                ]
                            ]
                            .sum(axis=1)
                            .iloc[0]
                        )

                        crp_sum = (
                            df_change_crp_detection_mws_data[
                                [
                                    "double_to_single_area_in_ha",
                                    "triple_to_double_area_in_ha",
                                    "triple_to_single_area_in_ha",
                                ]
                            ]
                            .sum(axis=1)
                            .iloc[0]
                        )
                        degradation_land_area = degr_sum + crp_sum
                    except:
                        degradation_land_area = -9999

                        ###### Change in cropping intensity area #######
                    try:
                        change_in_cropping_intensity_area = (
                            df_change_crp_detection_mws_data.get(
                                "total_change_crop_intensity_area_in_ha", None
                            ).iloc[0]
                        )
                    except:
                        change_in_cropping_intensity_area = -9999

                except:
                    degradation_land_area = -9999
                    change_in_cropping_intensity_area = -9999
                    cropping_to_shrub_area = -9999

                ############  Change Detection Afforestation  ###################

                forest_to_farm = -9999
                deforestation_land_area = -9999
                afforestation_land_area = -9999
                try:
                    df_change_affo_detection_mws_data = sheets[
                        "change_detection_afforestation"
                    ][
                        sheets["change_detection_afforestation"]["UID"]
                        == specific_mws_id
                    ]
                    afforestation_column = [
                        "barren_to_forest_area_in_ha",
                        "farm_to_forest_area_in_ha",
                    ]
                    afforestation_land_area = df_change_affo_detection_mws_data.get(
                        "total_afforestation_area_in_ha", None
                    ).iloc[0]
                except:
                    afforestation_land_area = -9999

                ############  Change Detection Deforestation  ###################
                deforestation_land_area = -9999
                try:
                    df_change_defo_detection_mws_data = sheets[
                        "change_detection_deforestation"
                    ][
                        sheets["change_detection_deforestation"]["UID"]
                        == specific_mws_id
                    ]
                    forest_to_farm = df_change_defo_detection_mws_data.get(
                        "forest_to_farm_area_in_ha", None
                    ).iloc[0]
                    deforestation_land_area = df_change_defo_detection_mws_data.get(
                        "total_deforestation_area_in_ha", None
                    ).iloc[0]

                except:
                    deforestation_land_area = -9999

                ############ Tree Cover Gain/Loss Thresholds ################
                tree_cover_gain_75_percent = -9999
                try:
                    tree_cover_gain_75_percent = (
                        deforestation_land_area * 0.75
                        if deforestation_land_area != -9999
                        else -9999
                    )

                except Exception as e:
                    print(
                        f"Tree cover gain threshold error for UID {specific_mws_id}: {e}"
                    )
                    tree_cover_gain_75_percent = -9999

                ############  Change Detection Urbanization  ###################
                urbanization_land_area = -9999
                try:
                    df_change_urba_detection_mws_data = sheets[
                        "change_detection_urbanization"
                    ][sheets["change_detection_urbanization"]["UID"] == specific_mws_id]
                    urbanization_land_area = df_change_urba_detection_mws_data.get(
                        "total_urbanization_area_in_ha", None
                    ).iloc[0]
                except:
                    urbanization_land_area = -9999

                    ############## Facilities Proximity ################
                dist_to_bank = -9999
                try:
                    df_facilities_proximity_mws_data = sheets["facilities_proximity"][
                        sheets["facilities_proximity"]["village_id"].isin(
                            mws_intersect_villages
                        )
                    ]

                    dist_to_bank = (
                        df_facilities_proximity_mws_data[
                            [
                                "bank_mitra_distance_in_km",
                                "bank_branch_distance_in_km",
                                "bank_atm_distance_in_km",
                            ]
                        ]
                        .max(axis=1)
                        .iloc[0]
                    )

                except Exception as e:
                    print(f"BANK ERROR for UID {specific_mws_id}: {e}")
                    dist_to_bank = -9999

                ############## Distance to Cooperatives ################
                dist_to_coops = -9999
                try:
                    df_facilities_proximity_mws_data = sheets["facilities_proximity"][
                        sheets["facilities_proximity"]["village_id"].isin(
                            mws_intersect_villages
                        )
                    ]

                    dist_to_coops = pd.to_numeric(
                        df_facilities_proximity_mws_data[
                            "cooperative_cat_distance_in_km"
                        ],
                        errors="coerce",
                    ).max()

                    if pd.isna(dist_to_coops):
                        dist_to_coops = -9999

                except Exception as e:
                    print(f"COOPERATIVES ERROR for UID {specific_mws_id}: {e}")
                    dist_to_coops = -9999

                ############ Max Livestock Load ########################
                max_livestock_score = -9999
                try:
                    df_livestock = sheets["livestock"]
                    df_livestock_mws_data = df_livestock[
                        df_livestock["village_id"].isin(mws_intersect_villages)
                    ]
                    if df_livestock_mws_data.empty:
                        max_livestock_score = -9999
                    else:
                        max_livestock_score = round(
                            (
                                df_livestock_mws_data["large_animals_total"] * 3
                                + df_livestock_mws_data["small_animals_total"]
                            ).max(),
                            4,
                        )
                except Exception as e:
                    print(f"Error while calculating max livestock score: {e}")
                    max_livestock_score = -9999

                ############# Terrain lulc slope / plain  #####################
                lulc_slope_category = -9999
                try:
                    df_lulc_slope_mws_data = sheets["terrain_lulc_slope"][
                        sheets["terrain_lulc_slope"]["UID"] == specific_mws_id
                    ]
                    lulc_slope_category = (
                        df_lulc_slope_mws_data.get("cluster_name", pd.NA).iloc[0]
                        if not df_lulc_slope_mws_data.empty
                        else None
                    )

                except:
                    lulc_slope_category = -9999

                try:
                    lulc_plain_category = -9999
                    df_lulc_plain_mws_data = sheets["terrain_lulc_plain"][
                        sheets["terrain_lulc_plain"]["UID"] == specific_mws_id
                    ]
                    lulc_plain_category = (
                        df_lulc_plain_mws_data.get("cluster_name", pd.NA).iloc[0]
                        if not df_lulc_plain_mws_data.empty
                        else None
                    )

                except:
                    lulc_plain_category = -9999

                ################# Restoration Vector  #########################
                wide_scale_restoration = -9999
                area_protection = -9999
                try:
                    df_restoration_vector_mws_data = sheets["restoration_vector"][
                        sheets["restoration_vector"]["UID"] == specific_mws_id
                    ]
                    wide_scale_restoration = df_restoration_vector_mws_data.get(
                        "wide_scale_restoration_area_in_ha", None
                    ).iloc[0]
                    area_protection = df_restoration_vector_mws_data.get(
                        "protection_area_in_ha", None
                    ).iloc[0]
                except:
                    wide_scale_restoration = -9999
                    area_protection = -9999

                ################# Aquifer Vector  #########################
                aquifer_class = -9999
                try:
                    df_aquifer_vector_mws_data = sheets["aquifer_vector"][
                        sheets["aquifer_vector"]["UID"] == specific_mws_id
                    ]
                    aquifer_class_name = df_aquifer_vector_mws_data.get(
                        "aquifer_class", None
                    ).iloc[0]
                    if aquifer_class_name == "Alluvium":
                        aquifer_class_name = "Alluvial"
                    aquifer_class = int(AQUIFER_CLASS_TO_ID.get(aquifer_class_name, ""))
                except Exception:
                    aquifer_class = -9999

                ################# SOGE Vector  #########################
                try:
                    df_soge_vector_mws_data = sheets["soge_vector"][
                        sheets["soge_vector"]["UID"] == specific_mws_id
                    ]
                    soge_class_name = df_soge_vector_mws_data.get(
                        "class_name_2025", None
                    ).iloc[0]
                    soge_class = int(
                        SOGE_CLASS_TO_ID.get(soge_class_name, "")
                    )  # Returns None if not found
                except Exception:
                    soge_class = -9999

                ################## LCW Conflict  ######################
                ## if count is 0 then Areas with no conflicts else Areas with conflicts
                lcw_conflict = -9999
                try:
                    lcw_conflict_count = sheets["lcw_conflict"][
                        sheets["lcw_conflict"]["UID"] == specific_mws_id
                    ].shape[0]
                    if lcw_conflict_count == 0:
                        lcw_conflict = 0
                    else:
                        lcw_conflict = 1
                except Exception as e:
                    lcw_conflict = 0

                ################## mining  ######################
                ## if count is 0 then Areas with no mining else Areas with mining
                mining = 0
                try:
                    mining_df = sheets["mining"]
                    mining_rows = mining_df[mining_df["UID"] == specific_mws_id]
                    non_uid_cols = [c for c in mining_rows.columns if c != "UID"]
                    if non_uid_cols:
                        mining_rows = mining_rows.dropna(
                            subset=non_uid_cols, how="all"
                        )
                    mining_count = mining_rows.shape[0]
                    if mining_count == 0:
                        mining = 0
                    else:
                        mining = 1
                except Exception as e:
                    mining = 0

                ################## green credit  ######################
                ## if count is 0 then Areas with no green credit else Areas with green credit
                green_credit = 0
                try:
                    green_credit_count = sheets["green_credit"][
                        sheets["green_credit"]["UID"] == specific_mws_id
                    ].shape[0]
                    if green_credit_count == 0:
                        green_credit = 0
                    else:
                        green_credit = 1
                except Exception as e:
                    green_credit = 0

                ################## factory csr  ######################
                ## if count is 0 then Areas with no factory else Areas with factory
                factory_csr = 0
                try:
                    factory_csr_count = sheets["factory_csr"][
                        sheets["factory_csr"]["UID"] == specific_mws_id
                    ].shape[0]
                    if factory_csr_count == 0:
                        factory_csr = 0
                    else:
                        factory_csr = 1
                except Exception as e:
                    factory_csr = 0

                ############ MWS Intersect Swb ########################
                mws_intersect_swb = []
                try:
                    swb_df = sheets["mws_intersect_swb"]

                    if swb_df is not -1 and not swb_df.empty:
                        mws_swb_data = swb_df[swb_df["UID"] == specific_mws_id]

                        mws_intersect_swb = mws_swb_data.apply(
                            lambda row: {
                                "swbId": str(row["SWB_UID"]),
                                "swbName": (
                                    str(row["Waterbodies_name"])
                                    if pd.notna(row["Waterbodies_name"])
                                    else ""
                                ),
                                "latitude": (
                                    float(row["Latitude"])
                                    if pd.notna(row["Latitude"])
                                    else None
                                ),
                                "longitude": (
                                    float(row["Longitude"])
                                    if pd.notna(row["Longitude"])
                                    else None
                                ),
                            },
                            axis=1,
                        ).tolist()
                    else:
                        mws_intersect_swb = []

                except Exception as e:
                    print(f"Error in SWB funda: {e}")
                    mws_intersect_swb = []

                ############ DEM (Digital Elevation Model) ########################
                relief = -9999
                mean_elevation = -9999
                relative_mean_elevation = -9999
                try:
                    dem_df = sheets["dem"]
                    if dem_df is not -1 and not dem_df.empty:
                        mws_dem_data = dem_df[dem_df["UID"] == specific_mws_id]

                        # Average of all UID mean elevations
                        overall_mean_elevation = dem_df["mean_elevation_in_m"].mean()
                        if not mws_dem_data.empty:
                            row = mws_dem_data.iloc[0]
                            relief = round(
                                row["max_elevation_in_m"] - row["min_elevation_in_m"], 2
                            )
                            mean_elevation = round(row["mean_elevation_in_m"], 2)

                            # Relative mean elevation
                            if overall_mean_elevation != 0:
                                relative_mean_elevation = round(
                                    (mean_elevation - overall_mean_elevation), 2
                                )
                            else:
                                relative_mean_elevation = 0

                        else:
                            relief = 0
                            mean_elevation = 0
                            relative_mean_elevation = 0

                    else:
                        relief = -9999
                        mean_elevation = -9999
                        relative_mean_elevation = -9999

                except Exception as e:
                    print(f"Error in getting DEM data: {e}")
                    relief = -9999
                    mean_elevation = -9999
                    relative_mean_elevation = -9999

                ############ Canal ########################
                canal_available = False
                try:
                    canal_df = sheets["canal"]
                    if canal_df is not -1 and not canal_df.empty:
                        mws_canal_data = canal_df[canal_df["UID"] == specific_mws_id]
                        if not mws_canal_data.empty:
                            canal_available = True
                        else:
                            canal_available = False

                    else:
                        canal_available = False

                except Exception as e:
                    print(f"Error in getting canal data: {e}")
                    canal_available = False

                ############ Canal ########################
                river_available = False
                try:
                    river_df = sheets["river"]
                    if river_df is not -1 and not river_df.empty:
                        mws_river_data = river_df[river_df["UID"] == specific_mws_id]
                        if not mws_river_data.empty:
                            river_available = True
                        else:
                            river_available = False

                    else:
                        river_available = False

                except Exception as e:
                    print(f"Error in getting canal data: {e}")
                    river_available = False

                ############ lulc vector ########################
                try:
                    lulc_shrub_percent = -9999
                    lulc_forest_percent = -9999

                    lulc_df = sheets["lulc_vector"]

                    if lulc_df is not -1 and not lulc_df.empty:

                        mws_lulc_data = lulc_df[lulc_df["UID"] == specific_mws_id]

                        if not mws_lulc_data.empty:

                            row = mws_lulc_data.iloc[0]

                            # Total area
                            area_in_ha = float(row.get("area_in_ha", 0))

                            # Shrub
                            shrub_cols = [
                                col
                                for col in lulc_df.columns
                                if col.startswith("shrub_scrub_area_in_ha_")
                            ]

                            lulc_shrub_area = round(
                                sum(row[col] for col in shrub_cols) / len(shrub_cols), 2
                            )

                            # Forest
                            forest_cols = [
                                col
                                for col in lulc_df.columns
                                if col.startswith("tree_forest_area_in_ha_")
                            ]

                            lulc_forest_area = round(
                                sum(row[col] for col in forest_cols) / len(forest_cols),
                                2,
                            )

                            if area_in_ha > 0:
                                lulc_shrub_percent = round(
                                    (lulc_shrub_area / area_in_ha) * 100, 2
                                )

                                lulc_forest_percent = round(
                                    (lulc_forest_area / area_in_ha) * 100, 2
                                )
                    else:
                        lulc_shrub_percent = -9999
                        lulc_forest_percent = -9999
                except Exception as e:
                    print(f"Error in LULC vector: {e}")

                    lulc_shrub_percent = -9999
                    lulc_forest_percent = -9999

                ################### cropping intensity ###############

                lulc_crop_percent = -9999
                cropped_area_in_ha = -9999
                try:
                    crop_df = sheets["croppingIntensity_annual"]
                    if crop_df is not -1 and not crop_df.empty:
                        df_crp_intensity_mws_data = crop_df[
                            crop_df["UID"] == specific_mws_id
                        ]
                        if not df_crp_intensity_mws_data.empty:
                            row = df_crp_intensity_mws_data.iloc[0]
                            area_in_ha = float(row.get("area_in_ha", 0))
                            cropped_area_in_ha = float(row.get("sum_area_in_ha", 0))

                            lulc_crop_percent = round(
                                (cropped_area_in_ha / area_in_ha) * 100, 2
                            )
                        else:
                            lulc_crop_percent = -9999
                except Exception as e:
                    print(f"error in croppingIntensity_annual{e}")

                ############ Canal ########################
                drainage_density = -9999
                try:
                    drainage_density_df = sheets["drainage_density"]
                    if drainage_density_df is not -1 and not drainage_density_df.empty:
                        mws_drainage_density_data = drainage_density_df[
                            drainage_density_df["UID"] == specific_mws_id
                        ]
                        if not mws_drainage_density_data.empty:
                            row = mws_drainage_density_data.iloc[0]
                            drainage_density = round(
                                row["drainage_density_std_in_km_per_km2"], 2
                            )
                        else:
                            drainage_density = 0

                    else:
                        drainage_density = -9999

                except Exception as e:
                    print(f"Error in getting drainage_density data: {e}")
                    drainage_density = -9999

                ############ overall_tree_change #################

                reduction_canopy_density_height = -9999
                increase_canopy_density_height = -9999
                degradation_in_forests = -9999
                trees_in_forest_loss = -9999
                tree_cover_area = -9999
                try:

                    overall_tree_change_df = sheets["overall_tree_change"]
                    if (
                        overall_tree_change_df is not -1
                        and not overall_tree_change_df.empty
                    ):
                        overall_tree_change_data = overall_tree_change_df[
                            overall_tree_change_df["UID"] == specific_mws_id
                        ]
                        if not overall_tree_change_data.empty:
                            row = overall_tree_change_data.iloc[0]
                            reduction_canopy_density_height = row.get(
                                "degradation_in_percent", -9999
                            )
                            increase_canopy_density_height = row.get(
                                "improvement_in_percent", -9999
                            )
                            degradation_in_forests = row.get(
                                "degradation_area_in_ha", -9999
                            )

                            trees_in_forest_loss = row.get(
                                "deforestation_area_in_ha", -9999
                            )

                            tree_cover_area = row.get(
                                "area_under_tree_cover_in_ha", -9999
                            )
                except Exception as e:
                    print(f"Error in getting overall_tree_change data: {e}")
                    
                ########## soil health ###########
                try:
                    nitrogen_levels = -9999
                    phosphoros_levels = -9999
                    potassium_levels = -9999
                    organic_carbon = -9999
                    organic_carbon_tree_cover = -9999

                    soil_health_df = sheets["soil_health"]
                    if soil_health_df is not -1 and not soil_health_df.empty:
                        soil_health_data = soil_health_df[
                            soil_health_df["UID"] == specific_mws_id
                        ]
                        if not soil_health_data.empty:
                            row = soil_health_data.iloc[0]
                            nitrogen_levels = row.get("N_p50_in_kg_per_ha", -9999)
                            phosphoros_levels = row.get("P_p50_in_kg_per_ha", -9999)
                            potassium_levels = row.get("K_p50_in_kg_per_ha", -9999)
                            organic_carbon = row.get("OC_p50_in_percent", -9999)
                            organic_carbon_tree_cover = row.get(
                                "OC_OLM_p50_in_percent", -9999
                            )
                except Exception as e:
                    print(f"Error while fetching data for soil health {e}")

                ###### soil type ###########
                try:
                    soil_drainage = -9999
                    soil_texture = -9999
                    soil_ph = -9999

                    soil_type_df = sheets["soil_type"]
                    if soil_type_df is not -1 and not soil_type_df.empty:
                        soil_type_data = soil_type_df[
                            soil_type_df["UID"] == specific_mws_id
                        ]
                        if not soil_type_data.empty:
                            row = soil_type_data.iloc[0]
                            soil_drainage = SOIL_DRAINAGE_LABEL_TO_CODE.get(
                                row.get("soil_drainage_classes", -9999), -9999
                            )
                            soil_texture = SOIL_TEXTURE_LABEL_TO_CODE.get(
                                row.get("subsoil_texture", -9999), -9999
                            )
                            soil_ph = row.get("topsoil_ph", -9999)

                except Exception as e:
                    print(f"Error occured while fetching data for soil type {e}")

                ####### change vector Shrubchange ##########
                try:
                    reduction_in_shrubland_cover = -9999

                    change_detection_shrubchange_df = sheets[
                        "change_detection_shrubchange"
                    ]
                    if (
                        change_detection_shrubchange_df is not -1
                        and not change_detection_shrubchange_df.empty
                    ):
                        change_detection_shrubchange_data = (
                            change_detection_shrubchange_df[
                                change_detection_shrubchange_df["UID"]
                                == specific_mws_id
                            ]
                        )
                        if not change_detection_shrubchange_data.empty:
                            row = change_detection_shrubchange_data.iloc[0]
                            reduction_in_shrubland_cover = row.get(
                                "total_change_area_in_ha", -9999
                            )
                except Exception as e:
                    print(
                        f"error occured while fetching data for change_detection_shrubchange {e}"
                    )

                ############ Count of Upstream MWS ########################
                try:
                    mws_connectivity_df = sheets["mws_connectivity"]

                    upstream_mws_data = mws_connectivity_df[
                        mws_connectivity_df["UID"] == specific_mws_id
                    ]

                    if not upstream_mws_data.empty:
                        upstream_mws = upstream_mws_data.iloc[0]["upstream_mws"]

                        if isinstance(upstream_mws, str):
                            upstream_mws = ast.literal_eval(upstream_mws)

                        upstream_mws_count = len(upstream_mws)
                    else:
                        upstream_mws_count = 0

                except Exception as e:
                    print(f"Error while fetching upstream MWS data: {e}")
                    upstream_mws_count = -9999

                    ############### NDVI Shrub trend #########################
                shrub_trend = -9999
                try:
                    df_ndvi_mws_data = sheets["ndvi"][
                        sheets["ndvi"]["UID"] == specific_mws_id
                    ]
                    shrub_trend = df_ndvi_mws_data["shrub_trend"].iloc[0]

                    shrub_trend = TREND_LABEL_TO_CODE.get(
                        str(shrub_trend).strip().lower(), -9999
                    )

                except Exception as e:
                    print(f"Error while fetching shrub trend: {e}")
                    shrub_trend = -9999

                    ############## Forest Fringe ################
                trees_in_forest_fringe_loss = -9999
                try:
                    df_forest_fringe_mws_data = sheets["forest_fringes"][
                        sheets["forest_fringes"]["UID"] == specific_mws_id
                    ]

                    trees_in_forest_fringe_loss = df_forest_fringe_mws_data[
                        "tree_deforestation_fringe_area_in_ha"
                    ].iloc[0]

                except Exception as e:
                    print(f"Error while fetching forest fringe loss: {e}")
                    trees_in_forest_fringe_loss = -9999

                    ############ Mean Annual Delta G #################
                mean_annual_delta_g_mm = -9999
                try:
                    delta_g_columns = hydro_annual_mws_data.filter(like="DeltaG")

                    if not delta_g_columns.empty:
                        mean_annual_delta_g_mm = round(
                            delta_g_columns.mean(axis=1).iloc[0], 4
                        )
                    else:
                        mean_annual_delta_g_mm = -9999

                except Exception as e:
                    print(f"Error while calculating mean annual DeltaG: {e}")
                    mean_annual_delta_g_mm = -9999

                    ############## Trees in Grassland Loss ################
                trees_in_grassland_loss = -9999
                try:
                    df_tree_in_grassland_mws_data = sheets["tree_in_grassland"][
                        sheets["tree_in_grassland"]["UID"] == specific_mws_id
                    ]

                    trees_in_grassland_loss = df_tree_in_grassland_mws_data[
                        "tree_loss_in_tree_in_shrub_area_in_ha"
                    ].iloc[0]

                except Exception as e:
                    print(f"Error while fetching trees in grassland loss: {e}")
                    trees_in_grassland_loss = -9999


                ################### SHG penetration ########################
                shg_penetration = -9999
                try:
                    df_antyodaya_mws_data = sheets["antyodaya"][
                        sheets["antyodaya"]["village_id"]
                        .astype(str)
                        .isin(
                            [str(village_id) for village_id in mws_intersect_villages]
                        )
                    ]

                    shg_penetration = df_antyodaya_mws_data["shg_pen_feat_value"].iloc[
                        0
                    ]

                except Exception as e:
                    print(f"SHG ERROR for UID {specific_mws_id}: {e}")
                    shg_penetration = -9999

                ############## Forest Fire Count ################   
                fire_count_per_year = 0
                try:
                    df_forest_fire_data = sheets["forest_fire"][
                        sheets["forest_fire"]["UID"] == specific_mws_id
                    ]
                    if not df_forest_fire_data.empty:
                        raw_fire = df_forest_fire_data["fire_count_per_year"].iloc[0]
                        if pd.isna(raw_fire) or raw_fire in (-9999, -9999.0):
                            fire_count_per_year = 0
                        else:
                            fire_count_per_year = raw_fire
                except Exception as e:
                    print(f"error while getting fire frp mean: {e}")
                    fire_count_per_year = 0

                def get_percentile_for_value(row, value, nutrient, unit="kg_per_ha"):
                    percentiles = [5, 10, 20, 30, 40, 50, 60, 70, 80, 90, 95]
                    values = [row[f"{nutrient}_p{p:02d}_in_{unit}"] for p in percentiles]

                    if any(pd.isna(v) for v in values):
                        return -9999

                    k = sum(1 for v in values if v <= value)

                    if k == 0:
                        return 0.0
                    if k == len(values):
                        return 100.0

                    lower_p, upper_p = percentiles[k - 1], percentiles[k]
                    lower_v, upper_v = values[k - 1], values[k]

                    return lower_p + (value - lower_v) / (upper_v - lower_v) * (upper_p - lower_p)


                def get_low_nutrient_area(soil_health_df, mws_id, nutrient, threshold, unit="kg_per_ha"):
                    try:
                        if not isinstance(soil_health_df, pd.DataFrame) or soil_health_df.empty:
                            return -9999, -9999

                        mws_data = soil_health_df[soil_health_df["UID"] == mws_id]
                        if mws_data.empty:
                            return -9999, -9999

                        soil_row = mws_data.iloc[0]
                        percent = get_percentile_for_value(soil_row, threshold, nutrient, unit)
                        if percent == -9999:
                            return -9999, -9999

                        area = round((percent / 100) * soil_row["area_under_cropping_in_ha"], 4)
                        return area, round(percent, 4)

                    except Exception as e:
                        print(f"Error while calculating low {nutrient} area: {e}")
                        return -9999, -9999

                                ############ Low Nitrogen / Potassium Area ########################
                low_nitrogen_area, low_nitrogen_percent = get_low_nutrient_area(
                    sheets["soil_health"], specific_mws_id, "N", 280
                )
                low_potassium_area, low_potassium_percent = get_low_nutrient_area(
                    sheets["soil_health"], specific_mws_id, "K", 120
                )
                low_phosphorus_area, low_phosphorus_percent = get_low_nutrient_area(
                    sheets["soil_health"], specific_mws_id, "P", 10
                )
                low_organic_carbon_area, low_organic_carbon_percent = get_low_nutrient_area(
                    sheets["soil_health"], specific_mws_id, "OC", 0.5, "percent"
                )

                results.append(
                    {
                        "mws_id": specific_mws_id,
                        "upstream_mws_count": upstream_mws_count,
                        "mean_annual_delta_g_mm": mean_annual_delta_g_mm,
                        "terrainCluster_ID": terrainCluster_ID,
                        "avg_precipitation": avg_percipitation,
                        "kharif_annual_rainfall_ratio": kharif_annual_rainfall_ratio,
                        "trend_annual_rainfall": rainfall_trend,
                        "cropping_intensity_trend": cropping_intensity_trend,
                        "cropping_intensity_trend_value": cropping_intensity_trend_value,
                        "monsoon_onset_day_range": monsoon_onset_day_range,
                        "cropping_intensity_avg": cropping_intensity_avg,
                        "avg_single_cropped": avg_single_cropped,
                        "avg_double_cropped": avg_double_cropped,
                        "avg_triple_cropped": avg_triply_cropped,
                        "avg_water_surface_to_cropped_area_kharif": avg_water_surface_to_cropped_area_kharif,
                        "avg_water_surface_to_cropped_area_rabi": avg_water_surface_to_cropped_area_rabi,
                        "avg_water_surface_to_cropped_area_zaid": avg_water_surface_to_cropped_area_zaid,
                        "avg_kharif_surface_water_mws": avg_kharif_surface_water_mws,
                        "avg_rabi_surface_water_mws": avg_rabi_surface_water_mws,
                        "avg_zaid_surface_water_mws": avg_zaid_surface_water_mws,
                        **(
                            {"seasonal_water_yearly": seasonal_water_yearly}
                            if file_type == "json"
                            else {}
                        ),
                        "trend_swb": trend_swb,
                        "trend_water_surface_area_value": trend_water_surface_area_value,
                        "trend_g": trend_g,
                        "drought_category": drought_category,
                        "max_drought_weeks": max_drought_weeks,
                        "avg_number_dry_spell": avg_dry_spell_in_weeks,
                        "avg_runoff": round(avg_runoff, 4),
                        "total_nrega_assets": nrega_assets_sum,
                        "nrega_irrigation_count": nrega_count["irrigation"],
                        "nrega_swc_count": nrega_count["swc"],
                        "nrega_plantations_count": nrega_count["plantations"],
                        "mws_intersect_villages": mws_intersect_villages,
                        "degradation_land_area": round(degradation_land_area, 4),
                        "forest_to_farm": round(forest_to_farm, 4),
                        "increase_in_tree_cover": round(afforestation_land_area, 4),
                        "decrease_in_tree_cover": round(deforestation_land_area, 4),
                        "cropping_intensity_change_area": round(
                            change_in_cropping_intensity_area, 4
                        ),
                        "urbanization_area": round(urbanization_land_area, 4),
                        "lulc_slope_category": lulc_slope_category,
                        "lulc_plain_category": lulc_plain_category,
                        "area_wide_scale_restoration": round(wide_scale_restoration, 4),
                        "area_protection": round(area_protection, 4),
                        "aquifer_class": aquifer_class,
                        "soge_class": soge_class,
                        "lcw_conflict": lcw_conflict,
                        "mining": mining,
                        "green_credit": green_credit,
                        "factory_csr": factory_csr,
                        "mws_intersect_swb": mws_intersect_swb,
                        "relief": relief,
                        "mean_elevation": mean_elevation,
                        "relative_mean_elevation": relative_mean_elevation,
                        "canal_available": canal_available,
                        "river_available": river_available,
                        "lulc_shrub_percent": lulc_shrub_percent,
                        "lulc_forest_percent": lulc_forest_percent,
                        "lulc_crop_percent": lulc_crop_percent,
                        "drainage_density": drainage_density,
                        "reduction_canopy_density_height": reduction_canopy_density_height,
                        "increase_canopy_density_height": increase_canopy_density_height,
                        "nitrogen_levels": nitrogen_levels,
                        "phosphoros_levels": phosphoros_levels,
                        "potassium_levels": potassium_levels,
                        "organic_carbon": organic_carbon,
                        "soil_drainage": soil_drainage,
                        "soil_texture": soil_texture,
                        "soil_ph": soil_ph,
                        "organic_carbon_tree_cover": organic_carbon_tree_cover,
                        "reduction_in_shrubland_cover": reduction_in_shrubland_cover,
                        "distance_to_bank": dist_to_bank,
                        "shrub_trend": shrub_trend,
                        "trees_in_forest_fringe_loss": trees_in_forest_fringe_loss,
                        "mean_kharif_rabi_ratio": mean_kharif_rabi_ratio,
                        "trees_in_grassland_loss": trees_in_grassland_loss,
                        "cropping_area": cropped_area_in_ha,
                        "cropping_to_shrub_area": cropping_to_shrub_area,
                        "degradation_in_forests": degradation_in_forests,
                        "trees_in_forest_loss": trees_in_forest_loss,
                        "tree_cover_area": tree_cover_area,
                        "shg_penetration": shg_penetration,
                        "fire_count_per_year": fire_count_per_year,
                        "max_livestock_score": max_livestock_score,
                        "max_dry_spell_weeks": max_dry_spell_weeks,
                        "dist_to_coops": dist_to_coops,
                        "tree_cover_gain_75_percent": round(
                            tree_cover_gain_75_percent, 4
                        ),
                        "low_nitrogen_area":low_nitrogen_area,
                        "low_nitrogen_percent": low_nitrogen_percent,
                        "low_potassium_area":low_potassium_area,
                        "low_potassium_percent":low_potassium_percent,
                                                "low_phosphorus_area": low_phosphorus_area,
                        "low_phosphorus_percent": low_phosphorus_percent,
                        "low_organic_carbon_area": low_organic_carbon_area,
                        "low_organic_carbon_percent": low_organic_carbon_percent,

                    }
                )
            print("DEBUG file_type:", file_type)
            print("DEBUG results count:", len(results))
            print(
                "DEBUG first result seasonal:",
                results[0].get("seasonal_water_yearly", "KEY MISSING")
                if results else "NO RESULTS"
            )
            results_df = pd.DataFrame(results)
            results_df = results_df.fillna(-9999)
            if file_type == "xlsx":
                results_df.to_excel(file_xl_path + "_KYL_filter_data.xlsx", index=False)
            elif file_type == "json":
                results_list = results_df.to_dict(orient="records")
                print(
                        "DEBUG serialized seasonal:",
                        results_list[0].get("seasonal_water_yearly", "KEY MISSING")
                        if results_list else "NO DATA"
                    )
                with open(file_xl_path + "_KYL_filter_data.json", "w") as json_file:
                    json.dump(results_list, json_file, indent=4)
                    print("DEBUG JSON output path:", file_xl_path + "_KYL_filter_data.json")
            elif file_type == "geojson":
                layer_name = "deltaG_well_depth_" + district + "_" + block
                mws_annual_geojson = get_url("mws_layers", layer_name)
                response = requests.get(mws_annual_geojson)
                response.raise_for_status()

                # Check if response has content
                if response.content:
                    geojson_data = response.json()
                    deltaG_geojson = file_xl_path + "_deltaG_annual.geojson"

                    with open(deltaG_geojson, "w") as f:
                        json.dump(geojson_data, f)
                create_geojson_for_all_mws(
                    deltaG_geojson,
                    results_df,
                    file_xl_path + "_KYL_filter_data.geojson",
                )
            file_path = get_mws_KYL_filter_data(state, district, block, file_type)

        except Exception as e:
            return Response(
                {
                    "status": "error",
                    "message": f"Error during file generation: {str(e)}",
                },
                status=status.HTTP_500_INTERNAL_SERVER_ERROR,
            )
    if file_path:
        content_type_map = {
            "xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            "json": "application/json",
            "geojson": "application/geo+json",
        }
        content_type = content_type_map.get(file_type, "application/octet-stream")

        with open(file_path, "rb") as file:
            response = HttpResponse(
                file.read(),
                content_type=content_type,
            )
            response["Content-Disposition"] = (
                f"attachment; filename={district}_{block}_KYL_filter_data.{file_type}"
            )
            return response

    else:
        return Response(
            {"status": "error", "message": "Failed to generate or download file"},
            status=status.HTTP_404_NOT_FOUND,
        )


def get_mws_KYL_filter_data(state, district, block, file_type):
    state_folder = state.replace(" ", "_").upper()
    district_folder = district.replace(" ", "_").upper()
    file_xl_path = os.path.join(
        str(resolve_stats_excel_base_dir(EXCEL_PATH)),
        state_folder,
        district_folder,
        f"{district}_{block}",
    )

    file_path = None
    if file_type == "xlsx":
        file_path = os.path.join(file_xl_path + "_KYL_filter_data.xlsx")
    elif file_type == "json":
        file_path = os.path.join(file_xl_path + "_KYL_filter_data.json")
    elif file_type == "geojson":
        file_path = os.path.join(file_xl_path + "_KYL_filter_data.geojson")

    if os.path.exists(file_path):
        return file_path
    else:
        return None
