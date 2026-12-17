import re
import os
import requests
import geopandas as gpd
import pandas as pd
import numpy as np
import pymannkendall as mk

import json

from datetime import datetime
from functools import lru_cache
from shapely.geometry import Polygon, MultiPolygon, Point, LineString
from shapely.ops import unary_union
from scipy.spatial.distance import jensenshannon

from .models import Overpass_Block_Details

from nrm_app.settings import GEOSERVER_URL
from nrm_app.settings import OVERPASS_URL
from nrm_app.settings import EXCEL_PATH
from utilities.logger import setup_logger
import environ

env = environ.Env()
# reading .env file
environ.Env.read_env()

logger = setup_logger(__name__)

CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
JSON_FILE_PATH = os.path.join(
    os.path.dirname(CURRENT_DIR), "dpr/utils", "block_patterns.json"
)

# TODO: fix the path issue <> shiv and ksheetiz
DATA_DIR_TEMP = env("EXCEL_DIR")


# A single tehsil report fires off a dozen+ get_* calls that each re-read the
# same workbook (often the same sheet, e.g. "croppingIntensity_annual" is
# parsed 9 times per report). Caching per (file_path, mtime) means the file is
# only opened/parsed once, and stale data is picked up automatically if the
# workbook on disk is regenerated.
@lru_cache(maxsize=64)
def _get_excel_file(file_path, mtime):
    return pd.ExcelFile(file_path)


@lru_cache(maxsize=1024)
def _read_sheet_cached(file_path, mtime, sheet_name):
    return _get_excel_file(file_path, mtime).parse(sheet_name)


def read_sheet(file_path, sheet_name):
    """Cached drop-in replacement for pd.read_excel(file_path, sheet_name=...)."""
    mtime = os.path.getmtime(file_path)
    return _read_sheet_cached(file_path, mtime, sheet_name)


# ? MARK: HELPER FUNCTIONS
def get_geojson(workspace, layer_name):
    """Construct the GeoServer WFS request URL for fetching GeoJSON data."""
    geojson_url = f"{GEOSERVER_URL}/{workspace}/ows?service=WFS&version=1.0.0&request=GetFeature&typeName={workspace}:{layer_name}&outputFormat=application/json"
    return geojson_url


def create_gdf(feature_list):
    df = pd.DataFrame(feature_list)
    if not df.empty:
        df = gpd.GeoDataFrame(df, geometry="geometry", crs="EPSG:4326")
    return df


def filter_within_boundary(
    gdf, boundary, combined_geometry
):  # filter points and polygons within outer boundary
    polygons_gdf = gdf[gdf.geometry.type.isin(["Polygon", "MultiPolygon"])]
    filtered_polygons_gdf = gpd.overlay(polygons_gdf, boundary, how="intersection")
    lines_gdf = gdf[gdf.geometry.type.isin(["LineString", "MultiLineString"])]
    filtered_lines_gdf = gpd.overlay(lines_gdf, boundary, how="intersection")
    points_gdf = gdf[gdf.geometry.type == "Point"]
    points_within_boundary = points_gdf[points_gdf.geometry.within(combined_geometry)]
    return filtered_polygons_gdf, filtered_lines_gdf, points_within_boundary


def calculate_river_length(filtered_gdf, target_crs="EPSG:3857"):
    if not filtered_gdf.empty:
        if filtered_gdf.crs.to_string() != target_crs:
            filtered_gdf = filtered_gdf.to_crs(target_crs)  # check polygon vs line
        filtered_gdf["length"] = filtered_gdf.geometry.length
        length_summary = filtered_gdf.groupby("name")["length"].sum().reset_index()

        length_list = []
        for _, row in length_summary.iterrows():
            length_info = {
                "name": row["name"],  # Retrieve the 'name'
                "length": row["length"],  # Summed length
            }
            length_list.append(length_info)

        return length_list
    return []


def calculate_area(filtered_gdf, target_crs="EPSG:3857"):  # calculate polygon area
    if not filtered_gdf.empty:
        if filtered_gdf.crs.to_string() != target_crs:
            filtered_gdf = filtered_gdf.to_crs(target_crs)

        filtered_gdf["area_sq_m"] = filtered_gdf.geometry.area

        area_summary = filtered_gdf  # .groupby('name')['area_sq_m'].sum().reset_index()

        area_list = []
        for _, row in filtered_gdf.iterrows():
            area_info = {
                "name": row["name"],  # Retrieve the 'name'
                "area_sq_m": row["area_sq_m"],  # Summed area in square meters
            }
            area_list.append(area_info)

        return area_list
    return []


def check_point_position(region_gdf, city_point):  # relative position of point
    if not region_gdf.empty:
        centroid = region_gdf.geometry.centroid.iloc[0]
        centroid_latitude = centroid.y
        centroid_longitude = centroid.x

        city_latitude = city_point.y
        city_longitude = city_point.x

        if city_latitude > centroid_latitude and city_longitude < centroid_longitude:
            return "north west"
        elif city_latitude > centroid_latitude and city_longitude > centroid_longitude:
            return "north east"
        elif city_latitude < centroid_latitude and city_longitude > centroid_longitude:
            return "south east"
        elif city_latitude < centroid_latitude and city_longitude < centroid_longitude:
            return "south west"
        else:
            return "centre"
    return "Invalid region geometry"


def load_block_patterns():  # read the json file wherever needed
    try:
        with open(JSON_FILE_PATH, "r") as file:
            block_patterns = json.load(file)
        return block_patterns
    except FileNotFoundError:
        logger.error(f"JSON file not found at {JSON_FILE_PATH}")
        return {}
    except json.JSONDecodeError as e:
        logger.error(f"Error decoding JSON: {e}")
        return {}


def get_production_system_patterns(block_patterns):
    """Production_system -> category -> observed_stresses -> subcategory -> [patterns]"""
    patterns = []
    for category in block_patterns.get("Production_system", {}).values():
        for subcategory in category.get("observed_stresses", {}).values():
            patterns.extend(subcategory)
    return patterns

def load_kyl_filter_data(state, district, block):
    """Load the block's KYL filter data JSON as {mws_id: row}. Returns {} if missing."""
    state_folder = state.replace(" ", "_").upper()
    district_folder = district.replace(" ", "_").upper()
    file_path = os.path.join(
        EXCEL_PATH,
        "data/stats_excel_files",
        state_folder,
        district_folder,
        f"{district.lower()}_{block.lower()}_KYL_filter_data.json",
    )
    try:
        with open(file_path, "r") as file:
            rows = json.load(file)
        return {row["mws_id"]: row for row in rows}
    except FileNotFoundError:
        logger.error(f"KYL filter data not found at {file_path}")
        return {}
    except (json.JSONDecodeError, KeyError) as e:
        logger.error(f"Error reading KYL filter data {file_path}: {e}")
        return {}


def load_kyl_village_data(state, district, block):
    """Load the block's KYL village data JSON as {village_id: row}."""
    state_folder = state.replace(" ", "_").upper()
    district_folder = district.replace(" ", "_").upper()

    file_path = os.path.join(
        EXCEL_PATH,
        "data/stats_excel_files",
        state_folder,
        district_folder,
        f"{district.lower()}_{block.lower()}_KYL_village_data.json",
    )

    try:
        with open(file_path, "r") as file:
            rows = json.load(file)

        return {str(row["village_id"]): row for row in rows}

    except FileNotFoundError:
        logger.error(f"KYL village data not found at {file_path}")
        return {}

    except (json.JSONDecodeError, KeyError) as e:
        logger.error(f"Error reading KYL village data {file_path}: {e}")
        return {}
    
SIGNAL_VALUE_MAP = {
    "soge_class": {"safe": 0, "semi-critical": 1, "critical": 2, "over exploited": 3, "not assessed": 4},
    "aquifer_class": {"hard rock": 0, "alluvial": 1},
}
MISSING_VALUE = -9999


def _signal_expected_value(key, value):
    """Convert the JSON value ("safe", "Hard Rock", "False") to what the KYL data stores."""
    if isinstance(value, str):
        mapped = SIGNAL_VALUE_MAP.get(key, {}).get(value.lower())
        if mapped is not None:
            return mapped
        if value.lower() in ("true", "false"):
            return value.lower() == "true"
    return value


def evaluate_signal(signal, row):
    """True/False for one signal on one MWS row of the KYL filter data."""
    signal_type = signal.get("type")

    if signal_type == "logic":
        results = [evaluate_signal(s, row) for s in signal.get("Values", [])]
        return all(results) if signal.get("logic") == "AND" else any(results)

    key = signal.get("Key")
    actual = row.get(key, MISSING_VALUE)
    if actual is None or actual == MISSING_VALUE:
        return False  # missing data never passes a signal

    expected = _signal_expected_value(key, signal.get("value"))
    if signal_type == "equal":
        return actual == expected
    if signal_type == "not_equal":
        return actual != expected
    if signal_type == "range":
        return expected["lower"] <= actual <= expected["upper"]

    logger.warning(f"Unknown signal type '{signal_type}' for key '{key}'")
    return False


def evaluate_node(node, signal_results):
    """Evaluate a Trigger/Intensity node (ref, AND, OR, COUNT_TRUE) from signal results."""
    if "ref" in node:
        return signal_results.get(node["ref"], False)

    children = node.get("Values") or node.get("Trigger_Values") or node.get("Intensity_Values") or []
    results = [evaluate_node(child, signal_results) for child in children]
    logic = node.get("logic")

    if logic == "AND":
        return all(results)
    if logic == "OR":
        return any(results)
    if logic == "COUNT":
        return sum(1 for r in results if r) >= node.get("min_true", 1)
    if logic == "COUNT_TRUE":
        return sum(1 for r in results if r) + node.get("base", 0)

    if logic == "MULTIPLY":
        result = 1
        for value in results:
            result *= value
        return result
    logger.warning(f"Unknown logic '{logic}' in pattern node")
    return False


def evaluate_pattern(pattern, row):
    """(trigger, intensity) for one pattern on one MWS row."""
    signal_results = {s["id"]: evaluate_signal(s, row) for s in pattern.get("Signals", [])}
    trigger = bool(evaluate_node(pattern["Trigger"], signal_results))
    intensity = int(evaluate_node(pattern["Intensity"], signal_results))
    return trigger, intensity


def _format_signal_num(signal_id):
    """Convert 'sig_01' -> '1' so reports show regular numerals instead of sig_XX."""
    if not signal_id:
        return ""
    match = re.fullmatch(r"sig_0*(\d+)", str(signal_id).strip())
    return match.group(1) if match else str(signal_id)


def _format_pattern_description(comment):
    """Extract pattern description before 'Further validation' and remove (sig_XX) references."""
    desc = (comment or "").split("Further validation")[0].strip()
    desc = re.sub(r"\s*\(\s*sig_\d+\s*\)", "", desc, flags=re.IGNORECASE)
    return re.sub(r"\s+([,.;:])", r"\1", desc).strip()


def _get_active_signals(pattern, row):
    """Return formatted list of active signal descriptions for one MWS row."""
    active = []
    for signal in pattern.get("Signals", []):
        if evaluate_signal(signal, row):
            desc = signal.get("description") or signal.get("template")
            if desc:
                active.append(f"{_format_signal_num(signal.get('id'))}. {desc}")
    return active

# ? MARK: MAIN SECTION
def get_tehsil_data(state, district, block):
    try:
        file_path = (
            DATA_DIR_TEMP
            + state.upper()
            + "/"
            + district.upper()
            + "/"
            + district.lower()
            + "_"
            + block.lower()
            + ".xlsx"
        )
        # * Area of the Tehsil
        df = read_sheet(file_path, "terrain")
        df["area_in_ha"] = pd.to_numeric(df["area_in_ha"], errors="coerce")

        total_area = int(df["area_in_ha"].sum())

        region_gdf = gpd.read_file(
            get_geojson(
                "mws_layers", "deltaG_well_depth" + "_" + district + "_" + block
            )
        )

        if region_gdf.crs != "EPSG:4326":
            region_gdf = region_gdf.to_crs("EPSG:4326")

        minx, miny, maxx, maxy = region_gdf.total_bounds
        overpass_query = f"""
        [out:json];
        (
            way["landuse"="forest"]({miny},{minx},{maxy},{maxx});
            way["boundary"="forest"]({miny},{minx},{maxy},{maxx});
            way["boundary"="forest_compartment"]({miny},{minx},{maxy},{maxx});
            way["natural"="wood"]({miny},{minx},{maxy},{maxx});

            way["natural"="water"]({miny},{minx},{maxy},{maxx});
            way["water"="lake"]({miny},{minx},{maxy},{maxx});
            way["water"="reservoir"]({miny},{minx},{maxy},{maxx});

            relation["natural"="water"]({miny},{minx},{maxy},{maxx});

            node["natural"="hill"]({miny},{minx},{maxy},{maxx});
            way["natural"="ridge"]({miny},{minx},{maxy},{maxx});

            node["place"="city"]({miny},{minx},{maxy},{maxx});
            node["place"="town"]({miny},{minx},{maxy},{maxx});

            way["highway"="motorway"]({miny},{minx},{maxy},{maxx});
            way["highway"="trunk"]({miny},{minx},{maxy},{maxx});
            way["highway"="primary"]({miny},{minx},{maxy},{maxx});
            way["highway"="secondary"]({miny},{minx},{maxy},{maxx});
            way["highway"="tertiary"]({miny},{minx},{maxy},{maxx});
            way["highway"="unclassified"]({miny},{minx},{maxy},{maxx});
            way["highway"="residential"]({miny},{minx},{maxy},{maxx});
            way["highway"="motorway_link"]({miny},{minx},{maxy},{maxx});
            way["highway"="trunk_link"]({miny},{minx},{maxy},{maxx});
            way["highway"="primary_link"]({miny},{minx},{maxy},{maxx});
            way["highway"="secondary_link"]({miny},{minx},{maxy},{maxx});
            way["highway"="tertiary_link"]({miny},{minx},{maxy},{maxx});
            way["highway"="living_street"]({miny},{minx},{maxy},{maxx});
            way["highway"="track"]({miny},{minx},{maxy},{maxx});
            way["highway"="road"]({miny},{minx},{maxy},{maxx});
            way["highway"="proposed"]({miny},{minx},{maxy},{maxx});
            way["highway"="construction"]({miny},{minx},{maxy},{maxx});
            way["highway"="milestone"]({miny},{minx},{maxy},{maxx});
        );
        out body;
        >;
        out skel qt;
        """

        response = {}
        block_detail = Overpass_Block_Details.objects.filter(
            location=f"{district}_{block}"
        ).first()

        if block_detail:
            logger.info(f"Using cached response for location: {district}_{block}")
            response = block_detail.overpass_response
        else:
            logger.info(
                f"No cached data found. Fetching from Overpass API for location: {district}_{block}"
            )

            try:
                headers = {
                    "Accept": "application/json",
                    "User-Agent": "CoreStack-GIS/1.0",
                }
                response = requests.post(
                    OVERPASS_URL,
                    data={"data": overpass_query},
                    headers=headers,
                    timeout=60,
                )
                response.raise_for_status()
                response = response.json()

                block_detail = Overpass_Block_Details.objects.create(
                    location=f"{district}_{block}", overpass_response=response
                )
                logger.info(f"Response saved to DB for location: {district}_{block}")

            except Exception as e:
                logger.info("Not able to fetch the Overpass API Info: %s", e)

        # dictionary for storage
        names = {
            "Forests": [],
            "Cities": [],
            "Hills": [],
            "Ridges": [],
            "Lakes": [],
            "Reservoirs": [],
            "Highways": [],
            "Rivers": [],
        }
        node_dict = {}
        if response and "elements" in response and response["elements"]:
            for element in response["elements"]:
                if element["type"] == "node":
                    node_dict[element["id"]] = (element["lon"], element["lat"])

        final_data = {
            "forests": [],
            "forests_mws": [],
            "reservoirs_mws": [],
            "reservoirs": [],
            "cities": [],
            "cities_mws": [],
            "lakes": [],
            "lakes_mws": [],
            "hills": [],
            "hills_mws": [],
            "ridges": [],
            "ridges_mws": [],
            "highway": [],
            "highway_mws": [],
            "river": [],
            "river_mws": [],
        }

        # List to hold the features
        points = []
        lines = []
        polygons = []
        forests = []
        cities = []
        hills = []
        ridges = []
        lakes = []
        reservoirs = []
        highway = []
        rivers = []
        if response and "elements" in response and response["elements"]:
            for element in response["elements"]:
                element_name = element.get("tags", {}).get("name")
                if element_name:
                    if element["type"] == "node":  # Point features
                        point = Point(node_dict[element["id"]])
                        points.append(
                            {
                                "geometry": point,
                                "tags": element.get("tags", {}),
                                "name": element_name,
                            }
                        )

                        # city or town
                        if element.get("tags", {}).get("place") in ["city", "town"]:
                            cities.append(
                                {
                                    "geometry": point,
                                    "tags": element.get("tags", {}),
                                    "name": element_name,
                                }
                            )
                            names["Cities"].append(f"City/Town: {element_name}")
                        # hills
                        if element.get("tags", {}).get("natural") in ["hill"]:
                            hills.append(
                                {
                                    "geometry": point,
                                    "tags": element.get("tags", {}),
                                    "name": element_name,
                                }
                            )
                            names["Hills"].append(f"Hills: {element_name}")

                    elif element["type"] == "way":  # Line or Polygon features
                        try:
                            coordinates = [
                                node_dict[node_id] for node_id in element["nodes"]
                            ]
                            if coordinates[0] == coordinates[-1]:
                                polygon = Polygon(coordinates)
                                polygons.append(
                                    {
                                        "geometry": polygon,
                                        "tags": element.get("tags", {}),
                                        "name": element_name,
                                    }
                                )

                                # Forests
                                if (
                                    element.get("tags", {}).get("landuse") == "forest"
                                    or element.get("tags", {}).get("natural") == "wood"
                                    or element.get("tags", {}).get("boundary")
                                    in ["forest", "forest_compartment"]
                                ):
                                    forests.append(
                                        {
                                            "geometry": polygon,
                                            "area": polygon.area,
                                            "tags": element.get("tags", {}),
                                            "name": element_name,
                                        }
                                    )
                                    names["Forests"].append(f"Forest: {element_name}")
                                # Lakes
                                if (
                                    (
                                        element.get("tags", {}).get("natural")
                                        == "water"
                                        or element.get("tags", {}).get("water")
                                        == "lake"
                                    )
                                    and not (
                                        element.get("tags", {}).get("landuse")
                                        == "reservoir"
                                    )
                                    and not element.get("tags", {}).get("water")
                                    == "river"
                                ):
                                    lakes.append(
                                        {
                                            "geometry": polygon,
                                            "area": polygon.area,
                                            "tags": element.get("tags", {}),
                                            "name": element_name,
                                        }
                                    )
                                    names["Lakes"].append(f"Lake: {element_name}")
                                # Reservoirs
                                if (
                                    element.get("tags", {}).get("landuse")
                                    == "reservoir"
                                ):
                                    reservoirs.append(
                                        {
                                            "geometry": polygon,
                                            "area": polygon.area,
                                            "tags": element.get("tags", {}),
                                            "name": element_name,
                                        }
                                    )
                                    names["Reservoirs"].append(
                                        f"Reservoir: {element_name}"
                                    )
                                # Rivers (if defined as a polygon)
                                if (
                                    element.get("tags", {}).get("natural") == "water"
                                    and element.get("tags", {}).get("water") == "river"
                                ) or element.get("tags", {}).get(
                                    "waterway"
                                ) == "riverbank":
                                    rivers.append(
                                        {
                                            "geometry": polygon,
                                            "area": polygon.area,
                                            "tags": element.get("tags", {}),
                                            "name": element_name,
                                        }
                                    )
                                    names["Rivers"].append(f"River: {element_name}")
                            else:  # Line
                                line = LineString(coordinates)
                                lines.append(
                                    {
                                        "geometry": line,
                                        "tags": element.get("tags", {}),
                                        "name": element_name,
                                    }
                                )

                                # ridges
                                if element.get("tags", {}).get("natural") == "ridge":
                                    ridges.append(
                                        {
                                            "geometry": line,
                                            "tags": element.get("tags", {}),
                                            "name": element_name,
                                        }
                                    )
                                    names["Ridges"].append(f"Ridge: {element_name}")
                                # highways
                                if "highway" in element.get("tags", {}):
                                    road_type = element["tags"]["highway"]
                                    if road_type in [
                                        "motorway",
                                        "trunk",
                                        "primary",
                                        "secondary",
                                        "tertiary",
                                        "unclassified",
                                        "residential",
                                        "motorway_link",
                                        "trunk_link",
                                        "primary_link",
                                        "secondary_link",
                                        "tertiary_link",
                                        "living_street",
                                        "track",
                                        "road",
                                        "proposed",
                                        "construction",
                                        "milestone",
                                    ]:
                                        highway.append(
                                            {
                                                "geometry": line,
                                                "tags": element.get("tags", {}),
                                                "name": element_name,
                                            }
                                        )
                                        names["Highways"].append(
                                            (f"Highway: {element_name}")
                                        )
                                if (
                                    (
                                        element.get("tags", {}).get("natural")
                                        == "water"
                                        and element.get("tags", {}).get("water")
                                        == "river"
                                    )
                                    or element.get("tags", {}).get("waterway")
                                    == "river"
                                    or element.get("tags", {}).get("waterway")
                                    == "riverbank"
                                ):
                                    rivers.append(
                                        {
                                            "geometry": line,
                                            "tags": element.get("tags", {}),
                                            "name": element_name,
                                        }
                                    )
                                    names["Rivers"].append(f"River: {element_name}")

                        except KeyError:
                            pass

        # DataFrames for plotting
        forests_df = create_gdf(forests)
        cities_df = create_gdf(cities)
        hill_df = create_gdf(hills)
        ridges_df = create_gdf(ridges)
        lakes_df = create_gdf(lakes)
        reservoirs_df = create_gdf(reservoirs)
        river_df = create_gdf(rivers)

        buffered_geometries = region_gdf.geometry.buffer(0.005)  # Adjust buffer size

        # Create single outer boundary
        combined_geometry = unary_union(buffered_geometries)

        if isinstance(combined_geometry, MultiPolygon):
            outer_boundary = [
                Polygon(geom.exterior) for geom in combined_geometry.geoms
            ]
        elif isinstance(combined_geometry, Polygon):
            outer_boundary = [combined_geometry]
        else:
            outer_boundary = []

        outer_boundary_gdf = gpd.GeoDataFrame(
            geometry=outer_boundary, crs=region_gdf.crs
        )

        if not forests_df.empty:
            filtered_forests_gdf, forest_lines, forests_points = filter_within_boundary(
                forests_df, outer_boundary_gdf, combined_geometry
            )
            final_data["forests"] = calculate_area(filtered_forests_gdf)

        if not lakes_df.empty:
            filtered_lakes_gdf, lake_lines, lakes_points = filter_within_boundary(
                lakes_df, outer_boundary_gdf, combined_geometry
            )
            final_data["lakes"] = calculate_area(filtered_lakes_gdf)

        if not reservoirs_df.empty:
            filtered_reservoirs_gdf, reservoir_lines, reservoirs_points = (
                filter_within_boundary(
                    reservoirs_df, outer_boundary_gdf, combined_geometry
                )
            )
            final_data["reservoirs"] = calculate_area(filtered_reservoirs_gdf)

        if not cities_df.empty:
            filtered_cities_gdf, city_lines, cities_points = filter_within_boundary(
                cities_df, outer_boundary_gdf, combined_geometry
            )
            if not cities_points.empty:
                for index, city in cities_points.iterrows():
                    city_point = city["geometry"]
                    name = city["tags"]["name"]
                    position = check_point_position(outer_boundary_gdf, city_point)
                    final_data["cities"].append({"name": name, "position": position})

        if not hill_df.empty:
            filtered_hills_gdf, hill_lines, hills_points = filter_within_boundary(
                hill_df, outer_boundary_gdf, combined_geometry
            )
            if not hills_points.empty:
                for index, hill in hills_points.iterrows():
                    hill_point = hill["geometry"]
                    name = hill["tags"]["name"]
                    position = check_point_position(outer_boundary_gdf, hill_point)
                    final_data["hills"].append({"name": name, "position": position})

        if not ridges_df.empty:
            filtered_ridges_gdf, ridge_lines, ridges_points = filter_within_boundary(
                ridges_df, outer_boundary_gdf, combined_geometry
            )
            if not ridge_lines.empty:
                for index, ridge in ridge_lines.iterrows():
                    ridge_point = ridge["geometry"]
                    name = ridge["tags"]["name"]
                    final_data["ridges"].append({"name": name})

        if not river_df.empty:
            filtered_river_gdf, river_lines, river_points = filter_within_boundary(
                river_df, outer_boundary_gdf, combined_geometry
            )
            final_data["river"] = calculate_river_length(river_lines)
            final_data["river"] += calculate_river_length(filtered_river_gdf)

        # Minimum area threshold (1 hectare = 10,000 square meters)
        MIN_AREA_THRESHOLD = 10000  # 1 hectare in square meters

        # ? Block Parameters

        parameter_block = f""

        if final_data["cities"]:
            city_names = [city["name"] for city in final_data["cities"]]
            parameter_block += f" has towns and cities of "
            if len(city_names) == 1:
                parameter_block += city_names[0]
            elif len(city_names) == 2:
                parameter_block += " and ".join(city_names)
            else:
                parameter_block += (
                    ", ".join(city_names[:-1]) + ", and " + city_names[-1]
                )

        if final_data["hills"] or final_data["ridges"]:
            temp = [hill["name"] for hill in final_data["hills"]]
            temp += [hill["name"] for hill in final_data["ridges"]]

            temp_features = ", ".join(temp)
            parameter_block += f". Key natural features such as {temp_features} shape the Tehsil landscape and impact water flow"

        if final_data["forests"]:
            large_forests = [
                f for f in final_data["forests"] if f["area_sq_m"] >= MIN_AREA_THRESHOLD
            ]
            if large_forests:
                parameter_block += (
                    f". Part of {large_forests[0]['name']}, covering roughly "
                    f"{round(large_forests[0]['area_sq_m'] / 10000, 1)} hectares, lies within the Tehsil supporting local wildlife and promoting biodiversity"
                )

        if final_data["lakes"] or final_data["reservoirs"]:
            large_lakes = [
                lake
                for lake in final_data["lakes"]
                if lake["area_sq_m"] >= MIN_AREA_THRESHOLD
            ]
            large_reservoirs = [
                res
                for res in final_data["reservoirs"]
                if res["area_sq_m"] >= MIN_AREA_THRESHOLD
            ]

            if large_lakes or large_reservoirs:
                rname = [temp["name"] for temp in large_lakes]
                rname += [temp["name"] for temp in large_reservoirs]
                rarea = [
                    str(round(temp["area_sq_m"] / 10000, 1)) for temp in large_lakes
                ]
                rarea += [
                    str(round(temp["area_sq_m"] / 10000, 1))
                    for temp in large_reservoirs
                ]

                """
                Additionally, large water bodies such as Lake Alpha, Reservoir Beta, and Pond Gamma span about 120, 85, and 40 hectares respectively within the Tehsil.
                Additionally, waterbody XXX (x area), waterbody YYY (y area), and waterbody ZZZ (z area) flow in this block, providing essential resources for irrigation, fishing, and drinking water.
                """
                parameter_block += ". Additionally, "

                if len(rname) == 1:
                    parameter_block += (
                        f"waterbody {rname[0]} ({rarea[0]} hectares area)"
                    )
                else:
                    for i in range(len(rname)):
                        if i == len(rname) - 1:
                            parameter_block += (
                                f"and waterbody {rname[i]} ({rarea[i]} hectares area)"
                            )
                        else:
                            parameter_block += (
                                f"waterbody {rname[i]} ({rarea[i]} hectares area), "
                            )

                parameter_block += " flow in this block, providing essential resources for irrigation, fishing, and drinking water"

        if final_data["river"]:
            rname = [temp["name"] for temp in final_data["river"]]
            rarea = [
                str(round((temp["length"]) / 1000, 1)) for temp in final_data["river"]
            ]

            parameter_block += f". The "
            if len(rname) == 1:
                parameter_block += rname[0]
            elif len(rname) == 2:
                parameter_block += " and ".join(rname)
            else:
                parameter_block += ", ".join(rname[:-1]) + ", and " + rname[-1]
            parameter_block += f" flowing "
            if len(rname) == 1:
                parameter_block += rarea[0]
            elif len(rname) == 2:
                parameter_block += " and ".join(rarea)
            else:
                parameter_block += ", ".join(rarea[:-1]) + ", and " + rarea[-1]
            parameter_block += f"  kilometers within the tehsil, serve"
            if len(rname) == 1:
                parameter_block += "s"
            parameter_block += (
                f" as a crucial water source for agriculture and daily needs"
            )

        if parameter_block == "":
            parameter_block = f"The Tehsil {block.capitalize()} lies in district {district.capitalize()} in {state.capitalize()}."
        else:
            parameter_block = (
                f"The Tehsil {block.capitalize()} having total area {total_area:,} hectares"
                + parameter_block
                + "."
            )

        return parameter_block

    except Exception as e:
        logger.info("The geojson is empty ! %s", e)
        return f"The Tehsil {block.capitalize()} lies in district {district.capitalize()} in {state.capitalize()}."


def get_pattern_intensity(state, district, block, kyl_mws_data=None):
    try:
        file_path = (
            DATA_DIR_TEMP
            + state.upper()
            + "/"
            + district.upper()
            + "/"
            + district.lower()
            + "_"
            + block.lower()
            + ".xlsx"
        )

        block_patterns = load_block_patterns()
        legacy_patterns = {k: v for k, v in block_patterns.items() if k != "Production_system"}
        production_patterns = get_production_system_patterns(block_patterns)

        df_temp = read_sheet(file_path, "croppingIntensity_annual")

        # Initialize dictionaries to track intensity and pattern details
        mws_pattern_intensity = {}
        mws_active_patterns = {}
        active_patterns = set()
        village_active_patterns = set()

        for uid in df_temp["UID"]:
            mws_pattern_intensity[uid] = 0
            mws_active_patterns[uid] = []

        # Iterate through ALL categories (Agriculture, Forest & Livestock, Health, Socio-economic)
        for category_name, patterns in legacy_patterns.items():

            # Iterate through each pattern in this category
            for pattern in patterns:
                pattern_name = pattern.get("Name")
                indicators = pattern.get("values", [])

                # Dictionary to store UIDs that pass each indicator
                uids_per_indicator = {}

                # Iterate through each indicator for this pattern
                for idx, indicator in enumerate(indicators):
                    sheet_name = indicator.get("sheet_name")
                    indicator_type = indicator.get("type")
                    column = indicator.get("column")
                    comparison = indicator.get("comparison")
                    comp_type = indicator.get("comp_type")
                    trend = indicator.get("trend")
                    percentage = indicator.get("percentage")

                    # Initialize set for this indicator
                    uids_per_indicator[idx] = set()

                    # Handle multiple sheets (Type 7)
                    if isinstance(sheet_name, list):
                        dataframes = {}

                        # Load each sheet
                        try:
                            for sheet in sheet_name:
                                df = read_sheet(file_path, sheet)
                                dataframes[sheet] = df

                            # Type 7 logic
                            if indicator_type == 7:
                                # Get the two dataframes
                                df1 = dataframes[sheet_name[0]]
                                df2 = dataframes[sheet_name[1]]

                                # Column names from the indicator
                                sheet1_columns = column[0]
                                sheet2_columns = column[1]

                                mws_uid_col = sheet1_columns[0]
                                village_ids_col = sheet1_columns[1]

                                village_id_col = sheet2_columns[0]
                                metric_col = sheet2_columns[1]

                                # For each MWS UID in the first sheet
                                for index, row in df1.iterrows():
                                    mws_uid = row[mws_uid_col]
                                    village_ids = row[village_ids_col]

                                    # Parse village IDs
                                    if isinstance(village_ids, str):
                                        # Try to parse as list string
                                        try:
                                            import ast

                                            village_ids = ast.literal_eval(village_ids)
                                        except:
                                            # If parsing fails, try JSON
                                            try:
                                                village_ids = json.loads(village_ids)
                                            except:
                                                # Skip if we can't parse
                                                continue

                                    # Ensure village_ids is a list
                                    if not isinstance(village_ids, list):
                                        continue

                                    # Get metric values for each village ID
                                    any_village_passes = False
                                    for village_id in village_ids:
                                        matching_rows = df2[
                                            df2[village_id_col] == village_id
                                        ]
                                        if not matching_rows.empty:
                                            metric_val = matching_rows.iloc[0][
                                                metric_col
                                            ]
                                            if pd.notna(metric_val):
                                                passed = False
                                                if comp_type == 1:
                                                    passed = (
                                                        float(metric_val) == comparison
                                                    )
                                                elif comp_type == 2:
                                                    passed = (
                                                        float(metric_val) != comparison
                                                    )
                                                elif (
                                                    comp_type == 3
                                                ):  # SC_percent > 17 / ST_percent > 33
                                                    passed = (
                                                        float(metric_val) > comparison
                                                    )
                                                elif comp_type == 4:
                                                    passed = (
                                                        float(metric_val) < comparison
                                                    )
                                                elif comp_type == 5:
                                                    passed = (
                                                        float(metric_val) >= comparison
                                                    )
                                                elif comp_type == 6:
                                                    passed = (
                                                        float(metric_val) <= comparison
                                                    )

                                                if passed:
                                                    any_village_passes = True
                                                    break  # no need to check further villages

                                    if any_village_passes:
                                        uids_per_indicator[idx].add(mws_uid)

                        except Exception as e:
                            print(f"    ✗ Error loading sheets: {e}")

                    # Handle single sheet
                    else:
                        try:
                            df = read_sheet(file_path, sheet_name)

                            # Type 2: Class/category comparison
                            if indicator_type == 2:
                                for index, row in df.iterrows():
                                    uid = row["UID"]
                                    value = row[column]

                                    passed = False

                                    if comp_type == 2:  # Not Equal to
                                        if isinstance(comparison, str):
                                            passed = (
                                                str(value).lower() != comparison.lower()
                                            )
                                        else:
                                            passed = value == comparison
                                    elif comp_type == 3:  # Greater than
                                        passed = value > comparison
                                    elif comp_type == 4:  # Less than
                                        passed = value < comparison

                                    if passed:
                                        uids_per_indicator[idx].add(uid)

                            # Type 1: Direct column comparison
                            elif indicator_type == 1:
                                # Find all columns that start with the base column name
                                avg_columns = [
                                    col for col in df.columns if col.startswith(column)
                                ]
                                avg_columns.sort()

                                # For each UID, calculate average
                                for index, row in df.iterrows():
                                    uid = row["UID"]

                                    # Collect values from all matching columns
                                    values = []
                                    for col in avg_columns:
                                        val = row[col]
                                        if pd.notna(val):
                                            values.append(float(val))

                                    # Calculate average if we have values
                                    if len(values) > 0:
                                        average = sum(values) / len(values)

                                        # Apply comparison based on comp_type
                                        passed = False

                                        if comp_type == 1:  # Equals to
                                            passed = average == comparison
                                        elif comp_type == 2:  # Not Equals to
                                            passed = average != comparison
                                        elif comp_type == 3:  # Greater than
                                            passed = average > comparison
                                        elif comp_type == 4:  # Less than
                                            passed = average < comparison
                                        elif comp_type == 5:  # Greater than equal to
                                            passed = average >= comparison
                                        elif comp_type == 6:  # Less than equal to
                                            passed = average <= comparison

                                        if passed:
                                            uids_per_indicator[idx].add(uid)

                            # Type 3: Trend analysis
                            elif indicator_type == 3:
                                # Find all columns that start with the base column name
                                trend_columns = [
                                    col for col in df.columns if col.startswith(column)
                                ]

                                # For each UID, analyze the trend
                                for index, row in df.iterrows():
                                    uid = row["UID"]

                                    # Extract values from all trend columns
                                    values = []
                                    for col in trend_columns:
                                        val = row[col]
                                        if pd.notna(val):
                                            values.append(float(val))

                                    if len(values) >= 3:
                                        try:
                                            mk_result = mk.original_test(values)

                                            if (
                                                trend == 1
                                                and mk_result.trend == "increasing"
                                            ):
                                                uids_per_indicator[idx].add(uid)
                                            elif (
                                                trend == 0
                                                and mk_result.trend == "no trend"
                                            ):
                                                uids_per_indicator[idx].add(uid)
                                            elif (
                                                trend == -1
                                                and mk_result.trend == "decreasing"
                                            ):
                                                uids_per_indicator[idx].add(uid)

                                        except Exception as e:
                                            # If Mann-Kendall fails, skip this UID
                                            pass

                            # Type 4: Percentage calculation
                            elif indicator_type == 4:
                                total_base_col = column[0]
                                part_base_col = column[1]

                                # Find all years from the total column
                                total_columns = [
                                    col
                                    for col in df.columns
                                    if col.startswith(total_base_col)
                                ]
                                years = []
                                for col in total_columns:
                                    year = col.replace(total_base_col, "")
                                    if year:
                                        years.append(year)

                                years.sort()

                                # Convert percentage string to float for comparison
                                percentage_threshold = float(percentage)

                                # For each UID, calculate average percentage across years
                                for index, row in df.iterrows():
                                    uid = row["UID"]
                                    yearly_percentages = []

                                    # Calculate percentage for each year
                                    for year in years:
                                        total_col = total_base_col + year
                                        part_col = part_base_col + year

                                        # Check if both columns exist
                                        if (
                                            total_col in df.columns
                                            and part_col in df.columns
                                        ):
                                            total_val = row[total_col]
                                            part_val = row[part_col]

                                            # Calculate percentage if values are valid
                                            if (
                                                pd.notna(total_val)
                                                and pd.notna(part_val)
                                                and total_val > 0
                                            ):
                                                year_percentage = (
                                                    float(part_val) / float(total_val)
                                                ) * 100
                                                yearly_percentages.append(
                                                    year_percentage
                                                )

                                    # Calculate average percentage
                                    if len(yearly_percentages) > 0:
                                        avg_percentage = sum(yearly_percentages) / len(
                                            yearly_percentages
                                        )

                                        # Apply comparison based on comp_type
                                        passed = False

                                        if comp_type == 1:
                                            passed = (
                                                avg_percentage == percentage_threshold
                                            )
                                        elif comp_type == 2:
                                            passed = (
                                                avg_percentage != percentage_threshold
                                            )
                                        elif comp_type == 3:
                                            passed = (
                                                avg_percentage > percentage_threshold
                                            )
                                        elif comp_type == 4:
                                            passed = (
                                                avg_percentage < percentage_threshold
                                            )
                                        elif comp_type == 5:
                                            passed = (
                                                avg_percentage >= percentage_threshold
                                            )
                                        elif comp_type == 6:
                                            passed = (
                                                avg_percentage <= percentage_threshold
                                            )

                                        if passed:
                                            uids_per_indicator[idx].add(uid)

                            # Type 5: Multiple column comparison
                            elif indicator_type == 5:
                                # Find all unique years across all base columns
                                years = set()
                                for base_col in column:
                                    year_columns = [
                                        col
                                        for col in df.columns
                                        if col.startswith(base_col)
                                    ]
                                    for col in year_columns:
                                        year = col.replace(base_col, "")
                                        if year:
                                            years.add(year)

                                years = sorted(list(years))

                                if not years:
                                    for index, row in df.iterrows():
                                        uid = row["UID"]
                                        values = []
                                        all_valid = True

                                        for col_name in column:
                                            val = row.get(col_name)
                                            if pd.notna(val):
                                                values.append(float(val))
                                            else:
                                                all_valid = False
                                                break

                                        if all_valid and len(values) == len(column):
                                            total_sum = sum(values)
                                            passed = False

                                            if comp_type == 1:
                                                passed = total_sum == comparison
                                            elif comp_type == 2:
                                                passed = total_sum != comparison
                                            elif comp_type == 3:
                                                passed = total_sum > comparison
                                            elif comp_type == 4:
                                                passed = total_sum < comparison
                                            elif comp_type == 5:
                                                passed = total_sum >= comparison
                                            elif comp_type == 6:
                                                passed = total_sum <= comparison

                                            if passed:
                                                uids_per_indicator[idx].add(uid)

                                # For each UID, check how many drought years exist
                                else:
                                    for index, row in df.iterrows():
                                        uid = row["UID"]
                                        drought_year_count = 0

                                        # For each year, sum values from all base columns
                                        for year in years:
                                            year_sum = 0
                                            valid_year = True

                                            for base_col in column:
                                                col_name = base_col + year
                                                if col_name in df.columns:
                                                    val = row[col_name]
                                                    if pd.notna(val):
                                                        year_sum += float(val)
                                                    else:
                                                        valid_year = False
                                                        break
                                                else:
                                                    valid_year = False
                                                    break

                                            # Check if this year qualifies as a drought year (sum > 5)
                                            if valid_year and year_sum >= 5:
                                                drought_year_count += 1

                                        # Now check if drought_year_count meets the comparison criteria
                                        passed = False

                                        if comp_type == 1:  # Equals to
                                            passed = drought_year_count == comparison
                                        elif comp_type == 2:  # Not Equals to
                                            passed = drought_year_count != comparison
                                        elif comp_type == 3:  # Greater than
                                            passed = drought_year_count > comparison
                                        elif comp_type == 4:  # Less than
                                            passed = drought_year_count < comparison
                                        elif comp_type == 5:  # Greater than equal to
                                            passed = drought_year_count >= comparison
                                        elif comp_type == 6:  # Less than equal to
                                            passed = drought_year_count <= comparison

                                        if passed:
                                            uids_per_indicator[idx].add(uid)

                            # Type 6: Presence check
                            elif indicator_type == 6:
                                # Get all UIDs present in this sheet
                                if "UID" in df.columns:
                                    present_uids = df["UID"].unique()

                                    # Add all present UIDs to the passing set
                                    for uid in present_uids:
                                        if pd.notna(uid):
                                            uids_per_indicator[idx].add(uid)

                            # Type 8: Count-based logic
                            elif indicator_type == 8:
                                uid_col = column[0]
                                metric_base_cols = column[1:]

                                # For each row/UID
                                for index, row in df.iterrows():
                                    mws_uid = row[uid_col]
                                    total_count = 0

                                    # find all year columns
                                    for base_col in metric_base_cols:
                                        metric_columns = [
                                            col
                                            for col in df.columns
                                            if col.startswith(base_col)
                                        ]

                                        # Sum values across all year columns for this metric
                                        for col in metric_columns:
                                            val = row[col]
                                            if pd.notna(val):
                                                total_count += float(val)

                                    # Compare total count using comp_type
                                    passed = False

                                    if comp_type == 1:  # Equals to
                                        passed = total_count == comparison
                                    elif comp_type == 2:  # Not Equals to
                                        passed = total_count != comparison
                                    elif comp_type == 3:  # Greater than
                                        passed = total_count > comparison
                                    elif comp_type == 4:  # Less than
                                        passed = total_count < comparison
                                    elif comp_type == 5:  # Greater than equal to
                                        passed = total_count >= comparison
                                    elif comp_type == 6:  # Less than equal to
                                        passed = total_count <= comparison

                                    if passed:
                                        uids_per_indicator[idx].add(mws_uid)

                        except Exception as e:
                            print(f"Error loading sheet '{sheet_name}': {e}")

                # Find UIDs that passed ALL indicators (intersection of all sets)
                if uids_per_indicator:
                    common_uids = uids_per_indicator[0]

                    # Intersect with UIDs from remaining indicators
                    for idx in range(1, len(uids_per_indicator)):
                        common_uids = common_uids.intersection(uids_per_indicator[idx])

                    VILLAGE_LEVEL_PATTERNS = {
                        "caste",
                        "nrega",
                    }  # these are village-level, not MWS-level

                    if common_uids:
                        if pattern_name in VILLAGE_LEVEL_PATTERNS:

                            if pattern_name == "caste":
                                try:
                                    df_social = read_sheet(
                                        file_path, "social_economic_indicator"
                                    )
                                    df_mws = read_sheet(
                                        file_path, "mws_intersect_villages"
                                    )
                                    total_population = 0

                                    for uid in common_uids:
                                        mws_row = df_mws[df_mws["MWS UID"] == uid]
                                        if not mws_row.empty:
                                            village_ids = mws_row.iloc[0]["Village IDs"]
                                            if isinstance(village_ids, str):
                                                try:
                                                    import ast

                                                    village_ids = ast.literal_eval(
                                                        village_ids
                                                    )
                                                except:
                                                    try:
                                                        village_ids = json.loads(
                                                            village_ids
                                                        )
                                                    except:
                                                        continue
                                            if isinstance(village_ids, list):
                                                for village_id in village_ids:
                                                    v_row = df_social[
                                                        df_social["village_id"]
                                                        == village_id
                                                    ]
                                                    if not v_row.empty:
                                                        pop = v_row.iloc[0].get(
                                                            "total_population", 0
                                                        )
                                                        if pd.notna(pop):
                                                            total_population += float(
                                                                pop
                                                            )

                                    if total_population > 0:
                                        village_active_patterns.add(pattern_name)
                                    else:
                                        logger.warning(
                                            "Caste pattern skipped — total_population is 0"
                                        )

                                except Exception as e:
                                    logger.warning(
                                        f"Caste population check failed: {e}"
                                    )

                            elif pattern_name == "nrega":
                                # Only add if actual matched villages exist
                                try:
                                    df_nrega = read_sheet(file_path, "nrega_annual")
                                    df_mws = read_sheet(
                                        file_path, "mws_intersect_villages"
                                    )
                                    matched_villages = set()

                                    for uid in common_uids:
                                        mws_row = df_mws[df_mws["MWS UID"] == uid]
                                        if not mws_row.empty:
                                            village_ids = mws_row.iloc[0]["Village IDs"]
                                            if isinstance(village_ids, str):
                                                try:
                                                    import ast

                                                    village_ids = ast.literal_eval(
                                                        village_ids
                                                    )
                                                except:
                                                    try:
                                                        village_ids = json.loads(
                                                            village_ids
                                                        )
                                                    except:
                                                        continue
                                            if isinstance(village_ids, list):
                                                for village_id in village_ids:
                                                    matched_villages.add(village_id)

                                    if len(matched_villages) > 0:
                                        village_active_patterns.add(pattern_name)
                                    else:
                                        logger.warning(
                                            "NREGA pattern skipped — total_villages is 0"
                                        )

                                except Exception as e:
                                    logger.warning(f"NREGA villages check failed: {e}")
                        else:
                            active_patterns.add(
                                pattern_name
                            )  # ✅ MWS-level patterns go here

                            for uid in common_uids:
                                if uid in mws_pattern_intensity:
                                    mws_pattern_intensity[uid] += 1

                                if uid in mws_active_patterns:
                                    if pattern_name not in mws_active_patterns[uid]:
                                        mws_active_patterns[uid].append(pattern_name)
        # New-format patterns (Production_system): the trigger decides if a pattern is
        # active for an MWS; MWS with a false trigger are not counted
        kyl_rows = (
            kyl_mws_data
            if kyl_mws_data is not None
            else load_kyl_filter_data(state, district, block)
        )
        for pattern in production_patterns:
            pattern_name = pattern.get("Name")
            for uid, row in kyl_rows.items():
                trigger, _ = evaluate_pattern(pattern, row)
                if not trigger or uid not in mws_pattern_intensity:
                    continue
                active_patterns.add(pattern_name)
                mws_pattern_intensity[uid] += 1
                if pattern_name not in mws_active_patterns[uid]:
                    mws_active_patterns[uid].append(pattern_name)
        PATTERN_DISPLAY_MAPPING = {
            # Agriculture patterns
"multi_sector_vulnerability": "Multi-sector Vulnerability",
            "groundwater_stress": "Groundwater Stress",
            "high_drought_risk": "High drought risk",
            "high_irrigation_risk": "High irrigation risk",
            "decreasing_productivity": "Likely stress in cropping yield",
            # Water
            "siltation": "Siltation in waterbodies",
            # Forest & Livestock patterns
            "forest_degradation": "Tree Health Degradation",
            # Health patterns
            "mining_presence": "Mining Presence",
            # Socio-economic patterns
            "nrega": "Poor uptake of MGNREGA works",
            # Fishery patterns
            "fishery_potential": "Fishery",
        }

        active_stre_pattern = []
        for str_pattern in active_patterns:
            display_name = PATTERN_DISPLAY_MAPPING.get(str_pattern)
            if display_name:
                active_stre_pattern.append(display_name)
            else:
                logger.warning(
                    f"Pattern '{str_pattern}' not found in PATTERN_DISPLAY_MAPPING"
                )

        village_stre_pattern = []  # ✅ NEW
        for str_pattern in village_active_patterns:
            display_name = PATTERN_DISPLAY_MAPPING.get(str_pattern)
            if display_name:
                village_stre_pattern.append(display_name)
            else:
                logger.warning(
                    f"Village pattern '{str_pattern}' not found in PATTERN_DISPLAY_MAPPING"
                )

        # Build pattern_display_mapping for both
        pattern_display_mapping = {}
        for pattern_key in (
            active_patterns | village_active_patterns
        ):  # union of both sets
            display = PATTERN_DISPLAY_MAPPING.get(pattern_key)
            if display:
                pattern_display_mapping[pattern_key] = display

        return {
            "intensity": mws_pattern_intensity,
            "mws_active_patterns": mws_active_patterns,
            "active_patterns": sorted(list(active_stre_pattern)),
            "village_active_patterns": sorted(village_stre_pattern),
            "pattern_display_mapping": pattern_display_mapping,
        }

    except Exception as e:
        logger.info(
            "Not able to access excel for %s district, %s block for Cropping Intensity: %s",
            district,
            block,
            e,
        )
        return {"intensity": {}, "active_patterns": []}


# def get_agri_water_stress_data(state, district, block):
#     try:
#         file_path = (
#             DATA_DIR_TEMP
#             + state.upper()
#             + "/"
#             + district.upper()
#             + "/"
#             + district.lower()
#             + "_"
#             + block.lower()
#             + ".xlsx"
#         )

#         df_area = read_sheet(file_path, "croppingIntensity_annual")
#         df_soge = read_sheet(file_path, "soge_vector")
#         df_water = read_sheet(file_path, "hydrological_annual")

#         mws_pattern = {}
#         mws_intensity = {}

#         for uid in df_area["UID"]:
#             mws_pattern[uid] = False
#             mws_intensity[uid] = 0.0

#         indicator_weights = {"indicator1": 0.5, "indicator2": 0.5}

#         # Indicator 1: class_name != "Safe"
#         indicator1_uids = set()
#         for index, row in df_soge.iterrows():
#             uid = row["UID"]
#             class_name = row["class_name"]

#             if str(class_name).lower() != "safe":
#                 indicator1_uids.add(uid)

#         # Indicator 2: G_in_mm_ decreasing trend
#         indicator2_uids = set()

#         g_columns = [col for col in df_water.columns if col.startswith("G_in_mm_")]
#         g_columns.sort()

#         start_year = 2017
#         end_year = start_year + len(g_columns) - 1
#         year_range = f"{start_year}-{end_year}"

#         for index, row in df_water.iterrows():
#             uid = row["UID"]

#             values = []
#             for col in g_columns:
#                 val = row[col]
#                 if pd.notna(val):
#                     values.append(float(val))

#             if len(values) >= 3:
#                 try:
#                     mk_result = mk.original_test(values)

#                     if mk_result.trend == "decreasing":
#                         indicator2_uids.add(uid)
#                 except Exception as e:
#                     pass

#         # Calculate intensity for each MWS
#         for uid in mws_intensity.keys():
#             intensity = 0.0

#             if uid in indicator1_uids:
#                 intensity += indicator_weights["indicator1"]

#             if uid in indicator2_uids:
#                 intensity += indicator_weights["indicator2"]

#             mws_intensity[uid] = round(intensity, 2)

#             if intensity >= 1.0:  # Only True if ALL indicators passed
#                 mws_pattern[uid] = True

#         matched_uids = indicator1_uids.intersection(indicator2_uids)

#         # Calculate total area of matched MWS
#         total_matched_area = 0.0
#         for index, row in df_area.iterrows():
#             uid = row["UID"]
#             if uid in matched_uids:
#                 area = row["sum_area_in_ha"]
#                 if pd.notna(area):
#                     total_matched_area += float(area)

#         # Calculate total area of ALL MWS (more concise)
#         total_all_area = float(df_area["sum_area_in_ha"].sum())

#         result = {
#             "mws_pattern": mws_pattern,
#             "mws_intensity": mws_intensity,
#             "total_area": total_matched_area,
#             "total_all_area": total_all_area,
#             "year_range": year_range,
#         }

#         return result

#     except Exception as e:
#         logger.info(
#             "Not able to access excel for %s district, %s block for Cropping Intensity: %s",
#             district,
#             block,
#             e,
#         )

#         return {
#             "mws_pattern": {},
#             "mws_intensity": {},
#             "total_area": 0.0,
#             "total_all_area": 0.0,
#             "year_range": "",
#         }


def get_agri_water_stress_data(state, district, block, kyl_mws_data=None):
    try:
        pattern = next(
            (
                p
                for p in get_production_system_patterns(load_block_patterns())
                if p.get("Name") == "groundwater_stress"
            ),
            None,
        )
        if pattern is None:
            raise ValueError("groundwater_stress not found in block_patterns.json")

        kyl_rows = (
            kyl_mws_data
            if kyl_mws_data is not None
            else load_kyl_filter_data(state, district, block)
        )
        years = set()
        for kyl_row in kyl_rows.values():
            years.update((kyl_row.get("seasonal_water_yearly") or {}).keys())
        year_range = ""
        if years:
            ordered = sorted(years)
            year_range = f"{ordered[0].split('-')[0]}-{ordered[-1].split('-')[-1]}"
        max_intensity = len(pattern["Intensity"].get("Intensity_Values", [])) or 1

        mws_pattern = {}
        mws_intensity = {}
        mws_signals = {}
        total_matched_area = 0.0
        total_all_area = 0.0

        for uid, kyl_row in kyl_rows.items():
            area = kyl_row.get("cropping_area", MISSING_VALUE)
            area = 0.0 if area is None or area == MISSING_VALUE else float(area)
            total_all_area += area

            trigger, intensity = evaluate_pattern(pattern, kyl_row)
            mws_pattern[uid] = trigger
            mws_intensity[uid] = round(intensity / max_intensity, 2) if trigger else 0.0
            mws_signals[uid] = _get_active_signals(pattern, kyl_row)
            if trigger:
                total_matched_area += area

        groundwater_conditions = [
            f"{_format_signal_num(signal.get('id'))}. {signal.get('description')}"
            for signal in pattern.get("Signals", [])
            if signal.get("description")
        ]
        groundwater_description = _format_pattern_description(
            pattern.get("Comment", "")
        )

        return {
            "mws_pattern": mws_pattern,
            "mws_intensity": mws_intensity,
            "mws_signals": mws_signals,
            "total_area": total_matched_area,
            "total_all_area": total_all_area,
            "year_range": year_range,
            "conditions": groundwater_conditions,
            "description": groundwater_description,
        }

    except Exception as e:
        logger.info(
            "Not able to compute groundwater stress for %s district, %s block: %s",
            district,
            block,
            e,
        )
        return {
            "mws_pattern": {},
            "mws_intensity": {},
            "total_area": 0.0,
            "total_all_area": 0.0,
            "year_range": "",
            "conditions": [],
            "description": "",
        }


# def get_agri_water_drought_data(state, district, block):
#     try:
#         file_path = (
#             DATA_DIR_TEMP
#             + state.upper()
#             + "/"
#             + district.upper()
#             + "/"
#             + district.lower()
#             + "_"
#             + block.lower()
#             + ".xlsx"
#         )

#         df_area = read_sheet(file_path, "croppingIntensity_annual")
#         df_drought = read_sheet(file_path, "croppingDrought_kharif")

#         mws_pattern = {}
#         mws_intensity = {}

#         # Initialize all UIDs with False and 0 intensity
#         for uid in df_area["UID"]:
#             mws_pattern[uid] = False
#             mws_intensity[uid] = 0.0

#         # Define weights for each indicator
#         indicator_weights = {
#             "indicator1": 0.5,  # Kharif drought frequency >= 2
#             "indicator2": 0.5,  # Average dry spell length >= 2
#         }

#         # Indicator 1: Kharif drought frequency >= 2
#         indicator1_uids = set()

#         moderate_cols = [
#             col for col in df_drought.columns if col.startswith("Moderate_in_weeks_")
#         ]
#         severe_cols = [
#             col for col in df_drought.columns if col.startswith("Severe_in_weeks_")
#         ]

#         years = set()
#         for col in moderate_cols:
#             year = col.replace("Moderate_in_weeks_", "")
#             if year:
#                 years.add(year)

#         years_sorted = sorted(list(years))

#         for index, row in df_drought.iterrows():
#             uid = row["UID"]
#             drought_year_count = 0

#             for year in years_sorted:
#                 moderate_col = f"Moderate_in_weeks_{year}"
#                 severe_col = f"Severe_in_weeks_{year}"

#                 if (
#                     moderate_col in df_drought.columns
#                     and severe_col in df_drought.columns
#                 ):
#                     moderate_val = row[moderate_col]
#                     severe_val = row[severe_col]

#                     if pd.notna(moderate_val) and pd.notna(severe_val):
#                         year_sum = float(moderate_val) + float(severe_val)

#                         if year_sum >= 5:
#                             drought_year_count += 1

#             if drought_year_count >= 2:
#                 indicator1_uids.add(uid)

#         # Indicator 2: Average dry spell length >= 2
#         indicator2_uids = set()

#         drysp_cols = [
#             col for col in df_drought.columns if col.startswith("drysp_unit_4_weeks_")
#         ]
#         drysp_cols.sort()

#         for index, row in df_drought.iterrows():
#             uid = row["UID"]

#             values = []
#             for col in drysp_cols:
#                 val = row[col]
#                 if pd.notna(val):
#                     values.append(float(val))

#             if len(values) > 0:
#                 average = sum(values) / len(values)

#                 if average >= 2:
#                     indicator2_uids.add(uid)

#         # Calculate intensity for each MWS
#         for uid in mws_intensity.keys():
#             intensity = 0.0

#             # Add weight if indicator 1 passed
#             if uid in indicator1_uids:
#                 intensity += indicator_weights["indicator1"]

#             # Add weight if indicator 2 passed
#             if uid in indicator2_uids:
#                 intensity += indicator_weights["indicator2"]

#             mws_intensity[uid] = round(intensity, 2)

#             # Mark as True if ALL indicators passed
#             if intensity >= 1.0:
#                 mws_pattern[uid] = True

#         # Find UIDs that passed BOTH indicators (for total_area)
#         matched_uids = indicator1_uids.intersection(indicator2_uids)

#         # Find UIDs that passed AT LEAST ONE indicator (for timeline denominator)
#         any_indicator_uids = indicator1_uids.union(indicator2_uids)

#         # Calculate total area of matched MWS (both indicators)
#         total_matched_area = 0.0
#         for index, row in df_area.iterrows():
#             uid = row["UID"]
#             if uid in matched_uids:
#                 area = row["sum_area_in_ha"]
#                 if pd.notna(area):
#                     total_matched_area += float(area)

#         # Calculate weighted average drought incidence timeline
#         weighted_drought_timeline = {}

#         for year in years_sorted:
#             numerator = 0.0
#             denominator = 0.0

#             for index, row in df_drought.iterrows():
#                 uid = row["UID"]

#                 # Include MWS units where AT LEAST ONE indicator matches
#                 if uid in any_indicator_uids:
#                     # Get cropping area for this MWS from df_area
#                     area_row = df_area[df_area["UID"] == uid]
#                     if not area_row.empty:
#                         cropping_area = area_row.iloc[0]["sum_area_in_ha"]

#                         if pd.notna(cropping_area):
#                             cropping_area = float(cropping_area)

#                             # Calculate drought binary for this year
#                             moderate_col = f"Moderate_in_weeks_{year}"
#                             severe_col = f"Severe_in_weeks_{year}"

#                             if (
#                                 moderate_col in df_drought.columns
#                                 and severe_col in df_drought.columns
#                             ):
#                                 moderate_val = row[moderate_col]
#                                 severe_val = row[severe_col]

#                                 if pd.notna(moderate_val) and pd.notna(severe_val):
#                                     year_sum = float(moderate_val) + float(severe_val)
#                                     drought_binary = 1 if year_sum > 5 else 0

#                                     numerator += drought_binary * cropping_area
#                                     denominator += cropping_area

#             # Calculate weighted average for this year
#             if denominator > 0:
#                 weighted_drought_timeline[year] = round(numerator / denominator, 4)
#             else:
#                 weighted_drought_timeline[year] = 0.0

#         # Calculate total area of ALL MWS
#         total_all_area = float(df_area["sum_area_in_ha"].sum())

#         result = {
#             "mws_pattern": mws_pattern,
#             "mws_intensity": mws_intensity,
#             "total_area": total_matched_area,
#             "total_all_area": total_all_area,
#             "year_range": years_sorted[0] + "-" + years_sorted[-1],
#         }

#         return result, weighted_drought_timeline

#     except Exception as e:
#         logger.info(
#             "Not able to access excel for %s district, %s block for Drought Data: %s",
#             district,
#             block,
#             e,
#         )

#         return {
#             "mws_pattern": {},
#             "mws_intensity": {},
#             "total_area": 0.0,
#             "total_all_area": 0.0,
#             "year_range": "",
#         }, {}


def get_agri_water_drought_data(state, district, block, kyl_mws_data=None):
    try:
        pattern = next(
            (
                p
                for p in get_production_system_patterns(load_block_patterns())
                if p.get("Name") == "high_drought_risk"
            ),
            None,
        )
        if pattern is None:
            raise ValueError("high_drought_risk not found in block_patterns.json")

        kyl_rows = (
            kyl_mws_data
            if kyl_mws_data is not None
            else load_kyl_filter_data(state, district, block)
        )
        max_intensity = (
            len(pattern.get("Intensity", {}).get("Intensity_Values", [])) or 1
        )

        mws_pattern = {}
        mws_intensity = {}
        mws_signals = {}
        matched_uids = set()
        matched_signal_ids = set()
        total_matched_area = 0.0
        total_all_area = 0.0

        for uid, kyl_row in kyl_rows.items():
            area = kyl_row.get("cropping_area", MISSING_VALUE)
            area = 0.0 if area is None or area == MISSING_VALUE else float(area)
            total_all_area += area

            trigger, intensity = evaluate_pattern(pattern, kyl_row)
            mws_pattern[uid] = trigger
            mws_intensity[uid] = round(intensity / max_intensity, 2) if trigger else 0.0
            mws_signals[uid] = _get_active_signals(pattern, kyl_row)

            if trigger:
                matched_uids.add(uid)
                total_matched_area += area
                for signal in pattern.get("Signals", []):
                    if evaluate_signal(signal, kyl_row):
                        matched_signal_ids.add(signal.get("id"))

        # Years come from the per-MWS drought_yearly field of the KYL data
        years = set()
        for kyl_row in kyl_rows.values():
            years.update((kyl_row.get("drought_yearly") or {}).keys())
        years_sorted = sorted(years)

        # Weighted drought incidence timeline (triggered MWS only)
        # Weighted drought incidence timeline (triggered MWS only)
        weighted_drought_timeline = {}

        for year in years_sorted:
            numerator = 0.0
            denominator = 0.0

            for uid, kyl_row in kyl_rows.items():
                kyl_row = kyl_rows[uid]
                year_value = (kyl_row.get("drought_yearly") or {}).get(year)

                if year_value is None or year_value == MISSING_VALUE:
                    continue

                area = kyl_row.get("cropping_area", MISSING_VALUE)
                if area is None or area == MISSING_VALUE:
                    continue

                area = float(area)
                numerator += float(year_value) * area
                denominator += area

            weighted_drought_timeline[year] = (
                round((numerator / denominator) * 100, 2)
                if denominator > 0 else 0.0
            )
        drought_conditions = [
            f"{_format_signal_num(signal.get('id'))}. {signal.get('description')}"
            for signal in pattern.get("Signals", [])
            if signal.get("id") in matched_signal_ids and signal.get("description")
        ]
        drought_description = _format_pattern_description(
            pattern.get("Comment", "")
        )

        result = {
            "mws_pattern": mws_pattern,
            "mws_intensity": mws_intensity,
            "mws_signals": mws_signals,
            "total_area": total_matched_area,
            "total_all_area": total_all_area,
            "year_range": (
                f"{years_sorted[0]}-{years_sorted[-1]}" if years_sorted else ""
            ),
            "conditions": drought_conditions,
            "description": drought_description,
        }

        return result, weighted_drought_timeline

    except Exception as e:
        logger.info(
            "Not able to compute high drought risk for %s district, %s block: %s",
            district,
            block,
            e,
        )
        return {
            "mws_pattern": {},
            "mws_intensity": {},
            "total_area": 0.0,
            "total_all_area": 0.0,
            "year_range": "",
            "conditions": [],
            "description": "",
        }, {}


# def get_agri_water_irrigation_data(state, district, block):
#     try:
#         file_path = (
#             DATA_DIR_TEMP
#             + state.upper()
#             + "/"
#             + district.upper()
#             + "/"
#             + district.lower()
#             + "_"
#             + block.lower()
#             + ".xlsx"
#         )

#         df_area = read_sheet(file_path, "croppingIntensity_annual")
#         df_water = read_sheet(file_path, "surfaceWaterBodies_annual")

#         mws_pattern = {}
#         mws_intensity = {}

#         # Initialize all UIDs with False and 0 intensity
#         for uid in df_area["UID"]:
#             mws_pattern[uid] = False
#             mws_intensity[uid] = 0.0

#         # Define weights for each indicator
#         indicator_weights = {
#             "indicator1": 0.5,  # Rabi water availability < 30%
#             "indicator2": 0.5,  # Total water body area decreasing trend
#         }

#         # Indicator 1: Rabi water availability < 30%
#         indicator1_uids = set()

#         # Find all years from total_area_in_ha_ columns
#         total_cols = [
#             col for col in df_water.columns if col.startswith("total_area_in_ha_")
#         ]
#         years = []
#         for col in total_cols:
#             year = col.replace("total_area_in_ha_", "")
#             if year:
#                 years.append(year)

#         years_sorted = sorted(years)
#         percentage_threshold = 30.0

#         for index, row in df_water.iterrows():
#             uid = row["UID"]
#             yearly_percentages = []

#             # Calculate percentage for each year
#             for year in years_sorted:
#                 total_col = f"total_area_in_ha_{year}"
#                 rabi_col = f"rabi_area_in_ha_{year}"

#                 # Check if both columns exist
#                 if total_col in df_water.columns and rabi_col in df_water.columns:
#                     total_val = row[total_col]
#                     rabi_val = row[rabi_col]

#                     # Calculate percentage if values are valid
#                     if pd.notna(total_val) and pd.notna(rabi_val) and total_val > 0:
#                         year_percentage = (float(rabi_val) / float(total_val)) * 100
#                         yearly_percentages.append(year_percentage)

#             # Calculate average percentage
#             if len(yearly_percentages) > 0:
#                 avg_percentage = sum(yearly_percentages) / len(yearly_percentages)

#                 if avg_percentage < percentage_threshold:
#                     indicator1_uids.add(uid)

#         # Indicator 2: Total water body area decreasing trend
#         indicator2_uids = set()

#         # Find all total_area_in_ha_ columns
#         total_cols = [
#             col for col in df_water.columns if col.startswith("total_area_in_ha_")
#         ]
#         total_cols.sort()

#         for index, row in df_water.iterrows():
#             uid = row["UID"]

#             # Extract values from all total_area_in_ha_ columns
#             values = []
#             for col in total_cols:
#                 val = row[col]
#                 if pd.notna(val):
#                     values.append(float(val))

#             if len(values) >= 3:
#                 try:
#                     mk_result = mk.original_test(values)

#                     # Check for decreasing trend
#                     if mk_result.trend == "decreasing":
#                         indicator2_uids.add(uid)
#                 except Exception as e:
#                     pass

#         # Calculate intensity for each MWS
#         for uid in mws_intensity.keys():
#             intensity = 0.0

#             # Add weight if indicator 1 passed
#             if uid in indicator1_uids:
#                 intensity += indicator_weights["indicator1"]

#             # Add weight if indicator 2 passed
#             if uid in indicator2_uids:
#                 intensity += indicator_weights["indicator2"]

#             mws_intensity[uid] = round(intensity, 2)

#             # Mark as True if ALL indicators passed
#             if intensity >= 1.0:
#                 mws_pattern[uid] = True

#         # Find UIDs that passed both indicators (for area calculation)
#         matched_uids = indicator1_uids.intersection(indicator2_uids)

#         # Calculate total area of matched MWS
#         total_matched_area = 0.0
#         for index, row in df_area.iterrows():
#             uid = row["UID"]
#             if uid in matched_uids:
#                 area = row["sum_area_in_ha"]
#                 if pd.notna(area):
#                     total_matched_area += float(area)

#         # Calculate weighted average seasonal water availability timeline
#         seasonal_timeline = {"kharif": {}, "rabi": {}, "zaid": {}}

#         for year in years_sorted:
#             # Initialize accumulators for each season
#             kharif_numerator = 0.0
#             rabi_numerator = 0.0
#             zaid_numerator = 0.0
#             denominator = 0.0

#             for index, row in df_water.iterrows():
#                 uid = row["UID"]
#                 # Only include matched UIDs
#                 if uid in matched_uids:
#                     total_col = f"total_area_in_ha_{year}"
#                     kharif_col = f"kharif_area_in_ha_{year}"
#                     rabi_col = f"rabi_area_in_ha_{year}"
#                     zaid_col = f"zaid_area_in_ha_{year}"

#                     # Check if all columns exist
#                     if (
#                         total_col in df_water.columns
#                         and kharif_col in df_water.columns
#                         and rabi_col in df_water.columns
#                         and zaid_col in df_water.columns
#                     ):

#                         total_val = row[total_col]
#                         kharif_val = row[kharif_col]
#                         rabi_val = row[rabi_col]
#                         zaid_val = row[zaid_col]

#                         # Calculate if all values are valid
#                         if (
#                             pd.notna(total_val)
#                             and pd.notna(kharif_val)
#                             and pd.notna(rabi_val)
#                             and pd.notna(zaid_val)
#                             and total_val > 0
#                         ):

#                             total_area = float(total_val)

#                             # Calculate percentages for each season
#                             kharif_percentage = (float(kharif_val) / total_area) * 100
#                             rabi_percentage = (float(rabi_val) / total_area) * 100
#                             zaid_percentage = (float(zaid_val) / total_area) * 100

#                             # Weighted sum
#                             kharif_numerator += kharif_percentage * total_area
#                             rabi_numerator += rabi_percentage * total_area
#                             zaid_numerator += zaid_percentage * total_area
#                             denominator += total_area

#             # Calculate weighted averages for this year
#             if denominator > 0:
#                 seasonal_timeline["kharif"][year] = round(
#                     kharif_numerator / denominator, 2
#                 )
#                 seasonal_timeline["rabi"][year] = round(rabi_numerator / denominator, 2)
#                 seasonal_timeline["zaid"][year] = round(zaid_numerator / denominator, 2)
#             else:
#                 seasonal_timeline["kharif"][year] = 0.0
#                 seasonal_timeline["rabi"][year] = 0.0
#                 seasonal_timeline["zaid"][year] = 0.0

#         # Calculate total area of ALL MWS (more concise)
#         total_all_area = float(df_area["sum_area_in_ha"].sum())

#         result = {
#             "mws_pattern": mws_pattern,
#             "mws_intensity": mws_intensity,
#             "total_area": total_matched_area,
#             "total_all_area": total_all_area,
#             "year_range": years_sorted[0] + "-" + years_sorted[-1],
#         }

#         return result, seasonal_timeline

#     except Exception as e:
#         logger.info(
#             "Not able to access excel for %s district, %s block for Irrigation Data: %s",
#             district,
#             block,
#             e,
#         )

#         return {
#             "mws_pattern": {},
#             "mws_intensity": {},
#             "total_area": 0.0,
#             "total_all_area": 0.0,
#             "year_range": "",
#         }, {"kharif": {}, "rabi": {}, "zaid": {}}




def get_agri_water_irrigation_data(state, district, block, kyl_mws_data=None):
    try:
        pattern = next(
            (
                p
                for p in get_production_system_patterns(load_block_patterns())
                if p.get("Name") == "high_irrigation_difficulties"
            ),
            None,
        )

        if pattern is None:
            raise ValueError(
                "high_irrigation_difficulties not found in block_patterns.json"
            )

        kyl_rows = (
            kyl_mws_data
            if kyl_mws_data is not None
            else load_kyl_filter_data(state, district, block)
        )

        max_intensity = (
            len(pattern.get("Intensity", {}).get("Intensity_Values", [])) or 1
        )

        mws_pattern = {}
        mws_intensity = {}
        mws_signals = {}
        matched_uids = set()
        matched_signal_ids = set()
        total_matched_area = 0.0
        total_all_area = 0.0

        # Evaluate pattern for every MWS
        for uid, kyl_row in kyl_rows.items():
            area = kyl_row.get("cropping_area", MISSING_VALUE)
            area = (
                0.0
                if area is None or area == MISSING_VALUE
                else float(area)
            )

            total_all_area += area

            trigger, intensity = evaluate_pattern(pattern, kyl_row)

            mws_pattern[uid] = trigger
            mws_intensity[uid] = (
                round(intensity / max_intensity, 2) if trigger else 0.0
            )
            mws_signals[uid] = _get_active_signals(pattern, kyl_row)

            if trigger:
                matched_uids.add(uid)
                total_matched_area += area

                for signal in pattern.get("Signals", []):
                    if evaluate_signal(signal, kyl_row):
                        matched_signal_ids.add(signal.get("id"))

        # Calculate seasonal water availability
        # Only triggered MWS are included
        seasonal_timeline = {
            "kharif": {},
            "rabi": {},
            "zaid": {},
        }

        years_set = set()

        for uid in matched_uids:
            kyl_row = kyl_rows.get(uid, {})
            seasonal_yearly = kyl_row.get("seasonal_water_yearly") or {}

            if isinstance(seasonal_yearly, dict):
                years_set.update(seasonal_yearly.keys())

        years_sorted = sorted(years_set)

        for year in years_sorted:
            kharif_total = 0.0
            rabi_total = 0.0
            zaid_total = 0.0
            total_water_area = 0.0

            for uid in matched_uids:
                kyl_row = kyl_rows.get(uid, {})
                seasonal_yearly = kyl_row.get("seasonal_water_yearly") or {}

                year_data = seasonal_yearly.get(year)

                if not isinstance(year_data, dict):
                    continue

                total_val = year_data.get("total")
                kharif_val = year_data.get("kharif")
                rabi_val = year_data.get("rabi")
                zaid_val = year_data.get("zaid")

                if (
                    total_val is not None
                    and kharif_val is not None
                    and rabi_val is not None
                    and zaid_val is not None
                    and float(total_val) > 0
                ):
                    total_water_area += float(total_val)
                    kharif_total += float(kharif_val)
                    rabi_total += float(rabi_val)
                    zaid_total += float(zaid_val)

            if total_water_area > 0:
                seasonal_timeline["kharif"][year] = round(
                    (kharif_total / total_water_area) * 100, 2
                )
                seasonal_timeline["rabi"][year] = round(
                    (rabi_total / total_water_area) * 100, 2
                )
                seasonal_timeline["zaid"][year] = round(
                    (zaid_total / total_water_area) * 100, 2
                )
            else:
                seasonal_timeline["kharif"][year] = 0.0
                seasonal_timeline["rabi"][year] = 0.0
                seasonal_timeline["zaid"][year] = 0.0

        irrigation_conditions = [
            f"{_format_signal_num(signal.get('id'))}. {signal.get('description')}"
            for signal in pattern.get("Signals", [])
            if signal.get("id") in matched_signal_ids
            and signal.get("description")
        ]

        irrigation_description = _format_pattern_description(
            pattern.get("Comment", "")
        )

        result = {
            "mws_pattern": mws_pattern,
            "mws_intensity": mws_intensity,
            "mws_signals": mws_signals,
            "total_area": total_matched_area,
            "total_all_area": total_all_area,
            "year_range": (
                f"{years_sorted[0].split('-')[0]}-{years_sorted[-1].split('-')[-1]}"
                if years_sorted
                else ""
            ),
            "conditions": irrigation_conditions,
            "description": irrigation_description,
        }

        return result, seasonal_timeline

    except Exception as e:
        logger.info(
            "Not able to compute high irrigation difficulties for %s district, %s block: %s",
            district,
            block,
            e,
        )

        return {
            "mws_pattern": {},
            "mws_intensity": {},
            "total_area": 0.0,
            "total_all_area": 0.0,
            "year_range": "",
            "conditions": [],
            "description": "",
        }, {
            "kharif": {},
            "rabi": {},
            "zaid": {},
        }

def get_tehsil_soil_health_data(state, district, block, kyl_mws_data=None):
    try:
        pattern = next(
            (
                p
                for p in get_production_system_patterns(load_block_patterns())
                if p.get("Name") == "soil_health"
            ),
            None,
        )

        if pattern is None:
            raise ValueError("soil_health not found in block_patterns.json")

        kyl_rows = (
            kyl_mws_data
            if kyl_mws_data is not None
            else load_kyl_filter_data(state, district, block)
        )

        max_intensity = (
            len(pattern.get("Intensity", {}).get("Intensity_Values", [])) or 1
        )

        mws_pattern = {}
        mws_intensity = {}
        mws_signals = {}
        matched_uids = set()

        total_matched_area = 0.0
        total_all_area = 0.0

        for uid, kyl_row in kyl_rows.items():
            mws_pattern[uid] = False
            mws_intensity[uid] = 0.0

            area = kyl_row.get("cropping_area", 0)

            if pd.notna(area):
                area = float(area)
                total_all_area += area
            else:
                area = 0.0

            trigger, intensity = evaluate_pattern(pattern, kyl_row)
            mws_signals[uid] = _get_active_signals(pattern, kyl_row)

            if trigger:
                mws_pattern[uid] = True
                mws_intensity[uid] = round(
                    intensity / max_intensity, 2
                )
                matched_uids.add(uid)
                total_matched_area += area

        soil_health_conditions = [
            f"{_format_signal_num(signal.get('id'))}. {signal.get('description')}"
            for signal in pattern.get("Signals", [])
            if signal.get("description")
        ]

        soil_health_description = _format_pattern_description(
            pattern.get("Comment", "")
        )

        result = {
            "mws_pattern": mws_pattern,
            "mws_intensity": mws_intensity,
            "mws_signals": mws_signals,
            "total_area": round(total_matched_area, 2),
            "total_all_area": round(total_all_area, 2),
            "year_range": "",
            "conditions": soil_health_conditions,
            "description": soil_health_description,
        }

        return result

    except Exception as e:
        logger.info(
            "Not able to access Soil Health Data for %s district, %s block: %s",
            district,
            block,
            e,
        )

        return {
            "mws_pattern": {},
            "mws_intensity": {},
            "total_area": 0.0,
            "total_all_area": 0.0,
            "year_range": "",
            "conditions": [],
            "description": "",
        }


# def get_agri_low_yield_data(state, district, block):
#     try:
#         file_path = (
#             DATA_DIR_TEMP
#             + state.upper()
#             + "/"
#             + district.upper()
#             + "/"
#             + district.lower()
#             + "_"
#             + block.lower()
#             + ".xlsx"
#         )

#         df_area = read_sheet(file_path, "croppingIntensity_annual")
#         df_cropIntensity = read_sheet(file_path, "change_detection_cropintensity")
#         df_degrade = read_sheet(file_path, "change_detection_degradation")

#         ci_columns = [
#             col for col in df_area.columns if col.startswith("cropping_intensity_")
#         ]

#         start_year = 2017
#         end_year = start_year + len(ci_columns) - 1
#         year_range = f"{start_year}-{end_year}"

#         mws_pattern = {}
#         mws_intensity = {}

#         # Initialize all UIDs with False and 0 intensity
#         for uid in df_area["UID"]:
#             mws_pattern[uid] = False
#             mws_intensity[uid] = 0.0

#         # Define weights for each indicator
#         indicator_weights = {
#             "indicator1": 0.5,  # Farm to barren/scrub land > 30 ha
#             "indicator2": 0.5,  # Total crop intensity change > 30 ha
#         }

#         # Indicator 1: Farm to barren/scrub land > 30 ha
#         indicator1_uids = set()

#         for index, row in df_degrade.iterrows():
#             uid = row["UID"]

#             barren_val = row["farm_to_barren_area_in_ha"]
#             scrub_val = row["farm_to_scrub_land_area_in_ha"]

#             if pd.notna(barren_val) and pd.notna(scrub_val):
#                 total_sum = float(barren_val) + float(scrub_val)

#                 if total_sum > 30:
#                     indicator1_uids.add(uid)

#         # Indicator 2: Total crop intensity change > 30 ha
#         indicator2_uids = set()

#         for index, row in df_cropIntensity.iterrows():
#             uid = row["UID"]
#             value = row["total_change_crop_intensity_area_in_ha"]

#             if pd.notna(value) and float(value) > 30:
#                 indicator2_uids.add(uid)

#         # Calculate intensity for each MWS
#         for uid in mws_intensity.keys():
#             intensity = 0.0

#             # Add weight if indicator 1 passed
#             if uid in indicator1_uids:
#                 intensity += indicator_weights["indicator1"]

#             # Add weight if indicator 2 passed
#             if uid in indicator2_uids:
#                 intensity += indicator_weights["indicator2"]

#             mws_intensity[uid] = round(intensity, 2)

#             # Mark as True if ALL indicators passed
#             if intensity >= 1.0:
#                 mws_pattern[uid] = True

#         # Find UIDs that passed BOTH indicators (for area calculation)
#         matched_uids = indicator1_uids.intersection(indicator2_uids)

#         # Calculate areas for Sankey chart
#         total_farmland_area = 0.0
#         total_to_barren = 0.0
#         total_to_scrub = 0.0

#         total_all_area = 0.0
#         #float(df_cropIntensity["total_change_crop_intensity_area_in_ha"].sum())

#         for uid in matched_uids:

#             area_row = df_area[df_area["UID"] == uid]
#             if not area_row.empty:
#                 farmland_area = area_row.iloc[0]["sum_area_in_ha"]
#                 if pd.notna(farmland_area):
#                     total_farmland_area += float(farmland_area)

#             intensity_row = df_cropIntensity[df_cropIntensity["UID"] == uid]
#             if not intensity_row.empty:
#                 intensity_d_t_s = intensity_row.iloc[0]["double_to_single_area_in_ha"]
#                 intensity_t_t_s = intensity_row.iloc[0]["triple_to_single_area_in_ha"]
#                 intensity_t_t_d = intensity_row.iloc[0]["triple_to_double_area_in_ha"]
#                 if pd.notna(intensity_d_t_s):
#                     total_all_area += float(intensity_d_t_s)
                
#                 if pd.notna(intensity_t_t_s):
#                     total_all_area += float(intensity_t_t_s)

#                 if pd.notna(intensity_t_t_d):
#                     total_all_area += float(intensity_t_t_d)

#             degrade_row = df_degrade[df_degrade["UID"] == uid]
#             if not degrade_row.empty:
#                 barren_val = degrade_row.iloc[0]["farm_to_barren_area_in_ha"]
#                 scrub_val = degrade_row.iloc[0]["farm_to_scrub_land_area_in_ha"]

#                 if pd.notna(barren_val):
#                     total_to_barren += float(barren_val)
#                 if pd.notna(scrub_val):
#                     total_to_scrub += float(scrub_val)

#         # Calculate remaining farmland
#         remaining_farmland = total_farmland_area - total_to_barren - total_to_scrub

#         sankey_data = {
#             "nodes": [
#                 {"name": "Farmlands"},
#                 {"name": "Barren Land"},
#                 {"name": "Scrub Land"},
#                 {"name": "Remaining Farmlands"},
#             ],
#             "links": [
#                 {"source": 0, "target": 1, "value": round(total_to_barren, 2)},
#                 {"source": 0, "target": 2, "value": round(total_to_scrub, 2)},
#                 {
#                     "source": 0,
#                     "target": 3,
#                     "value": (
#                         round(remaining_farmland, 2) if remaining_farmland > 0 else 0
#                     ),
#                 },
#             ],
#         }

#         # Calculate total area of ALL MWS (more concise)
        

#         result = {
#             "mws_pattern": mws_pattern,
#             "mws_intensity": mws_intensity,
#             "total_area": round(total_to_barren + total_to_scrub, 2),
#             "total_all_area": total_all_area,
#             "year_range": year_range,
#         }

#         return result, sankey_data

#     except Exception as e:
#         logger.info(
#             "Not able to access excel for %s district, %s block for Decreasing Productivity Data: %s",
#             district,
#             block,
#             e,
#         )

#         return {
#             "mws_pattern": {},
#             "mws_intensity": {},
#             "total_area": 0.0,
#             "total_all_area": 0.0,
#             "year_range": "",
#         }, {"nodes": [], "links": []}


def get_agri_low_yield_data(state, district, block, kyl_mws_data=None):
    try:
        # Load decreasing productivity pattern from JSON
        pattern = next(
            (
                p
                for p in get_production_system_patterns(load_block_patterns())
                if p.get("Name") == "decreasing_productivity"
            ),
            None,
        )

        if pattern is None:
            raise ValueError(
                "decreasing_productivity not found in block_patterns.json"
            )

        # Load per-MWS KYL variables
        kyl_rows = (
            kyl_mws_data
            if kyl_mws_data is not None
            else load_kyl_filter_data(state, district, block)
        )

        max_intensity = (
            len(pattern.get("Intensity", {}).get("Intensity_Values", [])) or 1
        )

        mws_pattern = {}
        mws_intensity = {}
        mws_signals = {}
        matched_uids = set()

        # Evaluate JSON trigger and intensity for every MWS
        for uid, kyl_row in kyl_rows.items():
            mws_pattern[uid] = False
            mws_intensity[uid] = 0.0

            trigger, intensity = evaluate_pattern(pattern, kyl_row)
            mws_signals[uid] = _get_active_signals(pattern, kyl_row)

            mws_intensity[uid] = round(
                intensity / max_intensity, 2
            )

            if trigger:
                mws_pattern[uid] = True
                matched_uids.add(uid)

        # Sankey data will be calculated from KYL variables
        total_farmland_area = 0.0
        total_to_barren = 0.0
        total_to_scrub = 0.0
        total_all_area = 0.0

        for uid in matched_uids:
            kyl_row = kyl_rows[uid]

            # These fields will be added to load_kyl_filter_data
            farmland_area = kyl_row.get("cropping_area", 0)
            intensity_d_t_s = kyl_row.get("double_to_single_area_in_ha", 0)
            intensity_t_t_s = kyl_row.get("triple_to_single_area_in_ha", 0)
            intensity_t_t_d = kyl_row.get("triple_to_double_area_in_ha", 0)
            barren_val = kyl_row.get("farm_to_barren_area_in_ha", 0)
            scrub_val = kyl_row.get("farm_to_scrub_land_area_in_ha", 0)

            if pd.notna(farmland_area):
                total_farmland_area += float(farmland_area)

            for value in [
                intensity_d_t_s,
                intensity_t_t_s,
                intensity_t_t_d,
            ]:
                if pd.notna(value):
                    total_all_area += float(value)

            if pd.notna(barren_val):
                total_to_barren += float(barren_val)

            if pd.notna(scrub_val):
                total_to_scrub += float(scrub_val)

        remaining_farmland = (
            total_farmland_area - total_to_barren - total_to_scrub
        )

        sankey_data = {
            "nodes": [
                {"name": "Farmlands"},
                {"name": "Barren Land"},
                {"name": "Scrub Land"},
                {"name": "Remaining Farmlands"},
            ],
            "links": [
                {
                    "source": 0,
                    "target": 1,
                    "value": round(total_to_barren, 2),
                },
                {
                    "source": 0,
                    "target": 2,
                    "value": round(total_to_scrub, 2),
                },
                {
                    "source": 0,
                    "target": 3,
                    "value": (
                        round(remaining_farmland, 2)
                        if remaining_farmland > 0 else 0
                    ),
                },
            ],
        }

        yield_conditions = [
            f"{_format_signal_num(signal.get('id'))}. {signal.get('description')}"
            for signal in pattern.get("Signals", [])
            if signal.get("description")
        ]

        yield_description = _format_pattern_description(
            pattern.get("Comment", "")
        )
        print("LOW YIELD DEBUG:", {
            "total_mws": len(kyl_rows),
            "matched_mws": len(matched_uids),
            "matched_uids": list(matched_uids),
            "total_area": total_to_barren + total_to_scrub,
            "total_all_area": total_all_area,
            "description": yield_description,
        })
        result = {
            "mws_pattern": mws_pattern,
            "mws_intensity": mws_intensity,
            "mws_signals": mws_signals,
            "total_area": round(
                total_to_barren + total_to_scrub, 2
            ),
            "total_all_area": round(total_all_area, 2),
            "year_range": "",
            "conditions": yield_conditions,
            "description": yield_description,
        }

        return result, sankey_data

    except Exception as e:
        logger.exception(
            "Not able to access Decreasing Productivity Data for "
            "%s district, %s block: %s",
            district,
            block,
            e,
        )

        return {
            "mws_pattern": {},
            "mws_intensity": {},
            "total_area": 0.0,
            "total_all_area": 0.0,
            "year_range": "",
            "conditions": [],
            "description": "",
        }, {
            "nodes": [],
            "links": [],
        }


def get_tehsil_siltation_data(state, district, block, kyl_mws_data=None):
    try:
        # Load siltation pattern from JSON
        pattern = next(
            (
                p
                for p in get_production_system_patterns(load_block_patterns())
                if p.get("Name") == "siltation"
            ),
            None,
        )

        if pattern is None:
            raise ValueError("siltation not found in block_patterns.json")

        # Load per-MWS KYL variables
        kyl_rows = (
            kyl_mws_data
            if kyl_mws_data is not None
            else load_kyl_filter_data(state, district, block)
        )

        max_intensity = (
            len(pattern.get("Intensity", {}).get("Intensity_Values", [])) or 1
        )

        mws_pattern = {}
        mws_intensity = {}
        mws_signals = {}
        matched_uids = set()

        for uid, kyl_row in kyl_rows.items():
            trigger, intensity = evaluate_pattern(pattern, kyl_row)

            mws_pattern[uid] = trigger
            mws_intensity[uid] = round(intensity / max_intensity, 2)
            mws_signals[uid] = _get_active_signals(pattern, kyl_row)

            if trigger:
                matched_uids.add(uid)

        conditions = [
            f"{_format_signal_num(signal.get('id'))}. {signal.get('description')}"
            for signal in pattern.get("Signals", [])
            if signal.get("description")
        ]

        description = _format_pattern_description(
            pattern.get("Comment", "")
        )

        result = {
            "mws_pattern": mws_pattern,
            "mws_intensity": mws_intensity,
            "mws_signals": mws_signals,
            "total_mws": len(kyl_rows),
            "matched_mws": len(matched_uids),
            "conditions": conditions,
            "description": description,
        }

        print("SILTATION DEBUG:", {
            "total_mws": len(kyl_rows),
            "matched_mws": len(matched_uids),
            "matched_uids": list(matched_uids),
        })

        return result

    except Exception as e:
        logger.exception(
            "Not able to access Siltation Data for %s district, %s block: %s",
            district,
            block,
            e,
        )

        return {
            "mws_pattern": {},
            "mws_intensity": {},
            "total_mws": 0,
            "matched_mws": 0,
            "conditions": [],
            "description": "",
        }


def get_tehsil_water_scarcity_data(state, district, block, kyl_mws_data=None):
    try:
        # Load water scarcity pattern from JSON
        pattern = next(
            (
                p
                for p in get_production_system_patterns(load_block_patterns())
                if p.get("Name") == "water_scarcity"
            ),
            None,
        )

        if pattern is None:
            raise ValueError("water_scarcity not found in block_patterns.json")

        # Load per-MWS KYL variables
        kyl_rows = (
            kyl_mws_data
            if kyl_mws_data is not None
            else load_kyl_filter_data(state, district, block)
        )

        max_intensity = (
            len(pattern.get("Intensity", {}).get("Intensity_Values", [])) or 1
        )

        mws_pattern = {}
        mws_intensity = {}
        mws_signals = {}
        matched_uids = set()

        for uid, kyl_row in kyl_rows.items():
            trigger, intensity = evaluate_pattern(pattern, kyl_row)

            mws_pattern[uid] = trigger
            mws_intensity[uid] = round(intensity / max_intensity, 2)
            mws_signals[uid] = _get_active_signals(pattern, kyl_row)

            if trigger:
                matched_uids.add(uid)

        conditions = [
            f"{_format_signal_num(signal.get('id'))}. {signal.get('description')}"
            for signal in pattern.get("Signals", [])
            if signal.get("description")
        ]

        description = _format_pattern_description(
            pattern.get("Comment", "")
        )

        result = {
            "mws_pattern": mws_pattern,
            "mws_intensity": mws_intensity,
            "mws_signals": mws_signals,
            "total_mws": len(kyl_rows),
            "matched_mws": len(matched_uids),
            "conditions": conditions,
            "description": description,
        }

        print("WATER SCARCITY DEBUG:", {
            "total_mws": len(kyl_rows),
            "matched_mws": len(matched_uids),
            "matched_uids": list(matched_uids),
        })

        return result

    except Exception as e:
        logger.exception(
            "Not able to access Water Scarcity Data for %s district, %s block: %s",
            district,
            block,
            e,
        )

        return {
            "mws_pattern": {},
            "mws_intensity": {},
            "total_mws": 0,
            "matched_mws": 0,
            "conditions": [],
            "description": "",
        }


def get_tehsil_fodder_risk_data(state, district, block, kyl_mws_data=None):
    try:
        block_patterns = load_block_patterns()

        # Get patterns from Livelihood section
        patterns = []
        for subcategory in (
            block_patterns
            .get("Production_system", {})
            .get("Livelihood", {})
            .get("observed_stresses", {})
            .values()
        ):            
            if isinstance(subcategory, list):
                patterns.extend(subcategory)

        pattern = next(
            (
                p for p in patterns
                if p.get("Name") == "fodder_risk"
            ),
            None,
        )

        if pattern is None:
            raise ValueError("fodder_risk pattern not found in Livelihood")

        kyl_rows = (
            kyl_mws_data
            if kyl_mws_data is not None
            else load_kyl_filter_data(state, district, block)
        )

        max_intensity = (
            len(pattern.get("Intensity", {}).get("Intensity_Values", [])) or 1
        )

        mws_pattern = {}
        mws_intensity = {}
        mws_signals = {}
        matched_uids = []

        for uid, kyl_row in kyl_rows.items():
            mws_pattern[uid] = False
            mws_intensity[uid] = 0.0

            trigger, intensity = evaluate_pattern(pattern, kyl_row)
            mws_signals[uid] = _get_active_signals(pattern, kyl_row)

            if trigger:
                mws_pattern[uid] = True
                mws_intensity[uid] = round(
                    intensity / max_intensity, 2
                )
                matched_uids.append(uid)

        conditions = [
            f"{_format_signal_num(signal.get('id'))}. {signal.get('description', '')}"
            for signal in pattern.get("Signals", [])
            if signal.get("description")
        ]

        description = _format_pattern_description(pattern.get("Comment", ""))

        result = {
            "mws_pattern": mws_pattern,
            "mws_intensity": mws_intensity,
            "mws_signals": mws_signals,
            "total_mws": len(kyl_rows),
            "matched_mws": len(matched_uids),
            "conditions": conditions,
            "description": description,
        }

        print(
            "FODDER RISK DEBUG:",
            {
                "total_mws": len(kyl_rows),
                "matched_mws": len(matched_uids),
                "matched_uids": matched_uids,
            },
        )

        return result

    except Exception as e:
        print(f"FODDER RISK ERROR: {e}")
        return {
            "mws_pattern": {},
            "mws_intensity": {},
            "total_mws": 0,
            "matched_mws": 0,
            "conditions": [],
            "description": "",
        }


# def get_forest_degrad_data(state, district, block):
#     try:
#         file_path = (
#             DATA_DIR_TEMP
#             + state.upper()
#             + "/"
#             + district.upper()
#             + "/"
#             + district.lower()
#             + "_"
#             + block.lower()
#             + ".xlsx"
#         )

#         df_area = read_sheet(file_path, "croppingIntensity_annual")
#         df_degrade = read_sheet(file_path, "change_detection_deforestation")

#         ci_columns = [
#             col for col in df_area.columns if col.startswith("cropping_intensity_")
#         ]

#         start_year = 2017
#         end_year = start_year + len(ci_columns) - 1
#         year_range = f"{start_year}-{end_year}"

#         mws_pattern = {}
#         mws_intensity = {}

#         # Initialize all UIDs with False and 0 intensity
#         for uid in df_area["UID"]:
#             mws_pattern[uid] = False
#             mws_intensity[uid] = 0.0

#         # Single indicator (Type 2): Check if total_deforestation_area_in_ha > 50
#         # Since there's only one indicator, weight is 1.0
#         matched_uids = set()

#         for index, row in df_degrade.iterrows():
#             uid = row["UID"]
#             value = row["total_deforestation_area_in_ha"]

#             # Check if value > 50 (comp_type 3 = Greater than)
#             if pd.notna(value) and float(value) > 50:
#                 matched_uids.add(uid)

#         # Calculate intensity for each MWS
#         for uid in mws_intensity.keys():
#             # Since there's only one indicator, intensity is either 0.0 or 1.0
#             if uid in matched_uids:
#                 mws_intensity[uid] = 1.0
#                 mws_pattern[uid] = True

#         # Calculate total deforestation area and forest transition flows
#         total_matched_area = 0.0
#         total_to_barren = 0.0
#         total_to_builtup = 0.0
#         total_to_farm = 0.0
#         total_to_forest = 0.0
#         total_to_scrub = 0.0

#         for index, row in df_degrade.iterrows():
#             uid = row["UID"]
#             if uid in matched_uids:
#                 deforest_val = row["total_deforestation_area_in_ha"]

#                 if pd.notna(deforest_val):
#                     total_matched_area += float(deforest_val)

#                 # Get transition values
#                 barren_val = row.get("forest_to_barren_area_in_ha")
#                 builtup_val = row.get("forest_to_built_up_area_in_ha")
#                 farm_val = row.get("forest_to_farm_area_in_ha")
#                 forest_val = row.get("forest_to_forest_area_in_ha")
#                 scrub_val = row.get("forest_to_scrub_land_area_in_ha")

#                 # Sum up transitions
#                 if pd.notna(barren_val):
#                     total_to_barren += float(barren_val)
#                 if pd.notna(builtup_val):
#                     total_to_builtup += float(builtup_val)
#                 if pd.notna(farm_val):
#                     total_to_farm += float(farm_val)
#                 if pd.notna(forest_val):
#                     total_to_forest += float(forest_val)
#                 if pd.notna(scrub_val):
#                     total_to_scrub += float(scrub_val)

#         # Prepare Sankey data for forest transitions
#         forest_sankey = {
#             "nodes": [
#                 {"name": "Forest Cover"},
#                 {"name": "Barren Land"},
#                 {"name": "Built-up Area"},
#                 {"name": "Farmland"},
#                 {"name": "Remaining Forest"},
#                 {"name": "Scrub Land"},
#             ],
#             "links": [
#                 {
#                     "source": 0,  # Forest Cover
#                     "target": 1,  # Barren Land
#                     "value": round(total_to_barren, 2),
#                 },
#                 {
#                     "source": 0,  # Forest Cover
#                     "target": 2,  # Built-up Area
#                     "value": round(total_to_builtup, 2),
#                 },
#                 {
#                     "source": 0,  # Forest Cover
#                     "target": 3,  # Farmland
#                     "value": round(total_to_farm, 2),
#                 },
#                 {
#                     "source": 0,  # Forest Cover
#                     "target": 4,  # Remaining Forest
#                     "value": round(total_to_forest, 2),
#                 },
#                 {
#                     "source": 0,  # Forest Cover
#                     "target": 5,  # Scrub Land
#                     "value": round(total_to_scrub, 2),
#                 },
#             ],
#         }

#         # Calculate total area of ALL MWS (more concise)
#         total_all_area = float(df_degrade["total_deforestation_area_in_ha"].sum() + df_degrade["forest_to_forest_area_in_ha"].sum())

#         result = {
#             "mws_pattern": mws_pattern,
#             "mws_intensity": mws_intensity,
#             "total_area": total_matched_area,
#             "total_all_area": total_all_area,
#             "year_range": year_range,
#         }

#         return result, forest_sankey

#     except Exception as e:
#         logger.info(
#             "Not able to access excel for %s district, %s block for Forest Degradation Data: %s",
#             district,
#             block,
#             e,
#         )

#         return {
#             "mws_pattern": {},
#             "mws_intensity": {},
#             "total_area": 0.0,
#             "total_all_area": 0.0,
#         }, {"nodes": [], "links": []}




def get_forest_degrad_data(
    state, district, block, kyl_mws_data=None, kyl_village_data=None
):
    try:
        # Load JSON data
        mws_data = (
            kyl_mws_data
            if kyl_mws_data is not None
            else load_kyl_filter_data(state, district, block)
        )
        village_data = (
            kyl_village_data
            if kyl_village_data is not None
            else load_kyl_village_data(state, district, block)
        )

        if not mws_data:
            raise ValueError("MWS JSON data not found")

        # Load Forest Degradation pattern from block_patterns.json
        block_patterns = load_block_patterns()
        production_patterns = get_production_system_patterns(block_patterns)

        forest_pattern = next(
            (
                pattern for pattern in production_patterns
                if pattern.get("Name") == "forest_degradation"
            ),
            None
        )

        if not forest_pattern:
            raise ValueError("Forest Degradation pattern not found")

        mws_pattern = {}
        mws_intensity = {}
        mws_signals = {}

        total_matched_area = 0.0
        total_to_barren = 0.0
        total_to_builtup = 0.0
        total_to_farm = 0.0
        total_to_forest = 0.0
        total_to_scrub = 0.0
        total_all_area = 0.0

        # Calculate year range from actual year-specific cropping intensity columns
        import re

        first_row = next(iter(mws_data.values()), {})

        years = []
        for key in first_row:
            match = re.fullmatch(
                r"cropping_intensity_(\d{4})[_-](\d{4})",
                key
            )
            if match:
                years.extend([
                    int(match.group(1)),
                    int(match.group(2))
                ])

        year_range = (
            f"{min(years)}-{max(years)}"
            if years
            else "2017-2025"
        )

        def safe_float(value):
            try:
                if value is None:
                    return 0.0
                return float(value)
            except (TypeError, ValueError):
                return 0.0

        for uid, original_row in mws_data.items():
            row = original_row.copy()

            # Map terrain cluster ID to terrain category
            terrain_id = row.get("terrainCluster_ID")

            if terrain_id == 1:
                row["terrain_cluster"] = "plain"
            elif terrain_id == 3:
                row["terrain_cluster"] = "non_plain"
            else:
                row["terrain_cluster"] = None

            # Calculate ST population for intersecting villages
            st_population = 0.0

            for village_id in row.get("mws_intersect_villages", []):
                village = village_data.get(str(village_id), {})

                population = safe_float(
                    village.get("total_population")
                )
                st_percent = safe_float(
                    village.get("percent_st_population")
                )

                st_population += population * st_percent / 100

            row["st_population"] = round(st_population, 2)

            # Evaluate Forest Degradation pattern
            is_matched, intensity = evaluate_pattern(
                forest_pattern,
                row
            )

            mws_pattern[uid] = bool(is_matched)
            mws_intensity[uid] = (
                float(intensity) if is_matched else 0.0
            )
            mws_signals[uid] = _get_active_signals(forest_pattern, row)

            # Read Forest Degradation values from JSON
            degradation_area = safe_float(
                row.get("degradation_land_area")
            )

            # Total degradation area across all MWS
            total_all_area += degradation_area

            if not is_matched:
                continue

            # Total degradation area for matched MWS
            total_matched_area += degradation_area

            # Confirmed JSON fields
            total_to_builtup += safe_float(
                row.get("urbanization_area")
            )

            total_to_farm += safe_float(
                row.get("forest_to_farm")
            )

            # These transition categories do not have confirmed
            # corresponding fields in the current MWS JSON.
            # Keep them unchanged until their source fields are verified.

        # Conditions from Forest Degradation pattern JSON
        conditions = [
            f"{_format_signal_num(signal.get('id'))}. "
            f"{signal.get('description') or signal.get('template')}"
            for signal in forest_pattern.get("Signals", [])
            if signal.get("description") or signal.get("template")
        ]

        # Description from Forest Degradation pattern JSON
        description = _format_pattern_description(
            forest_pattern.get("Comment", "")
        )
        # Prepare Sankey data
        forest_sankey = {
            "nodes": [
                {"name": "Forest Cover"},
                {"name": "Barren Land"},
                {"name": "Built-up Area"},
                {"name": "Farmland"},
                {"name": "Remaining Forest"},
                {"name": "Scrub Land"},
            ],
            "links": [
                {
                    "source": 0,
                    "target": 1,
                    "value": round(total_to_barren, 2),
                },
                {
                    "source": 0,
                    "target": 2,
                    "value": round(total_to_builtup, 2),
                },
                {
                    "source": 0,
                    "target": 3,
                    "value": round(total_to_farm, 2),
                },
                {
                    "source": 0,
                    "target": 4,
                    "value": round(total_to_forest, 2),
                },
                {
                    "source": 0,
                    "target": 5,
                    "value": round(total_to_scrub, 2),
                },
            ],
        }

        result = {
            "mws_pattern": mws_pattern,
            "mws_intensity": mws_intensity,
            "mws_signals": mws_signals,
            "total_area": round(total_matched_area, 2),
            "total_all_area": round(total_all_area, 2),
            "year_range": year_range,
              "conditions": conditions,
                        "description": description,
        }

        return result, forest_sankey

    except Exception as e:
        logger.exception(
            "Unable to generate Forest Degradation data for %s district, %s block: %s",
            district,
            block,
            e,
        )

        return {
            "mws_pattern": {},
            "mws_intensity": {},
            "total_area": 0.0,
            "total_all_area": 0.0,
        }, {"nodes": [], "links": []}


def get_mining_presence_data(state, district, block):
    try:
        file_path = (
            DATA_DIR_TEMP
            + state.upper()
            + "/"
            + district.upper()
            + "/"
            + district.lower()
            + "_"
            + block.lower()
            + ".xlsx"
        )

        df_area = read_sheet(file_path, "croppingIntensity_annual")
        df_mining = read_sheet(file_path, "mining")

        mws_pattern = {}

        # Initialize all UIDs with False
        for uid in df_area["UID"]:
            mws_pattern[uid] = False

        # Type 6 - Presence Check: Check if UID exists in mining sheet
        matched_uids = set()

        # Get all unique UIDs from mining sheet
        mining_uids = df_mining["UID"].unique()

        for uid in mining_uids:
            if pd.notna(uid):
                matched_uids.add(uid)

        # Update mws_pattern with matched UIDs
        for uid in matched_uids:
            if uid in mws_pattern:
                mws_pattern[uid] = True

        # Calculate total area of MWS with mining presence
        total_matched_area = 0.0
        for index, row in df_area.iterrows():
            uid = row["UID"]
            if uid in matched_uids:
                area = row["sum_area_in_ha"]
                if pd.notna(area):
                    total_matched_area += float(area)

        # Prepare pie chart data - count different types of mines
        mining_types = {}

        # Only include mines from matched UIDs
        for index, row in df_mining.iterrows():
            uid = row["UID"]
            if uid in matched_uids:
                sector = row.get("sector_moefcc")

                if pd.notna(sector):
                    sector_str = str(sector).strip()
                    if sector_str:  # Not empty
                        if sector_str in mining_types:
                            mining_types[sector_str] += 1
                        else:
                            mining_types[sector_str] = 1

        # Prepare pie chart data structure
        mining_pie_chart = {
            "labels": list(mining_types.keys()),
            "values": list(mining_types.values()),
        }

        result = {"mws_pattern": mws_pattern, "total_area": total_matched_area}

        return result, mining_pie_chart

    except Exception as e:
        logger.info(
            "Not able to access excel for %s district, %s block for Mining Data: %s",
            district,
            block,
            e,
        )

        return {"mws_pattern": {}, "total_area": 0.0}, {"labels": [], "values": []}


# def get_socio_economic_caste_data(state, district, block):
#     try:
#         file_path = (
#             DATA_DIR_TEMP
#             + state.upper()
#             + "/"
#             + district.upper()
#             + "/"
#             + district.lower()
#             + "_"
#             + block.lower()
#             + ".xlsx"
#         )

#         df_social = read_sheet(file_path, "social_economic_indicator")

#         village_pattern = {}
#         village_intensity = {}

#         # Initialize all village IDs with False and 0 intensity
#         for village_id in df_social["village_id"]:
#             village_pattern[village_id] = False
#             village_intensity[village_id] = 0.0

#         # Define weights for each indicator
#         indicator_weights = {
#             "indicator1": 0.5,  # SC_percent > 17
#             "indicator2": 0.5,  # ST_percent > 33
#         }

#         # Process each village
#         indicator1_villages = set()
#         indicator2_villages = set()

#         for index, row in df_social.iterrows():
#             village_id = row["village_id"]
#             sc_percent = row.get("SC_percent", 0)
#             st_percent = row.get("ST_percent", 0)

#             # Indicator 1: SC_percent > 17
#             if pd.notna(sc_percent) and float(sc_percent) > 17:
#                 indicator1_villages.add(village_id)

#             # Indicator 2: ST_percent > 33
#             if pd.notna(st_percent) and float(st_percent) > 33:
#                 indicator2_villages.add(village_id)

#         # Calculate intensity for each village
#         for village_id in village_intensity.keys():
#             intensity = 0.0

#             # Add weight if indicator 1 passed
#             if village_id in indicator1_villages:
#                 intensity += indicator_weights["indicator1"]

#             # Add weight if indicator 2 passed
#             if village_id in indicator2_villages:
#                 intensity += indicator_weights["indicator2"]

#             village_intensity[village_id] = round(intensity, 2)

#             # Mark as True if ALL indicators passed
#             if intensity >= 1.0:
#                 village_pattern[village_id] = True

#         # Find villages that passed BOTH indicators (for population calculation)
#         matched_villages = indicator1_villages.intersection(indicator2_villages)

#         # Calculate total population and SC/ST populations for matched villages
#         total_population = 0
#         sc_population = 0
#         st_population = 0

#         for index, row in df_social.iterrows():
#             village_id = row["village_id"]

#             if village_id in matched_villages:
#                 population = row.get("total_population_count", 0)

#                 if pd.notna(population):
#                     pop_value = float(population)
#                     total_population += pop_value

#                     # Calculate SC and ST populations
#                     sc_percent = row.get("SC_percent", 0)
#                     st_percent = row.get("ST_percent", 0)

#                     if pd.notna(sc_percent):
#                         sc_population += (float(sc_percent) / 100) * pop_value
#                     if pd.notna(st_percent):
#                         st_population += (float(st_percent) / 100) * pop_value

#         # Calculate Others population
#         others_population = total_population - sc_population - st_population

#         # Prepare pie chart data
#         caste_pie_chart = {
#             "labels": ["SC (Scheduled Caste)", "ST (Scheduled Tribe)", "Others"],
#             "values": [
#                 round(sc_population, 0),
#                 round(st_population, 0),
#                 round(others_population, 0),
#             ],
#         }

#         result = {
#             "village_pattern": village_pattern,
#             "village_intensity": village_intensity,
#             "total_population": round(total_population, 0),
#             "total_villages": len(matched_villages),
#         }

#         return result, caste_pie_chart

#     except Exception as e:
#         logger.info(
#             "Not able to access excel for %s district, %s block for Socio Caste Data: %s",
#             district,
#             block,
#             e,
#         )

#         return {
#             "village_pattern": {},
#             "village_intensity": {},
#             "total_population": 0,
#             "total_villages": 0,
#         }, {"labels": [], "values": []}


def get_socio_economic_caste_data(
    state, district, block, kyl_mws_data=None, kyl_village_data=None
):
    try:
        # Load data from KYL JSON instead of Excel
        mws_data = (
            kyl_mws_data
            if kyl_mws_data is not None
            else load_kyl_filter_data(state, district, block)
        )
        village_data = (
            kyl_village_data
            if kyl_village_data is not None
            else load_kyl_village_data(state, district, block)
        )

        # --------------------------------------------------
        # 1. Existing village-level caste pattern
        # --------------------------------------------------
        village_pattern = {}
        village_intensity = {}

        indicator1_villages = set()
        indicator2_villages = set()

        for village_key, village in village_data.items():
            village_id = village.get("village_id", village_key)

            try:
                sc_percent = float(village.get("percent_sc_population", -9999))
                st_percent = float(village.get("percent_st_population", -9999))
            except (TypeError, ValueError):
                sc_percent = -9999
                st_percent = -9999

            indicator1 = sc_percent != -9999 and sc_percent > 17
            indicator2 = st_percent != -9999 and st_percent > 33

            village_pattern[village_id] = indicator1 and indicator2

            intensity = (0.5 if indicator1 else 0) + (
                0.5 if indicator2 else 0
            )
            village_intensity[village_id] = round(intensity, 2)

            if indicator1:
                indicator1_villages.add(village_key)

            if indicator2:
                indicator2_villages.add(village_key)

        # Villages passing both existing indicators
        matched_villages = indicator1_villages.intersection(
            indicator2_villages
        )

        # --------------------------------------------------
        # 2. Existing caste population and pie chart
        # --------------------------------------------------
        total_population = 0
        sc_population = 0
        st_population = 0

        for village_key in matched_villages:
            village = village_data.get(village_key, {})

            try:
                population = float(village.get("total_population", 0))
                sc_percent = float(village.get("percent_sc_population", 0))
                st_percent = float(village.get("percent_st_population", 0))

                if population <= 0:
                    continue

                total_population += population
                sc_population += (sc_percent / 100) * population
                st_population += (st_percent / 100) * population

            except (TypeError, ValueError):
                continue

        others_population = (
            total_population - sc_population - st_population
        )

        caste_pie_chart = {
            "labels": [
                "SC (Scheduled Caste)",
                "ST (Scheduled Tribe)",
                "Others",
            ],
            "values": [
                round(sc_population, 0),
                round(st_population, 0),
                round(others_population, 0),
            ],
        }

        # --------------------------------------------------
        # 3. Load Multi-sector Vulnerability pattern
        # --------------------------------------------------
        block_patterns = load_block_patterns()

        caste_patterns = (
            block_patterns
            .get("Production_system", {})
            .get("Socio_economic", {})
            .get("observed_stresses", {})
            .get("Socio-economic", [])
        )

        caste_pattern = next(
            (
                pattern for pattern in caste_patterns
                if pattern.get("Name") == "multi_sector_vulnerability"
            ),
            None
        )

        if not caste_pattern:
            raise ValueError(
                "Multi-sector Vulnerability pattern not found"
            )

        # --------------------------------------------------
        # 4. MWS-level indicator calculation and evaluation
        # --------------------------------------------------
        mws_pattern = {}
        mws_intensity = {}
        mws_signals = {}

        for mws_id, mws_row in mws_data.items():
            row = dict(mws_row)

            village_ids = row.get("mws_intersect_villages", [])
            valid_villages = []

            for village_id in village_ids:
                village = village_data.get(str(village_id))

                if not village:
                    continue

                try:
                    population = float(
                        village.get("total_population", 0)
                    )
                    sc_st_percent = float(
                        village.get("percent_sc_st_population", -9999)
                    )
                    literacy = float(
                        village.get("literacy_level", -9999)
                    )

                    if (
                        population > 0
                        and sc_st_percent != -9999
                        and literacy != -9999
                    ):
                        valid_villages.append(
                            (population, sc_st_percent, literacy)
                        )

                except (TypeError, ValueError):
                    continue

            total_pop = sum(
                population
                for population, _, _ in valid_villages
            )

            if total_pop > 0:
                row["st_sc_percent"] = sum(
                    population * sc_st_percent
                    for population, sc_st_percent, _ in valid_villages
                ) / total_pop

                row["literacy_rate"] = sum(
                    population * literacy
                    for population, _, literacy in valid_villages
                ) / total_pop
            else:
                row["st_sc_percent"] = -9999
                row["literacy_rate"] = -9999

            trigger, intensity = evaluate_pattern(
                caste_pattern, row
            )

            mws_pattern[mws_id] = trigger
            mws_intensity[mws_id] = intensity
            mws_signals[mws_id] = _get_active_signals(caste_pattern, row)

        # --------------------------------------------------
        # 5. Pattern description and conditions
        # --------------------------------------------------
        conditions = [
            f"{_format_signal_num(signal.get('id'))}. {signal.get('description') or signal.get('template')}"
            for signal in caste_pattern.get("Signals", [])
            if signal.get("description") or signal.get("template")
        ]

        description = _format_pattern_description(caste_pattern.get("Comment", ""))

        # --------------------------------------------------
        # 6. Final response
        # --------------------------------------------------
        result = {
            "village_pattern": village_pattern,
            "village_intensity": village_intensity,
            "total_population": round(total_population, 0),
            "total_villages": len(matched_villages),
            "mws_pattern": mws_pattern,
            "mws_intensity": mws_intensity,
            "mws_signals": mws_signals,
            "conditions": conditions,
            "description": description,
        }

        return result, caste_pie_chart

    except Exception as e:
        logger.exception(
            "Not able to generate Socio Caste Data for %s district, %s block: %s",
            district,
            block,
            e,
        )

        return {
            "village_pattern": {},
            "village_intensity": {},
            "total_population": 0,
            "total_villages": 0,
            "mws_pattern": {},
            "mws_intensity": {},
            "conditions": [],
            "description": "",
        }, {"labels": [], "values": []}

def get_water_security_safety_domestic_use_data(
    state, district, block, kyl_mws_data=None
):
    block_patterns = load_block_patterns()

    health_patterns = (
        block_patterns.get("Production_system", {})
        .get("Socio_economic", {})
        .get("observed_stresses", {})
        .get("Health", [])
    )

    pattern = next(
        (
            p for p in health_patterns
            if p.get("Name") == "water_security_safety_domestic_use"
        ),
        None
    )

    if not pattern:
        logger.warning("Health pattern not found")
        return {}

    mws_data = (
        kyl_mws_data
        if kyl_mws_data is not None
        else load_kyl_filter_data(state, district, block)
    )

    mws_pattern = {}
    mws_intensity = {}
    mws_signals = {}

    for mws_id, row in mws_data.items():
        row = row.copy()

        terrain_id = row.get("terrainCluster_ID")

        if terrain_id == 1:
            row["terrain_cluster"] = "plain"
        elif terrain_id == 3:
            row["terrain_cluster"] = "non_plain"

        triggered, intensity = evaluate_pattern(pattern, row)

        mws_pattern[mws_id] = triggered
        mws_intensity[mws_id] = intensity
        mws_signals[mws_id] = _get_active_signals(pattern, row)

    conditions = [
        f"{_format_signal_num(signal.get('id'))}. {signal.get('description') or signal.get('template')}"
        for signal in pattern.get("Signals", [])
        if signal.get("description") or signal.get("template")
    ]

    description = _format_pattern_description(pattern.get("Comment", ""))

    return {
        "mws_pattern": mws_pattern,
        "mws_intensity": mws_intensity,
        "mws_signals": mws_signals,
        "total_mws": len(mws_data),
        "matched_mws": sum(mws_pattern.values()),
        "conditions": conditions,
        "description": description,
    }
    
def get_socio_economic_nrega_data(state, district, block):
    try:
        file_path = (
            DATA_DIR_TEMP
            + state.upper()
            + "/"
            + district.upper()
            + "/"
            + district.lower()
            + "_"
            + block.lower()
            + ".xlsx"
        )

        df_nrega = read_sheet(file_path, "nrega_annual")
        df_mws_villages = read_sheet(file_path, "mws_intersect_villages")
        df_social = read_sheet(file_path, "social_economic_indicator")

        ci_columns = [
            col for col in df_nrega.columns if col.startswith("Community assets_count")
        ]

        start_year = 2005
        end_year = start_year + len(ci_columns) - 1
        year_range = f"{start_year}-{end_year}"

        print("nrega ---year", year_range)

        village_pattern = {}
        village_intensity = {}

        # Initialize all village IDs with False and 0 intensity
        for village_id in df_social["village_id"]:
            village_pattern[village_id] = False
            village_intensity[village_id] = 0.0

        base_columns = [
            "Soil and water conservation_count_",
            "Land restoration_count_",
            "Plantations_count_",
            "Irrigation on farms_count_",
            "Other farm works_count_",
            "Off-farm livelihood assets_count_",
            "Community assets_count_",
        ]

        # Single indicator (Type 8): Total NREGA works < 100
        # Since there's only one indicator, weight is 1.0
        matched_mws_uids = set()

        for index, row in df_nrega.iterrows():
            uid = row["mws_id"]

            grand_total = 0.0

            # For each base column, find all year columns and sum
            for base_col in base_columns:
                # Find all columns that start with this base name
                matching_cols = [
                    col for col in df_nrega.columns if col.startswith(base_col)
                ]

                for col in matching_cols:
                    val = row[col]
                    if pd.notna(val):
                        grand_total += float(val)

            # Check if grand_total < 100 (comp_type 4 = Less than)
            if grand_total < 100:
                matched_mws_uids.add(uid)

        # Map MWS to villages and set village intensity
        matched_villages = set()

        for index, row in df_mws_villages.iterrows():
            mws_uid = row["MWS UID"]

            if mws_uid in matched_mws_uids:
                village_ids = row["Village IDs"]

                if pd.notna(village_ids):
                    try:
                        if isinstance(village_ids, str):
                            import ast
                            import json

                            try:
                                village_list = ast.literal_eval(village_ids)
                            except:
                                try:
                                    village_list = json.loads(village_ids)
                                except:
                                    village_list = [
                                        v.strip() for v in village_ids.split(",")
                                    ]
                        elif isinstance(village_ids, (list, tuple)):
                            village_list = list(village_ids)
                        else:
                            village_list = [village_ids]

                        # Add villages to matched set and update intensity
                        for village_id in village_list:
                            matched_villages.add(village_id)
                            if village_id in village_intensity:
                                village_intensity[village_id] = 1.0
                                village_pattern[village_id] = True

                    except Exception as e:
                        continue

        # Calculate totals for each NREGA work type for pie chart (using matched MWS)
        nrega_totals = {
            "Soil and Water Conservation": 0,
            "Land Restoration": 0,
            "Plantations": 0,
            "Irrigation on Farms": 0,
            "Other Farm Works": 0,
            "Off-farm Livelihood Assets": 0,
            "Community Assets": 0,
        }

        base_to_label = {
            "Soil and water conservation_count_": "Soil and Water Conservation",
            "Land restoration_count_": "Land Restoration",
            "Plantations_count_": "Plantations",
            "Irrigation on farms_count_": "Irrigation on Farms",
            "Other farm works_count_": "Other Farm Works",
            "Off-farm livelihood assets_count_": "Off-farm Livelihood Assets",
            "Community assets_count_": "Community Assets",
        }

        for index, row in df_nrega.iterrows():
            uid = row["mws_id"]

            if uid in matched_mws_uids:
                for base_col, label in base_to_label.items():
                    # Find all columns that start with this base name
                    matching_cols = [
                        col for col in df_nrega.columns if col.startswith(base_col)
                    ]

                    for col in matching_cols:
                        val = row[col]
                        if pd.notna(val):
                            nrega_totals[label] += float(val)

        # Prepare pie chart data
        nrega_pie_chart = {
            "labels": list(nrega_totals.keys()),
            "values": [round(v, 0) for v in nrega_totals.values()],
        }

        # Calculate total number of ALL villages from nrega_assets_village sheet
        # total_all_villages = df_nrega_assets["vill_name"].unique()
        total_all_villages = len(df_social["village_id"].unique())

        result = {
            "village_pattern": village_pattern,
            "village_intensity": village_intensity,
            "total_villages": len(matched_villages),
            "total_all_villages": total_all_villages,
            "year_range": year_range,
        }

        return result, nrega_pie_chart

    except Exception as e:
        logger.info(
            "Not able to access excel for %s district, %s block for NREGA Data: %s",
            district,
            block,
            e,
        )

        return {
            "village_pattern": {},
            "village_intensity": {},
            "total_villages": 0,
            "total_all_villages": 0,
            "year_range": "",
        }, {"labels": [], "values": []}


# def get_fishery_water_potential_data(state, district, block):
#     try:
#         file_path = (
#             DATA_DIR_TEMP
#             + state.upper()
#             + "/"
#             + district.upper()
#             + "/"
#             + district.lower()
#             + "_"
#             + block.lower()
#             + ".xlsx"
#         )

#         df_area = read_sheet(file_path, "croppingIntensity_annual")
#         df_water = read_sheet(file_path, "surfaceWaterBodies_annual")

#         ci_columns = [
#             col for col in df_area.columns if col.startswith("cropping_intensity_")
#         ]

#         start_year = 2017
#         end_year = start_year + len(ci_columns) - 1
#         year_range = f"{start_year}-{end_year}"

#         mws_pattern = {}
#         mws_intensity = {}

#         for uid in df_area["UID"]:
#             mws_pattern[uid] = False
#             mws_intensity[uid] = 0.0

#         indicator_weights = {"indicator1": 0.34, "indicator2": 0.33, "indicator3": 0.33}

#         # Find all years from total_area_in_ha_ columns
#         total_cols = [
#             col for col in df_water.columns if col.startswith("total_area_in_ha_")
#         ]
#         years = []
#         for col in total_cols:
#             year = col.replace("total_area_in_ha_", "")
#             if year:
#                 years.append(year)

#         years_sorted = sorted(years)
#         percentage_threshold = 30.0

#         indicator1_uids = set()

#         for index, row in df_water.iterrows():
#             uid = row["UID"]
#             yearly_percentages = []

#             for year in years_sorted:
#                 total_col = f"total_area_in_ha_{year}"
#                 rabi_col = f"rabi_area_in_ha_{year}"

#                 if total_col in df_water.columns and rabi_col in df_water.columns:
#                     total_val = row[total_col]
#                     rabi_val = row[rabi_col]

#                     if pd.notna(total_val) and pd.notna(rabi_val) and total_val > 0:
#                         year_percentage = (float(rabi_val) / float(total_val)) * 100
#                         yearly_percentages.append(year_percentage)

#             if len(yearly_percentages) > 0:
#                 avg_percentage = sum(yearly_percentages) / len(yearly_percentages)

#                 if avg_percentage > percentage_threshold:
#                     indicator1_uids.add(uid)

#         indicator2_uids = set()

#         for index, row in df_water.iterrows():
#             uid = row["UID"]
#             yearly_percentages = []

#             for year in years_sorted:
#                 total_col = f"total_area_in_ha_{year}"
#                 zaid_col = f"zaid_area_in_ha_{year}"

#                 if total_col in df_water.columns and zaid_col in df_water.columns:
#                     total_val = row[total_col]
#                     zaid_val = row[zaid_col]

#                     if pd.notna(total_val) and pd.notna(zaid_val) and total_val > 0:
#                         year_percentage = (float(zaid_val) / float(total_val)) * 100
#                         yearly_percentages.append(year_percentage)

#             if len(yearly_percentages) > 0:
#                 avg_percentage = sum(yearly_percentages) / len(yearly_percentages)

#                 if avg_percentage > percentage_threshold:
#                     indicator2_uids.add(uid)

#         indicator3_uids = set()

#         total_cols = [
#             col for col in df_water.columns if col.startswith("total_area_in_ha_")
#         ]
#         total_cols.sort()

#         for index, row in df_water.iterrows():
#             uid = row["UID"]

#             values = []
#             for col in total_cols:
#                 val = row[col]
#                 if pd.notna(val):
#                     values.append(float(val))

#             if len(values) >= 3:
#                 try:
#                     mk_result = mk.original_test(values)

#                     if mk_result.trend != "decreasing":
#                         indicator3_uids.add(uid)
#                 except Exception as e:
#                     indicator3_uids.add(uid)
#             else:
#                 indicator3_uids.add(uid)

#         # Calculate intensity for each MWS
#         for uid in mws_intensity.keys():
#             intensity = 0.0

#             if uid in indicator1_uids:
#                 intensity += indicator_weights["indicator1"]

#             if uid in indicator2_uids:
#                 intensity += indicator_weights["indicator2"]

#             if uid in indicator3_uids:
#                 intensity += indicator_weights["indicator3"]

#             mws_intensity[uid] = round(intensity, 2)

#             if intensity >= 1.0:
#                 mws_pattern[uid] = True

#         matched_uids = indicator1_uids.intersection(indicator2_uids).intersection(
#             indicator3_uids
#         )

#         # Calculate total area of ALL MWS
#         total_all_area = float(df_area["sum_area_in_ha"].sum())

#         # Calculate total area of matched MWS
#         total_matched_area = 0.0
#         for index, row in df_area.iterrows():
#             uid = row["UID"]
#             if uid in matched_uids:
#                 area = row["sum_area_in_ha"]
#                 if pd.notna(area):
#                     total_matched_area += float(area)

#         # Calculate percentage
#         if total_all_area > 0:
#             area_percentage = round((total_matched_area / total_all_area) * 100, 2)
#         else:
#             area_percentage = 0.0

#         # Calculate total zaid area and total SWB area for matched UIDs (using latest year)
#         latest_year = years_sorted[-1] if years_sorted else None
#         total_zaid_area = 0.0
#         total_swb_area = 0.0

#         if latest_year:
#             zaid_col = f"zaid_area_in_ha_{latest_year}"
#             total_col = f"total_area_in_ha_{latest_year}"

#             for index, row in df_water.iterrows():
#                 uid = row["UID"]

#                 if uid in matched_uids:
#                     if zaid_col in df_water.columns:
#                         zaid_val = row[zaid_col]
#                         if pd.notna(zaid_val):
#                             total_zaid_area += float(zaid_val)

#                     if total_col in df_water.columns:
#                         total_val = row[total_col]
#                         if pd.notna(total_val):
#                             total_swb_area += float(total_val)

#         seasonal_timeline = {"kharif": {}, "rabi": {}, "zaid": {}}

#         for year in years_sorted:
#             kharif_numerator = 0.0
#             rabi_numerator = 0.0
#             zaid_numerator = 0.0
#             denominator = 0.0

#             for index, row in df_water.iterrows():
#                 uid = row["UID"]

#                 # Only include matched UIDs
#                 if uid in matched_uids:
#                     total_col = f"total_area_in_ha_{year}"
#                     kharif_col = f"kharif_area_in_ha_{year}"
#                     rabi_col = f"rabi_area_in_ha_{year}"
#                     zaid_col = f"zaid_area_in_ha_{year}"

#                     if (
#                         total_col in df_water.columns
#                         and kharif_col in df_water.columns
#                         and rabi_col in df_water.columns
#                         and zaid_col in df_water.columns
#                     ):

#                         total_val = row[total_col]
#                         kharif_val = row[kharif_col]
#                         rabi_val = row[rabi_col]
#                         zaid_val = row[zaid_col]

#                         if (
#                             pd.notna(total_val)
#                             and pd.notna(kharif_val)
#                             and pd.notna(rabi_val)
#                             and pd.notna(zaid_val)
#                             and total_val > 0
#                         ):

#                             total_area = float(total_val)

#                             # Calculate percentages for each season
#                             kharif_percentage = (float(kharif_val) / total_area) * 100
#                             rabi_percentage = (float(rabi_val) / total_area) * 100
#                             zaid_percentage = (float(zaid_val) / total_area) * 100

#                             # Weighted sum
#                             kharif_numerator += kharif_percentage * total_area
#                             rabi_numerator += rabi_percentage * total_area
#                             zaid_numerator += zaid_percentage * total_area
#                             denominator += total_area

#             if denominator > 0:
#                 seasonal_timeline["kharif"][year] = round(
#                     kharif_numerator / denominator, 2
#                 )
#                 seasonal_timeline["rabi"][year] = round(rabi_numerator / denominator, 2)
#                 seasonal_timeline["zaid"][year] = round(zaid_numerator / denominator, 2)
#             else:
#                 seasonal_timeline["kharif"][year] = 0.0
#                 seasonal_timeline["rabi"][year] = 0.0
#                 seasonal_timeline["zaid"][year] = 0.0

#         result = {
#             "mws_pattern": mws_pattern,
#             "mws_intensity": mws_intensity,
#             "total_area": area_percentage,
#             "total_zaid_area": round(total_zaid_area, 2),
#             "total_swb_area": round(total_swb_area, 2),
#             "year_range": year_range,
#         }

#         return result, seasonal_timeline

#     except Exception as e:
#         logger.info(
#             "Not able to access excel for %s district, %s block for Fishery Data: %s",
#             district,
#             block,
#             e,
#         )

#         return {
#             "mws_pattern": {},
#             "mws_intensity": {},
#             "total_area": 0.0,
#             "total_zaid_area": 0.0,
#             "total_swb_area": 0.0,
#         }, {"kharif": {}, "rabi": {}, "zaid": {}}




def get_fishery_water_potential_data(state, district, block, kyl_mws_data=None):
    try:
        block_patterns = load_block_patterns()

        # Find good_water_potential pattern
        def find_pattern(data, pattern_name):
            if isinstance(data, dict):
                if data.get("Name") == pattern_name:
                    return data

                for value in data.values():
                    result = find_pattern(value, pattern_name)
                    if result:
                        return result

            elif isinstance(data, list):
                for item in data:
                    result = find_pattern(item, pattern_name)
                    if result:
                        return result

            return None

        pattern = find_pattern(block_patterns, "good_water_potential")

        if pattern is None:
            raise ValueError(
                "good_water_potential pattern not found in block_patterns.json"
            )

        # Load MWS-level KYL data
        kyl_rows = (
            kyl_mws_data
            if kyl_mws_data is not None
            else load_kyl_filter_data(state, district, block)
        )

        max_intensity = (
            len(pattern.get("Intensity", {}).get("Intensity_Values", [])) or 1
        )

        mws_pattern = {}
        mws_intensity = {}
        mws_signals = {}
        matched_uids = []

        # Evaluate Fishery pattern for every MWS
        for uid, kyl_row in kyl_rows.items():
            trigger, intensity = evaluate_pattern(pattern, kyl_row)

            mws_pattern[uid] = trigger
            mws_intensity[uid] = (
                round(intensity / max_intensity, 2) if trigger else 0.0
            )
            mws_signals[uid] = _get_active_signals(pattern, kyl_row)

            if trigger:
                matched_uids.append(uid)

        # Conditions from pattern JSON
        conditions = [
            f"{_format_signal_num(signal.get('id'))}. {signal.get('description')}"
            for signal in pattern.get("Signals", [])
            if signal.get("description")
        ]

        # Description from pattern JSON
        description = _format_pattern_description(
            pattern.get("Comment", "")
        )

        # Calculate seasonal water availability
        # Only matched Fishery MWS are included
        seasonal_timeline = {
            "kharif": {},
            "rabi": {},
            "zaid": {},
        }

        years_set = set()

        for uid in matched_uids:
            kyl_row = kyl_rows.get(uid, {})
            seasonal_yearly = kyl_row.get("seasonal_water_yearly") or {}

            if isinstance(seasonal_yearly, dict):
                years_set.update(seasonal_yearly.keys())

        sorted_years = sorted(years_set)

        for year in sorted_years:
            kharif_total = 0.0
            rabi_total = 0.0
            zaid_total = 0.0
            total_water_area = 0.0

            for uid in matched_uids:
                kyl_row = kyl_rows.get(uid, {})
                seasonal_yearly = kyl_row.get("seasonal_water_yearly") or {}
                year_data = seasonal_yearly.get(year)

                if not isinstance(year_data, dict):
                    continue

                total_val = year_data.get("total")
                kharif_val = year_data.get("kharif")
                rabi_val = year_data.get("rabi")
                zaid_val = year_data.get("zaid")

                if (
                    total_val is not None
                    and kharif_val is not None
                    and rabi_val is not None
                    and zaid_val is not None
                    and float(total_val) > 0
                ):
                    total_water_area += float(total_val)
                    kharif_total += float(kharif_val)
                    rabi_total += float(rabi_val)
                    zaid_total += float(zaid_val)

            if total_water_area > 0:
                seasonal_timeline["kharif"][year] = round(
                    (kharif_total / total_water_area) * 100, 2
                )
                seasonal_timeline["rabi"][year] = round(
                    (rabi_total / total_water_area) * 100, 2
                )
                seasonal_timeline["zaid"][year] = round(
                    (zaid_total / total_water_area) * 100, 2
                )
            else:
                seasonal_timeline["kharif"][year] = 0.0
                seasonal_timeline["rabi"][year] = 0.0
                seasonal_timeline["zaid"][year] = 0.0

        # Latest year summary
        latest_year = sorted_years[-1] if sorted_years else None

        latest_zaid_area = 0.0
        latest_total_area = 0.0

        if latest_year:
            for uid in matched_uids:
                kyl_row = kyl_rows.get(uid, {})
                seasonal_yearly = kyl_row.get("seasonal_water_yearly") or {}
                year_data = seasonal_yearly.get(latest_year)

                if not isinstance(year_data, dict):
                    continue

                total_val = year_data.get("total")
                zaid_val = year_data.get("zaid")

                if total_val is not None:
                    latest_total_area += float(total_val)

                if zaid_val is not None:
                    latest_zaid_area += float(zaid_val)

        total_mws = len(kyl_rows)
        matched_mws = len(matched_uids)

        # Preserve existing result structure
        result = {
            "mws_pattern": mws_pattern,
            "mws_intensity": mws_intensity,
            "mws_signals": mws_signals,
            "total_area": (
                round((matched_mws / total_mws) * 100, 2)
                if total_mws else 0
            ),
            "total_zaid_area": round(latest_zaid_area, 2),
            "total_swb_area": round(latest_total_area, 2),
            "year_range": (
                f"{sorted_years[0]} to {sorted_years[-1]}"
                if sorted_years else None
            ),
            "total_mws": total_mws,
            "matched_mws": matched_mws,
            "conditions": conditions,
            "description": description,
        }

        logger.info(
            "Fishery water potential: %s/%s MWS matched for %s, %s, %s",
            matched_mws,
            total_mws,
            state,
            district,
            block,
        )

        return result, seasonal_timeline

    except Exception as e:
        logger.exception(
            "Error generating Fishery water potential data: %s", e
        )

        return {
            "mws_pattern": {},
            "mws_intensity": {},
            "total_area": 0,
            "total_zaid_area": 0,
            "total_swb_area": 0,
            "year_range": None,
            "total_mws": 0,
            "matched_mws": 0,
            "conditions": [],
            "description": "",
        }, {
            "kharif": {},
            "rabi": {},
            "zaid": {},
        }

# def get_agroforestry_transition_data(state, district, block):
#     try:
#         file_path = (
#             DATA_DIR_TEMP
#             + state.upper()
#             + "/"
#             + district.upper()
#             + "/"
#             + district.lower()
#             + "_"
#             + block.lower()
#             + ".xlsx"
#         )

#         df_area = read_sheet(file_path, "croppingIntensity_annual")
#         df_cropIntensity = read_sheet(file_path, "change_detection_cropintensity")
#         df_degrade = read_sheet(file_path, "change_detection_degradation")

#         mws_pattern = {}
#         mws_intensity = {}

#         # Initialize all UIDs with False and 0 intensity
#         for uid in df_area["UID"]:
#             mws_pattern[uid] = False
#             mws_intensity[uid] = 0.0

#         # Define weights for each indicator
#         indicator_weights = {"indicator1": 0.5, "indicator2": 0.5}

#         indicator1_uids = set()

#         for index, row in df_degrade.iterrows():
#             uid = row["UID"]

#             barren_val = row["farm_to_barren_area_in_ha"]
#             scrub_val = row["farm_to_scrub_land_area_in_ha"]

#             if pd.notna(barren_val) and pd.notna(scrub_val):
#                 total_sum = float(barren_val) + float(scrub_val)

#                 if total_sum > 30:
#                     indicator1_uids.add(uid)

#         indicator2_uids = set()

#         for index, row in df_cropIntensity.iterrows():
#             uid = row["UID"]
#             value = row["total_change_crop_intensity_area_in_ha"]

#             if pd.notna(value) and float(value) > 30:
#                 indicator2_uids.add(uid)

#         for uid in mws_intensity.keys():
#             intensity = 0.0

#             # Add weight if indicator 1 passed
#             if uid in indicator1_uids:
#                 intensity += indicator_weights["indicator1"]

#             # Add weight if indicator 2 passed
#             if uid in indicator2_uids:
#                 intensity += indicator_weights["indicator2"]

#             mws_intensity[uid] = round(intensity, 2)

#             # Mark as True if ALL indicators passed
#             if intensity >= 1.0:
#                 mws_pattern[uid] = True

#         matched_uids = indicator1_uids.intersection(indicator2_uids)

#         # Calculate total area of matched MWS
#         total_matched_area = 0.0
#         for index, row in df_area.iterrows():
#             uid = row["UID"]
#             if uid in matched_uids:
#                 area = row["sum_area_in_ha"]
#                 if pd.notna(area):
#                     total_matched_area += float(area)

#         # Initialize transition totals
#         total_double_to_single = 0.0
#         total_double_to_triple = 0.0
#         total_single_to_double = 0.0
#         total_single_to_triple = 0.0
#         total_triple_to_double = 0.0
#         total_triple_to_single = 0.0

#         # Also track "staying same" transitions
#         total_single_to_single = 0.0
#         total_double_to_double = 0.0
#         total_triple_to_triple = 0.0

#         for index, row in df_cropIntensity.iterrows():
#             uid = row["UID"]

#             if uid in matched_uids:
#                 # Get transition values
#                 double_to_single = row.get("double_to_single_area_in_ha")
#                 double_to_triple = row.get("double_to_triple_area_in_ha")
#                 single_to_double = row.get("single_to_double_area_in_ha")
#                 single_to_triple = row.get("single_to_triple_area_in_ha")
#                 triple_to_double = row.get("triple_to_double_area_in_ha")
#                 triple_to_single = row.get("triple_to_single_area_in_ha")

#                 # Get "staying same" values (if columns exist)
#                 single_to_single = row.get("single_to_single_area_in_ha", 0)
#                 double_to_double = row.get("double_to_double_area_in_ha", 0)
#                 triple_to_triple = row.get("triple_to_triple_area_in_ha", 0)

#                 # Sum up transitions
#                 if pd.notna(double_to_single):
#                     total_double_to_single += float(double_to_single)
#                 if pd.notna(double_to_triple):
#                     total_double_to_triple += float(double_to_triple)
#                 if pd.notna(single_to_double):
#                     total_single_to_double += float(single_to_double)
#                 if pd.notna(single_to_triple):
#                     total_single_to_triple += float(single_to_triple)
#                 if pd.notna(triple_to_double):
#                     total_triple_to_double += float(triple_to_double)
#                 if pd.notna(triple_to_single):
#                     total_triple_to_single += float(triple_to_single)

#                 # Sum "staying same"
#                 if pd.notna(single_to_single):
#                     total_single_to_single += float(single_to_single)
#                 if pd.notna(double_to_double):
#                     total_double_to_double += float(double_to_double)
#                 if pd.notna(triple_to_triple):
#                     total_triple_to_triple += float(triple_to_triple)

#         # Sankey 1: Single Cropping Transitions
#         single_sankey = {
#             "nodes": [
#                 {"name": "Single Cropping (Initial)"},
#                 {"name": "Single Cropping (Final)"},
#                 {"name": "Double Cropping (Final)"},
#                 {"name": "Triple Cropping (Final)"},
#             ],
#             "links": [
#                 {"source": 0, "target": 1, "value": round(total_single_to_single, 2)},
#                 {"source": 0, "target": 2, "value": round(total_single_to_double, 2)},
#                 {"source": 0, "target": 3, "value": round(total_single_to_triple, 2)},
#             ],
#         }

#         # Sankey 2: Double Cropping Transitions
#         double_sankey = {
#             "nodes": [
#                 {"name": "Double Cropping (Initial)"},
#                 {"name": "Single Cropping (Final)"},
#                 {"name": "Double Cropping (Final)"},
#                 {"name": "Triple Cropping (Final)"},
#             ],
#             "links": [
#                 {"source": 0, "target": 1, "value": round(total_double_to_single, 2)},
#                 {"source": 0, "target": 2, "value": round(total_double_to_double, 2)},
#                 {"source": 0, "target": 3, "value": round(total_double_to_triple, 2)},
#             ],
#         }

#         # Sankey 3: Triple Cropping Transitions
#         triple_sankey = {
#             "nodes": [
#                 {"name": "Triple Cropping (Initial)"},
#                 {"name": "Single Cropping (Final)"},
#                 {"name": "Double Cropping (Final)"},
#                 {"name": "Triple Cropping (Final)"},
#             ],
#             "links": [
#                 {"source": 0, "target": 1, "value": round(total_triple_to_single, 2)},
#                 {"source": 0, "target": 2, "value": round(total_triple_to_double, 2)},
#                 {"source": 0, "target": 3, "value": round(total_triple_to_triple, 2)},
#             ],
#         }

#         # Calculate total area of ALL MWS
#         total_all_area = float(df_area["sum_area_in_ha"].sum())

#         result = {
#             "mws_pattern": mws_pattern,
#             "mws_intensity": mws_intensity,
#             "total_area": total_matched_area,
#             "total_all_area": total_all_area,
#         }

#         agroforestry_sankey = {
#             "single": single_sankey,
#             "double": double_sankey,
#             "triple": triple_sankey,
#         }

#         return result, agroforestry_sankey

#     except Exception as e:
#         logger.info(
#             "Not able to access excel for %s district, %s block for Agroforestry Data: %s",
#             district,
#             block,
#             e,
#         )

#         return {
#             "mws_pattern": {},
#             "mws_intensity": {},
#             "total_area": 0.0,
#             "total_all_area": 0.0,
#         }, {
#             "single": {"nodes": [], "links": []},
#             "double": {"nodes": [], "links": []},
#             "triple": {"nodes": [], "links": []},
#         }


def get_agroforestry_transition_data(state, district, block, kyl_mws_data=None):
    try:
        # Find Agroforestry pattern from block_patterns.json
        block_patterns = load_block_patterns()

        def find_pattern(data, pattern_name):
            if isinstance(data, dict):
                if data.get("Name") == pattern_name:
                    return data

                for value in data.values():
                    result = find_pattern(value, pattern_name)
                    if result:
                        return result

            elif isinstance(data, list):
                for item in data:
                    result = find_pattern(item, pattern_name)
                    if result:
                        return result

            return None

        pattern = find_pattern(
            block_patterns,
            "transition_from_crops_to_agroforestry"
        )

        if pattern is None:
            raise ValueError(
                "transition_from_crops_to_agroforestry not found in block_patterns.json"
            )

        # Load MWS-level data (no Excel reads)
        mws_rows = (
            kyl_mws_data
            if kyl_mws_data is not None
            else load_kyl_filter_data(state, district, block)
        )

        if not mws_rows:
            raise ValueError(
                f"No MWS data found for {state}, {district}, {block}"
            )

        mws_pattern = {}
        mws_intensity = {}
        mws_signals = {}
        matched_uids = set()

        total_matched_area = 0.0
        total_all_area = 0.0

        # Sankey transition totals
        transition_totals = {
            "single_to_single_area_in_ha": 0.0,
            "single_to_double_area_in_ha": 0.0,
            "single_to_triple_area_in_ha": 0.0,
            "double_to_single_area_in_ha": 0.0,
            "double_to_double_area_in_ha": 0.0,
            "double_to_triple_area_in_ha": 0.0,
            "triple_to_single_area_in_ha": 0.0,
            "triple_to_double_area_in_ha": 0.0,
            "triple_to_triple_area_in_ha": 0.0,
        }

        # Evaluate pattern for every MWS
        for uid, original_row in mws_rows.items():

            # Work on a copy so the original MWS data remains unchanged
            mws_row = original_row.copy()

            # Map existing MWS variable names to the JSON signal keys
            if mws_row.get("trend_cropping_intensity") is None:
                mws_row["trend_cropping_intensity"] = mws_row.get(
                    "cropping_intensity_trend_value",
                    MISSING_VALUE
                )

            # MWS data currently stores this field as dist_to_coops
            if mws_row.get("dist_coops") is None:
                mws_row["dist_coops"] = mws_row.get(
                    "dist_to_coops",
                    MISSING_VALUE
                )

            # Support the FPO field when it becomes available
            if mws_row.get("dist_fpos") is None:
                mws_row["dist_fpos"] = mws_row.get(
                    "dist_to_fpos",
                    MISSING_VALUE
                )

            # Evaluate individual signals from JSON
            signal_results = {
                signal["id"]: evaluate_signal(signal, mws_row)
                for signal in pattern.get("Signals", [])
            }

            # Evaluate trigger expression from JSON
            trigger = bool(
                evaluate_node(
                    pattern["Trigger"],
                    signal_results
                )
            )

            # Calculate intensity using the JSON formula:
            # (sig_01 + sig_02) * (1 + sig_03 + sig_04 + sig_05)

            primary_signals = sum(
                1
                for signal_id in ["sig_01", "sig_02"]
                if signal_results.get(signal_id, False)
            )

            supporting_signals = sum(
                1
                for signal_id in ["sig_03", "sig_04", "sig_05"]
                if signal_results.get(signal_id, False)
            )

            intensity_count = primary_signals * (
                1 + supporting_signals
            )

            # Maximum possible intensity = 2 * (1 + 3) = 8
            intensity = round(intensity_count / 8, 2)

            mws_pattern[uid] = trigger
            mws_intensity[uid] = intensity
            mws_signals[uid] = [
                f"{_format_signal_num(signal.get('id'))}. {signal.get('description') or signal.get('template')}"
                for signal in pattern.get("Signals", [])
                if signal_results.get(signal.get("id"))
                and (signal.get("description") or signal.get("template"))
            ]

            if not trigger:
                continue

            matched_uids.add(uid)

            # Calculate matched and total MWS area from MWS data
            area = mws_row.get("cropping_area", 0)

            if pd.notna(area) and area != MISSING_VALUE:
                total_matched_area += float(area)

            # Sankey data from available MWS transition variables
            for key in transition_totals:
                value = mws_row.get(key, 0)

                if pd.notna(value) and value != MISSING_VALUE:
                    transition_totals[key] += float(value)

        # Calculate total area across all MWS
        for mws_row in mws_rows.values():
            area = mws_row.get("cropping_area", 0)

            if pd.notna(area) and area != MISSING_VALUE:
                total_all_area += float(area)

        # Conditions from pattern JSON
        conditions = [
            f"{_format_signal_num(signal.get('id'))}. {signal.get('description')}"
            for signal in pattern.get("Signals", [])
            if signal.get("description")
        ]

        # Description from pattern JSON
        description = _format_pattern_description(
            pattern.get("Comment", "")
        )

        # Sankey 1: Single Cropping Transitions
        single_sankey = {
            "nodes": [
                {"name": "Single Cropping (Initial)"},
                {"name": "Single Cropping (Final)"},
                {"name": "Double Cropping (Final)"},
                {"name": "Triple Cropping (Final)"},
            ],
            "links": [
                {
                    "source": 0,
                    "target": 1,
                    "value": round(
                        transition_totals["single_to_single_area_in_ha"], 2
                    ),
                },
                {
                    "source": 0,
                    "target": 2,
                    "value": round(
                        transition_totals["single_to_double_area_in_ha"], 2
                    ),
                },
                {
                    "source": 0,
                    "target": 3,
                    "value": round(
                        transition_totals["single_to_triple_area_in_ha"], 2
                    ),
                },
            ],
        }

        # Sankey 2: Double Cropping Transitions
        double_sankey = {
            "nodes": [
                {"name": "Double Cropping (Initial)"},
                {"name": "Single Cropping (Final)"},
                {"name": "Double Cropping (Final)"},
                {"name": "Triple Cropping (Final)"},
            ],
            "links": [
                {
                    "source": 0,
                    "target": 1,
                    "value": round(
                        transition_totals["double_to_single_area_in_ha"], 2
                    ),
                },
                {
                    "source": 0,
                    "target": 2,
                    "value": round(
                        transition_totals["double_to_double_area_in_ha"], 2
                    ),
                },
                {
                    "source": 0,
                    "target": 3,
                    "value": round(
                        transition_totals["double_to_triple_area_in_ha"], 2
                    ),
                },
            ],
        }

        # Sankey 3: Triple Cropping Transitions
        triple_sankey = {
            "nodes": [
                {"name": "Triple Cropping (Initial)"},
                {"name": "Single Cropping (Final)"},
                {"name": "Double Cropping (Final)"},
                {"name": "Triple Cropping (Final)"},
            ],
            "links": [
                {
                    "source": 0,
                    "target": 1,
                    "value": round(
                        transition_totals["triple_to_single_area_in_ha"], 2
                    ),
                },
                {
                    "source": 0,
                    "target": 2,
                    "value": round(
                        transition_totals["triple_to_double_area_in_ha"], 2
                    ),
                },
                {
                    "source": 0,
                    "target": 3,
                    "value": round(
                        transition_totals["triple_to_triple_area_in_ha"], 2
                    ),
                },
            ],
        }

        agroforestry_sankey = {
            "single": single_sankey,
            "double": double_sankey,
            "triple": triple_sankey,
        }

        result = {
            "mws_pattern": mws_pattern,
            "mws_intensity": mws_intensity,
            "mws_signals": mws_signals,
            "total_area": round(total_matched_area, 2),
            "total_all_area": round(total_all_area, 2),
            "total_mws": len(mws_rows),
            "matched_mws": len(matched_uids),
            "conditions": conditions,
            "description": description,
        }

        logger.info(
            "Agroforestry transition: %s/%s MWS matched for %s, %s, %s",
            len(matched_uids),
            len(mws_rows),
            state,
            district,
            block,
        )

        return result, agroforestry_sankey

    except Exception as e:
        logger.exception(
            "Error generating Agroforestry transition data for %s, %s, %s: %s",
            state,
            district,
            block,
            e,
        )

        return {
            "mws_pattern": {},
            "mws_intensity": {},
            "total_area": 0.0,
            "total_all_area": 0.0,
            "total_mws": 0,
            "matched_mws": 0,
            "conditions": [],
            "description": "",
        }, {
            "single": {"nodes": [], "links": []},
            "double": {"nodes": [], "links": []},
            "triple": {"nodes": [], "links": []},
        }


def get_tehsil_pattern_summary(mws_intensity_map):
    """
    mws_intensity_map: The dict returned by your first function {uid: count}
    block_patterns: The JSON/Dict containing the pattern definitions
    """
    # 1. Calculate Legend Basis (Min/Max)
    block_patterns = load_block_patterns()
    counts = mws_intensity_map.values()
    actual_max = max(counts) if counts else 0

    # 2. Get the list of ALL possible patterns from your JSON
    # This ensures the HTML knows what to look for
    all_pattern_names = []
    for category in block_patterns.values():
        for p in category:
            all_pattern_names.append(p.get("Name"))

    # 3. Filter for 'Active' patterns
    # (If any MWS has an intensity > 0, we consider the Tehsil to have active patterns)
    # Alternatively, you can return all_pattern_names to show a full checklist
    active_patterns = all_pattern_names if actual_max > 0 else []

    return active_patterns
