"""
Layers the backend computes from base layers for each watershed of a tehsil,
computed here for the AOI itself: the backend's own functions do the work,
given a one-row GeoDataFrame holding the AOI, so the method and the numbers
are the backend's. (computing/zoi_layers/zoi_local.py runs the cropping
intensity functions the same way over its waterbody rings.)

    cropping_intensity   computing/cropping_intensity/cropping_intensity_local.py
    zone_of_influence    computing/zoi_layers/zoi_local.py (zoi1 and zoi2)
    terrain_clusters     computing/terrain_descriptor/terrain_clusters_local.py
    terrain_lulc         computing/lulc_X_terrain/lulc_on_plain_cluster_local.py
                         and lulc_on_slope_cluster_local.py
    drainage_density     computing/misc/drainage_density_local_compute.py
    facility_distance    computing/misc/facilities (its classification and reads)
    change_detection     computing/change_detection/change_detection_local.py
                         (the rasters) and change_detection_vector_local.py
                         (the area of each change)
    tree_health          computing/tree_health/local/ccd_local.py and
                         canopy_height_local.py: the pan-India canopy density
                         or height kept on the year's LULC tree pixels
    tree_overall_change  computing/tree_health/local/overall_change_local.py:
                         the pan-India tree change, its deforestation and
                         afforestation taken from LULC change detection

cropping_intensity and change_detection (one change per dataset: aoi.change)
write tables/<dataset>.parquet, shown as the <dataset> sheet of the Excel
summary; zone_of_influence,
terrain_clusters, terrain_lulc, drainage_density and facility_distance write
vectors/<dataset>.gpkg (the rings; the AOI's outline; the nearest facility of
each type), the last two also a table (per stream order; per facility group),
shown like any vector layer; the tree steps write what raster_clip writes for
a categorical raster (the raster and its class areas), so their sheets are the
same as before.
"""

import os
import uuid

import geopandas as gpd
import numpy as np
import pandas as pd
import rasterio

from aoi import registry
from aoi.models import AoiFile, AoiStep
from aoi.steps import StepContext, StepResult
from aoi.steps.clip import _result, input_version


def aoi_frame(ctx: StepContext) -> gpd.GeoDataFrame:
    """The AOI as the one row the backend's per-watershed functions take."""
    return gpd.GeoDataFrame({"aoi": [ctx.aoi.uid]}, geometry=[ctx.geometry], crs="EPSG:4326")


def write_vector(ctx: StepContext, layer, frame: gpd.GeoDataFrame, stats: dict) -> tuple:
    """Write vectors/<layer id>.gpkg and record it: (aoi_file, item)."""
    renames = {c: f"source_{c}" for c in frame.columns if c.lower() == "fid"}  # GeoPackage's key
    frame = frame.rename(columns=renames)
    out = ctx.path("vectors", f"{layer.id}.gpkg")
    tmp = ctx.temp_path(out)
    frame.to_file(tmp, layer=layer.id, driver="GPKG", engine="pyogrio")
    os.replace(tmp, out)
    return ctx.record(out, layer.id, layer.id, AoiFile.Kind.VECTOR, None, {"corestack:stats": stats})


def write_table(ctx: StepContext, layer, name: str, table: pd.DataFrame, sheet: str | None = None) -> tuple:
    """Write tables/<name>.parquet and record it; the Excel names its sheet
    after the output's name: `sheet` if given, else `name`."""
    out = ctx.path("tables", f"{name}.parquet")
    tmp = ctx.temp_path(out)
    table.to_parquet(tmp, index=False)
    os.replace(tmp, out)
    aoi_file, item = ctx.record(out, layer.id, name, AoiFile.Kind.TABLE)
    output = {"name": sheet or name, "path": aoi_file.path, "role": "table", "rows": int(len(table))}
    return output, aoi_file, item


# --- Cropping intensity ---------------------------------------------------------

# (the backend's column, less its _<year>) per LULC class group, in hectares
CROP_AREAS = (
    "single_kharif_cropped_area",
    "single_non_kharif_cropped_area",
    "single_cropped_area",
    "doubly_cropped_area",
    "triply_cropped_area",
)


def crop_years(ctx: StepContext, every_from_2017: list):
    """(every, yearly, end) of the LULC files cropping intensity needs: every
    year from 2017 to the run's last (its denominator) and the run's years; or
    a StepResult saying why it cannot run."""
    from computing.cropping_intensity.cropping_intensity_local import INITIAL_YEAR

    missing = [f.name for f in every_from_2017 if not f.exists]
    if missing:
        return StepResult(
            state=AoiStep.State.FAILED,
            message=f"LULC files missing: {', '.join(missing)}. Cropping intensity needs every year "
                    f"from {INITIAL_YEAR}: its denominator is the area cropped in any of them.",
        )
    start = max(ctx.run.start_year or INITIAL_YEAR, INITIAL_YEAR)
    yearly = [f for f in every_from_2017 if f.year >= start]
    if not yearly:
        return StepResult(state=AoiStep.State.SKIPPED, message="No LULC year in the run's years")
    end = yearly[-1].year
    return [f for f in every_from_2017 if f.year <= end], yearly, end


def add_crop_intensity(frame: gpd.GeoDataFrame, every: list, yearly: list) -> gpd.GeoDataFrame:
    """The backend's cropping intensity columns for each row of frame
    (computing/cropping_intensity/cropping_intensity_local.py)."""
    from computing.cropping_intensity.cropping_intensity_local import (
        _compute_cropping_intensity_columns,
        _compute_total_croppable_area,
        _compute_yearly_area_columns,
    )

    start, end = yearly[0].year, yearly[-1].year
    frame = _compute_yearly_area_columns(frame, [str(f.path) for f in yearly], start)
    frame = _compute_total_croppable_area(frame, [str(f.path) for f in every], end)
    return _compute_cropping_intensity_columns(frame, start, end)


def cropping_intensity(ctx: StepContext, layer) -> StepResult:
    """Per year: the area single cropped in kharif (LULC 8) and out of it (9),
    double (10) and triple (11) cropped, and the cropping intensity,
    (single + 2 x double + 3 x triple) / the area cropped in any year from 2017
    to the run's last year, as the tehsil layer has them."""
    from computing.cropping_intensity.cropping_intensity_local import INITIAL_YEAR

    years = crop_years(ctx, layer.input_files(INITIAL_YEAR, ctx.run.end_year))
    if isinstance(years, StepResult):
        return years
    every, yearly, end = years
    versions = {f.name: input_version(f.path) for f in every}

    ctx.check_cancelled()
    frame = add_crop_intensity(aoi_frame(ctx), every, yearly)

    row = frame.iloc[0]
    ever = float(row[f"total_cropable_area_ever_hydroyear_{INITIAL_YEAR}_{end}"])
    records = []
    for f in yearly:
        y = f.year
        record = {"year": f"{y}-{y + 1}"}
        for name in CROP_AREAS:
            record[f"{name}_ha"] = round(float(row[f"{name}_{y}"]), 4)
        record["total_cropable_area_ever_ha"] = round(ever, 4)
        record["cropping_intensity"] = round(float(row[f"cropping_intensity_{y}"]), 4)
        records.append(record)
    output, aoi_file, item = write_table(ctx, layer, layer.id, pd.DataFrame.from_records(records))

    span = f"{INITIAL_YEAR}-{end + 1}"
    message = f"total_cropable_area_ever_ha: the area cropped in any year {span}"
    if ever <= 0:
        message = f"No cropped land in the AOI in any year {span}: cropping intensity is 0"
    return StepResult(
        state=AoiStep.State.SUCCESS,
        message=message,
        summary={"outputs": [output], "inputs": versions, "years": [yearly[0].year, end],
                 "ever_cropped_years": span},
        files=[aoi_file],
        stac_items=[item],
    )


# --- Zone of influence -----------------------------------------------------------

def zone_of_influence(ctx: StepContext, layer) -> StepResult:
    """The local part of the backend's ZOI (computing/zoi_layers/zoi_local.py:
    zoi1 rings and zoi2 cropping intensity; zoi3 NDVI is left out) for each
    waterbody that touches the AOI. A ring is a circle round the whole
    waterbody's centroid, its radius set by the waterbody's area
    (build_zoi_rings); only the part of it inside the AOI is kept, and the
    cropping intensity is of that part."""
    from pyproj import Geod

    from computing.cropping_intensity.cropping_intensity_local import INITIAL_YEAR
    from computing.zoi_layers.zoi_local import build_zoi_rings

    (source,) = layer.input_files()
    if not source.exists:
        return _result(layer, [], [source.name], [], {})
    lulc = [registry.base_input(layer.options["lulc"], y) for y in registry._years(layer.options["lulc_years"])]
    years = crop_years(ctx, [f for f in lulc if f.year >= INITIAL_YEAR
                             and (not ctx.run.end_year or f.year <= ctx.run.end_year)])
    if isinstance(years, StepResult):
        return years
    every, yearly, end = years
    path = source.readable_path()
    versions = {source.name: input_version(path), **{f.name: input_version(f.path) for f in every}}

    ctx.check_cancelled()
    info = pyogrio_info(path)
    bbox = tuple(gpd.GeoSeries([ctx.geometry], crs="EPSG:4326").to_crs(info).total_bounds)
    waterbodies = gpd.read_file(path, bbox=bbox, engine="pyogrio")
    if waterbodies.crs is None:
        waterbodies = waterbodies.set_crs(info)
    waterbodies = waterbodies.to_crs("EPSG:4326")
    waterbodies = waterbodies[waterbodies.geometry.notna() & ~waterbodies.geometry.is_empty]
    waterbodies = waterbodies[waterbodies.intersects(ctx.geometry)].reset_index(drop=True)
    if waterbodies.empty:
        return StepResult(state=AoiStep.State.SKIPPED, message="No waterbody touches the AOI",
                          summary={"inputs": versions})

    rings = build_zoi_rings(waterbodies)
    rings["geometry"] = [_polygonal(g) for g in rings.geometry.intersection(ctx.geometry)]
    rings = rings[~rings.geometry.is_empty].reset_index(drop=True)
    geod = Geod(ellps="WGS84")
    position = list(rings.columns).index("zoi_area") + 1
    rings.insert(position, "zoi_area_in_aoi_ha",
                 [round(abs(geod.geometry_area_perimeter(g)[0]) / 1e4, 4) for g in rings.geometry])
    ctx.check_cancelled()
    rings = add_crop_intensity(rings, every, yearly)

    stats = {"features": int(len(rings)), "area_ha": round(float(rings["zoi_area_in_aoi_ha"].sum()), 4)}
    aoi_file, item = write_vector(ctx, layer, rings, stats)
    crossing = int((~waterbodies.within(ctx.geometry)).sum())
    notes = [f"{len(rings)} waterbodies; rings cut to the AOI",
             f"total_cropable_area_ever_hydroyear_{INITIAL_YEAR}_{end}: the ring's area cropped in any "
             f"year {INITIAL_YEAR}-{end + 1}"]
    if crossing:
        notes.insert(1, f"{crossing} cross the AOI's edge: their rings are centred on the whole waterbody")
    return StepResult(
        state=AoiStep.State.SUCCESS,
        message="; ".join(notes),
        summary={"outputs": [{"name": layer.id, "path": aoi_file.path, **stats}], "inputs": versions,
                 "years": [yearly[0].year, end]},
        files=[aoi_file],
        stac_items=[item],
    )


# --- Terrain clusters ------------------------------------------------------------

# The backend's names for the clusters (stats_generator/utils.py,
# create_excel_for_terrain).
TERRAIN_CLUSTER_NAMES = {
    0: "Broad Sloppy and Hilly",
    1: "Mostly Plains",
    2: "Mostly Hills and Valleys",
    3: "Broad Plains and Slopes",
}


def terrain_clusters(ctx: StepContext, layer) -> StepResult:
    """The backend's terrain cluster (computing/terrain_descriptor/
    terrain_clusters_local.py) of the AOI as a whole: the percent of its land
    in each landform group of the terrain raster (plain, valley, hill slopes,
    ridge, slopy) and the nearest of the backend's four cluster centres."""
    from computing.local_compute_helper import (
        MIN_WATERSHED_AREA_HA,
        compute_terrain_properties_for_watersheds,
    )

    (source,) = layer.input_files()
    if not source.exists:
        return _result(layer, [], [source.name], [], {})
    versions = {source.name: input_version(source.path)}

    ctx.check_cancelled()
    frame = aoi_frame(ctx)
    area_ha = round(float(ctx.aoi.area_sqkm) * 100, 4)
    frame["area_in_ha"] = area_ha
    frame = compute_terrain_properties_for_watersheds(frame, str(source.path))
    cluster = int(frame["terrainClusters"].iloc[0])
    if cluster < 0:
        return StepResult(state=AoiStep.State.SKIPPED, message="No terrain data over the AOI",
                          summary={"inputs": versions})
    name = TERRAIN_CLUSTER_NAMES[cluster]
    frame.insert(list(frame.columns).index("terrainClusters") + 1, "terrain_description", name)

    stats = {"features": 1, "terrain_cluster": cluster, "terrain_description": name}
    aoi_file, item = write_vector(ctx, layer, frame, stats)
    message = f"{name} (cluster {cluster})"
    if area_ha <= MIN_WATERSHED_AREA_HA:
        message += (f"; the AOI is {area_ha:.0f} ha: the clusters describe areas of over "
                    f"{MIN_WATERSHED_AREA_HA:.0f} ha (watersheds, mostly 540-2,500 ha), so for a smaller "
                    "area the name says less than its land percentages")
    return StepResult(
        state=AoiStep.State.SUCCESS,
        message=message,
        summary={"outputs": [{"name": layer.id, "path": aoi_file.path, **stats}], "inputs": versions},
        files=[aoi_file],
        stac_items=[item],
    )


# --- Drainage density ----------------------------------------------------------------

def drainage_density(ctx: StepContext, layer) -> StepResult:
    """The backend's drainage density (computing/misc/drainage_density_local_compute.py,
    _compute_drainage_density) of the AOI: the drainage lines cut to the AOI,
    their km per km2 of the AOI (drainage_density_std), and the sum over
    stream orders 1-11 of each order's km per km2 x its weight (60/385 for
    order 1 down to 10/385) x 100 (drainage_density_weighted). A table gives
    the same per stream order.

    One difference, chosen by the user on 2026-12-22: the lengths are true
    (geodesic, WGS84) lengths. The backend measures them in EPSG:7755, which is
    exact only along 12.5 N and 35.2 N: up to 1.95% short near 24 N and 1.8%
    long at 8 N."""
    from pyproj import Geod

    from computing.misc.drainage_density_local_compute import INFLUENCE_FACTORS

    (source,) = layer.input_files()
    if not source.exists:
        return _result(layer, [], [source.name], [], {})
    path = source.readable_path()
    versions = {source.name: input_version(path)}

    ctx.check_cancelled()
    crs = pyogrio_info(path)
    bbox = tuple(gpd.GeoSeries([ctx.geometry], crs="EPSG:4326").to_crs(crs).total_bounds)
    lines = gpd.read_file(path, bbox=bbox, engine="pyogrio")
    if lines.crs is None:
        lines = lines.set_crs(crs)
    lines = gpd.clip(lines.to_crs("EPSG:4326"), ctx.geometry)
    geod = Geod(ellps="WGS84")
    area_ha = round(float(ctx.aoi.area_sqkm) * 100, 4)
    area_km2 = area_ha / 100
    lengths = [sum(geod.geometry_length(g) for g in lines.geometry[lines["ORDER"] == order]) / 1000
               for order in range(1, len(INFLUENCE_FACTORS) + 1)]
    densities = [length * factor * 100 / area_km2 for length, factor in zip(lengths, INFLUENCE_FACTORS)]
    frame = aoi_frame(ctx)
    frame["area_in_ha"] = area_ha
    # The backend's columns, as it writes them.
    frame["drainage_density_std"] = float(sum(lengths)) / area_km2
    frame["drainage_density_weighted"] = float(sum(densities))
    frame["drainage_density_stream"] = str([float(v) for v in densities])
    frame["stream_length_km"] = str([float(v) for v in lengths])

    row = frame.iloc[0]
    table = pd.DataFrame({
        "stream_order": range(1, len(lengths) + 1),
        "length_km": [round(v, 4) for v in lengths],
        "weight": [round(f, 6) for f in INFLUENCE_FACTORS],
        "weighted_density": [round(v, 4) for v in densities],
    })
    output, table_file, table_item = write_table(ctx, layer, f"{layer.id}_by_order", table)
    stats = {"features": 1, "drainage_density_std": round(float(row["drainage_density_std"]), 4),
             "drainage_density_weighted": round(float(row["drainage_density_weighted"]), 4)}
    aoi_file, item = write_vector(ctx, layer, frame, stats)
    total = sum(lengths)
    message = (f"{total:.2f} km of drainage lines in the AOI's {area_ha / 100:.2f} km2: "
               f"{stats['drainage_density_std']:.2f} km per km2; true lengths, where the backend's "
               "EPSG:7755 lengths are up to 2% off")
    if total == 0:
        message = "No drainage line in the AOI: drainage density 0"
    return StepResult(
        state=AoiStep.State.SUCCESS,
        message=message,
        summary={"outputs": [{"name": layer.id, "path": aoi_file.path, **stats}, output], "inputs": versions},
        files=[aoi_file, table_file],
        stac_items=[item, table_item],
    )


# --- Distance to facilities --------------------------------------------------------

FACILITY_SEARCH_DEGREES = 0.25  # the backend's base_expansion_degrees
FACILITY_SUPPLEMENTAL_DEGREES = 2.0  # the backend's widest search
FACILITY_SEARCH_MAX_DEGREES = 40.0  # all of India
FACILITY_COLUMNS = ("facility_uid", "facility_name", "facility_code", "class_l4_facility_subtype",
                    "urban_rural", "pincode", "latitude", "longitude")


def facility_distance(ctx: StepContext, layer) -> StepResult:
    """Distance from the AOI to the nearest facility of each of the backend's
    25 facility types (computing/misc/facilities: its classification and its
    reads of cs_pan_india_facilities.gpkg), and of its 11 groups by its rules:
    the farthest member of a bundle (max), the nearest of alternatives (min),
    or the one type (direct). The backend measures from a point inside each
    village; here (user 2026-12-22, option 2) the distance is from the AOI's
    edge, 0 for a facility inside it, and a true (geodesic) length. The search
    widens until no facility outside it could be nearer, where the backend
    stops at 2 degrees."""
    import math

    import shapely
    from pyproj import CRS, Geod, Transformer
    from shapely.ops import transform

    from computing.misc.facilities.pipeline import (
        CONFIG_PATH,
        _classification,
        _l2_output_column,
        _read_facilities_bbox,
        _taxonomy,
    )
    from utilities.pipelines.schema import load_config

    (source,) = layer.input_files()
    if not source.exists:
        return _result(layer, [], [source.name], [], {})
    versions = {source.name: input_version(source.path)}
    config = load_config(CONFIG_PATH)
    config["sources"] = {**config["sources"], "facilities_gpkg": str(source.path),
                         "facilities_layer": source.layer or "facilities"}
    taxonomy = _taxonomy(config)
    classification = _classification(config)

    aoi = ctx.geometry
    centre = aoi.centroid
    local = CRS.from_proj4(f"+proj=aeqd +lat_0={centre.y} +lon_0={centre.x} +datum=WGS84 +units=m")
    to_local = Transformer.from_crs("EPSG:4326", local, always_xy=True)
    to_geo = Transformer.from_crs(local, "EPSG:4326", always_xy=True)
    aoi_local = transform(to_local.transform, aoi)
    geod = Geod(ellps="WGS84")
    bbox = tuple(float(v) for v in aoi.bounds)

    def edge_km(lon, lat):
        """Geodesic km from the AOI's edge to each point, 0 inside it."""
        inside = shapely.intersects(aoi, shapely.points(lon, lat))
        x, y = to_local.transform(lon, lat)
        start = shapely.get_point(shapely.shortest_line(aoi_local, shapely.points(x, y)), 0)
        slon, slat = to_geo.transform(shapely.get_x(start), shapely.get_y(start))
        _, _, metres = geod.inv(slon, slat, lon, lat)
        return np.where(inside, 0.0, np.asarray(metres) / 1000)

    def clearance_km(e):
        """The least distance from the AOI to a point outside its bbox grown by e degrees."""
        far = min(89.0, max(abs(bbox[1] - e), abs(bbox[3] + e)))
        return 0.98 * e * min(110.57, 111.32 * math.cos(math.radians(far)))

    classes, beyond = [], []
    for tax in taxonomy.itertuples(index=False):
        ctx.check_cancelled()
        name = str(tax.class_l3_facility_class)
        e, found, distances = FACILITY_SEARCH_DEGREES, None, None
        while True:
            found = _read_facilities_bbox(config, bbox, class_l3_values=[name], expansion_degrees=e)
            if not found.empty:
                distances = edge_km(found["longitude"].to_numpy(float), found["latitude"].to_numpy(float))
                if distances.min() <= clearance_km(e):
                    break
            if e >= FACILITY_SEARCH_MAX_DEGREES:
                break
            grow = 2 * e
            if distances is not None and not found.empty:
                grow = max(grow, 1.1 * distances.min() / clearance_km(1.0))
            e = min(FACILITY_SEARCH_MAX_DEGREES, grow)
        row = {"class_l1_domain": tax.class_l1_domain, "class_l2_filter_group": tax.class_l2_filter_group,
               "class_l3_facility_class": name, "class_l3_label": tax.class_l3_label,
               "distance_km": None, "facilities_inside_aoi": 0, **{c: None for c in FACILITY_COLUMNS},
               "geometry": None}
        if not found.empty:
            inside = distances == 0
            row["facilities_inside_aoi"] = int(inside.sum())
            if inside.any():  # of those inside, the one nearest the AOI's centre
                lon, lat = found["longitude"].to_numpy(float), found["latitude"].to_numpy(float)
                _, _, from_centre = geod.inv(np.full(len(lon), centre.x), np.full(len(lon), centre.y), lon, lat)
                pick = int(np.argmin(np.where(inside, from_centre, np.inf)))
            else:
                pick = int(np.argmin(distances))
            facility = found.iloc[pick]
            row["distance_km"] = round(float(distances[pick]), 3)
            row.update({c: facility.get(c) for c in FACILITY_COLUMNS})
            row["geometry"] = facility.geometry
            if e > FACILITY_SUPPLEMENTAL_DEGREES:
                beyond.append(f"{name} {row['distance_km']:.0f} km")
        classes.append(row)
    points = gpd.GeoDataFrame(classes, geometry="geometry", crs="EPSG:4326")

    groups = []
    for group in classification.get("l2_groups", []):
        members = points[points["class_l2_filter_group"] == group["key"]].dropna(subset=["distance_km"])
        rule = str(group.get("rollup") or "direct").lower()
        selected = None
        if not members.empty:
            selected = members.loc[members["distance_km"].idxmax() if rule == "max" else members["distance_km"].idxmin()]
        groups.append({
            "class_l1_domain": group.get("class_l1_domain"), "class_l2_filter_group": group["key"],
            "label": group.get("label"), "rule": rule,
            "distance_km": None if selected is None else selected["distance_km"],
            "selected_l3": None if selected is None else selected["class_l3_facility_class"],
            "selected_l3_label": None if selected is None else selected["class_l3_label"],
            "facility_name": None if selected is None else selected["facility_name"],
            "facility_uid": None if selected is None else selected["facility_uid"],
            "backend_column": _l2_output_column(group, config),
        })
    output, table_file, table_item = write_table(ctx, layer, f"{layer.id}_groups", pd.DataFrame(groups))
    with_inside = int((points["facilities_inside_aoi"] > 0).sum())
    stats = {"features": int(points.geometry.notna().sum()), "types_inside_aoi": with_inside}
    aoi_file, item = write_vector(ctx, layer, points, stats)

    notes = [f"{with_inside} of {len(points)} facility types inside the AOI; distances from its edge, "
             "0 inside, true lengths"]
    missing = points.loc[points["distance_km"].isna(), "class_l3_facility_class"].tolist()
    if missing:
        notes.append(f"none found: {', '.join(missing)}")
    if beyond:
        notes.append(f"beyond the backend's {FACILITY_SUPPLEMENTAL_DEGREES:.0f}-degree search: {', '.join(beyond)}")
    return StepResult(
        state=AoiStep.State.SUCCESS,
        message="; ".join(notes),
        summary={"outputs": [{"name": layer.id, "path": aoi_file.path, **stats}, output], "inputs": versions},
        files=[aoi_file, table_file],
        stac_items=[item, table_item],
    )


# --- LULC on plains and on slopes --------------------------------------------------

# The backend's gates (computing/lulc_X_terrain/lulc_on_plain_cluster_local.py
# and lulc_on_slope_cluster_local.py): the terrain clusters it makes each
# layer for, and its cluster column.
TERRAIN_LULC = {
    "plains": {"clusters": (0, 1, 3), "column": "LxP_cluster"},
    "slopes": {"clusters": (0, 3), "column": "LxS_cluster"},
}


def terrain_lulc(ctx: StepContext, layer) -> StepResult:
    """The backend's LULC on plains or on slopes, with its rules, for the AOI
    as a whole: only an area of over 400 ha whose terrain cluster has plains
    (0, 1, 3) or slopes (0, 3); the cluster centres of the agro-ecological
    zone it overlaps most; LULC the mode of the run's last three years. The
    percent of each class on the plain (or slopy) land is of the plain and
    slopy land together, as in the backend (and its GEE version)."""
    from computing.local_compute_helper import (
        MIN_WATERSHED_AREA_HA,
        compute_terrain_properties_for_watersheds,
        resolve_aez_code,
    )
    from computing.lulc_X_terrain.utils import aez_lulcXterrain_cluster_centroids

    part = layer.options["part"]
    if part == "plains":
        from computing.lulc_X_terrain.lulc_on_plain_cluster_local import (
            MODE_LULC_YEAR_COUNT,
            _assign_plain_clusters as assign,
        )
    else:
        from computing.lulc_X_terrain.lulc_on_slope_cluster_local import (
            MODE_LULC_YEAR_COUNT,
            _assign_slope_clusters as assign,
        )
    gate = TERRAIN_LULC[part]

    (terrain,) = layer.input_files()
    aez = registry.base_input(layer.options["aez"])
    missing = [f.name for f in (terrain, aez) if not f.exists]
    if missing:
        return _result(layer, [], missing, [], {})
    area_ha = round(float(ctx.aoi.area_sqkm) * 100, 4)
    if area_ha <= MIN_WATERSHED_AREA_HA:
        return StepResult(
            state=AoiStep.State.SKIPPED,
            message=f"The AOI is {area_ha:.0f} ha: the backend makes LULC on {part} only for areas of over "
                    f"{MIN_WATERSHED_AREA_HA:.0f} ha",
        )
    lulc = [registry.base_input(layer.options["lulc"], y) for y in registry._years(layer.options["lulc_years"])]
    lulc = [f for f in lulc if (not ctx.run.start_year or f.year >= ctx.run.start_year)
            and (not ctx.run.end_year or f.year <= ctx.run.end_year)][-MODE_LULC_YEAR_COUNT:]
    if not lulc:
        return StepResult(state=AoiStep.State.SKIPPED, message="No LULC year in the run's years")
    missing = [f.name for f in lulc if not f.exists]
    if missing:
        return StepResult(state=AoiStep.State.FAILED, message=f"LULC files missing: {', '.join(missing)}")
    versions = {f.name: input_version(f.path) for f in (terrain, aez, *lulc)}

    ctx.check_cancelled()
    frame = aoi_frame(ctx)
    frame["area_in_ha"] = area_ha
    aez_code = resolve_aez_code(frame, aez_vector_path=str(aez.path))
    cluster = int(compute_terrain_properties_for_watersheds(frame, str(terrain.path))["terrainClusters"].iloc[0])
    if cluster not in gate["clusters"]:
        what = f"{TERRAIN_CLUSTER_NAMES[cluster]} (terrain cluster {cluster})" if cluster >= 0 else "without terrain data"
        allowed = ", ".join(str(c) for c in gate["clusters"])
        return StepResult(
            state=AoiStep.State.SKIPPED,
            message=f"The AOI is {what}: the backend makes LULC on {part} only for terrain clusters {allowed}",
            summary={"inputs": versions, "terrain_cluster": cluster},
        )
    frame["aez"] = aez_code
    frame["terrain_cluster"] = cluster
    ctx.check_cancelled()
    frame = assign(frame, str(terrain.path), aez_lulcXterrain_cluster_centroids[f"aez{aez_code}"][part],
                   [str(f.path) for f in lulc])
    row = frame.iloc[0]
    if int(row[gate["column"]]) < 0:
        return StepResult(state=AoiStep.State.SKIPPED, message=f"{row['clust_name']} in the AOI",
                          summary={"inputs": versions})

    span = f"{lulc[0].year}-{lulc[-1].year + 1}"
    stats = {"features": 1, "cluster": int(row[gate["column"]]), "cluster_name": row["clust_name"],
             "aez": aez_code, "lulc_years": span}
    aoi_file, item = write_vector(ctx, layer, frame, stats)
    land = "plain" if part == "plains" else "slopy"
    return StepResult(
        state=AoiStep.State.SUCCESS,
        message=f"{row['clust_name']} (cluster {int(row[gate['column']])} of AEZ {aez_code}); LULC mode {span}; "
                f"each class's percent is of the AOI's plain and slopy land together, its {land} part only",
        summary={"outputs": [{"name": layer.id, "path": aoi_file.path, **stats}], "inputs": versions},
        files=[aoi_file],
        stac_items=[item],
    )


def _polygonal(geometry):
    """The area part of an intersection: a ring that only touches the AOI's
    edge leaves a line or a point, which is no part of the ring inside it."""
    from shapely.geometry import MultiPolygon, Polygon

    if isinstance(geometry, (Polygon, MultiPolygon)):
        return geometry
    parts = [g for g in getattr(geometry, "geoms", []) if isinstance(g, (Polygon, MultiPolygon))]
    polygons = [p for g in parts for p in (g.geoms if isinstance(g, MultiPolygon) else [g])]
    return MultiPolygon(polygons) if polygons else Polygon()


def pyogrio_info(path):
    import pyogrio

    return pyogrio.read_info(path).get("crs") or "EPSG:4326"


# --- Change detection -------------------------------------------------------------

# What each change class is, from the remaps and transitions of
# computing/change_detection/change_detection_local.py (trees include
# plantations, 13; farms are LULC 8-11; the label is the backend's column).
CHANGE_CLASSES = {
    "Afforestation": {"fo_fo": "trees stayed trees", "bu_fo": "built-up to trees", "fa_fo": "farm to trees",
                      "ba_fo": "barren to trees", "sc_fo": "shrubs to trees", "total_aff": "all to trees"},
    "Deforestation": {"fo_fo": "trees stayed trees", "fo_bu": "trees to built-up", "fo_fa": "trees to farm",
                      "fo_ba": "trees to barren", "fo_sc": "trees to shrubs", "total_def": "all trees lost"},
    "Degradation": {"f_f": "farm stayed farm", "f_bu": "farm to built-up", "f_ba": "farm to barren",
                    "f_sc": "farm to shrubs", "total_deg": "all farm lost"},
    "Urbanization": {"bu_bu": "built-up stayed built-up", "w_bu": "water to built-up",
                     "tr_bu": "trees or farm to built-up", "b_bu": "barren or shrubs to built-up",
                     "total_urb": "all to built-up"},
    "CropIntensity": {"do_si": "double to single", "tr_si": "triple to single", "tr_do": "triple to double",
                      "si_do": "single to double", "si_tr": "single to triple", "do_tr": "double to triple",
                      "si_si": "single stayed single", "do_do": "double stayed double",
                      "tr_tr": "triple stayed triple", "total_change": "all changed"},
    "ShrubChange": {"sh_sh": "shrubs stayed shrubs", "sh_fa": "shrubs to farm", "sh_tr": "shrubs to trees",
                    "sh_bu": "shrubs to built-up", "sh_wa": "shrubs to water", "sh_ba": "shrubs to barren",
                    "total_change": "all shrubs lost"},
}
CHANGE_YEARS = 3  # the "then" and "now" of a change are each the mode of 3 years


def change_detection(ctx: StepContext, layer) -> StepResult:
    """One of the backend's six change rasters (aoi.change: Urbanization,
    Degradation, Deforestation, Afforestation, CropIntensity or ShrubChange)
    for the AOI: each pixel's LULC mode over the run's first three years
    against the mode over its last three. Then the area of each change in the
    AOI, as the tehsil change vector gives it per watershed."""
    from computing.change_detection import change_detection_local as backend
    from computing.change_detection.change_detection_vector_local import CHANGE_VECTOR_CLASS_DEFINITIONS
    from computing.local_compute_helper import compute_categorical_raster_areas_for_watersheds

    change = layer.options.get("change")
    if change not in CHANGE_VECTOR_CLASS_DEFINITIONS:
        return StepResult(state=AoiStep.State.FAILED, message=f"Unknown change {change!r} in the layer registry")
    files = layer.input_files(ctx.run.start_year, ctx.run.end_year)
    missing = [f.name for f in files if not f.exists]
    if missing:
        return StepResult(state=AoiStep.State.FAILED, message=f"LULC files missing: {', '.join(missing)}")
    if len(files) < 2 * CHANGE_YEARS:
        return StepResult(state=AoiStep.State.SKIPPED,
                          message=f"Change detection needs at least {2 * CHANGE_YEARS} LULC years; "
                                  f"the run has {len(files)}")
    chosen = files[:CHANGE_YEARS] + files[-CHANGE_YEARS:]
    start, end = files[0].year, files[-1].year
    versions = {f.name: input_version(f.path) for f in chosen}
    frame = aoi_frame(ctx)

    ctx.check_cancelled()
    arrays, meta = backend._load_masked_lulc_arrays(frame, [str(f.path) for f in chosen])
    ctx.check_cancelled()
    _, band = backend._compute_single_change_output(change, arrays)

    name = f"change_{change}_{start}_{end}"
    out = ctx.path("rasters", f"{name}.tif")
    tmp = ctx.temp_path(out)
    profile = {"driver": "COG", "dtype": "uint8", "count": 1, "height": meta["height"],
               "width": meta["width"], "crs": meta["crs"], "transform": meta["transform"],
               "nodata": backend.ZERO_NODATA, "compress": "DEFLATE"}
    with rasterio.open(tmp, "w", **profile) as dst:
        dst.write(np.asarray(band, dtype="uint8"), 1)
    os.replace(tmp, out)
    aoi_file, item = ctx.record(out, layer.id, name, AoiFile.Kind.RASTER)

    definitions = CHANGE_VECTOR_CLASS_DEFINITIONS[change]
    areas = compute_categorical_raster_areas_for_watersheds(frame, str(out), definitions).iloc[0]
    aoi_ha = ctx.aoi.area_sqkm * 100
    rows = []
    for d in definitions:
        codes = d.get("values", d.get("value"))
        area = float(areas[d["label"]])
        rows.append({
            "label": d["label"], "what": CHANGE_CLASSES[change].get(d["label"], ""),
            "raster_values": ", ".join(str(c) for c in codes) if isinstance(codes, list) else str(codes),
            "area_ha": round(area, 4),
            "percent_of_aoi": round(100 * area / aoi_ha, 4) if aoi_ha else None,
        })
    table_output, table_file, table_item = write_table(ctx, layer, layer.id, pd.DataFrame(rows))
    then = f"{chosen[0].year}-{chosen[CHANGE_YEARS - 1].year + 1}"
    now = f"{chosen[CHANGE_YEARS].year}-{chosen[-1].year + 1}"
    return StepResult(
        state=AoiStep.State.SUCCESS,
        message=f"LULC mode {then} against {now}",
        summary={"outputs": [{"name": name, "path": aoi_file.path, "change": change}, table_output],
                 "inputs": versions, "then": then, "now": now},
        files=[aoi_file, table_file],
        stac_items=[item, table_item],
    )


# --- Tree health -------------------------------------------------------------------

def _to_cog(src_path, out) -> None:
    from rasterio.shutil import copy as copy_raster

    tmp = out.with_name(f".{out.stem}.{uuid.uuid4().hex}.tif")
    try:
        copy_raster(str(src_path), str(tmp), driver="COG", compress="DEFLATE")
        os.replace(tmp, out)
    finally:
        tmp.unlink(missing_ok=True)


def _scratch(ctx: StepContext, name: str):
    return ctx.path("rasters", f".{name}.{uuid.uuid4().hex}.scratch.tif")


def _categorical_output(ctx, layer, frame, out, name, year) -> dict:
    """What raster_clip gives a categorical raster: stats, and the area of each
    class, measured by the backend's own function (as its tree vectors do)."""
    from computing.local_compute_helper import compute_categorical_raster_areas_for_watersheds

    with rasterio.open(out) as src:
        band = src.read(1, masked=True)
    valid = ~np.ma.getmaskarray(band) & np.isfinite(np.ma.getdata(band))
    values = np.asarray(np.ma.getdata(band)[valid], dtype="float64")
    codes, counts = np.unique(np.rint(values).astype("int64"), return_counts=True)
    definitions = [{"value": int(c), "label": str(int(c))} for c in codes]
    areas = (compute_categorical_raster_areas_for_watersheds(frame, str(out), definitions).iloc[0]
             if definitions else {})
    classes = [{"class": int(c), "pixels": int(n), "area_ha": round(float(areas[str(int(c))]), 4)}
               for c, n in zip(codes, counts)]
    stats = {"bands": 1, "pixels": int(valid.sum())}
    if len(values):
        stats.update(min=float(values.min()), max=float(values.max()), mean=float(values.mean()))
    aoi_file, item = ctx.record(out, layer.id, name, AoiFile.Kind.RASTER, year, {"corestack:stats": stats})
    table = ctx.path("tables", f"{name}_class_areas.parquet")
    tmp = ctx.temp_path(table)
    pd.DataFrame(classes, columns=["class", "pixels", "area_ha"]).to_parquet(tmp, index=False)
    os.replace(tmp, table)
    table_file, table_item = ctx.record(table, layer.id, f"{name}_class_areas", AoiFile.Kind.TABLE, year)
    return [
        {"name": f"{name}_class_areas", "year": year, "path": table_file.path,
         "_file": table_file, "_item": table_item},
        {"name": name, "year": year, "path": aoi_file.path, **stats, "class_areas": classes,
         "_file": aoi_file, "_item": item},
    ]


def tree_health(ctx: StepContext, layer) -> StepResult:
    """Canopy density (aoi.tree: ccd) or height (ch) per year, kept on the
    pixels the same year's LULC (aoi.mask) calls trees or plantation (6, 13),
    by the backend's own clip-and-mask."""
    from computing.tree_health.local.canopy_height_local import _clip_and_mask_ch
    from computing.tree_health.local.ccd_local import _clip_and_mask_ccd

    clip_and_mask = {"ch": _clip_and_mask_ch, "ccd": _clip_and_mask_ccd}[layer.options["tree"]]
    frame = aoi_frame(ctx)
    outputs, missing, outside, versions = [], [], [], {}
    for inp in layer.input_files(ctx.run.start_year, ctx.run.end_year):
        ctx.check_cancelled()
        lulc = registry.base_input(layer.options["mask"], inp.year)
        absent = [f.name for f in (inp, lulc) if not f.exists]
        if absent:
            missing += absent
            continue
        versions[inp.name] = input_version(inp.path)
        versions[lulc.name] = input_version(lulc.path)
        out = ctx.path("rasters", f"{inp.name}.tif")
        scratch = _scratch(ctx, inp.name)
        try:
            clip_and_mask(str(inp.path), str(lulc.path), frame, str(scratch))
            _to_cog(scratch, out)
        except ValueError:  # the AOI lies outside the raster
            outside.append(inp.name)
            continue
        finally:
            scratch.unlink(missing_ok=True)
        outputs += _categorical_output(ctx, layer, frame, out, inp.name, inp.year)
    return _result(layer, outputs, missing, outside, versions)


def tree_overall_change(ctx: StepContext, layer) -> StepResult:
    """The backend's overall tree change for the AOI: deforestation (-2) and
    afforestation (2) from LULC change detection, the other classes from the
    pan-India tree change where the LULC says trees stayed trees. The change
    detection runs from the first to one past the last tree year
    (aoi.tree_years, within the run's), the change raster the backend prefers
    (overall_change_local._resolve_change_detection_raster); the last tree
    year itself when that LULC year is missing."""
    from computing.change_detection import change_detection_local as change
    from computing.tree_health.local.overall_change_local import _build_overall_change_raster

    (tree,) = layer.input_files()
    if not tree.exists:
        return _result(layer, [], [tree.name], [], {})
    tree_years = registry._years(layer.options["tree_years"])
    first, last = tree_years[0], tree_years[-1]
    first = max(first, ctx.run.start_year or first)
    last = min(last, ctx.run.end_year or last)
    upto = last + 1 if registry.base_input(layer.options["lulc"], last + 1).exists else last
    lulc = [registry.base_input(layer.options["lulc"], y) for y in range(first, upto + 1)]
    absent = [f.name for f in lulc if not f.exists]
    if absent:
        return _result(layer, [], absent, [], {})
    if len(lulc) < 2 * CHANGE_YEARS:
        return StepResult(state=AoiStep.State.SKIPPED,
                          message=f"Deforestation and afforestation need at least {2 * CHANGE_YEARS} LULC "
                                  f"years; {first}-{upto} has {len(lulc)}")
    chosen = lulc[:CHANGE_YEARS] + lulc[-CHANGE_YEARS:]
    versions = {f.name: input_version(f.path) for f in [tree, *chosen]}
    frame = aoi_frame(ctx)

    ctx.check_cancelled()
    arrays, meta = change._load_masked_lulc_arrays(frame, [str(f.path) for f in chosen])
    now, then = change._compute_deforestation_afforestation_modes(arrays)
    name = tree.name
    out = ctx.path("rasters", f"{name}.tif")
    scratch = {k: _scratch(ctx, f"{name}_{k}") for k in ("deforestation", "afforestation", "overall")}
    try:
        change._write_change_raster(change._build_deforestation_change(now, then), scratch["deforestation"], meta)
        change._write_change_raster(change._build_afforestation_change(now, then), scratch["afforestation"], meta)
        ctx.check_cancelled()
        try:
            _build_overall_change_raster(str(tree.path), str(scratch["deforestation"]),
                                         str(scratch["afforestation"]), frame, str(scratch["overall"]))
        except ValueError:  # the AOI lies outside the tree change raster
            return _result(layer, [], [], [tree.name], versions)
        _to_cog(scratch["overall"], out)
    finally:
        for path in scratch.values():
            path.unlink(missing_ok=True)
    outputs = _categorical_output(ctx, layer, frame, out, name, None)
    result = _result(layer, outputs, [], [], versions)
    result.message = (f"deforestation and afforestation: LULC mode {chosen[0].year}-{chosen[2].year + 1} "
                      f"against {chosen[3].year}-{chosen[-1].year + 1}")
    result.summary["change_years"] = [first, upto]
    return result
