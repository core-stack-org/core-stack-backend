"""raster_clip and vector_clip: base layers cut to the AOI polygon."""

import logging
import os

import geopandas as gpd
import numpy as np
import pandas as pd
import pyogrio
import rasterio
from pyproj import CRS, Geod
from rasterio.mask import mask as rio_mask
from shapely.geometry import mapping

from aoi.models import AoiFile, AoiStep
from aoi.steps import StepContext, StepResult

logger = logging.getLogger(__name__)
_GEOD = Geod(ellps="WGS84")


def input_version(path) -> dict:
    stat = os.stat(path)
    return {"size": stat.st_size, "mtime": int(stat.st_mtime)}


def _shapes_in(crs, geometry) -> list[dict]:
    series = gpd.GeoSeries([geometry], crs="EPSG:4326")
    if crs is not None and not CRS.from_user_input(crs).equals(CRS.from_epsg(4326)):
        series = series.to_crs(crs)
    return [mapping(g) for g in series]


def _result(layer, outputs, missing, outside, versions) -> StepResult:
    notes = []
    if missing:
        notes.append(f"base files missing: {', '.join(missing)}")
    if outside:
        notes.append(f"no data over the AOI: {', '.join(outside)}")
    files = [o.pop("_file") for o in outputs if "_file" in o]
    items = [o.pop("_item") for o in outputs if "_item" in o]
    state = AoiStep.State.SUCCESS if outputs else AoiStep.State.SKIPPED
    if not outputs and missing and not outside:
        state = AoiStep.State.FAILED
    return StepResult(
        state=state,
        message="; ".join(notes),
        summary={"outputs": outputs, "inputs": versions},
        files=files,
        stac_items=items,
    )


# --- Rasters ------------------------------------------------------------------

def raster_clip(ctx: StepContext, layer) -> StepResult:
    outputs, missing, outside, versions = [], [], [], {}
    for inp in layer.input_files(ctx.run.start_year, ctx.run.end_year):
        ctx.check_cancelled()
        if not inp.exists:
            missing.append(inp.name)
            continue
        versions[inp.name] = input_version(inp.path)
        out = ctx.path("rasters", f"{inp.name}.tif")
        clipped = clip_raster(inp.path, ctx.geometry, out, ctx.temp_path(out))
        if clipped is None:
            outside.append(inp.name)
            continue
        properties = {"corestack:stats": clipped["stats"]}
        aoi_file, item = ctx.record(out, layer.id, inp.name, AoiFile.Kind.RASTER, inp.year, properties)
        entry = {"name": inp.name, "year": inp.year, "path": aoi_file.path, **clipped["stats"],
                 "_file": aoi_file, "_item": item}
        if layer.categorical:
            classes = class_areas(clipped["band"], clipped["valid"], clipped["transform"], clipped["crs"])
            table = ctx.path("tables", f"{inp.name}_class_areas.parquet")
            tmp = ctx.temp_path(table)
            pd.DataFrame(classes, columns=["class", "pixels", "area_ha"]).to_parquet(tmp, index=False)
            os.replace(tmp, table)
            table_file, table_item = ctx.record(
                table, layer.id, f"{inp.name}_class_areas", AoiFile.Kind.TABLE, inp.year
            )
            entry["class_areas"] = classes
            outputs.append({"name": f"{inp.name}_class_areas", "year": inp.year,
                            "path": table_file.path, "_file": table_file, "_item": table_item})
        outputs.append(entry)
    return _result(layer, outputs, missing, outside, versions)


def clip_raster(src_path, geometry, out_path, tmp_path):
    """The raster masked to the AOI, written as a COG; None if they do not overlap."""
    with rasterio.open(src_path) as src:
        try:
            data, transform = rio_mask(
                src, _shapes_in(src.crs, geometry), crop=True, filled=False
            )
        except ValueError:  # the AOI lies outside the raster
            return None
        nodata = src.nodata
        if nodata is None:
            nodata = np.nan if np.issubdtype(data.dtype, np.floating) else np.iinfo(data.dtype).max
        profile = {
            "driver": "COG",
            "dtype": data.dtype,
            "count": data.shape[0],
            "height": data.shape[1],
            "width": data.shape[2],
            "crs": src.crs,
            "transform": transform,
            "nodata": nodata,
            "compress": "DEFLATE",
            "BIGTIFF": "IF_SAFER",
        }
        crs = src.crs
    band = data[0]
    valid = ~np.ma.getmaskarray(band)
    if np.issubdtype(band.dtype, np.floating):
        # Some base rasters mark missing pixels with NaN, not with nodata.
        valid &= np.isfinite(np.ma.getdata(band))
    if not valid.any():
        return None
    with rasterio.open(tmp_path, "w", **profile) as dst:
        dst.write(data.filled(nodata))
    os.replace(tmp_path, out_path)
    values = np.asarray(band[valid], dtype="float64")
    stats = {
        "bands": int(data.shape[0]),
        "pixels": int(valid.sum()),
        "min": float(values.min()),
        "max": float(values.max()),
        "mean": float(values.mean()),
    }
    return {"band": np.asarray(band), "valid": valid, "transform": transform, "crs": crs,
            "stats": stats}


def row_pixel_area_m2(transform, crs, height) -> np.ndarray:
    """Area of one pixel in each row: geodesic on WGS84 for lat/lon grids, the
    same measure as the AOI's own area."""
    if crs is not None and CRS.from_user_input(crs).is_geographic:
        top = transform.f + transform.e * np.arange(height)
        bottom = top + transform.e
        width = abs(transform.a)
        lons = [0.0, width, width, 0.0]
        return np.array([
            abs(_GEOD.polygon_area_perimeter(lons, [t, t, b, b])[0])
            for t, b in zip(top, bottom)
        ])
    return np.full(height, abs(transform.a * transform.e))


def class_areas(band, valid, transform, crs) -> list[dict]:
    row_area = row_pixel_area_m2(transform, crs, band.shape[0])
    areas = np.broadcast_to(row_area[:, None], band.shape)[valid]
    values = band[valid]
    classes, inverse = np.unique(values, return_inverse=True)
    pixel_counts = np.bincount(inverse)
    area_m2 = np.bincount(inverse, weights=areas)
    return [
        {"class": c.item(), "pixels": int(n), "area_ha": round(float(a) / 1e4, 4)}
        for c, n, a in zip(classes, pixel_counts, area_m2)
    ]


# --- Vectors ------------------------------------------------------------------

def vector_clip(ctx: StepContext, layer) -> StepResult:
    outputs, missing, outside, versions = [], [], [], {}
    for inp in layer.input_files(ctx.run.start_year, ctx.run.end_year):
        ctx.check_cancelled()
        if not inp.exists:
            missing.append(inp.name)
            continue
        source = inp.readable_path()
        versions[inp.name] = input_version(source)
        clipped = clip_vector(source, inp.layer, ctx.geometry)
        if clipped.empty:
            outside.append(inp.name)
            continue
        out = ctx.path("vectors", f"{inp.name}.gpkg")
        tmp = ctx.temp_path(out)
        clipped.to_file(tmp, layer=inp.name, driver="GPKG", engine="pyogrio")
        os.replace(tmp, out)
        stats = vector_stats(clipped)
        aoi_file, item = ctx.record(
            out, layer.id, inp.name, AoiFile.Kind.VECTOR, inp.year, {"corestack:stats": stats}
        )
        outputs.append({"name": inp.name, "year": inp.year, "path": aoi_file.path, **stats,
                        "_file": aoi_file, "_item": item})
    return _result(layer, outputs, missing, outside, versions)


def clip_vector(source, layer_name, geometry) -> gpd.GeoDataFrame:
    info = pyogrio.read_info(source, layer=layer_name)
    src_crs = info.get("crs") or "EPSG:4326"
    bbox = tuple(gpd.GeoSeries([geometry], crs="EPSG:4326").to_crs(src_crs).total_bounds)
    frame = pyogrio.read_dataframe(source, layer=layer_name, bbox=bbox)
    if frame.crs is None:
        frame = frame.set_crs(src_crs)
    if frame.empty:
        return frame.to_crs("EPSG:4326")
    frame = frame.to_crs("EPSG:4326")
    frame = frame[frame.geometry.notna() & ~frame.geometry.is_empty]
    invalid = ~frame.geometry.is_valid
    if invalid.any():
        frame.loc[invalid, "geometry"] = frame.geometry[invalid].make_valid()
    clipped = gpd.clip(frame, geometry, keep_geom_type=True)
    clipped = clipped[~clipped.geometry.is_empty]
    # GeoPackage reserves "fid" for its own key.
    renames = {c: f"source_{c}" for c in clipped.columns if c.lower() == "fid"}
    return clipped.rename(columns=renames).reset_index(drop=True)


def vector_stats(frame: gpd.GeoDataFrame) -> dict:
    kinds = frame.geometry.geom_type.str.replace("Multi", "")
    stats = {"features": int(len(frame))}
    lines = frame.geometry[kinds == "LineString"]
    polygons = frame.geometry[kinds == "Polygon"]
    if len(lines):
        stats["length_km"] = round(sum(_GEOD.geometry_length(g) for g in lines) / 1000, 4)
    if len(polygons):
        stats["area_ha"] = round(
            sum(abs(_GEOD.geometry_area_perimeter(g)[0]) for g in polygons) / 1e4, 4
        )
    return stats
