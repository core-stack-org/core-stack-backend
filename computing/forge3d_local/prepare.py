"""Prepare a square metric display grid without changing source datasets."""

from __future__ import annotations

import hashlib
import json
import math
import re
from pathlib import Path

import geopandas as gpd
import fiona
import numpy as np
import rasterio
import yaml
from PIL import ImageColor
from rasterio.features import rasterize
from rasterio.transform import from_bounds
from rasterio.warp import Resampling, reproject
from rasterio.warp import transform_bounds
from rasterio.windows import Window, from_bounds as window_from_bounds
from shapely.geometry import box
from shapely.ops import unary_union
from pyproj import CRS


def utm_epsg(lon, lat):
    """WGS84 UTM, with the special Norway and Svalbard zones."""
    if not (-180 <= lon <= 180 and -80 <= lat <= 84):
        raise ValueError("Coordinates outside UTM coverage")
    zone = min(60, math.floor((lon + 180) / 6) + 1)
    if 56 <= lat < 64 and 3 <= lon < 12:
        zone = 32
    if 72 <= lat <= 84 and 0 <= lon < 42:
        zone = 31 + 2 * sum(lon >= edge for edge in (9, 21, 33))
    return (32600 if lat >= 0 else 32700) + zone


def color(value):
    return ImageColor.getrgb(value)[:3]


def file_hash(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def load_config(path):
    path = Path(path).resolve()
    config = yaml.safe_load(path.read_text())
    if not isinstance(config, dict):
        raise ValueError("Scene configuration must be a mapping")
    for key in ("title", "dem", "roi", "periods"):
        if not config.get(key):
            raise ValueError(f"Missing required configuration: {key}")
    if not 2 <= len(config["periods"]) <= 6:
        raise ValueError("Supply 2 to 6 periods for the comparison products")
    if config["dem"].get("kind") != "elevation" or config["dem"].get("units") != "m":
        raise ValueError("DEM must declare kind: elevation and units: m; terrain classes are not elevation")
    ids = []
    for entry in [config["dem"], config["roi"], *config.get("layers", []),
                  *(p["lulc"] for p in config["periods"])]:
        if "://" in str(entry["path"]) or str(entry["path"]).lower().startswith("/vsi"):
            raise ValueError("Scene inputs must be local files")
        source = Path(entry["path"])
        if source.suffix.lower() in {".vrt", ".xml", ".ovf"}:
            raise ValueError("Virtual or remote dataset descriptors are unsupported")
        # Rebase bundled sample inputs when a checkout has moved.
        if (source.is_absolute() and source.parent.name == path.parent.name
                and source.parent.parent.name == "forge3d" and (path.parent / source.name).is_file()):
            source = path.parent / source.name
        entry["path"] = str((path.parent / source).resolve())
        if not Path(entry["path"]).is_file():
            raise FileNotFoundError(entry["path"])
    for period in config["periods"]:
        identifier = str(period["id"])
        if not re.fullmatch(r"[A-Za-z0-9_-]+", identifier) or identifier in ids:
            raise ValueError(f"Invalid or duplicate period id: {identifier}")
        period["id"] = identifier
        ids.append(identifier)
        if not period["lulc"].get("palette"):
            raise ValueError(f"Period {identifier} needs an explicit class palette")
        period["lulc"]["palette"] = {int(k): v for k, v in period["lulc"]["palette"].items()}
        for entry in period["lulc"]["palette"].values():
            color(entry["color"])
        water_classes = period.get("water_classes", [])
        if not water_classes or not set(water_classes) <= set(period["lulc"]["palette"]):
            raise ValueError(f"Period {identifier} needs water_classes included in its palette")
    # Fixed legend semantics are required for every comparison period.
    baseline = config["periods"][0]["lulc"]["palette"]
    for period in config["periods"][1:]:
        if period["lulc"]["palette"] != baseline:
            raise ValueError("Comparison periods must use the same class IDs, colors, and labels")
        if period["water_classes"] != config["periods"][0]["water_classes"]:
            raise ValueError("Comparison periods must use the same seasonal-water classes")
    render = config.setdefault("render", {})
    defaults = {"grid_size": 384, "buffer_m": 600, "size": [1280, 800],
                "report_size": [2000, 1250], "samples": 2, "vertical_exaggeration": 1.0}
    for key, value in defaults.items():
        render.setdefault(key, value)
    if not 64 <= int(render["grid_size"]) <= 2048:
        raise ValueError("grid_size must be between 64 and 2048")
    if not 1 <= int(render["samples"]) <= 16:
        raise ValueError("samples must be between 1 and 16")
    for name in ("size", "report_size"):
        size = render[name]
        if len(size) != 2 or any(not 256 <= int(n) <= 4096 for n in size):
            raise ValueError(f"{name} must have two dimensions between 256 and 4096")
    if not math.isfinite(float(render["vertical_exaggeration"])) or not 0 < float(render["vertical_exaggeration"]) <= 10:
        raise ValueError("vertical_exaggeration must be greater than zero and at most 10")
    if not math.isfinite(float(render["buffer_m"])) or not 0 <= float(render["buffer_m"]) <= 10000:
        raise ValueError("buffer_m must be between zero and 10000")
    render.setdefault("camera", {})
    for key, value in {"azimuth_deg": 135, "polar_deg": 55,
                       "distance_factor": 1.65, "fov_deg": 45}.items():
        render["camera"].setdefault(key, value)
    camera = render["camera"]
    if not all(math.isfinite(float(x)) for x in camera.values()):
        raise ValueError("Camera values must be finite")
    if not 1 <= float(camera["polar_deg"]) <= 85 or not 20 <= float(camera["fov_deg"]) <= 80 or float(camera["distance_factor"]) < 1:
        raise ValueError("Camera needs polar_deg 1..85, fov_deg 20..80, distance_factor >= 1")
    flyover = config.setdefault("flyover", {"enabled": True})
    for key, value in {"enabled": True, "seconds": 12, "fps": 12,
                       "azimuth_sweep_deg": 75, "size": [1280, 720]}.items():
        flyover.setdefault(key, value)
    if not 1 <= float(flyover["seconds"]) <= 120 or not 1 <= int(flyover["fps"]) <= 30:
        raise ValueError("Flyover seconds must be 1..120 and fps 1..30")
    if len(flyover["size"]) != 2 or any(not 256 <= int(x) <= 4096 or int(x) % 2 for x in flyover["size"]):
        raise ValueError("Flyover size needs even dimensions between 256 and 4096")
    if not math.isfinite(float(flyover["azimuth_sweep_deg"])):
        raise ValueError("Flyover azimuth sweep must be finite")
    layer_ids = set()
    for entry in config.get("layers", []):
        identifier = entry["id"]
        if not re.fullmatch(r"[A-Za-z0-9_-]+", identifier) or identifier in layer_ids:
            raise ValueError(f"Invalid or duplicate vector layer id: {identifier}")
        layer_ids.add(identifier)
        if entry["style"] == "choropleth":
            overlay_classes(entry)
        else:
            color(entry["color"])
    root = Path(config.get("output_root", "runs"))
    config["output_root"] = str((path.parent / root).resolve())
    config["config_path"] = str(path)
    return config


def read_vector(entry, crs, bounds=None):
    kwargs = {"engine": "fiona"}
    if entry.get("layer"):
        kwargs["layer"] = entry["layer"]
    if bounds is not None:
        with fiona.open(entry["path"], layer=entry.get("layer")) as source:
            source_crs = source.crs_wkt or source.crs
            if not source_crs:
                raise ValueError(f"Vector CRS is missing: {entry['path']}")
            kwargs["bbox"] = transform_bounds(crs, source_crs, *bounds, densify_pts=21)
    frame = gpd.read_file(entry["path"], **kwargs)
    if frame.crs is None:
        raise ValueError(f"Vector CRS is missing: {entry['path']}")
    frame = frame[frame.geometry.notna() & ~frame.geometry.is_empty].copy()
    if not frame.geometry.is_valid.all():
        raise ValueError(f"Invalid geometries in {entry['path']}; repair upstream")
    return frame.to_crs(crs)


def align_raster(entry, shape, transform, crs, *, categorical):
    destination = np.full(shape, np.nan, dtype=np.float32)
    with rasterio.open(entry["path"], driver="GTiff") as src:
        if src.crs is None or src.count != 1:
            raise ValueError(f"Expected single-band raster with CRS: {entry['path']}")
        # A pan-India DEM stays on disk: read only the target footprint plus a
        # two-cell interpolation margin, not its entire band into memory.
        target_bounds = rasterio.transform.array_bounds(*shape, transform)
        source_bounds = transform_bounds(crs, src.crs, *target_bounds, densify_pts=21)
        window = window_from_bounds(*source_bounds, transform=src.transform)
        window = Window(math.floor(window.col_off) - 2, math.floor(window.row_off) - 2,
                        math.ceil(window.width) + 4, math.ceil(window.height) + 4)
        try:
            window = window.intersection(Window(0, 0, src.width, src.height))
        except rasterio.errors.WindowError:
            return destination
        values = src.read(1, window=window, masked=True).astype(np.float32).filled(np.nan)
        configured_nodata = entry.get("nodata")
        if configured_nodata is not None:
            values[values == configured_nodata] = np.nan
        if categorical:
            finite = values[np.isfinite(values)]
            if not np.equal(finite, np.rint(finite)).all():
                raise ValueError(f"Non-integer category values in {entry['path']}")
            unknown = set(np.unique(finite).astype(int)) - set(entry["palette"])
            if unknown:
                raise ValueError(f"Class IDs missing from palette: {sorted(unknown)}")
        reproject(values, destination, src_transform=src.window_transform(window), src_crs=src.crs,
                  src_nodata=np.nan, dst_transform=transform, dst_crs=crs,
                  dst_nodata=np.nan,
                  resampling=Resampling.nearest if categorical else Resampling.bilinear)
    return destination


def burn(geometries, shape, transform):
    shapes = [(geom, 1) for geom in geometries if not geom.is_empty]
    if not shapes:
        return np.zeros(shape, dtype=bool)
    return rasterize(shapes, out_shape=shape, transform=transform,
                     fill=0, dtype="uint8").astype(bool)


def overlay_classes(entry):
    """Normalize a tier palette or ordered, right-inclusive numeric intervals."""
    if not entry.get("field") or not entry.get("label"):
        raise ValueError("Choropleth requires field and label")
    palette = entry.get("palette")
    breaks = entry.get("breaks")
    if not isinstance(palette, dict) or not palette:
        raise ValueError("Choropleth requires a nonempty palette")
    if breaks is not None:
        if (not isinstance(breaks, list) or len(breaks) + 1 != len(palette)
                or any(not math.isfinite(float(v)) for v in breaks)
                or any(float(a) >= float(b) for a, b in zip(breaks, breaks[1:]))):
            raise ValueError("Numeric breaks must increase and define one interval per palette entry")
    classes = []
    for key, style in palette.items():
        color(style["color"])
        classes.append({"value": str(key), "label": str(style["label"]), "color": style["color"]})
    return classes


def drape(frame, entry, shape, transform):
    classes = overlay_classes(entry)
    field = entry["field"]
    if field not in frame or not frame.geom_type.isin(["Polygon", "MultiPolygon"]).all():
        raise ValueError(f"Choropleth needs polygon features with field {field}")
    lookup = {item["value"]: i for i, item in enumerate(classes, 1)}
    breaks = np.asarray(entry["breaks"], float) if "breaks" in entry else None
    shapes = []
    for geom, value in zip(frame.geometry, frame[field]):
        if value is None or value == entry.get("nodata") or (isinstance(value, float) and np.isnan(value)):
            continue
        if breaks is not None:
            if not math.isfinite(float(value)):
                raise ValueError(f"Invalid numeric value for {field}")
            index = int(np.searchsorted(breaks, float(value))) + 1
        else:
            key = str(int(value)) if isinstance(value, float) and value.is_integer() else str(value)
            if key not in lookup:
                raise ValueError(f"Unknown tier {key!r} in {field}")
            index = lookup[key]
        shapes.append((geom, index))
    grid = (rasterize(shapes, out_shape=shape, transform=transform, fill=0, dtype="int32")
            if shapes else np.zeros(shape, dtype=np.int32))
    return grid, classes


def prepare(config, output):
    roi = read_vector(config["roi"], 4326)
    if roi.empty or not roi.geometry.geom_type.isin(["Polygon", "MultiPolygon"]).all():
        raise ValueError("ROI must contain watershed polygons")
    if config["roi"].get("field"):
        field = config["roi"]["field"]
        roi = roi[roi[field].astype(str) == str(config["roi"]["value"])]
        if roi.empty:
            raise ValueError("Configured watershed identifier is absent")
    centre = unary_union(roi.geometry).centroid
    crs = CRS.from_epsg(utm_epsg(centre.x, centre.y))
    roi = roi.to_crs(crs)
    selected = unary_union(roi.geometry)
    left, bottom, right, top = selected.bounds
    span = max(right - left, top - bottom) + 2 * float(config["render"]["buffer_m"])
    cx, cy = (left + right) / 2, (bottom + top) / 2
    bounds = (cx - span / 2, cy - span / 2, cx + span / 2, cy + span / 2)
    n = int(config["render"]["grid_size"])
    transform = from_bounds(*bounds, n, n)
    shape = (n, n)
    dem = align_raster(config["dem"], shape, transform, crs, categorical=False)
    valid_dem = np.isfinite(dem)
    roi_mask = burn([selected], shape, transform)
    if not valid_dem[roi_mask].all():
        raise ValueError("DEM does not cover the complete selected watershed")
    if valid_dem.mean() < 0.95:
        raise ValueError("DEM covers less than 95% of the display extent; reduce buffer or enlarge source")
    # Missing edge cells remain transparent. A below-domain fill avoids spikes.
    floor = float(np.nanmin(dem))
    terrain = np.where(valid_dem, dem - floor, -1).astype(np.float32)
    prepared = {"heightmap": terrain, "valid_dem": valid_dem, "roi_mask": roi_mask,
                "roi_outline": burn([selected.boundary.buffer(span / n * 1.2)], shape, transform)}
    sources = []
    for entry in [config["dem"], config["roi"], *config.get("layers", []),
                  *(p["lulc"] for p in config["periods"])]:
        sources.append({"path": entry["path"], "sha256": file_hash(entry["path"]),
                        "source_url": entry.get("source_url"), "stac_item": entry.get("stac_item")})
    layers = []
    extent = box(*bounds)
    for entry in config.get("layers", []):
        frame = read_vector(entry, crs, bounds=bounds)
        frame = frame[frame.intersects(extent)]
        style = entry["style"]
        if style not in {"boundary", "line", "polygon", "point", "choropleth"}:
            raise ValueError(f"Unknown vector style: {style}")
        geoms = frame.geometry.intersection(extent)
        if style == "boundary":
            geoms = geoms.boundary.buffer(span / n * 0.55)
        elif style == "line":
            geoms = geoms.buffer(span / n * 0.75)
        elif style == "point":
            if not frame.geometry.geom_type.isin(["Point", "MultiPoint"]).all():
                raise ValueError(f"Point markers require point geometries: {entry['id']}")
            geoms = geoms.buffer(span / n * 1.8)
        key = "layer_" + entry["id"]
        if key in prepared:
            raise ValueError(f"Duplicate layer id: {entry['id']}")
        if style == "choropleth":
            prepared[key], classes = drape(frame, entry, shape, transform)
            entry = dict(entry, classes=classes)
        else:
            prepared[key] = burn(geoms, shape, transform)
        layers.append({**entry, "count_in_extent": len(frame),
                       "count_in_watershed": int(frame.intersects(selected).sum())})
    common = valid_dem.copy()
    for period in config["periods"]:
        data = align_raster(period["lulc"], shape, transform, crs, categorical=True)
        prepared["lulc_" + period["id"]] = data
        common &= np.isfinite(data)
    if not common[roi_mask].any():
        raise ValueError("No common valid LULC cells in the selected watershed")
    prepared["comparison_valid"] = common
    np.savez_compressed(output / "prepared.npz", **prepared)
    metadata = {"crs": crs.to_string(), "bounds": list(bounds), "shape": list(shape),
                "transform": list(transform)[:6], "span_m": span,
                "cell_size_m": span / n, "elevation_offset_m": floor,
                "elevation_range_m": [floor, float(np.nanmax(dem))],
                "valid_dem_fraction": float(valid_dem.mean()),
                "common_lulc_fraction_in_roi": float(common[roi_mask].mean()),
                "sources": sources, "layers": layers,
                "resampling": {"dem": "bilinear", "lulc": "nearest"},
                "purpose": "Display grid; not an analytical replacement for source rasters"}
    (output / "grid.json").write_text(json.dumps(metadata, indent=2))
    return prepared, metadata


def terrain_colors(prepared):
    height = prepared["heightmap"]
    valid = prepared["valid_dem"]
    low, high = np.quantile(height[valid], [0.02, 0.98])
    normalized = np.clip((height - low) / max(high - low, 1), 0, 1)
    stops = np.array([[89, 118, 96], [177, 176, 134], [228, 222, 193]], dtype=np.float32)
    rgb = np.stack([np.interp(normalized, [0, .5, 1], stops[:, c]) for c in range(3)], -1)
    return np.concatenate([rgb.astype(np.uint8), (valid * 255).astype(np.uint8)[..., None]], -1)


def texture(prepared, config, metadata, period=None, *, water=False, context=True):
    rgba = terrain_colors(prepared)
    if period is not None:
        data = prepared["lulc_" + period["id"]]
        valid = prepared["comparison_valid"]
        # Missing comparisons stay neutral, explicitly labelled in the legend.
        rgba[prepared["valid_dem"] & ~valid, :3] = [191, 191, 191]
        if water:
            rgba[valid, :3] = [216, 218, 204]
        for value, style in period["lulc"]["palette"].items():
            if water and value not in period["water_classes"]:
                continue
            rgba[(data == value) & valid, :3] = color(style["color"])
    if context:
        for entry in metadata["layers"]:
            grid = prepared["layer_" + entry["id"]]
            if entry["style"] == "choropleth":
                for index, item in enumerate(entry["classes"], 1):
                    rgba[grid == index, :3] = color(item["color"])
            else:
                rgba[grid, :3] = color(entry["color"])
    rgba[prepared["roi_outline"], :3] = [255, 204, 70]
    rgba[~prepared["valid_dem"], 3] = 0
    return np.ascontiguousarray(rgba)
