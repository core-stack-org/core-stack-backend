"""Read-only inspection of bounded Forge3D caches and CoRE Stack layer trees."""

from __future__ import annotations

import os
import re
from pathlib import Path

import fiona
import rasterio
from pyproj import Transformer
from rasterio.warp import transform_bounds
from shapely.geometry import Point, box, shape
from shapely.ops import transform

SHRUG = ("pm25", "rwi", "viirs_nightlights", "vcf_forest", "secc_consumption", "economic_census")
CONTEXT = {
    "drainage": ("Drainage lines", "line", "#39c5ef"),
    "waterbodies": ("Mapped waterbodies", "polygon", "#127ab8"),
    "interventions": ("NREGA assets", "point", "#f438a0"),
    "villages": ("Village boundaries", "boundary", "#666666"),
}


def slug(value):
    return re.sub(r"[^a-z0-9]+", "_", str(value or "").lower()).strip("_")


def data_roots(search_roots=None):
    if search_roots is None:
        from computing.config_loader import DATA_DIR, PROJECT_ROOT
        search_roots = (DATA_DIR, PROJECT_ROOT / "data")
    if isinstance(search_roots, (str, Path)):
        search_roots = [search_roots]
    return list(dict.fromkeys(Path(p).expanduser().resolve() for p in search_roots))


def _allowed(name):
    return (name not in {"runs", "legacy", "archive", "quarantine", "account_details.txt"}
            and not name.startswith((".", "HUMAN_NOTES", "PERSONAL_NOTES", "RAW_NOTES",
                                     "STALE_", "DEPRECATED_", "OLD_"))
            and "_NO_AI_EDIT" not in name and "_HUMAN_ONLY" not in name)


def _files(directory):
    for parent, dirs, names in os.walk(directory):
        dirs[:] = sorted(d for d in dirs if _allowed(d))
        for name in sorted(names):
            if _allowed(name) and name.lower().endswith((".tif", ".tiff", ".geojson", ".gpkg")):
                path = Path(parent) / name
                if path.is_file() and all(_allowed(p) for p in path.resolve().parts):
                    yield path


def _groups(root, admin, mws_id):
    """Keep each cache independent. Never combine unrelated DEMs and time series."""
    state, district, block = admin
    forge = root / "forge3d"
    if forge.is_dir():
        for folder in sorted(forge.iterdir()):
            if folder.is_dir() and _allowed(folder.name):
                yield list(_files(folder))
    layers = root / "layers"
    if all(admin):
        files = list(_files(layers.joinpath(*admin)))
        files.extend(_files(root.joinpath("base_layers", "tehsil_mws", *admin)))
        for parent in (layers / state, layers / state / district):
            for key in SHRUG:
                files.extend(_files(parent / key))
        if mws_id:
            files.extend(_files(layers / "mws" / slug(mws_id)))
        yield files
    # Explicit search roots may point straight to a cache or an output bundle.
    if not forge.is_dir() and not layers.is_dir() and not (root / "base_resources").is_dir():
        yield list(_files(root))


def project(geom, source, target):
    if source == target:
        return geom
    return transform(Transformer.from_crs(source, target, always_xy=True).transform, geom)


def _raster_bounds(path):
    with rasterio.open(path) as src:
        if src.count != 1 or not src.crs:
            return None
        return box(*transform_bounds(src.crs, 4326, *src.bounds, densify_pts=21))


def _watershed(path, centre, mws_id):
    """Select an exact UID or a covering polygon, never an arbitrary nearby basin."""
    for layer in fiona.listlayers(path):
        with fiona.open(path, layer=layer) as src:
            if not src.crs or src.schema["geometry"] not in {"Polygon", "MultiPolygon", "Unknown"}:
                continue
            fields = {k.lower(): k for k in src.schema["properties"]}
            field = next((fields[k] for k in ("uid", "mws_id", "mws_uid") if k in fields), None)
            if not field and (mws_id or len(src) != 1):
                continue
            pt = project(centre, 4326, src.crs) if centre else None
            rows = src.filter(bbox=pt.bounds) if pt and not mws_id else src
            for row in rows:
                uid = str(row.properties[field]) if field else None
                if mws_id and uid != str(mws_id) or not row.geometry:
                    continue
                geom = shape(row.geometry)
                if geom.geom_type not in ("Polygon", "MultiPolygon") or not geom.is_valid:
                    continue
                if pt and not mws_id and not geom.covers(pt):
                    continue
                entry = {"path": str(path), "layer": layer}
                if field:
                    entry.update(field=field, value=uid)
                return entry, project(geom, src.crs, 4326)
    return None, None


def _overlays(path, key, bounds):
    for layer in fiona.listlayers(path):
        with fiona.open(path, layer=layer) as src:
            if not src.crs or src.schema["geometry"] not in ("Polygon", "MultiPolygon", "Unknown"):
                continue
            extent = transform_bounds(4326, src.crs, *bounds) if bounds else None
            row = next(src.filter(bbox=extent) if extent else iter(src), None)
            if row and row.geometry and row.geometry.type in ("Polygon", "MultiPolygon"):
                yield {"id": key, "label": "SHRUG 2.2 · " + key.replace("_", " "),
                       "path": str(path), "layer": layer, "style": "boundary", "color": "#845bb3"}


def inspect_inputs(state, district, block, *, bbox, mws_id, search_roots, years=None):
    admin = tuple(map(slug, (state, district, block)))
    roots = data_roots(search_roots)
    centre = box(*bbox).centroid if bbox is not None else None
    admin_file = next((str(p) for root in roots
                       if (p := root / "base_resources/cs_admin_standard.gpkg").is_file()), None)
    best = {"dem": None, "lulc": {}, "watersheds": None, "roi": None, "layers": [],
            "ready_for_local_run": False}
    overlays = {}
    for root in roots:
        for files in _groups(root, admin, mws_id):
            dem, lulc, vectors, layers = [], {}, [], []
            for path in files:
                name = slug(path.stem)
                if path.suffix.lower() in (".tif", ".tiff"):
                    if re.search(r"(^|_)(fabdem|dem|elevation)($|_)", name) and "terrain" not in name:
                        dem.append(path)
                    elif "lulc" in name or "land_use_land_cover" in name:
                        match = re.search(r"(?:^|_)((?:19|20)\d\d)(?:_|$)", name)
                        if match and "cluster" not in name:
                            lulc.setdefault(path.parent, {})[match[1]] = path
                    continue
                key = next((k for k in SHRUG if k in (slug(path.parent.name), name)
                            or name.startswith(k + "_") or ("_" + k + "_") in name), None)
                if key and path.suffix.lower() == ".gpkg":
                    try:
                        for entry in _overlays(path, key, bbox):
                            overlays.setdefault(key, entry)
                    except (ValueError, fiona.errors.FionaError):
                        continue
                elif (name == "roi" or re.search(r"(^|_)(watersheds?|mws|deltag|water_balance)(_|$)", name)):
                    vectors.append(path)
                elif name in CONTEXT:
                    label, style, color = CONTEXT[name]
                    with fiona.open(path) as src:
                        if name == "villages" and "Point" in src.schema["geometry"]:
                            label, style = "Village locations", "point"
                    layers.append(dict(id=name, path=str(path), label=label, style=style, color=color))
            if not vectors and not dem and not lulc:
                continue
            if not centre and not mws_id and admin[2] and not any(
                    admin[2] in slug(str(p.parent)) for p in files):
                continue
            # Prefer a complete v4 pair over v3. Never compare different versions.
            series = sorted(lulc.values(), key=lambda s: (set(map(str, years or ())) <= s.keys(),
                            len(s) >= 2, "v4" in str(next(iter(s.values())).parent), len(s)), reverse=True)
            rasters = series[0] if series else {}
            dem_path = None
            for candidate in dem:
                footprint = _raster_bounds(candidate)
                if footprint is not None and (not centre or footprint.covers(centre)):
                    dem_path = candidate
                    break
            if dem and not dem_path and not mws_id:
                continue
            anchor = centre or (footprint.centroid if dem_path else None)
            roi, geom = None, None
            for vector in sorted(vectors, key=lambda p: p.stem == "roi" if anchor else p.stem != "roi"):
                roi, geom = _watershed(vector, anchor, mws_id)
                if roi:
                    break
            if vectors and not roi:
                continue
            selected_years = list(map(str, years)) if years else sorted(rasters)[::max(1, len(rasters)-1)]
            ready = bool(roi and dem_path and footprint.covers(geom)
                         and len(set(selected_years)) >= 2
                         and all(y in rasters and (area := _raster_bounds(rasters[y])) is not None
                                 and area.intersects(geom) for y in selected_years))
            if ready or not best["ready_for_local_run"] and (roi or not best["roi"]):
                best = {"dem": str(dem_path) if dem_path else None,
                        "lulc": {y: str(p) for y, p in sorted(rasters.items())},
                        "watersheds": roi["path"] if roi else None, "roi": roi,
                        "roi_bounds": list(geom.bounds) if roi else None,
                        "layers": layers, "ready_for_local_run": ready}
    return {**best, "admin": admin_file, "shrug": list(overlays.values())}
