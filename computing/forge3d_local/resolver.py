"""Resolve locations and inventory scene inputs without contacting any service."""

import re
from pathlib import Path

import rasterio
import yaml
from rasterio.warp import transform_bounds
from shapely.ops import unary_union
from shapely.geometry import Point, box

from utilities.fuzzy_search import (
    parse_universal_query, resolve_admin_hierarchy_fuzzy, search_anything,
)
from utilities.location_codes import (
    encode_digipin, encode_olc, is_valid_digipin, parse_location_code_input,
)
from utilities.pipelines.data_paths import resolve_data_path

from .prepare import load_config, read_vector, utm_epsg

SHRUG = ("pm25", "rwi", "viirs_nightlights", "vcf_forest",
         "secc_consumption", "economic_census")


def _slug(name):
    return re.sub(r"[^\w]+", "_", name.casefold()).strip("_")


def _place(text, state=None, district=None, block=None):
    # Try the whole name first to preserve multi-word tehsils.
    name = re.sub(r"\b(?:vill(?:age)?|dist(?:rict)?|block|tehsil|\d{6})\b",
                  " ", text, flags=re.I)
    name = " ".join(name.replace(",", " ").split())
    name = name.replace("मासलिया", "Masalia")
    words = name.split()
    for i in range(len(words), 0, -1):
        if i < len(words) and district:
            break
        result = resolve_admin_hierarchy_fuzzy(
            state=state, district=district or " ".join(words[i:]) or None,
            tehsil=" ".join(words[:i]))
        if result.get("resolved") and result.get("tehsil"):
            return result
    return resolve_admin_hierarchy_fuzzy(q=text, state=state, district=district, tehsil=block)


def _location(q, code, mws_id, lat, lon, state, district, block):
    if (lat is None) != (lon is None):
        raise ValueError("Supply both lat and lon")
    raw = (code or q or "").strip()
    parsed = parse_universal_query(raw)
    if parsed.id_kind == "mws_id":
        mws_id = parsed.id_value
    compass = re.fullmatch(r"(\d+(?:\.\d+)?)\s*°?\s*N[ ,]+(\d+(?:\.\d+)?)\s*°?\s*E", raw, re.I)
    if raw.upper().startswith("CS-MWS:") and "@" not in raw:
        mws_id = raw.split(":", 1)[1]
    elif compass:
        lat, lon = map(float, compass.groups())
    elif code or ("+" in raw or raw.upper().startswith(("CS-", "DIGIPIN"))
                  or (not mws_id and is_valid_digipin(raw))):
        def locality(label):
            centre = _place(label).get("centroid")
            if centre:
                return centre["lat"], centre["lon"], label

        if "+" in raw and raw.index("+") < 8 and block and lat is None:
            ref = _place(block, state, district).get("centroid")
            if ref:
                lat, lon = ref["lat"], ref["lon"]
        decoded = parse_location_code_input(raw, ref_lat=lat, ref_lon=lon,
                                            locality_resolver=locality)
        lat, lon = decoded.latitude, decoded.longitude
        if decoded.entity_type == "mws":
            mws_id = decoded.entity_id
    elif parsed.lat is not None:
        lat, lon = parsed.lat, parsed.lon

    target = None
    if mws_id:
        matches = search_anything(str(mws_id), types=["mws"], include_codes=False,
                                  include_nearby=False)["results"]
        match = next((r for r in matches if str(r["entity_id"]) == str(mws_id)), None)
        if match:
            target = match.get("bbox")
            centre = match["centroid"]
            lat, lon = centre["lat"], centre["lon"]
        elif lat is None and not block:
            raise ValueError(f"Unknown local MWS ID: {mws_id}")
    if lat is not None:
        if not encode_digipin(lat, lon):
            raise ValueError("Coordinates outside DIGIPIN coverage")
        admin = resolve_admin_hierarchy_fuzzy(lat=lat, lon=lon)
    elif raw and not mws_id:
        admin = _place(raw, state, district, block)
    elif block:
        admin = _place(block, state, district)
    else:
        raise ValueError("Supply a location query, code, MWS ID, coordinates or block")
    if not admin.get("resolved") or not all(admin.get(k) for k in ("state", "district", "tehsil")):
        raise ValueError("No unambiguous local block found. Supply state, district and block.")
    point = Point(lon, lat) if lat is not None else None
    if point is None and admin.get("entity_type") in {"village", "gram_panchayat"}:
        point = Point(admin["centroid"]["lon"], admin["centroid"]["lat"])
    return admin, point, mws_id, target


def _inventory(state, district, block):
    def locations(relative):
        return list(dict.fromkeys(resolve_data_path(f"{root}/{relative}")
                                  for root in ("{DATA_DIR}", "data")))

    folders = {p for root in locations("forge3d") if root.is_dir() for p in root.iterdir()
               if p.is_dir() and f"_{block}_" in f"_{_slug(p.name)}_"}
    folders.update(locations(f"layers/{state}/{district}/{block}"))
    files = sorted({str(p) for folder in folders for p in folder.rglob("*")
                    if p.is_file() and "runs" not in p.relative_to(folder).parts
                    and p.suffix.lower() in {".gpkg", ".geojson", ".json", ".yaml", ".yml",
                                             ".tif", ".tiff", ".shp", ".csv", ".parquet"}})
    admin = next((str(p) for p in locations("base_resources/cs_admin_standard.gpkg")
                  if p.is_file()), None)
    shrug = {}
    for family in SHRUG:
        paths = {Path(p) for p in files if family in Path(p).parts and p.endswith(".gpkg")}
        for prefix in ("base_resources/shrug", "shrug", "base_resources", f"layers/{state}",
                       f"layers/{state}/{district}", "layers", ""):
            for folder in locations(str(Path(prefix) / family)):
                paths.update(folder.rglob("*.gpkg"))
        shrug[family] = sorted(str(p) for p in paths if p.is_file())
    return {"files": files, "admin": admin, "shrug": shrug}


def _select(config, point, mws_id):
    """Never substitute the sample watershed for a different requested feature."""
    entries = [config["roi"]]
    entries.extend(e for e in config.get("layers", []) if e["id"] == "watersheds")
    for entry in entries:
        frame = read_vector(entry, 4326)
        field = entry.get("field") or "uid"
        if mws_id:
            if field not in frame:
                continue
            frame = frame[frame[field].astype(str) == str(mws_id)]
        elif point is not None:
            frame = frame[frame.geometry.covers(point)]
        elif entry.get("field"):
            frame = frame[frame[field].astype(str) == str(entry["value"])]
        if frame.empty:
            continue
        if field in frame and (point is not None or mws_id or len(frame) == 1):
            uid = str(frame.iloc[0][field])
            config["roi"] = dict(entry, field=field, value=uid)
            frame = frame[frame[field].astype(str) == uid]
            config["mws_id"] = uid
            if entry is not entries[0]:
                config["title"] = f"Watershed {uid}"
        elif entry is not entries[0] or (point is not None and len(frame) > 1):
            continue
        return unary_union(frame.geometry)
    return None


def resolve_scene(q=None, *, code=None, mws_id=None, lat=None, lon=None,
                  state=None, district=None, block=None, offline=False, config_path=None):
    """Always local. Return a location inventory even when render inputs are absent."""
    if offline:
        from pyproj import network
        network.set_network_enabled(False)
    admin, point, mws_id, target = _location(q, code, mws_id, lat, lon, state, district, block)
    state, district, block = (_slug(admin[k]) for k in ("state", "district", "tehsil"))
    inventory = _inventory(state, district, block)
    paths = [Path(p) for p in inventory["files"] if re.fullmatch(r"scene(?:_v\d+)?\.ya?ml", Path(p).name)]

    def version(path):
        match = re.search(r"_v(\d+)$", path.stem)
        return int(match[1]) if match else 0

    paths.sort(key=version, reverse=True)
    config = {}
    bounds = target or admin.get("bbox")
    centre = point if point is not None else Point(admin["centroid"]["lon"], admin["centroid"]["lat"])
    issues = []
    for path in ([Path(config_path)] if config_path else paths):
        try:
            scene = load_config(path)
            geometry = _select(scene, point, mws_id)
            if geometry is None:
                continue
            if point is None and bounds and not geometry.intersects(box(*bounds)):
                continue
            if geometry.geom_type not in {"Polygon", "MultiPolygon"} or geometry.is_empty:
                raise ValueError("Expected a watershed polygon")
            for entry in [scene["dem"], *(p["lulc"] for p in scene["periods"])]:
                with rasterio.open(entry["path"], driver="GTiff") as src:
                    if not src.crs or src.count != 1:
                        raise ValueError(f"Invalid single-band raster: {entry['path']}")
                    footprint = box(*transform_bounds(src.crs, 4326, *src.bounds))
                    if not footprint.intersects(geometry) or (
                            entry is scene["dem"] and not footprint.covers(geometry)):
                        raise ValueError(f"Insufficient raster coverage: {entry['path']}")
            config = scene
            bounds, centre = geometry.bounds, geometry.centroid
            break
        except (ValueError, OSError, KeyError, yaml.YAMLError) as exc:
            issues.append(f"{path}: {exc}")
    if not bounds or not (bounds[0] < bounds[2] and bounds[1] < bounds[3]):
        raise ValueError("Missing or invalid local bounds")
    lon, lat = centre.x, centre.y
    config.update(state=state, district=district, block=block, bbox=list(bounds),
                  center={"lat": lat, "lon": lon}, utm_epsg=utm_epsg(lon, lat),
                  olc=encode_olc(lat, lon), digipin=encode_digipin(lat, lon, strict=True),
                  local_files=inventory, ready=bool(config), issues=issues)
    if mws_id:
        config["mws_id"] = mws_id
    if not config["ready"]:
        issues.append("No matching local scene with DEM, watershed and two classified LULC periods")
    return config


def scene_yaml(scene):
    return yaml.safe_dump(scene, sort_keys=False, allow_unicode=True)
