"""Bounded CoRE Stack sample downloads. Production runs use local files."""

from __future__ import annotations

import json
import math
import re
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urljoin, urlsplit, urlunsplit

import requests


STAC_ROOT = "https://catalog.stac.core-stack.org/catalog.json"
GEOSERVER = "https://geoserver.core-stack.org:8443/geoserver"


def discover_local_scene_inputs(state, district, block, *, bbox=None, mws_id=None, search_roots=None):
    """Return JSON-safe local paths, selected watershed and matching SHRUG overlays."""
    from ._local import inspect_inputs

    return inspect_inputs(state, district, block, bbox=bbox, mws_id=mws_id,
                          search_roots=search_roots)


def _checked_bbox(bounds):
    west, south, east, north = map(float, bounds)
    if not (-180 <= west < east <= 180 and -80 <= south < north <= 84):
        raise ValueError("Expected WGS84 west < east and south < north within UTM limits")
    return [west, south, east, north]


def _lookup(text, hints):
    """Retain decoded coordinates even when the matching village has a different centre."""
    from utilities.fuzzy_search import resolve_admin_hierarchy_fuzzy, search_anything

    if not text:
        return resolve_admin_hierarchy_fuzzy(**hints), {}
    response = search_anything(text, **hints, include_nearby=False, include_codes=False)
    parsed = response["parsed_query"]
    hits = [r for r in response["results"] if r.get("centroid") and
            r["match_meta"].get("confidence") in {"exact", "high"} and
            r["match_meta"].get("hierarchy_score", 0) >= 0]
    if parsed.get("lat") is not None:
        return resolve_admin_hierarchy_fuzzy(lat=parsed["lat"], lon=parsed["lon"],
                                             gazetteer_path=hints["gazetteer_path"]), parsed
    if parsed.get("query_kind") == "domain_id" or parsed.get("type_hints"):
        if hits:
            hit = hits[0]
            return {**hit["hierarchy"], "centroid": hit["centroid"], "bbox": hit.get("bbox"),
                    "entity_type": hit["entity_type"], "resolved": True}, parsed
    admin = resolve_admin_hierarchy_fuzzy(q=text, **hints)
    if admin["resolved"]:
        return admin, parsed
    # Free-form street addresses may have an unindexed house/street prefix.
    parts = re.sub(r"\b[1-8]\d{2}[ -]?\d{3}\s*$", "", text).strip(", -").split(",")
    for start in range(max(0, len(parts) - 3), len(parts) - 1):
        suffix = ",".join(parts[start:]).strip()
        if suffix and suffix != text:
            admin = resolve_admin_hierarchy_fuzzy(q=suffix, **hints)
            if admin["resolved"]:
                return admin, parsed
    if hits:
        hit = hits[0]
        return {**hit["hierarchy"], "centroid": hit["centroid"], "bbox": hit.get("bbox"),
                "entity_type": hit["entity_type"], "resolved": True}, parsed
    if parsed.get("pincode_hint") and parsed["query_kind"] != "domain_id":
        return _lookup(str(parsed["pincode_hint"]), hints)
    return admin, parsed


def resolve_location_to_forge3d_scope(query=None, *, state=None, district=None, block=None,
                                      code=None, mws_id=None, bbox=None, pad_km=5.0, data_root=None):
    """Resolve an offline gazetteer match to WGS84 bounds and canonical layer slugs."""
    from shapely.geometry import Point, box
    from utilities.fuzzy_search import parse_universal_query, resolve_admin_hierarchy_fuzzy
    from utilities.location_codes import build_point_location_codes
    from ._local import data_roots, project, slug, _watershed

    padding = float(pad_km) * 1000
    if not math.isfinite(padding) or padding < 0:
        raise ValueError("pad_km must be finite and non-negative")
    bounds = _checked_bbox(bbox) if bbox is not None else None
    if query and code:
        raise ValueError("Supply either query or code")
    text = str(code or query or "").strip()
    if not any((text, state, district, block, mws_id, bounds)):
        raise ValueError("Supply a location, administrative name, watershed ID or bbox")
    if mws_id:
        text = f"CS-MWS:{mws_id}"
    elif not text and bounds:
        centre = box(*bounds).centroid
        text = f"{centre.y},{centre.x}"
    parsed = parse_universal_query(text)
    if parsed.id_kind == "mws_id":
        mws_id = parsed.id_value
    roots = data_roots(data_root)
    index = next((p for root in roots for p in
                  (root / "base_resources/search/cs_pan_india_fuzzy_gazetteer.sqlite",
                   root / "search/cs_pan_india_fuzzy_gazetteer.sqlite") if p.is_file()), None)
    hints = dict(state=state, district=district, tehsil=block, gazetteer_path=index)
    admin, details = _lookup(text, hints)
    point = details.get("offset_point") or details
    anchor = admin.get("centroid") or {}
    source = admin.get("entity_type") or parsed.query_kind
    if point.get("lat") is not None:
        anchor = point
        source = details["query_kind"]
    geom = None
    if mws_id:
        local = discover_local_scene_inputs(state, district, block, mws_id=mws_id, search_roots=roots)
        if local["roi"]:
            _, geom = _watershed(local["roi"]["path"], None, mws_id)
        elif admin.get("entity_type") == "mws" and admin.get("bbox"):
            geom = box(*admin["bbox"])
        elif not anchor:
            raise ValueError(f"Unknown watershed ID {mws_id!r}")
        if geom is not None:
            anchor = {"lon": geom.representative_point().x, "lat": geom.representative_point().y}
        source = "mws_id"
    if bounds:
        centre = box(*bounds).centroid
        anchor = {"lon": centre.x, "lat": centre.y}
        source = "bbox"
    if not anchor:
        raise ValueError(f"No confident local match for {text or block or district or state!r}. "
                         "Include a district, state, PIN or coordinates.")
    lat, lon = float(anchor["lat"]), float(anchor["lon"])
    if not (-80 <= lat <= 84 and -180 <= lon <= 180):
        raise ValueError("Location is outside the UTM domain")
    if mws_id or not admin.get("tehsil") or bounds or details.get("offset_point"):
        reverse = resolve_admin_hierarchy_fuzzy(lat=lat, lon=lon, gazetteer_path=index)
        if reverse.get("resolved") and reverse.get("tehsil"):
            admin = reverse
    names = [slug(admin.get(key) or hint) or None for key, hint in
             (("state", state), ("district", district), ("tehsil", block))]
    epsg = (32600 if lat >= 0 else 32700) + min(60, int((lon + 180) // 6) + 1)
    if bounds is None:
        if geom is None:
            geom = Point(lon, lat)
        if not padding and geom.geom_type == "Point":
            raise ValueError("Use positive pad_km for a point location")
        metric = project(geom, 4326, epsg)
        buffered = metric.buffer(padding, resolution=64) if padding else metric
        bounds = _checked_bbox(project(buffered, epsg, 4326).bounds)
    local = discover_local_scene_inputs(*names, bbox=bounds, mws_id=mws_id, search_roots=roots)
    codes = build_point_location_codes(lat, lon, state=names[0], district=names[1], tehsil=names[2],
                                       entity_type="mws" if mws_id else None, entity_id=mws_id)
    return {"state": names[0], "district": names[1], "block": names[2],
            "roi_source": source, "mws_id": mws_id, "bbox": bounds, "utm_epsg": epsg,
            "latitude": lat, "longitude": lon, "location_codes": codes,
            "local_files_discovered": local, "ready_for_local_run": local["ready_for_local_run"]}


def with_query(url, **updates):
    parts = urlsplit(url)
    query = dict(parse_qsl(parts.query))
    query.update(updates)
    return urlunsplit(parts._replace(query=urlencode(query)))


def read_json(session, url):
    response = session.get(url, timeout=(15, 90))
    response.raise_for_status()
    return response.json()


def find_collection(session, state, district, block, root=STAC_ROOT):
    """Traverse static child links; this catalogue has no /search endpoint."""
    url = root
    for slug in ("tehsil_wise", state, district, block):
        doc = read_json(session, url)
        matches = [
            link for link in doc["links"]
            if link["rel"] == "child"
            and Path(urlsplit(link["href"]).path).parts[-2] == slug
        ]
        if len(matches) != 1:
            raise ValueError(f"Expected one STAC child {slug!r} under {url}")
        url = urljoin(url, matches[0]["href"])
    return url, read_json(session, url)


def download(session, url, path, kind, *, max_bytes=100 * 1024 * 1024):
    """Download atomically, rejecting OGC exception bodies and partial files."""
    import rasterio

    path = Path(path)
    temporary = path.with_suffix(path.suffix + ".part")
    total = 0
    try:
        with session.get(url, timeout=(15, 120), stream=True) as response:
            response.raise_for_status()
            with temporary.open("wb") as output:
                for chunk in response.iter_content(1024 * 1024):
                    total += len(chunk)
                    if total > max_bytes:
                        raise ValueError(f"Download exceeds {max_bytes} bytes: {url}")
                    output.write(chunk)
        if kind == "raster":
            with rasterio.open(temporary) as src:
                if not src.crs or src.count != 1:
                    raise ValueError("Expected a single-band raster with a CRS")
        else:
            doc = json.loads(temporary.read_text())
            if doc.get("type") != "FeatureCollection":
                raise ValueError("Expected GeoJSON FeatureCollection")
            if doc.get("numberReturned", len(doc["features"])) >= 10000:
                raise ValueError("Sample may be truncated; use a smaller bounding box")
        temporary.replace(path)
    except Exception:
        temporary.unlink(missing_ok=True)
        raise
    return {"path": str(path.resolve()), "source_url": url,
            "downloaded_at": datetime.now(timezone.utc).isoformat(), "bytes": total}


def fetch_demo(destination, *, state="jharkhand", district="dumka", block="masalia",
               bbox=(87.08, 24.10, 87.18, 24.20), years=(2017, 2023), offline=False, mws_id=None):
    """Create a local manifest using real elevation and STAC-selected layers.

    The WCS 1.0 request bounds the download at 512 cells per axis; the manifest
    records this display sampling. All numerical analysis remains upstream.
    """
    if offline:
        raise ValueError("Offline mode forbids sample downloads")
    import geopandas as gpd
    import yaml
    from shapely.geometry import Point

    destination = Path(destination).resolve()
    destination.mkdir(parents=True, exist_ok=True)
    config_path = destination / "scene.yaml"
    if config_path.exists():
        raise FileExistsError(f"Sample already exists: {config_path}; choose a new folder")
    session = requests.Session()
    session.headers["User-Agent"] = "CoREStack-forge3d-local/1"
    collection_url, collection = find_collection(session, state, district, block)
    prefix = f"{state}_{district}_{block}_"

    def item(suffix):
        expected = prefix + suffix
        links = [x for x in collection["links"] if x["rel"] == "item"
                 and Path(x["href"]).stem == expected]
        if len(links) != 1:
            raise ValueError(f"STAC item {expected!r} is unavailable")
        url = urljoin(collection_url, links[0]["href"])
        doc = read_json(session, url)
        (destination / f"{suffix}.stac.json").write_text(json.dumps(doc, indent=2))
        return doc, url

    bbox_text = ",".join(str(v) for v in bbox)

    def vector(suffix, filename):
        doc, item_url = item(suffix)
        url = with_query(doc["assets"]["data"]["href"],
                         bbox=bbox_text + ",EPSG:4326", srsName="EPSG:4326",
                         maxFeatures="10000")
        result = download(session, url, destination / filename, "vector")
        result["stac_item"] = item_url
        return result

    watersheds = vector("water_balance_fortnightly_vector", "watersheds.geojson")
    frame = gpd.read_file(watersheds["path"], engine="fiona")
    if frame.empty:
        raise ValueError("No watersheds in the sample bounding box")
    centre = Point((bbox[0] + bbox[2]) / 2, (bbox[1] + bbox[3]) / 2)
    metric = frame.to_crs(frame.estimate_utm_crs())
    centre_metric = gpd.GeoSeries([centre], crs=4326).to_crs(metric.crs).iloc[0]
    containing = metric[metric.geometry.covers(centre_metric)]
    index = (containing.index[0] if not containing.empty
             else metric.geometry.distance(centre_metric).idxmin())
    if mws_id is not None:
        matched = frame.index[frame["uid"].astype(str) == str(mws_id)]
        if len(matched) != 1:
            raise ValueError("Requested MWS ID missing or duplicated in download")
        index = matched[0]
    roi = frame.loc[[index], ["uid", "geometry"]]
    roi.to_file(destination / "roi.geojson", driver="GeoJSON", engine="fiona")
    roi_bounds = roi.total_bounds
    if (roi_bounds[0] < bbox[0] or roi_bounds[1] < bbox[1]
            or roi_bounds[2] > bbox[2] or roi_bounds[3] > bbox[3]):
        raise ValueError("Selected watershed extends beyond download bbox; enlarge --bbox")

    # The DEM workspace contains elevation; the terrain workspace contains classes.
    dem_url = GEOSERVER + "/dem/wcs?" + urlencode({
        "service": "WCS", "version": "1.0.0", "request": "GetCoverage",
        "coverage": f"dem:{district}_{block}_dem_raster", "crs": "EPSG:4326",
        "response_crs": "EPSG:4326", "bbox": bbox_text,
        "width": 512, "height": 512, "format": "GeoTIFF",
    })
    dem = download(session, dem_url, destination / "dem.tif", "raster")
    dem.update(kind="elevation", units="m", display_sampling="WCS 512 x 512")
    layers = [{"id": "watersheds", "label": "Micro-watershed boundaries",
               "style": "boundary", "color": "#ffffff", **watersheds}]
    for suffix, name, label, style, color in [
        ("drainage_lines_vector", "drainage", "Drainage lines", "line", "#39c5ef"),
        ("surface_water_bodies_vector", "waterbodies", "Mapped waterbodies", "polygon", "#127ab8"),
        ("nrega_vector", "interventions", "NREGA assets", "point", "#f438a0"),
        ("antyodaya_2020_vector", "villages", "Village boundaries (2020)", "boundary", "#666666"),
    ]:
        layers.append({"id": name, "label": label, "style": style, "color": color,
                       **vector(suffix, name + ".geojson")})
    periods = []
    for year in years:
        doc, item_url = item(f"land_use_land_cover_raster_{year}")
        parts = urlsplit(doc["assets"]["data"]["href"])
        coverage = dict(parse_qsl(parts.query))["CoverageId"]
        url = urlunsplit(parts._replace(query=urlencode({
            "service": "WCS", "version": "1.0.0", "request": "GetCoverage",
            "coverage": coverage, "crs": "EPSG:4326", "response_crs": "EPSG:4326",
            "bbox": bbox_text, "width": 512, "height": 512, "format": "GeoTIFF",
        })))
        raster = download(session, url, destination / f"lulc_{year}.tif", "raster")
        raster["stac_item"] = item_url
        palette = {entry["value"]: {"color": "#" + entry["color_hint"],
                   "label": entry["name"].replace("_", " ")}
                   for entry in doc["assets"]["data"]["classification:classes"]}
        periods.append({"id": str(year), "label": f"{year}–{str(year + 1)[-2:]}",
                        "lulc": {**raster, "palette": palette, "nodata": 0},
                        "water_classes": [2, 3, 4]})
    config = {
        "title": f"{block.title()} · watershed {roi.iloc[0]['uid']}",
        "output_root": "runs", "dem": dem,
        "roi": {"path": str((destination / 'roi.geojson').resolve()),
                "source_url": watersheds["source_url"]},
        "layers": layers, "periods": periods,
        "render": {"grid_size": 384, "buffer_m": 600, "size": [1280, 800],
                   "report_size": [2000, 1250], "samples": 2,
                   "vertical_exaggeration": 2.0,
                   "camera": {"azimuth_deg": 135, "polar_deg": 55,
                              "distance_factor": 1.65, "fov_deg": 45}},
        "flyover": {"enabled": True, "seconds": 12, "fps": 12,
                    "azimuth_sweep_deg": 75, "size": [1280, 720]},
        "attribution": "CoRE Stack · public STAC/GeoServer datasets",
        "notes": ["Display rasters requested at 512 × 512; use native local inputs for production.",
                  "NREGA markers are recorded asset locations; construction status is not inferred.",
                  "Water comparison uses seasonal-water classes in each annual LULC raster."],
    }
    config_path.write_text(yaml.safe_dump(config, sort_keys=False, allow_unicode=True))
    return config_path
