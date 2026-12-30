"""
Reading and checking an uploaded AOI.

Accepted: a GeoJSON body (Geometry, Feature or FeatureCollection), or a
GeoJSON, KML, KMZ, zipped shapefile or GeoPackage upload. The result is one
(Multi)Polygon in EPSG:4326 that passed every limit in settings.

Polygons are taken from whatever holds them: KML folders, multi-geometries,
and closed paths (a boundary drawn with Google Earth's path tool). Pins and
open lines are ignored and counted.
"""

import hashlib
import json
import shutil
import tempfile
import uuid
import zipfile
from dataclasses import dataclass
from pathlib import Path

import geopandas as gpd
import pandas as pd
import pyogrio
import shapely
from django.conf import settings
from pyproj import Geod
from shapely.geometry import MultiPolygon, Polygon, mapping, shape

WGS84 = "EPSG:4326"
# India's bounding box, a coarse first check; the overlap step reports the
# exact share of the AOI that India's watersheds cover.
INDIA_BBOX = shapely.box(68.0, 6.0, 98.0, 38.0)
SHAPEFILE_PARTS = {".shp", ".shx", ".dbf", ".prj", ".cpg"}
MAX_UNZIPPED_BYTES = 100 * 1024 * 1024
UPLOAD_SUFFIXES = {".geojson", ".json", ".kml", ".kmz", ".zip", ".gpkg"}
_GEOD = Geod(ellps="WGS84")


class AoiGeometryError(ValueError):
    """The upload is not a usable AOI; the message is shown to the user."""


@dataclass
class CheckedAoi:
    geometry: MultiPolygon
    area_sqkm: float
    bbox: list
    n_parts: int
    n_vertices: int
    fingerprint: str
    repaired: bool
    ignored: int = 0  # pins and open lines that were not part of the boundary

    def feature_collection(self, properties=None) -> dict:
        return {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "properties": properties or {},
                    "geometry": mapping(self.geometry),
                }
            ],
        }


def geometry_from_geojson(obj) -> gpd.GeoSeries:
    """A GeoJSON body; RFC 7946 coordinates are always EPSG:4326."""
    if isinstance(obj, (str, bytes)):
        try:
            obj = json.loads(obj)
        except ValueError as exc:
            raise AoiGeometryError("The GeoJSON is not valid JSON") from exc
    if not isinstance(obj, dict) or "type" not in obj:
        raise AoiGeometryError("Send a GeoJSON Geometry, Feature or FeatureCollection")
    kind = obj["type"]
    try:
        if kind == "FeatureCollection":
            geoms = [shape(f["geometry"]) for f in obj.get("features", []) if f.get("geometry")]
        elif kind == "Feature":
            geoms = [shape(obj["geometry"])] if obj.get("geometry") else []
        else:
            geoms = [shape(obj)]
    except (KeyError, TypeError, ValueError, AttributeError) as exc:
        raise AoiGeometryError("The GeoJSON geometry could not be read") from exc
    return gpd.GeoSeries(geoms, crs=WGS84)


def geometry_from_upload(uploaded_file) -> gpd.GeoSeries:
    """A GeoJSON, KML, zipped shapefile or GeoPackage file."""
    suffix = Path(uploaded_file.name or "").suffix.lower()
    if suffix not in UPLOAD_SUFFIXES:
        raise AoiGeometryError("Upload a .geojson, .kml, .kmz, .zip (shapefile) or .gpkg file")
    if uploaded_file.size > settings.AOI_MAX_UPLOAD_MB * 1024 * 1024:
        raise AoiGeometryError(f"The file is larger than {settings.AOI_MAX_UPLOAD_MB} MB")

    settings.AOI_TMP_DIR.mkdir(parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix="upload-", dir=settings.AOI_TMP_DIR))
    try:
        src = work / f"upload{suffix}"
        with open(src, "wb") as out:
            for chunk in uploaded_file.chunks():
                out.write(chunk)
        if suffix in (".geojson", ".json"):
            return geometry_from_geojson(src.read_bytes())
        if suffix == ".kmz":
            src = _extract_kml(src, work / "kmz")
        if suffix in (".kml", ".kmz"):
            return _read_all_layers(src)
        if suffix == ".zip":
            src = _extract_shapefile(src, work / "shp")
        return _read_vector(src, source_has_crs=True)
    finally:
        shutil.rmtree(work, ignore_errors=True)


def _extract_shapefile(zip_path: Path, dest: Path) -> Path:
    try:
        archive = zipfile.ZipFile(zip_path)
    except zipfile.BadZipFile as exc:
        raise AoiGeometryError("The .zip file is not a valid archive") from exc
    with archive:
        members = [m for m in archive.infolist() if not m.is_dir()]
        if sum(m.file_size for m in members) > MAX_UNZIPPED_BYTES:
            raise AoiGeometryError("The unzipped shapefile is too large")
        shp_members = [m for m in members if m.filename.lower().endswith(".shp")]
        if len(shp_members) != 1:
            raise AoiGeometryError("The .zip must hold exactly one .shp file")
        stem = shp_members[0].filename[: -len(".shp")]
        dest.mkdir(parents=True)
        for m in members:
            name = m.filename
            if name.startswith(("/", "\\")) or ".." in Path(name).parts:
                raise AoiGeometryError("The .zip holds a path outside its folder")
            m_suffix = Path(name).suffix.lower()
            # Only this shapefile's own parts: parcel.dbf, not parcel_old.dbf.
            if m_suffix not in SHAPEFILE_PARTS or name[: -len(m_suffix)] != stem:
                continue
            # Flatten: write each part under a fixed name, never the archive's path.
            with archive.open(m) as src, open(dest / f"aoi{m_suffix}", "wb") as out:
                shutil.copyfileobj(src, out)
    shp = dest / "aoi.shp"
    if not (dest / "aoi.prj").exists():
        raise AoiGeometryError("The shapefile has no .prj file, so its coordinate system is unknown")
    return shp


def _extract_kml(kmz_path: Path, dest: Path) -> Path:
    """The KML inside a KMZ: doc.kml, or its only .kml file."""
    try:
        archive = zipfile.ZipFile(kmz_path)
    except zipfile.BadZipFile as exc:
        raise AoiGeometryError("The .kmz file is not a valid archive") from exc
    with archive:
        kml = [m for m in archive.infolist() if not m.is_dir() and m.filename.lower().endswith(".kml")]
        chosen = [m for m in kml if m.filename.lower() == "doc.kml"] or kml
        if len(chosen) != 1:
            raise AoiGeometryError("The .kmz must hold one KML document")
        member = chosen[0]
        if member.file_size > MAX_UNZIPPED_BYTES:
            raise AoiGeometryError("The KML inside the .kmz is too large")
        dest.mkdir(parents=True)
        target = dest / "doc.kml"  # never the archive's own path
        with archive.open(member) as src, open(target, "wb") as out:
            shutil.copyfileobj(src, out)
    return target


def _read_all_layers(path: Path) -> gpd.GeoSeries:
    """Every layer of a KML: Google Earth writes each folder as a layer."""
    try:
        names = [row[0] for row in pyogrio.list_layers(path)]
        frames = [gpd.read_file(path, layer=name, engine="pyogrio") for name in names]
    except Exception as exc:  # GDAL raises several types for unreadable files
        raise AoiGeometryError("The file could not be read as KML") from exc
    series = [f.geometry.set_crs(WGS84, allow_override=True) if f.crs is None else f.geometry.to_crs(WGS84)
              for f in frames if not f.empty]
    if not series:
        raise AoiGeometryError("The file holds no features")
    return gpd.GeoSeries(pd.concat(series, ignore_index=True), crs=WGS84)


def _read_vector(path: Path, source_has_crs: bool) -> gpd.GeoSeries:
    try:
        frame = gpd.read_file(path, engine="pyogrio")
    except Exception as exc:  # GDAL raises several types for unreadable files
        raise AoiGeometryError("The file could not be read as a vector layer") from exc
    if frame.crs is None:
        raise AoiGeometryError("The file has no coordinate system")
    return frame.geometry


def check_aoi(geoms: gpd.GeoSeries) -> CheckedAoi:
    """One valid (Multi)Polygon in EPSG:4326 within every configured limit."""
    if geoms.crs is None:
        raise AoiGeometryError("The geometry has no coordinate system")
    geoms = geoms.to_crs(WGS84)
    geoms = geoms[geoms.notna() & ~geoms.is_empty]
    if geoms.empty:
        raise AoiGeometryError("The upload holds no geometry")
    parts, ignored = [], 0
    for g in geoms:
        found = _polygonal_parts(g)
        parts.extend(found)
        ignored += 0 if found else 1
    if not parts:
        raise AoiGeometryError(
            "No polygon found. Draw the boundary as a polygon (in Google Earth, "
            "Add Polygon), not as a pin or an open line"
        )

    geom = shapely.union_all(shapely.force_2d(parts))
    repaired = False
    if not geom.is_valid:
        geom = _polygons_only(shapely.make_valid(geom))
        repaired = True
    geom = _as_multipolygon(geom)
    if geom.is_empty or not geom.is_valid:
        raise AoiGeometryError("The polygon is invalid and could not be repaired")

    n_parts = len(geom.geoms)
    n_vertices = int(shapely.get_num_coordinates(geom))
    if n_parts > settings.AOI_MAX_PARTS:
        raise AoiGeometryError(f"The AOI has {n_parts} parts; the limit is {settings.AOI_MAX_PARTS}")
    if n_vertices > settings.AOI_MAX_VERTICES:
        raise AoiGeometryError(
            f"The AOI has {n_vertices} vertices; the limit is {settings.AOI_MAX_VERTICES}"
        )

    minx, miny, maxx, maxy = geom.bounds
    if max(maxx - minx, maxy - miny) > settings.AOI_MAX_BBOX_DEG:
        raise AoiGeometryError(
            f"The AOI's bounding box is larger than {settings.AOI_MAX_BBOX_DEG}° a side"
        )
    if not geom.intersects(INDIA_BBOX):
        raise AoiGeometryError("The AOI is outside India")

    area_sqkm = geodesic_area_sqkm(geom)
    if area_sqkm * 100 < settings.AOI_MIN_AREA_HA:
        raise AoiGeometryError(f"The AOI is smaller than {settings.AOI_MIN_AREA_HA:g} ha")
    if area_sqkm > settings.AOI_MAX_AREA_SQKM:
        raise AoiGeometryError(
            f"The AOI is {area_sqkm:,.0f} km²; the limit is {settings.AOI_MAX_AREA_SQKM:,.0f} km²"
        )

    return CheckedAoi(
        geometry=geom,
        area_sqkm=round(area_sqkm, 6),
        bbox=[round(v, 7) for v in geom.bounds],
        n_parts=n_parts,
        n_vertices=n_vertices,
        fingerprint=fingerprint(geom),
        repaired=repaired,
        ignored=ignored,
    )


def geodesic_area_sqkm(geom) -> float:
    return abs(_GEOD.geometry_area_perimeter(geom)[0]) / 1e6


def fingerprint(geom) -> str:
    """Same shape, same fingerprint: vertex order and start point do not matter."""
    canonical = shapely.normalize(shapely.set_precision(geom, 1e-7))
    return hashlib.sha256(shapely.to_wkb(canonical, hex=False)).hexdigest()


def _polygonal_parts(geom) -> list:
    """The polygons in a geometry. A closed line counts as one: it is a
    boundary drawn with a path tool. Points and open lines give nothing."""
    if geom is None or geom.is_empty:
        return []
    kind = geom.geom_type
    if kind == "Polygon":
        return [geom]
    if kind in ("MultiPolygon", "MultiLineString", "GeometryCollection"):
        return [p for g in geom.geoms for p in _polygonal_parts(g)]
    if kind in ("LineString", "LinearRing") and geom.is_closed and len(geom.coords) >= 4:
        return [Polygon(geom.coords)]
    return []


def _polygons_only(geom):
    if geom.geom_type in ("Polygon", "MultiPolygon"):
        return geom
    parts = [g for g in getattr(geom, "geoms", []) if g.geom_type in ("Polygon", "MultiPolygon")]
    return shapely.union_all(parts) if parts else Polygon()


def _as_multipolygon(geom) -> MultiPolygon:
    if geom.geom_type == "Polygon":
        return MultiPolygon([geom]) if not geom.is_empty else MultiPolygon()
    if geom.geom_type == "MultiPolygon":
        return geom
    return MultiPolygon()


def write_aoi_geojson(checked: CheckedAoi, path: Path, properties: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(f".{uuid.uuid4().hex}.tmp")
    tmp.write_text(json.dumps(checked.feature_collection(properties)))
    tmp.replace(path)


def read_aoi_geometry(path: Path) -> MultiPolygon:
    data = json.loads(Path(path).read_text())
    return _as_multipolygon(shape(data["features"][0]["geometry"]))


def read_aoi_feature(path: Path) -> dict:
    """The stored AOI's GeoJSON geometry, as written at registration."""
    data = json.loads(Path(path).read_text())
    return data["features"][0]["geometry"]
