from contextlib import contextmanager
import datetime
import fcntl
import json
import logging
import os
import re
import sqlite3
import subprocess
import tempfile
import threading
import urllib
import xml.etree.ElementTree as ET
from abc import ABC, abstractmethod
from dataclasses import dataclass, field

import pandas as pd
import pystac
import pystac.extensions.classification
import pystac.extensions.projection
import pystac.extensions.table
import pystac.stac_io
import requests
from shapely.geometry import Polygon, mapping

from computing.STAC_specs import constants
from nrm_app.celery import app
from nrm_app.settings import (
    BASE_DIR,
    GEOSERVER_PASSWORD,
    GEOSERVER_USERNAME,
    S3_ACCESS_KEY,
    S3_SECRET_KEY,
)

log = logging.getLogger(__name__)


def sanitize_text(text):
    text = re.sub(r"[^a-zA-Z0-9 .,:;_-]", "", text)
    return text.replace(" ", "_")


def _clean_csv_value(v, default=None):
    """Convert pandas NaN/NA to default so values are JSON-safe."""
    try:
        if pd.isna(v):
            return default
    except (TypeError, ValueError):
        pass
    return v


def _clean_style_url(v):
    """Return the style URL, or "" for blanks and placeholders like "No style file"."""
    url = str(_clean_csv_value(v, "")).strip()
    return url if url.lower().startswith(("http://", "https://")) else ""


def _stac_location_codes_properties(footprint, bbox, state, district, block, *, layer_name=""):
    """Compute OLC & DIGIPIN metadata properties for a STAC Item footprint/bbox."""
    try:
        from shapely.geometry import box as shapely_box
        from utilities.location_codes import build_polygon_location_codes

        geom_source = footprint if footprint else (
            shapely_box(bbox[0], bbox[1], bbox[2], bbox[3]) if bbox and len(bbox) == 4 else None
        )
        if geom_source is None:
            return None
        bundle = build_polygon_location_codes(
            geom_source,
            include_full_coverage=False,
            entity_type="stac_item",
            entity_id=f"{state}.{district}.{block}.{layer_name}".strip("."),
            state=state,
            district=district,
            tehsil=block,
        )
        return {
            "olc": bundle["olc"],
            "olc_locality": bundle["olc_locality"],
            "enclosing_olc": bundle["enclosing"]["olc"],
            "digipin": bundle["digipin"],
            "digipin_display": bundle["digipin_display"],
            "enclosing_digipin": bundle["enclosing"]["digipin"],
            "core_stack_code": bundle["core_stack_code"],
            "human_phrase": bundle["human_phrase"],
            "natural_coverage": bundle["natural_coverage"],
        }
    except Exception:
        return None


def _default_stac_data_dir():
    try:
        from computing import config_loader

        return os.path.join(str(config_loader.DATA_DIR), "STAC_specs")
    except Exception:  # noqa: BLE001
        return os.path.join(BASE_DIR, "data", "STAC_specs")


_STAC_DATA = _default_stac_data_dir()
_FILE_LOCK_STATE = threading.local()


@contextmanager
def _file_lock(lock_path):
    """Cross-process advisory file lock that is safely re-entrant per thread."""
    held = getattr(_FILE_LOCK_STATE, "held", None)
    if held is None:
        held = {}
        _FILE_LOCK_STATE.held = held

    key = os.path.abspath(lock_path)
    if key in held:
        held[key] += 1
        try:
            yield
        finally:
            held[key] -= 1
        return

    parent = os.path.dirname(key)
    if parent:
        os.makedirs(parent, exist_ok=True)
    with open(key, "a+") as lock_file:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
        held[key] = 1
        try:
            yield
        finally:
            held.pop(key, None)
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)


def _write_text_atomic(text, path):
    directory = os.path.dirname(path) or "."
    os.makedirs(directory, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(prefix=".tmp_", suffix=".json", dir=directory)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as tmp_file:
            tmp_file.write(text)
        os.replace(tmp_path, path)
    except Exception:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise


class AtomicStacIO(pystac.stac_io.DefaultStacIO):
    """Atomic filesystem writes for pystac so collection/catalog JSONs never corrupt."""

    def write_text_to_href(self, href, txt):
        href_str = str(href)
        parsed = urllib.parse.urlparse(href_str)
        if parsed.scheme in ("", "file"):
            target = parsed.path if parsed.scheme == "file" else href_str
            _write_text_atomic(txt, target)
            return
        super().write_text_to_href(href, txt)


pystac.StacIO.set_default(AtomicStacIO)


def _write_csv_atomic(df, path):
    directory = os.path.dirname(path) or "."
    os.makedirs(directory, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(prefix=".tmp_", suffix=".csv", dir=directory)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as tmp_file:
            df.to_csv(tmp_file, index=False)
        os.replace(tmp_path, path)
    except Exception:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise


def _default_geoserver_base_url():
    try:
        from django.conf import settings as django_settings

        configured = getattr(django_settings, "STAC_GEOSERVER_BASE_URL", "")
    except Exception:
        configured = ""
    configured = (configured or os.environ.get("STAC_GEOSERVER_BASE_URL", "")).strip()
    return configured.rstrip("/") if configured else constants.GEOSERVER_BASE_URL

JAVA_TYPE_MAP = {
    "java.lang.String": "object",
    "java.lang.Integer": "int64",
    "java.lang.Long": "int64",
    "java.lang.Short": "int64",
    "java.lang.Double": "float64",
    "java.lang.Float": "float64",
    "java.math.BigDecimal": "float64",
    "java.lang.Boolean": "bool",
    "java.sql.Date": "datetime64",
    "java.sql.Timestamp": "datetime64",
}

_THUMBNAIL_LONG_SIDE = 512


@dataclass
class STACConfig:
    geoserver_base_url: str = field(default_factory=_default_geoserver_base_url)
    thumbnail_data_url: str = constants.S3_STAC_BUCKET_URL
    local_data_dir: str = field(default_factory=_default_stac_data_dir)
    stac_files_dir: str = field(
        default_factory=lambda: os.path.join(
            _default_stac_data_dir(), "CorestackCatalogs_merged_collection"
        )
    )
    thumbnail_dir: str = field(
        default_factory=lambda: os.path.join(
            _default_stac_data_dir(), "STAC_output_merged_collection"
        )
    )
    style_file_dir: str = field(
        default_factory=lambda: os.path.join(
            _default_stac_data_dir(), "input", "style_files"
        )
    )
    tehsil_dirname: str = "tehsil_wise"
    s3_bucket_name: str = constants.S3_STAC_BUCKET_NAME
    s3_uri: str = constants.S3_STAC_URI
    s3_catalog_prefix: str = ""
    s3_thumbnail_prefix: str = ""
    layer_map_csv: str = field(
        default_factory=lambda: os.path.join(
            _default_stac_data_dir(), "input", "metadata", "layer_mapping.csv"
        )
    )
    layer_desc_csv: str = field(
        default_factory=lambda: os.path.join(
            _default_stac_data_dir(), "input", "metadata", "layer_descriptions.csv"
        )
    )
    column_desc_csv: str = field(
        default_factory=lambda: os.path.join(
            _default_stac_data_dir(), "input", "metadata", "vector_column_descriptions.csv"
        )
    )

    @classmethod
    def for_local_pan_india(cls, output_dir=None):
        """Clean local directory layout under ``<DATA_DIR>/STAC_specs/pan_india/``.

        Local files are written to ``<output_dir>/catalog/`` and
        ``<output_dir>/thumbnails/`` while preserving the production S3 bucket
        prefixes (``CorestackCatalogs_merged_collection`` and
        ``STAC_output_merged_collection``) for uploads and public thumbnail URLs.
        """
        stac_root = _default_stac_data_dir()
        if not output_dir:
            try:
                from django.conf import settings as django_settings

                output_dir = getattr(django_settings, "STAC_LOCAL_OUTPUT_DIR", "")
            except Exception:  # noqa: BLE001
                output_dir = ""
            output_dir = (output_dir or os.environ.get("STAC_LOCAL_OUTPUT_DIR", "")).strip()
        base = os.path.abspath(output_dir) if output_dir else os.path.join(stac_root, "pan_india")
        return cls(
            local_data_dir=base,
            stac_files_dir=os.path.join(base, "catalog"),
            thumbnail_dir=os.path.join(base, "thumbnails"),
            style_file_dir=os.path.join(stac_root, "input", "style_files"),
            layer_map_csv=os.path.join(stac_root, "input", "metadata", "layer_mapping.csv"),
            layer_desc_csv=os.path.join(stac_root, "input", "metadata", "layer_descriptions.csv"),
            column_desc_csv=os.path.join(
                stac_root, "input", "metadata", "vector_column_descriptions.csv"
            ),
            s3_catalog_prefix="CorestackCatalogs_merged_collection",
            s3_thumbnail_prefix="STAC_output_merged_collection",
        )


def _is_valid_bbox(bbox):
    """Return True only for a finite, non-degenerate WGS84 bounding box."""
    if not isinstance(bbox, (list, tuple)) or len(bbox) != 4:
        return False
    try:
        minx, miny, maxx, maxy = (float(x) for x in bbox)
    except (TypeError, ValueError):
        return False
    import math

    if not all(math.isfinite(x) for x in (minx, miny, maxx, maxy)):
        return False
    return -180.0 <= minx < maxx <= 180.0 and -90.0 <= miny < maxy <= 90.0


class LocalFileMetadataReader:
    """Extract STAC raster/vector metadata directly from local disk (0 GeoServer hits)."""

    _SQLITE_TYPE_MAP = {
        "INTEGER": "int64",
        "INT": "int64",
        "BIGINT": "int64",
        "SMALLINT": "int64",
        "REAL": "float64",
        "DOUBLE": "float64",
        "FLOAT": "float64",
        "NUMERIC": "float64",
        "BOOLEAN": "bool",
        "BOOL": "bool",
        "DATE": "datetime64",
        "DATETIME": "datetime64",
        "TIMESTAMP": "datetime64",
    }

    @staticmethod
    def _bbox_to_footprint(bbox):
        return mapping(
            Polygon(
                [
                    [bbox[0], bbox[1]],
                    [bbox[0], bbox[3]],
                    [bbox[2], bbox[3]],
                    [bbox[2], bbox[1]],
                    [bbox[0], bbox[1]],
                ]
            )
        )

    @classmethod
    def fetch_raster_metadata(cls, file_path):
        if not file_path or not os.path.isfile(file_path):
            log.error("Local raster file not found: %s", file_path)
            return None
        try:
            import rasterio
            from rasterio.warp import transform_bounds

            with rasterio.open(file_path) as src:
                bounds = src.bounds
                if src.crs and str(src.crs).upper() not in ("EPSG:4326", "OGC:CRS84"):
                    west, south, east, north = transform_bounds(
                        src.crs, "EPSG:4326", bounds.left, bounds.bottom, bounds.right, bounds.top
                    )
                else:
                    west, south, east, north = (
                        bounds.left,
                        bounds.bottom,
                        bounds.right,
                        bounds.top,
                    )
                bbox = [float(west), float(south), float(east), float(north)]
                shape = [int(src.height), int(src.width)]
            return bbox, cls._bbox_to_footprint(bbox), 4326, shape
        except Exception as exc:  # noqa: BLE001
            log.error("Local raster metadata read failed for %s: %s", file_path, exc)
            return None

    @classmethod
    def _read_gpkg_metadata_sqlite(cls, file_path):
        conn = sqlite3.connect(f"file:{file_path}?mode=ro", uri=True)
        try:
            cur = conn.cursor()
            row = cur.execute(
                "SELECT table_name, min_x, min_y, max_x, max_y, srs_id "
                "FROM gpkg_contents WHERE data_type = 'features' LIMIT 1"
            ).fetchone()
            if not row:
                return None
            table_name, min_x, min_y, max_x, max_y, srs_id = row
            if None in (min_x, min_y, max_x, max_y):
                return None
            bbox = [float(min_x), float(min_y), float(max_x), float(max_y)]
            if srs_id and int(srs_id) not in (4326, 0, -1):
                try:
                    from pyproj import Transformer

                    transformer = Transformer.from_crs(
                        f"EPSG:{int(srs_id)}", "EPSG:4326", always_xy=True
                    )
                    x1, y1 = transformer.transform(bbox[0], bbox[1])
                    x2, y2 = transformer.transform(bbox[2], bbox[3])
                    bbox = [min(x1, x2), min(y1, y2), max(x1, x2), max(y1, y2)]
                except Exception as exc:  # noqa: BLE001
                    log.warning("CRS transform EPSG:%s failed for %s: %s", srs_id, file_path, exc)
            if not _is_valid_bbox(bbox):
                log.warning("Skipping empty/invalid bbox %s for %s", bbox, file_path)
                return None

            safe_table = str(table_name).replace('"', '""')
            col_rows = cur.execute(f'PRAGMA table_info("{safe_table}")').fetchall()
            columns = []
            for col in col_rows:
                name = str(col[1])
                raw_type = str(col[2] or "").upper()
                if name.lower() in ("geom", "the_geom", "geometry") or any(
                    g in raw_type for g in ("POINT", "LINE", "POLYGON", "GEOM")
                ):
                    continue
                base_type = raw_type.split("(")[0].strip()
                columns.append(
                    {"name": name, "type": cls._SQLITE_TYPE_MAP.get(base_type, "object")}
                )
            return bbox, cls._bbox_to_footprint(bbox), columns
        finally:
            conn.close()

    @classmethod
    def fetch_vector_metadata(cls, file_path):
        if not file_path or not os.path.isfile(file_path):
            log.error("Local vector file not found: %s", file_path)
            return None
        if str(file_path).lower().endswith(".gpkg"):
            try:
                meta = cls._read_gpkg_metadata_sqlite(file_path)
                if meta is not None:
                    return meta
            except Exception as exc:  # noqa: BLE001
                log.warning("SQLite fast-path failed for %s (%s); falling back to geopandas", file_path, exc)
        try:
            import geopandas as gpd

            gdf = gpd.read_file(file_path)
            if gdf.empty:
                return None
            if gdf.crs and str(gdf.crs).upper() not in ("EPSG:4326", "OGC:CRS84"):
                gdf = gdf.to_crs("EPSG:4326")
            bounds = gdf.total_bounds
            bbox = [float(bounds[0]), float(bounds[1]), float(bounds[2]), float(bounds[3])]
            geom_col = gdf.geometry.name
            columns = [
                {"name": str(col), "type": str(dtype)}
                for col, dtype in gdf.dtypes.items()
                if col != geom_col
            ]
            return bbox, cls._bbox_to_footprint(bbox), columns
        except Exception as exc:  # noqa: BLE001
            log.error("Local vector metadata read failed for %s: %s", file_path, exc)
            return None


def _local_media_type(file_path, fallback):
    ext = os.path.splitext(str(file_path or ""))[1].lower()
    if ext in (".tif", ".tiff"):
        return pystac.MediaType.GEOTIFF
    if ext == ".gpkg":
        return "application/geopackage+sqlite3"
    if ext in (".geojson", ".json"):
        return pystac.MediaType.GEOJSON
    return fallback


class LocalThumbnailRenderer:
    """Render compact quantized PNG thumbnails directly from local files (0 GeoServer hits)."""

    _DEFAULT_MAX_SIDE = 384

    @staticmethod
    def _save_png_atomic(img, out_path):
        directory = os.path.dirname(out_path) or "."
        os.makedirs(directory, exist_ok=True)
        fd, tmp_path = tempfile.mkstemp(prefix=".tmp_", suffix=".png", dir=directory)
        os.close(fd)
        try:
            quantized = img.convert("RGB").convert(
                "P", palette=img.Palette.ADAPTIVE if hasattr(img, "Palette") else 1, colors=64
            )
            quantized.save(tmp_path, format="PNG", optimize=True)
            os.replace(tmp_path, out_path)
            return True
        except Exception as exc:  # noqa: BLE001
            log.warning("Failed saving local thumbnail %s: %s", out_path, exc)
            try:
                os.unlink(tmp_path)
            except OSError:
                pass
            return False

    @staticmethod
    def _parse_hex_rgb(hex_color):
        h = str(hex_color or "").strip().lstrip("#")
        if len(h) == 6:
            try:
                return int(h[0:2], 16), int(h[2:4], 16), int(h[4:6], 16)
            except ValueError:
                return None
        return None

    @classmethod
    def render_raster_thumbnail(
        cls, file_path, out_path, *, style_classes=None, max_side=_DEFAULT_MAX_SIDE
    ):
        if not file_path or not os.path.isfile(file_path):
            return False
        try:
            import numpy as np
            import rasterio
            from PIL import Image
            from rasterio.enums import Resampling

            with rasterio.open(file_path) as src:
                if src.width <= 0 or src.height <= 0:
                    return False
                scale = min(max_side / max(src.width, src.height), 1.0)
                out_w = max(int(round(src.width * scale)), 1)
                out_h = max(int(round(src.height * scale)), 1)
                resampling = (
                    Resampling.nearest if style_classes else Resampling.bilinear
                )
                band = src.read(1, out_shape=(out_h, out_w), resampling=resampling)
                nodata = src.nodata

            rgb = np.full((out_h, out_w, 3), 255, dtype=np.uint8)
            valid = np.isfinite(band)
            if nodata is not None:
                valid &= band != nodata

            if style_classes:
                int_band = np.rint(np.where(valid, band, 0)).astype(np.int64)
                for entry in style_classes:
                    color = cls._parse_hex_rgb(entry.get("color"))
                    if color is None:
                        continue
                    try:
                        val = int(entry["value"])
                    except (KeyError, TypeError, ValueError):
                        continue
                    mask = valid & (int_band == val)
                    rgb[mask] = color
            elif np.any(valid):
                vals = band[valid].astype(np.float64)
                vmin, vmax = np.percentile(vals, [2, 98])
                if vmax <= vmin:
                    vmax = vmin + 1.0
                norm = np.clip((band.astype(np.float64) - vmin) / (vmax - vmin), 0.0, 1.0)
                # Clean earth/terrain green-gold gradient
                r = (240 - 195 * norm).astype(np.uint8)
                g = (245 - 110 * norm).astype(np.uint8)
                b = (225 - 165 * norm).astype(np.uint8)
                rgb[valid, 0] = r[valid]
                rgb[valid, 1] = g[valid]
                rgb[valid, 2] = b[valid]

            img = Image.fromarray(rgb, mode="RGB")
            return cls._save_png_atomic(img, out_path)
        except Exception as exc:  # noqa: BLE001
            log.warning("Local raster thumbnail failed for %s: %s", file_path, exc)
            return False

    @classmethod
    def render_vector_thumbnail(cls, file_path, out_path, *, max_side=_DEFAULT_MAX_SIDE):
        if not file_path or not os.path.isfile(file_path):
            return False
        try:
            import geopandas as gpd
            from PIL import Image, ImageDraw

            gdf = gpd.read_file(file_path)
            if gdf.empty:
                return False
            if gdf.crs and str(gdf.crs).upper() not in ("EPSG:4326", "OGC:CRS84"):
                gdf = gdf.to_crs("EPSG:4326")
            minx, miny, maxx, maxy = gdf.total_bounds
            dx = max(float(maxx - minx), 1e-9)
            dy = max(float(maxy - miny), 1e-9)
            pad = 8
            inner = max_side - 2 * pad
            if dx >= dy:
                w = max_side
                h = max(int(round(inner * (dy / dx))) + 2 * pad, 2 * pad + 1)
            else:
                h = max_side
                w = max(int(round(inner * (dx / dy))) + 2 * pad, 2 * pad + 1)

            def to_px(coords):
                return [
                    (
                        pad + ((x - minx) / dx) * (w - 2 * pad),
                        h - pad - ((y - miny) / dy) * (h - 2 * pad),
                    )
                    for x, y in coords
                ]

            img = Image.new("RGB", (w, h), (255, 255, 255))
            draw = ImageDraw.Draw(img)

            def draw_geom(geom):
                if geom is None or geom.is_empty:
                    return
                gtype = geom.geom_type
                if gtype == "Polygon":
                    pts = to_px(geom.exterior.coords)
                    if len(pts) >= 3:
                        draw.polygon(pts, fill=(214, 234, 223), outline=(46, 125, 91))
                elif gtype == "LineString":
                    pts = to_px(geom.coords)
                    if len(pts) >= 2:
                        draw.line(pts, fill=(33, 113, 181), width=1)
                elif gtype == "Point":
                    x, y = to_px([(geom.x, geom.y)])[0]
                    draw.ellipse((x - 2, y - 2, x + 2, y + 2), fill=(203, 75, 22))
                elif hasattr(geom, "geoms"):
                    for part in geom.geoms:
                        draw_geom(part)

            for geom in gdf.geometry:
                draw_geom(geom)

            return cls._save_png_atomic(img, out_path)
        except Exception as exc:  # noqa: BLE001
            log.warning("Local vector thumbnail failed for %s: %s", file_path, exc)
            return False


# ---------------------------------------------------------------------------
# GeoServer interaction — metadata only, zero data download
# ---------------------------------------------------------------------------


class GeoServerClient:
    def __init__(self, base_url, username=None, password=None):
        self.base_url = base_url
        self.auth = (username, password) if username else None

    def _get(self, url, **kwargs):
        kwargs.setdefault("verify", False)
        kwargs.setdefault("timeout", 60)
        return requests.get(url, auth=self.auth, **kwargs)

    # -- URL builders --------------------------------------------------------

    def raster_describe_url(self, workspace, layer_name):
        return (
            f"{self.base_url}/{workspace}/wcs?"
            f"service=WCS&version=2.0.1&request=DescribeCoverage&"
            f"coverageId={workspace}:{layer_name}"
        )

    def raster_data_url(self, workspace, layer_name, fmt="geotiff"):
        return (
            f"{self.base_url}/{workspace}/wcs?"
            f"service=WCS&version=2.0.1&request=GetCoverage&"
            f"CoverageId={workspace}:{layer_name}&"
            f"format={fmt}&compression=LZW"
        )

    def vector_data_url(self, workspace, layer_name):
        return (
            f"{self.base_url}/{workspace}/ows?"
            f"service=WFS&version=1.0.0&request=GetFeature&"
            f"typeName={workspace}:{layer_name}&outputFormat=application/json"
        )

    def wms_thumbnail_url(self, workspace, layer_name, bbox, style=""):
        bbox_str = ",".join(map(str, bbox))
        width, height = self._thumbnail_dims(bbox)
        return (
            f"{self.base_url}/{workspace}/wms?"
            f"service=WMS&version=1.1.0&request=GetMap&"
            f"layers={workspace}:{layer_name}&"
            f"bbox={bbox_str}&"
            f"width={width}&height={height}&srs=EPSG:4326&"
            f"styles={style}&format=image/png&bgcolor=0xFFFFFF"
        )

    @staticmethod
    def _thumbnail_dims(bbox):
        lon_range = max(bbox[2] - bbox[0], 1e-9)
        lat_range = max(bbox[3] - bbox[1], 1e-9)
        aspect = lon_range / lat_range
        if aspect >= 1:
            return _THUMBNAIL_LONG_SIDE, max(int(_THUMBNAIL_LONG_SIDE / aspect), 1)
        return max(int(_THUMBNAIL_LONG_SIDE * aspect), 1), _THUMBNAIL_LONG_SIDE

    # -- raster metadata via WCS DescribeCoverage ----------------------------

    def fetch_raster_metadata(self, describe_url):
        log.info("Fetching raster metadata: %s", describe_url)
        response = self._get(describe_url)
        if response.status_code != 200:
            log.error(
                "Raster DescribeCoverage failed [status=%s] url=%s body=%s",
                response.status_code,
                describe_url,
                response.text[:300],
            )
            return None

        root = ET.fromstring(response.content)
        ns = {
            "gml": "http://www.opengis.net/gml/3.2",
            "wcs": "http://www.opengis.net/wcs/2.0",
        }

        envelope = root.find(".//gml:Envelope", ns)
        if envelope is None:
            return None

        lower = envelope.find("gml:lowerCorner", ns).text.split()
        upper = envelope.find("gml:upperCorner", ns).text.split()
        bbox = [float(lower[1]), float(lower[0]), float(upper[1]), float(upper[0])]
        footprint = Polygon(
            [
                [bbox[0], bbox[1]],
                [bbox[0], bbox[3]],
                [bbox[2], bbox[3]],
                [bbox[2], bbox[1]],
            ]
        )

        grid_low = root.find(".//gml:low", ns)
        grid_high = root.find(".//gml:high", ns)
        if grid_low is not None and grid_high is not None:
            low_c = grid_low.text.split()
            high_c = grid_high.text.split()
            shape = [
                int(high_c[1]) - int(low_c[1]) + 1,
                int(high_c[0]) - int(low_c[0]) + 1,
            ]
        else:
            shape = [0, 0]

        return bbox, mapping(footprint), 4326, shape

    # -- raster metadata via REST API (fallback) ------------------------------
    # WCS 2.0 DescribeCoverage returns 500 when the GeoTIFF's native CRS has no
    # EPSG match (e.g. "GCS Name = WGS 84" from GEE exports); REST still works.

    def fetch_raster_metadata_rest(self, workspace, layer_name):
        url = (
            f"{self.base_url}/rest/workspaces/{workspace}"
            f"/coverages/{layer_name}.json"
        )
        log.info("Fetching raster metadata via REST: %s", url)
        response = self._get(url)
        if response.status_code != 200:
            log.error(
                "Raster coverage REST fetch failed [status=%s] url=%s body=%s",
                response.status_code,
                url,
                response.text[:300],
            )
            return None

        cov = response.json()["coverage"]
        ll = cov["latLonBoundingBox"]
        bbox = [
            float(ll["minx"]),
            float(ll["miny"]),
            float(ll["maxx"]),
            float(ll["maxy"]),
        ]
        footprint = Polygon(
            [
                [bbox[0], bbox[1]],
                [bbox[0], bbox[3]],
                [bbox[2], bbox[3]],
                [bbox[2], bbox[1]],
            ]
        )

        grid_range = (cov.get("grid") or {}).get("range") or {}
        if grid_range.get("low") and grid_range.get("high"):
            low_c = grid_range["low"].split()
            high_c = grid_range["high"].split()
            shape = [
                int(high_c[1]) - int(low_c[1]),
                int(high_c[0]) - int(low_c[0]),
            ]
        else:
            shape = [0, 0]

        return bbox, mapping(footprint), 4326, shape

    # -- vector metadata via REST API ----------------------------------------
    # Single lightweight JSON call replaces downloading the full GeoJSON.

    def fetch_vector_metadata(self, workspace, layer_name):
        url = (
            f"{self.base_url}/rest/workspaces/{workspace}"
            f"/featuretypes/{layer_name}.json"
        )
        log.info("Fetching vector metadata: %s", url)
        response = self._get(url)
        if response.status_code != 200:
            log.error(
                "Vector featuretype fetch failed [status=%s] url=%s body=%s",
                response.status_code,
                url,
                response.text[:300],
            )
            return None

        ft = response.json()["featureType"]
        ll = ft["latLonBoundingBox"]
        bbox = [ll["minx"], ll["miny"], ll["maxx"], ll["maxy"]]
        if not _is_valid_bbox(bbox):
            log.warning(
                "Skipping empty/invalid GeoServer vector bbox %s for %s:%s",
                bbox,
                workspace,
                layer_name,
            )
            return None
        footprint = Polygon(
            [
                [bbox[0], bbox[1]],
                [bbox[0], bbox[3]],
                [bbox[2], bbox[3]],
                [bbox[2], bbox[1]],
                [bbox[0], bbox[1]],
            ]
        )

        columns = []
        for attr in ft.get("attributes", {}).get("attribute", []):
            binding = attr.get("binding", "")
            if "geom" in binding.lower() or "geometry" in binding.lower():
                dtype = "geometry"
            else:
                dtype = JAVA_TYPE_MAP.get(binding, "object")
            columns.append({"name": attr["name"], "type": dtype})

        return bbox, mapping(footprint), columns

    # -- GeoServer style introspection ---------------------------------------
    # Resolves the layer's default style so the WMS thumbnail request applies
    # the actual SLD configured on GeoServer instead of the bare fallback.

    def fetch_layer_default_style(self, workspace, layer_name):
        url = f"{self.base_url}/rest/layers/{workspace}:{layer_name}.json"
        log.info("Fetching layer info: %s", url)
        response = self._get(url)
        if response.status_code != 200:
            log.error(
                "Layer info fetch failed [status=%s] url=%s body=%s",
                response.status_code,
                url,
                response.text[:300],
            )
            return None

        layer = response.json().get("layer", {})
        default_style = layer.get("defaultStyle") or {}
        style_name = default_style.get("name")
        if not style_name:
            log.warning("No defaultStyle set for %s:%s", workspace, layer_name)
            return None
        log.info("Layer %s:%s default style = %s", workspace, layer_name, style_name)
        return style_name

    def list_workspace_styles(self, workspace):
        url = f"{self.base_url}/rest/workspaces/{workspace}/styles.json"
        response = self._get(url)
        if response.status_code != 200:
            log.error(
                "List styles failed [status=%s] url=%s body=%s",
                response.status_code,
                url,
                response.text[:300],
            )
            return []
        styles = response.json().get("styles") or {}
        return [s["name"] for s in (styles.get("style") or [])]

    # -- thumbnail download (WMS GetMap — works for both raster & vector) ----

    def download_thumbnail(self, url, output_path):
        log.info("Downloading thumbnail: %s", url)
        response = self._get(url)
        content_type = response.headers.get("Content-Type", "")
        if response.status_code != 200:
            log.error(
                "Thumbnail download failed [status=%s] content_type=%s url=%s body=%s",
                response.status_code,
                content_type,
                url,
                response.text[:300],
            )
            return False
        if "image" not in content_type:
            log.error(
                "Thumbnail response is not an image [content_type=%s] url=%s body=%s",
                content_type,
                url,
                response.text[:300],
            )
            return False
        os.makedirs(os.path.dirname(output_path), exist_ok=True)
        with open(output_path, "wb") as f:
            f.write(response.content)
        log.info(
            "Thumbnail saved [%d bytes] -> %s",
            len(response.content),
            output_path,
        )
        return True


# ---------------------------------------------------------------------------
# Metadata from CSVs
# ---------------------------------------------------------------------------


class MetadataProvider:
    def __init__(self, config):
        self.config = config
        self._csv_cache = {}

    def _read_or_fetch_csv(self, path, url, overwrite_metadata=False):
        if not overwrite_metadata and path in self._csv_cache:
            cached_mtime, cached_df = self._csv_cache[path]
            try:
                if os.path.getmtime(path) == cached_mtime:
                    return cached_df
            except OSError:
                pass
        with _file_lock(path + ".lock"):
            if os.path.exists(path) and not overwrite_metadata:
                df = pd.read_csv(path)
            else:
                df = pd.read_csv(url)
                _write_csv_atomic(df, path)
            try:
                self._csv_cache[path] = (os.path.getmtime(path), df)
            except OSError:
                pass
            return df

    def get_layer_description(self, layer_name, overwrite_metadata=False):
        df = self._read_or_fetch_csv(
            self.config.layer_desc_csv,
            constants.LAYER_DESC_GITHUB_URL,
            overwrite_metadata=overwrite_metadata,
        )

        match = df[df["layer_name"] == layer_name]
        desc = match["layer_description"].iloc[0] if not match.empty else ""
        desc = _clean_csv_value(desc, "")
        return desc if desc else layer_name.replace("_", " ").title()

    def get_layer_mapping(
        self, layer_name, district, block, start_year="", overwrite_metadata=False
    ):
        df = self._read_or_fetch_csv(
            self.config.layer_map_csv,
            constants.LAYER_MAP_GITHUB_URL,
            overwrite_metadata=overwrite_metadata,
        )
        row = df[df["layer_name"] == layer_name].iloc[0]
        gs_layer = row["geoserver_layer_name"]

        if layer_name == "land_use_land_cover_raster":
            gs_layer = gs_layer.format(
                start_year=str(int(start_year) % 100),
                end_year=str((int(start_year) + 1) % 100),
                district=district,
                block=block,
            )
        elif layer_name in (
            "tree_canopy_cover_density_raster",
            "tree_canopy_height_raster",
        ):
            gs_layer = gs_layer.format(
                start_year=start_year, district=district, block=block
            )
        else:
            gs_layer = gs_layer.format(district=district, block=block)

        return {
            "workspace": _clean_csv_value(row["geoserver_workspace_name"], ""),
            "layer_name": gs_layer,
            "style_file_url": _clean_style_url(row["style_file_url"]),
            "display_name": _clean_csv_value(row["display_name"], ""),
            "ee_layer_name": _clean_csv_value(row["ee_layer_name"], ""),
            "gsd": _clean_csv_value(row["spatial_resolution_in_meters"]),
            "theme": _clean_csv_value(row["theme"], ""),
        }

    def get_vector_column_descriptions(self, ee_layer_name, overwrite_metadata=False):
        df = self._read_or_fetch_csv(
            self.config.column_desc_csv,
            constants.VECTOR_COLUMN_DESC_GITHUB_URL,
            overwrite_metadata=overwrite_metadata,
        )

        return df[df["ee_layer_name"] == ee_layer_name].rename(
            {"column_name_description": "column_description"}, axis=1
        )

    def refresh_metadata(self):
        """Force-refresh all cached metadata CSVs from GitHub once."""
        self._read_or_fetch_csv(
            self.config.layer_desc_csv,
            constants.LAYER_DESC_GITHUB_URL,
            overwrite_metadata=True,
        )
        self._read_or_fetch_csv(
            self.config.layer_map_csv,
            constants.LAYER_MAP_GITHUB_URL,
            overwrite_metadata=True,
        )
        self._read_or_fetch_csv(
            self.config.column_desc_csv,
            constants.VECTOR_COLUMN_DESC_GITHUB_URL,
            overwrite_metadata=True,
        )


# ---------------------------------------------------------------------------
# Style file parsing (raster palette for classification extension)
# ---------------------------------------------------------------------------


class StyleParser:
    def __init__(self, style_file_dir):
        self.style_file_dir = style_file_dir
        self._raster_style_cache = {}

    def _ensure_local(self, url):
        local_path = os.path.join(self.style_file_dir, os.path.basename(url))
        if not os.path.exists(local_path):
            os.makedirs(self.style_file_dir, exist_ok=True)
            urllib.request.urlretrieve(url, local_path)
        return local_path

    def parse_raster_style(self, url):
        local = self._ensure_local(url)
        try:
            mtime = os.path.getmtime(local)
        except OSError:
            mtime = None
        cached = self._raster_style_cache.get(local)
        if cached is not None and cached[0] == mtime:
            return cached[1]
        root = ET.parse(local).getroot()
        classes = []
        for tag in ("paletteEntry", "item"):
            for entry in root.findall(f".//{tag}"):
                info = {}
                for k, v in entry.attrib.items():
                    if k == "value":
                        try:
                            info[k] = int(v)
                        except ValueError:
                            info[k] = v
                    else:
                        info[k] = v
                classes.append(info)
            if classes:
                break
        self._raster_style_cache[local] = (mtime, classes)
        return classes


# ---------------------------------------------------------------------------
# STAC catalog hierarchy management
# ---------------------------------------------------------------------------


class CatalogManager:
    def __init__(self, config):
        self.config = config

    @staticmethod
    def _merge_bboxes(a, b):
        valid_a = _is_valid_bbox(a)
        valid_b = _is_valid_bbox(b)
        if not valid_a:
            return list(b) if valid_b else [0, 0, 0, 0]
        if not valid_b:
            return list(a)
        return [min(a[0], b[0]), min(a[1], b[1]), max(a[2], b[2]), max(a[3], b[3])]

    def _default_extent(self, bbox):
        return pystac.Extent(
            spatial=pystac.SpatialExtent([bbox]),
            temporal=pystac.TemporalExtent(
                [[constants.DEFAULT_START_DATE, constants.DEFAULT_END_DATE]]
            ),
        )

    @staticmethod
    def _provider():
        return pystac.Provider(
            name="CoRE Stack",
            roles=[
                pystac.ProviderRole.PRODUCER,
                pystac.ProviderRole.PROCESSOR,
                pystac.ProviderRole.HOST,
                pystac.ProviderRole.LICENSOR,
            ],
            url="https://core-stack.org/",
        )

    @property
    def lock_path(self):
        return os.path.join(self.config.stac_files_dir, ".catalog.lock")

    def update(self, state, district, block, item):
        """Update the catalog and return the list of local paths that were written."""
        with _file_lock(self.lock_path):
            return self._update_unlocked(state, district, block, item)

    def _update_unlocked(self, state, district, block, item):
        bbox = item.bbox
        log.info(
            "Updating catalog: state=%s district=%s block=%s item=%s bbox=%s",
            state,
            district,
            block,
            item.id,
            bbox,
        )

        block_existed = self._upsert_block(state, district, block, bbox, item)
        if block_existed:
            log.info("Block collection existed; merged item into it")
            dist_dir = self._district_dir(state, district)
            state_dir = self._state_dir(state)
            self._expand_extent(dist_dir, bbox)
            self._expand_extent(state_dir, bbox)
            return [
                self._block_dir(state, district, block),
                os.path.join(dist_dir, "collection.json"),
                os.path.join(state_dir, "collection.json"),
            ]

        block_coll = self._new_block_collection(state, district, block, bbox, item)

        district_existed = self._upsert_district(state, district, bbox, block_coll)
        if district_existed:
            log.info("District existed; created new block under it")
            state_dir = self._state_dir(state)
            self._expand_extent(state_dir, bbox)
            return [
                self._district_dir(state, district),
                os.path.join(state_dir, "collection.json"),
            ]

        district_coll = self._new_district_collection(state, district, bbox, block_coll)

        state_existed = self._upsert_state(state, bbox, district_coll)
        if state_existed:
            log.info("State existed; created new district under it")
            return [self._state_dir(state)]

        state_coll = self._new_state_collection(state, bbox, district_coll)
        log.info("Created new state collection; updating tehsil and root catalogs")
        self._upsert_tehsil(state_coll)
        self._upsert_root()
        tehsil_dir = os.path.join(
            self.config.stac_files_dir, self.config.tehsil_dirname
        )
        return [
            self._state_dir(state),
            os.path.join(tehsil_dir, "catalog.json"),
            os.path.join(self.config.stac_files_dir, "catalog.json"),
        ]

    def _expand_extent(self, dir_path, bbox):
        path = os.path.join(dir_path, "collection.json")
        if not os.path.exists(path):
            return
        coll = pystac.read_file(path)
        coll.extent.spatial.bboxes = [
            self._merge_bboxes(coll.extent.spatial.bboxes[0], bbox)
        ]
        coll.save_object()

    # -- block ---------------------------------------------------------------

    def _block_dir(self, state, district, block):
        return os.path.join(
            self.config.stac_files_dir,
            self.config.tehsil_dirname,
            state,
            district,
            block,
        )

    def _upsert_block(self, state, district, block, bbox, item):
        d = self._block_dir(state, district, block)
        path = os.path.join(d, "collection.json")
        if not os.path.exists(path):
            return False

        coll = pystac.read_file(path)
        coll.extent.spatial.bboxes = [
            self._merge_bboxes(coll.extent.spatial.bboxes[0], bbox)
        ]
        if item.id in [i.id for i in coll.get_all_items()]:
            coll.remove_item(item.id)
        coll.add_item(item)
        coll.normalize_and_save(d, catalog_type=pystac.CatalogType.SELF_CONTAINED)
        return True

    def _new_block_collection(self, state, district, block, bbox, item):
        d = self._block_dir(state, district, block)
        os.makedirs(d, exist_ok=True)
        coll = pystac.Collection(
            id=block,
            title=block,
            description=f"STAC collection for {block} block data in {district}, {state}",
            license="CC-BY-4.0",
            extent=self._default_extent(bbox),
            providers=[self._provider()],
            keywords=[
                "social-ecological",
                "sustainability",
                "CoRE stack",
                block,
                district,
                state,
            ],
        )
        coll.add_item(item)
        return coll

    # -- district ------------------------------------------------------------

    def _district_dir(self, state, district):
        return os.path.join(
            self.config.stac_files_dir,
            self.config.tehsil_dirname,
            state,
            district,
        )

    def _upsert_district(self, state, district, bbox, block_coll):
        d = self._district_dir(state, district)
        path = os.path.join(d, "collection.json")
        if not os.path.exists(path):
            return False

        coll = pystac.read_file(path)
        coll.extent.spatial.bboxes = [
            self._merge_bboxes(coll.extent.spatial.bboxes[0], bbox)
        ]
        coll.add_child(block_coll)
        coll.normalize_and_save(d, catalog_type=pystac.CatalogType.SELF_CONTAINED)
        return True

    def _new_district_collection(self, state, district, bbox, block_coll):
        d = self._district_dir(state, district)
        os.makedirs(d, exist_ok=True)
        coll = pystac.Collection(
            id=district,
            title=district,
            description=f"STAC collection for data of {district} district",
            license="CC-BY-4.0",
            extent=self._default_extent(bbox),
            providers=[self._provider()],
            keywords=[
                "social-ecological",
                "sustainability",
                "CoRE stack",
                district,
                state,
            ],
        )
        coll.add_child(block_coll)
        coll.normalize_and_save(d, catalog_type=pystac.CatalogType.SELF_CONTAINED)
        return coll

    # -- state ---------------------------------------------------------------

    def _state_dir(self, state):
        return os.path.join(
            self.config.stac_files_dir,
            self.config.tehsil_dirname,
            state,
        )

    def _upsert_state(self, state, bbox, district_coll):
        d = self._state_dir(state)
        path = os.path.join(d, "collection.json")
        if not os.path.exists(path):
            return False

        coll = pystac.read_file(path)
        coll.extent.spatial.bboxes = [
            self._merge_bboxes(coll.extent.spatial.bboxes[0], bbox)
        ]
        coll.add_child(district_coll)
        coll.normalize_and_save(d, catalog_type=pystac.CatalogType.SELF_CONTAINED)
        return True

    def _new_state_collection(self, state, bbox, district_coll):
        d = self._state_dir(state)
        os.makedirs(d, exist_ok=True)
        coll = pystac.Collection(
            id=state,
            title=state,
            description=f"STAC Collection for data of {state} state.",
            license="CC-BY-4.0",
            extent=self._default_extent(bbox),
            providers=[self._provider()],
            keywords=["social-ecological", "sustainability", "CoRE stack", state],
        )
        coll.add_link(
            pystac.Link(
                rel=pystac.RelType.LICENSE,
                target="https://spdx.org/licenses/CC-BY-4.0.html",
                media_type="text/html",
            )
        )
        for target, title in [
            ("https://core-stack.org/", "CoRE Stack"),
            (
                "https://drive.google.com/file/d/1ZxovdpPThkN09cB1TcUYSE2BImI7M3k_/view",
                "Technical Manual",
            ),
            ("https://github.com/orgs/core-stack-org/repositories", "Github link"),
        ]:
            coll.add_link(
                pystac.Link(
                    rel="documentation",
                    target=target,
                    title=title,
                    media_type="application/pdf",
                )
            )
        coll.add_child(district_coll)
        coll.normalize_and_save(d, catalog_type=pystac.CatalogType.SELF_CONTAINED)
        return coll

    # -- tehsil catalog ------------------------------------------------------

    def _upsert_tehsil(self, state_coll):
        d = os.path.join(self.config.stac_files_dir, self.config.tehsil_dirname)
        path = os.path.join(d, "catalog.json")

        if os.path.exists(path):
            catalog = pystac.read_file(path)
        else:
            catalog = pystac.Catalog(
                id=self.config.tehsil_dirname,
                title=constants.TEHSIL_CATALOG_TITLE,
                description=constants.TEHSIL_CATALOG_DESCRIPTION,
            )

        if state_coll.id not in [c.id for c in catalog.get_children()]:
            catalog.add_child(state_coll)
        catalog.normalize_and_save(d, catalog_type=pystac.CatalogType.SELF_CONTAINED)

    # -- root catalog --------------------------------------------------------

    def _upsert_root(self):
        d = self.config.stac_files_dir
        root_path = os.path.join(d, "catalog.json")
        tehsil_path = os.path.join(d, self.config.tehsil_dirname, "catalog.json")

        if os.path.exists(root_path):
            root = pystac.read_file(root_path)
        else:
            root = pystac.Catalog(
                id="corestack_STAC",
                title=constants.ROOT_CATALOG_TITLE,
                description=constants.ROOT_CATALOG_DESCRIPTION,
            )

        tehsil = pystac.read_file(tehsil_path)
        if tehsil.id not in [c.id for c in root.get_children()]:
            root.add_child(tehsil)
        root.normalize_and_save(d, catalog_type=pystac.CatalogType.SELF_CONTAINED)

    # -- O(N) batch writer for high-throughput Pan-India STAC ----------------

    def write_block_batch(self, state, district, block, items, *, update_parents=True):
        """Write all ``items`` of a block in O(N) time (no O(N^2) rewrites).

        When ``update_parents=False`` (parallel worker mode), only files inside
        ``<block_dir>`` are written so multiple worker processes can run in
        parallel with zero lock contention; call ``reconcile_parents()`` once
        in the parent process afterward.
        """
        if not items:
            return [], None

        block_dir = self._block_dir(state, district, block)
        os.makedirs(block_dir, exist_ok=True)
        coll_path = os.path.join(block_dir, "collection.json")

        existing_coll = None
        existing_item_links = {}
        merged_bbox = None
        if os.path.exists(coll_path):
            try:
                with open(coll_path, "r", encoding="utf-8") as fh:
                    existing_coll = json.load(fh)
                for link in existing_coll.get("links") or []:
                    if link.get("rel") == "item" and link.get("href"):
                        existing_item_links[link["href"]] = link
                existing_bboxes = (
                    (existing_coll.get("extent") or {}).get("spatial") or {}
                ).get("bbox") or []
                if existing_bboxes:
                    merged_bbox = list(existing_bboxes[0])
            except Exception as exc:  # noqa: BLE001
                log.warning("Rebuilding unreadable block collection %s: %s", coll_path, exc)
                existing_coll = None

        touched = []
        for item in items:
            if item.bbox:
                merged_bbox = self._merge_bboxes(merged_bbox, list(item.bbox))
            item_dir = os.path.join(block_dir, item.id)
            os.makedirs(item_dir, exist_ok=True)
            item_path = os.path.join(item_dir, f"{item.id}.json")
            item_dict = item.to_dict(include_self_link=False)
            item_dict["collection"] = block
            item_dict["links"] = [
                {
                    "rel": "root",
                    "href": "../../../../../catalog.json",
                    "type": "application/json",
                    "title": constants.ROOT_CATALOG_TITLE,
                },
                {
                    "rel": "collection",
                    "href": "../collection.json",
                    "type": "application/json",
                    "title": block,
                },
                {
                    "rel": "parent",
                    "href": "../collection.json",
                    "type": "application/json",
                    "title": block,
                },
            ]
            _write_text_atomic(json.dumps(item_dict, indent=2), item_path)
            touched.append(item_path)
            rel_href = f"./{item.id}/{item.id}.json"
            existing_item_links[rel_href] = {
                "rel": "item",
                "href": rel_href,
                "type": "application/json",
            }

        final_bbox = merged_bbox or [68.0, 6.0, 98.0, 38.0]
        base = dict(existing_coll) if isinstance(existing_coll, dict) else {}
        block_payload = {
            "type": "Collection",
            "id": block,
            "stac_version": base.get("stac_version", "1.1.0"),
            "description": base.get(
                "description",
                f"STAC collection for {block} block data in {district}, {state}",
            ),
            "links": [
                {
                    "rel": "root",
                    "href": "../../../../catalog.json",
                    "type": "application/json",
                    "title": constants.ROOT_CATALOG_TITLE,
                },
                {
                    "rel": "parent",
                    "href": "../collection.json",
                    "type": "application/json",
                    "title": district,
                },
                *[existing_item_links[h] for h in sorted(existing_item_links)],
            ],
            "title": base.get("title", block),
            "extent": {
                "spatial": {"bbox": [final_bbox]},
                "temporal": {
                    "interval": [
                        [
                            constants.DEFAULT_START_DATE.strftime("%Y-%m-%dT%H:%M:%SZ"),
                            constants.DEFAULT_END_DATE.strftime("%Y-%m-%dT%H:%M:%SZ"),
                        ]
                    ]
                },
            },
            "license": base.get("license", "CC-BY-4.0"),
            "keywords": base.get(
                "keywords",
                ["social-ecological", "sustainability", "CoRE stack", block, district, state],
            ),
            "providers": base.get(
                "providers",
                [
                    {
                        "name": "CoRE Stack",
                        "roles": ["producer", "processor", "host", "licensor"],
                        "url": "https://core-stack.org/",
                    }
                ],
            ),
        }
        _write_text_atomic(json.dumps(block_payload, indent=2), coll_path)
        touched.append(coll_path)

        if update_parents:
            parent_touched = self.reconcile_parents([(state, district, block, final_bbox)])
            touched.extend(parent_touched)

        return touched, final_bbox

    def reconcile_parents(self, block_entries):
        """Update district/state/tehsil_wise/root catalogs once for many blocks.

        ``block_entries`` is an iterable of ``(state, district, block, bbox)``.
        Returns the list of parent JSON paths written.
        """
        from collections import defaultdict

        by_state = defaultdict(lambda: defaultdict(list))
        for st, dist, blk, bbox in block_entries:
            by_state[st][dist].append((blk, bbox))

        if not by_state:
            return []

        touched = []
        provider = [
            {
                "name": "CoRE Stack",
                "roles": ["producer", "processor", "host", "licensor"],
                "url": "https://core-stack.org/",
            }
        ]
        default_temporal = {
            "interval": [
                [
                    constants.DEFAULT_START_DATE.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    constants.DEFAULT_END_DATE.strftime("%Y-%m-%dT%H:%M:%SZ"),
                ]
            ]
        }

        def _load_existing(path):
            if not os.path.exists(path):
                return {}
            try:
                with open(path, "r", encoding="utf-8") as fh:
                    return json.load(fh)
            except Exception:  # noqa: BLE001
                return {}

        with _file_lock(self.lock_path):
            for st in sorted(by_state):
                state_dir = self._state_dir(st)
                os.makedirs(state_dir, exist_ok=True)
                state_path = os.path.join(state_dir, "collection.json")
                st_base = _load_existing(state_path)
                st_children = {
                    l["href"]: l
                    for l in (st_base.get("links") or [])
                    if l.get("rel") == "child" and l.get("href")
                }
                st_extra = [
                    l
                    for l in (st_base.get("links") or [])
                    if l.get("rel") not in ("root", "parent", "self", "child")
                ]
                st_bboxes = (
                    (st_base.get("extent") or {}).get("spatial") or {}
                ).get("bbox") or []
                st_bbox = list(st_bboxes[0]) if st_bboxes else None

                for dist in sorted(by_state[st]):
                    dist_dir = self._district_dir(st, dist)
                    os.makedirs(dist_dir, exist_ok=True)
                    dist_path = os.path.join(dist_dir, "collection.json")
                    d_base = _load_existing(dist_path)
                    d_children = {
                        l["href"]: l
                        for l in (d_base.get("links") or [])
                        if l.get("rel") == "child" and l.get("href")
                    }
                    d_bboxes = (
                        (d_base.get("extent") or {}).get("spatial") or {}
                    ).get("bbox") or []
                    d_bbox = list(d_bboxes[0]) if d_bboxes else None

                    for blk, blk_bbox in by_state[st][dist]:
                        href = f"./{blk}/collection.json"
                        d_children[href] = {
                            "rel": "child",
                            "href": href,
                            "type": "application/json",
                            "title": blk,
                        }
                        if blk_bbox:
                            d_bbox = self._merge_bboxes(d_bbox, list(blk_bbox))

                    d_final_bbox = d_bbox or [68.0, 6.0, 98.0, 38.0]
                    d_payload = {
                        "type": "Collection",
                        "id": dist,
                        "stac_version": d_base.get("stac_version", "1.1.0"),
                        "description": d_base.get(
                            "description",
                            f"STAC collection for data of {dist} district",
                        ),
                        "links": [
                            {
                                "rel": "root",
                                "href": "../../../catalog.json",
                                "type": "application/json",
                                "title": constants.ROOT_CATALOG_TITLE,
                            },
                            {
                                "rel": "parent",
                                "href": "../collection.json",
                                "type": "application/json",
                                "title": st,
                            },
                            *[d_children[h] for h in sorted(d_children)],
                        ],
                        "title": d_base.get("title", dist),
                        "extent": {
                            "spatial": {"bbox": [d_final_bbox]},
                            "temporal": default_temporal,
                        },
                        "license": d_base.get("license", "CC-BY-4.0"),
                        "keywords": d_base.get(
                            "keywords",
                            ["social-ecological", "sustainability", "CoRE stack", dist, st],
                        ),
                        "providers": d_base.get("providers", provider),
                    }
                    _write_text_atomic(json.dumps(d_payload, indent=2), dist_path)
                    touched.append(dist_path)

                    d_href = f"./{dist}/collection.json"
                    st_children[d_href] = {
                        "rel": "child",
                        "href": d_href,
                        "type": "application/json",
                        "title": dist,
                    }
                    st_bbox = self._merge_bboxes(st_bbox, d_final_bbox)

                st_final_bbox = st_bbox or [68.0, 6.0, 98.0, 38.0]
                st_payload = {
                    "type": "Collection",
                    "id": st,
                    "stac_version": st_base.get("stac_version", "1.1.0"),
                    "description": st_base.get(
                        "description",
                        f"STAC Collection for data of {st} state.",
                    ),
                    "links": [
                        {
                            "rel": "root",
                            "href": "../../catalog.json",
                            "type": "application/json",
                            "title": constants.ROOT_CATALOG_TITLE,
                        },
                        {
                            "rel": "parent",
                            "href": "../catalog.json",
                            "type": "application/json",
                            "title": constants.TEHSIL_CATALOG_TITLE,
                        },
                        *st_extra,
                        *[st_children[h] for h in sorted(st_children)],
                    ],
                    "title": st_base.get("title", st),
                    "extent": {
                        "spatial": {"bbox": [st_final_bbox]},
                        "temporal": default_temporal,
                    },
                    "license": st_base.get("license", "CC-BY-4.0"),
                    "keywords": st_base.get(
                        "keywords",
                        ["social-ecological", "sustainability", "CoRE stack", st],
                    ),
                    "providers": st_base.get("providers", provider),
                }
                _write_text_atomic(json.dumps(st_payload, indent=2), state_path)
                touched.append(state_path)

            # Update tehsil_wise/catalog.json
            tw_dir = os.path.join(self.config.stac_files_dir, self.config.tehsil_dirname)
            os.makedirs(tw_dir, exist_ok=True)
            tw_path = os.path.join(tw_dir, "catalog.json")
            tw_base = _load_existing(tw_path)
            tw_children = {
                l["href"]: l
                for l in (tw_base.get("links") or [])
                if l.get("rel") == "child" and l.get("href")
            }
            for st in sorted(by_state):
                href = f"./{st}/collection.json"
                tw_children[href] = {
                    "rel": "child",
                    "href": href,
                    "type": "application/json",
                    "title": st,
                }
            tw_payload = {
                "type": "Catalog",
                "id": self.config.tehsil_dirname,
                "stac_version": tw_base.get("stac_version", "1.1.0"),
                "description": tw_base.get(
                    "description", constants.TEHSIL_CATALOG_DESCRIPTION
                ),
                "links": [
                    {
                        "rel": "root",
                        "href": "../catalog.json",
                        "type": "application/json",
                        "title": constants.ROOT_CATALOG_TITLE,
                    },
                    {
                        "rel": "parent",
                        "href": "../catalog.json",
                        "type": "application/json",
                        "title": constants.ROOT_CATALOG_TITLE,
                    },
                    *[tw_children[h] for h in sorted(tw_children)],
                ],
                "title": tw_base.get("title", constants.TEHSIL_CATALOG_TITLE),
            }
            _write_text_atomic(json.dumps(tw_payload, indent=2), tw_path)
            touched.append(tw_path)

            # Update root catalog.json (preserve PanIndiaCatalogs and other children)
            root_path = os.path.join(self.config.stac_files_dir, "catalog.json")
            root_base = _load_existing(root_path)
            root_children = {
                l["href"]: l
                for l in (root_base.get("links") or [])
                if l.get("rel") == "child" and l.get("href")
            }
            tw_href = f"./{self.config.tehsil_dirname}/catalog.json"
            root_children[tw_href] = {
                "rel": "child",
                "href": tw_href,
                "type": "application/json",
                "title": constants.TEHSIL_CATALOG_TITLE,
            }
            root_payload = {
                "type": "Catalog",
                "id": root_base.get("id", "corestack_STAC"),
                "stac_version": root_base.get("stac_version", "1.1.0"),
                "description": root_base.get(
                    "description", constants.ROOT_CATALOG_DESCRIPTION
                ),
                "links": [
                    {
                        "rel": "root",
                        "href": "./catalog.json",
                        "type": "application/json",
                        "title": constants.ROOT_CATALOG_TITLE,
                    },
                    *[root_children[h] for h in sorted(root_children)],
                ],
                "title": root_base.get("title", constants.ROOT_CATALOG_TITLE),
            }
            _write_text_atomic(json.dumps(root_payload, indent=2), root_path)
            touched.append(root_path)

        return touched


# ---------------------------------------------------------------------------
# S3 sync
# ---------------------------------------------------------------------------


class S3Syncer:
    def __init__(self, access_key, secret_key, local_data_dir, path_prefix_map=None):
        self.access_key = access_key
        self.secret_key = secret_key
        self.local_data_dir = local_data_dir
        self.path_prefix_map = [
            (os.path.abspath(local_root), prefix.strip("/"))
            for local_root, prefix in (path_prefix_map or [])
            if local_root and prefix
        ]

    def _s3_relpath(self, path):
        abs_path = os.path.abspath(path)
        for local_root, prefix in self.path_prefix_map:
            if abs_path == local_root:
                return prefix
            if abs_path.startswith(local_root + os.sep):
                rel = os.path.relpath(abs_path, local_root).replace(os.sep, "/")
                return f"{prefix}/{rel}"
        return os.path.relpath(path, self.local_data_dir).replace(os.sep, "/")

    def sync(self, folder_path, s3_uri):
        destination = s3_uri + self._s3_relpath(folder_path) + "/"
        env = {
            **os.environ,
            "AWS_ACCESS_KEY_ID": self.access_key,
            "AWS_SECRET_ACCESS_KEY": self.secret_key,
        }
        log.info("S3 sync starting: %s -> %s", folder_path, destination)
        result = subprocess.run(
            ["aws", "s3", "sync", folder_path, destination],
            env=env,
            capture_output=True,
            text=True,
        )
        if result.returncode == 0:
            log.info(
                "S3 sync OK: %s -> %s\n%s",
                folder_path,
                destination,
                result.stdout.strip() or "(no changes)",
            )
        else:
            log.error(
                "S3 sync FAILED [rc=%s]: %s -> %s\nstdout:\n%s\nstderr:\n%s",
                result.returncode,
                folder_path,
                destination,
                result.stdout.strip(),
                result.stderr.strip(),
            )
        return result.returncode

    def upload_paths(self, paths, s3_uri):
        """Upload only the given local paths (files or directories) to S3."""
        env = {
            **os.environ,
            "AWS_ACCESS_KEY_ID": self.access_key,
            "AWS_SECRET_ACCESS_KEY": self.secret_key,
        }
        ok = True
        for path in paths:
            if not os.path.exists(path):
                log.warning("S3 upload skipped (does not exist): %s", path)
                continue
            rel = self._s3_relpath(path)
            if os.path.isdir(path):
                dest = s3_uri + rel + "/"
                cmd = ["aws", "s3", "sync", path, dest]
            else:
                dest = s3_uri + rel
                cmd = ["aws", "s3", "cp", path, dest]
            log.info("S3 upload: %s -> %s", path, dest)
            result = subprocess.run(cmd, env=env, capture_output=True, text=True)
            if result.returncode == 0:
                log.info(
                    "S3 upload OK: %s\n%s",
                    dest,
                    result.stdout.strip() or "(no changes)",
                )
            else:
                log.error(
                    "S3 upload FAILED [rc=%s]: %s\nstdout:\n%s\nstderr:\n%s",
                    result.returncode,
                    dest,
                    result.stdout.strip(),
                    result.stderr.strip(),
                )
                ok = False
        return ok


# ---------------------------------------------------------------------------
# STAC item builders (template method pattern)
# ---------------------------------------------------------------------------


class BaseSTACItemBuilder(ABC):
    def __init__(self, config, geoserver, metadata, style_parser):
        self.config = config
        self.geoserver = geoserver
        self.metadata = metadata
        self.style_parser = style_parser
        self._ws = None
        self._gs_layer = None

    def build(
        self,
        state,
        district,
        block,
        layer_name,
        overwrite=False,
        overwrite_metadata=False,
        **kwargs,
    ):
        log.info(
            "Building STAC item: state=%s district=%s block=%s layer=%s kwargs=%s",
            state,
            district,
            block,
            layer_name,
            kwargs,
        )
        description = self.metadata.get_layer_description(
            layer_name, overwrite_metadata
        )
        layer_map = self.metadata.get_layer_mapping(
            layer_name,
            district,
            block,
            kwargs.get("start_year", ""),
            overwrite_metadata=overwrite_metadata,
        )
        log.debug("Resolved layer_map: %s", layer_map)
        item = self._create_item(
            state, district, block, layer_name, description, layer_map, **kwargs
        )
        if item is None:
            log.error("Item creation returned None for layer=%s", layer_name)
            return None
        local_download_url = (kwargs.get("local_download_url") or "").strip()
        item.properties["corestack:asset_source"] = (
            "local" if local_download_url else "geoserver"
        )
        item.properties["corestack:geoserver_workspace"] = layer_map["workspace"]
        item.properties["corestack:geoserver_layer"] = layer_map["layer_name"]
        item = self._add_data_asset(item, layer_map, **kwargs)
        item = self._add_extensions(
            item, layer_map, overwrite_metadata=overwrite_metadata, **kwargs
        )
        self._add_style_asset(item, layer_map)
        if kwargs.get("local_thumbnail") and kwargs.get("local_path"):
            item = self._add_local_thumbnail(
                item, state, district, block, layer_name, layer_map, **kwargs
            )
        elif not kwargs.get("skip_thumbnail") and not local_download_url:
            item = self._add_thumbnail(
                item, state, district, block, layer_name, layer_map, **kwargs
            )
        elif kwargs.get("preserve_existing_thumbnail"):
            start_year = kwargs.get("start_year", "")
            fname = self._thumbnail_filename(state, district, block, layer_name, start_year)
            thumb_path = os.path.join(self.config.thumbnail_dir, fname)
            if os.path.exists(thumb_path):
                self._add_thumbnail_asset(item, thumb_path)
        log.info(
            "Built STAC item id=%s assets=%s bbox=%s",
            item.id,
            list(item.assets.keys()),
            item.bbox,
        )
        return item

    @abstractmethod
    def _create_item(
        self, state, district, block, layer_name, description, layer_map, **kw
    ): ...

    @abstractmethod
    def _add_data_asset(self, item, layer_map, **kw): ...

    @abstractmethod
    def _add_extensions(self, item, layer_map, **kw): ...

    def _add_local_thumbnail(self, item, state, district, block, layer_name, layer_map, **kw):
        start_year = kw.get("start_year", "")
        fname = self._thumbnail_filename(state, district, block, layer_name, start_year)
        path = os.path.join(self.config.thumbnail_dir, fname)
        local_path = kw.get("local_path")
        if not kw.get("overwrite") and os.path.exists(path):
            self._add_thumbnail_asset(item, path)
            return item

        is_raster = isinstance(self, RasterSTACItemBuilder)
        if is_raster:
            style_classes = None
            style_url = (layer_map.get("style_file_url") or "").strip()
            if style_url:
                try:
                    style_classes = self.style_parser.parse_raster_style(style_url)
                except Exception:  # noqa: BLE001
                    style_classes = None
            ok = LocalThumbnailRenderer.render_raster_thumbnail(
                local_path, path, style_classes=style_classes
            )
        else:
            ok = LocalThumbnailRenderer.render_vector_thumbnail(local_path, path)

        if ok:
            self._add_thumbnail_asset(item, path)
        return item

    def _add_thumbnail(self, item, state, district, block, layer_name, layer_map, **kw):
        start_year = kw.get("start_year", "")
        fname = self._thumbnail_filename(state, district, block, layer_name, start_year)
        path = os.path.join(self.config.thumbnail_dir, fname)
        style = self.geoserver.fetch_layer_default_style(self._ws, self._gs_layer) or ""
        url = self.geoserver.wms_thumbnail_url(
            self._ws,
            self._gs_layer,
            item.bbox,
            style=style,
        )
        if self.geoserver.download_thumbnail(url, path):
            self._add_thumbnail_asset(item, path)
            log.info(
                "Thumbnail asset attached to item=%s style=%s href=%s",
                item.id,
                style or "(WMS default)",
                item.assets["thumbnail"].href,
            )
        else:
            log.warning(
                "Skipping thumbnail asset for item=%s (download failed). url=%s",
                item.id,
                url,
            )
        return item

    @staticmethod
    def _add_style_asset(item, layer_map):
        style_url = (layer_map.get("style_file_url") or "").strip()
        if not style_url:
            log.info("No style_file_url for item=%s; skipping style asset", item.id)
            return item
        item.add_asset(
            "style",
            pystac.Asset(
                href=style_url,
                media_type=pystac.MediaType.XML,
                roles=["metadata"],
                title="QGIS Style file",
            ),
        )
        return item

    def _add_thumbnail_asset(self, item, thumbnail_path):
        if self.config.s3_thumbnail_prefix:
            rel = os.path.relpath(
                thumbnail_path, start=self.config.thumbnail_dir
            ).replace(os.sep, "/")
            s3_rel = f"{self.config.s3_thumbnail_prefix.strip('/')}/{rel}"
        else:
            s3_rel = os.path.relpath(
                thumbnail_path, start=self.config.local_data_dir
            ).replace(os.sep, "/")
        item.add_asset(
            "thumbnail",
            pystac.Asset(
                href=os.path.join(self.config.thumbnail_data_url, s3_rel),
                media_type=pystac.MediaType.PNG,
                roles=["thumbnail"],
                title="Thumbnail",
            ),
        )
        return item

    @staticmethod
    def _item_id(state, district, block, layer_name, start_year=""):
        parts = [state, district, block, layer_name]
        if start_year:
            parts.append(str(start_year))
        return "_".join(parts)

    @staticmethod
    def _layer_title(display_name, start_year=""):
        if start_year:
            return f"{display_name} : {start_year}"
        return display_name

    @staticmethod
    def _thumbnail_filename(state, district, block, layer_name, start_year=""):
        base = f"{state}_{district}_{block}_{layer_name}"
        if start_year:
            base += f"_{start_year}"
        return base + ".png"


class RasterSTACItemBuilder(BaseSTACItemBuilder):
    def _create_item(
        self, state, district, block, layer_name, description, layer_map, **kw
    ):
        start_year = kw.get("start_year", "")
        ws, gs_layer = layer_map["workspace"], layer_map["layer_name"]
        local_path = kw.get("local_path")

        meta = None
        if local_path:
            meta = LocalFileMetadataReader.fetch_raster_metadata(local_path)
        if meta is None and not kw.get("local_only"):
            desc_url = self.geoserver.raster_describe_url(ws, gs_layer)
            meta = self.geoserver.fetch_raster_metadata(desc_url)
            if meta is None:
                meta = self.geoserver.fetch_raster_metadata_rest(ws, gs_layer)
        if meta is None:
            log.error(
                "Could not fetch raster metadata for layer=%s ws=%s gs_layer=%s local_path=%s",
                layer_name,
                ws,
                gs_layer,
                local_path,
            )
            return None

        bbox, footprint, crs, shape = meta
        self._ws = ws
        self._gs_layer = gs_layer

        props = {
            "title": self._layer_title(layer_map["display_name"], start_year),
            "description": description,
            "gsd": layer_map["gsd"],
            "keywords": [t for t in [layer_map["theme"]] if t],
        }
        if start_year:
            sd = pd.to_datetime(f"{start_year}-{constants.AGRI_YEAR_START_DATE}")
            ed = pd.to_datetime(f"{int(start_year) + 1}-{constants.AGRI_YEAR_END_DATE}")
            props["start_datetime"] = sd.isoformat() + "Z"
            props["end_datetime"] = ed.isoformat() + "Z"
        else:
            props["start_datetime"] = constants.DEFAULT_START_DATE.strftime(
                "%Y-%m-%dT%H:%M:%SZ"
            )
            props["end_datetime"] = constants.DEFAULT_END_DATE.strftime(
                "%Y-%m-%dT%H:%M:%SZ"
            )

        loc_codes = _stac_location_codes_properties(
            footprint, bbox, state, district, block, layer_name=layer_name
        )
        if loc_codes:
            props["location_codes"] = loc_codes

        item = pystac.Item(
            id=self._item_id(state, district, block, layer_name, start_year),
            geometry=footprint,
            bbox=bbox,
            datetime=datetime.datetime.now(datetime.timezone.utc),
            properties=props,
        )

        proj = pystac.extensions.projection.ProjectionExtension.ext(
            item, add_if_missing=True
        )
        proj.epsg = crs
        proj.shape = shape
        return item

    def _add_data_asset(self, item, layer_map, **kw):
        local_url = (kw.get("local_download_url") or "").strip()
        if local_url:
            media_type = _local_media_type(
                kw.get("local_path"), pystac.MediaType.GEOTIFF
            )
            url = local_url
        else:
            media_type = pystac.MediaType.GEOTIFF
            url = self.geoserver.raster_data_url(
                layer_map["workspace"], layer_map["layer_name"]
            )
        item.add_asset(
            "data",
            pystac.Asset(
                href=url,
                media_type=media_type,
                roles=["data"],
                title="Raster Layer",
            ),
        )
        return item

    def _add_extensions(self, item, layer_map, **kw):
        style_url = (layer_map.get("style_file_url") or "").strip()
        if not style_url:
            log.warning(
                "No style_file_url for item=%s; skipping classification extension",
                item.id,
            )
            return item
        style_classes = self.style_parser.parse_raster_style(style_url)
        cls_ext = pystac.extensions.classification.ClassificationExtension.ext(
            item.assets["data"], add_if_missing=True
        )
        cls_ext.classes = [
            pystac.extensions.classification.Classification.create(
                value=int(c["value"]),
                name=c.get("label") or f"Class {c['value']}",
                description=c.get("label"),
                color_hint=c["color"].replace("#", ""),
            )
            for c in style_classes
        ]
        return item


class VectorSTACItemBuilder(BaseSTACItemBuilder):
    def _create_item(
        self, state, district, block, layer_name, description, layer_map, **kw
    ):
        ws, gs_layer = layer_map["workspace"], layer_map["layer_name"]
        local_path = kw.get("local_path")

        meta = None
        if local_path:
            meta = LocalFileMetadataReader.fetch_vector_metadata(local_path)
        if meta is None and not kw.get("local_only"):
            meta = self.geoserver.fetch_vector_metadata(ws, gs_layer)
        if meta is None:
            log.error(
                "Could not fetch vector metadata for layer=%s ws=%s gs_layer=%s local_path=%s",
                layer_name,
                ws,
                gs_layer,
                local_path,
            )
            return None

        bbox, footprint, columns = meta
        self._ws = ws
        self._gs_layer = gs_layer
        self._columns = columns

        vec_props = {
            "title": layer_map["display_name"],
            "description": description,
            "start_datetime": constants.DEFAULT_START_DATE.strftime(
                "%Y-%m-%dT%H:%M:%SZ"
            ),
            "end_datetime": constants.DEFAULT_END_DATE.strftime(
                "%Y-%m-%dT%H:%M:%SZ"
            ),
            "keywords": [t for t in [layer_map["theme"]] if t],
        }
        loc_codes = _stac_location_codes_properties(
            footprint, bbox, state, district, block, layer_name=layer_name
        )
        if loc_codes:
            vec_props["location_codes"] = loc_codes

        item = pystac.Item(
            id=self._item_id(state, district, block, layer_name),
            geometry=footprint,
            bbox=bbox,
            datetime=datetime.datetime.now(datetime.timezone.utc),
            properties=vec_props,
        )
        return item

    def _add_data_asset(self, item, layer_map, **kw):
        local_url = (kw.get("local_download_url") or "").strip()
        if local_url:
            media_type = _local_media_type(
                kw.get("local_path"), "application/geopackage+sqlite3"
            )
            url = local_url
        else:
            media_type = pystac.MediaType.GEOJSON
            url = self.geoserver.vector_data_url(
                layer_map["workspace"], layer_map["layer_name"]
            )
        item.add_asset(
            "data",
            pystac.Asset(
                href=url,
                media_type=media_type,
                roles=["data"],
                title="Vector Layer",
            ),
        )
        return item

    def _add_extensions(self, item, layer_map, **kw):
        col_desc = self.metadata.get_vector_column_descriptions(
            layer_map["ee_layer_name"],
            kw.get("overwrite_metadata", False),
        )
        desc_map = {
            k: _clean_csv_value(v, "")
            for k, v in zip(col_desc["column_name"], col_desc["column_description"])
        }

        tbl = pystac.extensions.table.TableExtension.ext(item, add_if_missing=True)
        tbl.columns = [
            {
                "name": col["name"],
                "type": col["type"],
                "description": desc_map.get(col["name"]) or col["name"],
            }
            for col in self._columns
        ]
        return item


# ---------------------------------------------------------------------------
# Top-level orchestrator
# ---------------------------------------------------------------------------


class STACCollectionGenerator:
    def __init__(self, config=None):
        self.config = config or STACConfig()
        self.geoserver = GeoServerClient(
            self.config.geoserver_base_url,
            username=GEOSERVER_USERNAME,
            password=GEOSERVER_PASSWORD,
        )
        self.metadata = MetadataProvider(self.config)
        self.style_parser = StyleParser(self.config.style_file_dir)
        self.catalog_mgr = CatalogManager(self.config)
        path_prefix_map = []
        if self.config.s3_catalog_prefix:
            path_prefix_map.append(
                (self.config.stac_files_dir, self.config.s3_catalog_prefix)
            )
        if self.config.s3_thumbnail_prefix:
            path_prefix_map.append(
                (self.config.thumbnail_dir, self.config.s3_thumbnail_prefix)
            )
        self.s3_syncer = S3Syncer(
            S3_ACCESS_KEY,
            S3_SECRET_KEY,
            self.config.local_data_dir,
            path_prefix_map=path_prefix_map,
        )

    def _builder_args(self):
        return (self.config, self.geoserver, self.metadata, self.style_parser)

    def generate_raster(
        self,
        state,
        district,
        block,
        layer_name,
        start_year="",
        end_year="",
        upload_to_s3=False,
        overwrite=False,
        overwrite_metadata=False,
    ):
        log.info(
            "generate_raster start: state=%s district=%s block=%s layer=%s "
            "start_year=%s end_year=%s upload_to_s3=%s overwrite=%s overwrite_metadata=%s",
            state,
            district,
            block,
            layer_name,
            start_year,
            end_year,
            upload_to_s3,
            overwrite,
            overwrite_metadata,
        )
        state, district, block = (
            sanitize_text(x.lower()) for x in (state, district, block)
        )
        builder = RasterSTACItemBuilder(*self._builder_args())

        if start_year and end_year:
            years = [str(y) for y in range(int(start_year), int(end_year) + 1)]
        else:
            years = [start_year]

        items_with_years = []
        for year in years:
            item = builder.build(
                state,
                district,
                block,
                layer_name,
                overwrite=overwrite,
                overwrite_metadata=overwrite_metadata,
                start_year=year,
            )
            if item is None:
                log.error(
                    "generate_raster aborted: item not built for layer=%s year=%s",
                    layer_name,
                    year,
                )
                continue
            items_with_years.append((year, item))

        if not items_with_years:
            log.error("generate_raster: no items were built for layer=%s", layer_name)
            return False

        built = []
        s3_paths = set()
        with _file_lock(self.catalog_mgr.lock_path):
            for year, item in items_with_years:
                touched = self.catalog_mgr.update(state, district, block, item)
                if upload_to_s3:
                    s3_paths.update(touched)
                    thumb_fname = BaseSTACItemBuilder._thumbnail_filename(
                        state, district, block, layer_name, year
                    )
                    thumb_path = os.path.join(self.config.thumbnail_dir, thumb_fname)
                    if os.path.exists(thumb_path):
                        s3_paths.add(thumb_path)
                log.info("generate_raster built item=%s", item.id)
                built.append(item.id)

            if upload_to_s3:
                if not self._sync_s3(paths=list(s3_paths)):
                    log.error(
                        "generate_raster: S3 sync failed for layer=%s items=%s",
                        layer_name,
                        built,
                    )
                    return False
            else:
                log.info("Skipping S3 sync (upload_to_s3=False)")
        log.info("generate_raster done: built %d item(s)=%s", len(built), built)
        return True

    def generate_vector(
        self,
        state,
        district,
        block,
        layer_name,
        upload_to_s3=False,
        overwrite=False,
        overwrite_metadata=False,
    ):
        log.info(
            "generate_vector start: state=%s district=%s block=%s layer=%s "
            "upload_to_s3=%s overwrite=%s overwrite_metadata=%s",
            state,
            district,
            block,
            layer_name,
            upload_to_s3,
            overwrite,
            overwrite_metadata,
        )
        state, district, block = (
            sanitize_text(x.lower()) for x in (state, district, block)
        )
        builder = VectorSTACItemBuilder(*self._builder_args())
        item = builder.build(
            state,
            district,
            block,
            layer_name,
            overwrite=overwrite,
            overwrite_metadata=overwrite_metadata,
        )
        if item is None:
            log.error(
                "generate_vector aborted: item not built for layer=%s", layer_name
            )
            return False
        with _file_lock(self.catalog_mgr.lock_path):
            touched = self.catalog_mgr.update(state, district, block, item)
            if upload_to_s3:
                s3_paths = set(touched)
                thumb_fname = BaseSTACItemBuilder._thumbnail_filename(
                    state, district, block, layer_name
                )
                thumb_path = os.path.join(self.config.thumbnail_dir, thumb_fname)
                if os.path.exists(thumb_path):
                    s3_paths.add(thumb_path)
                if not self._sync_s3(paths=list(s3_paths)):
                    log.error(
                        "generate_vector: S3 sync failed for layer=%s item=%s",
                        layer_name,
                        item.id,
                    )
                    return False
            else:
                log.info("Skipping S3 sync (upload_to_s3=False)")
        log.info("generate_vector done: item=%s", item.id)
        return True

    def sync_tehsil_layers(
        self,
        state,
        district,
        block,
        targets,
        upload_to_s3=False,
        overwrite=False,
        overwrite_metadata=False,
        batch_write=False,
        update_parents=True,
        mark_db=None,
    ):
        """Build STAC items for all given layers of one tehsil, update catalogs
        serially under one lock (or in O(N) via ``batch_write=True``), and
        upload to S3 at most once for the tehsil.

        Each entry in ``targets`` is a dict with keys:
        ``layer_type`` ("raster" | "vector"), ``layer_name``, optional
        ``start_year`` / ``end_year``, and optional ``layer_ids`` (list of DB PKs).
        ``Layer.is_stac_specs_generated`` is flipped only when ``mark_db`` is
        allowed (defaults to ``not upload_to_s3 or s3_synced``).
        """
        state_s, district_s, block_s = (
            sanitize_text(x.lower()) for x in (state, district, block)
        )
        raster_builder = RasterSTACItemBuilder(*self._builder_args())
        vector_builder = VectorSTACItemBuilder(*self._builder_args())

        built_entries = []  # (target, [(year_or_empty, item), ...])
        failed = []

        for target in targets:
            layer_type = target["layer_type"]
            layer_name = target["layer_name"]
            start_year = str(target.get("start_year", "") or "")
            end_year = str(target.get("end_year", "") or "")
            skip_thumbnail = bool(target.get("skip_thumbnail", False))
            local_thumbnail = bool(target.get("local_thumbnail", False))
            preserve_thumb = bool(target.get("preserve_existing_thumbnail", False))
            local_only = bool(target.get("local_only", False))
            try:
                if layer_type == "raster":
                    if start_year and end_year:
                        years = [
                            str(y) for y in range(int(start_year), int(end_year) + 1)
                        ]
                    else:
                        years = [start_year]
                    local_paths_by_year = target.get("local_paths_by_year") or {}
                    local_urls_by_year = target.get("local_download_urls_by_year") or {}
                    items_with_years = []
                    for year in years:
                        build_kwargs = {
                            "overwrite": overwrite,
                            "overwrite_metadata": overwrite_metadata,
                            "start_year": year,
                        }
                        lpath = local_paths_by_year.get(year) or target.get("local_path")
                        lurl = local_urls_by_year.get(year) or target.get("local_download_url")
                        if lpath:
                            build_kwargs["local_path"] = lpath
                        if lurl:
                            build_kwargs["local_download_url"] = lurl
                        if skip_thumbnail:
                            build_kwargs["skip_thumbnail"] = True
                        if local_thumbnail:
                            build_kwargs["local_thumbnail"] = True
                        if preserve_thumb:
                            build_kwargs["preserve_existing_thumbnail"] = True
                        if local_only:
                            build_kwargs["local_only"] = True
                        item = raster_builder.build(
                            state_s,
                            district_s,
                            block_s,
                            layer_name,
                            **build_kwargs,
                        )
                        if item is None:
                            log.error(
                                "sync_tehsil_layers: raster item not built for "
                                "%s/%s/%s layer=%s year=%s",
                                state_s,
                                district_s,
                                block_s,
                                layer_name,
                                year,
                            )
                            continue
                        items_with_years.append((year, item))
                    if not items_with_years:
                        failed.append({**target, "reason": "raster item build failed"})
                        continue
                    built_entries.append((target, items_with_years))
                elif layer_type == "vector":
                    build_kwargs = {
                        "overwrite": overwrite,
                        "overwrite_metadata": overwrite_metadata,
                    }
                    if target.get("local_path"):
                        build_kwargs["local_path"] = target["local_path"]
                    if target.get("local_download_url"):
                        build_kwargs["local_download_url"] = target["local_download_url"]
                    if skip_thumbnail:
                        build_kwargs["skip_thumbnail"] = True
                    if local_thumbnail:
                        build_kwargs["local_thumbnail"] = True
                    if preserve_thumb:
                        build_kwargs["preserve_existing_thumbnail"] = True
                    if local_only:
                        build_kwargs["local_only"] = True
                    item = vector_builder.build(
                        state_s,
                        district_s,
                        block_s,
                        layer_name,
                        **build_kwargs,
                    )
                    if item is None:
                        log.error(
                            "sync_tehsil_layers: vector item not built for "
                            "%s/%s/%s layer=%s",
                            state_s,
                            district_s,
                            block_s,
                            layer_name,
                        )
                        failed.append({**target, "reason": "vector item build failed"})
                        continue
                    built_entries.append((target, [("", item)]))
                else:
                    failed.append(
                        {**target, "reason": f"unknown layer_type: {layer_type}"}
                    )
            except Exception as exc:  # noqa: BLE001
                log.exception(
                    "sync_tehsil_layers: error building %s/%s/%s layer=%s",
                    state_s,
                    district_s,
                    block_s,
                    layer_name,
                )
                failed.append({**target, "reason": str(exc)})

        if not built_entries:
            return {
                "state": state,
                "district": district,
                "block": block,
                "state_slug": state_s,
                "district_slug": district_s,
                "block_slug": block_s,
                "bbox": None,
                "built": [],
                "failed": failed,
                "s3_synced": None,
                "s3_paths_count": 0,
            }

        s3_paths = set()
        built_report = []
        s3_synced = None
        block_bbox = None

        if batch_write:
            all_items = []
            for target, items_with_years in built_entries:
                layer_name = target["layer_name"]
                item_ids = []
                for year, item in items_with_years:
                    all_items.append(item)
                    item_ids.append(item.id)
                    if upload_to_s3:
                        thumb_fname = BaseSTACItemBuilder._thumbnail_filename(
                            state_s, district_s, block_s, layer_name, year
                        )
                        thumb_path = os.path.join(self.config.thumbnail_dir, thumb_fname)
                        if os.path.exists(thumb_path):
                            s3_paths.add(thumb_path)
                built_report.append({**target, "item_ids": item_ids})

            touched, block_bbox = self.catalog_mgr.write_block_batch(
                state_s,
                district_s,
                block_s,
                all_items,
                update_parents=update_parents,
            )
            if upload_to_s3:
                s3_paths.update(touched)
                s3_synced = bool(self._sync_s3(paths=sorted(s3_paths)))
        else:
            with _file_lock(self.catalog_mgr.lock_path):
                for target, items_with_years in built_entries:
                    layer_name = target["layer_name"]
                    item_ids = []
                    for year, item in items_with_years:
                        touched = self.catalog_mgr.update(state_s, district_s, block_s, item)
                        if item.bbox:
                            block_bbox = self.catalog_mgr._merge_bboxes(
                                block_bbox, list(item.bbox)
                            )
                        if upload_to_s3:
                            s3_paths.update(touched)
                            thumb_fname = BaseSTACItemBuilder._thumbnail_filename(
                                state_s, district_s, block_s, layer_name, year
                            )
                            thumb_path = os.path.join(self.config.thumbnail_dir, thumb_fname)
                            if os.path.exists(thumb_path):
                                s3_paths.add(thumb_path)
                        item_ids.append(item.id)
                    built_report.append({**target, "item_ids": item_ids})

                if upload_to_s3:
                    s3_synced = bool(self._sync_s3(paths=sorted(s3_paths)))
                    if not s3_synced:
                        log.error(
                            "sync_tehsil_layers: S3 sync failed for %s/%s/%s (%d path(s))",
                            state_s,
                            district_s,
                            block_s,
                            len(s3_paths),
                        )
                else:
                    log.info(
                        "sync_tehsil_layers: skipping S3 sync for %s/%s/%s (upload_to_s3=False)",
                        state_s,
                        district_s,
                        block_s,
                    )

        should_mark = (not upload_to_s3 or s3_synced) if mark_db is None else bool(mark_db and (not upload_to_s3 or s3_synced))
        if should_mark:
            for entry in built_report:
                for lid in entry.get("layer_ids") or []:
                    if lid:
                        _mark_layer_stac_generated(lid)

        return {
            "state": state,
            "district": district,
            "block": block,
            "state_slug": state_s,
            "district_slug": district_s,
            "block_slug": block_s,
            "bbox": block_bbox,
            "built": built_report,
            "failed": failed,
            "s3_synced": s3_synced,
            "s3_paths_count": len(s3_paths),
        }

    def swap_tehsil_urls_to_geoserver(
        self,
        state,
        district,
        block,
        *,
        upload_to_s3=False,
        keep_local_alternate=True,
        dry_run=False,
    ):
        """Swap local-serving STAC ``data`` asset URLs to GeoServer WCS/WFS URLs.

        Performs zero GeoServer requests: reads the tehsil's STAC item JSONs on
        disk, rewrites ``assets["data"]`` using each item's stored GeoServer
        workspace/layer metadata (or ``layer_mapping.csv`` fallback), writes
        atomically, and runs one targeted S3 upload when ``upload_to_s3=True``.
        """
        state_s, district_s, block_s = (
            sanitize_text(x.lower()) for x in (state, district, block)
        )
        block_dir = self.catalog_mgr._block_dir(state_s, district_s, block_s)
        if not os.path.isdir(block_dir):
            return {
                "state": state,
                "district": district,
                "block": block,
                "swapped": [],
                "already_geoserver": 0,
                "skipped": [],
                "s3_synced": None,
            }

        swapped = []
        already_geoserver = 0
        skipped = []
        touched_paths = []
        item_prefix = f"{state_s}_{district_s}_{block_s}_"

        with _file_lock(self.catalog_mgr.lock_path):
            for entry in sorted(os.listdir(block_dir)):
                item_path = os.path.join(block_dir, entry, f"{entry}.json")
                if not os.path.isfile(item_path):
                    continue
                try:
                    with open(item_path, "r", encoding="utf-8") as fh:
                        item_dict = json.load(fh)
                except Exception as exc:  # noqa: BLE001
                    skipped.append({"item": entry, "reason": f"invalid json: {exc}"})
                    continue

                assets = item_dict.get("assets") or {}
                data_asset = assets.get("data")
                if not isinstance(data_asset, dict):
                    skipped.append({"item": entry, "reason": "no data asset"})
                    continue

                props = item_dict.setdefault("properties", {})
                href = str(data_asset.get("href") or "")
                asset_source = props.get("corestack:asset_source")
                is_local = asset_source == "local" or "/download_local_layer/" in href
                if not is_local:
                    already_geoserver += 1
                    continue

                ws = props.get("corestack:geoserver_workspace")
                gs_layer = props.get("corestack:geoserver_layer")
                is_raster = (
                    "geotiff" in str(data_asset.get("type") or "").lower()
                    or "tiff" in str(data_asset.get("type") or "").lower()
                    or str(data_asset.get("title") or "").lower().startswith("raster")
                )

                if not (ws and gs_layer):
                    # Derive layer_name (+ optional start_year) from item ID
                    rest = entry[len(item_prefix) :] if entry.startswith(item_prefix) else entry
                    m_yr = re.match(r"^(.+)_(\d{4})$", rest)
                    stac_layer = m_yr.group(1) if m_yr else rest
                    start_year = m_yr.group(2) if m_yr else ""
                    try:
                        layer_map = self.metadata.get_layer_mapping(
                            stac_layer, district_s, block_s, start_year
                        )
                        ws = layer_map["workspace"]
                        gs_layer = layer_map["layer_name"]
                    except Exception as exc:  # noqa: BLE001
                        skipped.append(
                            {"item": entry, "reason": f"mapping lookup failed: {exc}"}
                        )
                        continue

                if is_raster:
                    gs_url = self.geoserver.raster_data_url(ws, gs_layer)
                    gs_type = pystac.MediaType.GEOTIFF
                else:
                    gs_url = self.geoserver.vector_data_url(ws, gs_layer)
                    gs_type = pystac.MediaType.GEOJSON

                if keep_local_alternate and href:
                    assets["local_download"] = {
                        "href": href,
                        "type": data_asset.get("type"),
                        "title": "Local Direct Download",
                        "roles": ["data", "alternate"],
                    }

                data_asset["href"] = gs_url
                data_asset["type"] = gs_type
                props["corestack:asset_source"] = "geoserver"
                props["corestack:geoserver_workspace"] = ws
                props["corestack:geoserver_layer"] = gs_layer

                if not dry_run:
                    _write_text_atomic(json.dumps(item_dict, indent=2), item_path)
                    touched_paths.append(item_path)
                swapped.append({"item": entry, "href": gs_url})

            s3_synced = None
            if upload_to_s3 and not dry_run and touched_paths:
                s3_synced = bool(self._sync_s3(paths=sorted(touched_paths)))

        return {
            "state": state,
            "district": district,
            "block": block,
            "swapped": swapped,
            "already_geoserver": already_geoserver,
            "skipped": skipped,
            "s3_synced": s3_synced,
        }

    def _sync_s3(self, paths=None):
        if paths:
            log.info(
                "Targeted S3 upload of %d path(s) to %s", len(paths), self.config.s3_uri
            )
            return self.s3_syncer.upload_paths(paths, self.config.s3_uri)
        log.info(
            "Full S3 sync of STAC catalog and thumbnails to %s", self.config.s3_uri
        )
        rc_catalog = self.s3_syncer.sync(self.config.stac_files_dir, self.config.s3_uri)
        rc_thumbs = self.s3_syncer.sync(self.config.thumbnail_dir, self.config.s3_uri)
        if rc_catalog == 0 and rc_thumbs == 0:
            log.info("S3 sync complete: catalog + thumbnails uploaded successfully")
        else:
            log.error(
                "S3 sync incomplete: catalog_rc=%s thumbnails_rc=%s",
                rc_catalog,
                rc_thumbs,
            )
        return rc_catalog == 0 and rc_thumbs == 0


# ---------------------------------------------------------------------------
# Celery task entry point (module-level so workers autoload by task name)
# ---------------------------------------------------------------------------


@app.task(bind=True)
def generate_stac_collection_task(
    self,
    layer_type,
    state,
    district,
    block,
    layer_name,
    start_year="",
    end_year="",
    upload_to_s3=False,
    overwrite=False,
    overwrite_metadata=False,
    layer_id=None,
):
    generator = STACCollectionGenerator()
    if layer_type == "raster":
        result = generator.generate_raster(
            state,
            district,
            block,
            layer_name,
            start_year=start_year,
            end_year=end_year,
            upload_to_s3=upload_to_s3,
            overwrite=overwrite,
            overwrite_metadata=overwrite_metadata,
        )
    elif layer_type == "vector":
        result = generator.generate_vector(
            state,
            district,
            block,
            layer_name,
            upload_to_s3=upload_to_s3,
            overwrite=overwrite,
            overwrite_metadata=overwrite_metadata,
        )
    else:
        raise ValueError(f"Unknown layer_type: {layer_type}")

    if result and layer_id:
        _mark_layer_stac_generated(layer_id)

    return result


def _mark_layer_stac_generated(layer_id):
    """Flip `Layer.is_stac_specs_generated=True` without re-firing the trigger signal.

    Updates prod via API when PROD_BACKEND_URL is configured; otherwise uses
    queryset `.update()` locally so `post_save` is NOT invoked (avoiding any
    redundant re-dispatch from the auto-trigger handler).
    """
    try:
        from computing.utils import _get_prod_backend_url, _update_layer_sync_remote

        if _get_prod_backend_url():
            _update_layer_sync_remote(
                layer_id,
                is_stac_specs_generated=True,
                skip_stac=True,
            )
            return

        from computing.models import Layer

        Layer.objects.filter(id=layer_id).update(is_stac_specs_generated=True)
    except Exception as exc:  # noqa: BLE001
        log.error("Failed to mark layer id=%s as STAC-generated: %s", layer_id, exc)
