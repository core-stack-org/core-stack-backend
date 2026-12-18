"""Contextual multilevel scope resolution and weighted SHRUG aggregation.

Supports all CoRE Stack geographic resolutions (``country``, ``state``,
``district``, ``tehsil``/``block``, ``gp``, ``mws``, ``village``, and ``bbox``)
plus live web-map ``zoom`` level selection. Uses SQLite R-tree indexes and an
optional pre-dissolved boundary cache, falling back automatically to on-demand
dissolve when no cache is present.
"""

from __future__ import annotations

import json
import math
import re
import shutil
import sqlite3
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Mapping, Sequence

import geopandas as gpd
import numpy as np
import pandas as pd
from shapely import make_valid
from shapely.geometry import Point, box, shape
from shapely.ops import unary_union

from .admin import (
    ADMIN_GEOMETRY_COLUMN,
    ADMIN_TABLE,
    AdminScope,
    CSAdminSource,
    format_admin_name,
    normalize_key,
    normalize_scope_name,
)
from .data_paths import resolve_data_path, resolve_shrug_resource
from .gpkg import gpkg_geometry_to_shape, quote_identifier, read_features, read_table
from .shrug_crosswalk import METRIC_CRS, fetch_admin_shrid_matches

SUPPORTED_LEVELS = ("country", "state", "district", "tehsil", "block", "gp", "mws", "village", "bbox")
SUPPORTED_GRANULARITIES = ("auto", "unit", "children", "state", "district", "tehsil", "gp", "mws", "village")

# Zoom-to-simplification tolerances in EPSG:4326 degrees for optional live web-map serving
ZOOM_SIMPLIFY_DEGREES: tuple[tuple[float, float], ...] = (
    (6.0, 0.02),
    (8.0, 0.006),
    (10.0, 0.002),
    (12.0, 0.0005),
)


def _fast_simplify(geoseries: gpd.GeoSeries, tolerance: float) -> gpd.GeoSeries:
    """Run fast Douglas-Peucker simplification and repair any invalid rings."""

    simplified = geoseries.simplify(tolerance, preserve_topology=False)
    return simplified.map(lambda g: make_valid(g) if g is not None and not g.is_valid else g)


@dataclass(frozen=True)
class MultilevelScope:
    """Normalized geographic request scope across all CoRE Stack levels."""

    level: str = "tehsil"
    state_name: str | None = None
    district_name: str | None = None
    tehsil_name: str | None = None
    gp_id: str | None = None
    gp_name: str | None = None
    mws_id: str | None = None
    mws_path: str | None = None
    geometry: dict[str, Any] | None = None
    village_ids: tuple[Any, ...] = field(default_factory=tuple)
    shrid2s: tuple[str, ...] = field(default_factory=tuple)
    lat: float | None = None
    lon: float | None = None
    location_code: str | None = None
    bbox: tuple[float, float, float, float] | None = None
    zoom: float | None = None
    granularity: str = "auto"
    prefer_unit: str = "admin"
    simplify_tolerance: float | str | None = None
    query: str | None = None
    village_names: tuple[str, ...] = field(default_factory=tuple)
    pincode: str | None = None
    near: str | None = None
    radius_km: float | None = None

    @classmethod
    def from_mapping(cls, data: Mapping[str, Any]) -> "MultilevelScope":
        raw = dict(data or {})
        scope_map = dict(raw["scope"]) if isinstance(raw.get("scope"), Mapping) else raw

        def _pick(*keys: str) -> Any:
            for key in keys:
                if key in scope_map and scope_map[key] is not None:
                    return scope_map[key]
                if key in raw and raw[key] is not None:
                    return raw[key]
            return None

        bbox_val = _pick("bbox")
        parsed_bbox = None
        if bbox_val is not None:
            if isinstance(bbox_val, str):
                parts = [float(p.strip()) for p in bbox_val.split(",")]
            else:
                parts = [float(p) for p in bbox_val]
            if len(parts) != 4:
                raise ValueError("bbox must contain four numbers: [minx, miny, maxx, maxy].")
            parsed_bbox = (parts[0], parts[1], parts[2], parts[3])

        lat_v = _pick("lat", "latitude")
        lon_v = _pick("lon", "lng", "longitude")
        loc_code_val = _pick("location_code", "code", "olc", "plus_code", "digipin")
        zoom_v = _pick("zoom", "zoom_level")

        if loc_code_val is not None and lat_v is None and lon_v is None and parsed_bbox is None:
            from utilities.location_codes import parse_location_code_input

            locality_resolver = None
            try:
                from public_api.location_code_service import resolve_locality_reference

                locality_resolver = resolve_locality_reference
            except Exception:
                locality_resolver = None
            parsed_code = parse_location_code_input(
                str(loc_code_val).strip(),
                locality_resolver=locality_resolver,
            )
            if parsed_code.is_coarse:
                parsed_bbox = parsed_code.bbox
            else:
                lat_v = parsed_code.latitude
                lon_v = parsed_code.longitude

        vids = _pick("village_ids", "village_id")
        if vids is None:
            vid_tuple: tuple[Any, ...] = ()
        elif isinstance(vids, (list, tuple, set)):
            vid_tuple = tuple(vids)
        else:
            vid_tuple = (vids,)

        shrids = _pick("shrid2s", "shrid2")
        if shrids is None:
            shrid_tuple: tuple[str, ...] = ()
        elif isinstance(shrids, (list, tuple, set)):
            shrid_tuple = tuple(str(s) for s in shrids)
        else:
            shrid_tuple = (str(shrids),)

        state = normalize_scope_name(_pick("state_name", "state"))
        district = normalize_scope_name(_pick("district_name", "district"))
        tehsil = normalize_scope_name(_pick("tehsil_name", "block_name", "block"))
        gp_id_val = _pick("gp_id", "lgd_gp_code")
        gp_name = normalize_scope_name(_pick("gp_name", "panchayat_name"))
        mws_id_val = _pick("mws_id", "mws_uid", "uid")
        mws_path_val = _pick("mws_path", "roi_path")
        geom_val = _pick("geometry", "geojson")
        query_val = _pick("q", "query")
        pin_val = _pick("pincode", "pin")
        near_val = _pick("near")
        radius_val = _pick("radius_km", "radius")

        vnames = _pick("village_names", "village_name", "village")
        if vnames is None:
            vname_tuple: tuple[str, ...] = ()
        elif isinstance(vnames, (list, tuple, set)):
            vname_tuple = tuple(str(v).strip() for v in vnames if v is not None and str(v).strip())
        else:
            s_v = str(vnames).strip()
            vname_tuple = (s_v,) if s_v else ()

        explicit_level = _pick("level", "scope_level")
        if explicit_level:
            level = str(explicit_level).strip().lower()
        elif mws_id_val or mws_path_val or geom_val:
            level = "mws"
        elif gp_id_val or gp_name:
            level = "gp"
        elif vid_tuple or vname_tuple or shrid_tuple or (lat_v is not None and lon_v is not None):
            level = "village"
        elif near_val is not None or pin_val is not None or (parsed_bbox is not None and not state):
            level = "bbox"
        elif tehsil:
            level = "tehsil"
        elif district:
            level = "district"
        elif state:
            level = "state"
        elif query_val:
            level = "tehsil"
        else:
            level = "country"

        if level == "block":
            level = "tehsil"

        return cls(
            level=level,
            state_name=state,
            district_name=district,
            tehsil_name=tehsil,
            gp_id=str(gp_id_val) if gp_id_val is not None else None,
            gp_name=gp_name,
            mws_id=str(mws_id_val) if mws_id_val is not None else None,
            mws_path=str(mws_path_val) if mws_path_val is not None else None,
            geometry=geom_val if isinstance(geom_val, dict) else None,
            village_ids=vid_tuple,
            shrid2s=shrid_tuple,
            lat=float(lat_v) if lat_v is not None else None,
            lon=float(lon_v) if lon_v is not None else None,
            location_code=str(loc_code_val).strip() if loc_code_val is not None else None,
            bbox=parsed_bbox,
            zoom=float(zoom_v) if zoom_v is not None else None,
            granularity=str(_pick("granularity", "output_granularity") or "auto").strip().lower(),
            prefer_unit=str(_pick("prefer_unit", "domain_unit") or "admin").strip().lower(),
            simplify_tolerance=_pick("simplify_tolerance"),
            query=str(query_val).strip() if query_val is not None and str(query_val).strip() else None,
            village_names=vname_tuple,
            pincode=str(pin_val).strip() if pin_val is not None and str(pin_val).strip() else None,
            near=str(near_val).strip() if near_val is not None and str(near_val).strip() else None,
            radius_km=float(radius_val) if radius_val is not None else None,
        )


def resolve_contextual_granularity(scope: MultilevelScope) -> tuple[str, float | None]:
    """Choose the contextual output unit level and optional simplification tolerance."""

    gran = scope.granularity
    if gran == "block":
        gran = "tehsil"
    level = "tehsil" if scope.level == "block" else scope.level

    if gran in {"state", "district", "tehsil", "gp", "mws", "village"}:
        target = gran
    elif gran == "unit":
        target = "state" if level in {"country", "bbox"} else level
    elif gran == "children":
        child_map = {
            "country": "state",
            "bbox": "district",
            "state": "district",
            "district": "tehsil",
            "tehsil": "gp" if scope.prefer_unit == "gp" else "village",
            "gp": "village",
            "mws": "village",
            "village": "village",
        }
        target = child_map.get(level, "village")
    else:
        # gran == "auto": smart contextual selection using zoom, bbox span, or scope level
        if scope.zoom is not None:
            if scope.zoom <= 6:
                target = "state"
            elif scope.zoom <= 8:
                target = "district"
            elif scope.zoom <= 10:
                target = "tehsil"
            elif scope.zoom <= 12:
                target = "mws" if scope.prefer_unit == "mws" else "gp"
            else:
                target = "village"
        elif scope.bbox is not None and level == "bbox":
            span = max(abs(scope.bbox[2] - scope.bbox[0]), abs(scope.bbox[3] - scope.bbox[1]))
            if span > 8.0:
                target = "state"
            elif span > 2.5:
                target = "district"
            elif span > 0.7:
                target = "tehsil"
            elif span > 0.25:
                target = "mws" if scope.prefer_unit == "mws" else "gp"
            else:
                target = "village"
        else:
            # Backward-compatible default: tehsil scope emits village polygons;
            # higher or watershed/GP scopes emit aggregated polygons of that unit.
            default_map = {
                "country": "state",
                "state": "state",
                "district": "district",
                "tehsil": "village",
                "gp": "gp",
                "mws": "mws",
                "village": "village",
            }
            target = default_map.get(level, "village")

    tol: float | None = None
    if isinstance(scope.simplify_tolerance, (int, float)):
        tol = float(scope.simplify_tolerance)
    elif str(scope.simplify_tolerance or "").lower() == "auto" or (
        scope.simplify_tolerance is None and scope.zoom is not None
    ):
        z = scope.zoom if scope.zoom is not None else 14.0
        for max_z, deg in ZOOM_SIMPLIFY_DEGREES:
            if z <= max_z:
                tol = deg
                break
    return target, tol


def _boundary_cache_path() -> Path:
    return resolve_shrug_resource("cs_admin_multilevel_boundaries.gpkg")


def _boundary_cache_is_fresh(cache_path: Path, admin_path: Path) -> bool:
    if not cache_path.is_file():
        return False
    st = admin_path.stat()
    try:
        with sqlite3.connect(f"file:{cache_path.as_posix()}?mode=ro", uri=True) as conn:
            row = conn.execute(
                "SELECT admin_size, admin_mtime_ns FROM multilevel_cache_meta WHERE id = 1"
            ).fetchone()
        return bool(row and int(row[0]) == int(st.st_size) and int(row[1]) == int(st.st_mtime_ns))
    except Exception:
        return False


def build_multilevel_boundary_cache(
    *,
    admin_gpkg: str | Path = "data/base_resources/cs_admin_standard.gpkg",
    force: bool = False,
) -> Path:
    """Build fast pre-dissolved state, district, and tehsil boundaries from admin GPKG."""

    admin_path = resolve_data_path(admin_gpkg)
    cache_path = _boundary_cache_path()
    if not force and _boundary_cache_is_fresh(cache_path, admin_path):
        return cache_path

    t0 = time.perf_counter()
    print(f"[multilevel] Building dissolved state/district/tehsil boundaries from {admin_path.name}...")
    with sqlite3.connect(f"file:{admin_path.as_posix()}?mode=ro", uri=True) as conn:
        df = pd.read_sql_query(
            """
            SELECT fid, state_name, district_name, TEHSIL,
                   pc11_state_id, pc11_district_id, pc11_subdistrict_id, geom
            FROM cs_admin_standard
            """,
            conn,
        )

    geoms = [gpkg_geometry_to_shape(b) for b in df.pop("geom")]
    gdf = gpd.GeoDataFrame(df, geometry=geoms, crs="EPSG:4326")
    gdf = gdf[gdf.geometry.notna() & ~gdf.geometry.is_empty].copy()
    gdf["state_key"] = gdf["state_name"].fillna("").map(normalize_key)
    gdf["district_key"] = gdf["district_name"].fillna("").map(normalize_key)
    gdf["tehsil_key"] = gdf["TEHSIL"].fillna("").map(normalize_key)

    def _dissolve_level(group_keys: list[str], extra_cols: dict[str, str]) -> gpd.GeoDataFrame:
        rows_out = []
        for keys, grp in gdf.groupby(group_keys, dropna=False):
            if not isinstance(keys, tuple):
                keys = (keys,)
            geom_union = unary_union(grp.geometry.tolist())
            rec = dict(zip(group_keys, keys))
            for dst, src in extra_cols.items():
                series = grp[src].dropna()
                rec[dst] = series.mode().iloc[0] if not series.empty else None
            rec["village_row_count"] = int(len(grp))
            rec["geometry"] = geom_union
            rows_out.append(rec)
        return gpd.GeoDataFrame(rows_out, geometry="geometry", crs="EPSG:4326")

    tehsils_gdf = _dissolve_level(
        ["state_key", "district_key", "tehsil_key"],
        {
            "state_name": "state_name",
            "district_name": "district_name",
            "tehsil_name": "TEHSIL",
            "pc11_state_id": "pc11_state_id",
            "pc11_district_id": "pc11_district_id",
            "pc11_subdistrict_id": "pc11_subdistrict_id",
        },
    )
    tehsils_gdf["unit_id"] = (
        tehsils_gdf["state_key"] + "|" + tehsils_gdf["district_key"] + "|" + tehsils_gdf["tehsil_key"]
    )

    districts_gdf = (
        tehsils_gdf.groupby(["state_key", "district_key"], as_index=False)
        .agg(
            state_name=("state_name", "first"),
            district_name=("district_name", "first"),
            pc11_state_id=("pc11_state_id", "first"),
            pc11_district_id=("pc11_district_id", "first"),
            village_row_count=("village_row_count", "sum"),
            geometry=("geometry", lambda s: unary_union(list(s))),
        )
    )
    districts_gdf = gpd.GeoDataFrame(districts_gdf, geometry="geometry", crs="EPSG:4326")
    districts_gdf["unit_id"] = districts_gdf["state_key"] + "|" + districts_gdf["district_key"]

    states_gdf = (
        districts_gdf.groupby(["state_key"], as_index=False)
        .agg(
            state_name=("state_name", "first"),
            pc11_state_id=("pc11_state_id", "first"),
            village_row_count=("village_row_count", "sum"),
            geometry=("geometry", lambda s: unary_union(list(s))),
        )
    )
    states_gdf = gpd.GeoDataFrame(states_gdf, geometry="geometry", crs="EPSG:4326")
    states_gdf["unit_id"] = states_gdf["state_key"]

    with tempfile.TemporaryDirectory(prefix="ml_bounds_") as tmpdir:
        tmp_gpkg = Path(tmpdir) / "cs_admin_multilevel_boundaries.gpkg"
        states_gdf.to_file(tmp_gpkg, layer="states", driver="GPKG", engine="pyogrio")
        districts_gdf.to_file(tmp_gpkg, layer="districts", driver="GPKG", engine="pyogrio")
        tehsils_gdf.to_file(tmp_gpkg, layer="tehsils", driver="GPKG", engine="pyogrio")

        st = admin_path.stat()
        with sqlite3.connect(tmp_gpkg) as conn:
            conn.execute("PRAGMA journal_mode = DELETE")
            conn.execute(
                """
                CREATE TABLE multilevel_cache_meta (
                    id INTEGER PRIMARY KEY,
                    admin_size INTEGER NOT NULL,
                    admin_mtime_ns INTEGER NOT NULL
                )
                """
            )
            conn.execute(
                "INSERT INTO multilevel_cache_meta (id, admin_size, admin_mtime_ns) VALUES (1, ?, ?)",
                (int(st.st_size), int(st.st_mtime_ns)),
            )
            conn.execute("CREATE INDEX IF NOT EXISTS idx_states_key ON states (state_key)")
            conn.execute("CREATE INDEX IF NOT EXISTS idx_districts_keys ON districts (state_key, district_key)")
            conn.execute("CREATE INDEX IF NOT EXISTS idx_tehsils_keys ON tehsils (state_key, district_key, tehsil_key)")
            conn.execute("PRAGMA optimize")
            conn.commit()

        cache_path.parent.mkdir(parents=True, exist_ok=True)
        if cache_path.exists():
            cache_path.unlink()
        shutil.move(str(tmp_gpkg), str(cache_path))

    print(
        f"[multilevel] Built {cache_path} ({cache_path.stat().st_size / 1e6:.1f} MB) "
        f"in {time.perf_counter() - t0:.1f}s "
        f"(states={len(states_gdf)}, districts={len(districts_gdf)}, tehsils={len(tehsils_gdf)})"
    )
    return cache_path


def _read_admin_by_bbox(
    admin_path: Path,
    bbox: tuple[float, float, float, float],
    *,
    columns: Sequence[str],
    include_geometry: bool = True,
) -> gpd.GeoDataFrame | pd.DataFrame:
    """Fast SQLite R-tree read of admin polygons intersecting a bounding box."""

    minx, miny, maxx, maxy = bbox
    where = (
        "fid IN (SELECT id FROM rtree_cs_admin_standard_geom "
        "WHERE maxx >= ? AND minx <= ? AND maxy >= ? AND miny <= ?)"
    )
    params = (minx, maxx, miny, maxy)
    if include_geometry:
        return read_features(
            admin_path,
            ADMIN_TABLE,
            columns=list(columns),
            where=where,
            params=params,
            geometry_column_name=ADMIN_GEOMETRY_COLUMN,
        )
    return read_table(admin_path, ADMIN_TABLE, columns=list(columns), where=where, params=params)


def _attach_gp_ids(admin_df: pd.DataFrame, keys_db: Path) -> pd.DataFrame:
    """Join LGD gp_id and gp_name onto admin rows using ``shrug_keys.sqlite``."""

    vids = sorted({int(v) for v in admin_df["village_id"].dropna().tolist()})
    out = admin_df.copy()
    if not vids or not keys_db.is_file():
        out["gp_id"] = None
        out["gp_name"] = None
        return out
    with sqlite3.connect(f"file:{keys_db.as_posix()}?mode=ro", uri=True) as conn:
        conn.execute("CREATE TEMP TABLE req_vids (village_id INTEGER PRIMARY KEY)")
        conn.executemany("INSERT OR IGNORE INTO req_vids VALUES (?)", [(v,) for v in vids])
        gp_map = pd.read_sql_query(
            """
            SELECT g.village_id, g.gp_id, g.gp_name
            FROM req_vids r
            CROSS JOIN gp_village_crosswalk g ON g.village_id = r.village_id
            """,
            conn,
        )
    return out.merge(gp_map, on="village_id", how="left")


def _load_mws_polygons(scope: MultilevelScope) -> gpd.GeoDataFrame:
    """Load target Microwatershed polygon(s) from request geometry, file, or local MWS store."""

    if scope.geometry:
        geom = shape(scope.geometry)
        mws_uid = scope.mws_id or "custom_mws"
        return gpd.GeoDataFrame([{"mws_id": mws_uid, "geometry": geom}], crs="EPSG:4326")

    candidate_paths: list[Path] = []
    if scope.mws_path:
        candidate_paths.append(resolve_data_path(scope.mws_path))
    candidate_paths.extend(
        [
            resolve_data_path("data/mws/Microwatershed_v2_with_details.fgb"),
            resolve_data_path("data/base_layers/static_layers/mws/Microwatershed_v2_with_details.geojson"),
            resolve_data_path("data/forge3d/masalia_demo_v1/watersheds.geojson"),
            resolve_data_path("data/forge3d/reference/mws_layers_sample.geojson"),
        ]
    )
    source_path = next((p for p in candidate_paths if p.is_file()), None)
    if source_path is None:
        raise FileNotFoundError(
            "No Microwatershed geometry file found. Provide mws_path, geometry, or install Microwatershed_v2_with_details.fgb."
        )

    read_kwargs: dict[str, Any] = {}
    if scope.bbox is not None:
        read_kwargs["bbox"] = scope.bbox
    gdf = gpd.read_file(source_path, **read_kwargs)
    if gdf.crs is None:
        gdf = gdf.set_crs("EPSG:4326")
    elif str(gdf.crs) != "EPSG:4326":
        gdf = gdf.to_crs("EPSG:4326")

    uid_col = next((c for c in ("uid", "UID", "mws_id", "MWS_ID", "id") if c in gdf.columns), None)
    if uid_col is None:
        gdf["mws_id"] = [f"mws_{i + 1}" for i in range(len(gdf))]
    elif uid_col != "mws_id":
        gdf["mws_id"] = gdf[uid_col].astype(str)
    else:
        gdf["mws_id"] = gdf["mws_id"].astype(str)

    if scope.mws_id:
        filtered = gdf[gdf["mws_id"].str.lower() == scope.mws_id.lower()]
        if filtered.empty:
            raise ValueError(f"Microwatershed ID {scope.mws_id!r} not found in {source_path.name}.")
        gdf = filtered.copy()

    return gdf[["mws_id", "geometry"]].copy()


@dataclass
class MultilevelSelection:
    """Resolved output units and their contributing admin fids and weights."""

    scope: MultilevelScope
    target_granularity: str
    units_gdf: gpd.GeoDataFrame
    unit_fid_weights: pd.DataFrame  # columns: unit_id, fid, unit_area_weight
    admin_rows_count: int
    simplify_tolerance: float | None = None
    resolved_scope_info: dict[str, Any] = field(default_factory=dict)
    pc11_district_links: pd.DataFrame = field(default_factory=pd.DataFrame)


def _read_cached_level_geometries(
    cache_path: Path,
    layer: str,
    *,
    state_key: str | None = None,
    district_key: str | None = None,
    tehsil_key: str | None = None,
    bbox: tuple[float, float, float, float] | None = None,
) -> gpd.GeoDataFrame:
    clauses = []
    params: list[Any] = []
    if state_key:
        clauses.append("state_key = ?")
        params.append(state_key)
    if district_key:
        clauses.append("district_key = ?")
        params.append(district_key)
    if tehsil_key:
        clauses.append("tehsil_key = ?")
        params.append(tehsil_key)
    where = " AND ".join(clauses) if clauses else None
    gdf = read_features(cache_path, layer, where=where, params=tuple(params))
    if bbox is not None and not gdf.empty:
        bbox_geom = box(*bbox)
        gdf = gdf[gdf.geometry.intersects(bbox_geom)].copy()
    return gdf


def select_multilevel_scope(
    scope: MultilevelScope,
    *,
    admin_gpkg: str | Path = "data/base_resources/cs_admin_standard.gpkg",
    include_geometry: bool = True,
) -> MultilevelSelection:
    """Select target geographic units and link each unit to contributing admin fids."""

    admin_path = resolve_data_path(admin_gpkg)
    keys_db = resolve_shrug_resource("shrug_keys.sqlite")
    crosswalk_db = resolve_shrug_resource("cs_admin_shrid_crosswalk.sqlite")
    admin_source = CSAdminSource(admin_path)
    target, simplify_tol = resolve_contextual_granularity(scope)
    base_cols = [
        "fid",
        "state_name",
        "district_name",
        "TEHSIL",
        "pc11_state_id",
        "pc11_district_id",
        "pc11_subdistrict_id",
        "pc11_village_id",
        "village_id",
        "NAME",
    ]

    # --- Pre-resolution for q / near / pincode / village_names / missing parents ---
    provenance_notes: dict[str, Any] = {
        "requested": {
            "level": scope.level,
            "state": scope.state_name,
            "district": scope.district_name,
            "tehsil": scope.tehsil_name,
            "gp_id": scope.gp_id,
            "gp_name": scope.gp_name,
            "village_names": list(scope.village_names),
            "pincode": scope.pincode,
            "near": scope.near,
            "radius_km": scope.radius_km,
            "query": scope.query,
        },
        "method": "direct",
    }
    near_anchor: tuple[float, float, float] | None = None  # (lat, lon, radius_km)
    if scope.query and not (
        scope.state_name
        or scope.district_name
        or scope.tehsil_name
        or scope.gp_id
        or scope.gp_name
        or scope.village_ids
        or scope.shrid2s
        or (scope.lat is not None and scope.lon is not None)
        or scope.bbox is not None
    ):
        from utilities.fuzzy_search import search_anything

        q_res = search_anything(
            scope.query,
            types=("state", "district", "tehsil", "gram_panchayat", "village", "pincode", "mws"),
            limit=5,
            include_codes=False,
            include_nearby=False,
        )
        cands = q_res.get("results") or []
        if not cands:
            raise ValueError(f"Could not resolve query {scope.query!r} to a geographic scope.")
        top = cands[0]
        mm = top.get("match_meta") or {}
        if mm.get("confidence") not in {"exact", "high"} and mm.get("tier") != "id_exact":
            hints = ", ".join(str(c.get("display_title") or c.get("name")) for c in cands[:4])
            raise ValueError(f"Ambiguous or low-confidence query {scope.query!r}. Closest matches: {hints}.")
        h = top.get("hierarchy") or {}
        t_meta = top.get("metadata") or {}
        et = top.get("entity_type")
        pq_meta = q_res.get("parsed_query") or {}
        if pq_meta.get("query_kind") in {"coordinates", "location_code"} and pq_meta.get("lat") is not None:
            q_lat = float(pq_meta["lat"])
            q_lon = float(pq_meta["lon"])
        elif et == "village" and t_meta.get("village_id") is None and not t_meta.get("primary_shrid2") and top.get("centroid"):
            q_lat = float(top["centroid"]["lat"])
            q_lon = float(top["centroid"]["lon"])
        else:
            q_lat = scope.lat
            q_lon = scope.lon
        provenance_notes["method"] = str(mm.get("method") or "fuzzy_search")
        provenance_notes["resolved"] = {
            "entity_type": et,
            "entity_id": top.get("entity_id"),
            "name": top.get("name"),
            "state_name": h.get("state"),
            "district_name": h.get("district"),
            "tehsil_name": h.get("tehsil"),
            "confidence": mm.get("confidence"),
            "score": mm.get("score"),
        }
        scope = MultilevelScope(
            level="gp" if et == "gram_panchayat" else ("mws" if et == "mws" else ("bbox" if et == "pincode" else (et or scope.level))),
            state_name=h.get("state") or scope.state_name,
            district_name=h.get("district") or scope.district_name,
            tehsil_name=h.get("tehsil") or scope.tehsil_name,
            gp_id=str(top["entity_id"]) if et == "gram_panchayat" else scope.gp_id,
            gp_name=h.get("gp") or scope.gp_name,
            mws_id=str(top["entity_id"]) if et == "mws" else scope.mws_id,
            mws_path=scope.mws_path,
            geometry=scope.geometry,
            village_ids=(t_meta.get("village_id"),) if et == "village" and t_meta.get("village_id") is not None else scope.village_ids,
            shrid2s=(t_meta["primary_shrid2"],) if t_meta.get("primary_shrid2") and not (t_meta.get("village_id")) else scope.shrid2s,
            lat=q_lat,
            lon=q_lon,
            location_code=scope.location_code,
            bbox=tuple(float(v) for v in top["bbox"]) if et == "pincode" and top.get("bbox") else scope.bbox,
            zoom=scope.zoom,
            granularity=scope.granularity,
            prefer_unit=scope.prefer_unit,
            simplify_tolerance=scope.simplify_tolerance,
        )
        target, simplify_tol = resolve_contextual_granularity(scope)

    if scope.pincode and scope.bbox is None:
        from utilities.fuzzy_search import search_anything

        pin_res = search_anything(f"pin:{scope.pincode}", types=("pincode",), limit=3, include_codes=False, include_nearby=False)
        hits = pin_res.get("results") or []
        if not hits:
            raise ValueError(f"Postal PIN code {scope.pincode!r} not found.")
        top_pin = hits[0]
        p_bbox = top_pin.get("bbox")
        if not p_bbox and top_pin.get("centroid"):
            c = top_pin["centroid"]
            p_bbox = [c["lon"] - 0.03, c["lat"] - 0.03, c["lon"] + 0.03, c["lat"] + 0.03]
        provenance_notes["method"] = "pincode_lookup"
        scope = MultilevelScope(
            level=scope.level,
            state_name=scope.state_name,
            district_name=scope.district_name,
            tehsil_name=scope.tehsil_name,
            gp_id=scope.gp_id,
            gp_name=scope.gp_name,
            mws_id=scope.mws_id,
            mws_path=scope.mws_path,
            geometry=scope.geometry,
            village_ids=scope.village_ids,
            shrid2s=scope.shrid2s,
            lat=scope.lat,
            lon=scope.lon,
            location_code=scope.location_code,
            bbox=tuple(float(v) for v in p_bbox) if p_bbox else scope.bbox,
            zoom=scope.zoom,
            granularity=scope.granularity,
            prefer_unit=scope.prefer_unit,
            simplify_tolerance=scope.simplify_tolerance,
            pincode=scope.pincode,
        )

    if scope.near:
        from utilities.fuzzy_search import search_anything

        anc_res = search_anything(
            scope.near,
            state=scope.state_name,
            district=scope.district_name,
            tehsil=scope.tehsil_name,
            limit=3,
            include_codes=False,
            include_nearby=False,
        )
        anc_cands = [r for r in (anc_res.get("results") or []) if r.get("centroid")]
        if not anc_cands:
            raise ValueError(f"Could not resolve spatial anchor near={scope.near!r}.")
        c0 = anc_cands[0]["centroid"]
        a_lat, a_lon = float(c0["lat"]), float(c0["lon"])
        r_km = max(float(scope.radius_km or 10.0), 0.1)
        near_anchor = (a_lat, a_lon, r_km)
        dlat = r_km / 111.32
        dlon = r_km / (111.32 * max(math.cos(math.radians(a_lat)), 0.15))
        r_bbox = (a_lon - dlon, a_lat - dlat, a_lon + dlon, a_lat + dlat)
        provenance_notes["method"] = "radial_near"
        provenance_notes["anchor"] = anc_cands[0].get("display_title")
        provenance_notes["radius_km"] = r_km
        scope = MultilevelScope(
            level=scope.level,
            state_name=scope.state_name,
            district_name=scope.district_name,
            tehsil_name=scope.tehsil_name,
            gp_id=scope.gp_id,
            gp_name=scope.gp_name,
            mws_id=scope.mws_id,
            mws_path=scope.mws_path,
            geometry=scope.geometry,
            village_ids=scope.village_ids,
            shrid2s=scope.shrid2s,
            lat=scope.lat,
            lon=scope.lon,
            location_code=scope.location_code,
            bbox=r_bbox,
            zoom=scope.zoom,
            granularity=scope.granularity,
            prefer_unit=scope.prefer_unit,
            simplify_tolerance=scope.simplify_tolerance,
            near=scope.near,
            radius_km=r_km,
        )

    if scope.village_names and not scope.village_ids:
        from utilities.fuzzy_search import resolve_admin_hierarchy_fuzzy

        resolved_vids = []
        for vn in scope.village_names:
            vres = resolve_admin_hierarchy_fuzzy(
                village=vn,
                state=scope.state_name,
                district=scope.district_name,
                tehsil=scope.tehsil_name,
                near=scope.near,
                source="cs_admin",
            )
            if not vres["resolved"] or not vres.get("village_id"):
                sugg = ", ".join(s.get("display_title") or "" for s in (vres.get("suggestions") or [])[:4])
                msg = f"Could not uniquely resolve village {vn!r}."
                if sugg:
                    msg += f" Closest matches: {sugg}."
                raise ValueError(msg)
            resolved_vids.append(vres["village_id"])
            provenance_notes["method"] = str(vres.get("method") or "fuzzy_village")
        scope = MultilevelScope(
            level="village",
            state_name=scope.state_name,
            district_name=scope.district_name,
            tehsil_name=scope.tehsil_name,
            village_ids=tuple(resolved_vids),
            zoom=scope.zoom,
            granularity=scope.granularity,
            prefer_unit=scope.prefer_unit,
            simplify_tolerance=scope.simplify_tolerance,
        )

    # --- Case A: MWS target granularity or MWS scope ---
    if scope.level == "mws" or target == "mws":
        mws_gdf = _load_mws_polygons(scope)
        if (scope.state_name or scope.district_name or scope.tehsil_name) and not scope.mws_id and not scope.geometry and scope.bbox is None:
            admin_sel = admin_source.read_scope(
                AdminScope(
                    level="tehsil" if scope.tehsil_name else ("district" if scope.district_name else "state"),
                    state_name=scope.state_name,
                    district_name=scope.district_name,
                    tehsil_name=scope.tehsil_name,
                ),
                include_geometry=True,
            )
            scope_union = unary_union(admin_sel.rows.geometry.tolist())
            mws_gdf = mws_gdf[mws_gdf.geometry.intersects(scope_union)].copy()
        if mws_gdf.empty:
            raise ValueError("No Microwatershed polygons matched the requested scope.")

        total_bounds = tuple(float(v) for v in mws_gdf.total_bounds)
        admin_cand = _read_admin_by_bbox(admin_path, total_bounds, columns=base_cols, include_geometry=True)
        if admin_cand.empty:
            raise ValueError("No admin village polygons intersect the requested Microwatershed.")

        mws_metric = mws_gdf.to_crs(METRIC_CRS)
        adm_metric = admin_cand.to_crs(METRIC_CRS)
        if target == "village":
            mws_union_m = unary_union(mws_metric.geometry.tolist())
            mask = adm_metric.geometry.intersects(mws_union_m)
            vill = admin_cand.loc[mask].copy()
            vill["unit_id"] = vill["fid"].astype(str)
            weights = pd.DataFrame({"unit_id": vill["unit_id"], "fid": vill["fid"].astype(int), "unit_area_weight": 1.0})
            return MultilevelSelection(scope, "village", vill, weights, len(vill), simplify_tol, provenance_notes)

        # Compute exact area-weighted intersections between each MWS polygon and admin villages
        link_rows = []
        mws_rows = []
        for idx, m_row in mws_metric.iterrows():
            m_geom = m_row.geometry
            m_uid = str(m_row["mws_id"])
            m_area = float(m_geom.area) if m_geom is not None else 0.0
            hits = adm_metric[adm_metric.geometry.intersects(m_geom)]
            pieces = []
            for _, a_row in hits.iterrows():
                inter_a = float(a_row.geometry.intersection(m_geom).area)
                if inter_a > 0:
                    pieces.append((int(a_row["fid"]), inter_a, a_row["state_name"], a_row["district_name"], a_row["TEHSIL"]))
            tot_inter = sum(p[1] for p in pieces)
            for fid_i, inter_a, _, _, _ in pieces:
                link_rows.append(
                    {"unit_id": m_uid, "fid": fid_i, "unit_area_weight": inter_a / tot_inter if tot_inter > 0 else 1.0}
                )
            st_lbl = format_admin_name(pieces[0][2]) if pieces else format_admin_name(scope.state_name)
            dt_lbl = format_admin_name(pieces[0][3]) if pieces else format_admin_name(scope.district_name)
            th_lbl = format_admin_name(pieces[0][4]) if pieces else format_admin_name(scope.tehsil_name)
            mws_rows.append(
                {
                    "unit_id": m_uid,
                    "mws_id": m_uid,
                    "state_name": st_lbl,
                    "district_name": dt_lbl,
                    "tehsil_name": th_lbl,
                    "area_km2": round(m_area / 1e6, 4),
                    "geometry": mws_gdf.loc[idx, "geometry"],
                }
            )
        units_gdf = gpd.GeoDataFrame(mws_rows, geometry="geometry", crs="EPSG:4326")
        if simplify_tol:
            units_gdf["geometry"] = _fast_simplify(units_gdf.geometry, simplify_tol)
        return MultilevelSelection(scope, "mws", units_gdf, pd.DataFrame(link_rows), len(admin_cand), simplify_tol, provenance_notes)

    # --- Case B: Fast pre-dissolved state / district / tehsil boundaries ---
    cache_path = _boundary_cache_path()
    if (
        target in {"state", "district", "tehsil"}
        and not near_anchor
        and not scope.pincode
        and not scope.gp_name
        and not scope.gp_id
        and _boundary_cache_is_fresh(cache_path, admin_path)
    ):
        resolved_scope = scope
        if scope.state_name or scope.district_name or scope.tehsil_name:
            # Resolve conservative aliases, Indic fuzzy spellings, or omitted parent levels
            alias_level = "tehsil" if scope.tehsil_name else ("district" if scope.district_name else "state")
            resolved_admin = admin_source.resolve_scope(
                AdminScope(
                    level=alias_level,
                    state_name=scope.state_name,
                    district_name=scope.district_name,
                    tehsil_name=scope.tehsil_name,
                )
            )
            st_key = normalize_key(resolved_admin.state_name)
            dt_key = normalize_key(resolved_admin.district_name) if resolved_admin.district_name else None
            th_key = normalize_key(resolved_admin.tehsil_name) if resolved_admin.tehsil_name else None
            if (
                normalize_key(scope.state_name) != st_key
                or (scope.district_name and normalize_key(scope.district_name) != dt_key)
                or (scope.tehsil_name and normalize_key(scope.tehsil_name) != th_key)
                or not scope.state_name
            ):
                provenance_notes["method"] = "fuzzy_admin"
        else:
            st_key = dt_key = th_key = None

        layer_map = {"state": "states", "district": "districts", "tehsil": "tehsils"}
        units_gdf = _read_cached_level_geometries(
            cache_path,
            layer_map[target],
            state_key=st_key,
            district_key=dt_key if target in {"district", "tehsil"} else None,
            tehsil_key=th_key if target == "tehsil" else None,
            bbox=scope.bbox,
        )
        if units_gdf.empty:
            raise ValueError(f"No {target} units found for scope: {scope}")

        valid_units = set(units_gdf["unit_id"].tolist())
        pc11_district_links = pd.DataFrame()
        if target in {"state", "district"}:
            dist_meta = read_table(
                cache_path,
                "districts",
                columns=["unit_id", "state_key", "district_key", "pc11_state_id", "pc11_district_id", "village_row_count"],
            )
            coded_all = dist_meta[dist_meta["pc11_state_id"].notna() & dist_meta["pc11_district_id"].notna()].copy()
            coded_all["pc11_state_id"] = coded_all["pc11_state_id"].astype(int)
            coded_all["pc11_district_id"] = coded_all["pc11_district_id"].astype(int)
            pair_counts = coded_all.groupby(["pc11_state_id", "pc11_district_id"]).size().to_dict()

            if target == "state":
                dist_sub = dist_meta[dist_meta["state_key"].isin(valid_units)].copy()
                dist_sub["target_unit_id"] = dist_sub["state_key"]
            else:
                dist_sub = dist_meta[dist_meta["unit_id"].isin(valid_units)].copy()
                dist_sub["target_unit_id"] = dist_sub["unit_id"]

            admin_rows_count = int(dist_sub["village_row_count"].fillna(0).sum())
            has_code = dist_sub["pc11_state_id"].notna() & dist_sub["pc11_district_id"].notna()
            if target == "district":
                # Only use native pc11dist_wide for 1-to-1 unsplit districts; split districts fall back to shrid_wide
                is_direct = has_code & dist_sub.apply(
                    lambda r: pair_counts.get((int(r["pc11_state_id"]), int(r["pc11_district_id"])), 0) == 1
                    if pd.notna(r["pc11_state_id"]) and pd.notna(r["pc11_district_id"])
                    else False,
                    axis=1,
                )
            else:
                is_direct = has_code

            direct_rows = dist_sub[is_direct].copy()
            if not direct_rows.empty:
                direct_rows["pc11_state_id"] = direct_rows["pc11_state_id"].astype(int)
                direct_rows["pc11_district_id"] = direct_rows["pc11_district_id"].astype(int)
                pc11_district_links = (
                    direct_rows.groupby(["target_unit_id", "pc11_state_id", "pc11_district_id"], as_index=False)
                    .agg(village_row_count=("village_row_count", "sum"))
                    .rename(columns={"target_unit_id": "unit_id"})
                )

            fallback_rows = dist_sub[~is_direct]
            if not fallback_rows.empty:
                fb_unit_ids = fallback_rows["unit_id"].unique().tolist()
                ph_u = ", ".join(["?"] * len(fb_unit_ids))
                fb_dist_gdf = read_features(
                    cache_path, "districts", where=f"unit_id IN ({ph_u})", params=tuple(fb_unit_ids)
                )
                fb_frames = []
                pad = 1e-4
                for _, drow in fb_dist_gdf.iterrows():
                    minx, miny, maxx, maxy = drow.geometry.bounds
                    fb_frames.append(
                        read_table(
                            admin_path,
                            ADMIN_TABLE,
                            columns=["fid", "state_name", "district_name"],
                            where=(
                                "fid IN (SELECT id FROM rtree_cs_admin_standard_geom "
                                "WHERE maxx >= ? AND minx <= ? AND maxy >= ? AND miny <= ?) "
                                "AND lower(trim(state_name)) = ? AND lower(trim(district_name)) = ?"
                            ),
                            params=(
                                minx - pad,
                                maxx + pad,
                                miny - pad,
                                maxy + pad,
                                str(drow["state_key"]),
                                str(drow["district_key"]),
                            ),
                        )
                    )
                fb_admin = (
                    pd.concat(fb_frames, ignore_index=True)
                    if fb_frames
                    else pd.DataFrame(columns=["fid", "state_name", "district_name"])
                )
                if not fb_admin.empty:
                    fb_admin = fb_admin.drop_duplicates(subset=["fid"])
                    fb_admin["state_key"] = fb_admin["state_name"].fillna("").map(normalize_key)
                    fb_admin["district_key"] = fb_admin["district_name"].fillna("").map(normalize_key)
                    fb_admin["unit_id"] = (
                        fb_admin["state_key"]
                        if target == "state"
                        else fb_admin["state_key"] + "|" + fb_admin["district_key"]
                    )
                    fb_admin = fb_admin[fb_admin["unit_id"].isin(valid_units)]
                    weights = pd.DataFrame(
                        {"unit_id": fb_admin["unit_id"], "fid": fb_admin["fid"].astype(int), "unit_area_weight": 1.0}
                    )
                else:
                    weights = pd.DataFrame(columns=["unit_id", "fid", "unit_area_weight"])
            else:
                weights = pd.DataFrame(columns=["unit_id", "fid", "unit_area_weight"])
        else:
            # target == "tehsil": fetch lightweight (fid, keys) using R-tree bounds when localized
            clauses = []
            params: list[Any] = []
            if len(units_gdf) < 500:
                minx, miny, maxx, maxy = (float(v) for v in units_gdf.total_bounds)
                if max(maxx - minx, maxy - miny) < 15.0:
                    pad = 1e-4
                    clauses.append(
                        "fid IN (SELECT id FROM rtree_cs_admin_standard_geom "
                        "WHERE maxx >= ? AND minx <= ? AND maxy >= ? AND miny <= ?)"
                    )
                    params.extend([minx - pad, maxx + pad, miny - pad, maxy + pad])
            if st_key:
                clauses.append("lower(trim(state_name)) = ?")
                params.append(st_key)
            if dt_key:
                clauses.append("lower(trim(district_name)) = ?")
                params.append(dt_key)
            if th_key:
                clauses.append("lower(trim(TEHSIL)) = ?")
                params.append(th_key)
            where_sql = " AND ".join(clauses) if clauses else None
            admin_attrs = read_table(
                admin_path,
                ADMIN_TABLE,
                columns=["fid", "state_name", "district_name", "TEHSIL"],
                where=where_sql,
                params=tuple(params),
            )
            admin_attrs["state_key"] = admin_attrs["state_name"].fillna("").map(normalize_key)
            admin_attrs["district_key"] = admin_attrs["district_name"].fillna("").map(normalize_key)
            admin_attrs["tehsil_key"] = admin_attrs["TEHSIL"].fillna("").map(normalize_key)
            admin_attrs["unit_id"] = (
                admin_attrs["state_key"] + "|" + admin_attrs["district_key"] + "|" + admin_attrs["tehsil_key"]
            )
            admin_attrs = admin_attrs[admin_attrs["unit_id"].isin(valid_units)]
            admin_rows_count = len(admin_attrs)
            weights = pd.DataFrame(
                {"unit_id": admin_attrs["unit_id"], "fid": admin_attrs["fid"].astype(int), "unit_area_weight": 1.0}
            )

        # Standardize presentation columns; compute exact area BEFORE optional simplification
        for col in ("state_name", "district_name", "tehsil_name"):
            if col in units_gdf.columns:
                units_gdf[col] = units_gdf[col].map(format_admin_name)
        rename_ids = {"pc11_state_id": "state_id", "pc11_district_id": "district_id", "pc11_subdistrict_id": "tehsil_id"}
        units_gdf = units_gdf.rename(columns={k: v for k, v in rename_ids.items() if k in units_gdf.columns})
        metric_areas = units_gdf.to_crs(METRIC_CRS).geometry.area / 1e6
        units_gdf["area_km2"] = metric_areas.round(4).to_numpy()
        if simplify_tol:
            units_gdf["geometry"] = _fast_simplify(units_gdf.geometry, simplify_tol)
        return MultilevelSelection(
            resolved_scope,
            target,
            units_gdf,
            weights,
            admin_rows_count,
            simplify_tol,
            resolved_scope_info={
                **provenance_notes,
                "entity_type": target,
                "state_name": units_gdf["state_name"].iloc[0] if "state_name" in units_gdf.columns and len(units_gdf) == 1 else scope.state_name,
                "district_name": units_gdf["district_name"].iloc[0] if "district_name" in units_gdf.columns and len(units_gdf) == 1 else scope.district_name,
                "tehsil_name": units_gdf["tehsil_name"].iloc[0] if "tehsil_name" in units_gdf.columns and len(units_gdf) == 1 else scope.tehsil_name,
            },
            pc11_district_links=pc11_district_links,
        )

    # --- Case C: GP, Village, BBox, Lat/Lon, SHRID2, or uncached dissolve ---
    admin_gdf: gpd.GeoDataFrame
    resolved_meta: dict[str, Any] = dict(provenance_notes)
    if scope.lat is not None and scope.lon is not None:
        pt = Point(scope.lon, scope.lat)
        eps = 0.001
        cand = _read_admin_by_bbox(
            admin_path, (scope.lon - eps, scope.lat - eps, scope.lon + eps, scope.lat + eps), columns=base_cols
        )
        hits = cand[cand.geometry.covers(pt)]
        if hits.empty:
            hits = cand[cand.geometry.intersects(pt)]
        if hits.empty:
            raise ValueError(f"No admin village polygon covers coordinate ({scope.lat}, {scope.lon}).")
        admin_gdf = hits.copy()
    elif scope.shrid2s:
        with sqlite3.connect(f"file:{crosswalk_db.as_posix()}?mode=ro", uri=True) as conn:
            ph = ", ".join(["?"] * len(scope.shrid2s))
            fids = [
                r[0]
                for r in conn.execute(
                    f"SELECT DISTINCT fid FROM admin_shrid_weights WHERE shrid2 IN ({ph})",
                    tuple(scope.shrid2s),
                ).fetchall()
            ]
        if not fids:
            raise ValueError(f"No admin polygons matched shrid2 values: {scope.shrid2s}")
        ph = ", ".join(["?"] * len(fids))
        admin_gdf = read_features(
            admin_path, ADMIN_TABLE, columns=base_cols, where=f"fid IN ({ph})", params=tuple(fids)
        )
    elif scope.level == "gp" and scope.gp_id and not scope.state_name:
        with sqlite3.connect(f"file:{keys_db.as_posix()}?mode=ro", uri=True) as conn:
            vids = [
                r[0]
                for r in conn.execute(
                    "SELECT village_id FROM gp_village_crosswalk WHERE gp_id = ?",
                    (str(scope.gp_id),),
                ).fetchall()
            ]
        if not vids:
            raise ValueError(f"Gram Panchayat ID {scope.gp_id!r} not found in gp_village_crosswalk.")
        sel = admin_source.read_scope(AdminScope(level="village", village_ids=tuple(vids)), include_geometry=include_geometry)
        admin_gdf = sel.rows.copy()
    elif scope.level == "gp" and scope.gp_name and not scope.gp_id and not scope.state_name and not scope.district_name and not scope.tehsil_name:
        from utilities.fuzzy_search import resolve_admin_hierarchy_fuzzy

        gp_res = resolve_admin_hierarchy_fuzzy(gp=scope.gp_name, near=scope.near, source="cs_admin")
        if not gp_res["resolved"] or not gp_res.get("gp_id"):
            sugg = ", ".join(s.get("display_title") or "" for s in (gp_res.get("suggestions") or [])[:4])
            msg = f"Could not uniquely resolve Gram Panchayat {scope.gp_name!r}."
            if sugg:
                msg += f" Closest matches: {sugg}."
            raise ValueError(msg)
        resolved_gp_id = str(gp_res["gp_id"])
        provenance_notes["method"] = str(gp_res.get("method") or "fuzzy_gp")
        with sqlite3.connect(f"file:{keys_db.as_posix()}?mode=ro", uri=True) as conn:
            vids = [
                r[0]
                for r in conn.execute(
                    "SELECT village_id FROM gp_village_crosswalk WHERE gp_id = ?",
                    (resolved_gp_id,),
                ).fetchall()
            ]
        if not vids:
            raise ValueError(f"Gram Panchayat ID {resolved_gp_id!r} not found in gp_village_crosswalk.")
        sel = admin_source.read_scope(AdminScope(level="village", village_ids=tuple(vids)), include_geometry=include_geometry)
        admin_gdf = sel.rows.copy()
        resolved_meta = {
            **provenance_notes,
            "state_name": gp_res.get("state"),
            "district_name": gp_res.get("district"),
            "tehsil_name": gp_res.get("tehsil"),
            "gp_id": resolved_gp_id,
            "gp_name": gp_res.get("gp_name"),
        }
    elif scope.bbox is not None and not scope.state_name:
        admin_gdf = _read_admin_by_bbox(admin_path, scope.bbox, columns=base_cols, include_geometry=include_geometry)
        if near_anchor is not None and not admin_gdf.empty and include_geometry:
            a_lat, a_lon, r_km = near_anchor
            anchor_pt = gpd.GeoSeries([Point(a_lon, a_lat)], crs="EPSG:4326").to_crs(METRIC_CRS).iloc[0]
            dists_m = admin_gdf.to_crs(METRIC_CRS).geometry.centroid.distance(anchor_pt)
            admin_gdf = admin_gdf.loc[dists_m <= r_km * 1000.0].copy()
        if admin_gdf.empty:
            raise ValueError(f"No admin rows intersect spatial scope ({scope.near or scope.bbox}).")
        resolved_meta = dict(provenance_notes)
    else:
        if scope.level == "village" and scope.village_ids:
            adm_scope = AdminScope(level="village", village_ids=scope.village_ids)
        else:
            adm_level = "tehsil" if scope.tehsil_name else ("district" if scope.district_name else "state")
            adm_scope = AdminScope(
                level=adm_level,
                state_name=scope.state_name,
                district_name=scope.district_name,
                tehsil_name=scope.tehsil_name,
            )
        sel = admin_source.read_scope(adm_scope, include_geometry=include_geometry)
        admin_gdf = sel.rows.copy()
        resolved_meta = {
            **provenance_notes,
            "state_name": sel.scope.state_name,
            "district_name": sel.scope.district_name,
            "tehsil_name": sel.scope.tehsil_name,
        }
        if scope.bbox is not None and include_geometry and not admin_gdf.empty:
            admin_gdf = admin_gdf[admin_gdf.geometry.intersects(box(*scope.bbox))].copy()
            if near_anchor is not None and not admin_gdf.empty:
                a_lat, a_lon, r_km = near_anchor
                anchor_pt = gpd.GeoSeries([Point(a_lon, a_lat)], crs="EPSG:4326").to_crs(METRIC_CRS).iloc[0]
                dists_m = admin_gdf.to_crs(METRIC_CRS).geometry.centroid.distance(anchor_pt)
                admin_gdf = admin_gdf.loc[dists_m <= r_km * 1000.0].copy()

    # Attach GP info whenever GP filtering or GP granularity is active
    if scope.level == "gp" or target == "gp":
        admin_gdf = _attach_gp_ids(admin_gdf, keys_db)
        if scope.gp_id:
            admin_gdf = admin_gdf[admin_gdf["gp_id"].astype(str) == str(scope.gp_id)].copy()
        elif scope.gp_name:
            target_gp_key = normalize_key(scope.gp_name)
            matched_gp = admin_gdf[admin_gdf["gp_name"].fillna("").map(normalize_key) == target_gp_key].copy()
            if matched_gp.empty:
                # Fuzzy GP name matching inside the resolved admin area
                from utilities.fuzzy_search.normalizer import normalize_name_bundle
                from utilities.fuzzy_search.scorer import score_string_similarity

                distinct_gps = sorted({str(g).strip() for g in admin_gdf["gp_name"].dropna() if str(g).strip()})
                qb_gp = normalize_name_bundle(scope.gp_name)
                gp_scores = []
                for dg in distinct_gps:
                    sim = score_string_similarity(qb_gp, normalize_name_bundle(dg))
                    gp_scores.append((dg, float(sim.score), bool(sim.auto_eligible)))
                gp_scores.sort(key=lambda x: (-x[1], x[0]))
                if gp_scores:
                    top_g, top_s, top_ok = gp_scores[0]
                    sec_s = gp_scores[1][1] if len(gp_scores) > 1 else 0.0
                    if top_ok and top_s >= 85.0 and (len(gp_scores) == 1 or (top_s - sec_s) >= 5.0 or top_s >= 96.0):
                        matched_gp = admin_gdf[admin_gdf["gp_name"].fillna("").astype(str).str.strip() == top_g].copy()
                        provenance_notes["method"] = "fuzzy_gp"
                        resolved_meta["method"] = "fuzzy_gp"
                        resolved_meta["gp_name"] = top_g
                    else:
                        hints = ", ".join(g for g, s, _ in gp_scores[:4] if s >= 55.0)
                        raise ValueError(
                            f"Could not uniquely resolve Gram Panchayat {scope.gp_name!r}."
                            + (f" Closest matches: {hints}." if hints else "")
                        )
            admin_gdf = matched_gp
        if admin_gdf.empty:
            raise ValueError(f"No Gram Panchayat rows matched scope: {scope}")

    if target == "village":
        admin_gdf = admin_gdf.copy()
        admin_gdf["unit_id"] = admin_gdf["fid"].astype(str)
        if include_geometry and not admin_gdf.empty:
            admin_gdf["area_km2"] = (admin_gdf.to_crs(METRIC_CRS).geometry.area / 1e6).round(4).to_numpy()
            if simplify_tol:
                admin_gdf["geometry"] = _fast_simplify(admin_gdf.geometry, simplify_tol)
        weights = pd.DataFrame(
            {"unit_id": admin_gdf["unit_id"], "fid": admin_gdf["fid"].astype(int), "unit_area_weight": 1.0}
        )
        return MultilevelSelection(scope, "village", admin_gdf, weights, len(admin_gdf), simplify_tol, resolved_meta)

    # On-demand dissolve to gp / tehsil / district / state
    admin_gdf = admin_gdf.copy()
    if target == "gp":
        # Fallback for uncoded villages inside a tehsil GP dissolve: label as uncoded_<tehsil>
        admin_gdf["gp_id"] = admin_gdf["gp_id"].fillna("UNMAPPED_GP")
        admin_gdf["gp_name"] = admin_gdf["gp_name"].fillna("Unmapped Gram Panchayat")
        admin_gdf["unit_id"] = admin_gdf["gp_id"].astype(str)
        group_cols = ["unit_id"]
        first_cols = ["gp_id", "gp_name", "state_name", "district_name", "TEHSIL", "pc11_state_id", "pc11_district_id", "pc11_subdistrict_id"]
    elif target == "tehsil":
        admin_gdf["unit_id"] = (
            admin_gdf["state_name"].fillna("").map(normalize_key)
            + "|"
            + admin_gdf["district_name"].fillna("").map(normalize_key)
            + "|"
            + admin_gdf["TEHSIL"].fillna("").map(normalize_key)
        )
        group_cols = ["unit_id"]
        first_cols = ["state_name", "district_name", "TEHSIL", "pc11_state_id", "pc11_district_id", "pc11_subdistrict_id"]
    elif target == "district":
        admin_gdf["unit_id"] = (
            admin_gdf["state_name"].fillna("").map(normalize_key)
            + "|"
            + admin_gdf["district_name"].fillna("").map(normalize_key)
        )
        group_cols = ["unit_id"]
        first_cols = ["state_name", "district_name", "pc11_state_id", "pc11_district_id"]
    else:
        admin_gdf["unit_id"] = admin_gdf["state_name"].fillna("").map(normalize_key)
        group_cols = ["unit_id"]
        first_cols = ["state_name", "pc11_state_id"]

    rows_out = []
    for uid, grp in admin_gdf.groupby("unit_id", dropna=False):
        rec: dict[str, Any] = {"unit_id": uid}
        for col in first_cols:
            if col in grp.columns:
                non_null = grp[col].dropna()
                rec[col] = non_null.iloc[0] if not non_null.empty else None
        if include_geometry and "geometry" in grp.columns:
            rec["geometry"] = unary_union(grp.geometry.tolist())
        rows_out.append(rec)

    units_gdf = (
        gpd.GeoDataFrame(rows_out, geometry="geometry", crs="EPSG:4326")
        if include_geometry
        else pd.DataFrame(rows_out)
    )
    rename_map = {
        "pc11_state_id": "state_id",
        "pc11_district_id": "district_id",
        "pc11_subdistrict_id": "tehsil_id",
        "TEHSIL": "tehsil_name",
    }
    units_gdf = units_gdf.rename(columns={k: v for k, v in rename_map.items() if k in units_gdf.columns})
    for col in ("state_name", "district_name", "tehsil_name", "gp_name"):
        if col in units_gdf.columns:
            units_gdf[col] = units_gdf[col].map(format_admin_name)
    if include_geometry and len(units_gdf):
        units_gdf["area_km2"] = (units_gdf.to_crs(METRIC_CRS).geometry.area / 1e6).round(4).to_numpy()
        if simplify_tol:
            units_gdf["geometry"] = _fast_simplify(units_gdf.geometry, simplify_tol)

    weights = pd.DataFrame(
        {"unit_id": admin_gdf["unit_id"], "fid": admin_gdf["fid"].astype(int), "unit_area_weight": 1.0}
    )
    return MultilevelSelection(scope, target, units_gdf, weights, len(admin_gdf), simplify_tol, resolved_meta)


def fetch_shrug_wide_rows(
    sqlite_path: Path,
    shrid2s: Sequence[str],
    *,
    table_name: str = "shrid_wide",
    columns: Sequence[str] | None = None,
) -> pd.DataFrame:
    """Fetch wide SHRUG rows for a list of ``shrid2`` keys from an indexed SQLite sidecar."""

    unique_ids = sorted({str(s) for s in shrid2s if s is not None and s == s})
    with sqlite3.connect(f"file:{sqlite_path.as_posix()}?mode=ro", uri=True) as conn:
        available = [r[1] for r in conn.execute(f"PRAGMA table_info({quote_identifier(table_name)})").fetchall()]
        if columns is None:
            selected = available
        else:
            selected = ["shrid2", *[c for c in columns if c in available and c != "shrid2"]]
        if not unique_ids:
            return pd.DataFrame(columns=selected)
        select_sql = ", ".join(f't.{quote_identifier(c)}' for c in selected)
        if len(unique_ids) <= 900:
            ph = ", ".join(["?"] * len(unique_ids))
            return pd.read_sql_query(
                f"""
                SELECT {select_sql}
                FROM {quote_identifier(table_name)} t
                WHERE t."shrid2" IN ({ph})
                """,
                conn,
                params=tuple(unique_ids),
            )
        if len(unique_ids) > 200_000:
            return pd.read_sql_query(
                f"SELECT {select_sql} FROM {quote_identifier(table_name)} t",
                conn,
            )
        conn.execute("PRAGMA temp_store = MEMORY")
        conn.execute("CREATE TEMP TABLE req_shrids (shrid2 TEXT PRIMARY KEY)")
        conn.executemany("INSERT OR IGNORE INTO req_shrids (shrid2) VALUES (?)", [(s,) for s in unique_ids])
        return pd.read_sql_query(
            f"""
            SELECT {select_sql}
            FROM req_shrids r
            CROSS JOIN {quote_identifier(table_name)} t ON t."shrid2" = r.shrid2
            """,
            conn,
        )


def fetch_shrug_pc11dist_rows(
    sqlite_path: Path,
    *,
    columns: Sequence[str] | None = None,
) -> pd.DataFrame:
    """Fetch district-level SHRUG rows from ``pc11dist_wide`` when available."""

    with sqlite3.connect(f"file:{sqlite_path.as_posix()}?mode=ro", uri=True) as conn:
        has_tbl = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'pc11dist_wide'"
        ).fetchone()
        if not has_tbl:
            return pd.DataFrame()
        available = [r[1] for r in conn.execute('PRAGMA table_info("pc11dist_wide")').fetchall()]
        key_cols = [c for c in ("pc11_state_id", "pc11_district_id") if c in available]
        if len(key_cols) != 2:
            return pd.DataFrame()
        if columns is None:
            selected = available
        else:
            selected = [*key_cols, *[c for c in columns if c in available and c not in key_cols]]
        select_sql = ", ".join(f't.{quote_identifier(c)}' for c in selected)
        df = pd.read_sql_query(f'SELECT {select_sql} FROM "pc11dist_wide" t', conn)
    if not df.empty:
        df["pc11_state_id"] = pd.to_numeric(df["pc11_state_id"], errors="coerce")
        df["pc11_district_id"] = pd.to_numeric(df["pc11_district_id"], errors="coerce")
        df = df[df["pc11_state_id"].notna() & df["pc11_district_id"].notna()].copy()
        df["pc11_state_id"] = df["pc11_state_id"].astype(int)
        df["pc11_district_id"] = df["pc11_district_id"].astype(int)
    return df


def aggregate_shrug_to_units(
    selection: MultilevelSelection,
    *,
    dataset_sqlite: Path,
    aggregation_rules: Mapping[str, str],
    weight_column: str | None = None,
    min_confidence: str = "LOW",
    crosswalk_path: Path | None = None,
    select_columns: Sequence[str] | None = None,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Join SHRUG wide data via the 4-tier crosswalk and aggregate cleanly to output units.

    Uses native ``pc11dist_wide`` rollups for coded state/district scopes when
    available, combined with 4-tier ``shrid_wide`` crosswalk joins for uncoded,
    split-district, tehsil, GP, MWS, and village scopes. Extensive sums clamp
    total allocation per ``(unit_id, shrid2)`` to ``<= 1.0`` so multi-village
    SHRUG units are never double-counted.
    """

    needed_cols = list(select_columns) if select_columns is not None else None
    if needed_cols is not None and weight_column and weight_column not in needed_cols:
        needed_cols = [*needed_cols, weight_column]

    # Part 1: Village-level shrid_wide joins for fid-linked units
    if not selection.unit_fid_weights.empty:
        fids = selection.unit_fid_weights["fid"].unique().tolist()
        primary_df, weights_df = fetch_admin_shrid_matches(
            fids, crosswalk_path=crosswalk_path, min_confidence=min_confidence
        )
        shrug_df = fetch_shrug_wide_rows(
            dataset_sqlite,
            weights_df["shrid2"].unique().tolist(),
            columns=needed_cols,
        )
        unit_links = selection.unit_fid_weights.merge(weights_df, on="fid", how="inner")
        if not unit_links.empty:
            unit_links["combined_intensive_w"] = unit_links["unit_area_weight"] * unit_links["intensive_weight"]
            unit_links["combined_extensive_w"] = unit_links["unit_area_weight"] * unit_links["extensive_weight"]
            unit_shrid = (
                unit_links.groupby(["unit_id", "shrid2"], as_index=False, sort=False)
                .agg(
                    intensive_w=("combined_intensive_w", "sum"),
                    extensive_w=("combined_extensive_w", "sum"),
                )
            )
            unit_shrid["extensive_w"] = unit_shrid["extensive_w"].clip(upper=1.0)
            shrid_merged = unit_shrid.merge(shrug_df, on="shrid2", how="inner")
            if not shrid_merged.empty:
                int_arr = shrid_merged["intensive_w"].to_numpy(dtype=np.float64)
                if weight_column and weight_column in shrid_merged.columns:
                    base_w = pd.to_numeric(shrid_merged[weight_column], errors="coerce").fillna(0.0).to_numpy(dtype=np.float64)
                    shrid_merged["_eff_w"] = np.where(base_w > 0, base_w * int_arr, int_arr)
                else:
                    shrid_merged["_eff_w"] = int_arr
        else:
            shrid_merged = pd.DataFrame()
    else:
        primary_df = pd.DataFrame(columns=["fid", "primary_shrid2", "match_method", "match_confidence"])
        shrug_df = pd.DataFrame()
        shrid_merged = pd.DataFrame()

    # Part 2: Native pc11dist_wide fast-path for coded state and unsplit district units
    if not selection.pc11_district_links.empty:
        dist_shrug_df = fetch_shrug_pc11dist_rows(dataset_sqlite, columns=needed_cols)
        if not dist_shrug_df.empty:
            dist_merged = selection.pc11_district_links.merge(
                dist_shrug_df, on=["pc11_state_id", "pc11_district_id"], how="inner"
            )
            if not dist_merged.empty:
                fallback_w = (
                    pd.to_numeric(dist_merged["village_row_count"], errors="coerce")
                    .fillna(1.0)
                    .clip(lower=1.0)
                    .to_numpy(dtype=np.float64)
                )
                if weight_column and weight_column in dist_merged.columns:
                    base_w = pd.to_numeric(dist_merged[weight_column], errors="coerce").fillna(0.0).to_numpy(dtype=np.float64)
                    dist_merged["_eff_w"] = np.where(base_w > 0, base_w, fallback_w)
                else:
                    dist_merged["_eff_w"] = fallback_w
                dist_merged["extensive_w"] = 1.0
        else:
            dist_merged = pd.DataFrame()
    else:
        dist_shrug_df = pd.DataFrame()
        dist_merged = pd.DataFrame()

    # Combine available columns and merged rows from both paths
    avail_cols = set(shrug_df.columns) | set(dist_shrug_df.columns)
    metric_cols = [c for c in aggregation_rules if c in avail_cols and c != "shrid2"]
    keep_merged_cols = ["unit_id", "_eff_w", "extensive_w", *metric_cols]
    pieces = []
    if not shrid_merged.empty:
        pieces.append(shrid_merged.reindex(columns=keep_merged_cols))
    if not dist_merged.empty:
        pieces.append(dist_merged.reindex(columns=keep_merged_cols))
    merged = pd.concat(pieces, ignore_index=True) if pieces else pd.DataFrame(columns=keep_merged_cols)

    # Build per-unit match diagnostics across both native district and fid-level sources
    fid_diag: dict[str, dict[str, Any]] = {}
    if not selection.unit_fid_weights.empty:
        unit_primary = selection.unit_fid_weights.merge(primary_df, on="fid", how="left")
        for uid, grp in unit_primary.groupby("unit_id", dropna=False):
            total_fids = int(len(grp))
            matched_fids = int(grp["primary_shrid2"].notna().sum())
            methods = grp["match_method"].dropna().value_counts()
            confs = grp["match_confidence"].dropna().value_counts()
            fid_diag[str(uid)] = {
                "total": total_fids,
                "matched": matched_fids,
                "top_method": str(methods.index[0]) if not methods.empty else "unmatched",
                "top_conf": str(confs.index[0]) if not confs.empty else "NONE",
                "primary_sid": str(grp["primary_shrid2"].dropna().iloc[0]) if matched_fids else None,
            }

    dist_total_by_unit = (
        selection.pc11_district_links.groupby("unit_id")["village_row_count"].sum().to_dict()
        if not selection.pc11_district_links.empty
        else {}
    )
    dist_matched_by_unit = (
        dist_merged.groupby("unit_id")["village_row_count"].sum().to_dict()
        if not dist_merged.empty
        else {}
    )
    matched_units_set = set(merged["unit_id"].astype(str).unique().tolist()) if not merged.empty else set()

    diag_rows: list[dict[str, Any]] = []
    for raw_uid in selection.units_gdf["unit_id"].tolist():
        uid = str(raw_uid)
        fd = fid_diag.get(uid)
        fid_total = fd["total"] if fd else 0
        fid_matched = fd["matched"] if fd else 0
        dist_total = int(dist_total_by_unit.get(uid, 0))
        dist_matched = int(dist_matched_by_unit.get(uid, 0))
        total_v = fid_total + dist_total
        matched_v = fid_matched + dist_matched
        has_data = uid in matched_units_set

        if dist_matched > 0 and fid_matched == 0:
            method = "native_pc11dist"
            conf = "HIGH"
        elif dist_matched > 0 and fid_matched > 0:
            method = "hybrid:native_pc11dist"
            conf = "HIGH"
        elif fd is not None:
            method = fd["top_method"] if total_v == 1 else f"aggregated:{fd['top_method']}"
            conf = fd["top_conf"]
        else:
            method = "unmatched"
            conf = "NONE"

        diag_rows.append(
            {
                "unit_id": raw_uid,
                "primary_shrid2": fd["primary_sid"] if fd else None,
                "shrug_match_method": method,
                "shrug_match_confidence": conf,
                "shrug_matched_villages": matched_v,
                "shrug_total_villages": total_v,
                "shrug_has_data": has_data,
            }
        )
    diag_df = pd.DataFrame(diag_rows)

    # Aggregate metric columns per unit_id using vectorized numpy operations
    agg_records: dict[str, dict[str, Any]] = {}
    if not merged.empty and metric_cols:
        for uid, grp in merged.groupby("unit_id", sort=False):
            rec: dict[str, Any] = {"unit_id": uid}
            w_int = grp["_eff_w"].to_numpy(dtype=np.float64)
            w_ext = grp["extensive_w"].to_numpy(dtype=np.float64)
            for col in metric_cols:
                vals = pd.to_numeric(grp[col], errors="coerce").to_numpy(dtype=np.float64)
                valid = ~np.isnan(vals)
                if not valid.any():
                    rec[col] = np.nan
                    continue
                rule = aggregation_rules[col]
                v_ok = vals[valid]
                if rule == "weighted_mean":
                    w_ok = w_int[valid]
                    w_sum = float(w_ok.sum())
                    rec[col] = float(np.dot(v_ok, w_ok) / w_sum) if w_sum > 0 else float(v_ok.mean())
                elif rule == "sum":
                    rec[col] = float(np.dot(v_ok, w_ext[valid]))
                elif rule == "min":
                    rec[col] = float(v_ok.min())
                elif rule == "max":
                    rec[col] = float(v_ok.max())
                else:
                    rec[col] = float(v_ok.mean())
            agg_records[str(uid)] = rec

    agg_df = pd.DataFrame(list(agg_records.values())) if agg_records else pd.DataFrame(columns=["unit_id", *metric_cols])
    combined = diag_df.merge(agg_df, on="unit_id", how="left")

    method_counts = {str(k): int(v) for k, v in (primary_df["match_method"].value_counts().to_dict() if not primary_df.empty else {}).items()}
    conf_counts = {str(k): int(v) for k, v in (primary_df["match_confidence"].value_counts().to_dict() if not primary_df.empty else {}).items()}
    dist_matched_total = int(sum(dist_matched_by_unit.values()))
    if dist_matched_total > 0:
        method_counts["native_pc11dist"] = method_counts.get("native_pc11dist", 0) + dist_matched_total
        conf_counts["HIGH"] = conf_counts.get("HIGH", 0) + dist_matched_total

    fid_matched_total = int(primary_df["primary_shrid2"].notna().sum()) if not primary_df.empty else 0
    match_summary = {
        "target_granularity": selection.target_granularity,
        "output_units": int(len(selection.units_gdf)),
        "matched_units": int(combined["shrug_has_data"].sum()) if not combined.empty else 0,
        "underlying_admin_rows": int(selection.admin_rows_count),
        "underlying_matched_admin_rows": fid_matched_total + dist_matched_total,
        "method_counts": method_counts,
        "confidence_counts": conf_counts,
    }
    return combined, match_summary
