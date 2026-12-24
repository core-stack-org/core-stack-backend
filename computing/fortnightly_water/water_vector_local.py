"""Step 2: Local vectorization of downloaded yearly fortnightly water GeoTIFFs onto SWB waterbody polygons."""

import logging
import os
import re
from pathlib import Path

import geopandas as gpd
import numpy as np
import pandas as pd
import rasterio
from rasterio.errors import WindowError
from rasterio.features import geometry_mask, geometry_window
from rasterio.windows import Window
from shapely.geometry import box, mapping

from computing.config_loader import (
    DATA_DIR,
    SWB_VECTOR_OUTPUT_DIR,
    _derived_output_dir,
)
from computing.local_compute_helper import (
    build_output_raster_path,
    build_output_vector_path,
    compute_pixel_area_grid,
    ensure_file_exists,
    queue_local_vector_for_geoserver,
    tehsil_file_candidates,
    write_vector_output,
)
from computing.models import Dataset, LayerType
from computing.utils import save_layer_info_to_db
from nrm_app.celery import app
from utilities.gee_utils import valid_gee_text

logger = logging.getLogger(__name__)

try:
    LOCAL_FORTNIGHTLY_WATER_OUTPUT = _derived_output_dir("generate_fortnightly_water")
except KeyError:
    LOCAL_FORTNIGHTLY_WATER_OUTPUT = DATA_DIR / "fortnightly_water"

NODATA = 255
WET_PIXEL_VALUE = 1
SLOTS_PER_YEAR = 26
MAX_CHUNK_BYTES = 256 * 1024 * 1024  # uint8 pixels read per band chunk during vectorization

_FORTNIGHT_BAND_RE = re.compile(r"^f_(\d{4})(\d{2})(\d{2})_\d{8}$")
_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_YEAR_SUFFIX_RE = re.compile(r"_(20\d{2})_(20\d{2})\.tiff?$", re.IGNORECASE)


def is_fortnight_date_column(column_name):
    return bool(_ISO_DATE_RE.match(str(column_name)))


def band_name_to_column(band_name, year=None):
    """Map raster band description ('f_20230624_20230707') to vector fortnight column ('2023-06-24')."""
    text = str(band_name or "").strip()
    match = _FORTNIGHT_BAND_RE.match(text)
    if match:
        return f"{match.group(1)}-{match.group(2)}-{match.group(3)}"
    if _ISO_DATE_RE.match(text):
        return text
    if text in ("water_weeks", "observed_weeks") and year is not None:
        return f"{text}_{int(year)}"
    return text


def stamp_band_descriptions(raster_path, band_names):
    """Persist fortnight band names into a downloaded GeoTIFF's band descriptions."""
    if not band_names:
        return
    with rasterio.open(raster_path, "r+") as dst:
        for idx, name in enumerate(band_names[: dst.count], start=1):
            dst.set_band_description(idx, str(name))


def _infer_year_from_path(raster_path):
    match = _YEAR_SUFFIX_RE.search(str(raster_path))
    return int(match.group(1)) if match else None


def resolve_raster_band_columns(src, band_names=None, year=None):
    """Resolve output GPKG column names (1 per band) for an open yearly fortnightly water raster."""
    inferred_year = int(year) if year is not None else _infer_year_from_path(src.name)

    if band_names and len(band_names) == src.count:
        raw_names = list(band_names)
    else:
        descriptions = list(src.descriptions or ())
        has_valid_descriptions = (
            len(descriptions) == src.count
            and all(
                d and not str(d).strip().lower().startswith("band ")
                for d in descriptions
            )
        )
        if has_valid_descriptions:
            raw_names = [str(d).strip() for d in descriptions]
        elif inferred_year is not None and src.count == SLOTS_PER_YEAR:
            from computing.fortnightly_water.water import (
                label,
                slots,
                year_fortnight_window,
            )

            ws, we, _ = year_fortnight_window(inferred_year)
            raw_names = [label(s, e) for s, e, _ in slots(ws, we)]
        elif src.count == 2:
            raw_names = ["water_weeks", "observed_weeks"]
        else:
            raise ValueError(
                f"Cannot infer fortnightly band names for {src.name} (count={src.count}); "
                "pass band_names or year explicitly."
            )

    return [band_name_to_column(name, year=inferred_year) for name in raw_names]


def resolve_tehsil_swb_vector_path(
    state,
    district,
    block,
    asset_suffix=None,
    swb_vector_path=None,
):
    """Locate the locally generated tehsil SWB polygons (`surface_waterbodies_<district>_<block>.gpkg`)."""
    if swb_vector_path is not None:
        ensure_file_exists(swb_vector_path, "Surface waterbodies vector")
        return Path(swb_vector_path)

    suffix = asset_suffix or (
        f"{valid_gee_text(str(district).strip().lower())}_"
        f"{valid_gee_text(str(block).strip().lower())}"
    )
    primary = build_output_vector_path(
        layer_name=f"surface_waterbodies_{suffix}",
        state=state,
        district=district,
        block=block,
        output_base_dir=SWB_VECTOR_OUTPUT_DIR,
        custom_subdir=suffix,
        block_fallback="unknown_block",
    )
    if primary.exists():
        return primary

    for candidate in tehsil_file_candidates(
        SWB_VECTOR_OUTPUT_DIR,
        state,
        district,
        block,
        lambda d, b: f"surface_waterbodies_{d}_{b}",
        (".gpkg", ".geojson"),
    ):
        if candidate.exists():
            return candidate

    raise FileNotFoundError(
        f"Local surface waterbodies vector not found for {state}/{district}/{block} "
        f"(expected {primary}). Run generate_swb (compute=local) first."
    )


def load_tehsil_swb_polygons(
    state,
    district,
    block,
    asset_suffix=None,
    swb_vector_path=None,
):
    """Load the tehsil's local SWB waterbody polygons and return `(gdf, resolved_path)`."""
    resolved_path = resolve_tehsil_swb_vector_path(
        state=state,
        district=district,
        block=block,
        asset_suffix=asset_suffix,
        swb_vector_path=swb_vector_path,
    )
    gdf = gpd.read_file(resolved_path)
    if gdf.crs is None:
        gdf = gdf.set_crs("EPSG:4326")
    return gdf, resolved_path


def _polygon_areas_ha(gdf):
    """Polygon areas (ha) on the same sphere (R = 6378137 m) used by `compute_pixel_area_grid`,
    so polygon and pixel areas are directly comparable."""
    from pyproj import Geod

    geod = Geod(a=6378137.0, b=6378137.0)
    working = gdf if gdf.crs is not None else gdf.set_crs("EPSG:4326")
    working = working.to_crs("EPSG:4326")
    areas = [
        abs(geod.geometry_area_perimeter(geom)[0]) if geom is not None and not geom.is_empty else 0.0
        for geom in working.geometry
    ]
    return np.asarray(areas, dtype=np.float64) / 10000.0


def _prepare_polygon_windows(src, geometries, all_touched=False, polygon_areas_ha=None):
    """Precompute `(row_idx, r0, r1, c0, c1, inside_mask, inside_area_ha)` for all overlapping polygons.

    Polygons too small or too thin to contain any pixel centre fall back to the pixels they touch, so
    tiny ponds are not reported as 0. In every case the weights are capped to sum to at most the
    polygon's own area, so wet area never exceeds the waterbody.
    """
    pixel_area_ha = (
        compute_pixel_area_grid(
            transform=src.transform,
            height=src.height,
            width=src.width,
            crs=src.crs,
        )
        * 0.0001
    )
    raster_bounds = box(*src.bounds)
    prepared = []

    for row_idx, geom in enumerate(geometries):
        if geom is None or geom.is_empty or not geom.intersects(raster_bounds):
            continue

        geom_mapping = [mapping(geom)]
        try:
            win = geometry_window(src, geom_mapping, pad_x=0, pad_y=0)
        except WindowError:
            continue

        r0, c0 = int(win.row_off), int(win.col_off)
        height, width = int(win.height), int(win.width)
        if height <= 0 or width <= 0:
            continue

        # geometry_window may extend past the raster edge for polygons crossing the boundary.
        r0c, c0c = max(r0, 0), max(c0, 0)
        r1c, c1c = min(r0 + height, src.height), min(c0 + width, src.width)
        if r1c <= r0c or c1c <= c0c:
            continue
        r0, c0, height, width = r0c, c0c, r1c - r0c, c1c - c0c
        win = Window(col_off=c0, row_off=r0, width=width, height=height)

        win_transform = src.window_transform(win)
        inside_mask = ~geometry_mask(
            geom_mapping,
            out_shape=(height, width),
            transform=win_transform,
            all_touched=all_touched,
        )
        used_fallback = False
        if not np.any(inside_mask) and not all_touched:
            inside_mask = ~geometry_mask(
                geom_mapping,
                out_shape=(height, width),
                transform=win_transform,
                all_touched=True,
            )
            used_fallback = True
        if not np.any(inside_mask):
            continue

        inside_area_ha = np.asarray(
            pixel_area_ha[r0 : r0 + height, c0 : c0 + width][inside_mask],
            dtype=np.float64,
        )
        if polygon_areas_ha is not None:
            # Never credit a polygon with more area than it has (sub-pixel ponds, all_touched fallback).
            total = inside_area_ha.sum()
            poly_area = polygon_areas_ha[row_idx]
            if total > poly_area > 0:
                inside_area_ha = inside_area_ha * (poly_area / total)
        prepared.append(
            (row_idx, r0, r0 + height, c0, c0 + width, inside_mask, inside_area_ha)
        )

    return prepared


def vectorize_fortnightly_water_on_polygons(
    swb_gdf,
    yearly_rasters,
    all_touched=False,
    round_digits=4,
    weeks_only=False,
):
    """Compute per-fortnight wet area (ha) for each waterbody polygon across yearly GeoTIFFs.

    `yearly_rasters`: sequence of `raster_path` or `(raster_path, band_names, year)` entries.
    Returns a new `GeoDataFrame` preserving all SWB attributes plus chronological fortnight columns.
    """
    if swb_gdf is None:
        raise ValueError("swb_gdf is required for fortnightly water vectorization.")

    base_crs = swb_gdf.crs or "EPSG:4326"
    n_features = len(swb_gdf)
    polygon_areas_ha = _polygon_areas_ha(swb_gdf) if n_features else None
    prepared_cache = {}
    reprojected_cache = {}
    computed_columns = {}

    for entry in yearly_rasters:
        if isinstance(entry, (tuple, list)):
            raster_path = entry[0]
            band_names = entry[1] if len(entry) > 1 else None
            year = entry[2] if len(entry) > 2 else None
        elif isinstance(entry, dict):
            raster_path = entry["raster_path"]
            band_names = entry.get("band_names")
            year = entry.get("year")
        else:
            raster_path, band_names, year = entry, None, None

        ensure_file_exists(raster_path, "Fortnightly water yearly raster")

        with rasterio.open(raster_path) as src:
            col_names = resolve_raster_band_columns(
                src, band_names=band_names, year=year
            )
            n_bands = src.count

            if n_features == 0:
                for col in col_names:
                    computed_columns[col] = np.empty(0, dtype=np.float64)
                continue

            crs_key = str(src.crs) if src.crs else str(base_crs)
            if crs_key not in reprojected_cache:
                working = swb_gdf if swb_gdf.crs is not None else swb_gdf.set_crs(base_crs)
                if src.crs and working.crs != src.crs:
                    working = working.to_crs(src.crs)
                reprojected_cache[crs_key] = list(working.geometry)
            geometries = reprojected_cache[crs_key]

            grid_key = (src.height, src.width, tuple(src.transform), crs_key)
            if grid_key not in prepared_cache:
                prepared_cache[grid_key] = _prepare_polygon_windows(
                    src,
                    geometries,
                    all_touched=all_touched,
                    polygon_areas_ha=polygon_areas_ha,
                )
            prepared = prepared_cache[grid_key]

            year_matrix = np.zeros((n_features, n_bands), dtype=np.float64)
            if prepared:
                min_r0 = min(item[1] for item in prepared)
                max_r1 = max(item[2] for item in prepared)
                min_c0 = min(item[3] for item in prepared)
                max_c1 = max(item[4] for item in prepared)
                enclosing_window = Window(
                    col_off=min_c0,
                    row_off=min_r0,
                    width=max_c1 - min_c0,
                    height=max_r1 - min_r0,
                )
                # Read the enclosing window a few bands at a time to bound memory on large tehsils.
                if weeks_only:
                    band_chunks = [list(range(1, n_bands + 1))]
                else:
                    pixels = int(enclosing_window.width) * int(enclosing_window.height)
                    per_chunk = max(1, min(n_bands, MAX_CHUNK_BYTES // max(pixels, 1)))
                    band_chunks = [
                        list(range(b, min(b + per_chunk, n_bands + 1)))
                        for b in range(1, n_bands + 1, per_chunk)
                    ]

                for chunk in band_chunks:
                    chunk_data = src.read(chunk, window=enclosing_window)
                    first, last = chunk[0] - 1, chunk[-1]
                    for (
                        row_idx,
                        r0,
                        r1,
                        c0,
                        c1,
                        inside_mask,
                        inside_area_ha,
                    ) in prepared:
                        sub = chunk_data[
                            :,
                            r0 - min_r0 : r1 - min_r0,
                            c0 - min_c0 : c1 - min_c0,
                        ][:, inside_mask]
                        if weeks_only:
                            # GEE writes masked pixels as 0; only average where something was observed.
                            observed = sub[-1] if sub.shape[0] > 1 else sub[0]
                            valid = (sub != NODATA) & (observed > 0)[None, :]
                            weighted_sum = np.where(valid, sub, 0.0) @ inside_area_ha
                            valid_area = valid.astype(np.float64) @ inside_area_ha
                            vals = np.divide(
                                weighted_sum,
                                valid_area,
                                out=np.zeros(sub.shape[0], dtype=np.float64),
                                where=valid_area > 0,
                            )
                        else:
                            vals = (sub == WET_PIXEL_VALUE).astype(np.float64) @ inside_area_ha

                        if round_digits is not None:
                            vals = np.round(vals, round_digits)
                        year_matrix[row_idx, first:last] = vals

            for band_offset, col in enumerate(col_names):
                computed_columns[col] = year_matrix[:, band_offset]

    return _attach_fortnight_columns(swb_gdf, computed_columns, base_crs)


def merge_existing_fortnight_columns(new_gdf, existing_vector_path):
    """Carry forward fortnight columns from an existing GPKG that were not recomputed in this run."""
    existing_path = Path(existing_vector_path)
    if not existing_path.exists() or new_gdf.empty:
        return new_gdf

    try:
        existing_gdf = gpd.read_file(existing_path)
    except Exception as exc:
        logger.warning("Could not read existing fortnightly water vector %s: %s", existing_path, exc)
        return new_gdf

    extra_cols = [
        c
        for c in existing_gdf.columns
        if is_fortnight_date_column(c) and c not in new_gdf.columns
    ]
    if not extra_cols:
        return new_gdf

    id_col = next(
        (
            candidate
            for candidate in ("UID", "uid")
            if candidate in new_gdf.columns
            and candidate in existing_gdf.columns
            and new_gdf[candidate].notna().all()
            and new_gdf[candidate].is_unique
            and existing_gdf[candidate].is_unique
        ),
        None,
    )

    carried = {}
    if id_col is not None:
        indexed_existing = existing_gdf.set_index(id_col)
        for col in extra_cols:
            carried[col] = new_gdf[id_col].map(indexed_existing[col]).to_numpy()
    elif len(existing_gdf) == len(new_gdf):
        for col in extra_cols:
            carried[col] = existing_gdf[col].to_numpy()
    else:
        return new_gdf

    return _attach_fortnight_columns(new_gdf, carried, new_gdf.crs or "EPSG:4326")


def _attach_fortnight_columns(gdf, new_columns, crs):
    """Assemble GeoDataFrame without pandas column-fragmentation warnings and sort fortnight dates."""
    geom_col = gdf.geometry.name if gdf.geometry is not None else "geometry"
    existing_fortnight_cols = [
        c for c in gdf.columns if c != geom_col and is_fortnight_date_column(c)
    ]
    base_attr_cols = [
        c
        for c in gdf.columns
        if c != geom_col and c not in existing_fortnight_cols and c not in new_columns
    ]

    merged_fortnight = {c: gdf[c].to_numpy() for c in existing_fortnight_cols}
    non_date_new = {}
    for col, values in new_columns.items():
        if is_fortnight_date_column(col):
            merged_fortnight[col] = values
        else:
            non_date_new[col] = values

    ordered_fortnight_cols = sorted(merged_fortnight)
    parts = []
    if base_attr_cols:
        parts.append(pd.DataFrame(gdf[base_attr_cols]).reset_index(drop=True))
    if non_date_new:
        parts.append(pd.DataFrame(non_date_new))
    if ordered_fortnight_cols:
        parts.append(
            pd.DataFrame({c: merged_fortnight[c] for c in ordered_fortnight_cols})
        )
    parts.append(
        pd.DataFrame({geom_col: gdf.geometry.reset_index(drop=True)})
    )

    combined = pd.concat(parts, axis=1)
    return gpd.GeoDataFrame(combined, geometry=geom_col, crs=crs)


def _ensure_vector_dataset(dataset_name, workspace):
    try:
        dataset, created = Dataset.objects.get_or_create(
            name=dataset_name,
            defaults={
                "layer_type": LayerType.VECTOR,
                "workspace": workspace,
                "is_active": True,
            },
        )
        if not created and dataset.layer_type != LayerType.VECTOR:
            dataset.layer_type = LayerType.VECTOR
            dataset.workspace = workspace
            dataset.save(update_fields=["layer_type", "workspace"])
    except Exception:
        pass


def resolve_local_fortnightly_rasters(
    state=None,
    district=None,
    block=None,
    asset_suffix=None,
    output_dir=None,
    raster_paths=None,
    start_year=None,
    end_year=None,
    start_date=None,
    end_date=None,
    layer="none",
    weeks_only=False,
    use_lulc_water_mask=False,
):
    """Locate locally downloaded yearly fortnightly water `.tif` rasters for vectorization.

    Returns a list of `(Path, band_names_or_None, year_or_None)` tuples sorted chronologically.
    """
    from computing.fortnightly_water.water import (
        _resolve_yearly_windows,
        label,
        slots,
    )

    if raster_paths is not None:
        entries = []
        for p in raster_paths:
            path_obj = Path(p)
            ensure_file_exists(path_obj, "Fortnightly water yearly raster")
            entries.append((path_obj, None, _infer_year_from_path(path_obj)))
        if not entries:
            raise ValueError("raster_paths was provided as an empty list.")
        return entries

    is_tehsil_run = bool(state and district and block)
    suffix = asset_suffix or (
        f"{valid_gee_text(str(district).strip().lower())}_"
        f"{valid_gee_text(str(block).strip().lower())}"
        if is_tehsil_run
        else "custom"
    )
    prefix = "fortnightly_water_weeks" if weeks_only else "fortnightly_water"
    mask_tag = "_lulc_mask" if use_lulc_water_mask else ""
    layer_tag = f"_{layer}" if layer and layer != "none" else ""
    base_dir = (
        Path(output_dir) if output_dir is not None else LOCAL_FORTNIGHTLY_WATER_OUTPUT
    )

    has_explicit_window = any(
        x is not None for x in (start_year, end_year, start_date, end_date)
    )
    if has_explicit_window:
        yearly_windows = _resolve_yearly_windows(
            start_date=start_date,
            end_date=end_date,
            start_year=start_year,
            end_year=end_year,
        )
        resolved = []
        for yr, ws_str, we_str, _ in yearly_windows:
            expected_name = f"{prefix}_{suffix}{mask_tag}{layer_tag}_{yr}_{yr + 1}"
            if output_dir is not None:
                expected_tif = Path(output_dir) / f"{expected_name}.tif"
            else:
                expected_tif = build_output_raster_path(
                    layer_name=expected_name,
                    output_base_dir=base_dir,
                    state=state if is_tehsil_run else None,
                    district=district if is_tehsil_run else None,
                    block=block if is_tehsil_run else None,
                    custom_subdir=suffix,
                )

            found_tif = expected_tif if expected_tif.exists() else None
            if found_tif is None and is_tehsil_run and output_dir is None:
                for cand in tehsil_file_candidates(
                    base_dir,
                    state,
                    district,
                    block,
                    lambda d, b, _y=yr: f"{prefix}_{d}_{b}{mask_tag}{layer_tag}_{_y}_{_y + 1}",
                    (".tif", ".tiff"),
                ):
                    if cand.exists():
                        found_tif = cand
                        break

            if found_tif is None and expected_tif.parent.exists():
                matches = sorted(
                    expected_tif.parent.glob(f"{prefix}_{suffix}*_{yr}_{yr + 1}.tif")
                )
                if matches:
                    found_tif = matches[0]

            if found_tif is None:
                raise FileNotFoundError(
                    f"Local fortnightly water raster for {yr}_{yr + 1} not found "
                    f"(expected {expected_tif}). Run generate_fortnightly_water first."
                )

            band_names = (
                ["water_weeks", "observed_weeks"]
                if weeks_only
                else [label(s, e) for s, e, _ in slots(ws_str, we_str)]
            )
            resolved.append((found_tif, band_names, yr))
        return resolved

    # Auto-discover all downloaded yearly rasters in the tehsil / output folder.
    if output_dir is not None:
        search_dir = Path(output_dir)
    else:
        probe = build_output_raster_path(
            layer_name="__probe__",
            output_base_dir=base_dir,
            state=state if is_tehsil_run else None,
            district=district if is_tehsil_run else None,
            block=block if is_tehsil_run else None,
            custom_subdir=suffix,
        )
        search_dir = probe.parent

    by_year = {}
    if search_dir.exists():
        preferred_stem_prefix = f"{prefix}_{suffix}{mask_tag}{layer_tag}_"
        for tif in sorted(search_dir.glob(f"{prefix}_{suffix}*.tif")):
            yr = _infer_year_from_path(tif)
            if yr is None:
                continue
            if yr not in by_year or tif.name.startswith(preferred_stem_prefix):
                by_year[yr] = tif

    if not by_year:
        raise FileNotFoundError(
            f"No downloaded fortnightly water rasters found under {search_dir}. "
            "Run generate_fortnightly_water first."
        )

    from computing.fortnightly_water.water import year_fortnight_window

    resolved = []
    for yr in sorted(by_year):
        ws, we, _ = year_fortnight_window(yr)
        band_names = (
            ["water_weeks", "observed_weeks"]
            if weeks_only
            else [label(s, e) for s, e, _ in slots(ws, we)]
        )
        resolved.append((by_year[yr], band_names, yr))
    return resolved


@app.task(bind=True)
def vectorise_fortnightly_water(
    self,
    state=None,
    district=None,
    block=None,
    start_year=None,
    end_year=None,
    start_date=None,
    end_date=None,
    start=None,
    end=None,
    layer="none",
    weeks_only=False,
    use_lulc_water_mask=False,
    swb_vector_path=None,
    raster_paths=None,
    asset_suffix=None,
    output_dir=None,
    all_touched=False,
    sync_to_db=True,
    sync_to_geoserver=True,
    overwrite=False,
    **kwargs,
):
    """Step 2: Vectorize locally downloaded yearly fortnightly water `.tif`s onto SWB waterbody polygons."""
    from computing.fortnightly_water.water import (
        DATASET_NAME,
        GEOSERVER_WORKSPACE,
        LAYERS,
        year_fortnight_window,
    )

    if layer not in LAYERS:
        raise ValueError(f"Invalid layer {layer!r}; choose from {LAYERS}.")

    is_tehsil_run = bool(state and district and block)
    if not is_tehsil_run and swb_vector_path is None:
        raise ValueError(
            "Provide (state, district, block) or swb_vector_path for fortnightly water vectorization."
        )

    if is_tehsil_run:
        state = str(state).strip().lower()
        district = str(district).strip().lower()
        block = str(block).strip().lower()
        asset_suffix = f"{valid_gee_text(district)}_{valid_gee_text(block)}"
    else:
        fallback = asset_suffix or Path(str(swb_vector_path)).stem
        asset_suffix = valid_gee_text(str(fallback).strip().lower())

    yearly_rasters = resolve_local_fortnightly_rasters(
        state=state,
        district=district,
        block=block,
        asset_suffix=asset_suffix,
        output_dir=output_dir,
        raster_paths=raster_paths,
        start_year=start_year,
        end_year=end_year,
        start_date=start_date or start,
        end_date=end_date or end,
        layer=layer,
        weeks_only=weeks_only,
        use_lulc_water_mask=use_lulc_water_mask,
    )

    swb_gdf, resolved_swb_path = load_tehsil_swb_polygons(
        state=state,
        district=district,
        block=block,
        asset_suffix=asset_suffix,
        swb_vector_path=swb_vector_path,
    )

    prefix = "fortnightly_water_weeks" if weeks_only else "fortnightly_water"
    vector_layer_name = f"{prefix}_{asset_suffix}"
    base_dir = (
        Path(output_dir) if output_dir is not None else LOCAL_FORTNIGHTLY_WATER_OUTPUT
    )
    if output_dir is not None:
        out_dir = Path(output_dir)
        out_dir.mkdir(parents=True, exist_ok=True)
        vector_output_path = out_dir / f"{vector_layer_name}.gpkg"
    else:
        vector_output_path = build_output_vector_path(
            layer_name=vector_layer_name,
            state=state if is_tehsil_run else None,
            district=district if is_tehsil_run else None,
            block=block if is_tehsil_run else None,
            output_base_dir=base_dir,
            custom_subdir=asset_suffix,
        )

    result_gdf = vectorize_fortnightly_water_on_polygons(
        swb_gdf=swb_gdf,
        yearly_rasters=yearly_rasters,
        all_touched=all_touched,
        weeks_only=weeks_only,
    )
    # Preserve fortnight columns from other years already stored in the GPKG.
    if vector_output_path.exists():
        result_gdf = merge_existing_fortnight_columns(result_gdf, vector_output_path)

    saved_vector_path = write_vector_output(
        gdf=result_gdf,
        output_path=vector_output_path,
        layer_name=vector_layer_name,
    )
    print(
        f"Fortnightly Water vectorized {len(result_gdf)} waterbody polygon(s) -> {saved_vector_path}"
    )

    years = [yr for _, _, yr in yearly_rasters if yr is not None]
    resolved_start_year = min(years) if years else start_year
    resolved_end_year = max(years) if years else end_year
    first_date = (
        year_fortnight_window(resolved_start_year)[0].isoformat()
        if resolved_start_year is not None
        else None
    )
    last_date = (
        year_fortnight_window(resolved_end_year)[1].isoformat()
        if resolved_end_year is not None
        else None
    )

    layer_id = None
    if sync_to_db and is_tehsil_run:
        _ensure_vector_dataset(DATASET_NAME, GEOSERVER_WORKSPACE)
        layer_id = save_layer_info_to_db(
            state=state,
            district=district,
            block=block,
            layer_name=vector_layer_name,
            asset_id=str(saved_vector_path),
            dataset_name=DATASET_NAME,
            algorithm="sentinel1_sentinel2_linear_svc",
            algorithm_version="local-1.0",
            misc={
                "is_generated_locally": True,
                "local_vector_path": str(saved_vector_path),
                "swb_vector_path": str(resolved_swb_path),
                "raster_paths": [str(p) for p, _, _ in yearly_rasters],
                "start_year": resolved_start_year,
                "end_year": resolved_end_year,
                "start_date": first_date,
                "end_date": last_date,
                "layer": layer,
                "weeks_only": bool(weeks_only),
                "use_lulc_water_mask": bool(use_lulc_water_mask),
            },
            is_override=bool(overwrite),
        )

    if not sync_to_geoserver:
        return str(saved_vector_path)

    response = queue_local_vector_for_geoserver(
        path=os.path.splitext(str(saved_vector_path))[0],
        layer_name=vector_layer_name,
        workspace=GEOSERVER_WORKSPACE,
        file_type="gpkg",
        layer_id=layer_id,
    )
    print(f"Fortnightly Water GeoServer sync response ({vector_layer_name}): {response}")
    return isinstance(response, dict) and response.get("status_code") in (
        200,
        201,
        202,
    )


generate_fortnightly_water_vector = vectorise_fortnightly_water
