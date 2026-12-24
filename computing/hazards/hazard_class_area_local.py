"""
Yearly class-area time series for hazard resistance / resilience rasters.

Shared by every hazard pipeline (drought, rainfall, high wind, forest fire).
All of them export the same band layout from GEE: one band per year named
``resistance_class_<year>`` and ``resilience_class_<year>``. This module reads
the hazard's pan-India GeoTIFF of those class bands and, for each
micro-watershed, adds up the area (ha) of every class in every year.

This module does no Django model / GEE work itself (only the pixel-area
helper from local_compute_helper), so it can be unit tested on synthetic
rasters. The Celery side lives in hazard_rt_re_vector_local.py.
"""

import logging
import re
from pathlib import Path

import numpy as np
import pandas as pd
import rasterio
from rasterio.errors import WindowError
from rasterio.features import geometry_mask, geometry_window
from rasterio.windows import union as union_windows
from shapely.geometry import box, mapping

from computing.local_compute_helper import (
    compute_pixel_area_grid,
    ensure_file_exists,
)

logger = logging.getLogger(__name__)

# Memory budget for reading a shared tehsil bounding-box window into RAM at once:
# ~250M float32 values (~1 GB). Typical tehsils (~1000x1000 px x 42 bands = ~42M
# values, ~168 MB) fit in a single read; larger windows are read in band chunks,
# and widely scattered custom ROIs fall back to per-polygon window reads.
MAX_SHARED_WINDOW_VALUES = 250_000_000
MAX_SHARED_WINDOW_PIXELS = 36_000_000

# Each entry: (band prefix in the GEE export, output column prefix, classes to report).
#
# Resistance class, from Ye / Yn (event-year kNDVI / normal-year kNDVI):
#   1: < 0.95   2: 0.95-1   3: 1-1.05   4: >= 1.05
# Resilience class, only for deep drops (Ye / Yn < 0.95), from Ye+1 / Yn:
#   1: still < 0.95 and not recovering   2: still < 0.95 but recovering
#   3: 0.95-1   4: 1-1.05   5: >= 1.05
# Resilience class 0 means "not computed" (no deep drop), so it is not reported.
# Redundant basin / sub-basin / watershed hierarchy IDs and styling fields
# carried by precomputed MWS vectors (bacode, sbcode, wsconc, stroke, plus
# common spelled-out aliases) that are omitted from hazard output layers.
EXCLUDED_MWS_COLUMNS = frozenset(
    {
        "bacode",
        "sbcode",
        "wsconc",
        "stroke",
        "basin_id",
        "basin_code",
        "subbasin_id",
        "sub_basin_id",
        "subbasin_code",
        "sub_basin_code",
        "watershed_id",
        "watershed_code",
    }
)

# Output columns use short prefixes ("rt_c<class>_<year>" and "re_c<class>_<year>").
RESISTANCE_RESILIENCE_METRICS = (
    ("resistance_class", "rt_c", (1, 2, 3, 4)),
    ("resilience_class", "re_c", (1, 2, 3, 4, 5)),
)


def class_area_column(column_prefix, class_value, year):
    # e.g. ("rt_c", 2, 2010) -> "rt_c2_2010"
    return f"{column_prefix}{class_value}_{year}"


def interleaved_band_names(band_count, metrics, start_year):
    """
    Band names for a raster exported without band descriptions.

    Assumes the GEE yearly layout with only the class bands kept, in metric
    order per year: [<metric0>_<y0>, <metric1>_<y0>, <metric0>_<y0+1>, ...].
    """
    per_year = len(metrics)
    if band_count % per_year:
        raise ValueError(
            f"Raster has {band_count} bands, not a multiple of {per_year} "
            "class bands per year; cannot infer the band layout."
        )
    names = []
    for offset in range(band_count // per_year):
        for band_prefix, _, _ in metrics:
            names.append(f"{band_prefix}_{start_year + offset}")
    return names


def _band_names(src, metrics, fallback_start_year=None):
    """
    Band names for this raster: the GeoTIFF band descriptions when present
    (GEE keeps band names on export), else the interleaved layout starting
    at fallback_start_year.
    """
    descriptions = [(d or "").strip() for d in src.descriptions]
    if any(descriptions) or fallback_start_year is None:
        return descriptions
    # No names at all (e.g. a mosaic/COG re-written without descriptions).
    # Expected for the unnamed pan-India COGs, so log at info level to avoid
    # thousands of warnings during all-India bulk runs.
    names = interleaved_band_names(src.count, metrics, int(fallback_start_year))
    logger.info(
        "%s has no band names; assuming %d years from %s, bands per year: %s",
        src.name,
        src.count // len(metrics),
        fallback_start_year,
        [m[0] for m in metrics],
    )
    return names


def _band_years(band_names, band_prefix):
    """{year: band index (1-based)} from band names like '<prefix>_2010'."""
    pattern = re.compile(rf"^{re.escape(band_prefix)}_(\d{{4}})$")
    years = {}
    for index, name in enumerate(band_names, start=1):
        match = pattern.match(name)
        if match:
            years[int(match.group(1))] = index
    return years


def _resolve_band_targets(src, band_names, metrics, years):
    """{band index: [(column name, class value), ...]} for this raster."""
    targets = {}
    for band_prefix, column_prefix, class_values in metrics:
        band_years = _band_years(band_names, band_prefix)
        for year in years:
            band_index = band_years.get(year)
            if band_index is None:
                # Another raster has this year but this one doesn't; its
                # part of the area simply adds nothing for that year.
                logger.warning(
                    "%s has no band %s_%s; leaving it at 0 ha for this raster.",
                    src.name,
                    band_prefix,
                    year,
                )
                continue
            targets[band_index] = [
                (class_area_column(column_prefix, value, year), value)
                for value in class_values
            ]
    return targets


def resolve_metric_years(
    raster_paths, metrics, start_year=None, end_year=None, fallback_start_year=None
):
    """Years present in any raster, limited to [start_year, end_year]."""
    years = set()
    for raster_path in raster_paths:
        with rasterio.open(raster_path) as src:
            band_names = _band_names(src, metrics, fallback_start_year)
            for band_prefix, _, _ in metrics:
                years.update(_band_years(band_names, band_prefix))
    if start_year is not None:
        years = {y for y in years if y >= int(start_year)}
    if end_year is not None:
        years = {y for y in years if y <= int(end_year)}
    if not years:
        # Most likely the export lost its band names (bands named "Band 1"...).
        raise ValueError(
            "No yearly class bands found. Band descriptions must look like "
            f"'{metrics[0][0]}_<year>'. Rasters: {raster_paths}"
        )
    return sorted(years)


def _prepare_micro_watershed_masks(src, geometries, raster_bounds):
    """
    Precompute the pixel window, inside-polygon boolean mask, and inside-pixel
    area weights (ha) for every micro-watershed overlapping ``src``.

    Matches ``rasterio.mask.mask(..., crop=True, all_touched=False)`` pixel-for-pixel
    because ``rasterio.mask`` internally calls ``geometry_window`` + ``geometry_mask``
    with the same defaults. Doing this once per micro-watershed lets us read the
    enclosing tehsil window from the COG a single time instead of decompressing
    all 42 bands separately for each of ~150 neighbouring MWS polygons.
    """
    prepared = []
    for row_index, geom in enumerate(geometries):
        # Cheap bounds test first: skip empty micro-watersheds or ones outside this raster.
        if geom is None or geom.is_empty or not geom.intersects(raster_bounds):
            continue

        geom_mapping = [mapping(geom)]
        try:
            mws_window = geometry_window(src, geom_mapping, pad_x=0, pad_y=0)
        except WindowError:
            # Polygon bounding box falls completely outside the raster grid.
            continue

        height = int(mws_window.height)
        width = int(mws_window.width)
        if height <= 0 or width <= 0:
            continue

        mws_transform = src.window_transform(mws_window)
        # geometry_mask returns True OUTSIDE the polygon, so invert for inside pixels.
        inside_mask = ~geometry_mask(
            geom_mapping,
            out_shape=(height, width),
            transform=mws_transform,
            all_touched=False,
        )
        if not np.any(inside_mask):
            continue

        # Per-pixel area in ha (latitude-aware spherical strips for EPSG:4326).
        pixel_area_ha = (
            compute_pixel_area_grid(
                transform=mws_transform,
                height=height,
                width=width,
                crs=src.crs,
            )
            * 0.0001
        )
        prepared.append(
            (row_index, mws_window, inside_mask, pixel_area_ha[inside_mask])
        )
    return prepared


def _accumulate_band_class_areas(
    inside_pixels,
    inside_weights,
    chunk_bands,
    nodata,
    max_class,
    targets,
    column_index,
    totals_row,
):
    """
    Add per-class areas (ha) for one micro-watershed across ``chunk_bands`` into
    ``totals_row`` in place.

    ``inside_pixels`` has shape ``(len(chunk_bands), n_inside_pixels)`` and
    ``inside_weights`` has shape ``(n_inside_pixels,)``.
    """
    has_numeric_nodata = nodata is not None and not np.isnan(nodata)
    for position, band_index in enumerate(chunk_bands):
        raw = np.asarray(inside_pixels[position], dtype=np.float64)

        # Valid = finite and not equal to the raster's nodata sentinel.
        valid = np.isfinite(raw)
        if has_numeric_nodata:
            valid &= raw != nodata
        if not np.any(valid):
            continue

        # Sum pixel areas per integer class value in one pass (index = class value).
        values = np.rint(raw[valid]).astype(np.int64)
        in_range = (values >= 0) & (values <= max_class)
        if not np.any(in_range):
            continue

        class_area = np.bincount(
            values[in_range],
            weights=inside_weights[valid][in_range],
            minlength=max_class + 1,
        )
        for column_name, class_value in targets[band_index]:
            totals_row[column_index[column_name]] += class_area[class_value]


def _use_shared_tehsil_window(shared_window, prepared_micro_watersheds):
    """
    Decide whether reading the union bounding-box window is cheaper than
    per-micro-watershed reads.

    True for contiguous tehsils (where neighbouring MWS windows overlap heavily);
    False only for huge or widely scattered custom ROIs where the union bounding
    box would mostly read empty pixels between distant polygons.
    """
    shared_pixels = int(shared_window.height) * int(shared_window.width)
    if shared_pixels <= 0 or shared_pixels > MAX_SHARED_WINDOW_PIXELS:
        return False
    sum_mws_pixels = sum(
        int(win.height) * int(win.width) for _, win, _, _ in prepared_micro_watersheds
    )
    # Sparse guard: if the union window is > 4M px and more than 4x larger than
    # the sum of individual MWS windows, per-polygon reads do less I/O.
    if shared_pixels > 4_000_000 and shared_pixels > (sum_mws_pixels * 4):
        return False
    return True


def compute_yearly_class_areas_for_micro_watersheds(
    micro_watersheds_gdf,
    raster_paths,
    metrics=RESISTANCE_RESILIENCE_METRICS,
    start_year=None,
    end_year=None,
    fallback_start_year=None,
):
    """
    Area (ha) of each class for each year inside each micro-watershed.

    Normally one pan-India raster. If several rasters are given (e.g. tiles
    that don't overlap), their areas are summed.
    Unscored pixels may be nodata or 0: only the listed classes are counted,
    and none of them is 0.
    fallback_start_year: first year of a raster that has no band names.
    """
    if micro_watersheds_gdf.crs is None:
        raise ValueError("Micro-watershed CRS is missing; cannot align with raster.")
    for raster_path in raster_paths:
        ensure_file_exists(raster_path, "Hazard class raster")

    # Build the full, fixed list of output columns up front so every
    # micro-watershed gets every column (0 ha where nothing was found).
    years = resolve_metric_years(
        raster_paths, metrics, start_year, end_year, fallback_start_year
    )
    columns = [
        class_area_column(column_prefix, value, year)
        for band_prefix, column_prefix, class_values in metrics
        for year in years
        for value in class_values
    ]
    column_index = {name: i for i, name in enumerate(columns)}
    totals = np.zeros((len(micro_watersheds_gdf), len(columns)), dtype=np.float64)
    max_class = max(max(class_values) for _, _, class_values in metrics)

    for raster_path in raster_paths:
        with rasterio.open(raster_path) as src:
            # Map this raster's band indexes to the columns they feed.
            band_names = _band_names(src, metrics, fallback_start_year)
            targets = _resolve_band_targets(src, band_names, metrics, years)
            if not targets:
                continue
            band_indexes = sorted(targets)
            nodata = src.nodata
            raster_bounds = box(*src.bounds)

            # Micro-watersheds must be in the raster CRS for masking.
            working_gdf = micro_watersheds_gdf
            if src.crs and working_gdf.crs != src.crs:
                working_gdf = working_gdf.to_crs(src.crs)

            # Precompute each micro-watershed's pixel window, polygon mask, and pixel areas.
            prepared = _prepare_micro_watershed_masks(
                src, working_gdf.geometry, raster_bounds
            )
            if not prepared:
                continue

            shared_window = union_windows([win for _, win, _, _ in prepared])
            if _use_shared_tehsil_window(shared_window, prepared):
                # Fast path for tehsils: read the enclosing tehsil window once
                # (or in bounded-RAM band chunks for unusually large tehsils)
                # so overlapping COG tiles are decompressed once instead of ~150x.
                shared_pixels = int(shared_window.height) * int(shared_window.width)
                band_chunk_size = max(1, MAX_SHARED_WINDOW_VALUES // shared_pixels)
                base_row = int(shared_window.row_off)
                base_col = int(shared_window.col_off)

                for start in range(0, len(band_indexes), band_chunk_size):
                    chunk_bands = band_indexes[start : start + band_chunk_size]
                    shared_cube = src.read(indexes=chunk_bands, window=shared_window)

                    for (
                        row_index,
                        mws_window,
                        inside_mask,
                        inside_weights,
                    ) in prepared:
                        row_start = int(mws_window.row_off) - base_row
                        row_stop = row_start + int(mws_window.height)
                        col_start = int(mws_window.col_off) - base_col
                        col_stop = col_start + int(mws_window.width)

                        mws_slice = shared_cube[
                            :, row_start:row_stop, col_start:col_stop
                        ]
                        _accumulate_band_class_areas(
                            inside_pixels=mws_slice[:, inside_mask],
                            inside_weights=inside_weights,
                            chunk_bands=chunk_bands,
                            nodata=nodata,
                            max_class=max_class,
                            targets=targets,
                            column_index=column_index,
                            totals_row=totals[row_index],
                        )
            else:
                # Fallback for oversized or widely scattered custom ROIs: read
                # each micro-watershed's own bounding-box window directly.
                for count, (
                    row_index,
                    mws_window,
                    inside_mask,
                    inside_weights,
                ) in enumerate(prepared, start=1):
                    mws_cube = src.read(indexes=band_indexes, window=mws_window)
                    _accumulate_band_class_areas(
                        inside_pixels=mws_cube[:, inside_mask],
                        inside_weights=inside_weights,
                        chunk_bands=band_indexes,
                        nodata=nodata,
                        max_class=max_class,
                        targets=targets,
                        column_index=column_index,
                        totals_row=totals[row_index],
                    )
                    if count % 200 == 0:
                        logger.info(
                            "Class areas: %d/%d micro-watersheds from %s",
                            count,
                            len(prepared),
                            Path(raster_path).name,
                        )

            logger.info(
                "Class areas: completed %d/%d overlapping micro-watersheds from %s",
                len(prepared),
                len(working_gdf),
                Path(raster_path).name,
            )

    # Attach all columns to the original micro-watersheds in one join (original
    # CRS kept) while dropping pre-existing metric columns and redundant
    # basin / sub-basin / watershed / stroke metadata fields.
    values = pd.DataFrame(
        np.round(totals, 4), columns=columns, index=micro_watersheds_gdf.index
    )
    drop_columns = [
        c
        for c in micro_watersheds_gdf.columns
        if c in column_index or str(c).lower() in EXCLUDED_MWS_COLUMNS
    ]
    result = micro_watersheds_gdf.drop(columns=drop_columns).join(values)
    return result
