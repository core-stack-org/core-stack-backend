"""
Yearly class-area time series for hazard resistance / resilience rasters.

Shared by every hazard pipeline (drought, rainfall, high wind, forest fire).
All of them export the same band layout from GEE: one band per year named
``resistance_class_<year>`` and ``resilience_class_<year>``. This module reads
the hazard's pan-India GeoTIFF of those class bands and, for each watershed,
adds up the area (ha) of every class in every year.

This module has no Django / GEE imports on purpose, so it can be tested on its
own. The Celery side lives in hazard_rt_re_vector_local.py.
"""

import logging
import re
from pathlib import Path

import numpy as np
import pandas as pd
import rasterio
from rasterio.mask import mask
from shapely.geometry import box, mapping

from computing.local_compute_helper import (
    compute_pixel_area_grid,
    ensure_file_exists,
)

logger = logging.getLogger(__name__)

# Each entry: (band prefix in the GEE export, output column prefix, classes to report).
#
# Resistance class, from Ye / Yn (event-year kNDVI / normal-year kNDVI):
#   1: < 0.95   2: 0.95-1   3: 1-1.05   4: >= 1.05
# Resilience class, only for deep drops (Ye / Yn < 0.95), from Ye+1 / Yn:
#   1: still < 0.95 and not recovering   2: still < 0.95 but recovering
#   3: 0.95-1   4: 1-1.05   5: >= 1.05
# Resilience class 0 means "not computed" (no deep drop), so it is not reported.
RESISTANCE_RESILIENCE_METRICS = (
    ("resistance_class", "resistance_c", (1, 2, 3, 4)),
    ("resilience_class", "resilience_c", (1, 2, 3, 4, 5)),
)


def class_area_column(column_prefix, class_value, year):
    # e.g. ("resistance_c", 2, 2010) -> "resistance_c2_2010"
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
    names = interleaved_band_names(src.count, metrics, int(fallback_start_year))
    logger.warning(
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


def compute_yearly_class_areas_for_watersheds(
    watersheds_gdf,
    raster_paths,
    metrics=RESISTANCE_RESILIENCE_METRICS,
    start_year=None,
    end_year=None,
    fallback_start_year=None,
):
    """
    Area (ha) of each class for each year inside each watershed.

    Normally one pan-India raster. If several rasters are given (e.g. tiles
    that don't overlap), their areas are summed.
    Unscored pixels may be nodata or 0: only the listed classes are counted,
    and none of them is 0.
    fallback_start_year: first year of a raster that has no band names.
    """
    if watersheds_gdf.crs is None:
        raise ValueError("Watershed CRS is missing; cannot align with raster.")
    for raster_path in raster_paths:
        ensure_file_exists(raster_path, "Hazard class raster")

    # Build the full, fixed list of output columns up front so every
    # watershed gets every column (0 ha where nothing was found).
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
    totals = np.zeros((len(watersheds_gdf), len(columns)), dtype=np.float64)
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

            # Watersheds must be in the raster CRS for masking.
            working_gdf = watersheds_gdf
            if src.crs and working_gdf.crs != src.crs:
                working_gdf = working_gdf.to_crs(src.crs)

            total = len(working_gdf)
            for row_index, geom in enumerate(working_gdf.geometry):
                # Cheap bounds test first: skip watersheds outside this raster.
                if geom is None or geom.is_empty or not geom.intersects(raster_bounds):
                    continue

                # Read all needed year bands for this watershed in one go.
                # filled=False keeps the outside-polygon / nodata mask.
                try:
                    clipped, clipped_transform = mask(
                        src,
                        [mapping(geom)],
                        crop=True,
                        filled=False,
                        indexes=band_indexes,
                    )
                except ValueError:
                    # Polygon doesn't overlap the raster's pixels.
                    continue
                if clipped.size == 0:
                    continue

                # Per-pixel area in ha (latitude-aware for EPSG:4326).
                pixel_area_ha = (
                    compute_pixel_area_grid(
                        transform=clipped_transform,
                        height=clipped.shape[1],
                        width=clipped.shape[2],
                        crs=src.crs,
                    )
                    * 0.0001
                )

                for position, band_index in enumerate(band_indexes):
                    data = clipped[position]
                    raw = np.asarray(data, dtype=np.float64)

                    # Valid = inside the polygon, finite, and not nodata.
                    valid = (~np.ma.getmaskarray(data)) & np.isfinite(raw)
                    if nodata is not None and not np.isnan(nodata):
                        valid &= raw != nodata

                    # Area per class value in one pass (index = class value).
                    values = np.rint(raw[valid]).astype(np.int64)
                    in_range = (values >= 0) & (values <= max_class)
                    class_area = np.bincount(
                        values[in_range],
                        weights=pixel_area_ha[valid][in_range],
                        minlength=max_class + 1,
                    )
                    for column_name, class_value in targets[band_index]:
                        totals[row_index, column_index[column_name]] += class_area[
                            class_value
                        ]

                if (row_index + 1) % 200 == 0 or (row_index + 1) == total:
                    logger.info(
                        "Class areas: %d/%d watersheds from %s",
                        row_index + 1,
                        total,
                        Path(raster_path).name,
                    )

    # Attach all columns to the original watersheds in one join (original CRS
    # kept); adding ~200 columns one by one fragments the frame.
    values = pd.DataFrame(
        np.round(totals, 4), columns=columns, index=watersheds_gdf.index
    )
    result = watersheds_gdf.drop(
        columns=[c for c in columns if c in watersheds_gdf.columns]
    ).join(values)
    return result
