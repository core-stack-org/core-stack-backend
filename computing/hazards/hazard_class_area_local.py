"""
Yearly class-area time series for hazard resistance / resilience rasters.

Shared by every hazard pipeline (drought, rainfall, high wind, forest fire).
All of them export the same band layout from GEE: one band per year named
``resistance_class_<year>`` and ``resilience_class_<year>``. This module reads
the AEZ-wide GeoTIFF exported from that GEE asset and, for each watershed,
adds up the area (ha) of every class in every year.

This module has no Django / GEE imports on purpose, so it can be tested on its
own. The Celery side lives in hazard_rt_re_vector_local.py.
"""

import logging
import re
from pathlib import Path

import numpy as np
import rasterio
from rasterio.mask import mask
from shapely.geometry import box, mapping

from computing.local_compute_helper import (
    AEZ_VECTOR_PATH,
    compute_pixel_area_grid,
    ensure_file_exists,
    get_union_geometry,
    read_validated_vector_file,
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

# A tehsil can touch an AEZ only by a thin sliver because the AEZ and tehsil
# boundaries don't line up exactly. If such an AEZ covers less than this share
# of the tehsil and its raster isn't on disk, skip it instead of failing.
MIN_AEZ_OVERLAP_SHARE = 0.01


def class_area_column(column_prefix, class_value, year):
    # e.g. ("resistance_c", 2, 2010) -> "resistance_c2_2010"
    return f"{column_prefix}{class_value}_{year}"


def resolve_intersecting_aez_codes(roi_gdf, aez_vector_path=AEZ_VECTOR_PATH):
    """Returns {aez_code: share of ROI area} for every AEZ touching the ROI."""
    ensure_file_exists(aez_vector_path, "AEZ vector")
    aez_gdf = read_validated_vector_file(
        aez_vector_path, f"AEZ vector has no valid geometries: {aez_vector_path}"
    )
    if roi_gdf.crs is None:
        raise ValueError("ROI CRS is missing; cannot resolve AEZ.")

    # Use an equal-area CRS so the overlap shares are real area shares.
    roi_union = get_union_geometry(roi_gdf.to_crs("EPSG:6933"))
    aez_gdf = aez_gdf.to_crs("EPSG:6933")
    hits = aez_gdf.loc[aez_gdf.intersects(roi_union)].copy()
    if hits.empty:
        raise ValueError("No AEZ polygon intersects the ROI.")

    # One AEZ code can have several polygons, so sum the overlap per code.
    hits["overlap"] = hits.geometry.intersection(roi_union).area
    shares = hits.groupby(hits["ae_regcode"].astype(int))["overlap"].sum()
    return (shares / roi_union.area).to_dict()


def resolve_aez_raster_paths(
    roi_gdf,
    raster_dir,
    filename_template,
    aez_vector_path=AEZ_VECTOR_PATH,
    min_overlap_share=MIN_AEZ_OVERLAP_SHARE,
):
    """
    Picks the AEZ rasters the ROI needs, largest overlap first.

    filename_template must contain "{aez}", e.g. "Rain_Metrics_{aez}.tif".
    A missing raster is an error unless that AEZ only covers a sliver
    (< min_overlap_share) of the ROI.
    """
    shares = resolve_intersecting_aez_codes(roi_gdf, aez_vector_path)
    raster_paths, missing = [], []
    for aez_code, share in sorted(shares.items(), key=lambda kv: -kv[1]):
        path = Path(raster_dir) / filename_template.format(aez=aez_code)
        if path.exists():
            raster_paths.append(str(path))
        elif share >= min_overlap_share:
            # A real part of the tehsil would be left out: fail loudly.
            missing.append((aez_code, round(share * 100, 2), str(path)))
        else:
            # Boundary sliver: safe to skip, but say so.
            logger.warning(
                "Skipping AEZ %s raster (covers %.3f%% of ROI, not found): %s",
                aez_code,
                share * 100,
                path,
            )

    if missing:
        raise FileNotFoundError(
            "AEZ rasters needed for this ROI are missing "
            f"(aez, % of ROI, expected path): {missing}"
        )
    if not raster_paths:
        raise FileNotFoundError(f"No AEZ raster found for this ROI in {raster_dir}.")
    return raster_paths


def _band_years(src, band_prefix):
    """{year: band index} from band descriptions like '<prefix>_2010'."""
    # GEE keeps band names as GeoTIFF band descriptions on export, so years
    # are read from the names rather than assumed from band order.
    pattern = re.compile(rf"^{re.escape(band_prefix)}_(\d{{4}})$")
    years = {}
    for index, description in enumerate(src.descriptions, start=1):
        match = pattern.match((description or "").strip())
        if match:
            years[int(match.group(1))] = index
    return years


def _resolve_band_targets(src, metrics, years):
    """{band index: [(column name, class value), ...]} for this raster."""
    targets = {}
    for band_prefix, column_prefix, class_values in metrics:
        band_years = _band_years(src, band_prefix)
        for year in years:
            band_index = band_years.get(year)
            if band_index is None:
                # Another AEZ raster has this year but this one doesn't; its
                # part of the tehsil simply adds nothing for that year.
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


def resolve_metric_years(raster_paths, metrics, start_year=None, end_year=None):
    """Years present in any raster, limited to [start_year, end_year]."""
    years = set()
    for raster_path in raster_paths:
        with rasterio.open(raster_path) as src:
            for band_prefix, _, _ in metrics:
                years.update(_band_years(src, band_prefix))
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
):
    """
    Area (ha) of each class for each year inside each watershed.

    Areas from several rasters (a tehsil spanning AEZs) are summed; the AEZ
    rasters are clipped to their own AEZ, so they don't overlap.
    Unscored pixels must be nodata in the raster; they add no area.
    """
    if watersheds_gdf.crs is None:
        raise ValueError("Watershed CRS is missing; cannot align with raster.")
    for raster_path in raster_paths:
        ensure_file_exists(raster_path, "Hazard class raster")

    # Build the full, fixed list of output columns up front so every
    # watershed gets every column (0 ha where nothing was found).
    years = resolve_metric_years(raster_paths, metrics, start_year, end_year)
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
            targets = _resolve_band_targets(src, metrics, years)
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
                # Cheap bounds test first: most watersheds of a multi-AEZ
                # tehsil fall in only one of the AEZ rasters.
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

    # Attach the columns to the original watersheds (original CRS kept).
    result = watersheds_gdf.copy()
    for name, i in column_index.items():
        result[name] = np.round(totals[:, i], 4)
    return result
