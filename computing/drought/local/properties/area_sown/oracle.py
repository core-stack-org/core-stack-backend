"""Restatements for the area-sown properties, written from the primer (section 2.7), not from the code. Fractions, so a
rule is decided exactly; NaN stands for 'undefined'."""
import math
from fractions import Fraction

import numpy as np

from computing.drought.local.properties.reference import lulc_class  # noqa: F401  (raw value -> class 0..12)

KHARIF = (8, 10, 11)
OTHER = tuple(c for c in range(1, 13) if c not in KHARIF)
UINT16_NODATA = 65535
EARTH_RADIUS = 6371007.181


def area_sown(kharif, valid, normal):
    """This season's kharif share (kharif / valid cells) as a percent of the normal share; NaN when there are no valid
    cells, or the normal is missing or not above 0. A Fraction otherwise."""
    if valid is None or valid <= 0 or normal is None or math.isnan(normal) or normal <= 0:
        return math.nan
    return Fraction(int(kharif), int(valid)) / Fraction(normal) * 100


def kharif_and_valid(counts):
    """counts: {class: cells}. Valid cells are those of class 1..12; kharif cells those of classes 8, 10, 11."""
    return sum(counts.get(c, 0) for c in KHARIF), sum(counts.get(c, 0) for c in range(1, 13))


def cropland_normal(mean_shares):
    """mean_shares: {class: share}, classes 1..12. Returns (kharif share, is cropland, top other class, its share):
    the largest class outside 8, 10, 11 (the lowest class number on a tie); cropland where kharif is above 0 and at
    least that largest share."""
    kharif = sum(mean_shares.get(c, 0) for c in KHARIF)
    top = max(OTHER, key=lambda c: (mean_shares.get(c, 0), -c))
    top_share = mean_shares.get(top, 0)
    return kharif, bool(kharif > 0 and kharif >= top_share), top, top_share


def stored_uint16(value, scale=1.0):
    """What the layer holds after _uint16: scaled, rounded half to even, within 0..65534; 65535 for a missing value."""
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return UINT16_NODATA
    return int(min(max(round(float(value) * scale), 0), UINT16_NODATA - 1))


def pixel_counts(classes, lulc_transform, grid_transform, window):
    """Counts (13, rows, cols) of each class in each 500 m pixel of window, cell by cell: the pixel containing the centre
    of the 10 m cell, found by sending the centre through the sinusoidal projection. Index 0 stays 0."""
    counts = np.zeros((13, window.height, window.width), dtype=np.int64)
    for r in range(classes.shape[0]):
        for c in range(classes.shape[1]):
            cls = lulc_class(float(classes[r, c]))
            if cls == 0:
                continue
            lon = lulc_transform.c + (c + 0.5) * lulc_transform.a
            lat = lulc_transform.f + (r + 0.5) * lulc_transform.e
            x = EARTH_RADIUS * math.radians(lon) * math.cos(math.radians(lat))
            y = EARTH_RADIUS * math.radians(lat)
            col = math.floor((x - grid_transform.c) / grid_transform.a) - window.col_off
            row = math.floor((y - grid_transform.f) / grid_transform.e) - window.row_off
            if 0 <= row < window.height and 0 <= col < window.width:
                counts[cls, row, col] += 1
    return counts
