"""Restatements for the VCI and MAI properties, written from the primer (sections 2.5 and 2.6), not from the code.

The one-pixel versions of NDVI/NDWI, the cloud mask, the window maximum, VCI and MAI are already in reference.py and are
re-exported here, so a test needs one import. Added here: the season's lower-of-two VCI, and the whole-number storage.
"""
import math

import numpy as np

from computing.drought.local.properties.reference import is_clear, mai, normalized_difference, vci, window_max  # noqa: F401

NODATA_REFLECTANCE = -28672
STATE_NODATA = 65535
VALID_MAX = 32700          # raw ET/PET above this are NASA's land-cover codes
ET_SCALE = 0.1             # raw value x 0.1 = mm per 8 days
VCI_SEVERE_BELOW, VCI_MODERATE_BELOW = 40, 60
MAI_SEVERE_UP_TO, MAI_MODERATE_UP_TO = 50, 75


def season_vci(ndvi_value, ndvi_history, ndwi_value, ndwi_history):
    """The season's VCI for a window: the lower of the NDVI-VCI and the NDWI-VCI; missing only if both are missing.
    Each history includes the season's own value (2000 .. season)."""
    a, b = vci(ndvi_value, ndvi_history), vci(ndwi_value, ndwi_history)
    if math.isnan(a):
        return b
    if math.isnan(b):
        return a
    return min(a, b)


def stored_whole_number(value, scale=1.0):
    """What a layer holds after being stored as a 16-bit whole number: scaled, rounded half to even, within -32767..32767;
    -32768 for a missing value."""
    if value is None or math.isnan(value):
        return -32768
    return int(min(max(np.rint(value * scale), -32767), 32767))
