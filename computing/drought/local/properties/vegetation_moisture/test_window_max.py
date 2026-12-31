"""The highest clear value of a window (primer 2.5).

vegetation.window_max(values, clear) -> (value, fallback). values: a list of per-image arrays (NaN = no value); clear: matching
booleans. The value is the highest CLEAR value; if no image is clear, the highest of all values with fallback True; no values
at all gives NaN and no fallback. oracle.window_max is the one-pixel restatement.
Start from: S.image_sets() gives (values (images, pixels), clear (images, pixels)); pass list(values), list(clear).

A question for the maintainers, not a test: block_window_max takes the fallback flag from the NDVI call and discards the one
from the NDWI call (`ndwi, _ = window_max(...)`), and the layer reports the NDVI's. A pixel whose only clear image has a valid
NDWI but no valid NDVI shows fallback for NDVI and none for NDWI, while season_vci may keep the NDWI-based VCI. Is the flag meant
to describe NDVI only?
"""
import numpy as np
from hypothesis import given

from computing.drought.local import vegetation
from computing.drought.local.properties.vegetation_moisture import oracle, strategies as S


@given(case=S.image_sets())
def test_WM1_value_and_flag_match_the_oracle(case):
    """WM1. For each pixel's column: (value, fallback) equals oracle.window_max. The exact comparison also gives: the order of
    the images does not matter; a not-clear image cannot change a pixel that has a clear value; the fallback flag is set exactly
    when nothing is clear but something has a value; the value is NaN exactly when there is no value at all; the result is one
    of the inputs and the highest of its group; NaN values are left out (a NaN clear image does not make a pixel clear); adding
    a clear image never lowers the result."""
    values, clear = case
    got, fallback = vegetation.window_max(list(values), list(clear))
    for p in range(values.shape[1]):
        want, want_fallback = oracle.window_max(values[:, p].tolist(), clear[:, p].tolist())
        assert (np.isnan(got[p]) and np.isnan(want)) or got[p] == want, p
        assert bool(fallback[p]) == want_fallback, p
