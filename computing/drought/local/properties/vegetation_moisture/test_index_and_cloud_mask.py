"""NDVI/NDWI and the cloud mask (primer 2.5).

vegetation.normalized_difference(a, b) = (a - b) / (a + b) of scaled reflectance; NaN where either is no-data (-28672) or the
sum is 0. NDVI = nd(NIR b02, red b01); NDWI = nd(NIR b02, SWIR b06).
vegetation.clear_mask(state): clear when the cloud state (bits 0-1) is 0 or 3, no shadow (bit 2), no internal cloud flag
(bit 10), and the state is not 65535 (no data).
Start from: S.REFLECTANCE, S.REFLECTANCE_OR_NODATA, S.STATE; oracle.normalized_difference, oracle.is_clear.
"""
import numpy as np
import pytest
from hypothesis import example, given, strategies as st

from computing.drought.local import vegetation
from computing.drought.local.properties.vegetation_moisture import oracle, strategies as S


# A written example, to set the pattern: exhaustive instead of random, since there are only 65,536 possible states.
def test_CM1_cloud_mask_matches_every_possible_state():
    """CM1. All 65,536 StateQA values: clear_mask equals oracle.is_clear. Because it is exhaustive it also gives: a shadow or
    an internal cloud flag always makes a pixel not clear; cloud states 0 and 3 are clear and 1 and 2 are not; only bits 0, 1,
    2 and 10 matter."""
    states = np.arange(65536, dtype=np.int64)
    assert vegetation.clear_mask(states).tolist() == [oracle.is_clear(int(s)) for s in states]


@pytest.mark.parametrize("dtype", [np.uint16, np.int32, np.int64])
def test_CM5_shape_dtype_and_named_states(dtype):
    """CM5. Any array shape (0-d, 1-D, 2-D) and integer dtype comes back as a boolean array of the same shape. Pinned, by name:
    0 and 3 are clear; 1 (cloudy), 2 (mixed), 4 (shadow), 1024 (internal cloud) and 65535 (no data) are not. (CM1 already covers
    every value; this is the readable list, and the only check of shapes and dtypes. Note 65535 has its own bit 2 set, so the
    explicit no-data test in clear_mask is redundant.)"""
    for shape in [(), (5,), (3, 4)]:
        states = np.zeros(shape, dtype=dtype)
        got = np.asarray(vegetation.clear_mask(states))
        assert got.dtype == np.bool_ and got.shape == shape
    named = {0: True, 3: True, 1: False, 2: False, 4: False, 1024: False, 65535: False}
    got = vegetation.clear_mask(np.array(list(named), dtype=dtype))
    assert got.tolist() == list(named.values())


@given(pairs=st.lists(st.tuples(S.REFLECTANCE_OR_NODATA, S.REFLECTANCE_OR_NODATA), min_size=1, max_size=10))
@example(pairs=[(-28672, 5), (5, -28672), (5, -5), (0, 0)])
def test_ND1_the_index_matches_the_formula(pairs):
    """ND1. normalized_difference(a, b) equals oracle.normalized_difference element by element (approx, float32). Pinned as
    @example: -28672 in either position gives NaN; a + b == 0 (5 and -5, 0 and 0) gives NaN and not an infinity. The exact formula
    also gives: swapping the bands flips the sign, the index lies in -1..1 for non-negative reflectance, it does not depend on the
    scale of the reflectance, and more NIR never lowers it; the order (NIR first, in both NDVI and NDWI) is checked in BW1."""
    a = np.array([p[0] for p in pairs])
    b = np.array([p[1] for p in pairs])
    got = vegetation.normalized_difference(a, b)
    for g, (x, y) in zip(got.tolist(), pairs):
        want = oracle.normalized_difference(x, y)
        assert (np.isnan(g) and np.isnan(want)) or g == pytest.approx(want, rel=1e-6, abs=1e-7), (x, y)
        assert not np.isinf(g)
