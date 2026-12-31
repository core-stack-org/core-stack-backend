"""Which raw land-cover values count as which class, and the kharif and valid counts of a pixel (primer 2.7).

cropland.lulc_classes(values) -> uint8: classes 1-12 as they are, plantation (13) counted as trees (6), everything else (0,
negatives, 14 and above, NaN, 255) as 0; float rasters are rounded first. oracle.lulc_class is the one-value restatement.
cropland.kharif_and_valid(counts) -> (kharif, valid): counts (13, ...) cells of each class (index 0 unused);
kharif = classes 8 + 10 + 11, valid = classes 1..12 (as int64, so the sums cannot overflow the uint16 counts).
Start from: S.RAW_LULC, S.RAW_LULC_FLOAT, S.cell_counts().
"""
import numpy as np
from hypothesis import given, strategies as st

from computing.drought.local import cropland
from computing.drought.local.properties.area_sown import oracle, strategies as S


@given(ints=st.lists(st.one_of(S.RAW_LULC, st.integers(-1000, 70000)), min_size=1, max_size=20), floats=st.lists(S.RAW_LULC_FLOAT, min_size=1, max_size=20))
def test_LC1_lulc_classes_match_the_oracle(ints, floats):
    """LC1. lulc_classes equals [oracle.lulc_class(v) ...] for an int array and for a float array (floats are rounded first, NaN is
    class 0). It also covers: values outside 1-13 (0, negatives, 14-255, larger) give 0 and never an error; the result is a uint8
    within 0..12 of the same shape (try 1-D and 2-D); and applying it twice changes nothing."""
    for values, kind in ((np.array(ints, dtype=np.int64), int), (np.array(floats, dtype=np.float64), float)):
        got = cropland.lulc_classes(values)
        assert got.tolist() == [oracle.lulc_class(kind(v)) for v in values.tolist()]
        assert got.dtype == np.uint8 and got.shape == values.shape and got.max() <= 12
        grid = values.reshape(-1, 1)
        assert cropland.lulc_classes(grid).shape == grid.shape
        assert cropland.lulc_classes(got).tolist() == got.tolist()


def test_LC2_rounding_and_plantation_examples():
    """LC2. Pinned: 7.4 -> 7, 7.6 -> 8, 7.5 -> 8, 12.5 -> 12 (half to even), 13.4 -> 13 -> 6 (tree), NaN -> 0; 13 -> 6 and every other
    value 1-12 unchanged (no kharif class is created from another one)."""
    floats = [7.4, 7.5, 7.6, 12.4, 12.5, 12.6, 13.4, 13.5, 0.5, 6.5, float("nan")]
    assert cropland.lulc_classes(np.array(floats)).tolist() == [7, 8, 8, 12, 12, 6, 6, 0, 0, 6, 0]
    whole = np.arange(-2, 20)
    expected = [c if 1 <= c <= 12 else 6 if c == 13 else 0 for c in whole.tolist()]
    assert cropland.lulc_classes(whole).tolist() == expected


@given(counts=S.cell_counts(max_cells=60000), noise=st.integers(0, 60000))
def test_KV1_kharif_and_valid_match_the_oracle(counts, noise):
    """KV1. kharif_and_valid(counts) equals oracle.kharif_and_valid of each pixel's counts: valid = rows 1..12, kharif = rows 8 + 10
    + 11. The counts go to 60000 per class, so sums pass 65535 without wrapping (they are int64); and cells put in row 0 (the
    'unused' class) change nothing. kharif <= valid follows."""
    kharif, valid = cropland.kharif_and_valid(counts)
    assert kharif.dtype == valid.dtype == np.int64 and (kharif <= valid).all()
    noisy = counts.copy()
    noisy[0] = noise
    for p in range(counts.shape[1]):
        want = oracle.kharif_and_valid({c: int(counts[c, p]) for c in range(1, 13)})
        assert (int(kharif[p]), int(valid[p])) == want
    again_kharif, again_valid = cropland.kharif_and_valid(noisy)
    assert again_kharif.tolist() == kharif.tolist() and again_valid.tolist() == valid.tolist()
