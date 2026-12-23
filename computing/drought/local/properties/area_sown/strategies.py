"""Hypothesis generators for the area-sown properties. Cell counts are whole numbers, valid cells are 0 or a power of two
or a round number, normals are 0, missing, a multiple of 1/16, or the season's own share, so the places a rule changes
(a normal of 0, no valid cells, no kharif cell, share equal to the normal) all come up often."""
import numpy as np
from hypothesis import strategies as st
from hypothesis.extra.numpy import arrays

NAN = float("nan")

VALID_CELLS = st.sampled_from([0, 1, 2, 4, 8, 100, 1024, 2048])
NORMALS = [2 ** -14, 0.0625, 0.25, 0.5, 0.75, 1.0]                       # positive, exact in binary


@st.composite
def sown_cases(draw, max_pixels=6):
    """(kharif, valid, normal): int64, int64, float64 arrays over pixels, kharif <= valid. The normal is 0 (about one pixel in
    five), missing (one in ten), the pixel's own share this season (one in five, where that is above 0), or positive."""
    n = draw(st.integers(1, max_pixels))
    valid = draw(arrays(np.int64, (n,), elements=VALID_CELLS))
    kharif = np.array([draw(st.integers(0, int(v))) for v in valid], dtype=np.int64)
    normal = []
    for k, v in zip(kharif, valid):
        kind = draw(st.integers(0, 9))
        if kind < 2:
            normal.append(0.0)
        elif kind == 2:
            normal.append(NAN)
        elif kind < 5 and v > 0 and k > 0:
            normal.append(float(k) / float(v))
        else:
            normal.append(draw(st.sampled_from(NORMALS)))
    return kharif, valid, np.array(normal)


# ---- land cover --------------------------------------------------------------------------------------------------------
RAW_LULC = st.one_of(st.integers(-3, 20), st.sampled_from([255, 65535]))
RAW_LULC_FLOAT = st.one_of(st.integers(-3, 20).map(float), st.sampled_from([0.5, 7.4, 7.5, 7.6, 12.5, 13.4, NAN, 255.0]))


@st.composite
def cell_counts(draw, max_pixels=4, max_cells=60):
    """counts (13, pixels) uint16 with index 0 unused (0), as count_block gives: cells of each class in each pixel."""
    pixels = draw(st.integers(1, max_pixels))
    counts = draw(arrays(np.uint16, (13, pixels), elements=st.integers(0, max_cells)))
    counts[0] = 0
    return counts


@st.composite
def mean_shares(draw, max_pixels=4):
    """(13, pixels) float64 average shares of the classes over the normal years, multiples of 1/32, small so that ties
    between classes come up; index 0 is 0."""
    pixels = draw(st.integers(1, max_pixels))
    shares = draw(arrays(np.float64, (13, pixels), elements=st.integers(0, 6).map(lambda n: n / 32)))
    shares[0] = 0
    return shares


# ---- stored values -----------------------------------------------------------------------------------------------------
SOWN_VALUES = st.one_of(st.floats(0, 300), st.sampled_from([0.5, 1.5, 2.5, 74.5, 75.5, 84.5, 65534.4, 65535.0, 1e9, -3.0, NAN]))
YEARS = st.integers(2017, 2024)
