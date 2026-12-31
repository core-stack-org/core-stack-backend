"""Hypothesis generators for the micro-watershed properties. Layouts of watersheds are rectangles with edges a quarter pixel
from the pixel centres, so no centre is ever on an edge; rain and indicator values are whole numbers that make the lines (half
of the normal, -60 %, the class limits) exact."""
import numpy as np
from hypothesis import strategies as st
from hypothesis.extra.numpy import arrays

NAN = float("nan")
SIZE = 24
WINDOWS = 22

# ---- watersheds ---------------------------------------------------------------------------------------------------------


@st.composite
def layouts(draw, max_watersheds=4):
    """{uid: corners (pixel units)}: disjoint rectangles, side by side in column strips of the 24 x 24 block, with edges at a quarter
    or three quarters of a pixel. Some are thin enough to hold no pixel centre (so they get the 'touched' fallback)."""
    n = draw(st.integers(1, max_watersheds))
    cuts = sorted(draw(st.lists(st.integers(1, SIZE - 1), min_size=n - 1, max_size=n - 1, unique=True))) if n > 1 else []
    edges = [0] + cuts + [SIZE]
    out = {}
    for i in range(n):
        left = edges[i] + draw(st.sampled_from([0.25, 0.75]))
        right = edges[i + 1] - draw(st.sampled_from([0.25, 0.75]))
        top = draw(st.integers(0, SIZE - 1)) + draw(st.sampled_from([0.25, 0.75]))
        bottom = draw(st.integers(0, SIZE - 1)) + draw(st.sampled_from([0.25, 0.75]))
        top, bottom = min(top, bottom), max(top, bottom)
        if right <= left or bottom <= top:
            continue
        out[f"ws{i}"] = [(left, top), (right, top), (right, bottom), (left, bottom), (left, top)]
    return out if out else {"ws0": [(0.25, 0.25), (3.75, 0.25), (3.75, 3.75), (0.25, 3.75), (0.25, 0.25)]}


@st.composite
def overlapping_pair(draw):
    """Two rectangles that overlap (they should not, in real data; for the finding PX7)."""
    c0, r0 = draw(st.integers(0, 8)), draw(st.integers(0, 8))
    a = [(c0 + 0.25, r0 + 0.25), (c0 + 8.75, r0 + 0.25), (c0 + 8.75, r0 + 8.75), (c0 + 0.25, r0 + 8.75), (c0 + 0.25, r0 + 0.25)]
    shift = draw(st.integers(2, 5))
    b = [(x + shift, y + shift) for x, y in a]
    return {"first": a, "second": b}


# ---- groups, values and weights (the building blocks) ---------------------------------------------------------------------
VALUE = st.one_of(st.integers(-50, 150).map(float), st.just(NAN))


@st.composite
def grouped_values(draw, max_items=12, max_groups=4):
    """(groups (items,) ints, values (items,) floats with NaN, weights (items,) whole numbers >= 1, n groups)."""
    n = draw(st.integers(1, max_groups))
    items = draw(st.integers(0, max_items))
    groups = np.array(draw(st.lists(st.integers(0, n - 1), min_size=items, max_size=items)), dtype=np.int64)
    values = np.array(draw(st.lists(VALUE, min_size=items, max_size=items)), dtype=np.float64)
    weights = np.array(draw(st.lists(st.integers(1, 6), min_size=items, max_size=items)), dtype=np.float64)
    return groups, values, weights, n


# ---- rain on the 4 x 4 CHIRPS grid --------------------------------------------------------------------------------------------
BLOCK_RAIN = st.sampled_from([0, 3, 8, 12, 30])                 # mm in a week of a 4-week block; vs a normal of 20 or 40, half is 10 or 20
CELL_NORMAL = st.sampled_from([0, 20, 40])
SPI_VALUE = st.integers(-12, 12).map(lambda n: n / 4)           # -3 .. 3 in steps of 0.25 (stored x100, so whole numbers)
ONSET_DAY = st.one_of(st.integers(142, 200), st.just(NAN))      # 22 May .. 18 July


@st.composite
def cell_fields(draw):
    """{weekly (52, 4, 4), normal (52, 4, 4), spi (22, 4, 4), onset_day (4, 4)} on the CHIRPS grid. Weekly rain is made in blocks of
    4 weeks, so that runs of dry weeks (the dry spells) are common."""
    weekly = np.zeros((52, 4, 4))
    normal = np.zeros((52, 4, 4))
    for r in range(4):
        for c in range(4):
            level = draw(CELL_NORMAL)
            normal[:, r, c] = level
            for block in range(13):
                weekly[4 * block:4 * block + 4, r, c] = draw(BLOCK_RAIN)
    spi = np.array(draw(st.lists(SPI_VALUE, min_size=WINDOWS * 16, max_size=WINDOWS * 16))).reshape(WINDOWS, 4, 4)
    onset = np.array(draw(st.lists(ONSET_DAY, min_size=16, max_size=16))).reshape(4, 4)
    return {"weekly": weekly, "normal": normal, "spi": spi, "onset_day": onset}


# ---- indicators on the 24 x 24 pixel grid -------------------------------------------------------------------------------------
@st.composite
def pixel_fields(draw):
    """{crop (24, 24) bool, vci (22, 24, 24) whole percents, et, pet (22, 24, 24) in 0.1 mm, kharif, valid (24, 24) counts, normal_share (24, 24)}.
    Values are constant over blocks of pixels, so that a watershed holds several different ones."""
    def blocks(shape_tail, elements, dtype):
        coarse = draw(arrays(dtype, shape_tail[:-2] + (4, 4), elements=elements))
        return np.kron(coarse, np.ones((6, 6), dtype=dtype)) if coarse.ndim == 2 else np.repeat(np.repeat(coarse, 6, axis=-2), 6, axis=-1)
    return {"crop": blocks((SIZE, SIZE), st.booleans(), np.bool_),
            "vci": blocks((WINDOWS, SIZE, SIZE), st.integers(0, 100), np.float64),
            "et": blocks((WINDOWS, SIZE, SIZE), st.integers(0, 600), np.float64),
            "pet": blocks((WINDOWS, SIZE, SIZE), st.integers(0, 900), np.float64),
            "valid": blocks((SIZE, SIZE), st.sampled_from([0, 100, 200]), np.float64),
            "kharif": blocks((SIZE, SIZE), st.integers(0, 100), np.float64),
            "normal_share": blocks((SIZE, SIZE), st.sampled_from([0.0, 0.125, 0.25, 0.5, 1.0]), np.float64)}


# ---- the rule's values for the classes and the causality --------------------------------------------------------------------
@st.composite
def indicator_cases(draw, n=3):
    """(onset_day (n,), weekly (52, n), normal (52, n), spi (windows, n), vci (windows, n), mai (windows, n), sown (n,), has_crop (n,)) for
    mws.mws_rain and mws.mws_classes directly. NaN appears in onset, vci, mai and sown."""
    def field(shape, elements):
        return draw(arrays(np.float64, shape, elements=elements))
    level = draw(st.lists(st.sampled_from([20.0, 40.0]), min_size=n, max_size=n))
    normal = np.tile(np.array(level), (52, 1))
    weekly = np.zeros((52, n))
    for j in range(n):
        for block in range(13):
            weekly[4 * block:4 * block + 4, j] = draw(BLOCK_RAIN)
    spi = field((WINDOWS, n), SPI_VALUE)
    vci = field((WINDOWS, n), st.one_of(st.sampled_from([30.0, 39.0, 40.0, 59.0, 60.0, 80.0]), st.just(NAN)))
    mai = field((WINDOWS, n), st.one_of(st.sampled_from([40.0, 50.0, 60.0, 75.0, 76.0, 100.0]), st.just(NAN)))
    sown = field((n,), st.one_of(st.sampled_from([60.0, 75.0, 80.0, 85.0, 100.0]), st.just(NAN)))
    onset = field((n,), ONSET_DAY)
    has_crop = draw(arrays(np.bool_, (n,), elements=st.booleans()))
    return onset, weekly, normal, spi, vci, mai, sown, has_crop


# ---- pixels of watersheds, for the aggregation functions called directly -----------------------------------------------------------
@st.composite
def pixel_indicators(draw, max_pixels=14, max_groups=4):
    """{groups (pixels,) int64, n, et, pet (0.1 mm, NaN allowed), kharif (NaN allowed), valid, normal_share (NaN allowed)} for
    mws.window_moisture(groups, et, pet, n) and mws.area_sown(groups, kharif, valid, normal_share, n)."""
    n = draw(st.integers(1, max_groups))
    pixels = draw(st.integers(0, max_pixels))

    def field(elements):
        return np.array(draw(st.lists(elements, min_size=pixels, max_size=pixels)), dtype=np.float64)

    groups = np.array(draw(st.lists(st.integers(0, n - 1), min_size=pixels, max_size=pixels)), dtype=np.int64)
    return {"groups": groups, "n": n,
            "et": field(st.one_of(st.integers(0, 600).map(float), st.just(NAN))),
            "pet": field(st.one_of(st.integers(0, 900).map(float), st.just(NAN))),
            "kharif": field(st.one_of(st.integers(0, 100).map(float), st.just(NAN))),
            "valid": field(st.sampled_from([0.0, 100.0, 200.0])),
            "normal_share": field(st.one_of(st.sampled_from([0.0, 0.125, 0.25, 0.5, 1.0]), st.just(NAN)))}
