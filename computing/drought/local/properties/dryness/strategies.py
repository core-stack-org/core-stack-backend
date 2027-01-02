"""Hypothesis generators for the dryness properties. Each hugs the places a rule changes (exactly 50% of normal, exactly
40%, a normal of 0, NaN), because that is where an off-by-one hides. Values are whole or half numbers, so they are exact in
floating point and the oracle (which uses fractions) and the code can be compared on the lines themselves."""
import numpy as np
from hypothesis import strategies as st
from hypothesis.extra.numpy import arrays

NAN = float("nan")

# ---- a week -----------------------------------------------------------------------------------------------------------
WEEK_RAIN = st.one_of(st.integers(0, 150).map(float), st.just(NAN))


@st.composite
def week_pairs(draw, max_size=12):
    """(rain, normal): arrays of weeks, with the rain placed around half the normal (0, just below, exactly half, just
    above, the normal itself, double, NaN). Normals are even, so half the normal is exact. Includes a normal of 0."""
    size = draw(st.integers(1, max_size))
    rain, normal = [], []
    for _ in range(size):
        half = float(draw(st.integers(0, 60)))
        normal.append(2 * half if draw(st.integers(0, 9)) else NAN)           # about one in ten normals is missing
        rain.append(draw(st.sampled_from([0.0, max(half - 1, 0), max(half - 0.5, 0), half, half + 0.5, half + 1, 2 * half, NAN])))
    return np.array(rain), np.array(normal)


# ---- a window: rain and normal totals ---------------------------------------------------------------------------------
# (normal, rain) whole-number pairs that are exactly on a line: rain = 40% of normal (deviation exactly -60), and rain =
# 50% of normal. The self-check confirms that the code gives exactly -60 for the first.
EXACT_40_PERCENT = [(5.0, 2.0), (10.0, 4.0), (25.0, 10.0), (50.0, 20.0), (100.0, 40.0), (250.0, 100.0)]


@st.composite
def window_pairs(draw, max_size=12):
    """(total, normal): arrays of windows; normals multiples of 5 (so 40% is a whole number), totals around 40% of them
    (0, just below, exactly 40%, just above, equal to the normal, double, NaN); about one in ten normals is 0."""
    size = draw(st.integers(1, max_size))
    total, normal = [], []
    for _ in range(size):
        k = draw(st.integers(1, 100))
        normal.append(0.0 if draw(st.integers(0, 9)) == 0 else 5.0 * k)
        total.append(draw(st.sampled_from([0.0, max(2.0 * k - 1, 0), max(2.0 * k - 0.5, 0), 2.0 * k, 2.0 * k + 0.5, 2.0 * k + 1,
                                           5.0 * k, 10.0 * k, NAN])))
    return np.array(total), np.array(normal)


DEVIATIONS = st.one_of(st.floats(min_value=-100, max_value=200),
                       st.sampled_from([-100.0, -60.001, -60.0, -59.999, -19.001, -19.0, -18.999, 0.0, NAN]))

# ---- a season of weeks ------------------------------------------------------------------------------------------------
@st.composite
def dry_flags(draw, min_weeks=1, max_weeks=25, max_pixels=4):
    """(weeks, pixels) booleans: a pixel's dry weeks over a season (up to 25 weeks, weeks 19 to 43)."""
    weeks = draw(st.integers(min_weeks, max_weeks))
    pixels = draw(st.integers(1, max_pixels))
    return draw(arrays(np.bool_, (weeks, pixels), elements=st.booleans()))


@st.composite
def run_flags(draw, weeks=25):
    """(weeks, 1) booleans made of a few runs of dry weeks of length 1-8 separated by wet gaps: spells are common."""
    flags, week = np.zeros((weeks, 1), dtype=bool), draw(st.integers(0, 3))
    while week < weeks:
        length = draw(st.integers(1, 8))
        flags[week:week + length] = True
        week += length + draw(st.integers(1, 3))
    return flags


@st.composite
def weekly_years(draw, pixels=2):
    """(weekly, normal): 52 standard weeks of rain and normal for a few cells, whole numbers 0-60 (normals even)."""
    weekly = draw(arrays(np.float64, (52, pixels), elements=st.integers(0, 60).map(float)))
    normal = 2.0 * draw(arrays(np.float64, (52, pixels), elements=st.integers(0, 30).map(float)))
    return weekly, normal


ONSET_WEEKS = st.one_of(st.integers(15, 45).map(float), st.just(float("inf")))        # inf: no onset
