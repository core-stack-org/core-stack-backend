"""Hypothesis generators for the onset properties. Each one hugs the places a rule changes (a value exactly on a limit,
NaN, a pair of days that just qualifies), because that is where an off-by-one hides."""
import numpy as np
from hypothesis import strategies as st
from hypothesis.extra.numpy import arrays

from computing.drought.local import onset

NAN = float("nan")

YEARS = st.integers(min_value=1981, max_value=2030)

# ---- step 1: the Kerala date ----------------------------------------------------------------------------------------
STATION_AMOUNTS = st.sampled_from([5.0, 14.99, 15.0, 15.01, 30.0])           # around the 15 mm limit


@st.composite
def station_rain(draw, year=None):
    """(year, days, rain): rain (days, 12 stations), zero except for up to 4 bursts, each a run of 1-3 days on which
    some number of stations (0-12, so 5, 6 and 7 all occur) get an amount around 15 mm; a few readings are NaN."""
    year = draw(YEARS) if year is None else year
    days = onset.onset_days(year)
    rain = np.zeros((len(days), 12))
    for _ in range(draw(st.integers(0, 4))):
        start = draw(st.integers(0, len(days) - 2))
        length = draw(st.integers(1, 3))
        count = draw(st.integers(0, 12))
        who = draw(st.permutations(range(12)))[:count]
        rain[start:start + length, who] = draw(STATION_AMOUNTS)
    for _ in range(draw(st.integers(0, 3))):
        rain[draw(st.integers(0, len(days) - 1)), draw(st.integers(0, 11))] = NAN
    return year, days, rain


# ---- steps 2-4: limit, floor, earliest day --------------------------------------------------------------------------
KERALA_DATES = st.integers(min_value=142, max_value=200).map(float)          # day of year, 22 May to mid July
LATITUDES = st.one_of(st.floats(min_value=0.0, max_value=45.0), st.sampled_from([0.0, 9.99, 10.0, 10.01, 22.0]))
SPEEDS = st.one_of(st.floats(min_value=0.25, max_value=3.0), st.sampled_from([0.5, 0.75, 1.0, 2.0]))
USUAL_LAGS = st.one_of(st.integers(min_value=0, max_value=60).map(float), st.integers(0, 60).map(lambda n: n + 0.5))
MARGINS = st.sampled_from([0, 3, 5]).map(float)

# ---- step 5: the two-day rain test ----------------------------------------------------------------------------------
THRESHOLDS = st.sampled_from([NAN, 0.5, 1.0, 2.5, 5.0])
AREA_RAIN_VALUES = st.sampled_from([0.0, 0.25, 0.5, 0.75, 1.0, 2.0, 2.5, 5.0, 12.0, NAN])   # exact in float32


@st.composite
def pair_cases(draw, past_the_end=True):
    """(area, first_doy, threshold, earliest) for a few cells: area (days, cells) float32; first_doy the day of year
    of area[0]; threshold per cell (float32, NaN = no rain test); earliest per cell (day of year, fractional). With
    past_the_end, the earliest day can fall after the last day read (a case the code clips)."""
    n_days = draw(st.integers(3, 40))
    cells = draw(st.integers(1, 4))
    area = draw(arrays(np.float32, (n_days, cells), elements=AREA_RAIN_VALUES))
    threshold = np.array([draw(THRESHOLDS) for _ in range(cells)], dtype=np.float32)
    first_doy = draw(st.integers(120, 130))
    top = first_doy + n_days + (15 if past_the_end else 0)
    earliest = np.array([draw(st.floats(min_value=first_doy - 3, max_value=top)) for _ in range(cells)])
    return area, first_doy, threshold, earliest


# ---- step 5: area rain ----------------------------------------------------------------------------------------------
@st.composite
def rain_fields(draw, max_side=26):
    """(daily, india): daily rain (days, rows, cols) float32, some NaN; india (rows, cols) bool. The mask is dense (about half
    the cells), sparse (a few cells, down to a single India cell) or empty, because the area rain has an edge where a 21 x 21
    box holds very few India cells."""
    rows, cols = draw(st.integers(3, max_side)), draw(st.integers(3, max_side))
    days = draw(st.integers(1, 3))
    kind = draw(st.sampled_from(["dense", "sparse", "one", "none"]))
    if kind == "dense":
        india = draw(arrays(np.bool_, (rows, cols), elements=st.booleans()))
    else:
        india = np.zeros((rows, cols), dtype=bool)
        for _ in range({"sparse": draw(st.integers(2, 6)), "one": 1, "none": 0}[kind]):
            india[draw(st.integers(0, rows - 1)), draw(st.integers(0, cols - 1))] = True
    daily = draw(arrays(np.float32, (days, rows, cols), elements=AREA_RAIN_VALUES))
    return daily, india


# ---- regions --------------------------------------------------------------------------------------------------------
REGION_CODES = st.integers(min_value=1, max_value=7)
REGION_GRIDS = arrays(np.uint8, st.tuples(st.integers(1, 6), st.integers(1, 6)), elements=st.integers(0, 9))   # 0 and 8-9 are not regions
