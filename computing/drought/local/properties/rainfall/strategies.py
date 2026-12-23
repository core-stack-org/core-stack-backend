"""Hypothesis generators for the rainfall stage's properties."""
import numpy as np
from hypothesis import strategies as st
from hypothesis.extra.numpy import arrays

NAN = float("nan")
ROWS, COLS = 3, 4

# a day's rain on a cell in whole quarters of a millimetre: exactly representable in float32, so sums of days are exact
DAY_RAIN = st.integers(0, 1200).map(lambda quarters: quarters / 4.0)
YEARS = st.integers(1981, 2030)
LAST_WEEKS = st.sampled_from([1, 9, 10, 19, 43, 51, 52])


@st.composite
def daily_year(draw, rows=2, cols=2, missing=False):
    """(days, rows, cols) float32 daily rain for a year (365 or 366 days given by the year drawn); missing adds NaN cells."""
    year = draw(st.sampled_from([2019, 2020, 2021, 2023, 2024]))
    days = 366 if year % 4 == 0 else 365
    element = st.one_of(DAY_RAIN, st.just(NAN)) if missing else DAY_RAIN
    return year, draw(arrays(np.float32, (days, rows, cols), elements=element))


# ---- yearly window totals for the gamma fit ----------------------------------------------------------------------------------
TOTALS = st.one_of(st.integers(0, 600).map(float), st.floats(0.5, 600.0))


@st.composite
def window_totals_by_year(draw, min_years=3, max_years=15, pixels=3, with_zero=True):
    """(years, pixels) totals for gamma_fit: mostly rainy, some zeros (when with_zero), sometimes a NaN year."""
    years = draw(st.integers(min_years, max_years))
    element = st.one_of(TOTALS, st.just(0.0)) if with_zero else TOTALS
    return draw(arrays(np.float64, (years, pixels), elements=element))


@st.composite
def gamma_samples(draw, size=30):
    """A seeded sample from a gamma distribution: (alpha, beta, totals (size,))"""
    alpha = draw(st.sampled_from([0.5, 1.0, 2.0, 4.0, 8.0]))
    beta = draw(st.sampled_from([5.0, 20.0, 60.0]))
    seed = draw(st.integers(0, 2**31 - 1))
    return alpha, beta, np.random.default_rng(seed).gamma(alpha, beta, size)


FITS = st.tuples(st.floats(0.3, 12.0), st.floats(1.0, 120.0), st.sampled_from([0.0, 0.1, 0.3]))   # alpha, beta, zero share

# ---- what the season file holds ----------------------------------------------------------------------------------------------
SEASON_YEAR = st.sampled_from([1985, 1990, 2000])


@st.composite
def past_weekly(draw, years=3, rows=ROWS, cols=COLS):
    """(years, 52, rows, cols) weekly rain of past years, float32, in whole millimetres; some cells all dry."""
    return draw(arrays(np.float32, (years, 52, rows, cols), elements=st.integers(0, 120).map(np.float32)))
