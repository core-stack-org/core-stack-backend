"""Hypothesis generators for the calendar properties. Years include the ones where leap-year rules differ (1900 and 2100 are not leap,
2000 is), the weeks include the odd ones (9 and 52), and dates are placed at the edges (29 February, 4 and 5 March, 24 and 31 December)."""
import datetime as dt

from hypothesis import strategies as st

CENTURY_YEARS = [1900, 2000, 2100]
YEARS = st.one_of(st.integers(1981, 2040), st.sampled_from(CENTURY_YEARS + [2019, 2020, 2021, 2023, 2024]))
SEASONS = st.integers(2001, 2030)
WEEKS = st.one_of(st.integers(1, 52), st.sampled_from([1, 9, 10, 51, 52]))            # the odd ones come up often
START_WEEKS = st.one_of(st.integers(1, 49), st.sampled_from([1, 6, 9, 49]))                  # a 4-week window needs its fourth week to exist: starts 1..49
SEASON_STARTS = st.integers(19, 40)                # the season's 22 windows
ONSET_WEEKS = st.one_of(st.integers(15, 45), st.sampled_from([19, 20, 21, 40, 41, 43, 44]))

DATES = st.dates(min_value=dt.date(1981, 1, 1), max_value=dt.date(2040, 12, 31))
EDGE_MONTH_DAYS = [(1, 1), (2, 25), (2, 26), (2, 28), (3, 1), (3, 4), (3, 5), (12, 23), (12, 24), (12, 31)]
EDGE_DATES = st.builds(lambda year, md: dt.date(year, *md), YEARS, st.sampled_from(EDGE_MONTH_DAYS))
LEAP_DAY = st.sampled_from([y for y in range(1984, 2041, 4) if y % 100 != 0]).map(lambda y: dt.date(y, 2, 29))


@st.composite
def date_ranges(draw, max_days=40):
    """(first, last): a range of 1 to max_days days, anywhere in 1981-2040, including across 31 December."""
    first = draw(st.one_of(DATES, st.builds(lambda y, d: dt.date(y, 12, 31) - dt.timedelta(days=d), st.integers(1981, 2040), st.integers(0, 20))))
    return first, first + dt.timedelta(days=draw(st.integers(0, max_days - 1)))


@st.composite
def season_windows(draw):
    """(year, start week) of one of the season's 22 windows."""
    year, start = draw(st.integers(1981, 2040)), draw(SEASON_STARTS)
    return year, start
