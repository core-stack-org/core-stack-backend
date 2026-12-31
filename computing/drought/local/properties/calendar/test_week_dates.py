"""The 52 standard meteorological weeks of a year (primer 2.1; weeks.week_start, week_end, week_of).

IMD standard weeks: 52 a year, week 1 = 1-7 January; week 9 (26 February - 4 March) takes 29 February in leap years, so it has 8 days then;
week 52 (24-31 December) always has 8 days; so from week 10 on a week has the same dates every year.
weeks.week_start(year, week), weeks.week_end(year, week) (a week outside 1-52 raises ValueError), weeks.week_of(day).
oracle.week_table(year) walks out the same 52 weeks day by day; oracle.week_of(day) finds the week that contains a day.
Start from: S.YEARS (with 1900, 2000, 2100), S.WEEKS, S.DATES, S.EDGE_DATES, S.LEAP_DAY.
"""
import calendar
import datetime as dt

import pytest
from hypothesis import example, given, strategies as st

from computing.drought.local import weeks
from computing.drought.local.properties.calendar import oracle, strategies as S

YEARS_TO_CHECK = [1900, 1999, 2000, 2001, 2019, 2020, 2021, 2024, 2025, 2100]


# A written example, to set the pattern: the weeks of a year, exhaustively over a set of years.
@pytest.mark.parametrize("year", YEARS_TO_CHECK)
def test_WE1_the_52_weeks_tile_the_year(year):
    """WE1. Week 1 starts on 1 January, week 52 ends on 31 December, each week starts the day after the one before ends, every day of the
    year is in exactly one week (365 or 366 days in all), and the dates are those of oracle.week_table; weeks.week_of equals oracle.week_of on every day of the year."""
    table = [(weeks.week_start(year, w), weeks.week_end(year, w)) for w in range(1, 53)]
    assert table == oracle.week_table(year)
    assert table[0][0] == dt.date(year, 1, 1) and table[-1][1] == dt.date(year, 12, 31)
    assert all(b[0] == a[1] + dt.timedelta(days=1) for a, b in zip(table, table[1:]))
    assert sum((last - first).days + 1 for first, last in table) == (366 if oracle.is_leap(year) else 365)
    day = dt.date(year, 1, 1)                                  # week_of agrees with the oracle on every day of the year
    while day.year == year:
        assert weeks.week_of(day) == oracle.week_of(day), day
        day += dt.timedelta(days=1)


# (month, day, week): the days either side of each place where the week count is not simply "7 days a week". Exact dates, not random ones:
# a day off at 26 February - 5 March or at 24 December is exactly what random dates rarely land on.
EDGES = [(1, 1, 1), (1, 7, 1), (1, 8, 2), (2, 25, 8), (2, 26, 9), (3, 4, 9), (3, 5, 10), (3, 11, 10), (3, 12, 11),
         (12, 17, 51), (12, 23, 51), (12, 24, 52), (12, 31, 52)]


@pytest.mark.parametrize("year", YEARS_TO_CHECK)
def test_WE8_edges_of_the_year(year):
    """WE8. 29 February is in week 9; 4 March is week 9 and 5 March week 10 in every year (leap or not); 26 February starts week 9; 24 December starts
    week 52 and 31 December is in week 52 (the min(..., 52) in week_of keeps the 8-day last week)."""
    for month, day, week in EDGES:
        assert weeks.week_of(dt.date(year, month, day)) == week, (year, month, day)
    assert weeks.week_start(year, 9) == dt.date(year, 2, 26) and weeks.week_end(year, 9) == dt.date(year, 3, 4)
    assert weeks.week_start(year, 52) == dt.date(year, 12, 24) and weeks.week_end(year, 52) == dt.date(year, 12, 31)
    if calendar.isleap(year):
        assert weeks.week_of(dt.date(year, 2, 28)) == 9 and weeks.week_of(dt.date(year, 2, 29)) == 9


@example(week=0, year=2020)
@example(week=53, year=2020)
@example(week=-1, year=2019)
@given(week=st.one_of(st.integers(-5, 0), st.integers(53, 60)), year=S.YEARS)
def test_WE9_weeks_outside_1_to_52_are_refused(week, year):
    """WE9. week_start and week_end raise ValueError('week must be 1-52, ...') for 0, negatives and 53 or more; never a date.
    Weeks 1 and 52, right next to the refused ones, are accepted."""
    for function in (weeks.week_start, weeks.week_end):
        with pytest.raises(ValueError, match=r"week must be 1-52"):
            function(year, week)
        assert isinstance(function(year, 1), dt.date) and isinstance(function(year, 52), dt.date)
