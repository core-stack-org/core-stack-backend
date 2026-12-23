"""The 52 standard meteorological weeks of a year (primer 2.1; weeks.week_start, week_end, week_of).

IMD standard weeks: 52 a year, week 1 = 1-7 January; week 9 (26 February - 4 March) takes 29 February in leap years, so it has 8 days then;
week 52 (24-31 December) always has 8 days; so from week 10 on a week has the same dates every year.
weeks.week_start(year, week), weeks.week_end(year, week) (a week outside 1-52 raises ValueError), weeks.week_of(day).
oracle.week_table(year) walks out the same 52 weeks day by day; oracle.week_of(day) finds the week that contains a day.
Start from: S.YEARS (with 1900, 2000, 2100), S.WEEKS, S.DATES, S.EDGE_DATES, S.LEAP_DAY.
"""
import datetime as dt

import pytest
from hypothesis import given, strategies as st

from computing.drought.local import weeks
from computing.drought.local.properties.calendar import oracle, strategies as S
from computing.drought.local.properties.scaffold import to_write

YEARS_TO_CHECK = [1900, 1999, 2000, 2001, 2019, 2020, 2021, 2024, 2025, 2100]


# A written example, to set the pattern: the weeks of a year, exhaustively over a set of years.
@pytest.mark.parametrize("year", YEARS_TO_CHECK)
def test_WE1_the_52_weeks_tile_the_year_with_no_gap_and_no_overlap(year):
    """WE1. Week 1 starts on 1 January, week 52 ends on 31 December, each week starts the day after the one before ends, every day of the
    year is in exactly one week (365 or 366 days in all), and the dates are those of oracle.week_table."""
    table = [(weeks.week_start(year, w), weeks.week_end(year, w)) for w in range(1, 53)]
    assert table == oracle.week_table(year)
    assert table[0][0] == dt.date(year, 1, 1) and table[-1][1] == dt.date(year, 12, 31)
    assert all(b[0] == a[1] + dt.timedelta(days=1) for a, b in zip(table, table[1:]))
    assert sum((last - first).days + 1 for first, last in table) == (366 if oracle.is_leap(year) else 365)


@to_write
@given(year=S.YEARS, week=S.WEEKS)
def test_WE2_week_start_and_week_end_agree_with_the_walked_out_table(year, week):
    """WE2. weeks.week_start / week_end equal oracle.week_table(year)[week - 1]."""


@to_write
@given(year=S.YEARS)
def test_WE3_every_week_has_seven_days_except_week_9_in_a_leap_year_and_week_52(year):
    """WE3. Length of week w = 7 for all w except: week 9 has 8 days in a leap year (1900 and 2100 are not, 2000 is) and 7 otherwise; week 52 has 8
    in every year."""


@to_write
@given(year=S.YEARS, other=S.YEARS, week=st.integers(10, 52))
def test_WE4_from_week_10_on_a_week_has_the_same_dates_every_year(year, other, week):
    """WE4. (month, day) of week_start and week_end for weeks 10-52 do not depend on the year. (Weeks 1-8 also start on the same dates; only
    week 9's end moves.)"""


@to_write
@given(day=S.DATES)
def test_WE5_the_week_of_a_day_is_the_week_that_contains_it(day):
    """WE5. weeks.week_of(day) equals oracle.week_of(day), and week_start <= day <= week_end of that week."""


@to_write
@given(year=S.YEARS, week=S.WEEKS)
def test_WE6_week_of_the_first_and_last_day_of_a_week_is_that_week(year, week):
    """WE6. week_of(week_start(y, w)) == w and week_of(week_end(y, w)) == w: week_of is the inverse of the table."""


@to_write
@given(year=S.YEARS)
def test_WE7_the_week_number_never_goes_backwards_and_never_skips_a_week(year):
    """WE7. Walk the days of the year: week_of changes by 0 or +1 each day, starts at 1, ends at 52, and takes every value 1..52."""


@to_write
@given(day=st.one_of(S.EDGE_DATES, S.LEAP_DAY))
def test_WE8_the_edges_of_the_year_fall_where_the_primer_says(day):
    """WE8. 29 February is in week 9; 4 March is week 9 and 5 March week 10 in every year (leap or not); 26 February starts week 9; 24 December starts
    week 52 and 31 December is in week 52 (the min(..., 52) in week_of keeps the 8-day last week)."""


@to_write
@given(week=st.one_of(st.integers(-5, 0), st.integers(53, 60)), year=S.YEARS)
def test_WE9_a_week_outside_1_to_52_is_refused(week, year):
    """WE9. week_start and week_end raise ValueError('week must be 1-52, ...') for 0, negatives and 53 or more; never a date."""


@to_write
@given(year=S.YEARS, week=st.integers(1, 51))
def test_WE10_a_week_ends_the_day_before_the_next_begins_and_the_last_ends_on_31_december(year, week):
    """WE10. week_end(y, w) + 1 day == week_start(y, w + 1); week_end(y, 52) == 31 December (the special case in week_end)."""


@to_write
@given(year=st.sampled_from([1900, 2000, 2100, 2019, 2020]))
def test_WE11_leap_years_follow_the_gregorian_rule_so_week_9_is_8_days_in_2000_but_7_in_1900_and_2100(year):
    """WE11. Week 9 is 8 days exactly when the year is a Gregorian leap year (divisible by 4, but not by 100 unless by 400): 2000 yes,
    1900 and 2100 no; follows datetime, so a hand-written rule here is only a check on it."""
