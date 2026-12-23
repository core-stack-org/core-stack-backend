"""Checks that the scaffolding itself works, so a failing property test points at the code and not at the helpers.
These run (they are not marked to_write)."""
import datetime as dt

import pytest
from hypothesis import given, settings, strategies as st

from computing.drought.local import weeks
from computing.drought.local.properties.calendar import oracle, strategies as S


# ---- strategies ---------------------------------------------------------------------------------------------------------

@given(day=S.EDGE_DATES)
def test_edge_dates_are_real_dates_in_the_range_of_years(day):
    assert 1900 <= day.year <= 2100


@given(day=S.LEAP_DAY)
def test_leap_days_are_29_february_of_real_leap_years(day):
    assert (day.month, day.day) == (2, 29) and oracle.is_leap(day.year)


@given(case=S.date_ranges())
def test_date_ranges_are_ordered_and_can_cross_new_year(case):
    first, last = case
    assert first <= last and (last - first).days < 40


def test_the_generators_reach_the_odd_weeks_the_century_years_and_a_range_across_new_year():
    seen = {"week 9": False, "week 52": False, "1900": False, "2000": False, "2100": False, "across new year": False}

    @settings(max_examples=300, database=None)
    @given(week=S.WEEKS, year=S.YEARS, rng=S.date_ranges())
    def draw(week, year, rng):
        seen["week 9"] |= week == 9
        seen["week 52"] |= week == 52
        for y in S.CENTURY_YEARS:
            seen[str(y)] |= year == y
        seen["across new year"] |= rng[0].year != rng[1].year

    draw()
    assert all(seen.values()), seen


# ---- the oracle ----------------------------------------------------------------------------------------------------------

def test_the_oracle_knows_the_odd_weeks_and_the_century_leap_rule():
    for year, week9_days in ((1900, 7), (2000, 8), (2019, 7), (2020, 8), (2100, 7)):
        first, last = oracle.week_table(year)[8]
        assert (last - first).days + 1 == week9_days and first == dt.date(year, 2, 26)
        assert oracle.week_table(year)[51] == (dt.date(year, 12, 24), dt.date(year, 12, 31))


def test_the_oracle_windows_and_the_windows_containing_a_week():
    assert oracle.window_dates(2020, 19) == (dt.date(2020, 5, 7), dt.date(2020, 6, 3))
    assert oracle.window_dates(2020, 49) == (dt.date(2020, 12, 3), dt.date(2020, 12, 31))               # 29 days: week 52 has 8
    assert [len(oracle.windows_containing(w)) for w in range(19, 44)] == [1, 2, 3] + [4] * 19 + [3, 2, 1]
    assert oracle.season_window_starts(25) == list(range(25, 41)) and oracle.season_window_starts(41) == []
    assert oracle.season_window_starts(10) == list(range(19, 41))


def test_the_oracle_counts_composites_by_looking_at_the_days():
    first, last = oracle.window_dates(2021, 25)
    assert oracle.days_inside(dt.date(2021, 6, 1), dt.date(2021, 6, 8), first, last) in range(0, 9)
    shares = oracle.composite_share_in_window(first, last)
    assert abs(sum(shares.values()) - 3.5) < 1e-12                                                 # 28 days / 8
    assert len(oracle.vci_composites(first, last)) in (3, 4) and len(shares) in (4, 5)
    assert len(oracle.season_composites(2020)) == 23 == len(oracle.season_composites(2019))
    assert oracle.vci_history_years(2003) == [2000, 2001, 2002, 2003]


@given(case=S.date_ranges())
def test_the_oracle_and_the_code_count_the_days_inside_alike_on_these_ranges(case):
    """A check on the oracle's day counting against weeks.days_inside (the property CP3 will state in full)."""
    first, last = case
    c_first = first + dt.timedelta(days=3)
    assert oracle.days_inside(c_first, c_first + dt.timedelta(days=7), first, last) == weeks.days_inside(c_first, c_first + dt.timedelta(days=7), first, last)
