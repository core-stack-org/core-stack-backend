"""Checks of reference.py itself. The oracle has to be right before a test can lean on it, so these use only the standard library and
the facts stated in the primer (sections 2.1 and 2.8). They do not import the code under test."""
import calendar
import datetime as dt
import math

import pytest

from computing.drought.local.properties import reference as ref

DAY = dt.timedelta(days=1)


def test_is_leap_agrees_with_the_standard_library():
    assert all(ref.is_leap(year) == calendar.isleap(year) for year in range(1800, 2201))


@pytest.mark.parametrize("year", [1900, 2000, 2019, 2020, 2100])
def test_the_52_weeks_tile_the_year_and_only_week_9_and_week_52_are_long(year):
    table = ref.week_table(year)
    assert len(table) == 52 and table[0][0] == dt.date(year, 1, 1) and table[-1][1] == dt.date(year, 12, 31)
    assert all(b[0] == a[1] + DAY for a, b in zip(table, table[1:]))
    long_weeks = {number: (last - first).days + 1 for number, (first, last) in enumerate(table, start=1) if (last - first).days != 6}
    assert long_weeks == ({9: 8, 52: 8} if calendar.isleap(year) else {52: 8})


@pytest.mark.parametrize("year, month, day, week", [
    (2019, 2, 25, 8), (2019, 2, 26, 9), (2019, 3, 4, 9), (2019, 3, 5, 10),
    (2020, 2, 25, 8), (2020, 2, 26, 9), (2020, 2, 29, 9), (2020, 3, 4, 9), (2020, 3, 5, 10),
    (2019, 12, 23, 51), (2019, 12, 24, 52), (2019, 12, 31, 52), (2020, 1, 1, 1), (2020, 1, 8, 2),
])
def test_week_of_at_the_edges_of_the_year(year, month, day, week):
    assert ref.week_of(dt.date(year, month, day)) == week


@pytest.mark.parametrize("year", [2019, 2020])
def test_the_46_composites_tile_the_year_and_the_last_stops_on_31_december(year):
    table = ref.composites(year)
    assert len(table) == 46 and table[0][0] == dt.date(year, 1, 1) and table[-1][1] == dt.date(year, 12, 31)
    assert all(b[0] == a[1] + DAY for a, b in zip(table, table[1:]))
    assert [(last - first).days + 1 for first, last in table[:-1]] == [8] * 45


def test_the_composite_shares_of_a_window_account_for_every_day_once():
    first, last = dt.date(2020, 12, 20), dt.date(2021, 1, 16)
    shares = ref.composite_share_in_window(first, last)
    length = {c: (e - c).days + 1 for year in (2020, 2021) for c, e in ref.composites(year)}
    assert math.isclose(sum(share * length[c] for c, share in shares.items()), (last - first).days + 1)


@pytest.mark.parametrize("function, value, expected", [
    (ref.vci_impact, 39.9, 2), (ref.vci_impact, 40, 1), (ref.vci_impact, 59.9, 1), (ref.vci_impact, 60, 0),
    (ref.mai_impact, 50, 2), (ref.mai_impact, 50.1, 1), (ref.mai_impact, 75, 1), (ref.mai_impact, 75.1, 0),
    (ref.sown_impact, 75, 2), (ref.sown_impact, 75.1, 1), (ref.sown_impact, 84.9, 1), (ref.sown_impact, 85, 0),
    (ref.vci_impact, float("nan"), 0), (ref.mai_impact, float("nan"), 0), (ref.sown_impact, float("nan"), 0),
])
def test_the_impact_classes_at_the_limits_of_the_2020_table(function, value, expected):
    assert function(value) == expected


@pytest.mark.parametrize("trigger, impacts, expected", [
    (True, (2, 2, 1), 3), (True, (2, 2, 2), 3), (True, (2, 2, 0), 2), (True, (2, 1, 0), 2), (True, (1, 1, 0), 2),
    (True, (2, 0, 0), 1), (True, (0, 0, 0), 1), (False, (2, 2, 2), 0),
])
def test_window_class_follows_the_2020_rule(trigger, impacts, expected):
    assert ref.window_class(trigger, impacts) == expected


def test_the_rain_trigger_fires_on_any_one_condition_and_a_missing_value_does_not_fire():
    nan = float("nan")
    assert ref.rain_trigger(True, nan, nan) and ref.rain_trigger(False, -60, 0) and ref.rain_trigger(False, 0, -1.6)
    assert not ref.rain_trigger(False, -59.9, -1.5) and not ref.rain_trigger(False, nan, nan)
