"""Restatements of the calendar, written from the primer (section 2.1), not from weeks.py. They walk through the days instead of
doing date arithmetic, so a test that compares the two can really disagree.

reference.py already has: is_leap, week_table(year) (the 52 weeks as (first day, last day)), week_of(day), composites(year) (the 46
composites as (first day, last day)), composite_share_in_window(first, last). They are re-exported here.
"""
import datetime as dt

from computing.drought.local.properties.reference import (  # noqa: F401
    composite_share_in_window, composites, is_leap, week_of, week_table)

FIRST_WEEK, LAST_WEEK, WINDOW_WEEKS = 19, 43, 4
VCI_MIN_DAYS = 4


def window_dates(year, start):
    """First day of the start week to the last day of the fourth week."""
    table = week_table(year)
    return table[start - 1][0], table[start - 1 + WINDOW_WEEKS - 1][1]


def days_inside(first, last, window_first, window_last):
    """The days common to two date ranges, counted one by one."""
    count, day = 0, first
    while day <= last:
        count += window_first <= day <= window_last
        day += dt.timedelta(days=1)
    return count


def vci_composites(window_first, window_last):
    """Composites with at least 4 of their days in the window, in date order."""
    near = [c for year in range(window_first.year, window_last.year + 1) for c in composites(year)]
    return [first for first, last in near
            if days_inside(first, last, window_first, window_last) >= VCI_MIN_DAYS]


def season_composites(year):
    """The composites with a day in weeks 19-43 (7 May to 28 October)."""
    table = week_table(year)
    first, last = table[FIRST_WEEK - 1][0], table[LAST_WEEK - 1][1]
    return [c_first for c_first, c_last in composites(year) if days_inside(c_first, c_last, first, last)]
