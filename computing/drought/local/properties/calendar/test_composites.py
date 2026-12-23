"""MODIS 8-day composites and a window (primer 2.1; weeks.composite_starts, composite_end, days_inside, mai_weights, vci_composites,
season_composites).

The composites start on day 1, 9, 17, ... 361 of every year: 46 a year, 8 days each except the last, which stops on 31 December (5 days, 6 in a
leap year). For a window:
    weeks.mai_weights(first, last)    {composite start: the share of the composite's days that fall in the window} for composites with any day inside;
                                      MAI takes that share of the composite's ET and PET (so the shares make the window's days: 28 / 8 = 3.5 composites)
    weeks.vci_composites(first, last) the composites with at least 4 of their 8 days in the window (VCI takes their clearest values)
    weeks.season_composites(year)     the composites with a day in weeks 19-43 (the ones to download)
In a trial over 31 years x the 22 windows: 4 or 5 composites have a share (the weights always add to 3.5), 3 or 4 are used for VCI, and 23 touch the season.
oracle.composite_share_in_window, oracle.vci_composites, oracle.season_composites, oracle.days_inside count the days one by one.
Start from: S.date_ranges(), S.season_windows(), S.YEARS.
"""
import datetime as dt

import pytest
from hypothesis import given, strategies as st

from computing.drought.local import weeks
from computing.drought.local.properties.calendar import oracle, strategies as S
from computing.drought.local.properties.scaffold import to_write


# A written example, to set the pattern: the 46 composites of a year, exhaustively over a set of years.
@pytest.mark.parametrize("year", [1999, 2000, 2019, 2020, 2021, 2024, 2100])
def test_CP1_the_46_composites_of_a_year_tile_it_and_the_last_one_is_short(year):
    """CP1. 46 starts on day 1, 9, ..., 361; each composite is 8 days (composite_end = start + 7) except the last, which ends on 31 December (5 days,
    6 in a leap year); consecutive composites touch with no gap or overlap; the dates are those of oracle.composites."""
    starts = weeks.composite_starts(year)
    table = [(s, weeks.composite_end(s)) for s in starts]
    assert len(starts) == 46 and table == oracle.composites(year)
    assert all(b[0] == a[1] + dt.timedelta(days=1) for a, b in zip(table, table[1:]))
    assert table[0][0] == dt.date(year, 1, 1) and table[-1][1] == dt.date(year, 12, 31)
    assert all((last - first).days + 1 == 8 for first, last in table[:-1])
    assert (table[-1][1] - table[-1][0]).days + 1 == (6 if oracle.is_leap(year) else 5)


@to_write
@given(case=S.date_ranges(), shift=st.integers(-10, 10), length=st.integers(1, 8))
def test_CP2_the_days_inside_are_the_days_the_two_ranges_share(case, shift, length):
    """CP2. weeks.days_inside(c_first, c_last, w_first, w_last) equals oracle.days_inside; symmetric in the two ranges; 0 when they do not touch;
    never more than the shorter range; adding up over a partition of the window gives the window's days."""


@to_write
@given(case=S.season_windows())
def test_CP3_the_shares_of_a_window_match_the_day_by_day_count(case):
    """CP3. weeks.mai_weights(first, last) equals oracle.composite_share_in_window(first, last) (same keys, same shares), for the season's windows
    (first, last from weeks.window_dates) and for any date range."""


@to_write
@given(case=S.date_ranges())
def test_CP4_every_share_is_above_zero_and_at_most_one_and_only_composites_with_a_day_inside_have_one(case):
    """CP4. 0 < share <= 1; keys are composite start dates; a composite with no day in the window has no entry; one wholly inside has share 1."""


@to_write
@given(case=S.date_ranges())
def test_CP5_the_shares_account_for_every_day_of_the_window_exactly_once(case):
    """CP5. The sum over composites of share x the composite's length = the number of days of the window, also for a window across 31 December.
    For a season window (28 days): the shares add to 28 / 8 = 3.5 and there are 4 or 5 of them."""


@to_write
@given(case=S.season_windows())
def test_CP6_a_composite_counts_for_vci_when_at_least_four_of_its_eight_days_are_in_the_window(case):
    """CP6. weeks.vci_composites equals oracle.vci_composites (those with >= 4 days inside); a 28-day season window gives 3 or 4 of them."""


@to_write
def test_CP7_exactly_four_days_inside_counts_and_three_does_not():
    """CP7. Pin the boundary (>=, not >): a window that overlaps a composite in 4 days includes it; in 3 days does not. Build the window from a composite
    start: window from composite_start + 4 days (4 days of that composite inside)... and + 5 (3 days inside)."""


@to_write
@given(case=S.season_windows())
def test_CP8_the_composites_used_for_vci_are_among_those_with_a_share_for_mai_and_none_is_used_twice(case):
    """CP8. set(vci_composites) <= set(mai_weights); both lists are in date order and have no duplicates; the MAI uses 1 or 2 more composites (at
    the window's edges) than the VCI."""


@to_write
@given(year=S.YEARS)
def test_CP9_the_season_composites_are_those_with_a_day_in_weeks_19_to_43(year):
    """CP9. weeks.season_composites(year) equals oracle.season_composites(year): 23 composites, in date order, all in the year; the first contains
    or follows 7 May, the last starts on or before 28 October."""


@to_write
@given(case=S.season_windows())
def test_CP10_every_composite_a_season_window_needs_is_among_the_season_composites(case):
    """CP10. For the season's windows: set(mai_weights) and set(vci_composites) are within set(season_composites(year)), so the files that the
    download fetches (the season composites) cover what the indicators ask for. (Plumbing check across calendar and the two stages.)"""


@to_write
@given(year=S.YEARS)
def test_CP11_a_window_across_new_year_uses_the_composites_of_both_years(year):
    """CP11. mai_weights and vci_composites of 20 December .. 10 January of the next year include composites of both years, with shares adding
    to the window's days / 8 (for the last composite of the year, its own length: CP12). The season's windows never need this; the function is general."""


@to_write
@given(year=S.YEARS)
def test_CP12_the_short_last_composite_of_a_year_is_weighted_by_its_own_length(year):
    """CP12. A window that covers the last composite entirely (27 or 26 December to 31 December) gets share 1 for it, not 5/8 or 6/8: the share
    is days inside / the composite's own length. Pin with the leap-year difference (26 vs 27 December start)."""


@to_write
def test_CP13_the_year_boundary_composite_is_not_continued_into_january():
    """CP13. Observation: the last composite of a year stops on 31 December and the next year starts a new composite on 1 January, unlike NASA's
    own 8-day cycle if it restarts at year end (it does: day 1). Pin that no composite spans two years, so a window across the new year has two
    different composites touching at the boundary."""
