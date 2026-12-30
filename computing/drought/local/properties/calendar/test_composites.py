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


# A written example, to set the pattern: the 46 composites of a year, exhaustively over a set of years.
@pytest.mark.parametrize("year", [1999, 2000, 2019, 2020, 2021, 2024, 2100])
def test_CP1_46_composites_tile_the_year(year):
    """CP1. 46 starts on day 1, 9, ..., 361; each composite is 8 days (composite_end = start + 7) except the last, which ends on 31 December (5 days,
    6 in a leap year); consecutive composites touch with no gap or overlap; the dates are those of oracle.composites."""
    starts = weeks.composite_starts(year)
    table = [(s, weeks.composite_end(s)) for s in starts]
    assert len(starts) == 46 and table == oracle.composites(year)
    assert all(b[0] == a[1] + dt.timedelta(days=1) for a, b in zip(table, table[1:]))
    assert table[0][0] == dt.date(year, 1, 1) and table[-1][1] == dt.date(year, 12, 31)
    assert all((last - first).days + 1 == 8 for first, last in table[:-1])
    assert (table[-1][1] - table[-1][0]).days + 1 == (6 if oracle.is_leap(year) else 5)


@given(case=S.date_ranges(), shift=st.integers(-10, 10), length=st.integers(1, 8))
def test_CP2_days_inside(case, shift, length):
    """CP2. weeks.days_inside(c_first, c_last, w_first, w_last) equals oracle.days_inside; symmetric in the two ranges; 0 when they do not touch;
    never more than the shorter range; adding up over a partition of the window gives the window's days."""
    w_first, w_last = case
    c_first = w_first + dt.timedelta(days=shift)
    c_last = c_first + dt.timedelta(days=length - 1)
    inside = weeks.days_inside(c_first, c_last, w_first, w_last)
    assert inside == oracle.days_inside(c_first, c_last, w_first, w_last)
    assert inside == weeks.days_inside(w_first, w_last, c_first, c_last)
    assert (inside == 0) == (c_last < w_first or c_first > w_last)
    assert inside <= min(length, (w_last - w_first).days + 1)
    middle = w_first + dt.timedelta(days=((w_last - w_first).days) // 2)
    if middle < w_last:
        assert (weeks.days_inside(c_first, c_last, w_first, middle)
                + weeks.days_inside(c_first, c_last, middle + dt.timedelta(days=1), w_last)) == inside


@given(case=S.season_windows(), rng=S.date_ranges())
def test_CP3_shares_match_the_day_count(case, rng):
    """CP3. weeks.mai_weights(first, last) equals oracle.composite_share_in_window(first, last) (same keys, same shares), for the season's windows
    (first, last from weeks.window_dates) and for any date range."""
    first, last = weeks.window_dates(*case)
    assert weeks.mai_weights(first, last) == oracle.composite_share_in_window(first, last)
    assert weeks.mai_weights(*rng) == oracle.composite_share_in_window(*rng)


@given(case=S.date_ranges())
def test_CP4_shares_are_in_0_to_1(case):
    """CP4. 0 < share <= 1; keys are composite start dates; a composite with no day in the window has no entry; one wholly inside has share 1."""
    first, last = case
    shares = weeks.mai_weights(first, last)
    near = oracle.composites_near(first, last)
    assert all(0 < share <= 1 for share in shares.values())
    assert set(shares) <= {c_first for c_first, _ in near}
    for c_first, c_last in near:
        inside = oracle.days_inside(c_first, c_last, first, last)
        assert (c_first in shares) == (inside > 0)
        if inside == (c_last - c_first).days + 1:
            assert shares[c_first] == 1


@given(case=S.date_ranges())
def test_CP5_shares_cover_every_day_once(case):
    """CP5. The sum over composites of share x the composite's length = the number of days of the window, also for a window across 31 December.
    For a season window (28 days): the shares add to 28 / 8 = 3.5 and there are 4 or 5 of them."""
    first, last = case
    length = {c_first: (c_last - c_first).days + 1 for c_first, c_last in oracle.composites_near(first, last)}
    shares = weeks.mai_weights(first, last)
    assert sum(share * length[c] for c, share in shares.items()) == pytest.approx((last - first).days + 1)


@given(case=S.season_windows())
def test_CP5b_season_window_shares_add_to_3_5(case):
    """CP5 (season windows). 28 days / 8 = 3.5, over 4 or 5 composites."""
    shares = weeks.mai_weights(*weeks.window_dates(*case))
    assert sum(shares.values()) == pytest.approx(3.5) and len(shares) in (4, 5)


@given(case=S.season_windows())
def test_CP6_vci_needs_four_days(case):
    """CP6. weeks.vci_composites equals oracle.vci_composites (those with >= 4 days inside); a 28-day season window gives 3 or 4 of them."""
    first, last = weeks.window_dates(*case)
    used = weeks.vci_composites(first, last)
    assert used == oracle.vci_composites(first, last) and len(used) in (3, 4)


@pytest.mark.parametrize("year", [2019, 2020, 2021])
def test_CP7_four_days_counts_three_does_not(year):
    """CP7. Pin the boundary (>=, not >): a window that overlaps a composite in 4 days includes it; in 3 days does not. Build the window from a composite
    start: window from composite_start + 4 days (4 days of that composite inside)... and + 5 (3 days inside)."""
    day = dt.timedelta(days=1)
    start = weeks.composite_starts(year)[20]                                           # a whole 8-day composite in mid-year
    far = 40 * day                                                                     # the window's other end is nowhere near
    assert start in weeks.vci_composites(start + 4 * day, start + 4 * day + far)       # its last 4 days inside
    assert start not in weeks.vci_composites(start + 5 * day, start + 5 * day + far)   # its last 3 days inside
    assert start in weeks.vci_composites(start - far, start + 3 * day)                 # its first 4 days inside
    assert start not in weeks.vci_composites(start - far, start + 2 * day)             # its first 3 days inside


@given(case=S.season_windows())
def test_CP8_vci_composites_within_mai_composites(case):
    """CP8. set(vci_composites) <= set(mai_weights); both lists are in date order and have no duplicates. The MAI uses 0 or 2 more composites than
    the VCI (measured on the real code over 1981-2040: 4 shares and 4 for VCI, or 5 shares and 3 for VCI), not 1 or 2: a 5-share window has two
    partly-covered composites at its edges, neither of which has 4 days inside."""
    first, last = weeks.window_dates(*case)
    shares, used = list(weeks.mai_weights(first, last)), weeks.vci_composites(first, last)
    assert set(used) <= set(shares)
    assert shares == sorted(set(shares)) and used == sorted(set(used))
    assert len(shares) - len(used) in (0, 2)


@given(year=S.YEARS)
def test_CP9_season_composites(year):
    """CP9. weeks.season_composites(year) equals oracle.season_composites(year): 23 composites, in date order, all in the year; the first contains
    or follows 7 May, the last starts on or before 28 October."""
    found = weeks.season_composites(year)
    assert found == oracle.season_composites(year) and len(found) == 23 and found == sorted(found)
    assert all(c.year == year for c in found)
    assert weeks.composite_end(found[0]) >= dt.date(year, 5, 7) and found[-1] <= dt.date(year, 10, 28)
    before, after = found[0] - dt.timedelta(days=8), found[-1] + dt.timedelta(days=8)       # the composites just outside the list are really outside
    assert weeks.composite_end(before) < dt.date(year, 5, 7) and after > dt.date(year, 10, 28)


@given(case=S.season_windows())
def test_CP10_window_composites_within_season_composites(case):
    """CP10. For the season's windows: set(mai_weights) and set(vci_composites) are within set(season_composites(year)), so the files that the
    download fetches (the season composites) cover what the indicators ask for. (Plumbing check across calendar and the two stages.)"""
    year, _ = case
    first, last = weeks.window_dates(*case)
    needed = set(weeks.mai_weights(first, last)) | set(weeks.vci_composites(first, last))
    assert needed <= set(weeks.season_composites(year))


@given(year=S.YEARS)
def test_CP11_across_new_year_uses_both_years(year):
    """CP11. mai_weights and vci_composites of 20 December .. 10 January of the next year include composites of both years, with shares adding
    to the window's days / 8 (for the last composite of the year, its own length: CP12). The season's windows never need this; the function is general."""
    first, last = dt.date(year, 12, 20), dt.date(year + 1, 1, 10)
    shares, used = weeks.mai_weights(first, last), weeks.vci_composites(first, last)
    assert {c.year for c in shares} == {year, year + 1} and {c.year for c in used} == {year, year + 1}
    length = {c_first: (c_last - c_first).days + 1 for c_first, c_last in oracle.composites_near(first, last)}
    assert sum(share * length[c] for c, share in shares.items()) == pytest.approx(22)         # 12 days in December, 10 in January


@pytest.mark.parametrize("year, last_start", [(2019, dt.date(2019, 12, 27)), (2020, dt.date(2020, 12, 26)), (2021, dt.date(2021, 12, 27)),
                                              (1900, dt.date(1900, 12, 27)), (2000, dt.date(2000, 12, 26))])
def test_CP12_last_composite_uses_its_own_length(year, last_start):
    """CP12. A window that covers the last composite entirely (27 or 26 December to 31 December) gets share 1 for it, not 5/8 or 6/8: the share
    is days inside / the composite's own length. Pin with the leap-year difference (26 vs 27 December start)."""
    day = dt.timedelta(days=1)
    assert weeks.composite_starts(year)[-1] == last_start
    assert weeks.mai_weights(last_start, dt.date(year, 12, 31)) == {last_start: 1}
    assert weeks.mai_weights(last_start - day, dt.date(year, 12, 31)) == {last_start - 8 * day: 1 / 8, last_start: 1}
    assert weeks.mai_weights(last_start, last_start) == {last_start: 1 / ((dt.date(year, 12, 31) - last_start).days + 1)}


@pytest.mark.parametrize("year", [2019, 2020, 2100])
def test_CP13_no_composite_spans_two_years(year):
    """CP13. Observation: the last composite of a year stops on 31 December and the next year starts a new composite on 1 January, unlike NASA's
    own 8-day cycle if it restarts at year end (it does: day 1). Pin that no composite spans two years, so a window across the new year has two
    different composites touching at the boundary."""
    day = dt.timedelta(days=1)
    assert all(weeks.composite_end(c).year == c.year == year for c in weeks.composite_starts(year))
    assert weeks.composite_starts(year + 1)[0] == dt.date(year + 1, 1, 1)
    across = weeks.mai_weights(dt.date(year, 12, 31) - day, dt.date(year + 1, 1, 1) + day)          # 30 December .. 2 January: 4 days
    assert sorted(across) == [weeks.composite_starts(year)[-1], dt.date(year + 1, 1, 1)]          # two composites, one per year, not one that spans
