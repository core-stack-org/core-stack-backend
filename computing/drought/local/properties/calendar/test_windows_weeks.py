"""A 4-week window over the weeks, and which windows contain which weeks (primer 2.1; weeks.window_dates, season_window_starts).

A window is four whole weeks: weeks.window_dates(year, start) = (first day of the start week, last day of the fourth week). The season is weeks
19-43 (7 May - 28 October): the 22 windows start in weeks 19-40, the last ending by week 43. A window counts only if it starts in or after the
onset week: weeks.season_window_starts(onset) = range(max(onset, 19), 41). Neighbouring windows OVERLAP (a new one every week): each week of
the season is in up to 4 windows, [1, 2, 3, 4 x 19, 3, 2, 1] for weeks 19-43. How a week takes the worst class of its windows is rules.weekly_labels
(rules/test_weekly_labels.py WK1-WK10); WN12 ties the two. oracle.window_dates, oracle.season_window_starts, oracle.windows_containing.
Start from: S.SEASON_STARTS, S.START_WEEKS, S.ONSET_WEEKS, S.YEARS.
"""
import datetime as dt

import pytest
from hypothesis import example, given, strategies as st

from computing.drought.local import weeks
from computing.drought.local.properties.calendar import oracle, strategies as S


# A written example, to set the pattern: every window of the season is 28 days, over the years.
@pytest.mark.parametrize("year", [1999, 2000, 2019, 2020, 2021, 2024, 2100])
@pytest.mark.parametrize("start", range(19, 41))
def test_WN1_every_window_is_28_days(year, start):
    """WN1. For the season's 22 windows in any year: window_dates = (week_start(y, s), week_end(y, s + 3)), 28 days long (week 9's extra day and
    week 52's are not in the season, so no season window is longer), equal to oracle.window_dates."""
    first, last = weeks.window_dates(year, start)
    assert (first, last) == oracle.window_dates(year, start) == (weeks.week_start(year, start), weeks.week_end(year, start + 3))
    assert (last - first).days + 1 == 28


@given(year=S.YEARS, start=S.START_WEEKS)
def test_WN2_window_dates_match_the_oracle(year, start):
    """WN2. weeks.window_dates(y, s) equals oracle.window_dates(y, s) for s = 1..49; a window starting in week 49 runs to 31 December and is 29
    days (week 52 has 8); week_of of its first and last day are s and s + 3."""
    first, last = weeks.window_dates(year, start)
    assert (first, last) == oracle.window_dates(year, start)
    assert (weeks.week_of(first), weeks.week_of(last)) == (start, start + 3)
    extra = (oracle.is_leap(year) and start <= 9 <= start + 3) + (start == 49)       # week 9 in a leap year, week 52
    assert (last - first).days + 1 == 28 + extra
    if start == 49:
        assert last == dt.date(year, 12, 31)


@example(start=50, year=2020)
@example(start=0, year=2020)
@example(start=52, year=2019)
@given(year=S.YEARS, start=st.one_of(st.integers(50, 60), st.integers(-3, 0)))
def test_WN3_a_missing_fourth_week_is_refused(year, start):
    """WN3. Starts 50-52 would need a week 53: window_dates raises ValueError; so does a start below 1. Start 49, the last that fits, does not."""
    with pytest.raises(ValueError, match="week must be 1-52"):
        weeks.window_dates(year, start)
    assert weeks.window_dates(year, 49)[1] == dt.date(year, 12, 31)


@given(year=S.YEARS, start=st.integers(1, 48))
def test_WN4_neighbours_overlap_by_three_weeks(year, start):
    """WN4. The window starting in week s + 1 starts the day after week s ends and shares three weeks with the window of week s: its first day is
    the start of week s + 1, its last day one week after the earlier window's last day (7 days, or 8 across week 9 / week 52)."""
    first, last = weeks.window_dates(year, start)
    next_first, next_last = weeks.window_dates(year, start + 1)
    table = oracle.week_table(year)
    assert next_first == table[start - 1][1] + dt.timedelta(days=1)
    assert (next_last - last).days == (table[start + 3][1] - table[start + 3][0]).days + 1       # the length of week start + 4
    shared = sum((end - begin).days + 1 for begin, end in table[start:start + 3])                     # weeks start + 1 .. start + 3
    assert oracle.days_inside(first, last, next_first, next_last) == shared


@example(onset=15)
@example(onset=19)
@example(onset=40)
@example(onset=41)
@given(onset=S.ONSET_WEEKS)
def test_WN5_windows_from_the_onset_week(onset):
    """WN5. weeks.season_window_starts(onset) equals oracle.season_window_starts(onset): all 22 for an onset of week 19 or earlier, 1 for week 40,
    none for 41 and later; each starts at or after both the onset week and week 19; the last ends by week 43."""
    starts = list(weeks.season_window_starts(onset))
    assert starts == oracle.season_window_starts(onset)
    assert len(starts) == (22 if onset <= 19 else max(0, 41 - onset))
    assert all(s >= onset and s >= 19 and weeks.window_dates(2021, s)[1] <= weeks.week_end(2021, 43) for s in starts)
    assert starts == sorted(set(starts))


@given(onset=st.integers(19, 40))
def test_WN6_onset_to_week_43_is_n_plus_3_weeks(onset):
    """WN6. The union of the weeks of the counted windows is onset .. 43: windows + 3 weeks (so the labelled weeks of rules.weekly_labels line up
    with the calendar: 22 windows, 25 weeks for week 19; 1 window, 4 weeks for week 40). An onset of 41-43 has weeks left but no window (see
    rules CS10)."""
    starts = list(weeks.season_window_starts(onset))
    labelled = {w for s in starts for w in oracle.weeks_of_window(s)}
    assert labelled == set(range(onset, 44)) and len(labelled) == len(starts) + 3
    assert all(not list(weeks.season_window_starts(late)) for late in (41, 42, 43))


def test_WN7_one_to_four_windows_per_week():
    """WN7. Windows containing week w (starts w-3 .. w within 19..40) number [1, 2, 3, 4 x 19, 3, 2, 1] for weeks 19-43; none above 4; the total
    is 22 x 4 = 88 window-weeks."""
    starts = list(weeks.season_window_starts(19))
    counts = [sum(s <= w <= s + 3 for s in starts) for w in range(19, 44)]
    assert counts == [1, 2, 3] + [4] * 19 + [3, 2, 1]
    assert sum(counts) == 22 * 4 == 88
    assert counts == [len(oracle.windows_containing(w)) for w in range(19, 44)]


@given(year=S.YEARS)
def test_WN8_season_is_7_may_to_28_october(year):
    """WN8. week_start(y, 19) is 7 May and week_end(y, 43) is 28 October in every year (the dates of weeks from 10 on do not move, so leap years
    make no difference); the first season window starts 7 May and the last ends 28 October."""
    assert weeks.week_start(year, 19) == dt.date(year, 5, 7) and weeks.week_end(year, 43) == dt.date(year, 10, 28)
    starts = list(weeks.season_window_starts(1))
    assert weeks.window_dates(year, starts[0])[0] == dt.date(year, 5, 7)
    assert weeks.window_dates(year, starts[-1])[1] == dt.date(year, 10, 28)


@given(year=S.YEARS, other=S.YEARS, start=S.SEASON_STARTS)
def test_WN9_same_dates_every_year(year, other, start):
    """WN9. (month, day) of window_dates(y, s) is the same for all y when s is in 19..40, so a season's windows can be named by their start date
    (mws.window_date) and be the same 20 dates every year (WN1)."""
    month_days = lambda y: [(d.month, d.day) for d in weeks.window_dates(y, start)]
    assert month_days(year) == month_days(other)


@given(year=S.YEARS, start=S.SEASON_STARTS)
def test_WN10_never_crosses_the_new_year(year, start):
    """WN10. first.year == last.year == year for the season's windows; they end by 28 October."""
    first, last = weeks.window_dates(year, start)
    assert first.year == last.year == year
    assert last <= dt.date(year, 10, 28)


@given(year=S.YEARS, start=S.SEASON_STARTS)
def test_WN11_first_and_last_day_weeks(year, start):
    """WN11. week_of(first) == start and week_of(last) == start + 3; every day between is in weeks start .. start + 3, 28 days in 4 weeks of 7."""
    first, last = weeks.window_dates(year, start)
    assert weeks.week_of(first) == start and weeks.week_of(last) == start + 3
    days = [first + dt.timedelta(days=i) for i in range((last - first).days + 1)]
    assert len(days) == 28
    in_week = [weeks.week_of(day) for day in days]
    assert in_week == [start + i // 7 for i in range(28)]


@given(week=st.integers(19, 43), year=S.YEARS)
def test_WN12_windows_containing_a_week(week, year):
    """WN12. Calendar side of rules.weekly_labels: the start weeks s in 19..40 for which a day of week w lies within window_dates(y, s) are exactly
    max(19, w - 3) .. min(40, w) (= oracle.windows_containing(w)); the weekly rule 'those starting w-3 to w' is therefore right at the season's ends too."""
    first_day, last_day = weeks.week_start(year, week), weeks.week_end(year, week)
    by_dates = [s for s in range(19, 41)
                if weeks.window_dates(year, s)[0] <= first_day <= weeks.window_dates(year, s)[1]]
    assert by_dates == list(range(max(19, week - 3), min(40, week) + 1)) == oracle.windows_containing(week)
    for s in range(19, 41):                  # windows are whole weeks: the first day of a week is inside exactly when its last day is
        first, last = weeks.window_dates(year, s)
        assert (first <= first_day <= last) == (first <= last_day <= last)
