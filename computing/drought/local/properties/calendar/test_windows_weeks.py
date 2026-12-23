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
from hypothesis import given, strategies as st

from computing.drought.local import weeks
from computing.drought.local.properties.calendar import oracle, strategies as S
from computing.drought.local.properties.scaffold import to_write


# A written example, to set the pattern: every window of the season is 28 days, over the years.
@pytest.mark.parametrize("year", [1999, 2000, 2019, 2020, 2021, 2024, 2100])
@pytest.mark.parametrize("start", range(19, 41))
def test_WN1_every_window_of_the_season_is_exactly_28_days_from_the_start_of_its_first_week_to_the_end_of_its_fourth(year, start):
    """WN1. For the season's 22 windows in any year: window_dates = (week_start(y, s), week_end(y, s + 3)), 28 days long (week 9's extra day and
    week 52's are not in the season, so no season window is longer), equal to oracle.window_dates."""
    first, last = weeks.window_dates(year, start)
    assert (first, last) == oracle.window_dates(year, start) == (weeks.week_start(year, start), weeks.week_end(year, start + 3))
    assert (last - first).days + 1 == 28


@to_write
@given(year=S.YEARS, start=S.START_WEEKS)
def test_WN2_a_window_of_any_start_week_matches_the_walked_out_dates(year, start):
    """WN2. weeks.window_dates(y, s) equals oracle.window_dates(y, s) for s = 1..49; a window starting in week 49 runs to 31 December and is 29
    days (week 52 has 8); week_of of its first and last day are s and s + 3."""


@to_write
@given(year=S.YEARS, start=st.one_of(st.integers(50, 60), st.integers(-3, 0)))
def test_WN3_a_window_whose_fourth_week_does_not_exist_is_refused(year, start):
    """WN3. Starts 50-52 would need a week 53: window_dates raises ValueError; so does a start below 1."""


@to_write
@given(year=S.YEARS, start=st.integers(1, 48))
def test_WN4_neighbouring_windows_overlap_by_three_weeks(year, start):
    """WN4. The window starting in week s + 1 starts the day after week s ends and shares three weeks with the window of week s: its first day is
    the start of week s + 1, its last day one week after the earlier window's last day (7 days, or 8 across week 9 / week 52)."""


@to_write
@given(onset=S.ONSET_WEEKS)
def test_WN5_the_windows_that_count_are_those_from_the_onset_week_on_ending_by_week_43(onset):
    """WN5. weeks.season_window_starts(onset) equals oracle.season_window_starts(onset): all 22 for an onset of week 19 or earlier, 1 for week 40,
    none for 41 and later; each starts at or after both the onset week and week 19; the last ends by week 43."""


@to_write
@given(onset=st.integers(19, 40))
def test_WN6_the_windows_from_an_onset_label_the_weeks_from_the_onset_to_week_43_and_n_windows_give_n_plus_3_weeks(onset):
    """WN6. The union of the weeks of the counted windows is onset .. 43: windows + 3 weeks (so the labelled weeks of rules.weekly_labels line up
    with the calendar: 22 windows, 25 weeks for week 19; 1 window, 4 weeks for week 40). An onset of 41-43 has weeks left but no window (see
    rules CS10)."""


@to_write
def test_WN7_a_week_of_the_season_is_in_one_to_four_windows_as_the_pattern_says():
    """WN7. Windows containing week w (starts w-3 .. w within 19..40) number [1, 2, 3, 4 x 19, 3, 2, 1] for weeks 19-43; none above 4; the total
    is 22 x 4 = 88 window-weeks."""


@to_write
@given(year=S.YEARS)
def test_WN8_the_season_runs_from_7_may_to_28_october_in_every_year(year):
    """WN8. week_start(y, 19) is 7 May and week_end(y, 43) is 28 October in every year (the dates of weeks from 10 on do not move, so leap years
    make no difference); the first season window starts 7 May and the last ends 28 October."""


@to_write
@given(year=S.YEARS, other=S.YEARS, start=S.SEASON_STARTS)
def test_WN9_a_season_window_has_the_same_month_and_day_dates_in_every_year(year, other, start):
    """WN9. (month, day) of window_dates(y, s) is the same for all y when s is in 19..40, so a season's windows can be named by their start date
    (mws.window_date) and be the same 20 dates every year (WE4, WN1)."""


@to_write
@given(year=S.YEARS, start=S.SEASON_STARTS)
def test_WN10_a_season_window_never_crosses_the_new_year(year, start):
    """WN10. first.year == last.year == year for the season's windows; they end by 28 October."""


@to_write
@given(year=S.YEARS, start=S.SEASON_STARTS)
def test_WN11_the_first_and_last_day_of_a_window_are_in_its_first_and_fourth_weeks(year, start):
    """WN11. week_of(first) == start and week_of(last) == start + 3; every day between is in weeks start .. start + 3, 28 days in 4 weeks of 7."""


@to_write
@given(week=st.integers(19, 43), year=S.YEARS)
def test_WN12_the_windows_that_contain_a_week_by_dates_are_the_windows_starting_three_weeks_before_it_up_to_it(week, year):
    """WN12. Calendar side of rules.weekly_labels: the start weeks s in 19..40 for which a day of week w lies within window_dates(y, s) are exactly
    max(19, w - 3) .. min(40, w) (= oracle.windows_containing(w)); the weekly rule 'those starting w-3 to w' is therefore right at the season's ends too."""
