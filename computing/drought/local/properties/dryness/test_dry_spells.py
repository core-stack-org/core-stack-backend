"""Dry spells (primer 2.4).

rules.dry_spell_in_window(dry)   dry[0:4] are a window's weeks; a spell needs all four dry.
rules.dry_spell_weeks(dry)       weeks that lie inside a run of 4 or more dry weeks (a week in two runs counts once).
rules.longest_dry_spell(dry)     length of the longest run of dry weeks if it is 4 or more, else 0.
rainfall.season_dry_spells(dry, onset_week)  the same two numbers over weeks 19-43, counting dry weeks from the onset week on.
dry is (weeks, pixels) booleans. reference.dry_spell_total / reference.longest_dry_spell are independent run-by-run oracles.
Start from: S.dry_flags() (random), S.run_flags() (runs of 1-8 dry weeks, so spells are common), S.ONSET_WEEKS.
"""
import numpy as np
import pytest
from hypothesis import given, strategies as st

from computing.drought.local import rainfall as rf, rules
from computing.drought.local.properties import reference
from computing.drought.local.properties.dryness import oracle, strategies as S
from computing.drought.local.properties.scaffold import to_write


@to_write
@given(dry=S.dry_flags(min_weeks=4, max_weeks=8))
def test_DS1_a_window_is_a_dry_spell_only_when_all_four_of_its_weeks_are_dry(dry):
    """DS1. dry_spell_in_window(dry) == all four first rows dry; rows after the fourth are ignored."""


@to_write
@given(dry=S.dry_flags())
def test_DS2_the_weeks_in_spells_and_the_longest_spell_match_the_run_oracle(dry):
    """DS2. For each pixel's column: dry_spell_weeks == reference.dry_spell_total, longest_dry_spell == reference.longest_dry_spell."""


@to_write
@given(length=st.integers(0, 25))
def test_DS3_a_run_is_a_spell_exactly_when_it_is_at_least_four_weeks_long(length):
    """DS3. A single run of `length` dry weeks: total and longest are both `length` if length >= 4, else both 0."""


@to_write
@given(dry=S.dry_flags())
def test_DS4_the_longest_spell_is_part_of_the_total_and_the_total_part_of_the_dry_weeks(dry):
    """DS4. longest <= total <= dry weeks; longest is 0 or at least 4; longest == 0  <=>  total == 0."""


@to_write
@given(dry=S.run_flags())
def test_DS5_one_wet_week_splits_a_run(dry):
    """DS5. Two runs of >= 4 with a wet week between count both in the total but only the longer as the longest; if the
    gap is a dry week they merge and the longest is the sum."""


@to_write
@given(dry=S.dry_flags())
def test_DS6_the_result_does_not_change_when_time_runs_backwards(dry):
    """DS6. dry[::-1] gives the same total and the same longest."""


@to_write
@given(dry=S.dry_flags(), week=st.integers(0, 24))
def test_DS7_making_a_wet_week_dry_never_shortens_a_spell(dry, week):
    """DS7. Set one week to dry: total and longest do not decrease."""


@to_write
@given(dry=S.dry_flags(min_weeks=4))
def test_DS8_a_pixel_has_a_dry_spell_exactly_when_some_window_does(dry):
    """DS8. total > 0  <=>  some run of four consecutive rows is all dry (some window start has dry_spell_in_window True)."""


@to_write
@given(flags=st.lists(st.booleans(), min_size=52, max_size=52), onset=S.ONSET_WEEKS, noise=st.lists(st.booleans(), min_size=52, max_size=52))
def test_DS9_only_weeks_19_to_43_from_the_onset_week_on_are_counted(flags, onset, noise):
    """DS9. rainfall.season_dry_spells on (52, 1) flags: changing flags in weeks before the onset week, or outside weeks
    19-43, changes nothing; with onset = inf (no onset) both numbers are 0."""


@to_write
@given(flags=st.lists(st.booleans(), min_size=52, max_size=52), onsets=st.tuples(S.ONSET_WEEKS, S.ONSET_WEEKS))
def test_DS10_an_earlier_onset_never_gives_fewer_dry_spell_weeks(flags, onsets):
    """DS10. Earlier onset week -> more weeks looked at -> total and longest do not decrease."""


@to_write
@given(case=S.weekly_years())
def test_DS11_a_dry_spell_window_has_less_than_half_its_normal_rain(case):
    """DS11. A cross-check between the weekly and window rules: if all four weeks of a window are dry, the window's rain is
    below 50% of the window's normal, so its deviation is below -50. The converse is false (scanty, <= -60, does not need a
    dry spell). Use rf.window_totals, rf.deviation_pct, rules.dry_weeks, rules.dry_spell_in_window. Then, optional: the
    micro-watershed stage recomputes these from averaged rain (mws.mws_rain), so the same relation holds there."""
