"""Dry spells (primer 2.4).

rules.dry_spell_in_window(dry)   dry[0:4] are a window's weeks; a spell needs all four dry.
rules.dry_spell_weeks(dry)       weeks that lie inside a run of 4 or more dry weeks (a week in two runs counts once).
rules.longest_dry_spell(dry)     length of the longest run of dry weeks if it is 4 or more, else 0.
rainfall.season_dry_spells(dry, onset_week)  the same two numbers over weeks 19-43, counting dry weeks from the onset week on.
dry is (weeks, pixels) booleans. reference.dry_spell_total / reference.longest_dry_spell are independent run-by-run oracles.
Start from: S.dry_flags() (random), S.run_flags() (runs of 1-8 dry weeks, so spells are common), S.ONSET_WEEKS.
"""
import numpy as np
from hypothesis import given, strategies as st

from computing.drought.local import rainfall as rf, rules
from computing.drought.local.properties import reference
from computing.drought.local.properties.dryness import strategies as S


def columns(dry):
    return [[bool(w) for w in dry[:, j]] for j in range(dry.shape[1])]


@given(dry=S.dry_flags(min_weeks=4, max_weeks=8))
def test_DS1_a_spell_needs_all_four_weeks_dry(dry):
    """DS1. dry_spell_in_window(dry) == all four first rows dry; rows after the fourth are ignored."""
    got = rules.dry_spell_in_window(dry).tolist()
    assert got == [all(col[:4]) for col in columns(dry)]
    tail_flipped = dry.copy()
    tail_flipped[4:] = ~tail_flipped[4:]
    assert rules.dry_spell_in_window(tail_flipped).tolist() == got


@given(dry=S.dry_flags())
def test_DS2_total_and_longest_match_the_run_oracle(dry):
    """DS2. For each pixel's column: dry_spell_weeks == reference.dry_spell_total, longest_dry_spell == reference.longest_dry_spell."""
    total, longest = rules.dry_spell_weeks(dry), rules.longest_dry_spell(dry)
    assert total.tolist() == [reference.dry_spell_total(col) for col in columns(dry)]
    assert longest.tolist() == [reference.longest_dry_spell(col) for col in columns(dry)]
    assert total.dtype == longest.dtype == np.uint8


@given(length=st.integers(0, 25))
def test_DS3_a_run_is_a_spell_from_four_weeks(length):
    """DS3. A single run of `length` dry weeks: total and longest are both `length` if length >= 4, else both 0."""
    dry = np.zeros((30, 1), dtype=bool)
    dry[3:3 + length] = True
    expected = length if length >= 4 else 0
    assert rules.dry_spell_weeks(dry).tolist() == rules.longest_dry_spell(dry).tolist() == [expected]


@given(dry=S.dry_flags())
def test_DS4_longest_is_within_total_is_within_dry_weeks(dry):
    """DS4. longest <= total <= dry weeks; longest is 0 or at least 4; longest == 0  <=>  total == 0."""
    total, longest = rules.dry_spell_weeks(dry).astype(int), rules.longest_dry_spell(dry).astype(int)
    assert (longest <= total).all() and (total <= dry.sum(axis=0)).all()
    assert ((longest == 0) | (longest >= 4)).all()
    assert ((longest == 0) == (total == 0)).all()


@given(a=st.integers(4, 10), b=st.integers(4, 10))
def test_DS5_one_wet_week_splits_a_run(a, b):
    """DS5. Two runs of >= 4 with a wet week between count both in the total but only the longer as the longest; if the
    gap is a dry week they merge and the longest is the sum."""
    split = np.array([[True] * a + [False] + [True] * b]).T
    merged = np.array([[True] * a + [True] + [True] * b]).T
    assert (rules.dry_spell_weeks(split).item(), rules.longest_dry_spell(split).item()) == (a + b, max(a, b))
    assert (rules.dry_spell_weeks(merged).item(), rules.longest_dry_spell(merged).item()) == (a + b + 1, a + b + 1)


@given(dry=S.dry_flags())
def test_DS6_time_running_backwards_changes_nothing(dry):
    """DS6. dry[::-1] gives the same total and the same longest."""
    assert rules.dry_spell_weeks(dry[::-1]).tolist() == rules.dry_spell_weeks(dry).tolist()
    assert rules.longest_dry_spell(dry[::-1]).tolist() == rules.longest_dry_spell(dry).tolist()


@given(dry=S.dry_flags(), week=st.integers(0, 24))
def test_DS7_one_more_dry_week_never_shortens_a_spell(dry, week):
    """DS7. Set one week to dry: total and longest do not decrease."""
    drier = dry.copy()
    drier[week % dry.shape[0]] = True
    assert (rules.dry_spell_weeks(drier) >= rules.dry_spell_weeks(dry)).all()
    assert (rules.longest_dry_spell(drier) >= rules.longest_dry_spell(dry)).all()


@given(dry=S.dry_flags(min_weeks=4))
def test_DS8_a_spell_means_four_dry_weeks_in_a_row(dry):
    """DS8. total > 0  <=>  some run of four consecutive rows is all dry (some window start has dry_spell_in_window True)."""
    some_window = np.any([rules.dry_spell_in_window(dry[start:start + 4]) for start in range(dry.shape[0] - 3)], axis=0)
    assert (rules.dry_spell_weeks(dry) > 0).tolist() == some_window.tolist()


def counted(flags, onset, noise):
    """The flags, with everything the season does not count (before the onset week, outside weeks 19-43) replaced by noise."""
    flags, noise = np.array(flags), np.array(noise)
    weeks_ = np.arange(1, 53)
    keep = (weeks_ >= onset) & (weeks_ >= 19) & (weeks_ <= 43)
    return flags, np.where(keep, flags, noise), keep


@given(flags=st.lists(st.booleans(), min_size=52, max_size=52), onset=S.ONSET_WEEKS, noise=st.lists(st.booleans(), min_size=52, max_size=52))
def test_DS9_only_season_weeks_from_onset_count(flags, onset, noise):
    """DS9. rainfall.season_dry_spells on (52, 1) flags: changing flags in weeks before the onset week, or outside weeks
    19-43, changes nothing; with onset = inf (no onset) both numbers are 0."""
    flags, noisy, keep = counted(flags, onset, noise)
    total, longest = rf.season_dry_spells(flags.reshape(52, 1), np.array([onset]))
    assert (total.item(), longest.item()) == (reference.dry_spell_total(list(flags[keep])), reference.longest_dry_spell(list(flags[keep])))
    assert (total.tolist(), longest.tolist()) == tuple(x.tolist() for x in rf.season_dry_spells(noisy.reshape(52, 1), np.array([onset])))
    if onset == float("inf"):
        assert (total.item(), longest.item()) == (0, 0)


@given(onset=st.integers(19, 38), length=st.integers(4, 6), before=st.integers(4, 6))      # 38 + 6 - 1 = 43: the run ends by the last season week
def test_DS9b_a_spell_starting_on_the_onset_counts(onset, length, before):
    """DS9b. The onset week itself is counted. A run of `length` dry weeks starting on the onset week counts in full; the same run
    ending the week before the onset counts for nothing (the case DS9's random flags rarely build)."""
    on, off = np.zeros((52, 1), dtype=bool), np.zeros((52, 1), dtype=bool)
    on[onset - 1:onset - 1 + length] = True
    off[onset - 1 - before:onset - 1] = True
    assert [x.item() for x in rf.season_dry_spells(on, np.array([float(onset)]))] == [length, length]
    assert [x.item() for x in rf.season_dry_spells(off, np.array([float(onset)]))] == [0, 0]


@given(flags=st.lists(st.booleans(), min_size=52, max_size=52), onsets=st.tuples(S.ONSET_WEEKS, S.ONSET_WEEKS))
def test_DS10_an_earlier_onset_never_counts_less(flags, onsets):
    """DS10. Earlier onset week -> more weeks looked at -> total and longest do not decrease."""
    early, late = min(onsets), max(onsets)
    dry = np.array(flags).reshape(52, 1)
    total_early, longest_early = rf.season_dry_spells(dry, np.array([early]))
    total_late, longest_late = rf.season_dry_spells(dry, np.array([late]))
    assert total_early.item() >= total_late.item() and longest_early.item() >= longest_late.item()


@given(case=S.weekly_years())
def test_DS11_a_spell_window_is_below_half_its_normal(case):
    """DS11. A cross-check between the weekly and window rules: if all four weeks of a window are dry, the window's rain is
    below 50% of the window's normal, so its deviation is below -50. The converse is false (scanty, <= -60, does not need a
    dry spell). Use rf.window_totals, rf.deviation_pct, rules.dry_weeks, rules.dry_spell_in_window. Then, optional: the
    micro-watershed stage recomputes these from averaged rain (mws.mws_rain), so the same relation holds there."""
    weekly, normal = case
    deviation = rf.deviation_pct(rf.window_totals(weekly), rf.window_totals(normal))
    dry = rules.dry_weeks(weekly, normal)
    for i, start in enumerate(rf.WINDOW_STARTS):
        spell = rules.dry_spell_in_window(dry[start - 1:start + 3])
        assert (deviation[i][spell] < -50).all()
    # a window with no rain at all against a normal is the clearest case: a spell, and a deviation of -100
    still = np.zeros((52, 1))
    dry_still = rules.dry_weeks(still, np.full((52, 1), 20.0))
    assert rules.dry_spell_in_window(dry_still[18:22]).all()
    assert rf.deviation_pct(rf.window_totals(still), rf.window_totals(np.full((52, 1), 20.0)))[0].tolist() == [-100.0]
