"""Checks that the scaffolding itself works, so a failing property test points at the code and not at the helpers.
These run (they are not marked to_write)."""
import math

import numpy as np
import pytest
from hypothesis import given, settings, strategies as st

from computing.drought.local import rainfall as rf, rules
from computing.drought.local.properties import reference
from computing.drought.local.properties.dryness import oracle, strategies as S


# ---- the oracle (exact) ----------------------------------------------------------------------------------------------

def test_the_oracle_decides_the_lines_exactly():
    assert oracle.is_dry_week(5.0, 10.0) is False and oracle.is_dry_week(4.99, 10.0) is True
    assert oracle.is_dry_week(0.0, 0.0) is False and oracle.is_dry_week(math.nan, 10.0) is False
    assert oracle.is_scanty(4.0, 10.0) is True and oracle.is_scanty(4.01, 10.0) is False
    assert oracle.is_scanty(0.0, 0.0) is False                    # no deviation where the normal is 0
    assert oracle.deviation_class(0.0, 50.0) == "Scanty rf"
    assert oracle.deviation_class(50.0, 50.0) == "Normal rf"
    assert oracle.deviation_class(30.0, 50.0) == "Deficit rf"     # -40 %
    assert oracle.deviation_class(1.0, 0.0) is None


@pytest.mark.parametrize("normal, total", S.EXACT_40_PERCENT)
def test_the_listed_whole_number_pairs_are_exactly_on_the_scanty_line_in_the_oracle_and_in_the_code(normal, total):
    assert oracle.is_scanty(total, normal) is True and oracle.deviation(total, normal) == -60
    assert float(rf.deviation_pct(np.array([total]), np.array([normal]))[0]) == -60.0


@given(pair=S.week_pairs())
def test_the_oracle_and_the_code_agree_on_dry_weeks_for_whole_and_half_numbers(pair):
    """Not a property of the code: the generator's values are exact, so the two should never differ here."""
    rain, normal = pair
    assert rules.dry_weeks(rain, normal).tolist() == [oracle.is_dry_week(r, n) for r, n in zip(rain, normal)]


@given(pair=S.window_pairs())
def test_the_oracle_and_the_code_agree_on_scanty_away_from_the_line(pair):
    total, normal = pair
    dev = rf.deviation_pct(total, normal)
    for t, n, d in zip(total, normal, dev):
        if math.isnan(t) or n <= 0 or abs(t - 0.4 * n) < 1e-9:          # the line itself is left to the properties
            continue
        assert bool(d <= -60) == oracle.is_scanty(t, n)


# ---- strategies ------------------------------------------------------------------------------------------------------

def test_the_week_generator_reaches_dry_wet_missing_and_zero_normal_weeks():
    seen = set()

    @settings(max_examples=200, database=None)
    @given(pair=S.week_pairs())
    def draw(pair):
        rain, normal = pair
        for r, n in zip(rain, normal):
            seen.add("dry" if oracle.is_dry_week(r, n) else "not dry")
            seen.add("nan normal" if math.isnan(n) else "normal 0" if n == 0 else "normal")
            seen.add("nan rain" if math.isnan(r) else "rain")

    draw()
    assert {"dry", "not dry", "nan normal", "normal 0", "normal", "nan rain", "rain"} <= seen


@given(flags=S.dry_flags())
def test_dry_flags_are_weeks_by_pixels(flags):
    assert flags.ndim == 2 and flags.dtype == bool and 1 <= flags.shape[0] <= 25


def test_the_run_generator_produces_spells_and_non_spells():
    found = []

    @settings(max_examples=100, database=None)
    @given(flags=S.run_flags())
    def draw(flags):
        found.append(int(reference.longest_dry_spell(flags[:, 0].tolist())) >= 4)

    draw()
    assert any(found) and not all(found)


@given(case=S.weekly_years())
def test_a_weekly_year_has_52_weeks(case):
    weekly, normal = case
    assert weekly.shape == normal.shape == (52, 2)
