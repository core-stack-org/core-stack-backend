"""The scanty class, and its part in the rain trigger (primer 2.4).

Scanty = a deviation of -60% or worse (rules.SCANTY_DEVIATION), i.e. a window's rain at most 40% of its normal.
Where it shows up: rules.rain_trigger (one of three parts), mws.rfdev_class (the text 'Scanty rf'),
mws.window_triggers (the middle row of its (3, windows, n) result).
oracle.is_scanty / oracle.deviation_class decide the lines exactly (fractions).

A caution on the line itself: the code computes (total - normal) / normal * 100 in floating point. In a trial of 200,000
random normals about 6% of cases with rain exactly 40% of the normal came out NOT scanty, and 43% of cases a hair above
came out scanty. So test the clear cases (S.window_pairs() and S.EXACT_40_PERCENT are exact), and decide on SC8 how to
treat the line itself.
"""
import numpy as np
import pytest
from hypothesis import given, strategies as st

from computing.drought.local import mws, rainfall as rf, rules
from computing.drought.local.properties.dryness import oracle, strategies as S
from computing.drought.local.properties.scaffold import to_write


# A written example, to set the pattern: it goes from rain and normal through the three layers that use the class.
@given(normal=st.floats(min_value=0.1, max_value=500))
def test_SC1_no_rain_is_scanty_wherever_the_normal_is_above_zero(normal):
    """SC1. Zero rain against a normal above 0: deviation -100, class 'Scanty rf', and the rain trigger fires on that
    alone (no dry spell, SPI not low). Where the normal is 0 it is not scanty (no deviation, class None)."""
    deviation = rf.deviation_pct(np.array([0.0]), np.array([normal]))
    assert deviation.tolist() == [-100.0]
    assert mws.rfdev_class(deviation).tolist() == ["Scanty rf"]
    assert bool(rules.rain_trigger(False, deviation[0], 0.0)) is True


@to_write
@given(normal=st.floats(min_value=0.1, max_value=500))
def test_SC2_rain_equal_to_the_normal_is_never_scanty(normal):
    """SC2. Deviation exactly 0, class 'Normal rf', no trigger from the deviation. With normal 0 and rain 0: no deviation,
    class None, still not scanty."""


@to_write
@given(case=S.window_pairs())
def test_SC3_scanty_means_at_most_40_percent_of_the_normal(case):
    """SC3. The code's scanty (deviation <= -60) agrees with oracle.is_scanty, for the generator's values (exact numbers,
    including values exactly on the line: see the caution above before asserting on those)."""


@to_write
@given(totals=st.tuples(st.floats(0, 500), st.floats(0, 500)), normal=st.floats(0.1, 500))
def test_SC4_more_rain_never_turns_a_window_scanty(totals, normal):
    """SC4. If the wetter of two totals is scanty, so is the drier one."""


@to_write
@given(deviation=S.DEVIATIONS)
def test_SC5_a_deviation_gets_exactly_one_of_three_classes_by_the_cut_offs(deviation):
    """SC5. mws.rfdev_class: <= -60 'Scanty rf'; >= -19 'Normal rf'; otherwise 'Deficit rf'; NaN gives None. Check the
    values -60.001, -60, -59.999, -19.001, -19, -18.999 (the cut-offs are inclusive at -60 and at -19)."""


@to_write
@given(deviation=st.floats(-100, 200))
def test_SC6_the_scanty_text_and_the_scanty_trigger_always_agree(deviation):
    """SC6. rfdev_class == 'Scanty rf'  <=>  rules.rain_trigger(False, deviation, nan): the label and the trigger share
    one definition."""


@to_write
@given(dry_spell=st.booleans(), deviation=S.DEVIATIONS, spi=st.one_of(st.floats(-5, 5), st.just(float("nan"))))
def test_SC7_window_triggers_rows_or_together_to_the_rain_trigger(dry_spell, deviation, spi):
    """SC7. mws.window_triggers(rain) gives the three parts (dry spell, scanty rain, low SPI, in TRIGGER_NAMES order); they OR together to
    rules.rain_trigger on the same inputs, a missing deviation or SPI firing no row. mws.window_triggers repeats the two limits inline
    (deviation <= SCANTY_DEVIATION, spi < SPI_TRIGGER), so this keeps the two copies together. The rule itself (any of the three) is
    rules/test_rain_trigger.py RT1-RT5, not repeated here."""


@to_write
def test_SC8_the_line_itself_what_the_code_does_with_exactly_40_percent():
    """SC8. Decide: pin the float behaviour as a strict xfail 'finding', or accept it in a note. Use a random normal (not
    the whole-number pairs, which are exact) with rain = 0.4 * normal, and count how often the code says not scanty."""
