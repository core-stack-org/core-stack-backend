"""The scanty class, and its part in the rain trigger (primer 2.4).

Scanty = a deviation of -60% or worse (rules.SCANTY_DEVIATION), i.e. a window's rain at most 40% of its normal.
Where it shows up: rules.rain_trigger (one of three parts), mws.rfdev_class (the text 'Scanty rf'),
mws.window_triggers (the middle row of its (3, windows, n) result).
oracle.is_scanty / oracle.deviation_class decide the lines exactly (fractions).

A note on the line itself (SC8 in the first plan, decided: a note, not a test). The code computes
(total - normal) / normal * 100 in floating point, so a total that is *not exactly* 40% of the normal in binary can land on
either side of the -60 line. Whole-number pairs that are exactly on the line are decided correctly (S.EXACT_40_PERCENT; SC3
and the scaffold check pin that), and so is anything a clear step away from it. Measured on 20,000 float32 normals (the type
of the weekly rasters) with rain = normal * 0.4: the code and exact arithmetic on the same stored numbers disagree on about
20% (11.6% scanty by the code only, 8.4% the other way); at 39% and 41% of the normal the code is always right. With float64
the code leans scanty (it said scanty for 93% against 25% exactly). The practical effect is nil, since it only concerns
rain within one rounding step of the line, so no test pins it: a strict xfail would record rounding noise and flip if the
formula were ever reordered.
"""
import numpy as np
import pytest
from hypothesis import given, strategies as st

from computing.drought.local import mws, rainfall as rf, rules
from computing.drought.local.properties.dryness import oracle, strategies as S


# A written example, to set the pattern: it goes from rain and normal through the three layers that use the class.
@given(normal=st.floats(min_value=0.1, max_value=500))
def test_SC1_no_rain_is_scanty(normal):
    """SC1. Zero rain against a normal above 0: deviation -100, class 'Scanty rf', and the rain trigger fires on that
    alone (no dry spell, SPI not low). Where the normal is 0 it is not scanty (no deviation, class None)."""
    deviation = rf.deviation_pct(np.array([0.0]), np.array([normal]))
    assert deviation.tolist() == [-100.0]
    assert mws.rfdev_class(deviation).tolist() == ["Scanty rf"]
    assert bool(rules.rain_trigger(False, deviation[0], 0.0)) is True


@given(normal=st.floats(min_value=0.1, max_value=500))
def test_SC2_rain_equal_to_the_normal_is_never_scanty(normal):
    """SC2. Deviation exactly 0, class 'Normal rf', no trigger from the deviation. With normal 0 and rain 0: no deviation,
    class None, still not scanty."""
    deviation = rf.deviation_pct(np.array([normal]), np.array([normal]))
    assert deviation.tolist() == [0.0] and mws.rfdev_class(deviation).tolist() == ["Normal rf"]
    assert not bool(rules.rain_trigger(False, deviation[0], 0.0))
    nothing = rf.deviation_pct(np.array([0.0]), np.array([0.0]))
    assert np.isnan(nothing).all() and mws.rfdev_class(nothing).tolist() == [None]
    assert not bool(rules.rain_trigger(False, nothing[0], 0.0))


@given(case=S.window_pairs())
def test_SC3_scanty_means_at_most_40_percent_of_the_normal(case):
    """SC3. The code's scanty (deviation <= -60) agrees with oracle.is_scanty, for the generator's values (exact numbers,
    including values exactly on the line: see the caution above before asserting on those)."""
    total, normal = case
    deviation = rf.deviation_pct(total, normal)
    for d, t, n in zip(deviation, total, normal):
        assert bool(d <= rules.SCANTY_DEVIATION) == oracle.is_scanty(float(t), float(n)), (t, n, d)


@given(totals=st.tuples(st.floats(0, 500), st.floats(0, 500)), normal=st.floats(0.1, 500))
def test_SC4_more_rain_never_turns_a_window_scanty(totals, normal):
    """SC4. If the wetter of two totals is scanty, so is the drier one."""
    low, high = sorted(totals)
    scanty = lambda t: bool(rf.deviation_pct(np.array([t]), np.array([normal]))[0] <= rules.SCANTY_DEVIATION)
    assert scanty(low) or not scanty(high)


@pytest.mark.parametrize("deviation, expected", [(-100.0, "Scanty rf"), (-60.001, "Scanty rf"), (-60.0, "Scanty rf"), (-59.999, "Deficit rf"),
                                                  (-19.001, "Deficit rf"), (-19.0, "Normal rf"), (-18.999, "Normal rf"), (0.0, "Normal rf"),
                                                  (150.0, "Normal rf"), (float("nan"), None)])
def test_SC5_rfdev_class_cut_offs(deviation, expected):
    """SC5. mws.rfdev_class: <= -60 'Scanty rf'; >= -19 'Normal rf'; otherwise 'Deficit rf'; NaN gives None. Check the
    values -60.001, -60, -59.999, -19.001, -19, -18.999 (the cut-offs are inclusive at -60 and at -19)."""
    assert mws.rfdev_class(np.array([deviation])).tolist() == [expected]


@given(deviation=S.DEVIATIONS)
def test_SC6_scanty_label_and_trigger_agree(deviation):
    """SC6. rfdev_class == 'Scanty rf'  <=>  rules.rain_trigger(False, deviation, nan): the label and the trigger share
    one definition."""
    label = mws.rfdev_class(np.array([deviation]))[0]
    assert (label == "Scanty rf") == bool(rules.rain_trigger(False, deviation, float("nan")))


@given(dry_spell=st.booleans(), deviation=S.DEVIATIONS,
       spi=st.one_of(st.floats(-5, 5), st.sampled_from([-1.5001, -1.5, -1.4999]), st.just(float("nan"))))
def test_SC7_window_triggers_or_to_the_rain_trigger(dry_spell, deviation, spi):
    """SC7. mws.window_triggers(rain) gives the three parts (dry spell, scanty rain, low SPI, in TRIGGER_NAMES order); they OR together to
    rules.rain_trigger on the same inputs, a missing deviation or SPI firing no row. mws.window_triggers repeats the two limits inline
    (deviation <= SCANTY_DEVIATION, spi < SPI_TRIGGER), so this keeps the two copies together. The rule itself (any of the three) is
    rules/test_rain_trigger.py RT1-RT5, not repeated here."""
    rain = {"dry_spell": np.array([[dry_spell]]), "deviation": np.array([[deviation]]), "spi": np.array([[spi]])}
    rows = mws.window_triggers(rain)
    assert mws.TRIGGER_NAMES == ("dry spell", "scanty rain", "SPI") and rows.shape == (3, 1, 1)
    assert bool(rows[0, 0, 0]) == dry_spell
    assert bool(rows.any(axis=0)[0, 0]) == bool(rules.rain_trigger(dry_spell, deviation, spi))
    if np.isnan(deviation):
        assert not rows[1, 0, 0]
    if np.isnan(spi):
        assert not rows[2, 0, 0]
