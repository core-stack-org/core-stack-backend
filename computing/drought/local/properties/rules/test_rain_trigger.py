"""The rain trigger of a window: a dry spell, scanty rain, or a low SPI (primer 2.8).

rules.rain_trigger(dry_spell, deviation, spi): True if the window has a dry spell (all of its 4 weeks dry), OR its rainfall deviation is
-60 % or worse (deviation <= -60), OR its SPI is below -1.5; deviation and SPI that are missing (NaN) do not fire their part. The
parts themselves (what a dry week is, the deviation from the window totals, the SPI) are in dryness/; this file is about how they combine.
Start from: oracle.rain_trigger (one window); S.DEVIATIONS-like values: use dryness' strategies for the deviation, and spi values around -1.5.
"""
import numpy as np
from hypothesis import given, strategies as st

from computing.drought.local import mws, rules
from computing.drought.local.properties.rules import oracle

DEVIATION = st.one_of(st.floats(-100, 200), st.sampled_from([-100.0, -60.001, -60.0, -59.999, -19.0, 0.0, float("nan")]))
SPI = st.one_of(st.floats(-4, 4), st.sampled_from([-4.0, -1.5001, -1.5, -1.4999, 0.0, float("nan")]))


def fires(dry_spell, deviation, spi):
    return bool(rules.rain_trigger(dry_spell, deviation, spi))


@given(windows=st.lists(st.tuples(st.booleans(), DEVIATION, SPI), min_size=1, max_size=8))
def test_RT1_matches_the_oracle(windows):
    """RT1. rules.rain_trigger equals oracle.rain_trigger for one window, and for arrays of windows at once."""
    for dry_spell, deviation, spi in windows:
        assert fires(dry_spell, deviation, spi) == oracle.rain_trigger(dry_spell, deviation, spi)
    dry_spell, deviation, spi = (np.array(column) for column in zip(*windows))
    assert rules.rain_trigger(dry_spell, deviation, spi).tolist() == [oracle.rain_trigger(*w) for w in windows]


@given(deviation=DEVIATION, spi=SPI, scanty=st.floats(-100, -60), low_spi=st.floats(-4, -1.5, exclude_max=True))
def test_RT2_any_one_part_fires_alone(deviation, spi, scanty, low_spi):
    """RT2. With dry_spell True the trigger is True whatever the deviation and SPI (even missing); likewise scanty rain alone, a low SPI alone."""
    assert fires(True, deviation, spi)
    assert fires(False, scanty, spi)
    assert fires(False, deviation, low_spi)


@given(deviation=st.floats(-59.999, 500), spi=st.floats(-1.5, 5))
def test_RT3_no_part_no_trigger(deviation, spi):
    """RT3. deviation above -60 and SPI of -1.5 or more and no dry spell: False."""
    assert not fires(False, deviation, spi)


def test_RT4_exact_limits():
    """RT4. deviation -60.0 fires (<=) and -59.999 does not; SPI -1.5 does not fire (<) and -1.5001 does. Exact numbers, no arithmetic."""
    assert fires(False, -60.0, 0.0) and fires(False, -60.001, 0.0)
    assert not fires(False, -59.999, 0.0)
    assert not fires(False, 0.0, -1.5) and not fires(False, 0.0, -1.4999)
    assert fires(False, 0.0, -1.5001)


@given(dry_spell=st.booleans(), deviation=DEVIATION, spi=SPI)
def test_RT5_missing_values_never_fire(dry_spell, deviation, spi):
    """RT5. NaN deviation and NaN SPI with no dry spell: False. The dry spell is a bool in the pipeline (rules.dry_spell_in_window), so it is
    generated as a bool here: a NaN passed as dry_spell would count as True (np.asarray(nan, bool)), which is not a case the code meets."""
    nan = float("nan")
    assert fires(dry_spell, nan, spi) == fires(dry_spell, 1000.0, spi)      # a missing deviation acts like a calm one
    assert fires(dry_spell, deviation, nan) == fires(dry_spell, deviation, 100.0)
    assert fires(dry_spell, nan, nan) == dry_spell


@given(dry_spell=st.booleans(), deviation=DEVIATION, spi=SPI, drop=st.floats(0, 50), more=st.floats(0, 2), turn_on=st.booleans())
def test_RT6_worse_never_loses_the_trigger(dry_spell, deviation, spi, drop, more, turn_on):
    """RT6. Lower the deviation, lower the SPI, or turn the dry spell on: the trigger never goes from True to False."""
    if fires(dry_spell, deviation, spi):
        assert fires(dry_spell or turn_on, deviation - drop, spi - more)


def test_RT7_spi_is_not_scaled():
    """RT7. The SPI is passed as the SPI itself (-1.5), not x100: the rainfall file stores spi x100 and mws divides by 100 before calling
    (mws.season_layer); classify reads the stored trigger instead. A value of -150 would always fire: pin that the callers divide.
    Pinned here through mws.mws_rain, which takes the SPI in SPI units and gives the trigger (season_layer, which does the division, reads files)."""
    assert not fires(False, 0.0, -0.5) and fires(False, 0.0, -50.0)     # the stored x100 value would fire on a mild SPI
    n = 3
    calm = np.ones((52, n))
    triggers = lambda spi: mws.mws_rain(2020, np.full(n, 150.0), calm, calm, np.full((len(mws.WINDOW_STARTS), n), spi))["triggers"]
    assert not triggers(-0.5).any()
    assert triggers(-1.6).all()
    assert triggers(-50.0).all()        # what passing the stored value (-0.5 x 100) would do
