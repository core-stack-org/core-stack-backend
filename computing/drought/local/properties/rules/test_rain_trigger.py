"""The rain trigger of a window: a dry spell, scanty rain, or a low SPI (primer 2.8).

rules.rain_trigger(dry_spell, deviation, spi): True if the window has a dry spell (all of its 4 weeks dry), OR its rainfall deviation is
-60 % or worse (deviation <= -60), OR its SPI is below -1.5; deviation and SPI that are missing (NaN) do not fire their part. The
parts themselves (what a dry week is, the deviation from the window totals, the SPI) are in dryness/; this file is about how they combine.
Start from: oracle.rain_trigger (one window); S.DEVIATIONS-like values: use dryness' strategies for the deviation, and spi values around -1.5.
"""
import numpy as np
import pytest
from hypothesis import given, strategies as st

from computing.drought.local import rules
from computing.drought.local.properties.rules import oracle, strategies as S
from computing.drought.local.properties.scaffold import to_write

DEVIATION = st.one_of(st.floats(-100, 200), st.sampled_from([-100.0, -60.001, -60.0, -59.999, -19.0, 0.0, float("nan")]))
SPI = st.one_of(st.floats(-4, 4), st.sampled_from([-4.0, -1.5001, -1.5, -1.4999, 0.0, float("nan")]))


@to_write
@given(dry_spell=st.booleans(), deviation=DEVIATION, spi=SPI)
def test_RT1_the_trigger_is_a_dry_spell_or_scanty_rain_or_a_low_spi(dry_spell, deviation, spi):
    """RT1. rules.rain_trigger equals oracle.rain_trigger for one window, and for arrays of windows at once."""


@to_write
@given(deviation=DEVIATION, spi=SPI)
def test_RT2_a_dry_spell_alone_is_enough_and_nothing_else_can_take_it_away(deviation, spi):
    """RT2. With dry_spell True the trigger is True whatever the deviation and SPI (even missing); likewise scanty rain alone, a low SPI alone."""


@to_write
@given(deviation=st.floats(-59.99, 500), spi=st.floats(-1.5, 5))
def test_RT3_with_no_dry_spell_no_scanty_rain_and_no_low_spi_there_is_no_trigger(deviation, spi):
    """RT3. deviation above -60 and SPI of -1.5 or more and no dry spell: False."""


@to_write
def test_RT4_the_two_limits_are_on_opposite_sides_scanty_includes_minus_60_and_the_spi_excludes_minus_1_5():
    """RT4. deviation -60.0 fires (<=) and -59.999 does not; SPI -1.5 does not fire (<) and -1.5001 does. Exact numbers, no arithmetic."""


@to_write
@given(dry_spell=st.booleans(), deviation=DEVIATION, spi=SPI)
def test_RT5_a_missing_deviation_or_spi_never_fires_its_part(dry_spell, deviation, spi):
    """RT5. NaN deviation and NaN SPI with no dry spell: False. Observation: a missing dry_spell given as NaN counts as True (np.asarray(nan, bool));
    it is a bool in the pipeline (rules.dry_spell_in_window), so pin as the contract: pass booleans."""


@to_write
@given(dry_spell=st.booleans(), deviation=DEVIATION, spi=SPI, drop=st.floats(0, 50), more=st.floats(0, 2))
def test_RT6_a_worse_window_never_loses_its_trigger(dry_spell, deviation, spi, drop, more):
    """RT6. Lower the deviation, lower the SPI, or turn the dry spell on: the trigger never goes from True to False."""


@to_write
def test_RT7_the_units_are_percent_for_the_deviation_and_standard_deviations_for_the_spi():
    """RT7. The SPI is passed as the SPI itself (-1.5), not x100: the rainfall file stores spi x 100 and mws divides by 100 before calling
    (mws.season_layer); classify reads the stored trigger instead. A value of -150 would always fire: pin that the callers divide."""
