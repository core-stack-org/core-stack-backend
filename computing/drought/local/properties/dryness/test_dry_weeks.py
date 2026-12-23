"""Dry weeks (primer 2.4): rules.dry_weeks(week_rain, week_normal) = week_rain < week_normal * 50 / 100.

oracle.is_dry_week decides it exactly (fractions). Start from S.week_pairs(): (rain, normal) arrays with the rain around
half the normal, some NaN, and some normals 0.
A caution on the exact 50% line: with arbitrary float64 numbers `normal * 50 / 100` can sit one rounding step above
normal / 2, so rain exactly half the normal is then counted dry (first-draft finding, ~7% of random float64 values; none in
200,000 float32 values, which is what the weekly rasters are). The generator's whole and half numbers are exact.
"""
import numpy as np
import pytest
from hypothesis import given, strategies as st

from computing.drought.local import rules
from computing.drought.local.properties.dryness import oracle, strategies as S
from computing.drought.local.properties.scaffold import to_write


@to_write
@given(pair=S.week_pairs())
def test_DW1_a_week_is_dry_when_its_rain_is_below_half_its_normal(pair):
    """DW1. rules.dry_weeks equals oracle.is_dry_week element by element, including the weeks exactly at 50%."""


@to_write
@given(half=st.integers(1, 5000))
def test_DW2_exactly_half_the_normal_is_not_dry_and_a_hair_below_it_is(half):
    """DW2. normal = 2 * half: rain = half is not dry; np.nextafter(half, 0) is dry."""


@to_write
@given(rain=st.integers(0, 100).map(float))
def test_DW3_a_week_with_no_normal_rain_is_never_dry_and_no_rain_against_a_normal_is_dry(rain):
    """DW3. normal 0: not dry for any rain (0 < 0 is false). normal > 0 and rain 0: dry."""


@to_write
@given(pair=S.week_pairs(), scale=st.sampled_from([0.5, 2.0, 4.0]))
def test_DW4_dryness_does_not_depend_on_the_unit_of_rain(pair, scale):
    """DW4. Scale rain and normal by the same factor: the same flags (powers of two are exact; for other factors keep away
    from the 50% line)."""


@to_write
@given(pair=S.week_pairs(), more=st.floats(0, 50))
def test_DW5_more_rain_never_makes_a_week_dry_and_a_bigger_normal_never_makes_it_less_dry(pair, more):
    """DW5. Add rain: a dry week may stop being dry, a not-dry week stays not dry. Raise the normal: the reverse."""


@to_write
@given(pair=S.week_pairs())
def test_DW6_a_missing_rain_or_normal_is_not_dry(pair):
    """DW6. NaN in either gives False (a comparison with NaN is false): missing data is never read as a dry week."""


@to_write
@given(pair=S.week_pairs())
def test_DW7_it_works_element_by_element_on_any_shape_and_on_a_single_number(pair):
    """DW7. Same flags whether the weeks are given as a list, a 1-D array, reshaped (n, 1), or one at a time."""


@to_write
@given(case=S.weekly_years())
def test_DW8_it_is_applied_to_whole_years_of_weeks_unchanged(case):
    """DW8. rules.dry_weeks on the (52, cells) weekly and normal arrays gives (52, cells) flags equal to the per-week oracle."""
