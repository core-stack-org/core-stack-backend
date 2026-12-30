"""Dry weeks (primer 2.4): rules.dry_weeks(week_rain, week_normal) = week_rain < week_normal * 50 / 100.

oracle.is_dry_week decides it exactly (fractions). Start from S.week_pairs(): (rain, normal) arrays with the rain around
half the normal, some NaN, and some normals 0.
A caution on the exact 50% line: with arbitrary float64 numbers `normal * 50 / 100` can sit one rounding step above
normal / 2, so rain exactly half the normal is then counted dry (first-draft finding, ~7% of random float64 values; none in
200,000 float32 values, which is what the weekly rasters are). The generator's whole and half numbers are exact.
"""
import numpy as np
from hypothesis import given, strategies as st

from computing.drought.local import rules
from computing.drought.local.properties.dryness import oracle, strategies as S


def flags(rain, normal):
    return rules.dry_weeks(rain, normal)


@given(pair=S.week_pairs())
def test_DW1_dry_below_half_the_normal(pair):
    """DW1. rules.dry_weeks equals oracle.is_dry_week element by element, including the weeks exactly at 50%."""
    rain, normal = pair
    assert flags(rain, normal).tolist() == [oracle.is_dry_week(float(r), float(n)) for r, n in zip(rain, normal)]


@given(half=st.integers(1, 5000))
def test_DW2_exactly_half_is_not_dry(half):
    """DW2. normal = 2 * half: rain = half is not dry; np.nextafter(half, 0) is dry."""
    normal = 2.0 * half
    assert not bool(flags(float(half), normal))
    assert bool(flags(float(np.nextafter(half, 0)), normal))


@given(rain=st.integers(0, 100).map(float), normal=st.integers(1, 200).map(float))
def test_DW3_no_normal_is_never_dry(rain, normal):
    """DW3. normal 0: not dry for any rain (0 < 0 is false). normal > 0 and rain 0: dry."""
    assert not bool(flags(rain, 0.0))
    assert bool(flags(0.0, normal))


@given(pair=S.week_pairs(), scale=st.sampled_from([0.5, 2.0, 4.0]))
def test_DW4_the_unit_of_rain_does_not_matter(pair, scale):
    """DW4. Scale rain and normal by the same factor: the same flags (powers of two are exact; for other factors keep away
    from the 50% line)."""
    rain, normal = pair
    assert flags(rain * scale, normal * scale).tolist() == flags(rain, normal).tolist()


@given(pair=S.week_pairs(), more=st.floats(0, 50))
def test_DW5_more_rain_never_makes_a_week_drier(pair, more):
    """DW5. Add rain: a dry week may stop being dry, a not-dry week stays not dry. Raise the normal: the reverse."""
    rain, normal = pair
    dry = flags(rain, normal)
    wetter = flags(rain + more, normal)
    assert not np.any(wetter & ~dry)                                      # nothing becomes dry because it rained more
    assert not np.any(dry & ~flags(rain, normal + more))                  # nothing stops being dry because the normal is higher


@given(pair=S.week_pairs())
def test_DW6_missing_is_not_dry(pair):
    """DW6. NaN in either gives False (a comparison with NaN is false): missing data is never read as a dry week."""
    rain, normal = pair
    assert not flags(rain, normal)[np.isnan(rain) | np.isnan(normal)].any()


@given(pair=S.week_pairs())
def test_DW7_any_shape_and_single_numbers(pair):
    """DW7. Same flags whether the weeks are given as a list, a 1-D array, reshaped (n, 1), or one at a time."""
    rain, normal = pair
    expected = flags(rain, normal).tolist()
    assert flags(rain.tolist(), normal.tolist()).tolist() == expected
    assert flags(rain.reshape(-1, 1), normal.reshape(-1, 1)).reshape(-1).tolist() == expected
    assert [bool(flags(float(r), float(n))) for r, n in zip(rain, normal)] == expected


@given(case=S.weekly_years())
def test_DW8_whole_years_of_weeks(case):
    """DW8. rules.dry_weeks on the (52, cells) weekly and normal arrays gives (52, cells) flags equal to the per-week oracle."""
    weekly, normal = case
    got = flags(weekly, normal)
    assert got.shape == weekly.shape == (52, 2) and got.dtype == bool
    assert got.tolist() == [[oracle.is_dry_week(float(weekly[w, c]), float(normal[w, c])) for c in range(2)] for w in range(52)]
