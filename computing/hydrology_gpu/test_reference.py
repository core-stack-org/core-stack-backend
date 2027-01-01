"""Properties of the plain-NumPy runoff reference (reference.py), per pixel: from soil, land cover and slope to a
retention S, and from rain and S to runoff Q.

These test the REFERENCE, the oracle. test_against_real_code.py then checks the real code agrees with it. A property
that fails here usually means the reference (or your reading of the primer) is wrong, not the real code.

The ideas, in the order the primer introduces them (hardening/hydrology/primer, chapter "Hydrology"):
  curve number CN (0-100; higher = more runoff)  ->  retention S = 25400/CN - 254 mm (the room left in the ground)
  rain today P, rain of the five days before P5  ->  runoff Q in mm, with Ia = 0.2 S (P5 only picks which S)
"""
import numpy as np
import pytest
from hypothesis import assume, given, strategies as st

from computing.hydrology_gpu.reference import (
    CN2_TABLE,
    DRY_LIMIT_MM,
    NORMAL_LIMIT_MM,
    dry_curve_number,
    normal_curve_number,
    retention,
    retentions,
    runoff_depth,
    slope_adjusted_curve_number,
    wet_curve_number,
)

CURVE_NUMBERS = st.floats(min_value=0.0, max_value=100.0)
GROUND_CURVE_NUMBERS = st.floats(min_value=30.0, max_value=100.0)      # land that can hold some water
RAIN = st.floats(min_value=0.0, max_value=300.0)
RETENTION = st.floats(min_value=0.0, max_value=600.0)
SLOPE_FRACTION = st.floats(min_value=0.0, max_value=1.5)


# ----------------------------------------------------------------------------------------------------
# 0. An example test, to show the imports work.
# ----------------------------------------------------------------------------------------------------

def test_the_primer_example_pixel():
    """Crop (class 4) on soil B (2), slope 5%: CN 75 and a normal-ground retention of 84.7 mm (primer, section 2.4)."""
    s_dry, s_normal, s_wet = retentions([[2]], [[4]], [[0.05]])
    assert s_normal[0, 0] == pytest.approx(84.7, abs=0.05)


def test_a_worked_runoff_example():
    """The same pixel with 50 mm of rain today and 45 mm in the five days before: 45 mm is above 35, so normal
    ground (S = 84.7 mm, Ia = 16.9 mm) and Q = (50 - 16.9)^2 / (50 - 16.9 + 84.7) = 9.29 mm.

    This pins the formula's shape, DECISION D1 in reference.py. If the formula is changed on purpose, change this test
    and the primer with it.
    """
    s_dry, s_normal, s_wet = retentions([[2]], [[4]], [[0.05]])
    assert np.asarray(runoff_depth(50.0, 45.0, s_dry, s_normal, s_wet))[0, 0] == pytest.approx(9.29, abs=0.01)


# ----------------------------------------------------------------------------------------------------
# 1. Easiest: single numbers, no arrays. The table and the curve-number formulas.
# ----------------------------------------------------------------------------------------------------

def test_every_table_entry_is_a_valid_curve_number():
    """Every entry of CN2_TABLE is between 0 and 100; and 0 exactly for water (class 0), flooded vegetation
    (class 3) and for 'no data' soil (group 0).
    """
    assert ((CN2_TABLE >= 0) & (CN2_TABLE <= 100)).all()
    assert (CN2_TABLE[:, 0] == 0).all()    # water
    assert (CN2_TABLE[:, 3] == 0).all()    # flooded vegetation
    assert (CN2_TABLE[0, :] == 0).all()    # no-data soil


@given(cn=GROUND_CURVE_NUMBERS)
def test_dry_is_never_wetter_than_normal_which_is_never_wetter_than_wet(cn):
    """For a curve number in 30-100: dry_curve_number(cn) <= cn <= wet_curve_number(cn).
    """
    dry, wet = dry_curve_number(cn), wet_curve_number(cn)
    assert dry <= cn or np.isclose(dry, cn)
    assert cn <= wet or np.isclose(cn, wet)


@given(cn=CURVE_NUMBERS)
def test_retention_is_never_negative(cn):
    """retention(cn) >= 0 for any curve number from 0 to 100, and never above 25400/30 - 254 = 592.67 mm.
    """
    s = retention(cn)
    assert 0 <= s <= 25400 / 30 - 254 + 1e-9


@given(low=GROUND_CURVE_NUMBERS, high=GROUND_CURVE_NUMBERS)
def test_a_higher_curve_number_leaves_less_room(low, high):
    """If low <= high then retention(low) >= retention(high): more runoff-prone ground holds less water.
    """
    low, high = sorted((low, high))
    assert retention(low) >= retention(high) or np.isclose(retention(low), retention(high))


def test_water_has_no_room_at_all():
    """A curve number of 0 (water in the table), and anything up to 10, gives a retention of exactly 0.
    """
    assert retention(0.0) == 0
    assert retention(10.0) == 0


@given(soil=st.integers(min_value=-5, max_value=20), lulc=st.integers(min_value=-5, max_value=20))
def test_any_soil_and_land_cover_code_gives_a_table_value(soil, lulc):
    """Out-of-range codes (negative, or the dual soil groups 11-14) are clipped into the table, never an error: the
    answer is always one of the table's entries (DECISION D2 in reference.py)."""
    cn = normal_curve_number(np.array([[soil]]), np.array([[lulc]]))[0, 0]
    assert cn in CN2_TABLE


@given(lulc=st.integers(min_value=0, max_value=7))
def test_no_data_soil_and_the_dual_groups_count_as_group_d(lulc):
    """Soil group 0 (no data: mostly rock and ice) and the dual groups 11-14 (water table close to the surface) get the
    curve number of group D, the highest runoff potential (DECISION D2 in reference.py)."""
    as_d = normal_curve_number(np.array([[4]]), np.array([[lulc]]))
    for soil in (0, 11, 12, 13, 14):
        assert normal_curve_number(np.array([[soil]]), np.array([[lulc]])) == as_d


# ----------------------------------------------------------------------------------------------------
# 2. The slope adjustment.
# ----------------------------------------------------------------------------------------------------

@given(cn2=GROUND_CURVE_NUMBERS)
def test_a_slope_of_about_five_percent_leaves_the_table_value_alone(cn2):
    """The adjustment `1 - 2 exp(-13.86 s)` is zero when s = ln(2)/13.86 = 0.05001: so the table value stands.
    """
    assert np.isclose(slope_adjusted_curve_number(cn2, np.log(2) / 13.86), cn2)


@given(cn2=GROUND_CURVE_NUMBERS, flatter=SLOPE_FRACTION, steeper=SLOPE_FRACTION)
def test_steeper_ground_has_a_higher_curve_number(cn2, flatter, steeper):
    """For s1 <= s2: slope_adjusted_curve_number(cn2, s1) <= slope_adjusted_curve_number(cn2, s2).
    """
    flatter, steeper = sorted((flatter, steeper))
    assert slope_adjusted_curve_number(cn2, flatter) <= slope_adjusted_curve_number(cn2, steeper) + 1e-9


@given(
    p=RAIN,
    s_dry=RETENTION,
    s_normal=RETENTION,
    s_wet=RETENTION,
    p5=st.one_of(
        st.floats(min_value=0.0, max_value=DRY_LIMIT_MM),
        st.floats(min_value=DRY_LIMIT_MM, max_value=NORMAL_LIMIT_MM, exclude_min=True),
        st.floats(min_value=NORMAL_LIMIT_MM, max_value=300.0, exclude_min=True),
    ),
)
def test_the_five_day_rain_only_picks_which_retention_is_used(p, s_dry, s_normal, s_wet, p5):
    """Runoff with three different retentions equals runoff with the one retention that P5 selects used for all three:
    up to 35 mm of P5 the dry one, above 35 and up to 52.5 mm the normal one, above 52.5 mm the wet one. The edges
    belong to the drier class (35.0 is dry, 52.5 is normal). P5 has no other effect (DECISION D1).
    """
    chosen = s_dry if p5 <= DRY_LIMIT_MM else s_normal if p5 <= NORMAL_LIMIT_MM else s_wet
    assert runoff_depth(p, p5, s_dry, s_normal, s_wet) == runoff_depth(p, p5, chosen, chosen, chosen)


# ----------------------------------------------------------------------------------------------------
# 3. Runoff for one pixel and one day. Arrays of any shape work: `runoff_depth` broadcasts.
# ----------------------------------------------------------------------------------------------------

@given(p=RAIN, p5=RAIN, s=RETENTION)
def test_runoff_is_between_zero_and_the_rain_that_fell(p, p5, s):
    """0 <= Q <= P for any rain, any five-day rain and any retention (use the same S for dry, normal and wet).
    """
    q = runoff_depth(p, p5, s, s, s)
    assert 0 <= q
    assert q <= p or np.isclose(q, p)


@given(p=RAIN, p5=RAIN, s=RETENTION)
def test_no_runoff_until_the_initial_abstraction_is_used_up(p, p5, s):
    """If P < 0.2 S, then Q = 0 exactly.
    """
    assume(p < 0.2 * s)
    assert runoff_depth(p, p5, s, s, s) == 0


@given(p=RAIN, p5=RAIN, s=RETENTION)
def test_runoff_never_exceeds_the_rain_after_the_initial_abstraction(p, p5, s):
    """Q <= P - 0.2 S, which is stronger than Q <= P (when P >= 0.2 S).
    """
    assume(p >= 0.2 * s)
    q = runoff_depth(p, p5, s, s, s)
    assert q <= p - 0.2 * s or np.isclose(q, p - 0.2 * s)


@given(low=RAIN, high=RAIN, p5=RAIN, s=RETENTION)
def test_more_rain_today_never_gives_less_runoff(low, high, p5, s):
    """For fixed P5 and S: P1 <= P2 implies Q(P1) <= Q(P2).
    """
    low, high = sorted((low, high))
    assert runoff_depth(low, p5, s, s, s) <= runoff_depth(high, p5, s, s, s) + 1e-9


@given(p=RAIN, s=RETENTION, p5_low=st.floats(0, DRY_LIMIT_MM), p5_high=st.floats(0, DRY_LIMIT_MM))
def test_within_one_class_the_five_day_rain_makes_no_difference(p, s, p5_low, p5_high):
    """Stay inside one class (here P5 within 0-35 mm: all dry). Then any two values of P5 give the same runoff: P5 only
    matters through the class it falls in (DECISION D1; the Mishra-Singh form used before also let P5 act smoothly).
    """
    assert runoff_depth(p, p5_low, s, s, s) == runoff_depth(p, p5_high, s, s, s)


@given(
    p=RAIN,
    s_dry=RETENTION,
    s_normal=RETENTION,
    s_wet=RETENTION,
)
def test_crossing_into_a_wetter_class_never_lowers_runoff(p, s_dry, s_normal, s_wet):
    """With retentions ordered as real ones are (S1 >= S2 >= S3), runoff just above 35 mm of P5 is at least the
    runoff just below it, and the same at 52.5 mm.

    The retentions are sorted into the order real ones come in (dry holds the most, wet the least; see
    `test_the_three_retentions_are_ordered` below).
    """
    s_dry, s_normal, s_wet = sorted((s_dry, s_normal, s_wet), reverse=True)
    for edge in (DRY_LIMIT_MM, NORMAL_LIMIT_MM):
        below = runoff_depth(p, edge, s_dry, s_normal, s_wet)
        above = runoff_depth(p, edge + 1e-6, s_dry, s_normal, s_wet)
        assert below <= above + 1e-9, (below, above)


# ----------------------------------------------------------------------------------------------------
# 4. Hardest: relations between functions, and the pieces together.
# ----------------------------------------------------------------------------------------------------

@given(
    soil=st.integers(min_value=1, max_value=4),
    lulc=st.integers(min_value=0, max_value=7),
    slope=SLOPE_FRACTION,
)
def test_the_three_retentions_are_ordered(soil, lulc, slope):
    """For a pixel, S1 >= S2 >= S3 (dry ground holds the most, wet ground the least), for any soil group 1-4, any
    land cover class and any slope.
    """
    s_dry, s_normal, s_wet = (a[0, 0] for a in retentions([[soil]], [[lulc]], [[slope]]))
    assert s_dry >= s_normal - 1e-9
    assert s_normal >= s_wet - 1e-9


@given(p=RAIN, p5=RAIN, soil=st.integers(1, 4), slope=SLOPE_FRACTION)
def test_a_water_pixel_sends_all_its_rain_off(p, p5, soil, slope):
    """For a water pixel (class 0), Q equals P exactly: there is no room in the ground (S = 0), so all the rain runs off.
    """
    s_dry, s_normal, s_wet = retentions([[soil]], [[0]], [[slope]])
    assert np.isclose(runoff_depth(p, p5, s_dry, s_normal, s_wet), p)


@given(
    p=RAIN, p5=RAIN, s=RETENTION,
    scale=st.floats(min_value=0.1, max_value=10.0),
)
def test_scaling_all_depths_scales_runoff(p, p5, s, scale):
    """Measure rain and retention in other units (all depths multiplied by `scale`) and the runoff is multiplied by
    `scale` too: the formula is homogeneous of degree 1 in (P, P5, S).

    It guards against a formula that mixes in a fixed constant (say `+ 10`); the exact shape of the formula (DECISION D1
    in reference.py) is pinned by the worked example in section 0 above.
    """
    scaled = runoff_depth(scale * p, scale * p5, scale * s, scale * s, scale * s)
    assert np.isclose(scaled, scale * runoff_depth(p, p5, s, s, s), atol=1e-6)
