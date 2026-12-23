"""The impact indicators to a class: VCI, MAI and area sown (primer 2.8).

rules.vci_class(vci), rules.mai_class(mai), rules.sown_class(sown) -> uint8 0 normal, 1 moderate, 2 severe, element by element
(scalars and arrays); a missing (NaN) value is normal ("decided rule A"). The limits, and which side of each is in:
    VCI        below 40 severe,        below 60 moderate,       else normal      (strict at both)
    MAI        50 or less severe,      75 or less moderate,     else normal      (inclusive at both)
    area sown  75 or less severe,      below 85 moderate,       else normal      (inclusive at 75, strict at 85)
(primer question: are these the manual's, including which are inclusive?) These are exact floating-point comparisons: use S.around(limit)
for the number on, a hair below and above, and a whole unit either side.
Start from: S.VCI_VALUES, S.MAI_VALUES, S.SOWN_VALUES (S.values(name)); oracle.impact(name, value), oracle.LIMITS.
"""
import numpy as np
import pytest
from hypothesis import given, strategies as st

from computing.drought.local import rules
from computing.drought.local.properties.rules import oracle, strategies as S
from computing.drought.local.properties.scaffold import to_write

CLASSIFY = {"vci": rules.vci_class, "mai": rules.mai_class, "sown": rules.sown_class}
VALUES = {"vci": S.VCI_VALUES, "mai": S.MAI_VALUES, "sown": S.SOWN_VALUES}
CASES = [(name, value, oracle.impact(name, value)) for name, (low, high) in S.LIMITS.items() for value in S.around(low) + S.around(high)]


# A written example, to set the pattern: every limit, exactly on it and a hair either side.
@pytest.mark.parametrize("name, value, expected", CASES)
def test_IM1_each_limit_decides_exactly_on_the_side_the_manual_states(name, value, expected):
    """IM1. The class at, just below and just above each limit and a unit either side, against oracle.impact (so VCI 40 is moderate and
    60 normal; MAI 50 severe and 75 moderate; area sown 75 severe and 85 normal), and a pinned table in the docstring above."""
    assert CLASSIFY[name](value).item() == expected
    assert CLASSIFY[name](np.array([value])).tolist() == [expected]


@to_write
@pytest.mark.parametrize("name", ["vci", "mai", "sown"])
@given(data=st.data())
def test_IM2_the_class_matches_the_oracle_on_any_value(name, data):
    """IM2. For values from VALUES[name]: the code equals oracle.impact(name, value), for a list of values at once as an array."""


@to_write
@pytest.mark.parametrize("name", ["vci", "mai", "sown"])
@given(data=st.data())
def test_IM3_the_result_is_a_uint8_of_the_same_shape_holding_only_0_1_or_2(name, data):
    """IM3. dtype uint8, shape of the input kept (0-d, 1-d, 2-d), values only 0, 1, 2."""


@to_write
@pytest.mark.parametrize("name", ["vci", "mai", "sown"])
@given(data=st.data())
def test_IM4_a_lower_value_is_never_a_milder_class(name, data):
    """IM4. For a <= b (neither missing): class(a) >= class(b). Lower VCI, lower MAI and a smaller area sown are all worse."""


@to_write
@pytest.mark.parametrize("name", ["vci", "mai", "sown"])
def test_IM5_a_missing_value_is_normal_and_never_severe_or_moderate(name):
    """IM5. NaN gives 0 (decided rule A), alone and inside an array; -inf is severe and +inf is normal (the extremes are not errors)."""


@to_write
@pytest.mark.parametrize("name", ["vci", "mai", "sown"])
@given(data=st.data())
def test_IM6_each_element_is_classed_on_its_own(name, data):
    """IM6. Classing an array equals classing each element alone and putting the results back (no value is affected by its neighbours;
    reverse or shuffle the array and the classes follow)."""


@to_write
@pytest.mark.parametrize("name", ["vci", "mai", "sown"])
def test_IM7_the_severe_limit_is_below_the_moderate_limit_so_severe_is_always_also_moderate_or_worse(name):
    """IM7. For every value from VALUES[name]: severe implies the moderate condition holds too (oracle.LIMITS[name][0](v) -> [1](v)); the
    limits are ordered 40 < 60, 50 < 75, 75 < 85."""


@to_write
@given(value=st.floats(-1000, 1000))
def test_IM8_values_outside_the_percent_range_are_still_classed(value):
    """IM8. VCI above 100 or below 0, MAI above 100 (ET above PET), area sown above 100 or negative: no error; above the limits normal, below
    them severe. Nothing clips or rejects them (the stored layers clip, the rule does not)."""


@to_write
def test_IM9_the_three_indicators_do_not_share_their_limits_so_the_same_number_can_be_different_classes():
    """IM9. The same number gets different classes from the three indicators: 45 is moderate as a VCI (40 or more, below 60), severe as a MAI
    (50 or less) and severe as an area sown (75 or less). Pin it, so that mixing the three functions up shows."""


@to_write
@given(value=st.floats(0, 100))
def test_IM10_a_value_within_half_a_percent_of_a_limit_can_change_class_once_stored_as_a_whole_percent(value):
    """IM10. Cross-reference, not a rule property: the pixel layer stores VCI, MAI and area sown as whole percents and classify reads the stored
    numbers, so rules.*_class(round(value)) differs from rules.*_class(value) within 0.5 of a limit (vegetation_moisture SR1-SR4; primer 2.8
    table). Pin here, or leave to that folder."""
