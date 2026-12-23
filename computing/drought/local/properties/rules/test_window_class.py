"""A window's class from the trigger and the three impact classes (primer 2.8).

rules.window_class(trigger, vci_cls, mai_cls, sown_cls) -> uint8 0 none, 1 mild, 2 moderate, 3 severe:
    no trigger: none
    trigger, and at least two indicators severe and the third at least moderate: severe
    trigger, and at least two indicators moderate or severe: moderate
    trigger otherwise: mild
(arrays broadcast against each other; the impact classes are 0 normal, 1 moderate, 2 severe). reference.window_class (oracle.window_class)
is the plain-Python restatement for one window.
Start from: S.window_inputs() -> (trigger, vci, mai, sown) arrays; S.IMPACT_CLASSES.
"""
import itertools

import numpy as np
import pytest
from hypothesis import given, strategies as st

from computing.drought.local import rules
from computing.drought.local.properties.rules import oracle, strategies as S
from computing.drought.local.properties.scaffold import to_write

EVERY_COMBINATION = list(itertools.product([False, True], range(3), range(3), range(3)))        # 2 x 27 = 54


# A written example, to set the pattern: every one of the 54 cases, exhaustively.
@pytest.mark.parametrize("trigger, vci, mai, sown", EVERY_COMBINATION)
def test_WC1_every_combination_of_a_trigger_and_three_impact_classes_gets_the_class_the_rule_states(trigger, vci, mai, sown):
    """WC1. All 54 combinations against oracle.window_class; (severe, severe, normal) is moderate, not severe; (severe, normal, normal) is mild."""
    got = rules.window_class(np.array([trigger]), np.array([vci]), np.array([mai]), np.array([sown]))
    assert got.tolist() == [oracle.window_class(trigger, (vci, mai, sown))]


@to_write
@given(case=S.window_inputs())
def test_WC2_without_a_trigger_there_is_no_drought_whatever_the_impacts(case):
    """WC2. trigger all False: every class 0, even with three severe impacts."""


@to_write
@given(case=S.window_inputs())
def test_WC3_with_a_trigger_there_is_always_at_least_mild_drought(case):
    """WC3. trigger all True: every class >= 1, even with three normal impacts."""


@to_write
@pytest.mark.parametrize("impacts, expected", [((2, 2, 2), 3), ((2, 2, 1), 3), ((2, 2, 0), 2), ((2, 1, 1), 2), ((2, 1, 0), 2), ((2, 0, 0), 1),
                                               ((1, 1, 1), 2), ((1, 1, 0), 2), ((1, 0, 0), 1), ((0, 0, 0), 1)])
def test_WC4_the_pinned_table_of_the_rule_with_a_trigger(impacts, expected):
    """WC4. With a trigger, (vci, mai, sown): severe needs two severe and the third at least moderate ((2,2,2), (2,2,1)); (2,2,0) is only
    moderate; moderate needs two moderate-or-worse ((2,1,1), (2,1,0), (1,1,1), (1,1,0), (2,2,0)); one indicator alone gives only mild
    ((2,0,0), (1,0,0), (0,0,0)). The table above is the rule as written; check each row against the manual before pinning."""


@to_write
@given(case=S.window_inputs())
def test_WC5_the_order_of_the_three_indicators_does_not_matter(case):
    """WC5. Permute (vci, mai, sown) in any of the 6 ways: the same class. The rule treats them alike."""


@to_write
@given(case=S.window_inputs(), which=st.integers(0, 2))
def test_WC6_worse_evidence_never_gives_a_milder_class(case, which):
    """WC6. Raise one impact class (up to 2), or turn the trigger on: the class never falls."""


@to_write
@given(case=S.window_inputs())
def test_WC7_one_indicator_alone_can_never_make_more_than_mild_drought(case):
    """WC7. Set two impacts to normal: with a trigger the class is mild whatever the third is (two indicators are needed for moderate)."""


@to_write
@given(case=S.window_inputs())
def test_WC8_the_result_is_a_uint8_of_the_broadcast_shape_with_only_the_classes_0_to_3(case):
    """WC8. dtype uint8; a scalar trigger with array impacts, and arrays of different shapes that broadcast, give the broadcast shape; values 0-3."""


@to_write
@given(value=st.floats(-50, 250))
def test_WC9_a_missing_indicator_value_counts_as_normal_in_the_window_class(value):
    """WC9. End to end from numbers: vci_class(NaN), mai_class(NaN), sown_class(NaN) are 0, so a window with two missing indicators and one severe
    one, with a trigger, is mild; same class as with those two set to normal values (decided rule A). Cannot make a drought worse."""
