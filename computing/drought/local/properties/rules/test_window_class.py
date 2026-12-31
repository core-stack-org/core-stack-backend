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

EVERY_COMBINATION = list(itertools.product([False, True], range(3), range(3), range(3)))        # 2 x 27 = 54


# A written example, to set the pattern: every one of the 54 cases, exhaustively.
@pytest.mark.parametrize("trigger, vci, mai, sown", EVERY_COMBINATION)
def test_WC1_every_combination(trigger, vci, mai, sown):
    """WC1. All 54 combinations against oracle.window_class; (severe, severe, normal) is moderate, not severe; (severe, normal, normal) is mild."""
    got = rules.window_class(np.array([trigger]), np.array([vci]), np.array([mai]), np.array([sown]))
    assert got.tolist() == [oracle.window_class(trigger, (vci, mai, sown))]


@pytest.mark.parametrize("impacts, expected", [((2, 2, 2), 3), ((2, 2, 1), 3), ((2, 2, 0), 2), ((2, 1, 1), 2), ((2, 1, 0), 2), ((2, 0, 0), 1),
                                               ((1, 1, 1), 2), ((1, 1, 0), 2), ((1, 0, 0), 1), ((0, 0, 0), 1)])
def test_WC4_pinned_table(impacts, expected):
    """WC4. With a trigger, (vci, mai, sown): severe needs two severe and the third at least moderate ((2,2,2), (2,2,1)); (2,2,0) is only
    moderate; moderate needs two moderate-or-worse ((2,1,1), (2,1,0), (1,1,1), (1,1,0), (2,2,0)); one indicator alone gives only mild
    ((2,0,0), (1,0,0), (0,0,0)). The table above is the rule as written; check each row against the manual before pinning."""
    # The table is the rule as the primer and the code's docstring state it; the rows are not checked against the manual itself here.
    for order in set(itertools.permutations(impacts)):                  # the three indicators count alike, in any order
        vci, mai, sown = (np.array([i]) for i in order)
        assert rules.window_class(np.array([True]), vci, mai, sown).tolist() == [expected]
        assert rules.window_class(np.array([False]), vci, mai, sown).tolist() == [0]        # no trigger, no drought
        assert oracle.window_class(True, order) == expected


@given(case=S.window_inputs())
def test_WC8_dtype_and_broadcast(case):
    """WC8. dtype uint8; a scalar trigger with array impacts, and arrays of different shapes that broadcast, give the broadcast shape; values 0-3.
    Also covered here (by the exact comparison or a pinned example):
    - WC2: trigger all False: every class 0, even with three severe impacts.
    - WC3: trigger all True: every class >= 1, even with three normal impacts.
    - WC5: Permute (vci, mai, sown) in any of the 6 ways: the same class. The rule treats them alike.
    - WC6: Raise one impact class (up to 2), or turn the trigger on: the class never falls.
    - WC7: Set two impacts to normal: with a trigger the class is mild whatever the third is (two indicators are needed for moderate).
    """
    trigger, vci, mai, sown = case
    got = rules.window_class(trigger, vci, mai, sown)
    assert got.dtype == np.uint8 and got.shape == trigger.shape and set(got.tolist()) <= {0, 1, 2, 3}
    assert got.tolist() == [oracle.window_class(bool(t), (int(a), int(b), int(c))) for t, a, b, c in zip(trigger, vci, mai, sown)]
    # a scalar trigger with arrays of impacts
    assert rules.window_class(True, vci, mai, sown).shape == vci.shape
    assert rules.window_class(True, vci, mai, sown).tolist() == rules.window_class(np.ones_like(trigger), vci, mai, sown).tolist()
    assert not rules.window_class(False, vci, mai, sown).any()                           # WC2
    assert (rules.window_class(np.ones_like(trigger), vci, mai, sown) >= 1).all()        # WC3
    # arrays of different shapes broadcast: (n, 1) with (1, n) gives (n, n)
    grid = rules.window_class(trigger[:, None], vci[:, None], mai[None, :], sown[None, :])
    assert grid.shape == (len(trigger), len(trigger)) and grid.dtype == np.uint8
    for i, j in itertools.product(range(len(trigger)), repeat=2):
        assert grid[i, j] == oracle.window_class(bool(trigger[i]), (int(vci[i]), int(mai[j]), int(sown[j])))
    for order in itertools.permutations((vci, mai, sown)):                               # WC5
        assert rules.window_class(trigger, *order).tolist() == got.tolist()
    for k in range(3):                                                                   # WC6
        raised = [vci, mai, sown]
        raised[k] = np.minimum(raised[k] + 1, 2).astype(np.uint8)
        assert (rules.window_class(trigger, *raised) >= got).all()
    assert (rules.window_class(np.ones_like(trigger), vci, mai, sown) >= got).all()
    zeros = np.zeros_like(vci)                                                           # WC7
    for third in (vci, mai, sown):
        for order in ((third, zeros, zeros), (zeros, third, zeros), (zeros, zeros, third)):
            assert (rules.window_class(np.ones_like(trigger), *order) == 1).all()


@given(value=st.floats(-50, 250))
def test_WC9_two_missing_is_mild(value):
    """WC9. End to end from numbers: vci_class(NaN), mai_class(NaN), sown_class(NaN) are 0, so a window with two missing indicators and one severe
    one, with a trigger, is mild; same class as with those two set to normal values (decided rule A). Cannot make a drought worse."""
    nan = float("nan")

    def window(vci, mai, sown, trigger=True):
        return int(rules.window_class(np.array([trigger]), rules.vci_class(vci), rules.mai_class(mai), rules.sown_class(sown))[0])

    for missing, normal in [((value, nan, nan), (value, 100.0, 100.0)), ((nan, value, nan), (100.0, value, 100.0)),
                            ((nan, nan, value), (100.0, 100.0, value))]:
        assert window(*missing) == window(*normal) == 1
        assert window(*missing, trigger=False) == 0
    assert window(nan, nan, nan) == 1 and window(nan, nan, nan, trigger=False) == 0
