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
import math
import warnings

import numpy as np
import pytest
from hypothesis import given, strategies as st

from computing.drought.local import rules
from computing.drought.local.properties.rules import oracle, strategies as S

CLASSIFY = {"vci": rules.vci_class, "mai": rules.mai_class, "sown": rules.sown_class}
VALUES = {"vci": S.VCI_VALUES, "mai": S.MAI_VALUES, "sown": S.SOWN_VALUES}
CASES = [(name, value, oracle.impact(name, value)) for name, (low, high) in S.LIMITS.items() for value in S.around(low) + S.around(high)]


# A written example, to set the pattern: every limit, exactly on it and a hair either side.
@pytest.mark.parametrize("name, value, expected", CASES)
def test_IM1_each_limit_exactly(name, value, expected):
    """IM1. The class at, just below and just above each limit and a unit either side, against oracle.impact (so VCI 40 is moderate and
    60 normal; MAI 50 severe and 75 moderate; area sown 75 severe and 85 normal), and a pinned table in the docstring above."""
    assert CLASSIFY[name](value).item() == expected
    assert CLASSIFY[name](np.array([value])).tolist() == [expected]


@pytest.mark.parametrize("name", ["vci", "mai", "sown"])
@given(data=st.data())
def test_IM2_code_matches_oracle(name, data):
    """IM2. For values from VALUES[name]: the code equals oracle.impact(name, value), for a list of values at once as an array.
    Also covered here (by the exact comparison or a pinned example):
    - IM3: dtype uint8, shape of the input kept (0-d, 1-d, 2-d), values only 0, 1, 2.
    - IM4: For a <= b (neither missing): class(a) >= class(b). Lower VCI, lower MAI and a smaller area sown are all worse.
    - IM6: Classing an array equals classing each element alone and putting the results back (no value is affected by its neighbours; reverse or shuffle the array and the classes follow).
    - IM7: For every value from VALUES[name]: severe implies the moderate condition holds too (oracle.LIMITS[name][0](v) -> [1](v)); the limits are ordered 40 < 60, 50 < 75, 75 < 85.
    """
    classify = CLASSIFY[name]
    xs = data.draw(st.lists(VALUES[name], min_size=1, max_size=12))
    expected = [oracle.impact(name, v) for v in xs]
    got = classify(np.array(xs))
    assert got.dtype == np.uint8 and got.tolist() == expected
    assert [classify(v).item() for v in xs] == expected                         # one at a time, scalars
    assert classify(np.array(xs[::-1])).tolist() == expected[::-1]              # no value depends on its neighbours
    pairs = np.array(xs + xs).reshape(2, len(xs))                               # the shape of the input is kept
    assert classify(pairs).shape == (2, len(xs)) and classify(pairs).tolist() == [expected, expected]
    assert classify(np.array(xs[0])).shape == ()
    present = sorted(v for v in xs if not math.isnan(v))                        # a lower value is never better
    classes = classify(np.array(present)).tolist()
    assert classes == sorted(classes, reverse=True)
    severe, moderate = oracle.LIMITS[name]
    assert all(moderate(v) for v in present if severe(v))                       # severe is inside moderate
    low, high = S.LIMITS[name]
    assert low < high


@pytest.mark.parametrize("name", ["vci", "mai", "sown"])
def test_IM5_extremes_and_missing(name):
    """IM5. NaN gives 0 (decided rule A), alone and inside an array; -inf is severe and +inf is normal (the extremes are not errors).
    Also covered here (by the exact comparison or a pinned example):
    - IM8: VCI above 100 or below 0, MAI above 100 (ET above PET), area sown above 100 or negative: no error; above the limits normal, below them severe. Nothing clips or rejects them (the stored layers clip, the rule does not).
    """
    classify = CLASSIFY[name]
    with warnings.catch_warnings():
        warnings.simplefilter("error")                  # comparing with NaN or infinity raises no warning
        assert classify(float("nan")).item() == 0
        assert classify(np.array([float("nan"), 0.0, float("nan")])).tolist() == [0, 2, 0]
        assert classify(-np.inf).item() == 2 and classify(np.inf).item() == 0
        assert classify(np.array([-np.inf, np.inf])).tolist() == [2, 0]
        for value, expected in [(-1e6, 2), (-10.0, 2), (150.0, 0), (1e6, 0), (300.0, 0)]:      # outside 0-100: no error, no clipping
            assert classify(value).item() == expected


def test_IM9_same_number_three_classes():
    """IM9. The same number gets different classes from the three indicators: 45 is moderate as a VCI (40 or more, below 60), severe as a MAI
    (50 or less) and severe as an area sown (75 or less). Pin it, so that mixing the three functions up shows."""
    assert [rules.vci_class(45.0).item(), rules.mai_class(45.0).item(), rules.sown_class(45.0).item()] == [1, 2, 2]
    assert [rules.vci_class(70.0).item(), rules.mai_class(70.0).item(), rules.sown_class(70.0).item()] == [0, 1, 2]
    assert [rules.vci_class(80.0).item(), rules.mai_class(80.0).item(), rules.sown_class(80.0).item()] == [0, 0, 1]
    # the three limits differ, and each indicator has its own side that is in
    assert [rules.vci_class(50.0).item(), rules.mai_class(50.0).item()] == [1, 2]       # 50 is moderate for a VCI, severe for a MAI
    assert [rules.mai_class(75.0).item(), rules.sown_class(75.0).item()] == [1, 2]      # 75 is moderate for a MAI, severe for a sown
