"""Checks that the scaffolding itself works, so a failing property test points at the code and not at the helpers.
These run (they are not marked to_write)."""
import math

import numpy as np
import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

from computing.drought.local import classify
from computing.drought.local.properties.rules import oracle, strategies as S

SLOW = settings(max_examples=40, deadline=None, suppress_health_check=list(HealthCheck), database=None)


# ---- strategies -------------------------------------------------------------------------------------------------------

def collect(name):
    """What the generator of an indicator's values reaches: on / below / above each limit, a number, missing, infinity."""
    seen = set()
    low, high = S.LIMITS[name]

    @settings(max_examples=300, database=None)
    @given(v=S.values(name))
    def draw(v):
        for limit in (low, high):
            if v == limit:
                seen.add(("on", limit))
            elif limit - 1e-9 < v < limit:
                seen.add(("below", limit))
            elif limit < v < limit + 1e-9:
                seen.add(("above", limit))
        seen.add("nan" if math.isnan(v) else "inf" if math.isinf(v) else "number")

    draw()
    return seen


@pytest.mark.parametrize("name", ["vci", "mai", "sown"])
def test_the_indicator_values_reach_each_limit_a_hair_either_side_missing_and_infinity(name):
    low, high = S.LIMITS[name]
    seen = collect(name)
    assert {("on", low), ("below", low), ("above", low), ("on", high), ("below", high), ("above", high), "nan", "inf", "number"} <= seen


@SLOW
@given(case=S.window_inputs())
def test_window_inputs_are_arrays_of_one_length(case):
    assert len({len(a) for a in case}) == 1 and all(a.max() <= 2 for a in case[1:])


@SLOW
@given(m=S.class_matrix())
def test_class_matrices_hold_classes_0_to_3(m):
    assert m.ndim == 2 and m.max() <= 3 and m.dtype == np.uint8


@SLOW
@given(case=S.season_cases())
def test_season_cases_have_the_shapes_classify_arrays_takes(case):
    labels, summary = classify.classify_arrays(**case)
    assert labels.shape == (25, 1, 3) and summary.shape == (len(classify.SUMMARY_NAMES), 1, 3)


# ---- the oracle -------------------------------------------------------------------------------------------------------------

def test_the_oracle_decides_each_limit_on_the_side_the_primer_states():
    expect = {"vci": [(39.9, 2), (40.0, 1), (59.9, 1), (60.0, 0)], "mai": [(50.0, 2), (50.1, 1), (75.0, 1), (75.1, 0)],
              "sown": [(75.0, 2), (75.1, 1), (84.9, 1), (85.0, 0)]}
    for name, cases in expect.items():
        for value, cls in cases:
            assert oracle.impact(name, value) == cls and (oracle.LIMITS[name][0](value) == (cls == 2))
    assert all(oracle.impact(n, math.nan) == 0 for n in expect)


def test_the_oracle_gives_the_window_classes_from_the_onset_week_and_a_trigger_of_exactly_one():
    flat = [1.0] * 22
    severe = oracle.window_classes(25.0, flat, [30.0] * 22, [30.0] * 22, 50.0)
    assert severe == [0] * 6 + [3] * 16                      # windows of weeks 19-24 are before the onset week
    assert oracle.window_classes(25.0, [2.0] * 22, [30.0] * 22, [30.0] * 22, 50.0) == [0] * 22
    assert oracle.window_classes(math.nan, flat, [30.0] * 22, [30.0] * 22, 50.0) == [0] * 22


def test_the_oracle_season_covers_the_late_onset_case_and_the_cropland_mask():
    args = dict(triggers=[1.0] * 22, vci=[30.0] * 22, mai=[30.0] * 22, sown=50.0, fallback=[0.0] * 22, dry_total=3.0, dry_longest=4.0)
    labels, summary = oracle.season(onset=41.0, crop=True, **args)
    assert labels[-4:] == [255, 0, 0, 0] and summary["season_weeks"] == 3 and summary["weeks_none"] == 3     # no window starts at or after week 41
    labels, summary = oracle.season(onset=25.0, crop=False, **args)
    assert set(labels) == {255} and summary["weeks_severe"] == 255 and summary["season_weeks"] == 19 and summary["cropland"] == 0
    labels, summary = oracle.season(onset=math.nan, crop=True, **args)
    assert set(summary.values()) == {255}


@SLOW
@given(case=S.season_cases())
def test_the_oracle_season_agrees_with_the_code_on_random_seasons(case):
    """A check on the oracle (and a first look at CS1/CS2): one pixel at a time against classify.classify_arrays."""
    labels, summary = classify.classify_arrays(**case)
    for j in range(case["onset"].shape[1]):
        want_labels, want_summary = oracle.season(**S.pixel(case, j))
        assert labels[:, 0, j].tolist() == want_labels
        got = dict(zip(classify.SUMMARY_NAMES, summary[:, 0, j].tolist()))
        assert got == want_summary
