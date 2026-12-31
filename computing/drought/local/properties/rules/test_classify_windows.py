"""The windows of a season: from the onset week on, only a trigger of exactly 1 (primer 2.8; classify.window_classes).

classify.window_classes(onset, triggers, vci, mai, sown) -> (22, ...) uint8: the class of each window of weeks 19-40 by the rule
(rules.window_class); a window counts only if it starts in or after the onset week (earlier windows are 0), and only if its trigger is
exactly 1 (0, missing and any other number are no trigger); the three impact classes are made from VCI and MAI of each window and ONE area
sown for the season; a missing indicator is normal. onset is a week (NaN: none, then every window is 0).
Start from: S.season_cases() (use its onset, triggers, vci, mai, sown); oracle.window_classes (one pixel).
"""
import numpy as np
from hypothesis import given, strategies as st

from computing.drought.local import classify
from computing.drought.local.properties.rules import oracle, strategies as S


@given(case=S.season_cases())
def test_CW1_windows_match_oracle(case):
    """CW1. classify.window_classes(onset, triggers, vci, mai, sown) equals oracle.window_classes for each pixel (S.pixel(case, j)).
    Also covered here (by the exact comparison or a pinned example):
    - CW5: Set a window's VCI (or MAI, or the area sown) to NaN: the class equals that with a normal value (80, 100, 100); never worse.
    - CW6: Change the area sown: the sown class changes in every window at the same time; its class enters every window of that pixel alike.
    - CW7: Move the onset week earlier: no window's class falls (more windows count, none fewer).
    - CW8: Result shape (22, rows, cols), dtype uint8, classes 0-3; shuffling the pixels shuffles the result; one pixel alone gives the same.
    """
    args = (case["onset"], case["triggers"], case["vci"], case["mai"], case["sown"])
    got = classify.window_classes(*args)
    pixels = case["onset"].shape[1]
    assert got.shape == (22, 1, pixels) and got.dtype == np.uint8 and got.max() <= 3
    for j in range(pixels):
        one = S.pixel(case, j)
        assert got[:, 0, j].tolist() == oracle.window_classes(one["onset"], one["triggers"], one["vci"], one["mai"], one["sown"])
    reversed_ = classify.window_classes(case["onset"][:, ::-1], case["triggers"][:, :, ::-1], case["vci"][:, :, ::-1],
                                        case["mai"][:, :, ::-1], case["sown"][:, ::-1])
    assert reversed_.tolist() == got[:, :, ::-1].tolist()                                    # CW8: each pixel on its own
    nan = np.full_like
    for name, normal in (("vci", 80.0), ("mai", 100.0), ("sown", 100.0)):                      # CW5: missing counts as normal
        missing = dict(case, **{name: nan(case[name], float("nan"))})
        normal_ = dict(case, **{name: nan(case[name], normal)})
        assert (classify.window_classes(missing["onset"], missing["triggers"], missing["vci"], missing["mai"], missing["sown"]).tolist()
                == classify.window_classes(normal_["onset"], normal_["triggers"], normal_["vci"], normal_["mai"], normal_["sown"]).tolist())
    earlier = classify.window_classes(case["onset"] - 3, *args[1:])                          # CW7: an earlier onset never lowers a class
    assert (earlier >= got).all()
    severe = classify.window_classes(np.full_like(case["onset"], 19.0), np.ones_like(case["triggers"]), np.zeros_like(case["vci"]),
                                     np.zeros_like(case["mai"]), case["sown"])               # CW6: one area sown, the same in every window
    assert all((severe[i] == severe[0]).all() for i in range(22))
    assert (severe[0] == np.where(case["sown"] < 85, 3, 2)).all()                          # severe VCI and MAI: moderate, or severe if the sown class is at least moderate


@given(case=S.season_cases())
def test_CW2_onset_week_counts(case):
    """CW2. Windows starting before the onset week: 0 whatever the evidence; the window starting exactly in the onset week counts (>=). With a
    trigger and severe impacts in every window, the classes are 0 up to the onset week and 3 from it.
    Also covered here (by the exact comparison or a pinned example):
    - CW3: onset NaN: all 22 windows 0, even with triggers and severe indicators.
    - CW9: classify.WINDOW_STARTS = weeks 19..40 (the last window ends by week 43); onset 19 or earlier counts all 22.
    """
    assert classify.WINDOW_STARTS == list(range(19, 41))
    onset = case["onset"]
    got = classify.window_classes(onset, np.ones_like(case["triggers"]), np.zeros_like(case["vci"]), np.zeros_like(case["mai"]),
                                  np.zeros_like(case["sown"]))                              # a trigger and severe impacts everywhere
    for j in range(onset.shape[1]):
        counted = [0 if onset[0, j] != onset[0, j] or week < onset[0, j] else 3 for week in classify.WINDOW_STARTS]
        assert got[:, 0, j].tolist() == counted
        if onset[0, j] <= 19:
            assert got[:, 0, j].tolist() == [3] * 22
        if onset[0, j] != onset[0, j]:
            assert not got[:, 0, j].any()


@given(case=S.season_cases(), value=st.sampled_from([0.0, float("nan"), 2.0, -1.0, 0.5, 1.0000001, 1.0]))
def test_CW4_only_one_is_a_trigger(case, value):
    """CW4. Trigger values 0, NaN, 2, -1: no trigger, class 0; 1: trigger. (The trigger comes from the stored band, an integer 0/1; NaN is made 0.)"""
    case = dict(case, triggers=np.full_like(case["triggers"], value))
    got = classify.window_classes(case["onset"], case["triggers"], case["vci"], case["mai"], case["sown"])
    for j in range(case["onset"].shape[1]):
        pixel = S.pixel(case, j)
        want = oracle.window_classes(pixel["onset"], pixel["triggers"], pixel["vci"], pixel["mai"], pixel["sown"])
        assert got[:, 0, j].tolist() == want
        if value != 1.0:
            assert not got[:, 0, j].any()                                    # anything but exactly 1 is no trigger
    if value == 1.0:                                                         # a trigger with no impact is mild; the start counts from the onset week
        quiet = classify.window_classes(case["onset"], case["triggers"], np.full_like(case["vci"], 100.0),
                                        np.full_like(case["mai"], 100.0), np.full_like(case["sown"], 100.0))
        for j in range(case["onset"].shape[1]):
            onset = case["onset"][0, j]
            assert quiet[:, 0, j].tolist() == [1 if (onset == onset and week >= onset) else 0 for week in classify.WINDOW_STARTS]


