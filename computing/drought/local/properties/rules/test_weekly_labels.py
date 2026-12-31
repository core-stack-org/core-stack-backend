"""Each week's class from its windows' classes, and the weeks of each class (primer 2.8, "from windows to weeks").

rules.weekly_labels(window_classes): window_classes[i] is the class of the window starting at the season's week i and covering weeks
i .. i+3; week w takes the worst class among the windows that contain it (those starting w-3 .. w). n windows label n + 3 weeks (22 windows,
25 weeks: 19-43). rules.season_counts(labels) -> the weeks of each class (none, mild, moderate, severe), arrays.
reference.weekly_labels (oracle.weekly_labels) is the restatement.
Start from: S.class_matrix() -> (windows, pixels) classes 0-3.
"""
import numpy as np
from hypothesis import given, strategies as st
from hypothesis.extra.numpy import array_shapes, arrays

from computing.drought.local import classify, rules
from computing.drought.local.properties.rules import oracle, strategies as S


@given(m=S.class_matrix())
def test_WK1_labels_match_oracle(m):
    """WK1. For each pixel's column: rules.weekly_labels equals oracle.weekly_labels.
    Also covered here (by the exact comparison or a pinned example):
    - WK2: Shape (n + 3, pixels), dtype uint8; every label is the class of at least one window of the pixel (or 0 where none is above 0).
    - WK3: label[w] >= class[i] for every window i with w-3 <= i <= w.
    - WK6: label[0] == class[0] (only the first window contains week 0) and label[-1] == class[-1].
    - WK7: Raise one window's class: no week's label falls, and only its four weeks can change.
    - WK8: Reverse or shuffle the pixels (columns): the labels are reversed or shuffled the same way; each pixel is labelled alone.
    - WK9: Reversing the windows reverses the weeks (the rule has no direction): weekly_labels(m[::-1]) == weekly_labels(m)[::-1].
    """
    n, pixels = m.shape
    got = rules.weekly_labels(m)
    assert got.shape == (n + 3, pixels) and got.dtype == np.uint8
    for j in range(pixels):
        assert got[:, j].tolist() == oracle.weekly_labels(m[:, j].tolist())
        assert set(got[:, j].tolist()) <= set(m[:, j].tolist()) | {0}                      # WK2
    for week in range(n + 3):                                                              # WK3
        for i in range(max(0, week - 3), min(n, week + 1)):
            assert (got[week] >= m[i]).all()
    assert (got[0] == m[0]).all() and (got[-1] == m[-1]).all()                             # WK6
    assert rules.weekly_labels(m[:, ::-1]).tolist() == got[:, ::-1].tolist()               # WK8
    assert rules.weekly_labels(m[::-1]).tolist() == got[::-1].tolist()                     # WK9
    for i in range(n):                                                                     # WK7
        raised = m.copy()
        raised[i] = np.minimum(raised[i] + 1, 3)
        after = rules.weekly_labels(raised)
        assert (after >= got).all()
        assert (after[:i] == got[:i]).all() and (after[i + 4:] == got[i + 4:]).all()


@given(m=S.class_matrix(), i=st.integers(0, 21), cls=st.integers(1, 3))
def test_WK4_window_stays_in_its_weeks(m, i, cls):
    """WK4. All windows none except window i with class c: weeks i .. i+3 are c and every other week is 0 (the class never leaks past the window's
    four weeks); i + 3 is within the labelled weeks.
    Also covered here (by the exact comparison or a pinned example):
    - WK5: Windows all of class c (including the first and last: weeks at the ends are in only one window): all n + 3 weeks are c.
    """
    n, pixels = m.shape
    i = i % n
    alone = np.zeros((n, pixels), np.uint8)
    alone[i] = cls
    got = rules.weekly_labels(alone)
    assert i + 3 < got.shape[0]
    assert (got[i:i + 4] == cls).all()
    assert (got[:i] == 0).all() and (got[i + 4:] == 0).all()
    assert (rules.weekly_labels(np.full((n, pixels), cls, np.uint8)) == cls).all()         # WK5: the ends too


def test_WK10_season_size_and_ends():
    """WK10. With the season's 22 windows (weeks 19-40): 25 labels, the label of week 43 coming from the window of week 40 alone, week 19 from
    the window of week 19 alone (rules.weekly_labels depends on config.WINDOW_WEEKS = 4; classify.SEASON_WEEKS = 19..43)."""
    assert len(classify.WINDOW_STARTS) == 22 and classify.WINDOW_STARTS[0] == 19 and classify.WINDOW_STARTS[-1] == 40
    assert classify.SEASON_WEEKS == list(range(19, 44))
    classes = np.zeros((22, 1), np.uint8)
    assert rules.weekly_labels(classes).shape == (len(classify.SEASON_WEEKS), 1)
    last = classes.copy()
    last[-1] = 3                                              # the window of week 40 alone
    labels = rules.weekly_labels(last)[:, 0].tolist()
    assert labels[classify.SEASON_WEEKS.index(43)] == 3 and labels[classify.SEASON_WEEKS.index(37)] == 0
    assert labels.index(3) == classify.SEASON_WEEKS.index(40)  # weeks 40-43
    first = classes.copy()
    first[0] = 2                                              # the window of week 19 alone
    labels = rules.weekly_labels(first)[:, 0].tolist()
    assert labels[:4] == [2, 2, 2, 2] and labels[4:] == [0] * 21


LABELS = st.sampled_from([0, 1, 2, 3, 255])


@given(labels=arrays(np.uint8, array_shapes(min_dims=2, max_dims=3, min_side=1, max_side=5), elements=LABELS))
def test_SN1_counts_add_up_to_the_labelled_weeks(labels):
    """SN1. rules.season_counts(labels): the four counts add up to the number of labels that are 0-3 (255, no data, is counted nowhere); each
    count equals the number of labels of that class; dtype uint8. The labels are (weeks, pixels) or (weeks, rows, columns): the counts are
    per pixel, over the weeks."""
    counts = rules.season_counts(labels)
    assert len(counts) == 4
    for c, count in enumerate(counts):
        assert count.dtype == np.uint8 and count.shape == labels.shape[1:]
        for pixel in np.ndindex(*labels.shape[1:]):
            assert count[pixel] == sum(1 for week in labels[(slice(None),) + pixel] if week == c)
    for pixel in np.ndindex(*labels.shape[1:]):
        labelled = sum(1 for week in labels[(slice(None),) + pixel] if week <= 3)
        assert sum(int(count[pixel]) for count in counts) == labelled


def test_SN2_order_is_none_mild_moderate_severe():
    """SN2. season_counts returns [none, mild, moderate, severe] in that order (classify names them weeks_none ... weeks_severe)."""
    # pixel 0 has 1 none, 2 mild, 3 moderate, 1 severe; pixel 1 has 1 none, 0 mild, 1 moderate, 3 severe and 2 weeks without a label
    labels = np.array([[0, 3], [1, 3], [1, 255], [2, 3], [2, 2], [2, 255], [3, 0]], dtype=np.uint8)    # (weeks, pixels)
    assert [count.tolist() for count in rules.season_counts(labels)] == [[1, 1], [2, 0], [3, 1], [1, 3]]
    assert classify.SUMMARY_NAMES[:4] == ["weeks_none", "weeks_mild", "weeks_moderate", "weeks_severe"]
