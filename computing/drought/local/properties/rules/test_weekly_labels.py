"""Each week's class from its windows' classes, and the weeks of each class (primer 2.8, "from windows to weeks").

rules.weekly_labels(window_classes): window_classes[i] is the class of the window starting at the season's week i and covering weeks
i .. i+3; week w takes the worst class among the windows that contain it (those starting w-3 .. w). n windows label n + 3 weeks (22 windows,
25 weeks: 19-43). rules.season_counts(labels) -> the weeks of each class (none, mild, moderate, severe), arrays.
reference.weekly_labels (oracle.weekly_labels) is the restatement.
Start from: S.class_matrix() -> (windows, pixels) classes 0-3.
"""
import numpy as np
import pytest
from hypothesis import given, strategies as st
from hypothesis.extra.numpy import array_shapes, arrays

from computing.drought.local import classify, rules
from computing.drought.local.properties.rules import oracle, strategies as S
from computing.drought.local.properties.scaffold import to_write


@to_write
@given(m=S.class_matrix())
def test_WK1_each_week_takes_the_worst_class_of_the_windows_that_contain_it(m):
    """WK1. For each pixel's column: rules.weekly_labels equals oracle.weekly_labels."""


@to_write
@given(m=S.class_matrix())
def test_WK2_n_windows_label_n_plus_3_weeks_and_never_invent_a_class(m):
    """WK2. Shape (n + 3, pixels), dtype uint8; every label is the class of at least one window of the pixel (or 0 where none is above 0)."""


@to_write
@given(m=S.class_matrix())
def test_WK3_a_week_is_never_milder_than_any_window_that_contains_it(m):
    """WK3. label[w] >= class[i] for every window i with w-3 <= i <= w."""


@to_write
@given(m=S.class_matrix(), i=st.integers(0, 21), cls=st.integers(1, 3))
def test_WK4_one_window_of_a_class_over_a_quiet_season_colours_exactly_its_four_weeks(m, i, cls):
    """WK4. All windows none except window i with class c: weeks i .. i+3 are c and every other week is 0 (the class never leaks past the window's
    four weeks); i + 3 is within the labelled weeks."""


@to_write
@given(m=S.class_matrix(), cls=st.integers(0, 3))
def test_WK5_if_every_window_has_the_same_class_so_does_every_week(m, cls):
    """WK5. Windows all of class c (including the first and last: weeks at the ends are in only one window): all n + 3 weeks are c."""


@to_write
@given(m=S.class_matrix())
def test_WK6_the_first_week_has_the_class_of_the_first_window_and_the_last_that_of_the_last_window(m):
    """WK6. label[0] == class[0] (only the first window contains week 0) and label[-1] == class[-1]."""


@to_write
@given(m=S.class_matrix(), bump=st.integers(0, 21))
def test_WK7_a_worse_window_never_makes_a_week_milder(m, bump):
    """WK7. Raise one window's class: no week's label falls, and only its four weeks can change."""


@to_write
@given(m=S.class_matrix())
def test_WK8_the_labels_do_not_depend_on_the_order_the_pixels_are_in(m):
    """WK8. Reverse or shuffle the pixels (columns): the labels are reversed or shuffled the same way; each pixel is labelled alone."""


@to_write
@given(m=S.class_matrix())
def test_WK9_time_reversed_windows_give_time_reversed_weeks(m):
    """WK9. Reversing the windows reverses the weeks (the rule has no direction): weekly_labels(m[::-1]) == weekly_labels(m)[::-1]."""


@to_write
def test_WK10_the_season_is_22_windows_and_25_weeks_from_19_to_43():
    """WK10. With the season's 22 windows (weeks 19-40): 25 labels, the label of week 43 coming from the window of week 40 alone, week 19 from
    the window of week 19 alone (rules.weekly_labels depends on config.WINDOW_WEEKS = 4; classify.SEASON_WEEKS = 19..43)."""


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
