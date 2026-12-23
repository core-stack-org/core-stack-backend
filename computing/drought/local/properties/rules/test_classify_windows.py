"""The windows of a season: from the onset week on, only a trigger of exactly 1 (primer 2.8; classify.window_classes).

classify.window_classes(onset, triggers, vci, mai, sown) -> (22, ...) uint8: the class of each window of weeks 19-40 by the rule
(rules.window_class); a window counts only if it starts in or after the onset week (earlier windows are 0), and only if its trigger is
exactly 1 (0, missing and any other number are no trigger); the three impact classes are made from VCI and MAI of each window and ONE area
sown for the season; a missing indicator is normal. onset is a week (NaN: none, then every window is 0).
Start from: S.season_cases() (use its onset, triggers, vci, mai, sown); oracle.window_classes (one pixel).
"""
import numpy as np
import pytest
from hypothesis import given, strategies as st

from computing.drought.local import classify
from computing.drought.local.properties.rules import oracle, strategies as S
from computing.drought.local.properties.scaffold import to_write


@to_write
@given(case=S.season_cases())
def test_CW1_the_windows_match_the_oracle_pixel_by_pixel(case):
    """CW1. classify.window_classes(onset, triggers, vci, mai, sown) equals oracle.window_classes for each pixel (S.pixel(case, j))."""


@to_write
@given(case=S.season_cases())
def test_CW2_a_window_before_the_onset_week_is_none_and_the_window_of_the_onset_week_counts(case):
    """CW2. Windows starting before the onset week: 0 whatever the evidence; the window starting exactly in the onset week counts (>=). With a
    trigger and severe impacts in every window, the classes are 0 up to the onset week and 3 from it."""


@to_write
@given(case=S.season_cases())
def test_CW3_without_an_onset_every_window_is_none(case):
    """CW3. onset NaN: all 22 windows 0, even with triggers and severe indicators."""


@to_write
@given(case=S.season_cases())
def test_CW4_only_a_trigger_of_exactly_one_is_a_trigger(case):
    """CW4. Trigger values 0, NaN, 2, -1: no trigger, class 0; 1: trigger. (The trigger comes from the stored band, an integer 0/1; NaN is made 0.)"""


@to_write
@given(case=S.season_cases())
def test_CW5_a_missing_indicator_counts_as_normal(case):
    """CW5. Set a window's VCI (or MAI, or the area sown) to NaN: the class equals that with a normal value (80, 100, 100); never worse."""


@to_write
@given(case=S.season_cases())
def test_CW6_one_area_sown_serves_every_window_of_the_season(case):
    """CW6. Change the area sown: the sown class changes in every window at the same time; its class enters every window of that pixel alike."""


@to_write
@given(case=S.season_cases())
def test_CW7_an_earlier_onset_never_lowers_any_windows_class(case):
    """CW7. Move the onset week earlier: no window's class falls (more windows count, none fewer)."""


@to_write
@given(case=S.season_cases())
def test_CW8_a_pixel_does_not_depend_on_the_pixels_around_it_and_the_shape_is_22_windows_of_uint8(case):
    """CW8. Result shape (22, rows, cols), dtype uint8, classes 0-3; shuffling the pixels shuffles the result; one pixel alone gives the same."""


@to_write
def test_CW9_the_windows_are_the_22_starting_in_weeks_19_to_40():
    """CW9. classify.WINDOW_STARTS = weeks 19..40 (the last window ends by week 43); onset 19 or earlier counts all 22."""
