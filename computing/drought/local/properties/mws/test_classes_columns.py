"""The classes of an MWS, its weekly labels, and the columns written (primer 2.9).

mws.mws_classes(rain, vci, mai, sown, has_crop): the 2020 rule on the MWS's own values, by classify.classify_arrays, as for a pixel:
weekly labels for weeks 19-43 and the summary (weeks of each class, season weeks, dry-spell weeks, ...).
mws.layer_columns: the season's columns (drought_labels, dryspell_length, freq_of_drought at thresholds 0-3, intensity, number_of_weeks_in_*,
kharif_cropped_sqkm, monsoon_onset, percent_of_area_cropped_kharif, total_weeks).
mws.window_columns: per window (the 20 LAYER_WINDOWS, 21 May to 1 October): weekly_label, dryspell, monthly_rainfall_deviation, rfdev_class, spi,
meteorological_drought, vci, et, pet, mai; empty (None) for a window that starts before the MWS's onset week, and for the class/indicator
columns where the MWS has no cropland.
Start from: S.indicator_cases() -> (onset_day, weekly, normal, spi, vci, mai, sown, has_crop) for mws.mws_rain / mws.mws_classes directly;
reference.window_class and reference.weekly_labels (one pixel) as the oracle for the rule.
"""
import math

import numpy as np
import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

from computing.drought.local import mws, rules
from computing.drought.local.properties import reference
from computing.drought.local.properties.mws import oracle, strategies as S
from computing.drought.local.properties.scaffold import to_write

SLOW = settings(max_examples=30, deadline=None, suppress_health_check=list(HealthCheck))
SEASON = 2020


def classes_of(case):
    onset, weekly, normal, spi, vci, mai, sown, has_crop = case
    rain = mws.mws_rain(SEASON, onset, weekly, normal, spi)
    labels, summary = mws.mws_classes(rain, vci, mai, sown, has_crop)
    return rain, labels, summary


@to_write
@SLOW
@given(case=S.indicator_cases())
def test_CC1_class_of_each_week(case):
    """CC1. For each MWS with an onset and cropland: window class = reference.window_class(trigger, (VCI, MAI, area sown impacts)) for each window from
    the onset week; weekly label = reference.weekly_labels of those; missing indicators count as normal (decided rule A). Compare labels[:, j]
    for weeks from the onset week; weeks before it are 255 (no data)."""


@to_write
@SLOW
@given(case=S.indicator_cases())
def test_CC3_missing_counts_as_normal(case):
    """CC3. Replace an indicator's NaN by a normal value (VCI 80, MAI 100, area sown 100): the classes do not change. Replace by a severe value: they
    never improve.
    Also covered here (by the exact comparison or a pinned example):
    - Observation: a window whose VCI (or MAI, or area sown) is missing is written 'VCI normal' (missing counts as normal); the text cannot tell 'normal' from 'unknown'. Pin as an example, or ask whether causality should say 'missing'.
    """


@to_write
def test_CC4_labels_and_frequencies():
    """CC4. drought_labels_<y> is '[c,c,...]' with one class per week from the onset week to 43 (no 255 in it); None without a class (no onset or
    no cropland). Its length equals total_weeks_<y>.
    Also covered here (by the exact comparison or a pinned example):
    - weeks_none + weeks_mild + weeks_moderate + weeks_severe = season_weeks = weeks from the onset week to week 43 (43 - onset_week + 1); dry_spell_weeks and longest_dry_spell in the summary are those of the MWS rain; none of it for an MWS without onset or cropland.
    - freq_of_drought_<y>_at_threshold_k = weeks with class >= k (k = 0 .. 3): threshold 0 = total weeks, and non-increasing in k. Intensity at k = the mean class of those weeks, to 3 decimals; 0.0 when there are none (the code writes 0, not missing).
    """


@to_write
def test_CC6_onset_date_text():
    """CC6. monsoon_onset_<y> is 'Y-M-D' (2020-6-18), the date of onset day of the year (leap years count 29 Feb); None without onset."""


@to_write
def test_CC7_window_columns_named():
    """CC7. mws.LAYER_WINDOWS are weeks 21..40; each window column is <name>_<Y-M-D> of the window's first day (mws.window_date); weeks 19 and 20 have
    none; the same 20 dates every year apart from the leap-year shift. window_columns raises ValueError for an MWS with onset before week 21.
    Also covered here (by the exact comparison or a pinned example):
    - mws.counted_windows(onset_week): True from the onset week on, none for an MWS without onset; every window column of a not-counted window is None, even the rain ones. Counted-window columns are filled except where the MWS has no cropland (class and indicator columns).
    """


@to_write
@SLOW
@given(case=S.indicator_cases())
def test_CC10_columns_repeat_values(case):
    """CC10. meteorological_drought_<date> = the trigger, dryspell_<date> = the dry spell of the window, weekly_label_<date> = the label of the week
    starting that day: the columns agree with the numbers the classes used (run layer_columns/window_columns on the result of CC1's inputs).
    Also covered here (by the exact comparison or a pinned example):
    - Counts are Python ints, indicators floats, text where text; missing is None (not NaN, not 0) in every column type, including the 'str' ones (drought_labels, rfdev_class, monsoon_onset).
    """
