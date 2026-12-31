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
    """The rain, the weekly labels and the summary of an indicator case, as mws_rain and mws_classes give them."""
    onset, weekly, normal, spi, vci, mai, sown, has_crop = case
    rain = mws.mws_rain(SEASON, onset, weekly, normal, spi)
    labels, summary = mws.mws_classes(rain, vci, mai, sown, has_crop)
    return rain, labels, summary


def triggers_of(rain, j):
    """The trigger of each window of MWS j: its dry spell, deviation and SPI under the reference rule."""
    return [reference.rain_trigger(bool(rain["dry_spell"][i][j]), float(rain["deviation"][i][j]), float(rain["spi"][i][j])) for i in range(22)]


@SLOW
@given(case=S.indicator_cases())
def test_CC1_class_of_each_week(case):
    """CC1. Each MWS of an indicator case, from its own rain, VCI, MAI and area sown: the class of each of the 22 windows is the 2020 rule
    (reference.window_class of the trigger and the three impacts, a missing indicator counting as normal, decided rule A) for a window that
    starts at or after the onset week and none before it; the weekly labels (weeks 19-43) are the worst class of the windows containing
    each week (reference.weekly_labels), and 255 (no data) for a week before the onset week and for an MWS with no onset or no cropland;
    and the summary counts, for an MWS with an onset and cropland, the weeks of each class from the onset week to week 43 (they add up to
    the season weeks, 43 - onset week + 1), and the dry-spell weeks the rain gave."""
    onset, weekly, normal, spi, vci, mai, sown, crop = case
    rain, labels, summary = classes_of(case)
    for j in range(len(sown)):
        week = float(rain["onset_week"][j])
        classes = oracle.window_classes(week, triggers_of(rain, j), vci[:, j].tolist(), mai[:, j].tolist(), float(sown[j]))
        want = oracle.season_labels(classes, week, bool(crop[j]))
        assert labels[:, j].tolist() == want, j
        if crop[j] and not math.isnan(week):
            counts = [sum(1 for label in want if label == c) for c in range(4)]
            assert summary[:4, j].tolist() == counts and summary[4, j] == sum(counts) == 43 - int(week) + 1
            assert summary[5, j] == int(rain["dry_spell_weeks"][j]) and summary[6, j] == int(rain["longest_dry_spell"][j])


@SLOW
@given(case=S.indicator_cases())
def test_CC3_missing_counts_as_normal(case):
    """CC3. A missing indicator counts as normal (decided rule A): replacing every missing VCI, MAI and area sown of a case by a normal value (VCI 80, MAI
    100, area sown 100) changes no label and no summary number, and the causality text of the windows is the same, so it cannot tell 'normal' from
    'unknown' (a question for the maintainers: should it say 'missing'?). Replacing them by a severe value (VCI 30, MAI 40, area sown 60) never
    makes a week's label better."""
    onset, weekly, normal, spi, vci, mai, sown, crop = case
    fill = lambda vci_value, mai_value, sown_value: (onset, weekly, normal, spi, np.where(np.isnan(vci), vci_value, vci),
                                                     np.where(np.isnan(mai), mai_value, mai), np.where(np.isnan(sown), sown_value, sown), crop)
    rain, labels, summary = classes_of(case)
    rain_n, labels_n, summary_n = classes_of(fill(80.0, 100.0, 100.0))
    assert np.array_equal(labels, labels_n) and np.array_equal(summary, summary_n)
    for (_, _, theirs), (_, _, ours) in zip(mws.causality_columns(SEASON, rain, vci, mai, sown, summary),
                                            mws.causality_columns(SEASON, rain_n, fill(80.0, 100.0, 100.0)[4], fill(80.0, 100.0, 100.0)[5],
                                                                  fill(80.0, 100.0, 100.0)[6], summary_n)):
        assert theirs == ours
    _, labels_s, _ = classes_of(fill(30.0, 40.0, 60.0))
    seen = labels != 255
    assert (labels_s[seen] >= labels[seen]).all()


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
