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
import datetime as dt
import math

import numpy as np
import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

from computing.drought.local import mws
from computing.drought.local.properties import reference
from computing.drought.local.properties.mws import oracle, strategies as S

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


def labels_of(case, rain, j):
    """The 25 weekly labels (weeks 19-43) of MWS j by hand (oracle), 255 where there is none."""
    onset, weekly, normal, spi, vci, mai, sown, crop = case
    week = float(rain["onset_week"][j])
    classes = oracle.window_classes(week, triggers_of(rain, j), vci[:, j].tolist(), mai[:, j].tolist(), float(sown[j]))
    return oracle.season_labels(classes, week, bool(crop[j]))


def season_columns(case, kharif_km2=0.0):
    rain, labels, summary = classes_of(case)
    sown = case[6]
    return rain, {name: values for name, _, values in mws.layer_columns(SEASON, rain, labels, summary, np.full(len(sown), kharif_km2), sown)}


@SLOW
@given(case=S.indicator_cases())
def test_CC4_labels_and_frequencies(case):
    """CC4. For each MWS, from the labels worked out by hand: drought_labels_<y> is '[c,c,...]', one class per week from the onset week to week 43
    (no 255 in it), None without a class (no onset or no cropland); total_weeks_<y> is 43 - onset week + 1 where there is an onset, whether or
    not there is cropland, and for an MWS with a class it is the length of the list; number_of_weeks_in_<no, mild, moderate, severe>_drought_<y>
    count the weeks of each class (and add up to total_weeks); freq_of_drought_<y>_at_threshold_<k> is the number of weeks of class k or worse
    (k = 0 .. 3: threshold 0 is the total weeks) and intensity_of_drought_<y>_at_threshold_<k> the mean class of those weeks to 3
    decimals, 0.0 when there are none (the code writes 0, not missing); all of them None without a class."""
    rain, cols = season_columns(case)
    for j in range(len(case[6])):
        week = float(rain["onset_week"][j])
        want = [v for v in labels_of(case, rain, j) if v != 255]
        assert cols[f"total_weeks_{SEASON}"][j] == (None if math.isnan(week) else 43 - int(week) + 1)
        if not (case[7][j] and not math.isnan(week)):
            assert cols[f"drought_labels_{SEASON}"][j] is None and cols[f"freq_of_drought_{SEASON}_at_threshold_0"][j] is None
            assert cols[f"intensity_of_drought_{SEASON}_at_threshold_0"][j] is None and cols[f"number_of_weeks_in_no_drought_{SEASON}"][j] is None
            continue
        assert cols[f"drought_labels_{SEASON}"][j] == "[" + ",".join(map(str, want)) + "]" and len(want) == cols[f"total_weeks_{SEASON}"][j]
        for k, name in enumerate(("no", "mild", "moderate", "severe")):
            assert cols[f"number_of_weeks_in_{name}_drought_{SEASON}"][j] == want.count(k)
            worse = [v for v in want if v >= k]
            assert cols[f"freq_of_drought_{SEASON}_at_threshold_{k}"][j] == len(worse)
            assert cols[f"intensity_of_drought_{SEASON}_at_threshold_{k}"][j] == (round(sum(worse) / len(worse), 3) if worse else 0.0)


@given(day=st.integers(1, 365), season=st.sampled_from([2019, 2020, 2021, 2024]))
def test_CC6_onset_date_text(day, season):
    """CC6. monsoon_onset_<y> is 'Y-M-D' with no zero padding (2020-6-18), the date of the onset day of the year (day 1 is 1 January, and a
    leap year counts 29 February, so day 170 is 18 June in 2020 and 19 June in 2021); None for an MWS without onset. Pinned: 2020 day 170, 2021 day 170, day 1."""
    n = 2
    rain = mws.mws_rain(season, np.array([float(day), np.nan]), np.zeros((52, n)), np.ones((52, n)), np.zeros((22, n)))
    labels, summary = mws.mws_classes(rain, np.full((22, n), np.nan), np.full((22, n), np.nan), np.full(n, np.nan), np.ones(n, dtype=bool))
    got = [values for name, _, values in mws.layer_columns(season, rain, labels, summary, np.zeros(n), np.full(n, np.nan))
           if name == f"monsoon_onset_{season}"][0]
    date = dt.date(season, 1, 1) + dt.timedelta(days=day - 1)
    assert got == [f"{date.year}-{date.month}-{date.day}", None]


def test_CC6_onset_date_pinned():
    for season, day, text in ((2020, 170, "2020-6-18"), (2021, 170, "2021-6-19"), (2020, 1, "2020-1-1"), (2020, 366, "2020-12-31")):
        rain = mws.mws_rain(season, np.array([float(day)]), np.zeros((52, 1)), np.ones((52, 1)), np.zeros((22, 1)))
        labels, summary = mws.mws_classes(rain, np.full((22, 1), np.nan), np.full((22, 1), np.nan), np.full(1, np.nan), np.ones(1, dtype=bool))
        got = [v for name, _, v in mws.layer_columns(season, rain, labels, summary, np.zeros(1), np.full(1, np.nan)) if name.startswith("monsoon_onset")]
        assert got == [[text]]


def test_CC7_window_columns_named():
    """CC7. mws.LAYER_WINDOWS are weeks 21..40 (weeks 19 and 20 never count and have no columns); window_columns gives the 10 kinds of column for
    each of the 20 windows, named <name>_<Y-M-D> of the window's first day (week 21 starts 21 May, week 10 on is 5 March + 7 days a week, the same
    dates every year, leap or not), 200 columns and no other; counted_windows(onset_week) is True for the windows starting in or after the
    onset week, none for an MWS without onset; every window column of a window that is not counted is None, even the rain ones, and
    window_columns raises ValueError for an MWS with onset before week 21."""
    assert mws.LAYER_WINDOWS == list(range(21, 41))
    for season in (2019, 2020):
        rain = mws.mws_rain(season, np.array([170.0, np.nan]), np.zeros((52, 2)), np.ones((52, 2)), np.zeros((22, 2)))
        labels, _ = mws.mws_classes(rain, np.zeros((22, 2)), np.zeros((22, 2)), np.zeros(2), np.ones(2, dtype=bool))
        cols = {name: values for name, _, values in mws.window_columns(season, rain, labels, *(np.zeros((22, 2)),) * 4)}
        dates = [f"{(d := dt.date(season, 3, 5) + dt.timedelta(days=7 * (w - 10))).year}-{d.month}-{d.day}" for w in range(21, 41)]
        kinds = ("weekly_label", "dryspell", "monthly_rainfall_deviation", "rfdev_class", "spi", "meteorological_drought", "vci", "et", "pet", "mai")
        assert set(cols) == {f"{kind}_{date}" for kind in kinds for date in dates} and len(cols) == 200
        for w, date in zip(range(21, 41), dates):
            for kind in kinds:
                values = cols[f"{kind}_{date}"]
                assert values[1] is None                                    # the MWS without onset
                assert (values[0] is None) == (w < 25)                      # onset day 170 is week 25
    counted = mws.counted_windows(np.array([25.0, np.nan, 21.0]))
    assert counted.shape == (22, 3) and counted[:, 1].sum() == 0
    assert [w for i, w in enumerate(mws.WINDOW_STARTS) if counted[i, 0]] == list(range(25, 41))
    assert [w for i, w in enumerate(mws.WINDOW_STARTS) if counted[i, 2]] == list(range(21, 41))
    rain = mws.mws_rain(2020, np.array([135.0]), np.zeros((52, 1)), np.ones((52, 1)), np.zeros((22, 1)))        # 14 May: week 20
    assert rain["onset_week"][0] == 20
    with pytest.raises(ValueError):
        mws.window_columns(2020, rain, np.zeros((25, 1), dtype=np.uint8), *(np.zeros((22, 1)),) * 4)


@SLOW
@given(case=S.indicator_cases())
def test_CC10_columns_repeat_values(case):
    """CC10. For each MWS and window that counts: meteorological_drought_<date> is the trigger (reference.rain_trigger of the window's dry spell,
    deviation and SPI), dryspell_<date> the dry spell of the window and weekly_label_<date> the label of the week starting that day (None for 255):
    the columns agree with the numbers the classes used. Types: a column declared 'int' holds Python ints, 'float' Python floats, 'str' strings;
    missing is None (never NaN, and 0 only where it is a value), in every column type, the 'str' ones included (drought_labels, rfdev_class,
    monsoon_onset)."""
    rain, labels, summary = classes_of(case)
    vci, mai = case[4], case[5]
    columns = (mws.layer_columns(SEASON, rain, labels, summary, np.zeros(3), case[6])
               + mws.window_columns(SEASON, rain, labels, vci, np.full(vci.shape, 12.34), np.full(vci.shape, 23.45), mai))
    kinds = {"int": int, "float": float, "str": str}
    for name, kind, values in columns:
        for value in values:
            assert value is None or type(value) is kinds[kind], (name, value)
    named = {name: values for name, _, values in columns}
    for j in range(3):
        week = float(rain["onset_week"][j])
        triggers = triggers_of(rain, j)
        for w in mws.LAYER_WINDOWS:
            date, i = mws.window_date(SEASON, w), w - 19
            counted = not math.isnan(week) and w >= week
            label = labels[i, j]
            assert named[f"meteorological_drought_{date}"][j] == (int(triggers[i]) if counted else None)
            assert named[f"dryspell_{date}"][j] == (int(rain["dry_spell"][i][j]) if counted else None)
            assert named[f"weekly_label_{date}"][j] == (int(label) if counted and label != 255 else None)


def class_of_deviation(deviation):
    if deviation is None or math.isnan(deviation):
        return None
    return "Normal rf" if deviation >= -19 else "Scanty rf" if deviation <= -60 else "Deficit rf"


EDGES = [-19.0, -18.9999, -19.0001, -60.0, -59.9999, -60.0001, 0.0, 100.0, -100.0, float("nan")]


@given(deviations=st.lists(st.one_of(st.sampled_from(EDGES), st.floats(-150, 300, allow_nan=False)), max_size=12))
def test_CC11_rfdev_class(deviations):
    """CC11. rfdev_class(deviation): 'Normal rf' at -19 or above, 'Scanty rf' at -60 or worse (the 2020 scanty limit), 'Deficit rf' between, None where the
    deviation is missing; the edges are pinned (-19 and -60 are in the class on the worse side of the number that is above or below them: -19 Normal,
    -19.0001 Deficit, -60 Scanty, -59.9999 Deficit). The text in a layer's rfdev_class_<date> is the class of the deviation written beside it."""
    got = mws.rfdev_class(np.array(deviations, dtype=float)).tolist()
    assert got == [class_of_deviation(d) for d in deviations]
    pinned = mws.rfdev_class(np.array([-19.0, -19.0001, -60.0, -59.9999, np.nan])).tolist()
    assert pinned == ["Normal rf", "Deficit rf", "Scanty rf", "Deficit rf", None]


@SLOW
@given(case=S.indicator_cases())
def test_CC11_class_beside_deviation(case):
    """CC11 (in the columns). For every window column set of a case, rfdev_class_<date> is the class of monthly_rainfall_deviation_<date> (None where it is None)."""
    rain, labels, _ = classes_of(case)
    vci = case[4]
    named = {name: values for name, _, values in mws.window_columns(SEASON, rain, labels, vci, vci, vci, vci)}
    for week in mws.LAYER_WINDOWS:
        date = mws.window_date(SEASON, week)
        assert named[f"rfdev_class_{date}"] == [class_of_deviation(d) for d in named[f"monthly_rainfall_deviation_{date}"]]
