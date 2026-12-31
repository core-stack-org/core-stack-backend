"""Drought causality (primer 2.9, the last part; mws.causality_columns).

For a drought year (more than mws.DROUGHT_YEAR_WEEKS = 5 moderate + severe weeks) the MWS gets two JSON objects: the top three combinations
over the windows classed moderate or severe, and over the windows classed mild, with how many windows had each; a combination is the window class,
the triggers that fired (dry spell, scanty rain, SPI) and each impact's class (VCI, MAI, area sown), written as e.g.
'moderate: scanty rain + SPI; VCI moderate, MAI severe, area sown normal'. A combination is coded as one integer (class, trigger bits 1/2/4,
the three impacts in base 3) so that windows can be counted by np.unique: mws.combination_text(code) decodes it, mws._top picks the three.
oracle.combination and oracle.top_three restate the text and the ranking (most windows, then the worse class, then the text).
Start from: S.indicator_cases(), run through mws.mws_rain, mws.mws_classes, mws.causality_columns; mws.combination_text over the codes.
"""
import json
import math
import random

import numpy as np
import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

from computing.drought.local import mws
from computing.drought.local.properties import reference
from computing.drought.local.properties.mws import oracle, strategies as S

SLOW = settings(max_examples=30, deadline=None, suppress_health_check=list(HealthCheck))
SEASON = 2020
CODES = st.integers(0, mws._CODES - 1).filter(lambda c: mws.combination_class(c) >= 1 and (c // 27) % 8 >= 1)


def causality_of(case):
    onset, weekly, normal, spi, vci, mai, sown, has_crop = case
    rain = mws.mws_rain(SEASON, onset, weekly, normal, spi)
    labels, summary = mws.mws_classes(rain, vci, mai, sown, has_crop)
    (_, _, severe_moderate), (_, _, mild) = mws.causality_columns(SEASON, rain, vci, mai, sown, summary)
    return rain, summary, severe_moderate, mild


def test_CA1_combination_text():
    """CA1. For every code made of (class 1-3, trigger bits 1-7, three impacts 0-2), 3 x 7 x 27 = 567 of them (enumerated, not sampled):
    mws.combination_text(code) equals oracle.combination of those parts, and mws.combination_class(code) is the class. The bits are
    dry spell 1, scanty rain 2, SPI 4 (bits 5 reads 'dry spell + SPI', 7 reads 'dry spell + scanty rain + SPI'), in that order."""
    for cls in (1, 2, 3):
        for bits in range(1, 8):
            for vci in range(3):
                for mai in range(3):
                    for sown in range(3):
                        code = (((cls * 8 + bits) * 3 + vci) * 3 + mai) * 3 + sown
                        assert mws.combination_class(code) == cls
                        assert mws.combination_text(code) == oracle.combination(cls, bits & 1, bits & 2, bits & 4, vci, mai, sown)
    assert mws.combination_text((((2 * 8 + 5) * 3 + 1) * 3 + 2) * 3 + 0) == "moderate: dry spell + SPI; VCI moderate, MAI severe, area sown normal"
    assert mws.combination_text((((3 * 8 + 7) * 3 + 0) * 3 + 0) * 3 + 0).startswith("severe: dry spell + scanty rain + SPI;")


def classes_of(case):
    """The rain, the weekly labels and the summary of an indicator case, as mws_rain and mws_classes give them."""
    onset, weekly, normal, spi, vci, mai, sown, has_crop = case
    rain = mws.mws_rain(SEASON, onset, weekly, normal, spi)
    labels, summary = mws.mws_classes(rain, vci, mai, sown, has_crop)
    return rain, labels, summary


def causality_of(case, j):
    """The two causality columns of MWS j by hand: None, None unless it is a drought year (more than 5 moderate + severe weeks) with a class;
    else the top three combinations of the windows classed moderate or severe, and of those classed mild, as {text: windows}."""
    onset, weekly, normal, spi, vci, mai, sown, crop = case
    rain = mws.mws_rain(SEASON, onset, weekly, normal, spi)
    week = float(rain["onset_week"][j])
    triggers = [reference.rain_trigger(bool(rain["dry_spell"][i][j]), float(rain["deviation"][i][j]), float(rain["spi"][i][j])) for i in range(22)]
    classes = oracle.window_classes(week, triggers, vci[:, j].tolist(), mai[:, j].tolist(), float(sown[j]))
    labels = oracle.season_labels(classes, week, bool(crop[j]))
    if not crop[j] or math.isnan(week) or sum(1 for label in labels if label in (2, 3)) <= 5:
        return None, None
    counted = {1: {}, 2: {}}
    for i, cls in enumerate(classes):
        if cls == 0:
            continue
        impacts = (reference.vci_impact(vci[i, j]), reference.mai_impact(mai[i, j]), reference.sown_impact(sown[j]))
        deviation, index = float(rain["deviation"][i][j]), float(rain["spi"][i][j])
        text = oracle.combination(cls, bool(rain["dry_spell"][i][j]), not math.isnan(deviation) and deviation <= -60, not math.isnan(index) and index < -1.5, *impacts)
        counted[1 if cls == 1 else 2].setdefault((text, cls), 0)
        counted[1 if cls == 1 else 2][(text, cls)] += 1
    top = lambda group: oracle.top_three([(text, cls, n) for (text, cls), n in group.items()])
    return top(counted[2]), top(counted[1])


def boundary_case(windows):
    """One MWS with onset in week 19 whose windows `windows` fire a trigger, all three impacts severe: each fired window is class severe."""
    fired = np.zeros((22, 1), dtype=bool)
    fired[list(windows)] = True
    rain = {"onset_week": np.array([19.0]), "triggers": fired, "dry_spell": fired, "deviation": np.zeros((22, 1)), "spi": np.zeros((22, 1)),
            "dry_spell_weeks": np.zeros(1), "longest_dry_spell": np.zeros(1)}
    vci, mai, sown, crop = np.full((22, 1), 30.0), np.full((22, 1), 40.0), np.array([60.0]), np.array([True])
    labels, summary = mws.mws_classes(rain, vci, mai, sown, crop)
    return [values[0] for _, _, values in mws.causality_columns(SEASON, rain, vci, mai, sown, summary)]


@SLOW
@given(case=S.indicator_cases())
def test_CA5_causality_columns(case):
    """CA5. causality_columns of an indicator case equals, MWS by MWS, the columns worked out by hand: both are None unless the MWS has a class and more
    than 5 moderate + severe weeks (a drought year), else both are JSON objects {text: windows}: the top three combinations (class, triggers
    fired, the three impacts, oracle.combination) of the windows classed moderate or severe, and of those classed mild ('{}' when there is none),
    counted over the windows that start at or after the onset week, with counts whole numbers of at least 1, most windows first. It follows
    that at most 3 keys are written, every key of severe_moderate starts with 'moderate:' or 'severe:' and every key of mild with 'mild:'. Pinned: five
    severe weeks (windows 19 and 20 fired, weeks 19-23) are not a drought year and six (three windows) are."""
    assert boundary_case([0, 1]) == [None, None]                       # 5 severe weeks (19-23) are not a drought year
    drought = boundary_case([0, 1, 2])                                # 6 are
    assert json.loads(drought[0]) == {"severe: dry spell; VCI severe, MAI severe, area sown severe": 3} and drought[1] == "{}"
    rain, labels, summary = classes_of(case)
    onset, weekly, normal, spi, vci, mai, sown, crop = case
    severe_moderate, mild = (values for _, _, values in mws.causality_columns(SEASON, rain, vci, mai, sown, summary))
    for j in range(len(sown)):
        want_sm, want_mild = causality_of(case, j)
        if want_sm is None:
            assert severe_moderate[j] is None and mild[j] is None
        else:
            assert json.loads(severe_moderate[j]) == want_sm and json.loads(mild[j]) == want_mild
            assert list(json.loads(severe_moderate[j])) == list(want_sm)
            assert all(key.startswith(("moderate:", "severe:")) for key in want_sm) and all(key.startswith("mild:") for key in want_mild)


@given(entries=st.lists(st.tuples(st.integers(1 * 216, 4 * 216 - 1), st.integers(1, 6)), unique_by=lambda e: e[0], min_size=0, max_size=9),
      seed=st.integers(0, 10 ** 6))
def test_CA6_top_three_ranking(entries, seed):
    """CA6. mws._top(entries) of (code, windows) pairs equals oracle.top_three of the same entries with their texts: the three that cover the
    most windows, most windows first, ties to the worse class and then to the text; fewer than three entries give them all, none gives {}.
    Shuffling the entries does not change it."""
    codes = [(code, n) for code, n in entries if mws.combination_class(code) >= 1]
    ranked = {mws.combination_text(c): (mws.combination_class(c), n) for c, n in codes}
    want = oracle.top_three([(text, cls, n) for text, (cls, n) in ranked.items()])
    assert mws._top(codes) == want
    shuffled = list(codes)
    random.Random(seed).shuffle(shuffled)
    assert mws._top(shuffled) == want
    assert list(mws._top(shuffled)) == list(want)


def test_CA9_codes_are_distinct():
    """CA9. The code of a combination is one integer below mws._CODES = 4 classes x 8 trigger sets x 27 impact sets = 864, every class has
    mws._PER_CLASS = 216 of them, and the 3 x 7 x 27 = 567 combinations of a drought window (classes mild to severe, at least one trigger)
    are written as 567 different texts, so counting codes with np.unique counts combinations. Class 0 (no drought) has no text and never
    appears in a column."""
    assert (mws._IMPACT_BASE, mws._PER_CLASS, mws._CODES) == (3, 216, 864)
    texts = {mws.combination_text(code) for code in range(mws._PER_CLASS, mws._CODES) if (code // 27) % 8 > 0}
    assert len(texts) == 567
    assert {mws.combination_class(code) for code in range(mws._CODES)} == {0, 1, 2, 3}
    with pytest.raises(KeyError):
        mws.combination_text(0)
