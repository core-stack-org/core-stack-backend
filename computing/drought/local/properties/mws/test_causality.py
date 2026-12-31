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

import numpy as np
import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

from computing.drought.local import mws, rules
from computing.drought.local.properties.mws import oracle, strategies as S
from computing.drought.local.properties.scaffold import to_write

SLOW = settings(max_examples=30, deadline=None, suppress_health_check=list(HealthCheck))
SEASON = 2020
CODES = st.integers(0, mws._CODES - 1).filter(lambda c: mws.combination_class(c) >= 1 and (c // 27) % 8 >= 1)


def causality_of(case):
    onset, weekly, normal, spi, vci, mai, sown, has_crop = case
    rain = mws.mws_rain(SEASON, onset, weekly, normal, spi)
    labels, summary = mws.mws_classes(rain, vci, mai, sown, has_crop)
    (_, _, severe_moderate), (_, _, mild) = mws.causality_columns(SEASON, rain, vci, mai, sown, summary)
    return rain, summary, severe_moderate, mild


@to_write
@given(code=CODES)
def test_CA1_combination_text(code):
    """CA1. For a code made of (class 1-3, trigger bits 1-7, three impacts 0-2): mws.combination_text(code) equals oracle.combination(...) of
    those parts, and the class is mws.combination_class(code). Enumerate all 3 x 7 x 27 = 567 codes instead of sampling.
    Also covered here (by the exact comparison or a pinned example):
    - Bits 1, 2, 4 = dry spell, scanty rain, SPI: bits 5 reads 'dry spell + SPI'; 7 reads 'dry spell + scanty rain + SPI'.
    """


@to_write
@SLOW
@given(case=S.indicator_cases())
def test_CA5_causality_columns(case):
    """CA5. At most 3 keys; counts non-increasing; each count = the number of windows whose (class, triggers, impacts) give that text, counted
    by hand with oracle.combination over the windows.
    Also covered here (by the exact comparison or a pinned example):
    - For an MWS with more than 5 moderate + severe weeks (summary weeks_moderate + weeks_severe) both columns are JSON objects; otherwise both are None; in a drought year with no mild window the mild column is '{}'.
    - Every key of severe_moderate starts with 'moderate:' or 'severe:'; every key of mild starts with 'mild:'; the counts of the top three never exceed the number of windows of those classes that start at or after the onset week.
    - json.loads of each non-None column gives {str: int} with int >= 1; keys are distinct texts.
    """


@to_write
@given(entries=st.lists(st.tuples(CODES, st.integers(1, 5)), min_size=1, max_size=8, unique_by=lambda e: e[0]), seed=st.randoms(use_true_random=False))
def test_CA6_top_three_ranking(entries, seed):
    """CA6. mws._top(entries) equals oracle.top_three of the same entries (texts via combination_text); shuffling entries does not change it."""


@to_write
def test_CA9_codes_are_distinct():
    """CA9. _CODES = 4 classes x 8 trigger sets x 27 impact sets = 864; distinct (class, bits, impacts) give distinct codes and every code below
    _CODES decodes; class 0 (no drought) never appears in a column."""
