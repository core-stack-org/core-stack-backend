"""The whole onset step: `onset.season_onset(paths, season, read_day)` on the tiny synthetic India (world.py).

Build a world with tiny_world(season, lag_days=..., year_rain=make_year(season, kerala_pair_start=..., area_wet_days=...)).
The result is a dict: day, week, source, earliest, region, india, kerala. Each test makes a small world, so keep
max_examples small.
"""
import datetime as dt

import numpy as np
import pytest
from hypothesis import given, settings, strategies as st

from computing.drought.local import onset
from computing.drought.local.properties import reference
from computing.drought.local.properties.onset import oracle, strategies as S
from computing.drought.local.properties.scaffold import to_write
from computing.drought.local.properties.onset.world import COLS, ROWS, TRANSFORM, make_year, tiny_world

FEW = settings(max_examples=15, deadline=None)


@to_write
@FEW
@given(season=st.integers(1983, 2030), start=st.integers(20, 60))
def test_O1_the_week_contains_the_onset_day(season, start):
    """O1. week == reference.week_of(date of day) for every land cell, and week >= 21 (the micro-watershed layer relies on
    this and raises if it fails)."""


@to_write
@FEW
@given(season=st.integers(1983, 2030), start=st.integers(20, 60), lag=S.USUAL_LAGS)
def test_O3_onset_is_after_earliest_and_only_on_land(season, start, lag):
    """O3. day >= earliest in every land cell (the earliest day itself is E1; see test_first_pair P8 for the clip at 31
    August). Cells of region 0: day NaN, week 0, source 0."""


@to_write
@FEW
@given(season=st.integers(1983, 2030), start=st.integers(20, 60), code=S.REGION_CODES)
def test_O5_only_ladakh_has_no_rain_test(season, start, code):
    """O5. A world with Ladakh (region 7) cells among cells of another region `code`: Ladakh cells have source 2 and day ==
    earliest, the others source 1 or 3 (the earliest day's own settings are E1)."""
