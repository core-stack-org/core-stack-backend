"""Steps 3 and 4 (primer 2.3): the usual-lag floor and the earliest day, checked through the `earliest` that
`onset.season_onset` returns for every cell (they are inline steps of season_onset, not functions of their own).

floor    = max(Kerala date + usual lag - margin, Kerala date)
earliest = ceil(max(latitude limit, floor))

One property, E1, covers them: every cell against the oracle chain. It stands for what were separate properties in the first
plan (the floor south of 10 N, never before the Kerala date, longer lag never earlier, bigger margin never later, never
falling northwards, a shifted Kerala date shifting it): each follows from the equality, so none is tested on its own.

Build a world with tiny_world(season, lag_days={year: lag}, year_rain=make_year(season, kerala_pair_start=...), region=...)
from world.py; `region` can be an array of codes, so one world holds all seven regions in bands of rows. The Kerala date is
result["kerala"] (a date). The row latitude is 13.5 - (row + 0.5) * 0.05; rows 70 and below are at or south of 10 N. The
oracle is oracle.earliest_day(oracle.latitude_limit(...), oracle.usual_lag_floor(...)). Each example makes a world: keep
max_examples small.
"""
import datetime as dt

import numpy as np
import pytest
from hypothesis import given, settings, strategies as st

from computing.drought.local import onset
from computing.drought.local.properties.onset import oracle, strategies as S
from computing.drought.local.properties.scaffold import to_write
from computing.drought.local.properties.onset.world import COLS, ROWS, make_year, tiny_world

FEW = settings(max_examples=15, deadline=None)


@to_write
@FEW
@given(season=st.integers(1983, 2030), start=st.integers(20, 60), lag=S.USUAL_LAGS, codes=st.permutations([0, 1, 2, 3, 4, 5, 6, 7]))
def test_E1_earliest_follows_limit_floor_and_region(season, start, lag, codes):
    """E1. One world with bands of rows in the regions 0-7 (in the order `codes`; every year before the season has the lag
    `lag`): for every cell earliest == oracle.earliest_day(oracle.latitude_limit(Kerala date, row latitude, speed),
    oracle.usual_lag_floor(Kerala date, lag, margin)) with the speed and margin of the cell's region
    (oracle.PRIMER_REGIONS); a whole number; NaN where the region is 0. Bands reach rows north and south of 10 N, so the
    floor alone (south) and the limit (north) are both seen."""
