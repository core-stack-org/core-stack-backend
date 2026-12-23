"""CHIRPS days summed into the 52 standard weeks (primer 2.4 and 2.1; rainfall.compute_weekly, _read_day).

compute_weekly(paths, year, last_week=52) reads each CHIRPS day of weeks 1..last_week and adds them week by week: (52, rows, cols) float32, weeks after
last_week NaN. CHIRPS' nodata (-9999) is read as NaN, so a day without data makes its week's total NaN. A week has 7 days, except week 9 (8 in a leap year) and
week 52 (8 days: 24-31 December).
Use world.py: put_day(day, array), put_year_days(year, fn), put_marker(). Start from: S.daily_year(), S.LAST_WEEKS; oracle.week_days, oracle.weekly_totals.
Putting every day of a year takes about 0.5 s: use few examples (SLOW).
"""
import datetime as dt

import numpy as np
import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

from computing.drought.local import rainfall as rf
from computing.drought.local.properties.rainfall import oracle, strategies as S
from computing.drought.local.properties.rainfall.world import COLS, ROWS, rain_world
from computing.drought.local.properties.scaffold import to_write

SLOW = settings(max_examples=6, deadline=None, suppress_health_check=list(HealthCheck), database=None)


# A written example, to set the pattern: each week's total is the sum of exactly its own days, in a leap year and not.
@SLOW
@given(year=st.sampled_from([2019, 2020, 2023, 2024]), seed=st.integers(0, 2**31 - 1))
def test_WT1_week_is_sum_of_its_days(year, seed):
    """WT1. For every week 1..52, compute_weekly(paths, year)[week - 1] equals the sum over oracle.week_days(year, week) of that day's rain (cell by
    cell, to float32 accuracy); the result has shape (52, rows, cols) and dtype float32."""
    rng = np.random.default_rng(seed)
    with rain_world() as w:
        daily = {}
        day = dt.date(year, 1, 1)
        while day.year == year:
            daily[day] = rng.integers(0, 300, (ROWS, COLS)).astype(np.float32) / 4
            w.put_day(day, daily[day])
            day += dt.timedelta(days=1)
        w.put_marker()
        weekly = rf.compute_weekly(w.paths, year)
        assert weekly.shape == (52, ROWS, COLS) and weekly.dtype == np.float32
        for week in range(1, 53):
            expected = sum(daily[d].astype(np.float64) for d in oracle.week_days(year, week))
            assert np.allclose(weekly[week - 1], expected, rtol=1e-6, atol=1e-6), week


@to_write
def test_WT3_leap_year_and_partial_year_edges():
    """WT3. Put 1 mm on 29 Feb 2020 only: week 9 of 2020 is 1 and no other week is; put 1 mm on every day: week 9 is 8 mm in 2020 and 7 mm in 2019, week 52 is
    8 mm in both, every other week 7 mm.
    Also covered here (by the exact comparison or a pinned example):
    - Sum of the 52 weeks of a cell == sum of its 365 or 366 daily values (nothing lost, nothing counted twice), for leap and ordinary years.
    - compute_weekly(paths, year, last_week=last): bands 1..last have totals, bands last+1..52 are all NaN; days after week `last` are not read (the files may be missing: put only days up to week_end(year, last)).
    - A day stored as -9999 (the nodata) on one cell: that cell's total in the day's week is NaN and every other week and cell is unchanged. (Observation: the week is not summed over the days that exist; the NaN also reaches the normals and the SPI history of every later season.)
    - All totals >= 0 where defined; with no rain on any day all totals are exactly 0.
    - Scaling every day's rain by a factor scales each week's total by it (so dry weeks, deviation and SPI are unchanged: see dryness DW2 and SP3).
    - Rain on one cell only: only that cell has totals above 0 in every week with rain; the others are 0.
    """


@to_write
def test_WT8_missing_day_file_raises():
    """WT8. A year with one day file missing: compute_weekly raises (rasterio error) instead of returning a total without that day."""
