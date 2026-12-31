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
from rasterio.errors import RasterioIOError
from hypothesis import HealthCheck, example, given, settings, strategies as st

from computing.drought.local import rainfall as rf
from computing.drought.local.properties.rainfall import oracle, strategies as S
from computing.drought.local.properties.rainfall.world import COLS, ROWS, rain_world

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


@SLOW
@example(year=2020, last_week=52, hole=False, seed=None)      # 1 mm every day: week 9 has 8 days in a leap year, week 52 has 8
@example(year=2019, last_week=52, hole=False, seed=None)      # and 7 in an ordinary year
@example(year=2020, last_week=9, hole=False, seed=-1)         # only 29 February has rain
@example(year=2021, last_week=43, hole=True, seed=7)
@given(year=st.sampled_from([2019, 2020, 2021, 2024]), last_week=S.LAST_WEEKS, hole=st.booleans(), seed=st.one_of(st.none(), st.integers(-1, 2**31 - 1)))
def test_WT3_leap_partial_missing(year, last_week, hole, seed):
    """WT3. compute_weekly(paths, year, last_week) against the oracle, week by week and cell by cell, on days up to the end of week `last_week` only (the later day
    files do not exist, so they must not be read): weeks 1..last_week equal oracle.weekly_totals (NaN where it says NaN); weeks after it are all NaN. With `hole`,
    one day of one cell is the CHIRPS nodata (-9999): that cell's total in the day's week is NaN and no other week or cell changes. The exact comparison also gives:
    the weeks add up to the year (nothing lost, nothing counted twice, leap year or not), no total is negative, and a cell does not mix with its neighbour.
    Pinned as @example: 1 mm on every day gives 7 mm in every week but week 9 (8 mm in 2020, 7 in 2019) and week 52 (8 mm); 1 mm on 29 February only gives 1 mm in
    week 9 of 2020 and nothing anywhere else."""
    rng = np.random.default_rng(0 if seed is None else abs(seed))
    last_day = rf.week_end(year, last_week)
    daily = {}
    with rain_world() as w:
        day = dt.date(year, 1, 1)
        while day <= last_day:
            if seed is None:
                value = np.ones((ROWS, COLS), dtype=np.float32)
            elif seed < 0:
                value = np.full((ROWS, COLS), 1.0 if (day.month, day.day) == (2, 29) else 0.0, dtype=np.float32)
            else:
                value = rng.integers(0, 300, (ROWS, COLS)).astype(np.float32) / 4
            daily[day] = value
            day += dt.timedelta(days=1)
        if hole:
            bad_day = sorted(daily)[int(rng.integers(0, len(daily)))]
            daily[bad_day] = daily[bad_day].copy()
            daily[bad_day][int(rng.integers(0, ROWS)), int(rng.integers(0, COLS))] = np.nan
        for day, value in daily.items():
            w.put_day(day, value)
        w.put_marker()
        weekly = rf.compute_weekly(w.paths, year, last_week)
    assert weekly.shape == (52, ROWS, COLS)
    assert np.isnan(weekly[last_week:]).all()
    for r in range(ROWS):
        for c in range(COLS):
            want = oracle.weekly_totals({d: float(v[r, c]) for d, v in daily.items()}, year, last_week)
            for week in range(1, last_week + 1):
                got = float(weekly[week - 1, r, c])
                assert (np.isnan(got) and np.isnan(want[week])) or got == pytest.approx(want[week], abs=1e-6), (week, r, c)
    assert (weekly[~np.isnan(weekly)] >= 0).all()
    if seed is None:
        ones = weekly[:last_week, 0, 0]
        assert ones.tolist() == [8.0 if (k == 9 and year % 4 == 0) or k == 52 else 7.0 for k in range(1, last_week + 1)]
    if seed is not None and seed < 0 and last_week >= 9 and year % 4 == 0:
        assert weekly[8, 0, 0] == 1.0 and weekly[:9].sum() == 1.0 * ROWS * COLS


@SLOW
@given(year=st.sampled_from([2019, 2020]), where=st.floats(0, 1))
def test_WT8_missing_day_file_raises(year, where):
    """WT8. A year with one day file missing, anywhere in the year: compute_weekly raises (a rasterio error) and does not return a total without that day."""
    with rain_world() as w:
        w.put_year_days(year, lambda day: 1.0)
        w.put_marker()
        days = 366 if year % 4 == 0 else 365
        lost = dt.date(year, 1, 1) + dt.timedelta(days=min(int(where * days), days - 1))
        w.paths.chirps_day(lost).unlink()
        with pytest.raises(RasterioIOError):
            rf.compute_weekly(w.paths, year)
