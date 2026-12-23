"""Checks that the scaffolding itself works, so a failing property test points at the code and not at the helpers.
These run (they are not marked to_write)."""
import datetime as dt
import math

import numpy as np
import pytest
from hypothesis import HealthCheck, given, settings

from computing.drought.local import onset, rainfall as rf
from computing.drought.local.properties.rainfall import oracle, strategies as S
from computing.drought.local.properties.rainfall.world import COLS, ROWS, fake_onset, fixed_onset, rain_world
from computing.drought.local.store import read_bands

SLOW = settings(max_examples=15, deadline=None, suppress_health_check=list(HealthCheck), database=None)


# ---- strategies ------------------------------------------------------------------------------------------------------------

@SLOW
@given(case=S.daily_year(missing=True))
def test_daily_years_have_all_days_some_missing(case):
    year, daily = case
    assert daily.shape[0] == (366 if year % 4 == 0 else 365) and daily.dtype == np.float32


@SLOW
@given(totals=S.window_totals_by_year())
def test_window_totals_shape_and_sign(totals):
    assert totals.ndim == 2 and (totals >= 0).all()


@SLOW
@given(sample=S.gamma_samples())
def test_gamma_samples_are_positive(sample):
    alpha, beta, totals = sample
    assert (totals > 0).all() and len(totals) == 30


@SLOW
@given(past=S.past_weekly())
def test_past_weekly_has_52_weeks(past):
    assert past.shape == (3, 52, ROWS, COLS)


# ---- the oracle ------------------------------------------------------------------------------------------------------------

def test_oracle_weeks_cover_each_day_once():
    for year in (2019, 2020, 2100, 2000):
        days = [d for week in range(1, 53) for d in oracle.week_days(year, week)]
        assert len(days) == len(set(days)) == (366 if year % 4 == 0 and (year % 100 or year % 400 == 0) else 365)
    assert len(oracle.week_days(2020, 9)) == 8 and len(oracle.week_days(2019, 9)) == 7 and len(oracle.week_days(2019, 52)) == 8


def test_oracle_missing_day_blanks_week():
    daily = {d: 1.0 for week in range(1, 53) for d in oracle.week_days(2019, week)}
    daily[dt.date(2019, 3, 1)] = math.nan
    totals = oracle.weekly_totals(daily, 2019)
    assert math.isnan(totals[9]) and totals[8] == 7.0 and totals[52] == 8.0


def test_oracle_stored_forms_round_and_clip():
    assert oracle.stored_percent(2.5) == 2 and oracle.stored_percent(3.5) == 4 and oracle.stored_percent(math.nan) == -32768
    assert oracle.stored_percent(1e9) == 32767 and oracle.stored_spi(-1.5004) == -150 and oracle.stored_spi(math.nan) == -32768


def test_oracle_spi_of_median_is_zero():
    from scipy import stats
    assert oracle.spi(float(stats.gamma.ppf(0.5, 2.0, scale=20.0)), 2.0, 20.0, 0.0) == pytest.approx(0.0, abs=1e-9)


# ---- the world ------------------------------------------------------------------------------------------------------------

def test_world_reads_back_with_fixed_onset():
    with rain_world() as w:
        w.put_marker()
        w.put_day(dt.date(1985, 1, 1), np.full((ROWS, COLS), 2.5))
        assert rf._read_day(w.paths, dt.date(1985, 1, 1))[0, 0] == pytest.approx(2.5)
        w.put_day(dt.date(1985, 1, 2), np.full((ROWS, COLS), np.nan))
        assert np.isnan(rf._read_day(w.paths, dt.date(1985, 1, 2))).all()          # the nodata is read as NaN
        w.put_weekly(1984, 3.0)
        assert np.nanmax(rf.read_weekly(w.paths, 1984)) == 3.0
        on = fixed_onset(1985, week=22)
        assert set(on) == {"day", "week", "source", "earliest", "region", "india", "kerala"} and on["week"].shape == (ROWS, COLS)
        assert rf.chirps_grid(w.paths)[2] == (ROWS, COLS)


def test_stage_runs_on_fixed_onset():
    with rain_world() as w:
        w.put_past_years(1985, 4.0)
        w.put_weekly(1985, 3.0)
        w.put_regions()
        with fake_onset(w) as asked:
            made = rf.run(w.paths, [1985], workers=1)
        assert asked == [1985] and list(made) == [1985]
        assert read_bands(rf.season_file(w.paths, 1985)).shape == (95, ROWS, COLS)
