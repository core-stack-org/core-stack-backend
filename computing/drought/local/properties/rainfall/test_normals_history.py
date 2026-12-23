"""The years a season is compared with, and the normals and history built from them (primer 2.4; rainfall.run, season_rain, rain_normal_years, history_window_totals).

Season Y is compared with the CHIRPS record 1981 .. Y-1 (config.rain_normal_years): the normals are the mean of those years' weekly totals (a running sum in run(), in float64,
then float32), the history for the SPI is weeks 19-43 of each of those years (float32). The season's own year and later years are never part of either, so a finished season does
not change when later years are added. run() reads each past year once. (Window totals of normals and history: dryness DV1-DV9.)
Use world.py: put_past_years(season, weekly), put_weekly, put_regions, fake_onset; run(paths, [season], workers=1). Start from: S.past_weekly(), S.SEASON_YEAR.
"""
import numpy as np
import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

from computing.drought.local import rainfall as rf
from computing.drought.local.config import rain_normal_years
from computing.drought.local.properties.rainfall import oracle, strategies as S
from computing.drought.local.properties.rainfall.world import COLS, ROWS, fake_onset, rain_world
from computing.drought.local.properties.scaffold import to_write
from computing.drought.local.store import read_bands, band_names

SLOW = settings(max_examples=12, deadline=None, suppress_health_check=list(HealthCheck), database=None)
SEASON = 1985


def deviation_w19(world):
    names = band_names(rf.season_file(world.paths, SEASON))
    return read_bands(rf.season_file(world.paths, SEASON), ["deviation_pct_w19"])[0]


# A written example, to set the pattern: the deviation is against the mean of the years before the season, and adding a later year changes nothing.
@SLOW
@given(past=st.lists(st.integers(0, 60), min_size=4, max_size=4), season_rain=st.integers(0, 60), later=st.integers(0, 500))
def test_NH1_only_earlier_years_are_normals(past, season_rain, later):
    """NH1. Weekly rain is constant over the weeks of a year: past years 1981-1984 get `past`, the season `season_rain`. The deviation of window 19 is
    (season - mean(past)) / mean(past) x 100, stored rounded (within half a step), and missing where the mean is 0. Then the season file is removed, a weekly file of 1986 with
    `later` mm is put there, and run again: the season's bands are exactly the same."""
    with rain_world() as w:
        w.put_past_years(SEASON, lambda year: float(past[year - 1981]))
        w.put_weekly(SEASON, float(season_rain))
        w.put_regions()
        with fake_onset(w):
            rf.run(w.paths, [SEASON], workers=1)
            first = read_bands(rf.season_file(w.paths, SEASON))
            mean = sum(past) / 4
            expected = (season_rain - mean) / mean * 100 if mean > 0 else None
            got = float(deviation_w19(w)[0, 0])
            if expected is None:
                assert np.isnan(got)
            else:
                assert abs(got - expected) <= 0.5 + 1e-4
            rf.season_file(w.paths, SEASON).unlink()
            w.put_weekly(1986, float(later))
            rf.run(w.paths, [SEASON], workers=1)
        assert np.array_equal(read_bands(rf.season_file(w.paths, SEASON)), first, equal_nan=True)


@to_write
def test_NH2_normals_are_past_weekly_means():
    """NH2. rain_normal_years(Y) == (1981, Y - 1) for every season; the file's rain_normal_years tag is '1981-<Y-1>' and its spi tag names the same years; the summary's
    normal_years agrees. rain_normal_years(1981) is the empty range (calendar YR5).
    Also covered here (by the exact comparison or a pinned example):
    - With weekly files of past years from `past` (3 years: SEASON = 1984): the normals run() builds (patch season_rain to record its `normals` argument) equal past.mean(axis=0) (float32), week by week and cell by cell.
    - The `history` argument of season_rain has shape (years, 25, rows, cols) and equals past[:, 18:43] (year order 1981, 1982, ...); history_window_totals(history, 19) is the sum of its first four weeks.
    """


@to_write
def test_NH5_missing_and_zero_normals():
    """NH5. NaN in one week of one past year at one cell: that week's normal there is NaN (the running sum is not nan-aware) and so are the window normals containing it, the deviation
    and SPI of those windows (stored missing); other cells and weeks are unchanged.
    Also covered here (by the exact comparison or a pinned example):
    - A cell with 0 rain in every past week: normal 0; deviation_pct_w* is -32768 (missing) however much rain the season has; the trigger for that cell comes from its dry spell and SPI only (no fit: SPI missing).
    - land = ~all-NaN normals and region > 0: a cell whose normals are NaN in every week, or region 0, has -32768 in every band and onset_week 0 (SN8).
    """


@to_write
def test_NH6_past_years_read_once():
    """NH6. run(paths, [1985, 1987]): patch read_weekly to count calls: years 1981-1984 once each for the first season, 1985 and 1986 once more for the second (never 1981-1984 again), and the
    normals of 1987 equal the mean over 1981-1986.
    Also covered here (by the exact comparison or a pinned example):
    - A season weekly file made with last_week 43 (weeks 44-52 NaN) is enough for run(); a past year's file with last_week 43 is made again with 52 (ensure_weekly).
    """
