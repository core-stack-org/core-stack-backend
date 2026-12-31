"""The years a season is compared with, and the normals and history built from them (primer 2.4; rainfall.run, season_rain, rain_normal_years, history_window_totals).

Season Y is compared with the CHIRPS record 1981 .. Y-1 (config.rain_normal_years): the normals are the mean of those years' weekly totals (a running sum in run(), in float64,
then float32), the history for the SPI is weeks 19-43 of each of those years (float32). The season's own year and later years are never part of either, so a finished season does
not change when later years are added. run() reads each past year once. (Window totals of normals and history: dryness DV1-DV9.)
Use world.py: put_past_years(season, weekly), put_weekly, put_regions, fake_onset; run(paths, [season], workers=1). Start from: S.past_weekly(), S.SEASON_YEAR.
"""
from unittest import mock

import numpy as np
from hypothesis import HealthCheck, given, settings, strategies as st

from computing.drought.local import rainfall as rf
from computing.drought.local.config import rain_normal_years
from computing.drought.local.properties.rainfall import strategies as S
from computing.drought.local.properties.rainfall.world import COLS, ROWS, fake_onset, rain_world
from computing.drought.local.store import band_names, read_bands, read_tags

SLOW = settings(max_examples=12, deadline=None, suppress_health_check=list(HealthCheck), database=None)
SLOW3 = settings(max_examples=4, deadline=None, suppress_health_check=list(HealthCheck), database=None)
SEASON = 1985


def deviation_w19(world):
    names = band_names(rf.season_file(world.paths, SEASON))
    return read_bands(rf.season_file(world.paths, SEASON), ["deviation_pct_w19"])[0]


# A written example, to set the pattern: the deviation is against the mean of the years before the season, and adding a later year changes nothing.
@SLOW
@given(past=st.lists(st.integers(0, 60), min_size=4, max_size=4), season_rain=st.integers(0, 60), later=st.integers(0, 500))
def test_NH1_normals_use_past_years(past, season_rain, later):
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


@SLOW3
@given(past=S.past_weekly(years=3), later=st.integers(0, 500))
def test_NH2_normals_are_means(past, later):
    """NH2. For the season 1984 with past years 1981-1983: the normals run() hands to season_rain are the mean of the three years' weekly totals (summed in float64,
    then float32), week by week and cell by cell, exactly; the history is weeks 19-43 of each year, shape (years, 25, rows, cols), in the order of the years, exactly;
    history_window_totals(history, 19) is the sum of its first four weeks and (history, 40) of its last four. rain_normal_years(Y) is (1981, Y - 1) for the seasons
    1981 to 2030 (1981 itself has no past year), the season file's rain_normal_years tag is '1981-1983', its spi tag says 'gamma fit 1981-1983' and the summary's
    normal_years agrees. A weekly file for 1985 (a later year) changes none of it."""
    seen = {}
    real = rf.season_rain

    def spy(paths, year, normals, history):
        seen["normals"], seen["history"] = normals.copy(), history.copy()
        return real(paths, year, normals, history)

    with rain_world() as w:
        w.put_past_years(1984, lambda year: past[year - 1981])
        w.put_weekly(1984, 5.0)
        w.put_weekly(1985, float(later))
        w.put_regions()
        with fake_onset(w), mock.patch.object(rf, "season_rain", spy):
            summary = rf.run(w.paths, [1984], workers=1)[1984]
        assert np.array_equal(seen["normals"], (past.astype(np.float64).sum(axis=0) / 3).astype(np.float32))
        assert seen["history"].shape == (3, 25, ROWS, COLS) and np.array_equal(seen["history"], past[:, 18:43])
        assert np.array_equal(rf.history_window_totals(seen["history"], 19), seen["history"][:, :4].sum(axis=1))
        assert np.array_equal(rf.history_window_totals(seen["history"], 40), seen["history"][:, 21:25].sum(axis=1))
        tags = read_tags(rf.season_file(w.paths, 1984))
        assert tags["rain_normal_years"] == "1981-1983" and tags["spi"] == "x100, gamma fit 1981-1983" and summary["normal_years"] == "1981-1983"
    assert all(rain_normal_years(y) == (1981, y - 1) for y in range(1981, 2031))


@SLOW3
@given(past=S.past_weekly(years=4), cells=st.lists(st.tuples(st.integers(0, ROWS - 1), st.integers(0, COLS - 1)), min_size=3, max_size=3, unique=True),
       year=st.integers(0, 3), week=st.integers(1, 52))
def test_NH5_missing_and_zero_normals(past, cells, year, week):
    """NH5. Three cells are changed in the past years (1981-1984, rain of 1 mm and up; the season has 8 mm a week):
    - a gap: one week of one past year is NaN at one cell: that week's normal there is NaN (the running sum is not nan-aware), so the deviation and the SPI of every
      window that contains the week (starts week-3 .. week, within 19-40) are stored missing at that cell, and the deviation of the other windows is not; no other
      cell and no other band changes, compared with the same run without the gap;
    - a dry past: no rain in any past week at a cell: its normal is 0, so every deviation is missing however much rain the season has, no SPI (no fit), no dry week
      (a normal of 0 never makes one), so every trigger and dry spell there is 0;
    - no land: a cell whose normals are NaN in every week is outside the land: every band there is -32768 (the stage writes the onset week as -32768 there too,
      although the code first sets it to 0; the file's nodata is -32768).
    The comparison runs the stage twice, on the past years with and without the three changes."""
    gap, dry, void = cells
    past = np.where(past == 0, np.float32(1), past)

    def run_world(changed):
        data = past.copy()
        if changed:
            data[year, week - 1, gap[0], gap[1]] = np.nan
            data[:, :, dry[0], dry[1]] = 0.0
            data[:, :, void[0], void[1]] = np.nan
        with rain_world() as w:
            w.put_past_years(1985, lambda y: data[y - 1981])
            w.put_weekly(1985, 8.0)
            w.put_regions()
            with fake_onset(w, week=22):
                rf.run(w.paths, [1985], workers=1)
            path = rf.season_file(w.paths, 1985)
            return band_names(path), read_bands(path)

    names, clean = run_world(False)
    _, changed = run_world(True)
    cells_changed = np.zeros((ROWS, COLS), dtype=bool)
    for r, c in cells:
        cells_changed[r, c] = True
    assert np.array_equal(clean[:, ~cells_changed], changed[:, ~cells_changed], equal_nan=True)
    for w_start in rf.WINDOW_STARTS:
        dev, spi = names.index(f"deviation_pct_w{w_start:02d}"), names.index(f"spi_x100_w{w_start:02d}")
        hit = w_start <= week <= w_start + 3
        assert np.isnan(changed[dev][gap]) == hit and (not hit or np.isnan(changed[spi][gap]))
        assert np.isnan(changed[dev][dry]) and np.isnan(changed[spi][dry])
        assert changed[names.index(f"trigger_w{w_start:02d}")][dry] == 0 and changed[names.index(f"dry_spell_w{w_start:02d}")][dry] == 0
    assert np.isnan(changed[:, void[0], void[1]]).all()


def test_NH6_past_years_read_once():
    """NH6. run(paths, [1985, 1987]) with read_weekly counted: 1981-1984 once each (for the first season), 1985 twice (as the first season and as a past year of the
    second), 1986 and 1987 once, and never 1981-1984 again; the normals the second season gets are the mean of 1981-1986 (a running sum, not a fresh read). Then a
    second world: a season's weekly file made only up to week 43 is enough for run() (the weeks after it are NaN and are not needed), while the weekly file of a past
    year made only up to week 43 is made again complete (tag last_week 52) from its daily files."""
    counts, normals = {}, {}
    real_read, real_season = rf.read_weekly, rf.season_rain

    def read(paths, year):
        counts[year] = counts.get(year, 0) + 1
        return real_read(paths, year)

    def season(paths, year, norm, history):
        normals[year] = norm.copy()
        return real_season(paths, year, norm, history)

    rng = np.random.default_rng(3)
    past = {year: rng.integers(0, 50, (52, ROWS, COLS)).astype(np.float32) for year in range(1981, 1987)}
    with rain_world() as w:
        w.put_past_years(1987, lambda year: past[year])
        w.put_weekly(1987, 9.0)
        w.put_regions()
        with fake_onset(w), mock.patch.object(rf, "read_weekly", read), mock.patch.object(rf, "season_rain", season):
            assert sorted(rf.run(w.paths, [1985, 1987], workers=1)) == [1985, 1987]
    assert counts == {1981: 1, 1982: 1, 1983: 1, 1984: 1, 1985: 2, 1986: 1, 1987: 1}
    assert np.array_equal(normals[1987], (sum(past[y].astype(np.float64) for y in range(1981, 1987)) / 6).astype(np.float32))
    assert np.array_equal(normals[1985], (sum(past[y].astype(np.float64) for y in range(1981, 1985)) / 4).astype(np.float32))

    with rain_world() as w:
        w.put_past_years(1984, lambda year: 2.0)
        w.put_weekly(1984, 4.0, last_week=43)
        w.put_weekly(1982, 2.0, last_week=43)
        w.put_year_days(1982, lambda day: 2.0)
        w.put_regions()
        with fake_onset(w):
            rf.run(w.paths, [1984], workers=1)
        assert read_tags(rf.weekly_file(w.paths, 1982))["last_week"] == "52"
        assert read_tags(rf.weekly_file(w.paths, 1984))["last_week"] == "43" and rf.season_file(w.paths, 1984).is_file()
