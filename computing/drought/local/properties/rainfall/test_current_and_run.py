"""When a season is current and what run() makes (primer 2.11; rainfall.season_is_current, run).

season_is_current(paths, year): the season file exists and its tags rain_normal_years, onset_rule and onset_settings are the present ones (1981-<year - 1>, onset.RULE, onset.settings_tag()). run(paths,
seasons, workers) makes the seasons whose file is missing or not current: weekly files for the whole past years and the season's weeks up to 43, the onset regions and lags, then the file
of each season, and returns {season: summary}; with nothing to do it returns {} and reads nothing. Seasons are made in order, each against the years before it.
Use world.py: rain_world, put_past_years, put_weekly, put_regions, fake_onset (it also keeps the list of seasons the onset was asked for).
"""
import datetime as dt
from unittest import mock

import numpy as np
import pytest
import rasterio

from computing.drought.local import onset, rainfall as rf
from computing.drought.local.properties.rainfall.world import COLS, ROWS, fake_onset, fixed_onset, rain_world
from computing.drought.local.store import band_names, read_tags

SEASON = 1985


def prepare(world, season=SEASON):
    world.put_past_years(season, 4.0)
    world.put_weekly(season, 3.0)
    world.put_regions()


# A written example, to set the pattern: a run makes the file and a summary, and a second run finds it current and does nothing.
def test_CR1_run_then_current_skips():
    """CR1. run(paths, [S]) returns {S: summary with normal_years '1981-<S-1>', kerala_onset, onset_rain_share, onset_fallback_cells}, the file exists and season_is_current is True; run again returns {},
    asks the onset for nothing (fake_onset's list stays at one entry) and leaves the file as it was."""
    with rain_world() as w:
        prepare(w)
        assert rf.season_is_current(w.paths, SEASON) is False
        with fake_onset(w) as asked:
            made = rf.run(w.paths, [SEASON], workers=1)
            assert set(made) == {SEASON} and made[SEASON]["normal_years"] == f"1981-{SEASON - 1}"
            assert {"kerala_onset", "onset_rain_share", "onset_fallback_cells"} <= set(made[SEASON])
            assert rf.season_is_current(w.paths, SEASON) is True and asked == [SEASON]
            before = rf.season_file(w.paths, SEASON).stat().st_mtime_ns
            assert rf.run(w.paths, [SEASON], workers=1) == {} and asked == [SEASON]
            assert rf.season_file(w.paths, SEASON).stat().st_mtime_ns == before


@pytest.mark.parametrize("tag", ["rain_normal_years", "onset_rule", "onset_settings"])
def test_CR2_changed_tag_reruns(tag):
    """CR2. A made season file is current with its three tags as they should be (normal years '1981-<S-1>', the onset rule, the onset settings). Change any one of them
    (the same bands, one tag rewritten): season_is_current is False and run makes the season again, from the file's own inputs, after which it is current. No file at all:
    False. (Observation, not pinned: a file that is not a raster raises from read_tags instead of returning False; ask whether that should be a rebuild.)"""
    with rain_world() as w:
        prepare(w)
        assert rf.season_is_current(w.paths, SEASON) is False
        with fake_onset(w) as asked:
            rf.run(w.paths, [SEASON], workers=1)
            assert rf.season_is_current(w.paths, SEASON) is True
            with rasterio.open(rf.season_file(w.paths, SEASON), "r+") as dst:
                dst.update_tags(**{tag: "another"})
            assert rf.season_is_current(w.paths, SEASON) is False
            assert set(rf.run(w.paths, [SEASON], workers=1)) == {SEASON} and asked == [SEASON, SEASON]
            assert rf.season_is_current(w.paths, SEASON) is True
            assert read_tags(rf.season_file(w.paths, SEASON))[tag] != "another"


def test_CR4_seasons_made_in_order():
    """CR4. run(paths, seasons) asks only for the seasons that are not current, in order from the earliest whatever order they are given, each against the years before it:
    - 1985 made, then run([1985, 1986]) returns only 1986, asks the onset for 1986 only, and its normals are the mean of 1981-1985 (they include 1985);
    - run([1987, 1985]) asks the onset for 1985 and then 1987; 1985's normal_years are '1981-1984' and 1987's '1981-1986';
    - from daily files only (no weekly file, seasons 1982 and 1983): weekly/1981 and weekly/1982 (a past year of the second season) are made with 52 weeks and weekly/1983 with 43 (the days after week 43 do not exist and are not read)."""
    with rain_world() as w:
        w.put_past_years(1986, lambda year: float(year - 1980))
        w.put_weekly(1986, 3.0)
        w.put_regions()
        seen = {}
        real = rf.season_rain
        spy = lambda paths, year, normals, history: seen.__setitem__(year, normals.copy()) or real(paths, year, normals, history)
        with fake_onset(w) as asked, mock.patch.object(rf, "season_rain", spy):
            rf.run(w.paths, [1985], workers=1)
            assert asked == [1985]
            assert set(rf.run(w.paths, [1985, 1986], workers=1)) == {1986} and asked == [1985, 1986]
            assert np.array_equal(seen[1986], np.full((52, ROWS, COLS), 3.0, np.float32))     # mean of 1, 2, 3, 4, 5
    with rain_world() as w:
        w.put_past_years(1987, 4.0)
        w.put_weekly(1987, 3.0)
        w.put_regions()
        with fake_onset(w) as asked:
            made = rf.run(w.paths, [1987, 1985], workers=1)
        assert asked == [1985, 1987] and list(made) == [1985, 1987]
        assert (made[1985]["normal_years"], made[1987]["normal_years"]) == ("1981-1984", "1981-1986")
    with rain_world() as w:
        w.put_regions()
        w.put_marker()
        w.put_year_days(1981, lambda day: 1.0)
        w.put_year_days(1982, lambda day: 1.0)
        day = dt.date(1983, 1, 1)
        while day <= rf.week_end(1983, 43):
            w.put_day(day, 1.0)
            day += dt.timedelta(days=1)
        with fake_onset(w):
            rf.run(w.paths, [1982, 1983], workers=1)
        assert [read_tags(rf.weekly_file(w.paths, y))["last_week"] for y in (1981, 1982, 1983)] == ["52", "52", "43"]


def test_CR7_onset_inputs_made_once():
    """CR7. Before any season, run asks for the onset regions once (reading a CHIRPS day cell by cell, rainfall._read_day) and the onset lags for every year from 1981 to the
    year before the last season, once, with the process count it was given: run([1985, 1987], workers=1) gives one ensure_regions call and one ensure_lags call for
    1981-1986. If the regions cannot be made (their input is missing) the run stops with that error, and no season is asked of the onset and no season file is written."""
    calls = {"regions": [], "lags": [], "seasons": []}

    def regions(paths, read_day):
        calls["regions"].append(read_day)

    def lags(paths, years, read_day, workers=8):
        calls["lags"].append((list(years), read_day, workers))

    def season_onset(paths, season, read_day):
        calls["seasons"].append(season)
        return fixed_onset(season)

    with rain_world() as w:
        w.put_past_years(1987, 4.0)
        w.put_weekly(1987, 3.0)
        w.put_regions()
        with mock.patch.object(onset, "ensure_regions", regions), mock.patch.object(onset, "ensure_lags", lags), mock.patch.object(onset, "season_onset", season_onset):
            rf.run(w.paths, [1985, 1987], workers=1)
        assert calls["regions"] == [rf._read_day] and calls["lags"] == [(list(range(1981, 1987)), rf._read_day, 1)] and calls["seasons"] == [1985, 1987]

    calls["seasons"].clear()
    with rain_world() as w:
        w.put_past_years(1985, 4.0)
        w.put_weekly(1985, 3.0)
        w.put_regions()

        def missing(paths, read_day):
            raise FileNotFoundError("no CHIRPS day")

        with mock.patch.object(onset, "ensure_regions", missing), mock.patch.object(onset, "ensure_lags", lags), mock.patch.object(onset, "season_onset", season_onset):
            with pytest.raises(FileNotFoundError):
                rf.run(w.paths, [1985], workers=1)
        assert calls["seasons"] == [] and not rf.season_file(w.paths, 1985).exists()


def test_CR8_no_half_written_file():
    """CR8. The onset raises for the second of two seasons: run stops with that error, the first season's file is complete and current (a season already made is not undone), the
    second season has no file, and no temporary file (<name>.tmp, which every write goes through) is left in the seasons folder."""
    def season_onset(paths, season, read_day):
        if season == 1986:
            raise ValueError("no Kerala onset")
        return fixed_onset(season)

    with rain_world() as w:
        w.put_past_years(1986, 4.0)
        w.put_weekly(1986, 3.0)
        w.put_regions()
        with mock.patch.object(onset, "ensure_lags", lambda *a, **k: None), mock.patch.object(onset, "season_onset", season_onset):
            with pytest.raises(ValueError, match="no Kerala onset"):
                rf.run(w.paths, [1985, 1986], workers=1)
        assert rf.season_is_current(w.paths, 1985) is True and len(band_names(rf.season_file(w.paths, 1985))) == 95
        assert not rf.season_file(w.paths, 1986).exists()
        assert [p.name for p in rf.season_file(w.paths, 1985).parent.iterdir()] == ["1985.tif"]
