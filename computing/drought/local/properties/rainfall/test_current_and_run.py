"""When a season is current and what run() makes (primer 2.11; rainfall.season_is_current, run).

season_is_current(paths, year): the season file exists and its tags rain_normal_years, onset_rule and onset_settings are the present ones (1981-<year - 1>, onset.RULE, onset.settings_tag()). run(paths,
seasons, workers) makes the seasons whose file is missing or not current: weekly files for the whole past years and the season's weeks up to 43, the onset regions and lags, then the file
of each season, and returns {season: summary}; with nothing to do it returns {} and reads nothing. Seasons are made in order, each against the years before it.
Use world.py: rain_world, put_past_years, put_weekly, put_regions, fake_onset (it also keeps the list of seasons the onset was asked for).
"""
import numpy as np
import pytest
from hypothesis import given, settings, strategies as st

from computing.drought.local import onset, rainfall as rf
from computing.drought.local.properties.rainfall import oracle, strategies as S
from computing.drought.local.properties.rainfall.world import COLS, ROWS, fake_onset, rain_world
from computing.drought.local.properties.scaffold import to_write
from computing.drought.local.store import read_bands, read_tags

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


@to_write
@pytest.mark.parametrize("tag", ["rain_normal_years", "onset_rule", "onset_settings"])
def test_CR2_changed_tag_is_not_current(tag):
    """CR2. Rewrite one of the three tags of a made season file (write_stack with the same bands and a changed tag): season_is_current is False and run makes it again; with all three as they should be: True.
    Also covered here (by the exact comparison or a pinned example):
    - No file: False. (Observation: a file that is not a raster raises from read_tags instead of returning False: pin or ask.)
    """


@to_write
def test_CR4_seasons_made_in_order():
    """CR4. run(paths, [1985, 1986]) with 1985 current: only 1986 is returned and asked of the onset; its normals include 1985.
    Also covered here (by the exact comparison or a pinned example):
    - run(paths, [1987, 1985]): the onset is asked for 1985 then 1987; 1985's normal_years '1981-1984', 1987's '1981-1986'.
    - With only daily files (no weekly): after run, weekly/1981..S-1 exist with last_week 52 and weekly/S with last_week 43. (Uses the process pool; slow: one season, few years: season 1982.)
    """


@to_write
def test_CR7_onset_inputs_made_once():
    """CR7. Patch onset.ensure_regions and ensure_lags to record calls: regions once (cell-by-cell input from read_day), lags for 1981..last season - 1; a missing CHIRPS day raises and no season file is written."""


@to_write
def test_CR8_failure_leaves_no_half_file():
    """CR8. The onset raises for the second of two seasons: the first season's file is complete and current, the second's file does not exist (writes go through <name>.tmp)."""
