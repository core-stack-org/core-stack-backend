"""The season file the stage writes (primer 2.4, 2.11; rainfall.season_rain, season_dry_spells).

seasons/<year>.tif has 7 onset/dry-spell bands then, for each of the 22 window starts (weeks 19..40) four bands, int16 with -32768 missing:
    onset_week, onset_day_of_year, onset_source, onset_earliest_day, onset_region, dry_spell_weeks, longest_dry_spell_weeks,
    trigger_w19, deviation_pct_w19, spi_x100_w19, dry_spell_w19, trigger_w20, ...
Cells that are not land (normals all missing, or onset region 0) are -32768 in every band, onset_week 0 is written before that. The trigger comes from the UNROUNDED dry spell,
deviation and SPI (rules.rain_trigger); the stored deviation is whole percent and the SPI is x100. Tags: season, rain_normal_years, onset_rule, onset_settings, kerala_onset, onset_source,
onset_region, deviation, spi. Returns the summary (normal_years, kerala_onset, onset_rain_share, onset_fallback_cells).
Use world.py: rain_world, put_past_years, put_weekly, put_regions, fake_onset; call rf.season_rain(paths, year, normals, history) directly. Start from: oracle.stored_percent, oracle.stored_spi.
"""
import numpy as np
import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

from computing.drought.local import onset, rainfall as rf, rules
from computing.drought.local.properties.rainfall import oracle, strategies as S
from computing.drought.local.properties.rainfall.world import COLS, ROWS, fake_onset, rain_world
from computing.drought.local.properties.scaffold import to_write
from computing.drought.local.store import band_names, read_bands, read_tags

SEASON = 1985
SEVEN = ["onset_week", "onset_day_of_year", "onset_source", "onset_earliest_day", "onset_region", "dry_spell_weeks", "longest_dry_spell_weeks"]


def make_season_file(world, weekly=5.0, normal=5.0, history_rain=5.0, week=22, **onset_args):
    world.put_marker()
    world.put_regions()
    world.put_weekly(SEASON, weekly)
    normals = np.full((52, ROWS, COLS), normal, np.float32)
    history = np.full((4, 25, ROWS, COLS), history_rain, np.float32)
    with fake_onset(world, week=week, **onset_args):
        return rf.season_rain(world.paths, SEASON, normals, history)


# A written example, to set the pattern: the file's bands are the seven onset/dry-spell ones, then four per window, in the order the later stages read them.
def test_SN1_bands_and_their_order():
    """SN1. band_names(season_file) == the 7 names, then for w in 19..40: trigger_wWW, deviation_pct_wWW, spi_x100_wWW, dry_spell_wWW; 7 + 4 x 22 = 95 bands; the tags hold season, the
    normal years '1981-<season - 1>', the onset rule and the Kerala date."""
    with rain_world() as w:
        make_season_file(w)
        path = rf.season_file(w.paths, SEASON)
        names = SEVEN + [f"{kind}_w{start:02d}" for start in range(19, 41) for kind in ("trigger", "deviation_pct", "spi_x100", "dry_spell")]
        assert band_names(path) == names and len(names) == 95
        tags = read_tags(path)
        assert tags["season"] == str(SEASON) and tags["rain_normal_years"] == f"1981-{SEASON - 1}"
        assert tags["onset_rule"] == onset.RULE and tags["kerala_onset"] == "1985-05-25"


@to_write
@given(week=st.integers(19, 43), rain=st.integers(0, 60), normal=st.integers(1, 60))
def test_SN2_stored_values_match_oracle(week, rain, normal):
    """SN2. deviation_pct_wWW == oracle.stored_percent((4 rain - 4 normal) / (4 normal) x 100) within one whole number; spi_x100_wWW == oracle.stored_spi(...) for the fit of the history.
    Also covered here (by the exact comparison or a pinned example):
    - (the formula is dryness DS; here its storage) dry_spell_weeks and longest_dry_spell_weeks bands equal rainfall.season_dry_spells(dry, onset_week) per cell; a cell with onset week 30 and dry weeks 19-29 has dry_spell_weeks 0 (dry weeks before onset ignored).
    - dry_spell_wWW == 1 iff weeks WW..WW+3 are all dry in that cell (rules.dry_spell_in_window); week 43's window (start 40) uses weeks 40-43.
    """


@to_write
def test_SN3_trigger_at_the_limits():
    """SN3. Build cells with: a dry spell only, deviation <= -60 only, SPI < -1.5 only, none: trigger_wWW is 1, 1, 1, 0 (rules.rain_trigger; see dryness SC and rules RT).
    Also covered here (by the exact comparison or a pinned example):
    - [finding, primer 2.8] a deviation of -60.4 % fires the trigger and is stored as -60 (a stored -60 does not tell it from -59.6, which does not fire): the stored deviation cannot be used to rebuild the trigger at the limit. Pin both.
    - [finding with the rounded storage, primer 2.8] to_int16(spi, 100) is stored; the trigger inside season_rain is computed from the unrounded SPI: an SPI of -1.5004 fires the trigger and is stored as -150, one of -1.4996 does not and is stored as -150 too: the same stored number, two trigger values. Pin it with two totals found by search.
    """


@to_write
def test_SN7_onset_bands_and_missing_cells():
    """SN7. onset_week = the onset's week (int16) on land and 0 off land; onset_day_of_year and onset_earliest_day are to_int16 of the onset's day/earliest; onset_source, onset_region as in the onset;
    (fake_onset week=22, day=141: stored 22, 141).
    Also covered here (by the exact comparison or a pinned example):
    - Region 0 on one cell and all-NaN normals on another: every band at those cells is -32768 except onset_week (0); the other cells have no -32768 in onset_week/region.
    - Same transform and shape as chirps_grid; dtype int16; nodata -32768; reading with read_bands gives NaN at the missing values.
    """


@to_write
def test_SN9_summary_shares():
    """SN9. fake_onset(source=...) varied per cell: onset_rain_share == (cells with source 1 among land cells inside India) / (those cells), 4 decimals; onset_fallback_cells counts source 3 there; cells outside India do not count."""
