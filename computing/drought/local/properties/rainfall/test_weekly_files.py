"""The weekly file and when it is made again (primer 2.11; rainfall.ensure_weekly, _weekly_job, read_weekly, weekly_file).

ensure_weekly(paths, years, last_week=52, workers) writes weekly/<year>.tif (52 bands named week_01..week_52, float32, NaN nodata, tags year, last_week, units mm) for
every year whose file is missing or was made with fewer weeks than asked; years that are fine are left alone. It works in a process pool (one job per year),
so the data and LULC folders are passed, not the Paths. read_weekly(paths, year) gives the bands with nodata as NaN.
Use world.py: put_year_days, put_marker, put_weekly(year, array, last_week). Start from: oracle.weekly_totals.
Processes are spawned (about 1 s): few examples.
"""
import datetime as dt

import numpy as np
import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

from computing.drought.local import rainfall as rf
from computing.drought.local.properties.rainfall import oracle, strategies as S
from computing.drought.local.properties.rainfall.world import COLS, ROWS, rain_world
from computing.drought.local.properties.scaffold import to_write
from computing.drought.local.store import band_names, read_tags


# A written example, to set the pattern: the file has what compute_weekly gives, named week_01 .. week_52, tagged with year, last week and units.
def test_WF1_file_holds_named_tagged_weeks():
    """WF1. After ensure_weekly(paths, [1985], workers=1) on a year of 1 mm days: weekly/1985.tif has 52 bands named week_01..week_52, values 7 (8 in week 52), tags year
    1985, last_week 52, units mm; read_weekly equals compute_weekly."""
    with rain_world() as w:
        w.put_year_days(1985, lambda day: 1.0)
        w.put_marker()                      # the 1 January 1981 file that gives the grid
        rf.ensure_weekly(w.paths, [1985], workers=1)
        path = rf.weekly_file(w.paths, 1985)
        assert band_names(path) == [f"week_{k:02d}" for k in range(1, 53)]
        tags = read_tags(path)
        assert (tags["year"], tags["last_week"], tags["units"]) == ("1985", "52", "mm")
        weekly = rf.read_weekly(w.paths, 1985)
        assert np.array_equal(weekly, rf.compute_weekly(w.paths, 1985))
        assert set(np.unique(weekly[:51])) == {7.0} and set(np.unique(weekly[51])) == {8.0}


@to_write
def test_WF2_only_needed_years_are_made():
    """WF2. put_weekly(1985, array, last_week=52); ensure_weekly([1985]) leaves the file as it is (same bytes/mtime) and needs no daily files (none exist).
    Also covered here (by the exact comparison or a pinned example):
    - File with last_week 43 and ensure_weekly(..., last_week=52): rewritten with tag last_week 52; with last_week 52 on disk and 43 asked: kept.
    - years [1984, 1985] with 1984 present: only 1985's daily files are read (1984 has no daily files); ensure_weekly(paths, []) returns with no pool started.
    - ensure_weekly(paths, [Y], last_week=43): bands week_44..week_52 all NaN, last_week tag 43; a later ensure_weekly(..., last_week=52) completes it.
    """


@to_write
def test_WF6_grid_nodata_and_readback():
    """WF6. The file's transform and shape are those of chirps_grid(paths) (the 1 January 1981 file); NaN is its nodata; reading gives NaN where the stored value is NaN.
    Also covered here (by the exact comparison or a pinned example):
    - put_weekly(year, array) then read_weekly: equal (float32) including NaN positions.
    - weekly_file(paths, y) = <drought>/<version>/rain/weekly/<y>.tif (shared by every region); making 1985 does not change the files of other years.
    """
