"""The weekly file and when it is made again (primer 2.11; rainfall.ensure_weekly, _weekly_job, read_weekly, weekly_file).

ensure_weekly(paths, years, last_week=52, workers) writes weekly/<year>.tif (52 bands named week_01..week_52, float32, NaN nodata, tags year, last_week, units mm) for
every year whose file is missing or was made with fewer weeks than asked; years that are fine are left alone. It works in a process pool (one job per year),
so the data and LULC folders are passed, not the Paths. read_weekly(paths, year) gives the bands with nodata as NaN.
Use world.py: put_year_days, put_marker, put_weekly(year, array, last_week). Start from: oracle.weekly_totals.
Processes are spawned (about 1 s): few examples.
"""
import numpy as np
from hypothesis import HealthCheck, given, settings, strategies as st
from hypothesis.extra.numpy import arrays

from computing.drought.local import rainfall as rf
from computing.drought.local.properties.rainfall.world import COLS, CRS, ROWS, TRANSFORM, WEEK_NAMES, rain_world
from computing.drought.local.store import band_names, read_tags, write_stack

SLOW = settings(max_examples=6, deadline=None, suppress_health_check=list(HealthCheck), database=None)


# A written example, to set the pattern: the file has what compute_weekly gives, named week_01 .. week_52, tagged with year, last week and units.
def test_WF1_file_weeks_and_tags():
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


def test_WF2_only_needed_years_are_made():
    """WF2. ensure_weekly(paths, years, last_week) makes the weekly file of a year only when it is missing or was made with fewer weeks than asked (a file with no
    last_week tag counts as 0 weeks). On one world, in turn:
    - 1984 is in place with 52 weeks and has no daily files at all, 1985 is not: ensure_weekly([1984, 1985]) leaves the 1984 file byte for byte as it was (rebuilding it
      would raise) and makes 1985 with last_week 52;
    - ensure_weekly(paths, []) does nothing and needs no CHIRPS file;
    - 1986 asked up to week 43 is made with weeks 44-52 NaN and the tag 43; asked again up to week 43 it is left alone; asked up to 52 it is made again complete, tag 52;
    - a file made with 52 weeks stays when only 43 are asked;
    - a file with no last_week tag is made again, even when only one week is asked."""
    with rain_world() as w:
        w.put_marker()
        w.put_weekly(1984, np.full((52, ROWS, COLS), 5.0), last_week=52)
        for year in (1985, 1986, 1987):
            w.put_year_days(year, lambda day: 1.0)
        kept = rf.weekly_file(w.paths, 1984).read_bytes()
        rf.ensure_weekly(w.paths, [1984, 1985], workers=1)
        assert rf.weekly_file(w.paths, 1984).read_bytes() == kept
        assert read_tags(rf.weekly_file(w.paths, 1985))["last_week"] == "52"

        rf.ensure_weekly(w.paths, [], workers=1)

        rf.ensure_weekly(w.paths, [1986], last_week=43, workers=1)
        path = rf.weekly_file(w.paths, 1986)
        assert read_tags(path)["last_week"] == "43" and np.isnan(rf.read_weekly(w.paths, 1986)[43:]).all()
        assert not np.isnan(rf.read_weekly(w.paths, 1986)[:43]).any()
        made = path.read_bytes()
        rf.ensure_weekly(w.paths, [1986], last_week=43, workers=1)
        assert path.read_bytes() == made
        rf.ensure_weekly(w.paths, [1986], last_week=52, workers=1)
        assert read_tags(path)["last_week"] == "52" and not np.isnan(rf.read_weekly(w.paths, 1986)).any()
        full = path.read_bytes()
        rf.ensure_weekly(w.paths, [1986], last_week=43, workers=1)
        assert path.read_bytes() == full

        write_stack(rf.weekly_file(w.paths, 1987), np.full((52, ROWS, COLS), 99.0, np.float32), TRANSFORM, CRS, WEEK_NAMES, np.nan)
        rf.ensure_weekly(w.paths, [1987], last_week=43, workers=1)
        assert read_tags(rf.weekly_file(w.paths, 1987))["last_week"] == "43"
        assert (rf.read_weekly(w.paths, 1987)[0] == 7.0).all()
        write_stack(rf.weekly_file(w.paths, 1987), np.full((52, ROWS, COLS), 99.0, np.float32), TRANSFORM, CRS, WEEK_NAMES, np.nan)
        rf.ensure_weekly(w.paths, [1987], last_week=1, workers=1)           # no tag counts as no weeks, so even one week is made again
        assert read_tags(rf.weekly_file(w.paths, 1987))["last_week"] == "1" and (rf.read_weekly(w.paths, 1987)[0] == 7.0).all()


@SLOW
@given(weekly=arrays(np.float32, (52, ROWS, COLS), elements=st.one_of(st.floats(0, 600, width=32), st.just(np.nan))), year=st.sampled_from([1984, 1999, 2024]))
def test_WF6_grid_and_readback(weekly, year):
    """WF6. read_weekly returns exactly what the file holds, float32, with the NaN where the file has NaN (the nodata), and the file of a year is at
    weekly_file(paths, year) = <data>/drought/<version>/rain/weekly/<year>.tif; another year's file is not touched and is not found there. The grid and the nodata
    of a file the code itself wrote are CG3."""
    with rain_world() as w:
        w.put_weekly(1980, np.full((52, ROWS, COLS), 3.0))
        other = rf.weekly_file(w.paths, 1980).read_bytes()
        w.put_weekly(year, weekly)
        path = rf.weekly_file(w.paths, year)
        assert path.parent == w.paths.shared_dir / "rain" / "weekly" and path.name == f"{year}.tif"
        got = rf.read_weekly(w.paths, year)
        assert got.dtype == np.float32 and np.array_equal(got, weekly, equal_nan=True)
        assert rf.weekly_file(w.paths, 1980).read_bytes() == other
