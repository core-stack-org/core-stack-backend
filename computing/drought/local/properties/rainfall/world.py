"""A tiny CHIRPS world in a temporary folder, so the rain stage can run on its own.

    with rain_world() as w:
        w.put_day(dt.date(1981, 1, 1), 3.5)                  # a CHIRPS day: a number for every cell, or a (ROWS, COLS) array with NaN for missing
        w.put_year_days(1985, lambda day: 1.0)               # every day of a year; the function gets the date
        w.put_weekly(1984, weekly_array)                     # weekly/<year>.tif directly: (52, ROWS, COLS), skips reading days (fast)
        w.put_regions()                                      # onset_regions.tif: region 1 everywhere, inside India
        with fake_onset(w, week=22) as seen:                 # onset replaced by a fixed one; run the stage inside
            rainfall.season_rain(w.paths, 1985, normals, history)

The grid is 3 x 4 CHIRPS cells of 0.05 degrees, upper left at 78.0 E, 21.0 N. Putting only the weekly files for the years the stage reads (1981 .. season - 1,
and the season) is fast; putting every daily file of a year takes about 0.3 s.
"""
import contextlib
import datetime as dt
import tempfile
from dataclasses import dataclass
from pathlib import Path
from unittest import mock

import numpy as np
from rasterio.transform import from_origin

from computing.drought.local import onset, rainfall
from computing.drought.local.config import Paths
from computing.drought.local.store import write_stack

ROWS, COLS = 3, 4
TRANSFORM = from_origin(78.0, 21.0, 0.05, 0.05)
CRS = "EPSG:4326"
CHIRPS_NODATA = -9999.0           # written here as a number of its own, not read from rainfall.py, so that a change there is seen
WEEK_NAMES = [f"week_{w:02d}" for w in range(1, 53)]


@dataclass
class RainWorld:
    paths: Paths

    def put_day(self, day, value=0.0):
        data = np.broadcast_to(np.asarray(value, dtype=np.float32), (ROWS, COLS)).copy()
        data[np.isnan(data)] = CHIRPS_NODATA
        write_stack(self.paths.chirps_day(day), data, TRANSFORM, CRS, ["rain"], CHIRPS_NODATA)

    def put_year_days(self, year, value=lambda day: 0.0):
        day = dt.date(year, 1, 1)
        while day.year == year:
            self.put_day(day, value(day))
            day += dt.timedelta(days=1)

    def put_weekly(self, year, weekly, last_week=52):
        data = np.broadcast_to(np.asarray(weekly, dtype=np.float32), (52, ROWS, COLS)).copy()
        write_stack(rainfall.weekly_file(self.paths, year), data, TRANSFORM, CRS, WEEK_NAMES, np.nan,
                    {"year": year, "last_week": last_week, "units": "mm"})

    def put_marker(self):
        """The one CHIRPS file chirps_grid() reads for the grid (1 January 1981)."""
        self.put_day(dt.date(1981, 1, 1), 0.0)

    def put_regions(self, region=1, india=True):
        code = np.broadcast_to(np.asarray(region, dtype=np.uint8), (ROWS, COLS)).copy()
        inside = np.broadcast_to(np.asarray(india, dtype=bool), (ROWS, COLS)).copy()
        write_stack(onset.regions_file(self.paths), np.stack([code, inside.astype(np.uint8)]), TRANSFORM, CRS, ["region", "inside_india"], 255)

    def put_past_years(self, season, weekly=0.0):
        """weekly/<year>.tif for 1981 .. season - 1 (every year the same (52, ROWS, COLS) rain, or a function of the year) and the marker file."""
        self.put_marker()
        for year in range(1981, season):
            self.put_weekly(year, weekly(year) if callable(weekly) else weekly)


@contextlib.contextmanager
def rain_world():
    with tempfile.TemporaryDirectory() as folder:
        yield RainWorld(Paths.build(data_dir=folder, lulc_dir=Path(folder) / "lulc"))


def fixed_onset(season, week=22, day=None, source=onset.SOURCE_RAIN, earliest=None, region=1, india=True, kerala=None):
    """What onset.season_onset returns, the same for every cell (or per cell if an array is given)."""
    shape = (ROWS, COLS)
    full = lambda v, dtype=float: np.broadcast_to(np.asarray(v, dtype=dtype), shape).copy()
    day = 7 * (week - 1) + 1 if day is None else day
    return {"day": full(day), "week": full(week, int), "source": full(source, int), "earliest": full(day if earliest is None else earliest),
            "region": full(region, np.uint8), "india": full(india, bool), "kerala": kerala or dt.date(season, 5, 25)}


@contextlib.contextmanager
def fake_onset(world, week=22, **kwargs):
    """Replace onset.season_onset and onset.ensure_lags, so season_rain and run need no CHIRPS days for the onset. `seen` collects the seasons asked for."""
    seen = []

    def season_onset(paths, season, read_day):
        seen.append(season)
        return fixed_onset(season, week=week, **kwargs)

    with mock.patch.object(onset, "season_onset", season_onset), mock.patch.object(onset, "ensure_lags", lambda *a, **k: None):
        yield seen
