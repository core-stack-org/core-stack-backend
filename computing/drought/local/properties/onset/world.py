"""A tiny synthetic India on disk, for the onset code that reads files (`usual_lag`, `season_onset`).

`tiny_world(...)` writes into a temporary folder, exactly as the pipeline would, the two inputs the onset step needs:
the region raster (`onset_regions.tif`) and one lag file per past year (`onset_lag/<year>.tif`). It also hands back a
`read_day` function that serves the daily rain you give it. Nothing outside the temporary folder is touched.

The grid covers the 12 Kerala stations (74.0 to 77.5 E, 8.0 to 13.5 N, 0.05 degree cells, 110 rows x 70 columns), so
the Kerala date can be set by putting rain on the stations, and rows north of 10 N have a latitude limit.

    with tiny_world(season=1985, lag_days={1981: 10, 1982: 12, 1983: 14, 1984: 11}, year_rain=make_year(1985, kerala_pair_start=20)) as w:
        result = onset.season_onset(w.paths, w.season, w.read_day)
"""
import contextlib
import datetime as dt
import tempfile
from dataclasses import dataclass
from pathlib import Path

import numpy as np
from rasterio.transform import from_origin

from computing.drought.local import onset
from computing.drought.local.config import Paths
from computing.drought.local.store import write_stack

TRANSFORM = from_origin(74.0, 13.5, 0.05, 0.05)
ROWS, COLS = 110, 70
CRS = "EPSG:4326"


def make_year(year, kerala_pair_start=None, area_wet_days=(), area_mm=5.0):
    """One year's daily rain on the tiny grid, shape (days read, ROWS, COLS), all zero except:

    kerala_pair_start  index (0 = 7 May) of the first of two consecutive days on which all 12 stations get 20 mm
    area_wet_days      indexes of days on which every cell gets area_mm (keep it below 15 mm, or the Kerala date follows it)
    """
    days = onset.onset_days(year)
    daily = np.zeros((len(days), ROWS, COLS), dtype=np.float32)
    if kerala_pair_start is not None:
        rows, cols = onset.station_cells(TRANSFORM)
        for d in (kerala_pair_start, kerala_pair_start + 1):
            daily[d][rows, cols] = 20.0
    for d in area_wet_days:
        daily[d] = np.maximum(daily[d], area_mm)
    return daily


def region_stripes(codes):
    """A (ROWS, COLS) region raster in which row r has the code codes[r % len(codes)]: every code is found at every latitude."""
    return np.repeat(np.array([codes[r % len(codes)] for r in range(ROWS)], dtype=np.uint8)[:, None], COLS, axis=1)


def same_lag(season, lag):
    """{year: lag} for every past year the usual lag reads (1981, CHIRPS's first year, to season - 1)."""
    return {year: lag for year in range(1981, season)}


def row_latitude(row):
    """The latitude of a row's centre, written out again from the grid above (top edge 13.5 N, 0.05 degree cells)."""
    return 13.5 - (row + 0.5) * 0.05


@dataclass
class World:
    paths: Paths
    season: int
    read_day: object          # read_day(paths, date) -> (ROWS, COLS) float32, as the pipeline calls it
    region: np.ndarray        # (ROWS, COLS) uint8
    india: np.ndarray         # (ROWS, COLS) bool


@contextlib.contextmanager
def tiny_world(season, lag_days=None, year_rain=None, region=1, india=True):
    """A world for `season`.

    lag_days   {past year: lag in days (a number, or a (ROWS, COLS) array, NaN allowed)} -> onset_lag/<year>.tif; leave
               out a year to have no file for it. usual_lag needs a file for every year 1981 .. season - 1.
    year_rain  the season's daily rain, from make_year (default: no rain at all).
    region     one region code for every cell, or a (ROWS, COLS) array of codes; 0 marks a non-land cell.
    india      True for every cell inside India, or a (ROWS, COLS) bool array.
    """
    with tempfile.TemporaryDirectory() as folder:
        folder = Path(folder)
        paths = Paths.build(data_dir=folder, lulc_dir=folder / "lulc")
        code = np.broadcast_to(np.asarray(region, dtype=np.uint8), (ROWS, COLS)).copy()
        inside = np.broadcast_to(np.asarray(india, dtype=bool), (ROWS, COLS)).copy()
        write_stack(onset.regions_file(paths), np.stack([code, inside.astype(np.uint8)]), TRANSFORM, CRS,
                    ["region", "inside_india"], 255)
        for year, lag in (lag_days or {}).items():
            data = np.broadcast_to(np.asarray(lag, dtype=np.float32), (ROWS, COLS)).copy()
            write_stack(onset.lag_file(paths, year), data, TRANSFORM, CRS, ["lag_days"], np.nan)
        rain = year_rain if year_rain is not None else make_year(season)
        first = onset.onset_days(season)[0]

        def read_day(_paths, day):
            return rain[(day - first).days]

        yield World(paths, season, read_day, code, inside)
