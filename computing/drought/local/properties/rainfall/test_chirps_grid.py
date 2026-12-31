"""The CHIRPS grid the stage works on (primer 2.4; rainfall.chirps_grid, cell_lonlat; mws and classify use the same grid).

chirps_grid(paths) reads transform, crs and (rows, cols) from the CHIRPS file of 1 January 1981, so the grid of every day is the grid of that file. cell_lonlat(transform, shape) gives the
longitude and latitude (degrees) of each cell's centre as two (rows, cols) arrays.
Use world.py (put_marker, TRANSFORM). Start from: nothing to generate.
"""
import datetime as dt

import numpy as np
import pytest
import rasterio
from hypothesis import given, strategies as st
from rasterio.errors import RasterioIOError
from rasterio.transform import from_origin

from computing.drought.local import rainfall as rf
from computing.drought.local.properties.rainfall.world import COLS, CRS, ROWS, TRANSFORM, rain_world


# A written example, to set the pattern: the cell centres are half a cell in from the upper left corner and step by one cell.
@given(rows=st.integers(1, 6), cols=st.integers(1, 6), size=st.sampled_from([0.05, 0.25]))
def test_CG1_cell_centres_from_corner(rows, cols, size):
    """CG1. lon[r, c] == c0 + (c + .5) size and lat[r, c] == f0 - (r + .5) size for transform from_origin(c0, f0, size, size); shapes (rows, cols); lon is the same down a column, lat along a row."""
    transform = from_origin(70.0, 30.0, size, size)
    lon, lat = rf.cell_lonlat(transform, (rows, cols))
    assert lon.shape == lat.shape == (rows, cols)
    for r in range(rows):
        for c in range(cols):
            assert lon[r, c] == pytest.approx(70.0 + (c + 0.5) * size) and lat[r, c] == pytest.approx(30.0 - (r + 0.5) * size)


def test_CG3_all_files_on_one_grid():
    """CG3. chirps_grid(paths) gives (TRANSFORM, CRS, (ROWS, COLS)) from the 1 January 1981 file alone; without that file it raises a rasterio error and does not
    take the grid of another day. A weekly file the code made with ensure_weekly is on that grid (same transform, crs and shape as chirps_grid, a day added to a
    cell is a day of that cell), float32, 52 bands, with NaN as its nodata, as every day file is on it."""
    with rain_world() as w:
        w.put_day(dt.date(1981, 1, 2), 0.0)
        with pytest.raises(RasterioIOError):
            rf.chirps_grid(w.paths)
        w.put_marker()
        transform, crs, shape = rf.chirps_grid(w.paths)
        assert transform == TRANSFORM and crs == CRS and shape == (ROWS, COLS)
        w.put_year_days(1985, lambda day: 1.0)
        rf.ensure_weekly(w.paths, [1985], workers=1)
        for path in (rf.weekly_file(w.paths, 1985), w.paths.chirps_day(dt.date(1985, 6, 1))):
            with rasterio.open(path) as src:
                assert src.transform == transform and src.crs == crs and (src.height, src.width) == shape
        with rasterio.open(rf.weekly_file(w.paths, 1985)) as src:
            assert src.count == 52 and src.dtypes[0] == "float32" and np.isnan(src.nodata)
