"""The CHIRPS grid the stage works on (primer 2.4; rainfall.chirps_grid, cell_lonlat; mws and classify use the same grid).

chirps_grid(paths) reads transform, crs and (rows, cols) from the CHIRPS file of 1 January 1981, so the grid of every day is the grid of that file. cell_lonlat(transform, shape) gives the
longitude and latitude (degrees) of each cell's centre as two (rows, cols) arrays.
Use world.py (put_marker, TRANSFORM). Start from: nothing to generate.
"""
import numpy as np
import pytest
from hypothesis import given, strategies as st
from rasterio.transform import from_origin

from computing.drought.local import rainfall as rf
from computing.drought.local.properties.rainfall.world import COLS, CRS, ROWS, TRANSFORM, rain_world
from computing.drought.local.properties.scaffold import to_write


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


@to_write
def test_CG3_all_files_on_one_grid():
    """CG3. After put_year_days and ensure_weekly: each file's transform/shape equals chirps_grid(paths) (a day on another grid would be added to the wrong cells in compute_weekly; ask what happens).
    Also covered here (by the exact comparison or a pinned example):
    - chirps_grid(paths) == (TRANSFORM, CRS, (ROWS, COLS)) with only that file present; with it missing: rasterio error (no fallback to another day).
    """
