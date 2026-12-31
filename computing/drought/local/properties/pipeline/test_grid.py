"""The 500 m grid: pixels, longitude/latitude, CHIRPS cells, tiles and blocks (primer 2.11; grid.py).

The grid is the MODIS sinusoidal 500 m grid of periodic/modis_india_mask.tif. grid.lonlat_at(grid, rows, cols) gives the longitude/latitude of pixel
centres; grid.sinusoidal_xy(lon, lat) is its inverse (to metres of the sinusoidal grid); grid.lookup_index(lon, lat, transform, shape) gives the row and
column of the cell of a lon/lat raster (CHIRPS) under each point, nearest neighbour, -1 outside (a rotated raster is refused); grid.tile_window(grid,
'h25v07') the part of the grid covered by a MODIS tile (ValueError for a bad name or a tile outside); grid.blocks(grid, region, size) windows of up to size x
size pixels covering the region, skipping blocks with no pixel inside India; grid.load_grid(paths) reads the mask (FileNotFoundError naming the download
script if it is missing).
Use world.py: make_grid(inside) is a 40 x 40 grid near 78E, 20N placed so that tile h25v07's window is (10, 10, 30, 30); put_mask() writes it as a file.
Start from: S.PIXEL_ROWS, S.PIXEL_COLS, S.LONGITUDES, S.LATITUDES, S.masks(), S.BLOCK_SIZES, S.TILES, S.BAD_TILES; oracle.sinusoidal_xy / lonlat / block_origins.
"""
import numpy as np
import pytest
from hypothesis import HealthCheck, given, settings, strategies as st
from rasterio.transform import Affine

from computing.drought.local import grid as G
from computing.drought.local.properties.pipeline import oracle, strategies as S
from computing.drought.local.properties.pipeline.world import MARGIN, PIXEL, SIZE, TILE, grid_transform, make_grid, plumbing_world
from computing.drought.local.properties.scaffold import to_write


# A written example, to set the pattern: a pixel centre's longitude/latitude goes back to the pixel centre.
@given(row=S.PIXEL_ROWS, col=S.PIXEL_COLS)
def test_GG1_pixel_centre_round_trip(row, col):
    """GG1. grid.lonlat_at(grid, row, col) equals oracle.lonlat of the centre (transform.c + (col + .5) a, transform.f + (row + .5) e), and grid.sinusoidal_xy of
    that longitude/latitude returns the centre's x, y (to a millimetre)."""
    grid = make_grid()
    t = grid.transform
    x, y = t.c + (col + 0.5) * t.a, t.f + (row + 0.5) * t.e
    lon, lat = G.lonlat_at(grid, row, col)
    assert (float(lon), float(lat)) == pytest.approx(oracle.lonlat(x, y), abs=1e-9)
    assert tuple(float(v) for v in G.sinusoidal_xy(lon, lat)) == pytest.approx((x, y), abs=1e-3)


@to_write
@given(lon=st.floats(77.9, 78.1), lat=st.floats(19.9, 20.1))
def test_GG4_chirps_cell_lookup(lon, lat):
    """GG4. With a 0.05 degree lon/lat raster (transform from_origin(77.95, 20.15, 0.05, 0.05), shape (4, 4)): lookup_index gives the cell whose box
    contains the point (floor division), and -1, -1 for a point outside the raster.
    Also covered here (by the exact comparison or a pinned example):
    - GG5: lookup_index with a transform that has a shear (b or d not 0) raises ValueError('rotated rasters are not supported').
    """


@to_write
@given(tile=S.TILES)
def test_GG6_tile_window(tile):
    """GG6. tile_window(make_grid(), 'h25v07') == Window(10, 10, 30, 30); any window returned lies within the grid and within the tile's 2400 x 2400 pixels;
    a grid that is exactly one tile gives the whole grid."""


@to_write
@given(tile=S.BAD_TILES)
def test_GG7_bad_tiles_refused(tile):
    """GG7. ValueError('tile must look like h25v07') for the bad names (including lower/upper case: 'H25V07', and one digit 'h25v7'); ValueError('tile
    h99v99 is outside the India grid') for a valid name outside.
    Also covered here (by the exact comparison or a pinned example):
    - ST8: run_pipeline(tile=...) raises ValueError from grid.tile_window and the stages are not called (fake_stages records no call).
    """


@to_write
@given(mask=S.masks(), size=S.BLOCK_SIZES)
def test_GG8_blocks_cover_india_once(mask, size):
    """GG8. Make a Grid of the mask; the union of grid.blocks(grid, size=size) covers every True pixel once and no pixel twice; every block lies inside the
    grid and is at most size x size; a block with no True pixel is not yielded; the corners of the blocks of a full mask are oracle.block_origins.
    Also covered here (by the exact comparison or a pinned example):
    - GG9: grid.blocks(grid, region=tile_window(grid, 'h25v07'), size=size): every block inside the (10, 10, 30, 30) window; the union covers the region's India pixels.
    """


@to_write
def test_GG10_missing_mask_named():
    """GG10. load_grid on a data folder without modis_india_mask.tif raises FileNotFoundError naming the file and 'download_drought_inputs.py'; with the file
    it returns a Grid with the file's transform, size and the mask as booleans."""


