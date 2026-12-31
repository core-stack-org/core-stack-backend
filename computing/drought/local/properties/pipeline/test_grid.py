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
import math

import numpy as np
import pytest
from hypothesis import example, given, settings, strategies as st
from hypothesis.extra.numpy import arrays
from rasterio.transform import Affine, from_origin
from rasterio.windows import Window

from computing.drought.local import grid as G, pipeline
from computing.drought.local.properties.pipeline import oracle, strategies as S
from computing.drought.local.properties.pipeline.world import MARGIN, PIXEL, SIZE, TILE, fake_stages, make_grid, plumbing_world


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


CHIRPS = from_origin(77.95, 20.15, 0.05, 0.05)
ROWS, COLS = 3, 5          # not square, so that a row limit is not taken for a column limit


@example(lon=77.93, lat=20.10)
@example(lon=78.00, lat=20.17)
@example(lon=78.21, lat=20.10)
@example(lon=78.10, lat=19.99)
@given(lon=st.floats(77.9, 78.3), lat=st.floats(19.9, 20.2))
def test_GG4_chirps_cell_lookup(lon, lat):
    """GG4. With a 0.05 degree lon/lat raster (transform from_origin(77.95, 20.15, 0.05, 0.05), shape (3, 5)): lookup_index gives the cell whose box
    contains the point (floor division), and -1, -1 for a point outside the raster; the same for many points at once. The centre of each cell is in that
    cell, the west and north edges belong to the cell, and a point west of 77.95, north of 20.15, east of 78.20 or south of 20.00 is outside.
    Also covered here (by the exact comparison or a pinned example):
    - GG5: lookup_index with a transform that has a shear (b or d not 0) raises ValueError('rotated rasters are not supported').
    """
    col, row = math.floor((lon - 77.95) / 0.05), math.floor((20.15 - lat) / 0.05)
    want = (row, col) if 0 <= row < ROWS and 0 <= col < COLS else (-1, -1)
    got_row, got_col = G.lookup_index(np.array([lon]), np.array([lat]), CHIRPS, (ROWS, COLS))
    assert (int(got_row[0]), int(got_col[0])) == want
    for r in range(ROWS):
        for c in range(COLS):
            rows, cols = G.lookup_index(np.array([77.95 + 0.05 * (c + 0.5)]), np.array([20.15 - 0.05 * (r + 0.5)]), CHIRPS, (ROWS, COLS))
            assert (int(rows[0]), int(cols[0])) == (r, c)
    assert tuple(int(v[0]) for v in G.lookup_index(np.array([77.95]), np.array([20.15]), CHIRPS, (ROWS, COLS))) == (0, 0)
    assert tuple(int(v[0]) for v in G.lookup_index(np.array([78.2]), np.array([19.9]), CHIRPS, (ROWS, COLS))) == (-1, -1)
    for shear in (Affine(0.05, 0.001, 77.95, 0, -0.05, 20.15), Affine(0.05, 0, 77.95, 0.001, -0.05, 20.15)):
        with pytest.raises(ValueError, match="rotated"):
            G.lookup_index(np.array([lon]), np.array([lat]), shear, (ROWS, COLS))


def grid_at(col0, row0, width, height):
    """A Grid whose corner is col0, row0 pixels from the corner of the sinusoidal grid (the mask is not looked at by tile_window)."""
    transform = Affine(PIXEL, 0, G.GRID_X0 + col0 * PIXEL, 0, -PIXEL, G.GRID_Y0 - row0 * PIXEL)
    return G.Grid(transform, "EPSG:4326", width, height, np.ones((1, 1), dtype=bool))


@example(h=25, v=7, col0=25 * 2400 - 100, row0=7 * 2400, width=100, height=50)           # touches the tile along its west edge: no overlap
@example(h=25, v=7, col0=25 * 2400 + 2400, row0=7 * 2400, width=100, height=50)
@example(h=25, v=7, col0=25 * 2400, row0=7 * 2400 - 50, width=100, height=50)
@given(h=st.integers(24, 26), v=st.integers(6, 8), col0=st.integers(25 * 2400 - 3000, 25 * 2400 + 3000),
       row0=st.integers(7 * 2400 - 3000, 7 * 2400 + 3000), width=st.integers(1, 5000), height=st.integers(1, 5000))
def test_GG6_tile_window(h, v, col0, row0, width, height):
    """GG6. tile_window(grid, 'hHHvVV') is the part of the grid inside the tile's 2400 x 2400 pixels, in the grid's own columns and rows: the window is the
    overlap of the tile's box and the grid's box, so it lies within the grid and within the tile (checked for grids that start anywhere near the tile
    corners, 3000 pixels either side), and a tile that does not overlap the grid is refused with 'outside the India grid'. Pinned: the world's
    grid gives Window(10, 10, 30, 30) for h25v07, and a grid that is exactly one tile gives the whole grid."""
    c0, c1 = max(h * 2400, col0), min((h + 1) * 2400, col0 + width)
    r0, r1 = max(v * 2400, row0), min((v + 1) * 2400, row0 + height)
    grid, name = grid_at(col0, row0, width, height), f"h{h:02d}v{v:02d}"
    if c0 >= c1 or r0 >= r1:
        with pytest.raises(ValueError, match="outside the India grid"):
            G.tile_window(grid, name)
        return
    window = G.tile_window(grid, name)
    assert window == Window(c0 - col0, r0 - row0, c1 - c0, r1 - r0)
    assert window.col_off >= 0 and window.row_off >= 0 and window.col_off + window.width <= width and window.row_off + window.height <= height
    assert window.width <= 2400 and window.height <= 2400


def test_GG6_pinned_windows():
    assert G.tile_window(make_grid(), TILE) == Window(MARGIN, MARGIN, SIZE - MARGIN, SIZE - MARGIN) == Window(10, 10, 30, 30)
    assert G.tile_window(grid_at(25 * 2400, 7 * 2400, 2400, 2400), TILE) == Window(0, 0, 2400, 2400)
    assert G.GRID_X0 == pytest.approx(-math.pi * G.EARTH_RADIUS, abs=0.01) and G.GRID_Y0 == pytest.approx(math.pi * G.EARTH_RADIUS / 2, abs=0.01)
    assert 36 * 2400 * PIXEL == pytest.approx(2 * math.pi * G.EARTH_RADIUS, abs=0.01)         # 36 tiles round the equator


@given(tile=S.BAD_TILES)
def test_GG7_bad_tiles_refused(tile):
    """GG7. ValueError('tile must look like h25v07') for the bad names (including lower/upper case: 'H25V07', and one digit 'h25v7'), and for no tile at all;
    ValueError('tile h99v99 is outside the India grid') for a valid name outside the grid.
    Also covered here (by the exact comparison or a pinned example):
    - ST8: run_pipeline(tile=...) raises ValueError from grid.tile_window, for a bad name and for one outside the grid, and the stages are not called (fake_stages records no call).
      An empty name '' is read as no tile (`if tile`), so all of India runs; pinned here.
    """
    with pytest.raises(ValueError, match="tile must look like h25v07"):
        G.tile_window(make_grid(), tile)
    with plumbing_world() as w:
        w.put_mask()
        with fake_stages(w) as calls:
            if tile == "":
                # run_pipeline tests `if tile`, so an empty name means 'no tile': all of India runs (pinned, see the docstring of ST8)
                pipeline.run_pipeline(seasons=[2023], tile=tile, data_dir=w.data_dir, lulc_dir=w.data_dir / "lulc")
                assert [stage for stage, _ in calls] == oracle.STAGES
                return
            with pytest.raises(ValueError, match="tile must look like"):
                pipeline.run_pipeline(seasons=[2023], tile=tile, data_dir=w.data_dir, lulc_dir=w.data_dir / "lulc")
            assert calls == []


def test_GG7_outside_and_missing_tile():
    with pytest.raises(ValueError, match="tile must look like"):
        G.tile_window(make_grid(), None)
    with pytest.raises(ValueError, match="tile h99v99 is outside the India grid"):
        G.tile_window(make_grid(), "h99v99")
    with plumbing_world() as w:
        w.put_mask()
        with fake_stages(w) as calls:
            with pytest.raises(ValueError, match="outside the India grid"):
                pipeline.run_pipeline(seasons=[2023], tile="h99v99", data_dir=w.data_dir, lulc_dir=w.data_dir / "lulc")
            assert calls == []


def blocks_of(mask, size, region=None):
    height, width = mask.shape
    grid = G.Grid(Affine(PIXEL, 0, 0, 0, -PIXEL, 0), "EPSG:4326", width, height, mask)
    return list(G.blocks(grid, region=region, size=size))


def check_blocks(mask, size, region):
    """The blocks of mask over region: each inside the region and at most size x size, none overlapping, none empty, together covering every
    True pixel of the region, and exactly the blocks of oracle.block_origins that hold a True pixel."""
    row_off, col_off, height, width = region
    found = blocks_of(mask, size, Window(col_off, row_off, width, height))
    seen = np.zeros(mask.shape, dtype=int)
    for window in found:
        r, c = window.row_off, window.col_off
        assert row_off <= r and r + window.height <= row_off + height and col_off <= c and c + window.width <= col_off + width
        assert 0 < window.width <= size and 0 < window.height <= size
        assert mask[r:r + window.height, c:c + window.width].any()
        seen[r:r + window.height, c:c + window.width] += 1
    assert seen.max(initial=0) <= 1
    inside = np.zeros(mask.shape, dtype=bool)
    inside[row_off:row_off + height, col_off:col_off + width] = True
    assert (seen[mask & inside] == 1).all()
    want = {(r, c) for r, c in oracle.block_origins(region, size) if mask[r:min(r + size, row_off + height), c:min(c + size, col_off + width)].any()}
    assert {(w.row_off, w.col_off) for w in found} == want


@given(mask=S.masks(), size=S.BLOCK_SIZES)
def test_GG8_blocks_cover_india_once(mask, size):
    """GG8. Make a Grid of the mask; the union of grid.blocks(grid, size=size) covers every True pixel once and no pixel twice; every block lies inside the
    grid and is at most size x size; a block with no True pixel is not yielded; the corners of the blocks are the oracle's block origins that hold a True pixel.
    Also covered here (by the exact comparison or a pinned example):
    - GG9: grid.blocks(grid, region=tile_window(grid, 'h25v07'), size=size): every block inside the (10, 10, 30, 30) window; the union covers the region's India pixels.
    """
    check_blocks(mask, size, (0, 0, *mask.shape))
    grid = G.Grid(Affine(PIXEL, 0, 0, 0, -PIXEL, 0), "EPSG:4326", mask.shape[1], mask.shape[0], mask)
    assert grid.full == Window(0, 0, mask.shape[1], mask.shape[0])
    assert list(G.blocks(grid, size=size)) == blocks_of(mask, size)


@settings(max_examples=30, deadline=None)
@given(mask=arrays(np.bool_, (SIZE, SIZE), elements=st.booleans()), size=st.integers(1, 16))
def test_GG9_blocks_in_a_region(mask, size):
    """GG9. The blocks of the tile window of the world's grid with a random mask: the same checks as GG8 on the window (10, 10, 30, 30)."""
    assert G.tile_window(make_grid(mask), TILE) == Window(10, 10, 30, 30)
    check_blocks(mask, size, (10, 10, 30, 30))


@settings(max_examples=10, deadline=None)
@given(mask=arrays(np.bool_, (SIZE, SIZE), elements=st.booleans()))
def test_GG10_missing_mask_named(mask):
    """GG10. load_grid on a data folder without modis_india_mask.tif raises FileNotFoundError naming the file and 'download_drought_inputs.py'; with the file
    it returns a Grid with the file's transform, size and the mask as booleans."""
    with plumbing_world() as w:
        with pytest.raises(FileNotFoundError) as error:
            G.load_grid(w.paths)
        assert "modis_india_mask.tif" in str(error.value) and "download_drought_inputs.py" in str(error.value)
        transform = w.put_mask(mask)
        grid = G.load_grid(w.paths)
    assert grid.transform == transform and (grid.width, grid.height) == (SIZE, SIZE)
    assert grid.mask.dtype == bool and (grid.mask == mask).all()




def test_GG8_default_block_size():
    """Without a size the blocks are 1024 x 1024 (the last row and column of blocks are what is left over)."""
    mask = np.ones((1100, 1030), dtype=bool)
    grid = G.Grid(Affine(PIXEL, 0, 0, 0, -PIXEL, 0), "EPSG:4326", 1030, 1100, mask)
    assert [(w.row_off, w.col_off, w.height, w.width) for w in G.blocks(grid)] == [(0, 0, 1024, 1024), (0, 1024, 1024, 6), (1024, 0, 76, 1024), (1024, 1024, 76, 6)]


@given(mask=S.masks(), data=st.data())
def test_GG8_window_mask_and_pixel_lonlat(mask, data):
    """window_mask is the part of the mask under a window; pixel_lonlat is lonlat_at of every pixel of the window, in the window's shape."""
    height, width = mask.shape
    row, col = data.draw(st.integers(0, height - 1)), data.draw(st.integers(0, width - 1))
    window = Window(col, row, data.draw(st.integers(1, width - col)), data.draw(st.integers(1, height - row)))
    grid = make_grid()
    grid = G.Grid(grid.transform, grid.crs, width, height, mask)
    assert (G.window_mask(grid, window) == mask[row:row + window.height, col:col + window.width]).all()
    lon, lat = G.pixel_lonlat(grid, window)
    assert lon.shape == lat.shape == (window.height, window.width)
    for r in (0, window.height - 1):
        for c in (0, window.width - 1):
            want = G.lonlat_at(grid, row + r, col + c)
            assert (lon[r, c], lat[r, c]) == pytest.approx(want, abs=1e-9)
