"""count_block: each 10 m land-cover cell is counted in the 500 m pixel that contains its centre (primer 2.7).

cropland.count_block(lulc_path, transform, window) -> (13, rows, cols) uint16: cells of each class (index 1-12) in each pixel of
the block; plantation (13) counts as tree (6); anything else is not counted. Uses world.py: cropland_world() writes a 60 x 60
raster of 0.0003 degree cells over a 3 x 3 block (world.TRANSFORM, world.WINDOW) with a margin around it, so some cells fall
outside the block; oracle.pixel_counts is the cell-by-cell restatement. Each test writes a file: use settings(max_examples=12,
deadline=None). The scaffold has one check of the plain case (test_scaffold.py); CB1 replaces it with the cases it cannot see.
"""
import numpy as np
import pytest
from affine import Affine
from hypothesis import given, settings, strategies as st
from rasterio.windows import Window

from computing.drought.local import cropland
from computing.drought.local.properties.area_sown import oracle
from computing.drought.local.properties.area_sown.world import CELLS, PIXEL, TRANSFORM, X0, Y0, cropland_world, lulc_transform

FEW = settings(max_examples=12, deadline=None)
CLASSES = st.lists(st.sampled_from([0, 1, 6, 8, 10, 11, 12, 13]), min_size=1, max_size=40)


def place(dr, dc, classes, lead=0):
    """Land-cover counts of the block that sits at row dr, column dc of a larger grid: the grid starts dc pixels west and dr pixels
    north of the block (a negative number moves it the other way), the window is the 3 x 3 block in that grid's pixels."""
    grid = np.resize(np.array(classes, dtype=np.uint8), (CELLS + lead, CELLS + lead))
    transform = Affine(PIXEL, 0, X0 - dc * PIXEL, 0, -PIXEL, Y0 + dr * PIXEL)
    window = Window(dc, dr, 3, 3)
    with cropland_world() as w:
        w.put_lulc(2020, grid, lead=lead)
        counts = cropland.count_block(w.lulc_path(2020), transform, window)
    return grid, transform, window, counts


@FEW
@given(classes=CLASSES, offset=st.tuples(st.integers(0, 3), st.integers(0, 3)), chunk=st.sampled_from([512, 7, 1]),
       lead=st.sampled_from([0, 40]))
def test_CB1_counts_match_the_cell_by_cell_oracle(classes, offset, chunk, lead):
    """CB1. counted(classes) equals oracle.pixel_counts for every class and pixel, with (a) a window that does not start at row 0 and
    column 0 (move the window and the transform together, so the block sits inside a larger grid: window.row_off and
    window.col_off count), and (b) cropland.ROWS_PER_CHUNK set to 7 or 1 with monkeypatch, so the raster is read in several chunks
    (the 60-row test raster is read in one at 512), and (c) a raster that reaches 40 cells further north and west (lead), so the
    first cell read is not the raster's corner, as in a real run, where the block sits in the middle of a huge raster. The
    counts never total more than the cells of the raster, and none is counted twice."""
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(cropland, "ROWS_PER_CHUNK", chunk)
        grid, transform, window, counts = place(offset[0], offset[1], classes, lead)
    assert counts.dtype == np.uint16 and counts.shape == (13, 3, 3)
    want = oracle.pixel_counts(grid, lulc_transform(lead), transform, window)
    assert (counts.astype(np.int64) == want).all()
    assert counts[0].sum() == 0 and counts.sum() <= grid.size


@FEW
@given(classes=CLASSES, away=st.tuples(st.sampled_from([-1, 0, 1]), st.sampled_from([-1, 0, 1]), st.integers(5, 400)))
def test_CB6_a_block_off_the_raster_gives_zeros(classes, away):
    """CB6. Count with a window of the same size placed where the raster does not reach: all zeros, no error (the early return
    in count_block). Dtype uint16."""
    (north_south, east_west, pixels) = away
    if north_south == east_west == 0:
        return                                                   # that is the block over the raster, CB1's case
    grid = np.resize(np.array(classes, dtype=np.uint8), (CELLS, CELLS))
    window = Window(east_west * pixels, north_south * pixels, 3, 3)                      # the grid stays, the block moves away
    with cropland_world() as w:
        w.put_lulc(2020, grid)
        counts = cropland.count_block(w.lulc_path(2020), TRANSFORM, window)
    assert counts.shape == (13, 3, 3) and counts.dtype == np.uint16 and not counts.any()
