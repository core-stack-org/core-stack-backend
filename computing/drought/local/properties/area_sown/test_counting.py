"""count_block: each 10 m land-cover cell is counted in the 500 m pixel that contains its centre (primer 2.7).

cropland.count_block(lulc_path, transform, window) -> (13, rows, cols) uint16: cells of each class (index 1-12) in each pixel of
the block; plantation (13) counts as tree (6); anything else is not counted. Uses world.py: cropland_world() writes a 60 x 60
raster of 0.0003 degree cells over a 3 x 3 block (world.TRANSFORM, world.WINDOW) with a margin around it, so some cells fall
outside the block; oracle.pixel_counts is the cell-by-cell restatement. Each test writes a file: use settings(max_examples=12,
deadline=None). The scaffold has one check of the plain case (test_scaffold.py); CB1 replaces it with the cases it cannot see.
"""
import numpy as np
import pytest
from hypothesis import given, settings, strategies as st

from computing.drought.local import cropland
from computing.drought.local.properties.area_sown import oracle, strategies as S
from computing.drought.local.properties.area_sown.world import CELLS, LULC_TRANSFORM, TRANSFORM, WINDOW, cropland_world
from computing.drought.local.properties.scaffold import to_write

FEW = settings(max_examples=12, deadline=None)
CLASSES = st.lists(st.sampled_from([0, 1, 6, 8, 10, 11, 12, 13]), min_size=1, max_size=40)


def counted(classes):
    grid = np.resize(np.array(classes, dtype=np.uint8), (CELLS, CELLS))
    with cropland_world() as w:
        w.put_lulc(2020, grid)
        return grid, cropland.count_block(w.lulc_path(2020), TRANSFORM, WINDOW).astype(np.int64)


@to_write
@FEW
@given(classes=CLASSES, offset=st.tuples(st.integers(0, 3), st.integers(0, 3)), chunk=st.sampled_from([512, 7, 1]))
def test_CB1_counts_match_the_cell_by_cell_oracle(classes, offset, chunk):
    """CB1. counted(classes) equals oracle.pixel_counts for every class and pixel, with (a) a window that does not start at row 0 and
    column 0 (move the window and the transform together, so the block sits inside a larger grid: window.row_off and
    window.col_off count), and (b) cropland.ROWS_PER_CHUNK set to 7 or 1 with monkeypatch, so the raster is read in several chunks
    (the 60-row test raster is read in one at 512). The sum of all counts is the number of cells of class 1-13 whose centre lies in
    the block: none counted twice. Then move this check here from test_scaffold.py."""


@to_write
@FEW
@given(classes=CLASSES)
def test_CB6_a_block_off_the_raster_gives_zeros(classes):
    """CB6. Count with a window of the same size placed where the raster does not reach: all zeros, no error (the early return
    in count_block). Dtype uint16."""
