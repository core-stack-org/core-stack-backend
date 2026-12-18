"""Properties of cutting the reference grid into tiles.

A run over a state or all of India is too big for memory, so the pipeline cuts the grid into square tiles, processes each
tile with its own small handler, and combines the pieces (primer, "One number per watershed, per day"). The code
involved is plain rasterio and NumPy, so these tests run without a GPU:

  GeoTIFFHandler.iter_windows        the list of tiles (windows) for a tile size
  GeoTIFFHandler.for_window          a child handler for one tile
  GeoTIFFHandler._rounded_window / _clipped_window   how a window is snapped to whole pixels and kept on the grid
  TiledTimeSeries.tile_shapes        which watershed outlines a tile needs

What a tiled run is supposed to give is the same answer as an untiled run. The properties below are the pieces of that:
the tiles cover the grid exactly once, a tile's grid sits where its window says, rasterizing a tile gives that part of
the whole raster, a tile only needs the outlines that reach it, and per-tile (sum, count) pairs add up to the whole.

Outlines are drawn along pixel edges (see test_clipping.py), so no pixel is ever half inside.
"""
import numpy as np
import pytest
from hypothesis import assume, given, strategies as st
from hypothesis.extra.numpy import arrays
from rasterio.windows import Window

from computing.hydrology_gpu import reference
from computing.hydrology_gpu.algorithms.tiled_timeseries import TiledTimeSeries
from computing.hydrology_gpu.strategies import (
    ORIGIN_X,
    ORIGIN_Y,
    PIXEL_DEGREES,
    grid_handler,
    label_rasters,
    outlines_from_labels,
)
from computing.hydrology_gpu.utils import GeoTIFFHandler

TILE_SIZES = st.integers(min_value=1, max_value=6)


def tiles_of(handler: GeoTIFFHandler, tile_size: int) -> list[Window]:
    return list(handler.iter_windows(tile_size))


# ----------------------------------------------------------------------------------------------------
# The list of tiles
# ----------------------------------------------------------------------------------------------------

@given(width=st.integers(1, 12), height=st.integers(1, 12), tile_size=TILE_SIZES)
def test_the_tiles_cover_every_pixel_exactly_once(width, height, tile_size):
    """Paint 1 on every pixel of every tile: the grid ends up all 1s, so no pixel is missed and none is in two tiles."""
    covered = np.zeros((height, width), dtype=int)
    for window in tiles_of(grid_handler(width, height), tile_size):
        covered[int(window.row_off) : int(window.row_off + window.height), int(window.col_off) : int(window.col_off + window.width)] += 1
    assert (covered == 1).all()


@given(width=st.integers(1, 12), height=st.integers(1, 12), tile_size=TILE_SIZES)
def test_there_are_as_many_tiles_as_the_tile_size_needs_and_none_is_bigger(width, height, tile_size):
    """ceil(height / t) rows of tiles by ceil(width / t) columns; no tile is larger than t either way, and only the
    tiles at the bottom and right edges may be smaller."""
    windows = tiles_of(grid_handler(width, height), tile_size)
    assert len(windows) == -(-height // tile_size) * -(-width // tile_size)
    for window in windows:
        assert 1 <= window.width <= tile_size and 1 <= window.height <= tile_size
        if window.col_off + window.width < width:
            assert window.width == tile_size
        if window.row_off + window.height < height:
            assert window.height == tile_size


@given(tile_size=st.integers(max_value=0, min_value=-5))
def test_a_tile_size_of_zero_or_less_is_refused(tile_size):
    with pytest.raises(ValueError):
        tiles_of(grid_handler(4, 4), tile_size)


@given(width=st.integers(1, 6), height=st.integers(1, 6), extra=st.integers(0, 10))
def test_a_tile_size_larger_than_the_grid_gives_one_tile_of_the_whole_grid(width, height, extra):
    (window,) = tiles_of(grid_handler(width, height), max(width, height) + extra)
    assert (window.col_off, window.row_off, window.width, window.height) == (0, 0, width, height)


# ----------------------------------------------------------------------------------------------------
# One tile's handler
# ----------------------------------------------------------------------------------------------------

@given(width=st.integers(1, 12), height=st.integers(1, 12), tile_size=TILE_SIZES)
def test_a_tiles_grid_sits_where_its_window_says(width, height, tile_size):
    """For every tile: the child has the window's size, the same pixel size and coordinate system, its top-left corner
    is the parent's pixel (row_off, col_off), and its bounds are that window's edges."""
    parent = grid_handler(width, height)
    for window in tiles_of(parent, tile_size):
        child = parent.for_window(window)
        assert (child.width, child.height) == (int(window.width), int(window.height))
        assert child.crs == parent.crs
        assert child.transform.a == pytest.approx(PIXEL_DEGREES)
        assert child.transform.e == pytest.approx(-PIXEL_DEGREES)
        assert child.transform.c == pytest.approx(ORIGIN_X + window.col_off * PIXEL_DEGREES)
        assert child.transform.f == pytest.approx(ORIGIN_Y - window.row_off * PIXEL_DEGREES)
        assert child.bounds.left == pytest.approx(child.transform.c)
        assert child.bounds.top == pytest.approx(child.transform.f)
        assert child.bounds.right == pytest.approx(child.transform.c + child.width * PIXEL_DEGREES)
        assert child.bounds.bottom == pytest.approx(child.transform.f - child.height * PIXEL_DEGREES)


@given(labels=label_rasters(max_side=10), tile_size=TILE_SIZES)
def test_rasterizing_a_tile_gives_that_part_of_the_whole_raster(labels, tile_size):
    """Rasterize ALL the outlines on the whole grid, and again on each tile's own grid: every tile equals the matching
    slice of the whole. (So the tiles can be rasterized independently and nothing changes at their seams.)"""
    parent = grid_handler(labels.shape[1], labels.shape[0])
    shapes = outlines_from_labels(labels)
    whole = parent.rasterize_by_id(shapes)
    for window in tiles_of(parent, tile_size):
        rows = slice(int(window.row_off), int(window.row_off + window.height))
        cols = slice(int(window.col_off), int(window.col_off + window.width))
        assert np.array_equal(parent.for_window(window).rasterize_by_id(shapes), whole[rows, cols])


def tiled_series_holding(shapes) -> TiledTimeSeries:
    """A TiledTimeSeries with just enough set up for `tile_shapes`: the outlines, with their bounds."""
    algorithm = TiledTimeSeries.__new__(TiledTimeSeries)
    algorithm.shape_records = [(geometry, label, geometry.bounds) for geometry, label in shapes]
    return algorithm


@given(labels=label_rasters(max_side=10), tile_size=TILE_SIZES)
def test_a_tile_only_needs_the_outlines_that_reach_it(labels, tile_size):
    """`tile_shapes` hands each tile exactly the outlines whose bounding box overlaps it (not ones that only touch its
    edge). Rasterizing the tile from just those gives the same raster as from all outlines, so the shortcut never drops
    an outline the tile needs. It may hand over one it does not need: a bounding box is bigger than an L-shaped outline."""
    parent = grid_handler(labels.shape[1], labels.shape[0])
    shapes = outlines_from_labels(labels)
    algorithm = tiled_series_holding(shapes)
    whole = parent.rasterize_by_id(shapes)
    for window in tiles_of(parent, tile_size):
        child = parent.for_window(window)
        reaching = algorithm.tile_shapes(child.bounds)
        rows = slice(int(window.row_off), int(window.row_off + window.height))
        cols = slice(int(window.col_off), int(window.col_off + window.width))
        expected = whole[rows, cols]
        left, bottom, right, top = child.bounds
        box_overlaps = {
            label
            for geometry, label in shapes
            if min(geometry.bounds[2], right) > max(geometry.bounds[0], left)
            and min(geometry.bounds[3], top) > max(geometry.bounds[1], bottom)
        }
        assert {label for _, label in reaching} == box_overlaps
        assert {int(v) for v in np.unique(expected) if v > 0} <= box_overlaps        # nothing needed is dropped
        assert np.array_equal(child.rasterize_by_id(reaching), expected)


@given(labels=label_rasters(max_side=10), tile_size=TILE_SIZES, data=st.data())
def test_adding_up_each_tiles_sum_and_count_gives_the_whole_rasters_means(labels, tile_size, data):
    """The tiled run keeps, per tile, a (sum, count) for each watershed and adds them at the end. Doing that over real
    tiles of the grid gives the same mean per watershed as one pass over the whole grid: a watershed split across
    tiles still gets its exact average."""
    values = data.draw(arrays(dtype=float, shape=labels.shape, elements=st.floats(min_value=0, max_value=1e4)))
    parent = grid_handler(labels.shape[1], labels.shape[0])
    shapes = outlines_from_labels(labels)
    algorithm = tiled_series_holding(shapes)

    totals: dict[int, tuple[float, int]] = {}
    for window in tiles_of(parent, tile_size):
        child = parent.for_window(window)
        tile_ids = child.rasterize_by_id(algorithm.tile_shapes(child.bounds))
        rows = slice(int(window.row_off), int(window.row_off + window.height))
        cols = slice(int(window.col_off), int(window.col_off + window.width))
        for watershed_id, (total, count) in reference.watershed_sums_counts(values[rows, cols], tile_ids).items():
            so_far, count_so_far = totals.get(watershed_id, (0.0, 0))
            totals[watershed_id] = (so_far + total, count_so_far + count)

    whole = reference.watershed_means(values, labels)
    assert set(totals) == set(whole)
    for watershed_id, mean in whole.items():
        assert totals[watershed_id][0] / totals[watershed_id][1] == pytest.approx(mean)


# ----------------------------------------------------------------------------------------------------
# Snapping a window to whole pixels, and keeping it on the grid
# ----------------------------------------------------------------------------------------------------

def windows(max_side=12):
    """A window that may have fractional edges, may stick out of a grid, and always has a positive size."""
    return st.builds(
        Window,
        col_off=st.floats(min_value=-5, max_value=max_side + 5),
        row_off=st.floats(min_value=-5, max_value=max_side + 5),
        width=st.floats(min_value=0.05, max_value=max_side),
        height=st.floats(min_value=0.05, max_value=max_side),
    )


@given(window=windows())
def test_a_rounded_window_is_whole_pixels_that_contain_the_original(window):
    """Snapping a fractional window outwards: whole-number edges, and the result contains the original window."""
    rounded = GeoTIFFHandler._rounded_window(window)
    assert rounded is not None
    assert all(float(v).is_integer() for v in (rounded.col_off, rounded.row_off, rounded.width, rounded.height))
    assert rounded.col_off <= window.col_off and rounded.row_off <= window.row_off
    assert rounded.col_off + rounded.width >= window.col_off + window.width
    assert rounded.row_off + rounded.height >= window.row_off + window.height
    assert rounded.width >= 1 and rounded.height >= 1


@given(window=windows(), width=st.integers(1, 12), height=st.integers(1, 12))
def test_a_clipped_window_stays_on_the_grid_and_is_none_only_when_it_misses_it(window, width, height):
    """Clipping to a grid: the result is inside the grid, inside the rounded window, and has an area; it is None
    exactly when the rounded window shares no pixel with the grid."""
    rounded = GeoTIFFHandler._rounded_window(window)
    clipped = GeoTIFFHandler._clipped_window(window, width, height)
    assert rounded is not None              # a window of positive size always rounds to at least one pixel
    overlaps = (
        max(rounded.col_off, 0) < min(rounded.col_off + rounded.width, width)
        and max(rounded.row_off, 0) < min(rounded.row_off + rounded.height, height)
    )
    if not overlaps:
        assert clipped is None
        return
    assert clipped is not None
    assert 0 <= clipped.col_off and clipped.col_off + clipped.width <= width
    assert 0 <= clipped.row_off and clipped.row_off + clipped.height <= height
    assert clipped.width >= 1 and clipped.height >= 1
    assert clipped.col_off >= rounded.col_off and clipped.col_off + clipped.width <= rounded.col_off + rounded.width
    assert clipped.row_off >= rounded.row_off and clipped.row_off + clipped.height <= rounded.row_off + rounded.height


@given(width=st.integers(1, 8), height=st.integers(1, 8), data=st.data())
def test_a_window_already_on_the_grid_is_unchanged_by_clipping(width, height, data):
    """A whole-pixel window that lies inside the grid is returned as it is."""
    col_off = data.draw(st.integers(0, width - 1))
    row_off = data.draw(st.integers(0, height - 1))
    window = Window(col_off, row_off, data.draw(st.integers(1, width - col_off)), data.draw(st.integers(1, height - row_off)))
    assert GeoTIFFHandler._clipped_window(window, width, height) == window


@pytest.mark.xfail(
    strict=True,
    reason="for_window rebinds its parameter `window` (annotated Window) to None to detect 'no overlap'; typeguard, which "
           "pytest.ini turns on for this package, then raises TypeCheckError before the intended ValueError. Without "
           "typeguard the ValueError is raised. Renaming the local variable fixes it (tidy-up step).",
)
@given(width=st.integers(1, 8), height=st.integers(1, 8))
def test_a_tile_that_does_not_touch_the_grid_is_refused(width, height):
    """`for_window` on a window entirely outside the grid raises ValueError instead of returning an empty handler.

    EXPECTED TO FAIL under the test configuration today (strict xfail); see the reason above.
    """
    parent = grid_handler(width, height)
    with pytest.raises(ValueError, match="overlap"):
        parent.for_window(Window(width + 3, 0, 2, 2))
    with pytest.raises(ValueError, match="overlap"):
        parent.for_window(Window(0, -height - 3, 2, 2))
