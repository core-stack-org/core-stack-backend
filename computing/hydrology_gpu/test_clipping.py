"""Properties of clipping to watersheds: putting outlines and source rasters onto the reference grid.

The pipeline does its arithmetic on one reference grid (primer, "Everything on one grid"). Three pieces of code put
things onto it, and all three are plain rasterio and NumPy, so these tests run without a GPU:

  GeoTIFFHandler.rasterize_by_id           watershed outlines -> a raster of watershed ids (0 = no watershed)
  GeoTIFFHandler.load_with_padding_inner   a raster that is already in memory -> placed on the grid, padded with a fill value
  GeoTIFFHandler.load_with_padding         raster file(s) -> read onto the grid, padded with a fill value
  downloads.dem.clip_local_raster          a raster file clipped to the area of a boundary file

Outlines in these tests are drawn exactly along pixel edges, so no pixel is ever "half inside": the centre rule
(foundations, section 1.3) then gives one right answer and the tests can demand equality. Arbitrary shapes, where a
pixel's centre can fall exactly on an outline, are not covered. The grid uses a pixel of 1/3600 degree (about 30 m),
which is not a power of two, so floating-point rounding in the coordinates is real, as in real data.

test_tiling.py has the properties of cutting the grid into tiles.
"""
import tempfile
from pathlib import Path

import geopandas as gpd
import numpy as np
import pytest
import rasterio
from hypothesis import assume, given, settings, strategies as st
from hypothesis.extra.numpy import arrays
from rasterio.coords import BoundingBox
from rasterio import CRS
from rasterio.transform import from_origin
from shapely.ops import unary_union

from computing.hydrology_gpu.downloads.dem import clip_local_raster
from computing.hydrology_gpu.strategies import (
    ORIGIN_X,
    ORIGIN_Y,
    PIXEL_DEGREES,
    grid_handler,
    label_rasters,
    outlines_from_labels,
    pixel_box,
)

FILE_TESTS = settings(max_examples=25, deadline=None)      # these tests write and read small GeoTIFF files


def write_geotiff(path: Path, data: np.ndarray, row0: int, col0: int, nodata=None, tiled: bool = True) -> None:
    """Write `data` as a one-band GeoTIFF whose top-left pixel is pixel (row0, col0) of the reference grid.

    Tiled (16 x 16 blocks) by default, as large real rasters are; `tiled=False` gives the plain strip layout.
    """
    layout = dict(tiled=True, blockxsize=16, blockysize=16) if tiled else {}
    with rasterio.open(
        path, "w", driver="GTiff", height=data.shape[0], width=data.shape[1], count=1, dtype=str(data.dtype),
        crs="EPSG:4326", transform=from_origin(ORIGIN_X + col0 * PIXEL_DEGREES, ORIGIN_Y - row0 * PIXEL_DEGREES,
                                               PIXEL_DEGREES, PIXEL_DEGREES),
        nodata=nodata, **layout,
    ) as dst:
        dst.write(data, 1)


# ----------------------------------------------------------------------------------------------------
# Outlines -> a raster of watershed ids
# ----------------------------------------------------------------------------------------------------

@given(labels=label_rasters())
def test_outlines_drawn_from_a_label_raster_rasterize_back_to_it(labels):
    """Take a raster of watershed ids, draw each id's pixels as an outline, rasterize the outlines: the same raster.

    This is the round trip that the whole per-watershed average rests on: each pixel ends up in exactly the watershed
    whose outline contains it, and in none if no outline does.
    """
    handler = grid_handler(labels.shape[1], labels.shape[0])
    assert np.array_equal(handler.rasterize_by_id(outlines_from_labels(labels)), labels)


@given(labels=label_rasters())
def test_the_result_is_an_int32_raster_of_the_size_of_the_grid(labels):
    handler = grid_handler(labels.shape[1], labels.shape[0])
    out = handler.rasterize_by_id(outlines_from_labels(labels))
    assert out.shape == (handler.height, handler.width)
    assert out.dtype == np.int32


@given(labels=label_rasters(), fill=st.integers(min_value=-9, max_value=-1))
def test_pixels_outside_every_outline_get_the_fill_value(labels, fill):
    """The fill value marks 'no watershed'. Here it is below zero, so it cannot be mistaken for an id."""
    handler = grid_handler(labels.shape[1], labels.shape[0])
    out = handler.rasterize_by_id(outlines_from_labels(labels), fill_value=fill)
    assert (out[labels == 0] == fill).all()
    assert np.array_equal(out[labels > 0], labels[labels > 0])


@given(width=st.integers(1, 6), height=st.integers(1, 6))
def test_no_outlines_at_all_gives_a_raster_of_the_fill_value(width, height):
    """With no watersheds, every pixel is 'no watershed'. (A run over an empty area must not crash here.)"""
    out = grid_handler(width, height).rasterize_by_id([])
    assert (out == 0).all()


@st.composite
def two_overlapping_rectangles(draw):
    """A grid size and two pixel rectangles (row0, row1, col0, col1) on it that share at least one pixel."""
    height = draw(st.integers(2, 7))
    width = draw(st.integers(2, 7))

    def rectangle():
        row0 = draw(st.integers(0, height - 1))
        col0 = draw(st.integers(0, width - 1))
        return row0, draw(st.integers(row0 + 1, height)), col0, draw(st.integers(col0 + 1, width))

    first, second = rectangle(), rectangle()
    assume(max(first[0], second[0]) < min(first[1], second[1]) and max(first[2], second[2]) < min(first[3], second[3]))
    return width, height, first, second


@given(grid_and_rectangles=two_overlapping_rectangles())
def test_where_two_outlines_overlap_the_later_one_wins(grid_and_rectangles):
    """Real micro-watersheds should not overlap, but if two do, the outline listed LATER takes the shared pixels. The
    result then depends on the order of the features in the file."""
    width, height, (r0, r1, c0, c1), (s0, s1, d0, d1) = grid_and_rectangles
    expected = np.zeros((height, width), dtype=np.int32)
    expected[r0:r1, c0:c1] = 1
    expected[s0:s1, d0:d1] = 2

    out = grid_handler(width, height).rasterize_by_id([(pixel_box(r0, r1, c0, c1), 1), (pixel_box(s0, s1, d0, d1), 2)])

    assert np.array_equal(out, expected)


# ----------------------------------------------------------------------------------------------------
# A raster in memory -> placed on the grid
# ----------------------------------------------------------------------------------------------------

@st.composite
def placements(draw, overhang_top_left=False):
    """A grid size, and a source raster placed at (row_off, col_off) on it, overlapping the grid by at least one pixel.

    The source may hang over the bottom and right edges. With `overhang_top_left` it must hang over the top or left edge.
    """
    width = draw(st.integers(2, 8))
    height = draw(st.integers(2, 8))
    src_h = draw(st.integers(1, 6))
    src_w = draw(st.integers(1, 6))
    lowest_row, lowest_col = (-src_h + 1, -src_w + 1) if overhang_top_left else (0, 0)
    row_off = draw(st.integers(lowest_row, height - 1))
    col_off = draw(st.integers(lowest_col, width - 1))
    if overhang_top_left:
        assume(row_off < 0 or col_off < 0)
    data = draw(arrays(dtype=np.int16, shape=(src_h, src_w), elements=st.integers(1, 1000)))
    return width, height, row_off, col_off, data


def check_placement(placement, fill):
    """Paste a source raster with `load_with_padding_inner` and compare with the placement worked out pixel by pixel."""
    width, height, row_off, col_off, data = placement
    handler = grid_handler(width, height)
    left = ORIGIN_X + col_off * PIXEL_DEGREES
    top = ORIGIN_Y - row_off * PIXEL_DEGREES
    bounds = BoundingBox(left, top - data.shape[0] * PIXEL_DEGREES, left + data.shape[1] * PIXEL_DEGREES, top)

    out = handler.load_with_padding_inner(handler.crs, data, bounds, fill_value=fill)

    expected = np.full((height, width), fill, dtype=data.dtype)
    for r in range(data.shape[0]):
        for c in range(data.shape[1]):
            if 0 <= row_off + r < height and 0 <= col_off + c < width:
                expected[row_off + r, col_off + c] = data[r, c]
    assert out.shape == (height, width)
    assert out.dtype == data.dtype
    assert np.array_equal(out, expected)


@given(placement=placements(), fill=st.integers(-9, 0))
def test_a_raster_in_memory_lands_where_its_bounds_say(placement, fill):
    """`load_with_padding_inner` pastes a raster onto the grid at the place its bounds give; the rest is the fill value.

    The source's bounds are built from its pixel offset. It may hang over the bottom or right edge of the grid: only the
    overlap is kept.
    """
    check_placement(placement, fill)


@pytest.mark.xfail(
    strict=True,
    reason="load_with_padding_inner sizes the destination from the whole source width/height, so a source hanging over "
           "the TOP or LEFT edge raises a broadcast error or silently repeats its edge pixel. Latent: today's callers "
           "place rainfall at offset 0.",
)
@given(placement=placements(overhang_top_left=True), fill=st.integers(-9, 0))
def test_a_raster_hanging_over_the_top_or_left_edge_lands_where_its_bounds_say(placement, fill):
    """The same property as above, for a source that hangs over the top or the left edge of the grid.

    EXPECTED TO FAIL today (strict xfail, so it fails again once the code is fixed, as a reminder to remove the mark).
    Smallest example: a 1 x 3 source placed one pixel left of a 3 x 2 grid.
    """
    check_placement(placement, fill)


def test_a_raster_in_another_coordinate_system_is_refused():
    handler = grid_handler(3, 3)
    with pytest.raises(ValueError, match="CRS"):
        handler.load_with_padding_inner(CRS.from_epsg(3857), np.ones((2, 2), dtype=np.int16), handler.bounds)


# ----------------------------------------------------------------------------------------------------
# Raster files -> read onto the grid
# ----------------------------------------------------------------------------------------------------

@st.composite
def sources_on_the_grid(draw):
    """A grid size, and a raster file's data placed on the same pixel grid, wholly inside it, with some nodata cells."""
    width = draw(st.integers(2, 8))
    height = draw(st.integers(2, 8))
    src_h = draw(st.integers(1, height))
    src_w = draw(st.integers(1, width))
    row0 = draw(st.integers(0, height - src_h))
    col0 = draw(st.integers(0, width - src_w))
    data = draw(arrays(dtype=np.int16, shape=(src_h, src_w), elements=st.integers(1, 1000)))
    nodata_cells = draw(arrays(dtype=bool, shape=(src_h, src_w)))
    return width, height, row0, col0, data, nodata_cells


@FILE_TESTS
@given(source_on_grid=sources_on_the_grid(), fill=st.integers(-9, 0))
def test_a_raster_file_on_the_same_grid_is_read_in_place(source_on_grid, fill):
    """A file whose pixels line up with the grid is read in place; what the file marks as nodata stays at the fill
    value, and so does everything the file does not cover."""
    width, height, row0, col0, data, nodata_cells = source_on_grid
    nodata = -9999
    on_disk = np.where(nodata_cells, nodata, data).astype(np.int16)
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / "source.tif"
        write_geotiff(path, on_disk, row0, col0, nodata=nodata)
        out = grid_handler(width, height).load_with_padding(path, fill_value=fill)

    expected = np.full((height, width), fill, dtype=np.int16)
    covered = expected[row0 : row0 + data.shape[0], col0 : col0 + data.shape[1]]
    covered[...] = np.where(nodata_cells, fill, data)
    assert np.array_equal(out, expected)


def read_two_tiles_from_a_folder(data: np.ndarray, cut: int, nodata) -> np.ndarray:
    """Write the left and right parts of `data` as two files in a folder and read the folder onto the grid."""
    height, width = data.shape
    with tempfile.TemporaryDirectory() as folder:
        write_geotiff(Path(folder) / "left.tif", data[:, :cut], 0, 0, nodata=nodata)
        write_geotiff(Path(folder) / "right.tif", data[:, cut:], 0, cut, nodata=nodata)
        return grid_handler(width, height).load_with_padding(folder)


TWO_TILE_DATA = arrays(dtype=np.int16, shape=st.tuples(st.integers(1, 6), st.integers(2, 8)), elements=st.integers(1, 1000))


@FILE_TESTS
@given(data=TWO_TILE_DATA, cut=st.integers(1, 7))
def test_a_folder_of_two_tiles_reads_the_same_as_one_file(data, cut):
    """A folder of raster files is read as one raster: two files holding the left and right parts of a grid give the
    same result as a single file holding all of it, when the files declare a nodata value."""
    assume(cut < data.shape[1])
    assert np.array_equal(read_two_tiles_from_a_folder(data, cut, nodata=-9999), data)


@pytest.mark.xfail(
    strict=True,
    reason="Files with no nodata value: the reprojection fills everything a file does not cover with 0 and counts it as "
           "data, so each file overwrites the tiles read before it, and the fill value is ignored. Whether the real "
           "terrain, soil and land cover rasters declare a nodata value is not known.",
)
@FILE_TESTS
@given(data=TWO_TILE_DATA, cut=st.integers(1, 7))
def test_a_folder_of_two_tiles_without_nodata_reads_the_same_as_one_file(data, cut):
    """The same property for files that declare no nodata value.

    EXPECTED TO FAIL today (strict xfail). Smallest example: the row [5 6 7 8] split into [5 6] and [7 8] reads back as
    [0 0 7 8].
    """
    assume(cut < data.shape[1])
    assert np.array_equal(read_two_tiles_from_a_folder(data, cut, nodata=None), data)


def test_a_raster_that_misses_the_grid_entirely_is_an_error_not_a_silent_blank():
    """If nothing overlaps (say, land cover for the wrong state), the loader raises instead of returning all fill."""
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / "far_away.tif"
        write_geotiff(path, np.ones((2, 2), dtype=np.int16), row0=-1000, col0=1000)
        with pytest.raises(ValueError, match="overlaps"):
            grid_handler(4, 4).load_with_padding(path)


# ----------------------------------------------------------------------------------------------------
# A raster file clipped to a boundary file
# ----------------------------------------------------------------------------------------------------

@st.composite
def rasters_with_a_boundary(draw):
    """A source raster (values 1..1000) and a mask of pixels, at least one True, that the boundary outlines."""
    shape = (draw(st.integers(1, 8)), draw(st.integers(1, 8)))
    data = draw(arrays(dtype=np.int16, shape=shape, elements=st.integers(1, 1000)))
    mask = draw(arrays(dtype=bool, shape=shape))
    assume(mask.any())
    return data, mask


@pytest.mark.xfail(
    strict=True,
    reason="clip_local_raster copies the source's block layout and then asks for a tiled file, which GDAL refuses when the "
           "source is an untiled strip raster whose width is not a multiple of 16. Large tiled rasters are fine.",
)
def test_clipping_an_untiled_source_whose_width_is_not_a_multiple_of_16():
    """EXPECTED TO FAIL today (strict xfail): a 20 pixel wide raster in the plain strip layout cannot be clipped."""
    with tempfile.TemporaryDirectory() as folder:
        source, boundary_file = Path(folder) / "src.tif", Path(folder) / "mws.geojson"
        write_geotiff(source, np.arange(1, 41, dtype=np.int16).reshape(2, 20), 0, 0, tiled=False)
        gpd.GeoDataFrame({"id": [1]}, geometry=[pixel_box(0, 1, 2, 5)], crs="EPSG:4326").to_file(boundary_file, driver="GeoJSON")
        clip_local_raster(source, boundary_file, Path(folder) / "out.tif")


@FILE_TESTS
@given(raster_and_mask=rasters_with_a_boundary())
def test_clipping_keeps_the_pixels_inside_the_boundary_and_blanks_the_rest(raster_and_mask):
    """`clip_local_raster` crops the raster to the boundary's bounding box; inside the boundary the source values are
    kept, and inside the box but outside the boundary the fill value (0) is written.

    The boundary is the union of the pixels of `mask`, drawn along pixel edges.
    """
    data, mask = raster_and_mask
    rows, cols = np.nonzero(mask)
    boundary = unary_union([pixel_box(int(r), int(r) + 1, int(c), int(c) + 1) for r, c in zip(rows, cols)])
    with tempfile.TemporaryDirectory() as folder:
        source, boundary_file, output = Path(folder) / "src.tif", Path(folder) / "mws.geojson", Path(folder) / "out.tif"
        write_geotiff(source, data, 0, 0)
        gpd.GeoDataFrame({"id": [1]}, geometry=[boundary], crs="EPSG:4326").to_file(boundary_file, driver="GeoJSON")

        clip_local_raster(source, boundary_file, output)

        with rasterio.open(output) as clipped:
            result, transform = clipped.read(1), clipped.transform

    r0, r1, c0, c1 = rows.min(), rows.max() + 1, cols.min(), cols.max() + 1
    expected = np.where(mask[r0:r1, c0:c1], data[r0:r1, c0:c1], 0)
    assert np.array_equal(result, expected)
    assert result.dtype == data.dtype
    assert transform.c == pytest.approx(ORIGIN_X + c0 * PIXEL_DEGREES)       # the clipped raster sits on the same grid
    assert transform.f == pytest.approx(ORIGIN_Y - r0 * PIXEL_DEGREES)
    assert transform.a == pytest.approx(PIXEL_DEGREES)


def test_clipping_with_a_boundary_that_has_no_features_is_an_error():
    with tempfile.TemporaryDirectory() as folder:
        source, boundary_file = Path(folder) / "src.tif", Path(folder) / "empty.geojson"
        write_geotiff(source, np.ones((2, 2), dtype=np.int16), 0, 0)
        gpd.GeoDataFrame({"id": []}, geometry=[], crs="EPSG:4326").to_file(boundary_file, driver="GeoJSON")
        with pytest.raises(ValueError, match="No geometries"):
            clip_local_raster(source, boundary_file, Path(folder) / "out.tif")
