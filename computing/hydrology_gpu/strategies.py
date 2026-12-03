"""Hypothesis strategies shared by the hydrology_gpu tests.

Rasters are small (up to 5 x 5) on purpose: a failing example shrinks to something you can work by hand.
Float rasters are float32 with float32-representable values, so the real code (which works in float32) and the
reference (float64) receive exactly the same numbers and any difference is the arithmetic, not the input.
"""
import logging

import numpy as np
from hypothesis import strategies as st
from hypothesis.extra.numpy import array_shapes, arrays
from rasterio.coords import BoundingBox
from rasterio import CRS
from rasterio.transform import from_origin
from shapely.geometry import box
from shapely.geometry.base import BaseGeometry
from shapely.ops import unary_union

from computing.hydrology_gpu.utils import GeoTIFFHandler

GRID_SHAPES = array_shapes(min_dims=2, max_dims=2, min_side=1, max_side=5)

SOIL_GROUPS = st.integers(min_value=0, max_value=4)           # 0 = no data, 1-4 = A-D
DYNAMIC_WORLD_CLASSES = st.integers(min_value=0, max_value=7)
SLOPES = st.floats(min_value=0.0, max_value=1.5, width=32)    # a fraction: rise over run (1.0 = 45 degrees)
RAIN_MM = st.floats(min_value=0.0, max_value=300.0, width=32)  # one day's rain; 300 mm is extreme
RETENTION_MM = st.floats(min_value=0.0, max_value=600.0, width=32)  # S runs from 0 (water) to about 592 (CN 30)


def grid_of(dtype, elements, shape=GRID_SHAPES):
    """A 2-D array of `dtype` with `elements`; `shape` may be a fixed tuple or a strategy."""
    return arrays(dtype=dtype, shape=shape, elements=elements)


@st.composite
def soil_lulc_slope(draw):
    """Three rasters of one shape: soil group, Dynamic World class, slope (fraction)."""
    shape = draw(GRID_SHAPES)
    return (
        draw(grid_of(np.int32, SOIL_GROUPS, shape)),
        draw(grid_of(np.int32, DYNAMIC_WORLD_CLASSES, shape)),
        draw(grid_of(np.float32, SLOPES, shape)),
    )


@st.composite
def rain_and_retentions(draw):
    """Five rasters of one shape: today's rain P, the five-day rain P5, and the retentions S1, S2, S3."""
    shape = draw(GRID_SHAPES)
    return tuple(
        draw(grid_of(np.float32, elements, shape))
        for elements in (RAIN_MM, RAIN_MM, RETENTION_MM, RETENTION_MM, RETENTION_MM)
    )


# ----------------------------------------------------------------------------------------------------
# Space: a small grid in map coordinates, and watershed outlines drawn exactly along its pixel edges.
# Used by test_clipping.py and test_tiling.py.
# ----------------------------------------------------------------------------------------------------
PIXEL_DEGREES = 1 / 3600          # one arc-second, about 30 m: a pixel size that is NOT a power of two, as in real data
ORIGIN_X, ORIGIN_Y = 77.0, 13.0   # top-left corner of the grid, in degrees


def grid_handler(width: int, height: int) -> GeoTIFFHandler:
    """A real GeoTIFFHandler for a `width` x `height` grid, built without a file (as `for_window` builds a child)."""
    handler = GeoTIFFHandler.__new__(GeoTIFFHandler)
    handler.crs = CRS.from_epsg(4326)
    handler.transform = from_origin(ORIGIN_X, ORIGIN_Y, PIXEL_DEGREES, PIXEL_DEGREES)
    handler.width = width
    handler.height = height
    handler.dtype = "float32"
    handler.count = 1
    handler.window = handler._window_from_bounds
    handler.bounds = BoundingBox(
        ORIGIN_X, ORIGIN_Y - height * PIXEL_DEGREES, ORIGIN_X + width * PIXEL_DEGREES, ORIGIN_Y
    )
    handler.logger = logging.getLogger("hydrology-test")
    return handler


def pixel_box(row0: int, row1: int, col0: int, col1: int) -> BaseGeometry:
    """The rectangle covering pixel rows row0..row1-1 and columns col0..col1-1 of the grid above."""
    return box(
        ORIGIN_X + col0 * PIXEL_DEGREES,
        ORIGIN_Y - row1 * PIXEL_DEGREES,
        ORIGIN_X + col1 * PIXEL_DEGREES,
        ORIGIN_Y - row0 * PIXEL_DEGREES,
    )


def outlines_from_labels(labels: np.ndarray) -> list[tuple[BaseGeometry, int]]:
    """One outline per label above 0: the union of the pixel rectangles that carry it. (0 = no watershed.)"""
    shapes = []
    for label in sorted(int(v) for v in np.unique(labels) if v > 0):
        rows, cols = np.nonzero(labels == label)
        shapes.append((unary_union([pixel_box(int(r), int(r) + 1, int(c), int(c) + 1) for r, c in zip(rows, cols)]), label))
    return shapes


@st.composite
def label_rasters(draw, max_side=8, max_label=4):
    """A raster of watershed ids (0 = none, 1..max_label), 1..max_side pixels each way."""
    shape = draw(array_shapes(min_dims=2, max_dims=2, min_side=1, max_side=max_side))
    return draw(arrays(dtype=np.int32, shape=shape, elements=st.integers(min_value=0, max_value=max_label)))
