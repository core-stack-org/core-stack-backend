"""Which pixels belong to an MWS (primer 2.9, "pixels").

mws.mws_pixels(geoms, transform, shape) -> (mws, pixel): for each MWS, the pixels whose CENTRE lies inside its polygon (a pixel is
a flat index into the grid); an MWS with no pixel centre inside takes every pixel it touches. mws.Watersheds then keeps, for a
tile run, only the MWS whose pixels all lie in the tile, and mws.Watersheds.cell_weights counts each MWS's pixels per CHIRPS cell.
Start from: S.layouts() (disjoint rectangles with edges a quarter pixel from the centres), S.overlapping_pair(); oracle.centre_pixels
(which pixels have a centre inside / on the edge), oracle.touched_pixels. The pure tests put the polygons straight on a unit grid (see
`placed`); world.py does the same from lon/lat and the sinusoidal projection (PX10).
"""
import numpy as np
import pytest
from hypothesis import given, settings, strategies as st
from rasterio.transform import Affine
from shapely.geometry import Polygon

from computing.drought.local import mws
from computing.drought.local.properties.mws import oracle, strategies as S
from computing.drought.local.properties.mws.world import CHIRPS_TRANSFORM, REGION, SIZE, cell_counts, mws_world, rect
from computing.drought.local.properties.scaffold import to_write

UNIT = Affine(1, 0, 0, 0, -1, SIZE)          # a grid of 1 x 1 pixels, row 0 at the top


def placed(layout):
    """The layout as shapely polygons on the unit grid, in the layout's order."""
    return [Polygon([(c, SIZE - r) for c, r in corners]) for corners in layout.values()]


def assigned(layout):
    """{index of the MWS: {(column, row) pixels}} from mws.mws_pixels."""
    index, pixel = mws.mws_pixels(placed(layout), UNIT, (SIZE, SIZE))
    out = {i: set() for i in range(len(layout))}
    for i, p in zip(index.tolist(), pixel.tolist()):
        out[i].add((p % SIZE, p // SIZE))
    return out


# Two written examples, the first idea. They hold for watersheds that do not overlap (real MWS do not; see PX7).
@given(layout=S.layouts())
def test_PX1_given_pixels_are_inside(layout):
    """PX1. For an MWS with at least one pixel centre inside, each pixel it is given has its centre inside the polygon."""
    got = assigned(layout)
    for i, corners in enumerate(layout.values()):
        inside, _ = oracle.centre_pixels(corners)
        if inside:
            assert all(oracle.position(corners, c + 0.5, r + 0.5) == "inside" for c, r in got[i])


@given(layout=S.layouts())
def test_PX2_others_are_outside(layout):
    """PX2. For an MWS with at least one pixel centre inside, every other pixel of the grid has its centre outside the polygon (so
    nothing whose centre is inside is left out)."""
    got = assigned(layout)
    for i, corners in enumerate(layout.values()):
        if oracle.centre_pixels(corners)[0]:
            for r in range(SIZE):
                for c in range(SIZE):
                    if (c, r) not in got[i]:
                        assert oracle.position(corners, c + 0.5, r + 0.5) == "outside"


@to_write
@given(layout=S.layouts())
def test_PX3_pixels_unique_and_ordered(layout):
    """PX3. No pixel appears under two MWS (and none twice under one).
    Also covered here (by the exact comparison or a pinned example):
    - A rectangle with edges a quarter pixel from the centres has (number of centres across) x (number down) pixels: floor/ceil of its edges. This is the 'area' of the MWS in pixels; area_km2 stays that area in the equal-area grid.
    - Shuffle the polygons (disjoint ones): each MWS has the same pixels as before.
    - 0 <= pixel < rows x columns, int64; mws indexes are int32 in 0..n-1.
    """


@to_write
@given(layout=S.layouts())
def test_PX4_thin_mws_takes_touched(layout):
    """PX4. If oracle.centre_pixels(polygon) is empty: its pixels are exactly oracle.touched_pixels(polygon), and there is at least one
    (unless the polygon is off the grid). An MWS with a centre inside takes only those and not the touched ones."""


@to_write
@given(pair=S.overlapping_pair())
def test_PX7_overlap_later_wins(pair):
    """PX7. Finding: the polygons are drawn in order and the later one wins. Checked in a trial (a 9x9 block and a second shifted by 3):
    the first keeps 45 pixels, the second 81, in either order of calling. Where the later polygon swallows all of the earlier one's
    centres (a small one inside a big one), the earlier one gets nothing from the centre rule, falls back to 'every pixel it touches',
    and those pixels are also the later one's: a pixel in two MWS. Pin as a finding, or ask whether MWS can overlap."""


@to_write
def test_PX8_empty_or_off_grid():
    """PX8. An empty geometry and a polygon outside the grid: no pixels, the other MWS are unaffected, and their indexes stay those of
    the list (the MWS index is the position in geoms)."""


@to_write
@settings(max_examples=10, deadline=None)
@given(layout=S.layouts())
def test_PX10_lonlat_polygons(layout):
    """PX10. With world.py: put_watersheds(layout) (lon/lat in the file, projected to the sinusoidal grid by build_pixels) gives the same
    pixels as the pure test above (Watersheds.col, .row, .mws). Checks the projection round trip."""


@to_write
@given(layout=S.layouts())
def test_PX12_cell_weights(layout):
    """PX12. With world.py: Watersheds.cell_weights(grid, CHIRPS_TRANSFORM, (4, 4)) row i = world.cell_counts(oracle pixels of MWS i);
    each row sums to the MWS's pixels inside the CHIRPS grid; a pixel outside CHIRPS is not counted (and an MWS wholly outside has an
    empty row, so every rain value of it is missing)."""
