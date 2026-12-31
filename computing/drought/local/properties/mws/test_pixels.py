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
from hypothesis import example, given, settings
from rasterio.transform import Affine, from_origin
from shapely.geometry import Polygon

from computing.drought.local import mws
from computing.drought.local.properties.mws import oracle, strategies as S
from computing.drought.local.properties.mws.world import CHIRPS_TRANSFORM, SIZE, cell_counts, mws_world, rect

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


@given(layout=S.layouts())
def test_PX3_pixels_unique_and_ordered(layout):
    """PX3. No pixel appears under two MWS and none twice under one (the watersheds do not overlap; see PX7); every pixel is on the grid, 0 <= pixel <
    rows x columns, int64, and the MWS index is int32 in 0..n-1, the position in the list. A rectangle with edges a quarter pixel from the pixel
    centres has (centres across) x (centres down) pixels, the floor and ceiling of its edges. Drawing the watersheds in the opposite order gives
    each one the same pixels."""
    index, pixel = mws.mws_pixels(placed(layout), UNIT, (SIZE, SIZE))
    assert index.dtype == np.int32 and pixel.dtype == np.int64
    assert len(np.unique(pixel)) == len(pixel) and ((pixel >= 0) & (pixel < SIZE * SIZE)).all()
    assert (index >= 0).all() and (index < len(layout)).all()
    got = assigned(layout)
    for i, corners in enumerate(layout.values()):
        (left, top), (right, _), (_, bottom) = corners[0], corners[1], corners[2]
        across = sum(1 for c in range(SIZE) if left < c + 0.5 < right)
        down = sum(1 for r in range(SIZE) if top < r + 0.5 < bottom)
        if across * down:
            assert len(got[i]) == across * down
    backwards = dict(reversed(list(layout.items())))
    back = assigned(backwards)
    for position, uid in enumerate(backwards):
        assert back[position] == got[list(layout).index(uid)]


@example(layout={"a": rect(0.75, 0.75, 1.25, 1.25), "b": rect(10.75, 12.75, 11.25, 13.25), "c": rect(22.75, 22.75, 23.25, 23.25)})
@given(layout=S.layouts())
def test_PX4_thin_mws_takes_touched(layout):
    """PX4. An MWS with no pixel centre inside it (oracle.centre_pixels is empty, a watershed thinner than a pixel) is given exactly the pixels its
    polygon touches (oracle.touched_pixels), and there is at least one; one that has a centre inside takes only those pixels and none that it merely touches.
    Pinned: three watersheds a quarter of a pixel wide that straddle a pixel corner, one near each end of the grid (4 pixels each).
    The same pixels come out when the watersheds are moved with a grid whose corner is not at 0, 0 and that is wider than it is high (the flat index uses the width)."""
    got = assigned(layout)
    for i, corners in enumerate(layout.values()):
        inside, _ = oracle.centre_pixels(corners)
        if inside:
            assert got[i] == inside
        else:
            assert got[i] == oracle.touched_pixels(corners) and got[i]
    wide = SIZE + 6                                                   # the same watersheds on a wider grid whose corner is not at 0, 0
    moved = [Polygon([(c + 5, SIZE + 3 - r) for c, r in corners]) for corners in layout.values()]
    index, pixel = mws.mws_pixels(moved, Affine(1, 0, 5, 0, -1, SIZE + 3), (SIZE, wide))
    shifted = {i: set() for i in range(len(layout))}
    for i, p in zip(index.tolist(), pixel.tolist()):
        shifted[i].add((p % wide, p // wide))
    assert shifted == got


@given(pair=S.overlapping_pair())
def test_PX7_overlap_later_wins(pair):
    """PX7. Finding: where two watersheds overlap the polygons are drawn in order and the later one wins the shared pixels. For two 9 x 9 pixel blocks, the
    second shifted by 2 to 5 pixels: in either order of the list the later one keeps all its centre pixels and the earlier one keeps only those that
    are not the later one's (so no pixel is in both); a shift of 3 leaves 45 pixels to the first and 81 to the second. And where the later polygon
    swallows all the earlier one's centres (a small one inside a big one) the earlier one gets nothing from the centre rule and falls back to
    'every pixel it touches', which are also the later one's, so a pixel is then in two MWS. Question for the maintainers: can MWS overlap?"""
    for order in (("first", "second"), ("second", "first")):
        early, late = (pair[name] for name in order)
        got = assigned({name: pair[name] for name in order})
        late_pixels, early_pixels = oracle.centre_pixels(late)[0], oracle.centre_pixels(early)[0]
        assert got[1] == late_pixels and got[0] == early_pixels - late_pixels
    if pair["second"][0][0] - pair["first"][0][0] == 3 and pair["second"][0][1] - pair["first"][0][1] == 3:
        got = assigned(pair)
        assert (len(got[0]), len(got[1])) == (45, 81)
    big = [(0.25, 0.25), (9.75, 0.25), (9.75, 9.75), (0.25, 9.75), (0.25, 0.25)]
    small = [(3.25, 3.25), (3.75, 3.25), (3.75, 3.75), (3.25, 3.75), (3.25, 3.25)]
    got = assigned({"small": small, "big": big})
    assert got[1] == oracle.centre_pixels(big)[0] and got[0] == oracle.touched_pixels(small) and got[0] <= got[1]


@given(layout=S.layouts())
def test_PX8_empty_or_off_grid(layout):
    """PX8. An empty geometry and polygons that lie outside the grid (far beyond it, and just one pixel beyond the right and the bottom edge) get no pixels and no error, the other watersheds are unaffected (each has the
    pixels it has without them), and the MWS index stays the position in the list of geometries."""
    shapes = placed(layout)
    empty, outside = Polygon(), Polygon([(SIZE + 5, 2), (SIZE + 8, 2), (SIZE + 8, 5), (SIZE + 5, 5)])
    beside = Polygon([(SIZE + 1.25, 2), (SIZE + 3.75, 2), (SIZE + 3.75, 5), (SIZE + 1.25, 5)])         # starts one pixel beyond the right edge
    below = Polygon([(2, -4), (5, -4), (5, -1.5), (2, -1.5)])                                         # starts one pixel beyond the bottom edge
    index, pixel = mws.mws_pixels([empty, *shapes, outside, beside, below], UNIT, (SIZE, SIZE))
    assert 0 not in index and not ({len(shapes) + 1, len(shapes) + 2, len(shapes) + 3} & set(index.tolist()))
    got = {i: set() for i in range(len(shapes))}
    for i, p in zip(index.tolist(), pixel.tolist()):
        got[i - 1].add((p % SIZE, p // SIZE))
    assert got == assigned(layout)


@settings(max_examples=10, deadline=None)
@given(layout=S.layouts())
def test_PX10_lonlat_polygons(layout):
    """PX10. put_watersheds(layout) writes the polygons in lon/lat and build_pixels projects them to the sinusoidal grid: the pixels Watersheds holds
    (.col, .row, .mws) are those of the pure test above, the same for every MWS (the projection round trip loses no pixel), and the area
    of each MWS in km2 is its width x height in pixels of 463.3 m (the polygon is a rectangle on the equal-area grid)."""
    with mws_world() as w:
        w.put_watersheds(layout)
        ws = w.watersheds()
    got = {i: set() for i in range(len(layout))}
    for i, c, r in zip(ws.mws.tolist(), ws.col.tolist(), ws.row.tolist()):
        got[i].add((c, r))
    assert got == assigned(layout)
    for i, corners in enumerate(layout.values()):
        assert ws.area_km2[i] == pytest.approx((corners[1][0] - corners[0][0]) * (corners[2][1] - corners[1][1]) * 0.4633127165 ** 2, rel=1e-9)


@settings(max_examples=10, deadline=None)
@given(layout=S.layouts())
def test_PX12_cell_weights(layout):
    """PX12. Watersheds.cell_weights(grid, CHIRPS_TRANSFORM, (4, 4)): row i is world.cell_counts of the pixels of MWS i (the oracle's centre pixels, or
    the touched ones for a thin MWS), so each row adds up to the MWS's pixels, all of which lie inside the CHIRPS grid here; with a CHIRPS grid
    that does not cover the block (far to the east) no pixel is counted and every row is empty; with a grid that starts at the block's corner
    (so the block is in the first row and column of cells, and only the first 0.2 degrees of it are covered) the counts are those of the cells there."""
    with mws_world() as w:
        w.put_watersheds(layout)
        ws = w.watersheds()
        weights = ws.cell_weights(w.grid, CHIRPS_TRANSFORM, (4, 4)).toarray()
        away = ws.cell_weights(w.grid, from_origin(90.0, 20.05, 0.05, 0.05), (4, 4)).toarray()
        corner = ws.cell_weights(w.grid, from_origin(78.0, 20.0, 0.05, 0.05), (4, 4)).toarray()
    for i, corners in enumerate(layout.values()):
        inside = oracle.centre_pixels(corners)[0] or oracle.touched_pixels(corners)
        assert weights[i].tolist() == cell_counts(inside)
        assert weights[i].sum() == len(inside)
    assert not away.any() and away.shape == weights.shape
    for i, corners in enumerate(layout.values()):                    # a grid whose first row and column hold the block (and which cuts it off at the far side)
        inside = oracle.centre_pixels(corners)[0] or oracle.touched_pixels(corners)
        assert corner[i].tolist() == cell_counts(inside, 78.0, 20.0)
