"""The two stages end to end, on a tiny world: moisture.run and vegetation.run (primer 2.5, 2.6).

Both read the India mask, cut the region into blocks, call block_mai / block_window_max for each in a process pool and write
the season's file, skipping what is already there. The block functions are tested in test_block_files.py (BW1, BM1); these two
check what only run() does: the region being a part of the grid (world.REGION starts at row 1, column 1 of the 5 x 5 grid, so
region.row_off and region.col_off count), the mask, and which files are made again. Expected values are those of the block
function on the whole grid, cut to the region. workers=1.
"""
import numpy as np
import rasterio
from rasterio.windows import transform as window_transform

from computing.drought.local import moisture, vegetation
from computing.drought.local.properties.vegetation_moisture.test_block_files import season_composites, year_composites
from computing.drought.local.properties.vegetation_moisture.world import COLS, REGION, ROWS, TRANSFORM, WINDOW, modis_world
from computing.drought.local.store import INT16_NODATA, write_stack

CUT = (slice(None), slice(1, 3), slice(1, 4))               # REGION inside the whole grid
MASK = np.ones((ROWS, COLS), dtype=np.uint8)
MASK[0, 0] = 0                                              # outside the region
MASK[2, 2] = 0                                              # inside the region: no data there


def bands_of(path):
    with rasterio.open(path) as src:
        return src.read().astype(np.int64), list(src.descriptions), src.transform


def test_MR1_moisture_run_on_a_tiny_world():
    """MR1. Put the ET and PET composites of one season for every window, a mask with two pixels outside and a region inside
    the grid. moisture.run(paths, [season], region, workers=1) returns [season] and writes mai_<season>.tif: the 66 bands equal
    those of block_mai for the pixels of the region, -32768 outside the mask, and the file has the region's transform. A second
    run returns [] (is_current). A file that has no et_wNN and pet_wNN bands (made before the window ET and PET were kept) is
    not current: run writes it again."""
    season = 2020
    ramp = 3 * np.arange(ROWS * COLS).reshape(ROWS, COLS)
    with modis_world() as w:
        w.put_mask(MASK)
        for start in season_composites(season):
            w.put_flux(start, et=40 + ramp, pet=80 + ramp)
        want = moisture.block_mai(w.paths, season, WINDOW).astype(np.int64)[CUT]
        want[:, MASK[CUT[1:]] == 0] = INT16_NODATA
        assert moisture.run(w.paths, [season], REGION, workers=1) == [season]
        path = moisture.mai_file(w.paths, season)
        data, names, transform = bands_of(path)
        assert names == moisture.MAI_NAMES + moisture.ET_NAMES + moisture.PET_NAMES
        assert transform == window_transform(REGION, TRANSFORM) and (data == want).all()
        assert moisture.is_current(w.paths, season) and moisture.run(w.paths, [season], REGION, workers=1) == []
        write_stack(path, data[:len(moisture.MAI_NAMES)], transform, "EPSG:4326", moisture.MAI_NAMES, INT16_NODATA)   # an old file
        assert not moisture.is_current(w.paths, season)
        assert moisture.run(w.paths, [season], REGION, workers=1) == [season]
        assert (bands_of(path)[0] == want).all() and not moisture.run(w.paths, [], REGION, workers=1)


def test_VR1_vegetation_run_on_a_tiny_world():
    """VR1. A marker window-max file for 2000 (the first history year, in the region's shape), the composites of seasons 2001 and
    2002, the same kind of world as MR1. vegetation.run(paths, [2001, 2002], region, workers=1) returns both seasons and makes
    window_max/2001.tif and 2002.tif (the block values in the region, -32768 outside the mask, the region's transform) and
    vci_2001.tif and vci_2002.tif with vci_wNN and cloud_fallback_wNN: the VCI of a pixel is missing, 100 or 0 when its NDVI is
    equal to, above or below the marker, with the history 2000 .. season. The marker for 2000 is not made again, and no file is made
    for 2003 (a year after the last season). A second run returns []."""
    seasons = [2001, 2002]
    nir = np.tile([1000, 3000, 9000, 1000, 3000], (ROWS, 1))       # NDVI x 10000 of a pixel: 0, 5000 or 8000 (red = swir = 1000)
    with modis_world() as w:
        w.put_mask(MASK)
        w.put_window_max(2000, ndvi=5000, ndwi=5000, shape=(2, 3))                       # a marker: not made again
        for season in seasons:
            for start in year_composites(season):
                w.put_reflectance(start, red=1000, nir=nir, swir=1000, state=0)
        want = vegetation.block_window_max(w.paths, 2001, WINDOW).astype(np.int64)[CUT]
        want[:, MASK[CUT[1:]] == 0] = INT16_NODATA
        assert vegetation.run(w.paths, seasons, REGION, workers=1) == seasons
        for season in seasons:
            data, names, transform = bands_of(vegetation.window_max_file(w.paths, season))
            assert names == vegetation.window_max_names() and transform == window_transform(REGION, TRANSFORM)
            assert (data == want).all(), season
        assert not vegetation.window_max_file(w.paths, 2003).is_file()                    # nothing after the last season
        assert (bands_of(vegetation.window_max_file(w.paths, 2000))[0][::3] == 5000).all()           # the marker survived
        # The season's value is equal to the marker, above it or below it, so its VCI is missing, 100 or 0 (history 2000 .. season).
        expected = np.array([[INT16_NODATA, 100, 0], [INT16_NODATA, INT16_NODATA, 0]])
        for season in seasons:
            vci, vci_names, _ = bands_of(vegetation.vci_file(w.paths, season))
            assert vci_names[:2] == ["vci_w19", "cloud_fallback_w19"] and len(vci_names) == 2 * len(vegetation.WINDOW_STARTS)
            for i in range(len(vegetation.WINDOW_STARTS)):
                assert (vci[2 * i] == expected).all() and (vci[2 * i + 1] == 0).all(), (season, i)
        assert vegetation.run(w.paths, seasons, REGION, workers=1) == []
