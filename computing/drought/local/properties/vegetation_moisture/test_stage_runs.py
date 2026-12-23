"""The two stages end to end, on a tiny world: moisture.run and vegetation.run (primer 2.5, 2.6).

Both read the India mask, cut the region into blocks, call block_mai / block_window_max for each in a process pool and write
the season's file, skipping what is already there. The block functions are tested in test_block_files.py; these two check what
only run() does: the region being a part of the grid, the mask, and which files are made again. Use workers=1. They need a world
with a mask larger than the region: extend world.py (put_mask with a (rows, cols) array of 0 and 1 and a transform that matches
the grid, and a region Window that starts at row 1, column 1, so region.row_off and region.col_off count).
"""
from computing.drought.local import moisture, vegetation
from computing.drought.local.properties.scaffold import to_write
from computing.drought.local.properties.vegetation_moisture import oracle, strategies as S
from computing.drought.local.properties.vegetation_moisture.world import modis_world


@to_write
def test_MR1_moisture_run_on_a_tiny_world():
    """MR1. Put the ET and PET composites of one season for every window, a mask with two pixels outside and a region inside
    the grid. moisture.run(paths, [season], region, workers=1) returns [season] and writes mai_<season>.tif: the 66 bands equal
    those of block_mai for the pixels of the region, -32768 outside the mask, and the file has the region's transform. A second
    run returns [] (is_current). A file that has no et_wNN and pet_wNN bands (made before the window ET and PET were kept) is
    not current: run writes it again."""


@to_write
def test_VR1_vegetation_run_on_a_tiny_world():
    """VR1. Put the composites of two years (the first history year, 2000, and the season, 2001) and the same kind of world as
    MR1. vegetation.run(paths, [2001], region, workers=1) returns [2001], makes window_max/2000.tif and 2001.tif (block
    values in the region, -32768 outside the mask) and vci_2001.tif with vci_wNN and cloud_fallback_wNN. A second run returns
    [] and an existing window_max file is not made again (give it a marker value and check it survives)."""
