"""The file-reading blocks, on the tiny MODIS world (world.py).

vegetation.block_window_max(paths, year, window) -> (66, rows, cols) int16: for each of the 22 windows, NDVI x 10000, NDWI x
10000 and the cloud-fallback flag (in that order), or -32768 / -32768 / 0 where the window has no composite.
moisture.block_mai(paths, season, window) -> (66, rows, cols) int16: the 22 MAI bands (%), then the 22 window ET bands, then
the 22 window PET bands (0.1 mm); -32768 where the window is missing.
Build a world with modis_world(); put the composites a window needs (weeks.vci_composites / weeks.mai_weights of
weeks.window_dates(year, week)); a composite you do not put is a missing file. Neighbouring windows OVERLAP, so they share
composites. Which composites a window uses (at least 4 days inside it, and each one's share of days) is tested in the
calendar folder (weeks.vci_composites, weeks.mai_weights); here the expected bands take that choice from weeks. Each test
writes small files: use settings(max_examples=15, deadline=None).
"""
from hypothesis import given, settings, strategies as st

from computing.drought.local import moisture, vegetation, weeks
from computing.drought.local.properties.scaffold import to_write
from computing.drought.local.properties.vegetation_moisture import oracle, strategies as S
from computing.drought.local.properties.vegetation_moisture.world import COLS, ROWS, WINDOW, modis_world

FEW = settings(max_examples=15, deadline=None)


@to_write
@FEW
@given(year=S.SEASON_YEARS, data=st.data())
def test_BW1_window_max_bands_match_the_oracle(year, data):
    """BW1. For each composite of the year (the union of weeks.vci_composites over the 22 windows), draw per band (b01, b02,
    b06, state) whether the file is there, and per pixel the reflectance (red, NIR, SWIR) and the state (clear and not clear).
    Put the files, run block_window_max(paths, year, WINDOW) and compare all 66 bands with oracle values: per window, over its
    composites that have all four files, NDVI = nd(nir, red) and NDWI = nd(nir, swir) through oracle.window_max with
    oracle.is_clear, stored as the oracle's whole number x 10000, and the fallback flag as 0 or 1; -32768, -32768 and 0 for a
    window with no complete composite. This one comparison covers: NDVI from NIR and red, NDWI from NIR and SWIR (a swapped band
    flips the sign); a composite missing a band is skipped and the window uses the rest (unlike MAI, where one missing composite
    blanks the window); a window without any composite is no data with no fallback; the flag is 1 exactly when no composite is
    clear (states 1, 2, 4, 1024), and the value is then the highest of all. Then remove test_block_window_max_on_the_tiny_world
    from test_scaffold.py, which this replaces."""


@to_write
@FEW
@given(season=S.SEASON_YEARS, data=st.data())
def test_BM1_mai_bands_match_the_oracle(season, data):
    """BM1. For each composite of the season (the keys of weeks.mai_weights over the 22 windows), draw whether its ET and PET
    files are there, and per pixel the raw ET and PET (including coded and negative values). Put the files, run
    block_mai(paths, season, WINDOW) and compare all 66 bands with oracle values: band i = round(MAI), band 22 + i = window ET
    x 10 and band 44 + i = window PET x 10 (0.1 mm), for window index i, through oracle.mai and the weeks.mai_weights shares;
    -32768 where the oracle gives NaN. This one comparison covers: the order of the three groups of bands; a window whose
    composites are all missing is no data in all three groups; one missing composite blanks the whole window while a neighbour
    that does not share it is unaffected; a composite that only partly overlaps counts by its share of days. Then remove
    test_block_mai_on_the_tiny_world from test_scaffold.py, which this replaces."""
