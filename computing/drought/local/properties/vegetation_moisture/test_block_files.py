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
import numpy as np
from hypothesis import given, settings, strategies as st

from computing.drought.local import moisture, vegetation, weeks
from computing.drought.local.properties.vegetation_moisture import oracle, strategies as S
from computing.drought.local.properties.vegetation_moisture.world import COLS, ROWS, WINDOW, modis_world

FEW = settings(max_examples=15, deadline=None)
NODATA = -32768
CLEAR_STATES, OTHER_STATES = [0, 3], [1, 2, 4, 1028, 1024, 65535]


def year_composites(year):
    """The composites any window of the year uses for VCI (weeks.vci_composites), each once, in order."""
    seen = []
    for week in vegetation.WINDOW_STARTS:
        for start in weeks.vci_composites(*weeks.window_dates(year, week)):
            if start not in seen:
                seen.append(start)
    return seen


def season_composites(season):
    """The composites any window of the season uses for MAI (the keys of weeks.mai_weights), each once, in order."""
    seen = []
    for week in moisture.WINDOW_STARTS:
        for start in weeks.mai_weights(*weeks.window_dates(season, week)):
            if start not in seen:
                seen.append(start)
    return seen


@FEW
@given(year=S.SEASON_YEARS, seed=st.integers(0, 2**32 - 1), gaps=st.sampled_from([0.0, 0.2, 0.5]), cloudy=st.sampled_from([0.0, 0.5, 1.0]))
def test_BW1_window_max_bands_match_the_oracle(year, seed, gaps, cloudy):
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
    rng = np.random.default_rng(seed)                       # the arrays are large: Hypothesis draws the seed and the rates
    put = {}
    with modis_world() as w:
        for start in year_composites(year):
            have = rng.random(4) >= gaps                    # the files b01, b02, b06 and state; each can be missing
            bands = [rng.integers(100, 3000, (ROWS, COLS)), rng.integers(100, 6000, (ROWS, COLS)), rng.integers(100, 6000, (ROWS, COLS))]
            for band in bands:
                band[rng.random((ROWS, COLS)) < 0.03] = -28672
            bad = rng.random((ROWS, COLS)) < cloudy
            state = np.where(bad, rng.choice(OTHER_STATES, (ROWS, COLS)), rng.choice(CLEAR_STATES, (ROWS, COLS)))
            w.put_reflectance(start, *(b if h else None for b, h in zip(bands, have[:3])), state=state if have[3] else None)
            put[start] = (*bands, state) if have.all() else None
        block = vegetation.block_window_max(w.paths, year, WINDOW)
    n = len(vegetation.WINDOW_STARTS)
    want = np.zeros((3 * n, ROWS, COLS), dtype=np.int64)
    for i, week in enumerate(vegetation.WINDOW_STARTS):
        members = [put[s] for s in weeks.vci_composites(*weeks.window_dates(year, week)) if put.get(s) is not None]
        for r in range(ROWS):
            for c in range(COLS):
                if not members:
                    want[3 * i:3 * i + 3, r, c] = [NODATA, NODATA, 0]
                    continue
                f32 = np.float32
                clear = [oracle.is_clear(int(m[3][r, c])) for m in members]
                ndvi, fallback = oracle.window_max([oracle.normalized_difference(f32(m[1][r, c]), f32(m[0][r, c])) for m in members], clear)
                ndwi, _ = oracle.window_max([oracle.normalized_difference(f32(m[1][r, c]), f32(m[2][r, c])) for m in members], clear)
                want[3 * i:3 * i + 3, r, c] = [oracle.stored_whole_number(float(ndvi), 10000), oracle.stored_whole_number(float(ndwi), 10000),
                                               int(fallback)]
    assert block.dtype == np.int16 and block.shape == want.shape
    assert (block == want).all(), np.argwhere(block != want)[:3].tolist()


@FEW
@given(season=S.SEASON_YEARS, seed=st.integers(0, 2**32 - 1), gaps=st.sampled_from([0.0, 0.1, 0.3]), special=st.sampled_from([0.0, 0.02]))
def test_BM1_mai_bands_match_the_oracle(season, seed, gaps, special):
    """BM1. For each composite of the season (the keys of weeks.mai_weights over the 22 windows), draw whether its ET and PET
    files are there, and per pixel the raw ET and PET (including coded and negative values). Put the files, run
    block_mai(paths, season, WINDOW) and compare all 66 bands with oracle values: band i = round(MAI), band 22 + i = window ET
    x 10 and band 44 + i = window PET x 10 (0.1 mm), for window index i, through oracle.mai and the weeks.mai_weights shares;
    -32768 where the oracle gives NaN. This one comparison covers: the order of the three groups of bands; a window whose
    composites are all missing is no data in all three groups; one missing composite blanks the whole window while a neighbour
    that does not share it is unaffected; a composite that only partly overlaps counts by its share of days. Then remove
    test_block_mai_on_the_tiny_world from test_scaffold.py, which this replaces."""
    rng = np.random.default_rng(seed)
    put = {}
    with modis_world() as w:
        for start in season_composites(season):
            arrays = []
            for _ in range(2):                              # ET, then PET
                raw = rng.integers(0, 601, (ROWS, COLS))
                raw[rng.random((ROWS, COLS)) < special] = rng.choice([0, 32700, 32701, 32767, -1])
                arrays.append(raw if rng.random() >= gaps else None)
            w.put_flux(start, *arrays)
            put[start] = arrays
        block = moisture.block_mai(w.paths, season, WINDOW)
    n = len(moisture.WINDOW_STARTS)
    want = np.full((3 * n, ROWS, COLS), NODATA, dtype=np.int64)
    for i, week in enumerate(moisture.WINDOW_STARTS):
        shares = weeks.mai_weights(*weeks.window_dates(season, week))
        starts = list(shares)
        if all(put[s][0] is None for s in starts):
            continue                                        # no ET file at all: no data in all three groups
        for r in range(ROWS):
            for c in range(COLS):
                es = [None if put[s][0] is None else int(put[s][0][r, c]) for s in starts]
                ps = [None if put[s][1] is None else int(put[s][1][r, c]) for s in starts]
                weights = [shares[s] for s in starts]
                if np.isnan(oracle.mai(es, ps, weights)):
                    continue
                et_sum = sum(wt * e * 0.1 for wt, e in zip(weights, es))
                pet_sum = sum(wt * p * 0.1 for wt, p in zip(weights, ps))
                want[i, r, c] = oracle.stored_whole_number(et_sum / pet_sum * 100)
                want[n + i, r, c] = oracle.stored_whole_number(et_sum, 10)
                want[2 * n + i, r, c] = oracle.stored_whole_number(pet_sum, 10)
    assert block.dtype == np.int16 and block.shape == want.shape
    assert (block == want).all(), np.argwhere(block != want)[:3].tolist()
