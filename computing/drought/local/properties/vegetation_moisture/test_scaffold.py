"""Checks that the scaffolding itself works, so a failing property test points at the code and not at the helpers.
These run (they are not marked to_write)."""
import math

import numpy as np
import pytest
from hypothesis import given, settings, strategies as st

from computing.drought.local import moisture, vegetation, weeks
from computing.drought.local.properties.vegetation_moisture import oracle, strategies as S
from computing.drought.local.properties.vegetation_moisture.world import COLS, ROWS, WINDOW, modis_world
from computing.drought.local.store import read_bands


# ---- strategies -------------------------------------------------------------------------------------------------------

@given(case=S.image_sets())
def test_image_sets_have_matching_shapes(case):
    values, clear = case
    assert values.shape == clear.shape and values.dtype == np.float32


@given(case=S.vci_cases())
def test_vci_cases_with_spread_have_high_above_low(case):
    value, history = case
    assert (history.max(axis=0) > history.min(axis=0)).all() and value.shape == history.shape[1:]


@given(case=S.composite_sets(allow_missing=True))
def test_composite_sets_line_up(case):
    et, pet, weights = case
    assert len(et) == len(pet) == len(weights) and all((e is None) == (p is None) for e, p in zip(et, pet))


def test_flux_generator_reaches_coded_and_negative():
    seen = set()

    @settings(max_examples=150, database=None)
    @given(case=S.composite_sets(allow_missing=True))
    def draw(case):
        for arr in case[0] + case[1]:
            if arr is None:
                seen.add("missing")
                continue
            for v in arr.tolist():
                seen.add("negative" if v < 0 else "coded" if v > 32700 else "exactly 32700" if v == 32700 else "ordinary")

    draw()
    assert {"missing", "negative", "coded", "exactly 32700", "ordinary"} <= seen


# ---- the oracle -------------------------------------------------------------------------------------------------------

def test_oracle_takes_the_lower_of_two_vcis():
    ndvi, ndwi = [0.0, 0.5, 1.0], [0.0, 0.25, 1.0]
    assert oracle.season_vci(0.5, ndvi, 0.25, ndwi) == 25.0                      # NDVI-VCI 50, NDWI-VCI 25
    assert oracle.season_vci(math.nan, ndvi, 0.25, ndwi) == 25.0
    assert math.isnan(oracle.season_vci(math.nan, ndvi, math.nan, ndwi))


def test_oracle_stores_whole_numbers():
    assert oracle.stored_whole_number(59.6) == 60 and oracle.stored_whole_number(math.nan) == -32768
    assert oracle.stored_whole_number(0.4999, 10000) == 4999 and oracle.stored_whole_number(1e9) == 32767


# ---- the file world ---------------------------------------------------------------------------------------------------

def test_block_mai_on_the_tiny_world():
    season, week = 2020, 25
    first, last = weeks.window_dates(season, week)
    shares = weeks.mai_weights(first, last)
    with modis_world() as w:
        for start in shares:
            w.put_flux(start, et=40, pet=80)
        block = moisture.block_mai(w.paths, season, WINDOW)
    i = moisture.WINDOW_STARTS.index(week)
    n = len(moisture.WINDOW_STARTS)
    assert block.shape == (3 * n, ROWS, COLS) and block.dtype == np.int16
    assert (block[i] == 50).all()                                   # MAI = 40 / 80
    assert (block[n + i] == 140).all() and (block[2 * n + i] == 280).all()      # window ET 14.0 mm, PET 28.0 mm, in 0.1 mm
    assert (block[[j for j in range(n) if j != i]] == -32768).all()


def test_block_window_max_on_the_tiny_world():
    year, week = 2020, 25
    with modis_world() as w:
        for start in weeks.vci_composites(*weeks.window_dates(year, week)):
            w.put_reflectance(start, red=1000, nir=3000, swir=2000, state=0)
        block = vegetation.block_window_max(w.paths, year, WINDOW)
    i = vegetation.WINDOW_STARTS.index(week)
    assert (block[3 * i] == 5000).all() and (block[3 * i + 1] == 2000).all() and (block[3 * i + 2] == 0).all()
    last = vegetation.WINDOW_STARTS.index(40)
    assert (block[3 * last] == -32768).all()                          # a window sharing no composite has no data
    # Neighbouring windows overlap, so they share composites: window 26 here still has values for VCI. (For MAI a window
    # with any composite missing is blank, which is why the MAI check above sees nothing outside window 25.)
    assert not (block[3 * (i + 1)] == -32768).all()


def test_season_vci_on_the_tiny_world():
    season = 2002
    with modis_world() as w:
        w.put_mask()
        for year, ndvi, ndwi in ((2000, 1000, 0), (2001, 5000, 4000), (2002, 3000, 1000)):
            w.put_window_max(year, ndvi=ndvi, ndwi=ndwi)
        vegetation.season_vci(w.paths, season, WINDOW)
        vci = read_bands(vegetation.vci_file(w.paths, season), ["vci_w19"])[0]
    assert (vci == 25).all()                                          # NDVI-VCI 50, NDWI-VCI 25: the lower
