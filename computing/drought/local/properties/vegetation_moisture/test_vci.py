"""VCI: a value placed between the lowest and highest of its own history (primer 2.5).

vegetation.vci(value, history) = (value - lowest) / (highest - lowest) x 100 over history (years, ...), NaN-aware, clipped to
0..100, NaN where there is no spread or the value is missing. The history is 2000 .. the season, INCLUDING the season itself.
vegetation.season_vci(paths, season, region) runs it for NDVI and NDWI and keeps the lower of the two (file based: world.py).
Start from: S.vci_cases() gives (value (pixels,), history (years, pixels)) with the season as the last row; oracle.vci,
oracle.season_vci.

Not tests: season_vci reads a window-maximum file for every year from 2000, and a missing year file makes it raise (a rasterio
error) and not skip the year. ensure_window_max writes the files first, so this only matters if season_vci is called alone.
"""
import numpy as np
import pytest
from hypothesis import given, strategies as st

from computing.drought.local import vegetation
from computing.drought.local.properties.scaffold import to_write
from computing.drought.local.properties.vegetation_moisture import oracle, strategies as S
from computing.drought.local.properties.vegetation_moisture.world import COLS, ROWS, WINDOW, modis_world


@given(case=st.one_of(S.vci_cases(), S.vci_cases(spread=False)),
       holes=st.sets(st.tuples(st.integers(0, 11), st.integers(0, 2)), max_size=6), missing=st.booleans())
def test_VC1_vci_matches_the_oracle(case, holes, missing):
    """VC1. Per pixel: vegetation.vci(value, history) equals oracle.vci (approx 1e-3: float32), with and without a spread in the
    history. The exact comparison also gives: results lie in 0..100 even for a value outside its history; the lowest value ever
    seen scores 0 and the highest 100; a greener value never scores lower; replacing value and history by gain * x + shift gives
    the same VCI; years with no value are left out of the lowest and the highest; the season's own value is in its history, so
    the clip never acts on it (unlike the rain normal, which leaves the season out)."""
    value, history = case[0].copy(), case[1].copy()
    for year, pixel in holes:                                     # years with no value, in the history only
        if year < history.shape[0] and pixel < history.shape[1]:
            history[year, pixel] = np.nan
    if missing:
        value[0] = np.nan
    got = vegetation.vci(value, history)
    for p in range(value.shape[0]):
        want = oracle.vci(float(value[p]), [float(h) for h in history[:, p]])
        assert (np.isnan(got[p]) and np.isnan(want)) or float(got[p]) == pytest.approx(want, abs=1e-3), p


def test_VC2_nan_cases_and_exact_examples():
    """VC2. Pinned: a history of one repeated value gives NaN (not 0, not 100, not a division error); a NaN value gives NaN for
    every pixel; a pixel whose whole history is NaN gives NaN; appending all-NaN years to a history does not change a VCI."""
    history = np.array([[0.0], [0.25], [0.5], [1.0]], dtype=np.float32)
    nan_years = np.full((3, 1), np.nan, dtype=np.float32)
    assert np.isnan(vegetation.vci(np.float32([0.5]), np.full((5, 1), 0.5, np.float32))).all()          # never changed
    assert np.isnan(vegetation.vci(np.float32([0.75]), np.full((5, 1), 0.5, np.float32))).all()         # whatever the value
    assert np.isnan(vegetation.vci(np.float32([np.nan]), history)).all()
    assert np.isnan(vegetation.vci(np.float32([0.5]), nan_years)).all()
    assert vegetation.vci(np.float32([0.5]), np.vstack([history, nan_years])).tolist() == [50.0]
    assert vegetation.vci(np.float32([0.5]), history).tolist() == [50.0]
    assert vegetation.vci(np.float32([2.0]), history).tolist() == [100.0]                                # kept within 0..100
    assert vegetation.vci(np.float32([-1.0]), history).tolist() == [0.0]


@to_write
@given(season=st.integers(2001, 2005), data=st.data())
def test_SV1_season_vci_matches_the_oracle(season, data):
    """SV1. With modis_world(): put_mask(), then put_window_max(year, ndvi=..., ndwi=...) for every year 2000 .. season + 1
    (values drawn per pixel, including -32768, the missing code), run vegetation.season_vci(paths, season, WINDOW) and read
    vci_wNN and cloud_fallback_wNN with store.read_bands. vci_wNN equals oracle.stored_whole_number(oracle.season_vci(...)) per
    pixel, with the history 2000 .. season INCLUDING the season and not the year after it. This one comparison covers: the lower
    of the NDVI and NDWI VCI; the other index's VCI kept where one is missing, -32768 only where both are; the history running
    up to and including the season; a later year not changing an earlier season's VCI; the stored layer being whole numbers
    (int16, -32768 for missing); cloud_fallback_wNN being the season's own flag, with missing as 0. Then remove
    test_season_vci_on_the_tiny_world from test_scaffold.py, which this replaces."""
