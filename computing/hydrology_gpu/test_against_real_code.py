"""Tests that run the REAL curve-number and runoff code (algorithms/runoff.py) and compare its numbers with the
plain-NumPy reference (reference.py).

What passing means: the real arithmetic, its lookup table, its clipping rules and the wiring between its steps agree
with the reference, which was written from the primer, not from the code.

What it does NOT show:
  * that the GPU gives the same numbers as the NumPy stand-in these tests run on (see conftest.py): same formulas,
    but cupy and NumPy can differ in the last digits. Run this file on a GPU machine once to check.
  * anything about the parts that cannot run here: the CUDA kernel, and the per-watershed averaging, which calls
    `.get()` on results (see conftest.py).
  * that the INPUTS are right: for instance, the primer's open question about the terrain file used as slope is about
    what is passed in, not about this arithmetic.

The real code works in float32 and the reference in float64, hence the tolerances below.
"""
import logging
from types import SimpleNamespace

import numpy as np
import pytest
from hypothesis import given, strategies as st

from computing.hydrology_gpu import reference, utils as hydro_utils
from computing.hydrology_gpu.algorithms.runoff import LegacyCodes, Runoff
from computing.hydrology_gpu.conftest import as_numpy, to_device
from computing.hydrology_gpu.strategies import grid_of, rain_and_retentions, soil_lulc_slope

CLOSE = dict(rtol=1e-4, atol=1e-3)     # float32 against float64; atol matters where a value is near 0 mm


@pytest.fixture(scope="module")
def runoff_algo():
    """A real `Runoff` object. Its base class reads `utils.tif_handler.logger`, so give it one that only has a logger.

    Module-scoped because Hypothesis runs a test many times against one fixture; this one holds no state that a
    test changes.
    """
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(hydro_utils, "tif_handler", SimpleNamespace(logger=logging.getLogger("hydrology-test")))
        yield Runoff()


# ----------------------------------------------------------------------------------------------------
# Step B1: from soil, land cover and slope to the three retentions
# ----------------------------------------------------------------------------------------------------

def test_the_lookup_table_matches_the_reference_entry_by_entry():
    """Every (soil group, land cover class) pair, in one go: no randomness needed for a 5 x 8 table."""
    soil, lulc = np.meshgrid(np.arange(5), np.arange(8), indexing="ij")
    real = as_numpy(LegacyCodes.compute_cn2(to_device(soil), to_device(lulc)))
    assert np.array_equal(real, reference.normal_curve_number(soil, lulc))


@given(
    soil=grid_of(np.int32, st.integers(min_value=-3, max_value=20)),
    lulc=grid_of(np.int32, st.integers(min_value=-3, max_value=20), shape=(1, 1)),
)
def test_out_of_range_codes_are_clipped_the_same_way(soil, lulc):
    """Codes outside the table are clipped, not rejected: soil 0 (no data) and the dual groups 11-14 count as D, any other
    soil code is clipped into 1-4 and any land-cover code into 0-7 (DECISION D2 in reference.py).

    `lulc` is 1 x 1 and `soil` is a full grid: NumPy broadcasting makes one land-cover code meet every soil code.
    """
    real = as_numpy(LegacyCodes.compute_cn2(to_device(soil), to_device(lulc)))
    assert np.array_equal(real, reference.normal_curve_number(soil, lulc))


@given(rasters=soil_lulc_slope())
def test_the_three_retentions_match_the_reference(runoff_algo, rasters):
    soil, lulc, slope = rasters
    s_dry, s_normal, s_wet = (
        as_numpy(a) for a in runoff_algo.compute_sr_and_CNs(to_device(soil), to_device(lulc), to_device(slope))
    )
    expected = reference.retentions(soil, lulc, slope)

    for real, want in zip((s_dry, s_normal, s_wet), expected):
        assert real.shape == soil.shape
        assert np.allclose(real, want, **CLOSE)


# ----------------------------------------------------------------------------------------------------
# Step B2: from rain and retention to runoff
# ----------------------------------------------------------------------------------------------------

def real_runoff(p, p5, s_dry, s_normal, s_wet):
    """The real code's runoff for NumPy inputs: moves them to the device, runs the runoff formula as `Runoff.main`
    does, and brings the result back as plain NumPy."""
    p, p5, s_dry, s_normal, s_wet = (to_device(a) for a in (p, p5, s_dry, s_normal, s_wet))
    return as_numpy(LegacyCodes.calculate_runoff_cupy(p, p5, s_dry, s_normal, s_wet))


@given(rasters=rain_and_retentions())
def test_runoff_matches_the_reference(rasters):
    p, p5, s_dry, s_normal, s_wet = rasters
    real = real_runoff(p, p5, s_dry, s_normal, s_wet)

    assert np.allclose(real, reference.runoff_depth(p, p5, s_dry, s_normal, s_wet), **CLOSE)


@given(
    rasters=rain_and_retentions(),
    where=st.data(),
)
def test_a_missing_value_in_any_input_gives_a_missing_runoff_at_that_pixel(rasters, where):
    """NaN in any one input pixel turns that output pixel into NaN, and no other pixel."""
    p, p5, s_dry, s_normal, s_wet = (a.copy() for a in rasters)
    inputs = [p, p5, s_dry, s_normal, s_wet]
    which = where.draw(st.integers(min_value=0, max_value=4))
    row = where.draw(st.integers(min_value=0, max_value=p.shape[0] - 1))
    col = where.draw(st.integers(min_value=0, max_value=p.shape[1] - 1))
    inputs[which][row, col] = np.nan
    p, p5, s_dry, s_normal, s_wet = inputs
    real = real_runoff(p, p5, s_dry, s_normal, s_wet)

    expected_missing = np.zeros(p.shape, dtype=bool)
    expected_missing[row, col] = True
    assert np.array_equal(np.isnan(real), expected_missing)


# ----------------------------------------------------------------------------------------------------
# The whole of step B1 then B2 on one pixel: the worked example from the primer
# ----------------------------------------------------------------------------------------------------

def test_the_primer_worked_example_comes_out_at_9_3_mm(runoff_algo):
    """A crop pixel (Dynamic World class 4) on soil group B (2) with a 5% slope, 50 mm of rain today and 45 mm in
    the five days before: normal ground (S = 84.7 mm) and 9.29 mm of runoff.

    This pins the formula, DECISION D1 in reference.py: the standard SCS-CN form. The code gave 11.8 mm before
    upstream's "local-runoff-3.0", which used the Mishra-Singh form with a P + Ia denominator, and the hydrology
    primer still says 11.8 mm. If the formula is changed on purpose, change this test and the primer with it.
    """
    soil, lulc, slope = np.array([[2]]), np.array([[4]]), np.array([[0.05]], dtype=np.float32)
    s_dry, s_normal, s_wet = (
        as_numpy(a) for a in runoff_algo.compute_sr_and_CNs(to_device(soil), to_device(lulc), to_device(slope))
    )
    p = np.array([[50.0]], dtype=np.float32)
    p5 = np.array([[45.0]], dtype=np.float32)
    real = real_runoff(p, p5, s_dry, s_normal, s_wet)

    assert s_normal[0, 0] == pytest.approx(84.7, abs=0.05)
    assert real[0, 0] == pytest.approx(9.29, abs=0.01)
