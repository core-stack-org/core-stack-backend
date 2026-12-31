"""Checks that the scaffolding itself works, so a failing property test points at the code and not at the helpers.
These run (they are not marked to_write)."""
import math

import numpy as np
from hypothesis import given, settings

from computing.drought.local.properties.vegetation_moisture import oracle, strategies as S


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
