"""Step 2 (primer 2.3): the latitude limit. `onset.latitude_limit(kerala, lat, speed)`.

limit = Kerala date + max(0, latitude - 10) / speed
"""
import numpy as np
import pytest
from hypothesis import given, strategies as st

from computing.drought.local import onset
from computing.drought.local.properties.onset import oracle, strategies as S
from computing.drought.local.properties.scaffold import to_write


# A written example, to set the pattern: compare with the oracle, and state the identity the formula implies.
@given(kerala=S.KERALA_DATES, lat=S.LATITUDES, speed=S.SPEEDS)
def test_L1_limit_is_kerala_plus_travel_time(kerala, lat, speed):
    """L1. limit - Kerala date = max(0, latitude - 10) / speed exactly; so it is zero at or south of 10 N."""
    got = float(onset.latitude_limit(kerala, np.float64(lat), np.float64(speed)))
    assert got == pytest.approx(oracle.latitude_limit(kerala, lat, speed))
    assert got >= kerala
    if lat <= 10:
        assert got == kerala
