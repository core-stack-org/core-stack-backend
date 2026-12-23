"""Step 1 (primer 2.3): the Kerala date. `onset.kerala_date(station_rain, days)` -> day of year, or ValueError.

Start from: S.station_rain() gives (year, days, rain); reference.kerala_date is the independent oracle.
"""
import datetime as dt

import numpy as np
import pytest
from hypothesis import given, strategies as st

from computing.drought.local import onset
from computing.drought.local.properties import reference
from computing.drought.local.properties.onset import strategies as S
from computing.drought.local.properties.scaffold import to_write


@to_write
@given(case=S.station_rain())
def test_K1_matches_the_oracle(case):
    """K1. The Kerala date is the same as the oracle's, or both find none."""


@to_write
@given(year=S.YEARS, stations=st.integers(0, 12), amount=st.sampled_from([14.99, 15.0, 15.01]))
def test_K2_the_limits_are_inclusive(year, stations, amount):
    """K2. Two wet days at `stations` stations: exactly 15.0 mm counts, 14.99 does not; exactly 6 stations count, 5 do not."""


@to_write
@given(year=S.YEARS)
def test_K3_only_the_second_day_is_tested_against_22_may(year):
    """K3. A wet 21 May followed by a wet 22 May gives 22 May; wet days that end on 21 May give nothing."""


@to_write
@given(case=S.station_rain(), order=st.randoms(use_true_random=False))
def test_K6_order_and_missing_readings_change_nothing(case, order):
    """K6. Permute the 12 station columns: the same date. Replace every NaN reading by 0: the same date (a missing reading
    counts as a dry day)."""


@to_write
@given(year=S.YEARS)
def test_K8_no_qualifying_pair_by_31_august_is_an_error(year):
    """K8. All-dry stations raise ValueError. season_onset does not catch it, so one season with no Kerala date stops the whole
    run: a question for the maintainers (this is also the end-to-end case, so there is no separate season test)."""
