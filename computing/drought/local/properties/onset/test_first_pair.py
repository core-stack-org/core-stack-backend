"""Step 5 (primer 2.3), the rain test: `onset.first_pair(area, first_doy, threshold, earliest)` -> (day, source).

Source 1: a pair of days in a row with area rain >= threshold, the second on or after the earliest day -> onset = the second.
Source 2: no rain test (threshold NaN, Ladakh) -> the earliest day.  Source 3: no pair by the last day -> the earliest day.
Start from: S.pair_cases(); reference.onset_pair is the independent oracle. P1 is the equality; it already implies that the result
is the first qualifying pair and that a lower threshold or a later earliest day moves the onset the right way, so those are not
separate properties; P3, P4 and P8 pin the edges and the fallbacks by name.
"""
import math

import numpy as np
import pytest
from hypothesis import given, strategies as st

from computing.drought.local import onset
from computing.drought.local.properties import reference
from computing.drought.local.properties.onset import strategies as S
from computing.drought.local.properties.scaffold import to_write


@to_write
@given(case=S.pair_cases())
def test_P1_matches_the_oracle(case):
    """P1. (day, source) equal reference.onset_pair for every cell."""


@to_write
@given(case=S.pair_cases())
def test_P3_the_threshold_is_inclusive(case):
    """P3. Area rain exactly equal to the threshold counts as wet."""


@to_write
@given(case=S.pair_cases())
def test_P4_the_two_fallbacks_give_the_earliest_day(case):
    """P4. Threshold NaN -> source 2 and day = the (clipped) earliest day, even where a wet pair exists. Threshold set and no
    wet pair from the start day on -> source 3 and day = the earliest day."""


@to_write
@given(case=S.pair_cases())
def test_P8_onset_is_in_the_days_read_and_after_earliest(case):
    """P8. first_doy + 1 <= day <= last day read; day >= ceil(earliest) unless earliest is after the last day, when the
    code clips it to the last day (31 August): onset EARLIER than the earliest day. Unreachable with real Kerala dates."""
