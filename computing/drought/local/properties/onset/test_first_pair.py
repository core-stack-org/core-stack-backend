"""Step 5 (primer 2.3), the rain test: `onset.first_pair(area, first_doy, threshold, earliest)` -> (day, source).

Source 1: a pair of days in a row with area rain >= threshold, the second on or after the earliest day -> onset = the second.
Source 2: no rain test (threshold NaN, Ladakh) -> the earliest day.  Source 3: no pair by the last day -> the earliest day.
Start from: S.pair_cases(); reference.onset_pair is the independent oracle. P1 is the equality; it already implies that the result
is the first qualifying pair and that a lower threshold or a later earliest day moves the onset the right way, so those are not
separate properties; P3, P4 and P8 pin the edges and the fallbacks by name.
"""
import math

import numpy as np
from hypothesis import given, strategies as st

from computing.drought.local import onset
from computing.drought.local.properties import reference
from computing.drought.local.properties.onset import strategies as S


def cells(case):
    """The cases of S.pair_cases() cell by cell: (area column, threshold, earliest)."""
    area, first_doy, threshold, earliest = case
    return [(area[:, c].tolist(), float(threshold[c]), float(earliest[c])) for c in range(area.shape[1])]


def clipped_start(earliest, first_doy, n_days):
    """The earliest day as an index into the days read: rounded up, and at least the second day, at most the last."""
    return min(max(math.ceil(earliest) - first_doy, 1), n_days - 1)


@given(case=S.pair_cases())
def test_P1_matches_the_oracle(case):
    """P1. (day, source) equal reference.onset_pair for every cell."""
    area, first_doy, threshold, earliest = case
    day, source = onset.first_pair(area, first_doy, threshold, earliest)
    for c, (column, t, e) in enumerate(cells(case)):
        assert (int(day[c]), int(source[c])) == reference.onset_pair(column, first_doy, t, e)


@given(threshold=st.sampled_from([0.5, 1.0, 2.5, 5.0]), after=st.integers(0, 10), start=st.integers(1, 3), gap=st.integers(0, 2))
def test_P3_the_threshold_is_inclusive(threshold, after, start, gap):
    """P3. Area rain exactly equal to the threshold counts as wet: a pair of days at exactly the threshold gives the second day
    (source 1); one float32 step below the threshold on one of the two days gives no pair (source 3, the earliest day)."""
    first_doy = 130
    second = start + gap + 1                                      # index of the second day of the pair, at or after `start`
    area = np.zeros((second + 1 + after, 1), dtype=np.float32)
    area[second - 1:second + 1] = threshold
    args = (first_doy, np.array([threshold], dtype=np.float32), np.array([float(first_doy + start)]))
    day, source = onset.first_pair(area, *args)
    assert (int(day[0]), int(source[0])) == (first_doy + second, 1)
    area[second] = np.nextafter(np.float32(threshold), np.float32(0))
    day, source = onset.first_pair(area, *args)
    assert (int(day[0]), int(source[0])) == (first_doy + start, 3)


@given(case=S.pair_cases())
def test_P4_the_two_fallbacks_give_the_earliest_day(case):
    """P4. Threshold NaN -> source 2 and day = the (clipped) earliest day, even where a wet pair exists. Threshold set and no
    wet pair from the start day on -> source 3 and day = the earliest day."""
    area, first_doy, threshold, earliest = case
    n_days = area.shape[0]
    day, source = onset.first_pair(area, first_doy, threshold, earliest)
    for c, (column, t, e) in enumerate(cells(case)):
        start = clipped_start(e, first_doy, n_days)
        if math.isnan(t):
            assert (int(day[c]), int(source[c])) == (first_doy + start, 2)
        elif not any(column[i] >= t and column[i - 1] >= t for i in range(start, n_days)):
            assert (int(day[c]), int(source[c])) == (first_doy + start, 3)


@given(case=S.pair_cases())
def test_P8_onset_is_in_the_days_read_and_after_earliest(case):
    """P8. first_doy + 1 <= day <= last day read; day >= ceil(earliest) unless earliest is after the last day, when the
    code clips it to the last day (31 August): onset EARLIER than the earliest day. Unreachable with real Kerala dates."""
    area, first_doy, threshold, earliest = case
    n_days = area.shape[0]
    last = first_doy + n_days - 1
    day, _ = onset.first_pair(area, first_doy, threshold, earliest)
    for c, e in enumerate(earliest.tolist()):
        assert first_doy + 1 <= day[c] <= last
        if math.ceil(e) <= last:
            assert day[c] >= math.ceil(e)
        else:
            assert day[c] == last
