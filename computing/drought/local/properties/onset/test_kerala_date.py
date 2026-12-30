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


def outcome(fn, rain, days):
    """The Kerala date as a day of year, or None where the code raises ValueError (no date)."""
    try:
        return fn(rain, days)
    except ValueError:
        return None


@given(case=S.station_rain())
def test_K1_matches_the_oracle(case):
    """K1. The Kerala date is the same as the oracle's, or both find none."""
    _, days, rain = case
    assert outcome(onset.kerala_date, rain, days) == outcome(reference.kerala_date, rain, days)


@given(year=S.YEARS, stations=st.integers(0, 12), amount=st.sampled_from([14.99, 15.0, 15.01]))
def test_K2_the_limits_are_inclusive(year, stations, amount):
    """K2. Two wet days at `stations` stations: exactly 15.0 mm counts, 14.99 does not; exactly 6 stations count, 5 do not."""
    days = onset.onset_days(year)
    rain = np.zeros((len(days), 12))
    second = days.index(dt.date(year, 5, 26))
    rain[second - 1:second + 1, :stations] = amount
    expected = days[second].timetuple().tm_yday if amount >= 15.0 and stations >= 6 else None
    assert outcome(onset.kerala_date, rain, days) == expected


@given(year=S.YEARS)
def test_K3_only_the_second_day_is_tested_against_22_may(year):
    """K3. A wet 21 May followed by a wet 22 May gives 22 May; wet days that end on 21 May give nothing."""
    days = onset.onset_days(year)

    def wet(*dates):
        rain = np.zeros((len(days), 12))
        for d in dates:
            rain[days.index(d)] = 20.0
        return rain

    may = lambda day: dt.date(year, 5, day)
    assert outcome(onset.kerala_date, wet(may(21), may(22)), days) == may(22).timetuple().tm_yday
    assert outcome(onset.kerala_date, wet(may(20), may(21)), days) is None
    assert outcome(onset.kerala_date, wet(may(22), may(23)), days) == may(23).timetuple().tm_yday


@given(case=S.station_rain(), order=st.randoms(use_true_random=False))
def test_K6_order_and_missing_readings_change_nothing(case, order):
    """K6. Permute the 12 station columns: the same date. Replace every NaN reading by 0: the same date (a missing reading
    counts as a dry day)."""
    _, days, rain = case
    want = outcome(onset.kerala_date, rain, days)
    columns = list(range(12))
    order.shuffle(columns)
    assert outcome(onset.kerala_date, rain[:, columns], days) == want
    assert outcome(onset.kerala_date, np.nan_to_num(rain), days) == want


@given(year=S.YEARS, offset=st.integers(0, 1))
def test_K8_no_qualifying_pair_by_31_august_is_an_error(year, offset):
    """K8. All-dry stations raise ValueError, and so do wet days that never come two in a row. season_onset does not catch it,
    so one season with no Kerala date stops the whole run: a question for the maintainers (this is also the end-to-end case,
    so there is no separate season test)."""
    days = onset.onset_days(year)
    rain = np.zeros((len(days), 12))
    with pytest.raises(ValueError):
        onset.kerala_date(rain, days)
    rain[offset::2] = 20.0                                       # every other day is wet: never two in a row
    with pytest.raises(ValueError):
        onset.kerala_date(rain, days)
