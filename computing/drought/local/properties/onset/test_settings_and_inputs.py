"""The inputs the rule reads: the region table, the state-to-region map and the days read. (The stations are checked in
test_scaffold.py.)"""
import datetime as dt

import numpy as np
import pytest
from hypothesis import given, strategies as st
from rasterio.transform import from_origin

from computing.drought.local import onset, weeks
from computing.drought.local.properties.onset import oracle, strategies as S


def test_S1_the_region_table_is_the_one_in_the_primer():
    """S1. onset.REGIONS == oracle.PRIMER_REGIONS, entry by entry (threshold None for Ladakh only)."""
    assert dict(onset.REGIONS) == dict(oracle.PRIMER_REGIONS)
    assert [code for code, entry in onset.REGIONS.items() if entry[1] is None] == [7]


@given(codes=S.REGION_GRIDS)
def test_S2_settings_follow_the_table_unknown_is_neutral(codes):
    """S2. A known code gets its (threshold, speed, margin); code 0 or any unknown gets (NaN, 1.0, 0.0)."""
    threshold, speed, margin = onset.region_settings(codes)
    for index, code in np.ndenumerate(codes):
        _, mm, v, x = oracle.PRIMER_REGIONS.get(int(code), (None, None, 1.0, 0))
        want = np.nan if mm is None else mm
        assert (threshold[index], speed[index], margin[index]) == pytest.approx((want, v, x), nan_ok=True)


def test_S3_every_state_has_a_region_and_all_are_used():
    """S3. set(STATE_REGION.values()) == set(REGIONS). The keys are upper case without spaces at the ends, because the lookup
    upper-cases and strips each state name before it looks it up. The 20 states the primer gives as examples (oracle.
    PRIMER_STATE_EXAMPLES) are in the region the primer says; the other entries have no independent statement to compare with
    (the primer lists examples, not every state)."""
    assert set(onset.STATE_REGION.values()) == set(onset.REGIONS)
    assert all(state == state.strip().upper() for state in onset.STATE_REGION)
    assert {state: onset.STATE_REGION.get(state) for state in oracle.PRIMER_STATE_EXAMPLES} == oracle.PRIMER_STATE_EXAMPLES


@given(rows=st.integers(1, 30), cols=st.integers(1, 5), north=st.floats(-60, 60), size=st.sampled_from([0.05, 0.1, 0.25]))
def test_S6_row_latitude_falls_going_down(rows, cols, north, size):
    """S6. cell_lat gives each row's centre latitude, north - (row + 1/2) * size: it decreases with the row, is constant along a
    row, and the first row is the top edge less half a cell. (E1 cannot see a shift of part of a cell: the limit moves by a
    fraction of a day and the rounding up hides it.)"""
    lat = onset.cell_lat(from_origin(74.0, north, size, size), (rows, cols))
    assert lat.shape == (rows, cols)
    assert (lat == lat[:, :1]).all()
    np.testing.assert_allclose(lat[:, 0], [north - (row + 0.5) * size for row in range(rows)], atol=1e-9)


@given(year=S.YEARS)
def test_S7_days_read_run_from_week_19_to_31_august(year):
    """S7. onset_days(year)[0] = start of week 19 (7 May), [-1] = 31 August, one day apart, 117 days. (The stub said 117 or
    118: week 19 starts 63 days after 5 March, which is 7 May in leap years as well, so it is always 117.)"""
    days = onset.onset_days(year)
    assert days[0] == dt.date(year, 5, 7) == weeks.week_start(year, 19)
    assert days[-1] == dt.date(year, 8, 31)
    assert len(days) == 117
    assert all((b - a).days == 1 for a, b in zip(days, days[1:]))
