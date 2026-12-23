"""Window totals and the rainfall deviation (primer 2.4).

rainfall.window_totals(weekly) -> (22 windows, ...): window w is the sum of weeks w .. w+3, windows start in weeks 19..40.
rainfall.deviation_pct(total, normal) = (total - normal) / normal * 100, NaN where the normal is not above 0.
Both take arrays (deviation_pct does not accept plain Python numbers).
Start from: S.window_pairs() gives (total, normal); S.weekly_years() gives (weekly, normal) for 52 weeks.
"""
import numpy as np
import pytest
from hypothesis import given, strategies as st

from computing.drought.local import rainfall as rf
from computing.drought.local.properties.dryness import oracle, strategies as S
from computing.drought.local.properties.scaffold import to_write


@to_write
@given(case=S.weekly_years())
def test_DV1_a_window_total_is_the_sum_of_its_four_weeks(case):
    """DV1. For each start week w in rf.WINDOW_STARTS: total = weekly[w-1 : w+3].sum(). 22 windows, the first covering
    weeks 19-22 and the last 40-43."""


@to_write
@given(case=S.weekly_years(), later=st.integers(0, 17))
def test_DV2_consecutive_windows_differ_by_the_week_that_enters_and_the_week_that_leaves(case, later):
    """DV2. Windows overlap by three weeks, so total[i+1] - total[i] = week[w+4] - week[w] for the window starting in week w."""


@to_write
@given(case=S.window_pairs())
def test_DV3_the_deviation_is_the_percent_gap_to_the_normal(case):
    """DV3. Where the normal is above 0: (total - normal) / normal * 100 (use pytest.approx); NaN rain gives NaN."""


@to_write
@given(total=st.floats(0, 500))
def test_DV4_there_is_no_deviation_where_the_normal_is_zero_or_below(total):
    """DV4. normal 0 (or negative) gives NaN, never an infinity or a number."""


@to_write
@given(normal=st.floats(0.1, 500))
def test_DV5_rain_equal_to_the_normal_gives_exactly_0_and_no_rain_gives_exactly_minus_100(normal):
    """DV5. deviation(normal, normal) == 0.0 and deviation(0, normal) == -100.0 (exact, not approx)."""


@to_write
@given(totals=st.tuples(st.floats(0, 500), st.floats(0, 500)), normal=st.floats(0.1, 500))
def test_DV6_more_rain_never_gives_a_lower_deviation(totals, normal):
    """DV6. Sorted totals give non-decreasing deviations; and (at one total) a bigger normal never gives a higher deviation."""


@to_write
@given(case=S.window_pairs(), scale=st.sampled_from([0.5, 2.0, 4.0]))
def test_DV7_the_deviation_does_not_depend_on_the_unit_rain_is_measured_in(case, scale):
    """DV7. Scale total and normal by the same factor: the same deviation (approx; keep away from the 40% line)."""


@to_write
@given(case=S.weekly_years(), scale=st.sampled_from([0.5, 2.0, 4.0]))
def test_DV8_window_totals_are_linear_in_the_rain(case, scale):
    """DV8. totals(scale * weekly) = scale * totals(weekly), and totals(a + b) = totals(a) + totals(b)."""


@to_write
@given(deviation=st.floats(-100, 0))
def test_DV9_no_deviation_is_below_minus_100_for_rain_that_cannot_be_negative(deviation):
    """DV9. For total >= 0 and normal > 0 the deviation is >= -100 (rewrite with total and normal as the given values)."""
