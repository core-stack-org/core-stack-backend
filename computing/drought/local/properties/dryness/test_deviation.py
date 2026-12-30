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


@given(case=S.weekly_years())
def test_DV1_a_window_total_is_the_sum_of_its_four_weeks(case):
    """DV1. For each start week w in rf.WINDOW_STARTS: total = weekly[w-1 : w+3].sum(). 22 windows, the first covering
    weeks 19-22 and the last 40-43."""
    weekly, _ = case
    totals = rf.window_totals(weekly)
    assert totals.shape == (22, 2) and (rf.WINDOW_STARTS[0], rf.WINDOW_STARTS[-1]) == (19, 40)
    for i, w in enumerate(rf.WINDOW_STARTS):
        assert totals[i].tolist() == [sum(weekly[w - 1 + k, c] for k in range(4)) for c in range(2)]


@given(case=S.weekly_years(), later=st.integers(0, 20))
def test_DV2_windows_differ_by_one_week_in_one_week_out(case, later):
    """DV2. Windows overlap by three weeks, so total[i+1] - total[i] = week[w+4] - week[w] for the window starting in week w."""
    weekly, _ = case
    totals = rf.window_totals(weekly)
    w = rf.WINDOW_STARTS[later]
    assert (totals[later + 1] - totals[later]).tolist() == (weekly[w + 3] - weekly[w - 1]).tolist()      # weeks w + 4 and w, 1-based


@given(case=S.window_pairs())
def test_DV3_the_deviation_is_the_percent_gap_to_the_normal(case):
    """DV3. Where the normal is above 0: (total - normal) / normal * 100 (use pytest.approx); NaN rain gives NaN."""
    total, normal = case
    got = rf.deviation_pct(total, normal)
    for g, t, n in zip(got, total, normal):
        exact = oracle.deviation(float(t), float(n))
        if exact is None:
            assert np.isnan(g)
        else:
            assert g == pytest.approx(float(exact), abs=1e-9)


@given(total=st.floats(0, 500), normal=st.sampled_from([0.0, -1.0, -250.0]))
def test_DV4_no_deviation_without_a_normal(total, normal):
    """DV4. normal 0 (or negative) gives NaN, never an infinity or a number."""
    assert np.isnan(rf.deviation_pct(np.array([total]), np.array([normal]))).all()


@given(normal=st.floats(0.1, 500))
def test_DV5_deviation_is_exactly_0_and_minus_100(normal):
    """DV5. deviation(normal, normal) == 0.0 and deviation(0, normal) == -100.0 (exact, not approx)."""
    assert rf.deviation_pct(np.array([normal]), np.array([normal])).tolist() == [0.0]
    assert rf.deviation_pct(np.array([0.0]), np.array([normal])).tolist() == [-100.0]


@given(totals=st.tuples(st.floats(0, 500), st.floats(0, 500)), normal=st.floats(0.1, 500), bigger=st.floats(0, 500))
def test_DV6_more_rain_never_gives_a_lower_deviation(totals, normal, bigger):
    """DV6. Sorted totals give non-decreasing deviations; and (at one total) a bigger normal never gives a higher deviation."""
    low, high = sorted(totals)
    dev = lambda t, n: rf.deviation_pct(np.array([t]), np.array([n]))[0]
    assert dev(low, normal) <= dev(high, normal)
    assert dev(low, normal + bigger) <= dev(low, normal) + 1e-9


@given(case=S.window_pairs(), scale=st.sampled_from([0.5, 2.0, 4.0]))
def test_DV7_deviation_ignores_the_unit_of_rain(case, scale):
    """DV7. Scale total and normal by the same factor: the same deviation (approx; keep away from the 40% line)."""
    total, normal = case
    np.testing.assert_allclose(rf.deviation_pct(total * scale, normal * scale), rf.deviation_pct(total, normal), rtol=1e-12, equal_nan=True)


@given(case=S.weekly_years(), scale=st.sampled_from([0.5, 2.0, 4.0]))
def test_DV8_window_totals_are_linear_in_the_rain(case, scale):
    """DV8. totals(scale * weekly) = scale * totals(weekly), and totals(a + b) = totals(a) + totals(b)."""
    a, b = case
    assert rf.window_totals(scale * a).tolist() == (scale * rf.window_totals(a)).tolist()
    assert rf.window_totals(a + b).tolist() == (rf.window_totals(a) + rf.window_totals(b)).tolist()


@given(total=st.floats(0, 500), normal=st.floats(0.1, 500))
def test_DV9_deviation_is_at_least_minus_100(total, normal):
    """DV9. For total >= 0 and normal > 0 the deviation is >= -100 (rewrite with total and normal as the given values)."""
    assert rf.deviation_pct(np.array([total]), np.array([normal]))[0] >= -100
