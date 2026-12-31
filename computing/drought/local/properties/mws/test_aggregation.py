"""The building blocks of the aggregation (primer 2.9): group_mean, group_ratio, weighted_median, cell_mean.

mws.group_mean(groups, values, n): the mean of the values of each group 0..n-1, NaN skipped; NaN for a group with no value.
mws.group_ratio(groups, num, den, n): sum of num / sum of den per group over the members that have both; NaN where the sum of den is 0.
mws.weighted_median(groups, values, weights, n): per group the lowest value with at least half of the group's weight at or below it.
mws.cell_mean(weights, values): the mean over each MWS's pixels of values on the CHIRPS grid (bands, rows, cols); weights a sparse
(MWS, cells) matrix of pixels per cell; NaN skipped.
Start from: S.grouped_values() -> (groups, values with NaN, whole-number weights, n); oracle.group_mean / group_ratio / weighted_median
(plain-Python, from reference.py), oracle.cell_mean.
"""
import numpy as np
from hypothesis import given, strategies as st
from scipy import sparse

from computing.drought.local import mws
from computing.drought.local.properties.mws import oracle, strategies as S


def same(got, want):
    got, want = np.asarray(got, dtype=float), np.asarray(want, dtype=float)
    return got.shape == want.shape and (np.isnan(got) == np.isnan(want)).all() and np.allclose(got[~np.isnan(got)], want[~np.isnan(want)])


# A written example, the third idea (the calculation over the MWS is the right one), at its smallest.
@given(case=S.grouped_values())
def test_AG1_group_mean_matches_oracle(case):
    """AG1. group_mean equals oracle.group_mean per group; NaN for a group with no value (or no member)."""
    groups, values, _, n = case
    assert same(mws.group_mean(groups, values, n), oracle.group_mean(groups.tolist(), values.tolist(), n))


@given(case=S.grouped_values())
def test_AG3_group_ratio_matches_oracle(case):
    """AG3. group_ratio(groups, num, den, n) equals oracle.group_ratio per group, with num the values and den the same values in the opposite
    order of the items (so some members have only one of the two, and some sums are 0 or below); a member with only one of the two is left
    out of both sums, and the ratio is NaN where the denominators do not add to more than 0. It is a ratio of sums and not a mean of ratios:
    num [1, 9] over den [1, 3] in one group gives 10 / 4 = 2.5 and not 2 (this is why the MAI and the area sown of an MWS are ratios of
    sums), and a group's values over themselves give 1."""
    groups, values, _, n = case
    den = values[::-1]
    assert same(mws.group_ratio(groups, values, den, n), oracle.group_ratio(groups.tolist(), values.tolist(), den.tolist(), n))
    assert mws.group_ratio(np.zeros(2, dtype=np.int64), np.array([1.0, 9.0]), np.array([1.0, 3.0]), 1).tolist() == [2.5]
    assert mws.group_ratio(np.zeros(3, dtype=np.int64), np.array([4.0, 7.0, 2.0]), np.array([4.0, 7.0, 2.0]), 1).tolist() == [1.0]


@given(case=S.grouped_values())
def test_AG5_weighted_median_matches_oracle(case):
    """AG5. weighted_median(groups, values, weights, n) equals oracle.weighted_median per group (whole-number weights; the first draft found a
    disagreement for fractional weights on exact ties). The exact comparison also gives that the result is one of the group's values and
    not an average of two, and that the order of the items does not matter. Also: three times every weight gives the same medians, and
    equal weights give the lower median ([1, 2, 3, 4] gives 2)."""
    groups, values, weights, n = case
    got = mws.weighted_median(groups, values, weights, n)
    assert same(got, oracle.weighted_median(groups.tolist(), values.tolist(), weights.tolist(), n))
    assert same(mws.weighted_median(groups, values, 3 * weights, n), got)
    assert mws.weighted_median(np.zeros(4, dtype=np.int64), np.array([4.0, 1.0, 3.0, 2.0]), np.ones(4), 1).tolist() == [2.0]


@given(counts=st.lists(st.lists(st.integers(0, 5), min_size=16, max_size=16), min_size=1, max_size=3),
       fields=st.lists(st.lists(S.VALUE, min_size=16, max_size=16), min_size=1, max_size=3))
def test_AG9_cell_mean_matches_oracle(counts, fields):
    """AG9. cell_mean(sparse (MWS, cells) pixel counts, values (bands, 4, 4)) equals oracle.cell_mean of each MWS's counts and each band's
    cells: the mean weighted by pixels per cell; a cell of weight 0 has no influence, a missing cell is left out of the numerator and of the
    denominator, and the mean is NaN where no cell has both a weight and a value."""
    values = np.array(fields, dtype=np.float64).reshape(len(fields), 4, 4)
    got = mws.cell_mean(sparse.csr_matrix(np.array(counts, dtype=np.float64)), values)
    want = [[oracle.cell_mean(c, band.ravel().tolist()) for c in counts] for band in values]
    assert same(got, want)
