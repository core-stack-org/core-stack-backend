"""MAI: window ET and PET sums, and their ratio (primer 2.6).

moisture.window_sums(et, pet, weights) -> (ET sum, PET sum) in mm. et, pet: lists, one raw array per composite (None = the
file is missing); weights: each composite's share of its days inside the window. Raw x 0.1 = mm per 8 days.
NaN where any composite is missing, or a value is coded (> 32700) or negative, or the PET sum is not above 0.
moisture.window_mai(et, pet, weights) = ET sum / PET sum x 100, NaN where the sums are NaN.
Start from: S.composite_sets(allow_missing=...) gives (et, pet, weights); oracle.mai is the one-pixel restatement.

Not a test: window_sums([None, None], [None, None], w) raises StopIteration (it takes the array shape from the first composite
that exists). block_mai tests `all(a is None for a in et)` first, but not for PET, so this only matters if window_sums is called
directly with no composite at all.
"""
import numpy as np
import pytest
from hypothesis import assume, example, given, strategies as st

from computing.drought.local import moisture
from computing.drought.local.properties.vegetation_moisture import oracle, strategies as S


@given(case=S.composite_sets(allow_missing=True), lone=st.one_of(st.none(), st.tuples(st.integers(0, 4), st.booleans())))
def test_MS1_sums_and_mai_match_the_oracle(case, lone):
    """MS1. Per pixel: ET sum = sum(w * raw_et * 0.1) and PET sum likewise, NaN exactly where oracle.mai says NaN; and
    window_mai equals oracle.mai (approx). The exact comparison also gives: a missing composite blanks the whole window; one
    coded or negative value in any composite blanks that pixel only; the sums are linear in the raw values and the weights; the
    order of the composites does not matter; a composite with only its ET file or only its PET file missing blanks the window
    like one with both missing; MAI is ET / PET, so it is 100 where ET == PET, scales with ET and inversely with
    PET, does not change when every weight is multiplied by k, is never negative and is not capped at 100; a pixel is valid in
    the ET sum, the PET sum and the MAI together; pixels are independent of each other."""
    et, pet, weights = list(case[0]), list(case[1]), case[2]
    if lone is not None and lone[0] < len(et):               # one file of a composite missing, not both (block_mai reads them apart)
        (et if lone[1] else pet)[lone[0]] = None
    assume(any(e is not None for e in et))                  # no composite at all raises: see the module docstring
    et_sum, pet_sum = moisture.window_sums(et, pet, weights)
    mai = moisture.window_mai(et, pet, weights)
    for p in range(et_sum.shape[0]):
        es = [None if e is None else int(e[p]) for e in et]
        ps = [None if q is None else int(q[p]) for q in pet]
        want = oracle.mai(es, ps, weights)
        assert np.isnan(want) == np.isnan(et_sum[p]) == np.isnan(pet_sum[p]) == np.isnan(mai[p]), p
        if not np.isnan(want):
            assert et_sum[p] == pytest.approx(sum(w * e * 0.1 for w, e in zip(weights, es)), rel=1e-9)
            assert pet_sum[p] == pytest.approx(sum(w * q * 0.1 for w, q in zip(weights, ps)), rel=1e-9)
            assert mai[p] == pytest.approx(want, rel=1e-9)


@given(raw=st.integers(-2, 32702), position=st.integers(0, 2))
@example(raw=-1, position=0)
@example(raw=-1, position=2)
@example(raw=0, position=1)
@example(raw=32700, position=2)
@example(raw=32701, position=0)
def test_MS4_the_limit_32700_and_a_zero_pet(raw, position):
    """MS4. Pinned boundary and degenerate case (a random composite set rarely hits them): in one of three composites, the raw
    value is in ET and then in PET (every other value is 1, so the PET sum stays above 0): exactly 32700 is valid, 32701 and -1
    are not (in a light composite too, where the sum stays above 0 and only the check itself blanks it), 0 is. A PET of 0 in every composite gives NaN in both sums and in the MAI (not an infinity and not a MAI of 0)."""
    ones = [np.array([1, 1], dtype=np.int32) for _ in range(3)]
    weights = [0.5, 0.25, 0.125]
    for which in (0, 1):                                     # 0: the value is in ET, 1: in PET
        et, pet = list(ones), list(ones)
        (et, pet)[which][position] = np.array([raw, raw], dtype=np.int32)
        et_sum, pet_sum = moisture.window_sums(et, pet, weights)
        assert np.isnan(et_sum).tolist() == np.isnan(pet_sum).tolist() == [raw > 32700 or raw < 0] * 2, (raw, which)
    zero = [np.zeros(2, dtype=np.int32) for _ in range(3)]
    et_sum, pet_sum = moisture.window_sums(ones, zero, weights)
    mai = moisture.window_mai(ones, zero, weights)
    assert np.isnan(et_sum).all() and np.isnan(pet_sum).all() and np.isnan(mai).all() and not np.isinf(mai).any()
