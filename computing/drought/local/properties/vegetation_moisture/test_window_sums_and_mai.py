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
from hypothesis import given, strategies as st

from computing.drought.local import moisture
from computing.drought.local.properties.scaffold import to_write
from computing.drought.local.properties.vegetation_moisture import oracle, strategies as S


@to_write
@given(case=S.composite_sets(allow_missing=True))
def test_MS1_sums_and_mai_match_the_oracle(case):
    """MS1. Per pixel: ET sum = sum(w * raw_et * 0.1) and PET sum likewise, NaN exactly where oracle.mai says NaN; and
    window_mai equals oracle.mai (approx). The exact comparison also gives: a missing composite blanks the whole window; one
    coded or negative value in any composite blanks that pixel only; the sums are linear in the raw values and the weights; the
    order of the composites does not matter; MAI is ET / PET, so it is 100 where ET == PET, scales with ET and inversely with
    PET, does not change when every weight is multiplied by k, is never negative and is not capped at 100; a pixel is valid in
    the ET sum, the PET sum and the MAI together; pixels are independent of each other."""


@to_write
@given(raw=st.integers(0, 32702), position=st.integers(0, 2))
def test_MS4_the_limit_32700_and_a_zero_pet(raw, position):
    """MS4. Pinned boundary and degenerate case (a random composite set rarely hits them): exactly 32700 is valid and 32701 is
    not, checked in ET and in PET separately and in any composite (PET = max(raw, 1) so the sum is above 0); a PET of 0 in
    every composite gives NaN in both sums (not an infinity and not a MAI of 0)."""
