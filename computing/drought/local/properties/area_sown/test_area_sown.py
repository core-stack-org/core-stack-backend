"""Area sown: this season's kharif share as a percent of the normal share (primer 2.7).

cropland.area_sown_pct(kharif, valid, normal_share) = (kharif / valid) / normal x 100 per pixel, where kharif and valid are the
season's counts of kharif cells (classes 8, 10, 11) and valid cells (classes 1-12); NaN (missing) where there are no valid cells
or the normal is not above 0 (a normal of 0, or a missing normal). Exact value here; what is stored is in test_stored_and_fresh.py.
AS11 (the 75 and 85 limits of rules.sown_class) is IM1 in the rules folder.
Start from: S.sown_cases() gives (kharif, valid, normal) with kharif <= valid and the normal 0, missing, the pixel's own share, or
positive; oracle.area_sown is the exact restatement (a Fraction, or NaN).
"""
import numpy as np
import pytest
from hypothesis import given

from computing.drought.local import cropland, rules
from computing.drought.local.properties.area_sown import oracle, strategies as S


def sown(case):
    kharif, valid, normal = case
    return cropland.area_sown_pct(kharif.astype(np.float64), valid.astype(np.float64), normal)

# Two properties are written (AS1, AS2); AS4 is the formula itself.


# Two written examples, to set the pattern (the first two properties proposed for area sown).
@given(case=S.sown_cases())
def test_AS1_no_kharif_cell_means_no_area_sown(case):
    """AS1. Normal above 0 and some valid cells: area sown is 0 exactly when the kharif count is 0 (every valid cell is non-kharif);
    one kharif cell is enough to make it positive. (Without valid cells it is missing, not 0: see AS3. On the stored layer a
    tiny positive value is stored as 0, so only 'no kharif -> stored 0' survives: test_stored_and_fresh.py.)"""
    kharif, valid, normal = case
    result = sown(case)
    defined = (valid > 0) & (normal > 0)
    assert ((result[defined] == 0) == (kharif[defined] == 0)).all()
    assert (result[defined & (kharif > 0)] > 0).all()


@given(case=S.sown_cases())
def test_AS2_undefined_cases_are_missing_not_zero(case):
    """AS2. Area sown is NaN, not 0, wherever it is undefined: the normal is 0 (never kharif land in 2017-2024) or missing, even with
    kharif cells this season, or there is no valid cell at all (valid == 0: NaN for any normal, a missing one included). Missing
    counts as normal in the rule (decided rule A), so such a pixel is never flagged. (The proposed 'normal 0 -> area sown 0'
    does not hold: the code only divides where the normal is above 0.)"""
    kharif, valid, normal = case
    result = sown(case)
    undefined = ~(normal > 0) | (valid == 0)
    assert np.isnan(result[undefined]).all()
    assert rules.sown_class(result[undefined]).tolist() == [0] * int(undefined.sum())          # class 0: normal (missing counts as normal)


@given(case=S.sown_cases())
def test_AS4_area_sown_matches_the_exact_formula(case):
    """AS4. Per pixel: equals oracle.area_sown (approx 1e-9 relative; NaN exactly where the oracle says NaN). This is the property
    the others hang on: it also gives 0 only without kharif cells, 100 for a season that matches the normal, no cap at 100 (a
    kharif share above the normal gives more), and that a pixel does not depend on its neighbours. The generator reaches no valid
    cells, no kharif cells, a normal of 0 or missing, and a share equal to the normal."""
    kharif, valid, normal = case
    result = sown(case)
    for got, k, v, n in zip(result, kharif, valid, normal):
        want = oracle.area_sown(int(k), int(v), float(n))
        if isinstance(want, float) and np.isnan(want):
            assert np.isnan(got), (k, v, n)
        else:
            assert got == pytest.approx(float(want), rel=1e-9), (k, v, n)
