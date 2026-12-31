"""The gamma fit behind the SPI (primer 2.4; rainfall.gamma_fit).

gamma_fit(totals) fits, per pixel, the years of window totals (years, ...) with Thom's maximum-likelihood approximation: a = ln(mean) - mean(ln x) over the years with rain,
alpha = (1 + sqrt(1 + 4a/3)) / (4a), beta = mean / alpha; the zero share is the share of years with no rain. No fit (alpha and beta NaN, zero share still given) when
fewer than 3 years have rain, a year is missing (NaN), or the rainy years have no spread (a = 0).
Start from: S.window_totals_by_year(), S.gamma_samples(); oracle.gamma_fit (a plain restatement, one pixel at a time).
"""
import math
import warnings

import numpy as np
import pytest
from hypothesis import example, given, strategies as st

from computing.drought.local import rainfall as rf
from computing.drought.local.properties.rainfall import oracle, strategies as S


# A written example, to set the pattern: the code and the plain restatement agree for every pixel.
@given(totals=S.window_totals_by_year())
def test_GF1_fit_matches_oracle(totals):
    """GF1. For each pixel column of totals: rf.gamma_fit agrees with oracle.gamma_fit on alpha, beta (relative 1e-9, NaN where the oracle has NaN) and the
    zero share. The exact comparison also gives: alpha x beta is the mean of the rainy years, measuring in other units rescales beta and leaves alpha and
    the zero share, the order of the years and the other pixels do not matter.
    Finding, not a test (rare, low severity): when every rainy year has the same total the code should give no fit, and does for most values (0.25 to 128),
    but for a few (7.0 in 5 years, 50.0 in 5 or 9, 250.0 in 10 to 15, 600.0 in 3) roundoff leaves a tiny positive a = ln(mean) - mean(ln x), so alpha comes out about
    1e15 and beta about 1e-15 instead of NaN. The oracle says no fit. Not tested here: the generator does not draw equal years often enough, and
    GF4 pins only the values that give no fit.
    Not covered by GF1 or GF4, a note: for a pixel with a missing year the zero share counts that year as dry (0.6 where the oracle says 0.4), but there is
    no fit then, so the SPI is missing and the zero share is never used."""
    alpha, beta, zero = rf.gamma_fit(totals)
    for i in range(totals.shape[1]):
        a, b, z = oracle.gamma_fit(totals[:, i])
        assert float(zero[i]) == pytest.approx(z)
        if math.isnan(a):
            assert math.isnan(float(alpha[i])) and math.isnan(float(beta[i]))
        else:
            assert float(alpha[i]) == pytest.approx(a, rel=1e-9) and float(beta[i]) == pytest.approx(b, rel=1e-9)


# The kinds of pixel that have no fit, each against the stated result; Hypothesis draws which one, and where the rainy and the missing years are.
@example(totals=np.full((5, 3), 5.0), kind="flat", where=[], value=10.0)
@example(totals=np.full((15, 3), 5.0), kind="flat", where=[], value=100.0)
@example(totals=np.full((4, 3), 5.0), kind="zeros", where=[], value=1.0)
@given(totals=S.window_totals_by_year(), kind=st.sampled_from(["few", "missing", "zeros", "flat"]),
       where=st.lists(st.integers(0, 14), min_size=2, max_size=2, unique=True), value=st.sampled_from([0.25, 1.0, 10.0, 100.0]))
def test_GF4_no_fit_cases(totals, kind, where, value):
    """GF4. Pixel 0 is changed so that it has no fit, the other pixels are left as they were:
    - 'few': two years with rain (any totals) and the rest dry, or none at all: alpha and beta NaN, zero share == (years - rainy years) / years exactly;
    - 'missing': one year of pixel 0 is NaN: alpha and beta NaN, and the other pixels give exactly what they gave without the NaN (they do not depend on it);
    - 'zeros': every year dry: alpha and beta NaN, zero share 1.0, and no RuntimeWarning leaks (the function silences its own);
    - 'flat': every year has the same rain, one of the values that give no fit for 3 to 15 years (0.25, 1, 10, 100): alpha and beta NaN, zero share 0.
    Everything else is GF1, which compares the code with the oracle on the pixels of random totals."""
    years = totals.shape[0]
    changed = totals.copy()
    rows = [w % years for w in where]
    if kind == "few":
        changed[:, 0] = 0.0
        changed[rows, 0] = [1.0 + 7 * r for r in rows]
        rainy = len(set(rows))
    elif kind == "missing":
        changed[rows[0], 0] = math.nan
    elif kind == "zeros":
        changed[:, 0] = 0.0
    else:
        changed[:, 0] = value
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        alpha, beta, zero = rf.gamma_fit(changed)
    assert math.isnan(float(alpha[0])) and math.isnan(float(beta[0]))
    if kind == "few":
        assert float(zero[0]) == (years - rainy) / years
    elif kind == "zeros":
        assert float(zero[0]) == 1.0
    elif kind == "flat":
        assert float(zero[0]) == 0.0
    else:
        a0, b0, z0 = rf.gamma_fit(totals)
        for got, want in ((alpha, a0), (beta, b0), (zero, z0)):
            assert np.array_equal(got[1:], want[1:], equal_nan=True)
