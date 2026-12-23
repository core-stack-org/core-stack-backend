"""The gamma fit behind the SPI (primer 2.4; rainfall.gamma_fit).

gamma_fit(totals) fits, per pixel, the years of window totals (years, ...) with Thom's maximum-likelihood approximation: a = ln(mean) - mean(ln x) over the years with rain,
alpha = (1 + sqrt(1 + 4a/3)) / (4a), beta = mean / alpha; the zero share is the share of years with no rain. No fit (alpha and beta NaN, zero share still given) when
fewer than 3 years have rain, a year is missing (NaN), or the rainy years have no spread (a = 0).
Start from: S.window_totals_by_year(), S.gamma_samples(); oracle.gamma_fit (a plain restatement, one pixel at a time).
"""
import math

import numpy as np
import pytest
from hypothesis import given, settings, strategies as st

from computing.drought.local import rainfall as rf
from computing.drought.local.properties.rainfall import oracle, strategies as S
from computing.drought.local.properties.scaffold import to_write


# A written example, to set the pattern: the code and the plain restatement agree for every pixel.
@given(totals=S.window_totals_by_year())
def test_GF1_fit_matches_oracle(totals):
    """GF1. For each pixel column of totals: rf.gamma_fit agrees with oracle.gamma_fit on alpha, beta (relative 1e-9, NaN where the oracle has NaN) and the zero share.
    Finding (not a test, a rare roundoff case): [first draft R8, a strict xfail there] rainy totals 0.1, 250.0, 250.0 ... or all equal to within rounding: a is tiny but positive, alpha ~ 1e15 and beta ~ 1e-13 instead of 'no fit'. State it as a strict xfail: alpha must be NaN (or below a sane bound, say 1e3) when the spread of ln(total) is below 1e-6.
    """
    alpha, beta, zero = rf.gamma_fit(totals)
    for i in range(totals.shape[1]):
        a, b, z = oracle.gamma_fit(totals[:, i])
        assert float(zero[i]) == pytest.approx(z)
        if math.isnan(a):
            assert math.isnan(float(alpha[i])) and math.isnan(float(beta[i]))
        else:
            assert float(alpha[i]) == pytest.approx(a, rel=1e-9) and float(beta[i]) == pytest.approx(b, rel=1e-9)


@to_write
@given(totals=S.window_totals_by_year())
def test_GF4_no_fit_cases(totals):
    """GF4. Keep only two nonzero years in a pixel: alpha and beta NaN, zero share == (years - 2) / years.
    Also covered here (by the exact comparison or a pinned example):
    - Put NaN in one year of pixel 0: that pixel's alpha and beta are NaN; pixels 1.. are exactly as without it.
    - All-zero totals: alpha, beta NaN, zero share 1.0; no RuntimeWarning leaks (the function silences them).
    """
