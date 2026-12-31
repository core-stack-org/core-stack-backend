"""The SPI of a window total against its fit (primer 2.4; rainfall.spi).

spi(total, alpha, beta, zero_share) = the standard normal quantile of the probability of a total: zero_share for a total of 0, else zero_share + (1 - zero_share) x the gamma
cdf; the probability is held between 1e-6 and 1 - 1e-6, so the SPI lies between about -4.75 and +4.75. NaN where alpha is NaN (no fit) or the total is NaN. The stage
stores SPI x 100 (to_int16 with scale 100); the rain trigger fires below -1.5.
Start from: S.FITS (alpha, beta, zero share), S.TOTALS; oracle.spi, oracle.normal_quantile.
"""
import math

import numpy as np
import pytest
from hypothesis import example, given

from computing.drought.local import rainfall as rf
from computing.drought.local.properties.rainfall import oracle, strategies as S


# A written example, to set the pattern: the code agrees with the plain restatement.
@given(fit=S.FITS, total=S.TOTALS)
def test_SP1_spi_matches_oracle(fit, total):
    """SP1. rf.spi(total, alpha, beta, zero) == oracle.spi(...) to 1e-9, including total 0 (zero share only) and probabilities clipped at 1e-6."""
    alpha, beta, zero = fit
    got = float(rf.spi(np.array([total]), np.array([alpha]), np.array([beta]), np.array([zero]))[0])
    assert got == pytest.approx(oracle.spi(total, alpha, beta, zero), abs=1e-9)


@example(fit=(2.0, 20.0, 0.1), total=0.0)
@given(fit=S.FITS, total=S.TOTALS)
def test_SP7_missing_input_is_nan(fit, total):
    """SP7. A missing total or a missing fit (alpha NaN, as for a pixel with no fit) gives a missing SPI, never a number: spi(NaN, alpha, beta, z) and
    spi(total, NaN, NaN, z) are NaN, also for a total of 0 (where the zero share alone would give a number) and in the same call as a pixel that does have an SPI,
    which stays a number. (That a missing SPI never fires the rain trigger is RT5 in the rules folder.)"""
    alpha, beta, zero = fit
    nan = math.nan
    got = rf.spi(np.array([total, nan, total, nan]), np.array([alpha, alpha, nan, nan]), np.array([beta, beta, nan, nan]), np.full(4, zero))
    assert math.isfinite(got[0])
    assert np.isnan(got[1:]).all()
