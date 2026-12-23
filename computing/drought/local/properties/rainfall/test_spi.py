"""The SPI of a window total against its fit (primer 2.4; rainfall.spi).

spi(total, alpha, beta, zero_share) = the standard normal quantile of the probability of a total: zero_share for a total of 0, else zero_share + (1 - zero_share) x the gamma
cdf; the probability is held between 1e-6 and 1 - 1e-6, so the SPI lies between about -4.75 and +4.75. NaN where alpha is NaN (no fit) or the total is NaN. The stage
stores SPI x 100 (to_int16 with scale 100); the rain trigger fires below -1.5.
Start from: S.FITS (alpha, beta, zero share), S.TOTALS; oracle.spi, oracle.normal_quantile.
"""
import math

import numpy as np
import pytest
from hypothesis import given, settings, strategies as st
from scipy import stats

from computing.drought.local import rainfall as rf
from computing.drought.local.properties.rainfall import oracle, strategies as S
from computing.drought.local.properties.scaffold import to_write


# A written example, to set the pattern: the code agrees with the plain restatement.
@given(fit=S.FITS, total=S.TOTALS)
def test_SP1_spi_matches_oracle(fit, total):
    """SP1. rf.spi(total, alpha, beta, zero) == oracle.spi(...) to 1e-9, including total 0 (zero share only) and probabilities clipped at 1e-6."""
    alpha, beta, zero = fit
    got = float(rf.spi(np.array([total]), np.array([alpha]), np.array([beta]), np.array([zero]))[0])
    assert got == pytest.approx(oracle.spi(total, alpha, beta, zero), abs=1e-9)


@to_write
@given(fit=S.FITS)
def test_SP7_missing_input_gives_nan_spi(fit):
    """SP7. spi(NaN, ...) is NaN; spi(total, NaN, NaN, z) is NaN; rules.rain_trigger with that SPI (no dry spell, deviation fine) is False."""
