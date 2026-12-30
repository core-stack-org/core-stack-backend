"""The usual lag: `onset.usual_lag(paths, season)` = the median over 1981 .. season - 1 of each cell's lag file.

These need files: use `tiny_world(season, lag_days={year: lag or (ROWS, COLS) array})` from world.py.
Files are written to a temporary folder, so keep max_examples small (settings(max_examples=25)).
"""
import numpy as np
from hypothesis import given, settings, strategies as st

from computing.drought.local import onset
from computing.drought.local.properties.onset import oracle, strategies as S
from computing.drought.local.properties.onset.world import COLS, ROWS, same_lag, tiny_world

FEW = settings(max_examples=25, deadline=None)


@FEW
@given(lags=st.lists(st.one_of(S.USUAL_LAGS, st.just(float("nan"))), min_size=1, max_size=8))
def test_U1_it_is_the_median_of_the_past_years_lags(lags):
    """U1. Year i (1981 + i) has lag lags[i] (NaN allowed: a missing year); season = 1981 + len(lags). Result ==
    oracle.median_lag(lags): missing years are skipped, and a cell with no lag at all gets 0. Odd-numbered columns miss
    the even-numbered years, so the median is also seen to be taken cell by cell."""
    season = 1981 + len(lags)
    files = {}
    for i, lag in enumerate(lags):
        grid = np.full((ROWS, COLS), lag, dtype=np.float32)
        if i % 2 == 0:
            grid[:, 1::2] = np.nan
        files[1981 + i] = grid
    with tiny_world(season, lag_days=files) as w:
        got = onset.usual_lag(w.paths, season)
    odd = [lag if i % 2 else float("nan") for i, lag in enumerate(lags)]
    np.testing.assert_allclose(got[:, 0::2], oracle.median_lag(lags), atol=1e-6)
    np.testing.assert_allclose(got[:, 1::2], oracle.median_lag(odd), atol=1e-6)


@FEW
@given(season=st.integers(1982, 1990), lag=S.USUAL_LAGS, junk=st.sampled_from([0.0, 99.0]), later=st.integers(0, 2))
def test_U5_the_seasons_own_year_is_not_used(season, lag, junk, later):
    """U5. A lag file for the season's own year (or later) changes nothing; season 1981 has no past years: result 0.0."""
    past = same_lag(season, lag)
    with tiny_world(season, lag_days=past) as w:
        plain = onset.usual_lag(w.paths, season)
    with tiny_world(season, lag_days={**past, **{season + k: junk for k in range(later + 1)}}) as w:
        with_own_and_later = onset.usual_lag(w.paths, season)
    assert (plain == lag).all() and (with_own_and_later == plain).all()
    with tiny_world(1981) as w:
        assert onset.usual_lag(w.paths, 1981) == 0.0
