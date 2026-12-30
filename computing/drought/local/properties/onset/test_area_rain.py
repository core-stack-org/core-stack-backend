"""Step 5 (primer 2.3), the area rain: `onset.area_rain(daily, india)` -> (days, rows, cols).

The mean daily rain of the India cells in the 21 x 21-cell box around each cell. NaN where the box has no India cell.
Start from: S.rain_fields() gives (daily, india); oracle.area_rain_cell is the one-cell restatement.
"""
import numpy as np
import pytest
from hypothesis import given, settings, strategies as st

from computing.drought.local import onset
from computing.drought.local.properties.onset import oracle, strategies as S

FEW = settings(max_examples=30, deadline=None)


@FEW
@given(field=S.rain_fields())
def test_A1_matches_the_oracle_cell_by_cell(field):
    """A1. Same as oracle.area_rain_cell, NaN where the oracle says NaN (use a small tolerance: it is float32). The generator
    gives dense, sparse (down to one India cell) and empty masks, so this also covers rain outside India being ignored, NaN
    counting as 0, a constant field giving its value, and the share threshold in area_rain."""
    daily, india = field
    got = onset.area_rain(daily, india)
    assert got.shape == daily.shape and got.dtype == np.float32
    for d in range(daily.shape[0]):
        for r in range(daily.shape[1]):
            for c in range(daily.shape[2]):
                want = oracle.area_rain_cell(daily[d], india, r, c)
                if np.isnan(want):
                    assert np.isnan(got[d, r, c]), (d, r, c)
                else:
                    assert got[d, r, c] == pytest.approx(want, rel=1e-3, abs=1e-3), (d, r, c)


@FEW
@given(field=S.rain_fields(), data=st.data())
def test_A6_a_cell_with_no_india_cell_in_its_box_is_missing(field, data):
    """A6. All-False india mask gives all NaN. With a single India cell, the cells within 10 rows and 10 columns of it (inside
    its 21 x 21 box) have that cell's rain (NaN counted as 0) and all the others are NaN."""
    daily, india = field
    assert np.isnan(onset.area_rain(daily, np.zeros_like(india))).all()
    row = data.draw(st.integers(0, india.shape[0] - 1))
    col = data.draw(st.integers(0, india.shape[1] - 1))
    lone = np.zeros_like(india)
    lone[row, col] = True
    got = onset.area_rain(daily, lone)
    rows, cols = np.indices(india.shape)
    inside = (abs(rows - row) <= 10) & (abs(cols - col) <= 10)
    assert np.isnan(got[:, ~inside]).all()
    np.testing.assert_allclose(got[:, inside], np.broadcast_to(np.nan_to_num(daily[:, row, col])[:, None], got[:, inside].shape), rtol=1e-3, atol=1e-3)
