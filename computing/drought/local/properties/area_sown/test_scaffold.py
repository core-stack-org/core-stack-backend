"""Checks that the scaffolding itself works, so a failing property test points at the code and not at the helpers.
These run (they are not marked to_write)."""
import math
import os
import time

import numpy as np
import pytest
from hypothesis import given, settings, strategies as st

from computing.drought.local import cropland
from computing.drought.local.properties.area_sown import oracle, strategies as S
from computing.drought.local.properties.area_sown.world import CELLS, TRANSFORM, WINDOW, LULC_TRANSFORM, cropland_world


# ---- strategies -------------------------------------------------------------------------------------------------------

@given(case=S.sown_cases())
def test_sown_cases_never_have_more_kharif_than_valid(case):
    kharif, valid, normal = case
    assert kharif.shape == valid.shape == normal.shape and (kharif <= valid).all() and (kharif >= 0).all()


def test_sown_generator_reaches_the_edges():
    seen = set()

    @settings(max_examples=200, database=None)
    @given(case=S.sown_cases())
    def draw(case):
        for k, v, n in zip(*case):
            if math.isnan(n):
                seen.add("missing normal")
            elif n == 0:
                seen.add("normal 0 with kharif cells" if k > 0 else "normal 0 without")
            elif v == 0:
                seen.add("no valid cells")
            elif k == 0:
                seen.add("no kharif cells")
            elif n == k / v:
                seen.add("share equals the normal")
            else:
                seen.add("ordinary")

    draw()
    assert seen >= {"missing normal", "normal 0 with kharif cells", "no valid cells", "no kharif cells", "share equals the normal", "ordinary"}


@given(counts=S.cell_counts())
def test_cell_counts_never_use_index_0(counts):
    assert counts.shape[0] == 13 and (counts[0] == 0).all() and counts.dtype == np.uint16


@given(shares=S.mean_shares())
def test_mean_shares_never_use_index_0(shares):
    assert shares.shape[0] == 13 and (shares[0] == 0).all()


# ---- the oracle (exact) ------------------------------------------------------------------------------------------------

def test_oracle_is_exact_and_nan_when_undefined():
    assert oracle.area_sown(5, 10, 0.5) == 100
    assert oracle.area_sown(1, 4, 0.5) == 50
    assert oracle.area_sown(0, 10, 0.25) == 0
    for args in ((5, 0, 0.5), (5, 10, 0.0), (5, 10, math.nan), (5, 10, None)):
        assert math.isnan(oracle.area_sown(*args))


def test_oracle_finds_the_normal_and_cropland():
    kharif, cropland_flag, top, top_share = oracle.cropland_normal({8: 0.2, 10: 0.1, 6: 0.3, 1: 0.3, 7: 0.1})
    assert (kharif, cropland_flag, top, top_share) == (pytest.approx(0.3), True, 1, 0.3)       # tie: the lowest class; 0.3 >= 0.3
    assert oracle.cropland_normal({6: 0.4, 8: 0.3})[1] is False
    assert oracle.cropland_normal({})[1] is False                                            # no kharif at all


def test_oracle_stores_whole_numbers():
    assert [oracle.stored_uint16(v) for v in (0.5, 1.5, 2.5, -3, 1e9, math.nan)] == [0, 2, 2, 0, 65534, 65535]
    assert oracle.stored_uint16(0.4999, 10000) == 4999


def test_the_oracle_agrees_with_the_code_on_examples():
    k, v, n = np.array([0, 5, 1, 5, 3]), np.array([10, 10, 0, 10, 8]), np.array([0.5, 0.5, 0.5, 0.0, 0.25])
    code = cropland.area_sown_pct(k.astype(float), v.astype(float), n)
    ours = [oracle.area_sown(a, b, c) for a, b, c in zip(k, v, n)]
    assert [float(o) if not isinstance(o, float) else o for o in ours][:2] == [0.0, 100.0] and np.allclose(code[[0, 1, 4]], [0, 100, 150])
    assert np.isnan(code[[2, 3]]).all() and all(math.isnan(o) for o in ours[2:4])


# ---- the file world ----------------------------------------------------------------------------------------------------

def test_block_and_raster_overlap_partly():
    with cropland_world() as w:
        w.put_lulc(2020, 8)
        counts = cropland.count_block(w.lulc_path(2020), TRANSFORM, WINDOW)
    assert counts.shape == (13, 3, 3) and counts.dtype == np.uint16
    inside = counts[8].sum()
    # each pixel holds a couple of hundred 33 m cells (about 2,100 at the real 10 m); the cells beyond the block are left out
    assert 0 < inside < CELLS * CELLS and (counts[8] > 0).all() and counts.sum() == inside


@settings(max_examples=12, deadline=None, database=None)
@given(classes=st.lists(st.sampled_from([0, 1, 6, 8, 10, 11, 12, 13]), min_size=1, max_size=40))
def test_count_block_agrees_with_the_cell_by_cell_oracle(classes):
    grid = np.resize(np.array(classes, dtype=np.uint8), (CELLS, CELLS))
    with cropland_world() as w:
        w.put_lulc(2020, grid)
        counts = cropland.count_block(w.lulc_path(2020), TRANSFORM, WINDOW).astype(np.int64)
    assert (counts == oracle.pixel_counts(grid, LULC_TRANSFORM, TRANSFORM, WINDOW)).all()


def test_freshness_tags_read_back():
    with cropland_world() as w:
        w.put_lulc(2020, 8)
        stamp = ";".join([cropland.lulc_stamp(w.paths, 2020)])
        w.put_share(2020, normal_lulc=stamp)
        assert cropland.share_current(w.paths, 2020, stamp) is True
        assert cropland.share_current(w.paths, 2020, "another normal") is False
        later = os.stat(w.lulc_path(2020)).st_mtime_ns + 2_000_000_000
        os.utime(w.lulc_path(2020), ns=(later, later))                           # the land-cover file is replaced
        assert cropland.share_current(w.paths, 2020, stamp) is False
        assert cropland.share_current(w.paths, 2021, stamp) is False             # no share file for 2021
