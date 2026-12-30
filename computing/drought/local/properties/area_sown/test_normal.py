"""The normal: the average kharif share of 2017-2024, and the cropland mask (primer 2.7).

cropland.normal_from_mean_shares(mean_shares) -> (kharif share, cropland, top other class, its share). mean_shares (13, ...):
each class's share of the valid cells, averaged over the normal years. kharif share = classes 8 + 10 + 11; the largest of the other
classes (1-7, 9, 12) gives top class and top share (the first, lowest class on a tie); cropland where kharif is above 0 and at
least the top share.
The averaging itself (share_sum / share_years over SOWN_NORMAL_YEARS) is inside cropland.run, which needs the whole stage: NM6 says
what to check and the world to build for it. One question for the maintainers, not a test: every season is scored against one
normal file, so a season inside 2017-2024 is partly compared with itself (a land-cover change in 2023 moves both the 2023
share and the normal it is compared with). Is that intended?
Start from: S.mean_shares(), oracle.cropland_normal.
"""
import numpy as np
import pytest
import rasterio
from hypothesis import example, given, settings, strategies as st

from computing.drought.local import cropland
from computing.drought.local.properties.area_sown import oracle, strategies as S
from computing.drought.local.properties.area_sown.world import WINDOW, cropland_world

MASK = [[1, 1, 1], [1, 0, 1], [1, 1, 0]]                    # two pixels outside India


@given(shares=S.mean_shares(), bump=st.sampled_from([8, 10, 11]), more=st.integers(1, 4))
def test_NM1_the_normal_matches_the_oracle(shares, bump, more):
    """NM1. For each pixel: (kharif, cropland, top class, top share) equals oracle.cropland_normal of {class: share}. Also: kharif
    share = classes 8 + 10 + 11 and never negative; the top class is never a kharif class and its share is the largest of
    classes 1-7, 9 and 12; raising a kharif share never turns cropland off."""
    kharif, cropland_flag, top_class, top_share = cropland.normal_from_mean_shares(shares)
    for p in range(shares.shape[1]):
        want = oracle.cropland_normal({c: float(shares[c, p]) for c in range(1, 13)})
        assert (float(kharif[p]), bool(cropland_flag[p]), int(top_class[p]), float(top_share[p])) == pytest.approx(want)
        assert int(top_class[p]) not in (8, 10, 11) and kharif[p] >= 0
    more_kharif = shares.copy()
    more_kharif[bump] += more / 32
    assert not (cropland_flag & ~cropland.normal_from_mean_shares(more_kharif)[1]).any()


@given(shares=S.mean_shares())
def test_NM3_ties_and_pixels_without_kharif(shares):
    """NM3. cropland == (kharif > 0) and (kharif >= top share). A tie with the top class counts as cropland. A pixel with no kharif
    land is never cropland, even if every other class is 0 too. Among equal maxima the top class is the lowest class number
    (argmax takes the first); with no other land at all it is class 1, share 0: do not read it as 'land cover 1'."""
    kharif, cropland_flag, top_class, top_share = cropland.normal_from_mean_shares(shares)
    assert cropland_flag.tolist() == ((kharif > 0) & (kharif >= top_share)).tolist()
    tie = np.zeros((13, 1))
    tie[8], tie[3], tie[5] = 0.25, 0.25, 0.25                       # kharif ties the top class; classes 3 and 5 tie each other
    kharif, cropland_flag, top_class, top_share = cropland.normal_from_mean_shares(tie)
    assert (bool(cropland_flag[0]), int(top_class[0]), float(top_share[0])) == (True, 3, 0.25)
    nothing = cropland.normal_from_mean_shares(np.zeros((13, 1)))
    assert (bool(nothing[1][0]), int(nothing[2][0]), float(nothing[3][0])) == (False, 1, 0.0)
    only_other = np.zeros((13, 1))
    only_other[4] = 0.5
    assert not cropland.normal_from_mean_shares(only_other)[1][0]


@settings(max_examples=6, deadline=None, database=None)
@example(classes=[8, 8, 0, 8, 1, 1, 1, 1], season=1, mask=MASK)
@example(classes=[0] * 8, season=8, mask=MASK)
@given(classes=st.lists(st.sampled_from([0, 1, 8, 10, 6]), min_size=8, max_size=8), season=st.sampled_from([0, 1, 8, 10, 6]),
       mask=st.just(MASK))
def test_NM6_the_run_averages_the_normal_years(classes, season, mask):
    """NM6. Needs cropland.run on a small world with land-cover files for 2017-2024 (world.put_lulc each year; extend world.py with a
    grid and a mask). Each year's share counts once (not weighted by cells); a year with no valid cells adds nothing and is not
    counted; only the years of SOWN_NORMAL_YEARS are used (2016 or 2025 files do not change it); a pixel with no valid cell in
    any normal year is no data. Same run: the normal is stored in ten-thousandths and area sown is computed against the READ-BACK
    value (a normal below 0.00005 is stored as 0, so area sown there is missing); and the pixels outside the India mask are 65535
    in all three bands of a share file (kharif_cells, valid_cells, area_sown_pct)."""
    with cropland_world() as w:
        for year in range(2016, 2026):
            w.put_lulc(year, 8 if year in (2016,) else classes[year - 2017] if 2017 <= year <= 2024 else season)
        w.put_mask(mask)
        written = cropland.run(w.paths, [2025], WINDOW, workers=1)
        assert written == list(range(2017, 2026))                 # a new normal also brings a share file for each normal year
        with rasterio.open(cropland.normal_file(w.paths)) as src:
            normal = src.read().astype(np.int64)
        with rasterio.open(cropland.share_file(w.paths, 2025)) as src:
            share = src.read().astype(np.int64)
    valid_years = [c for c in classes if c != 0]
    mean = {c: valid_years.count(c) / len(valid_years) for c in range(1, 13)} if valid_years else None
    for r in range(3):
        for c in range(3):
            if not mask[r][c]:
                assert (normal[:, r, c] == 65535).all() and (share[:, r, c] == 65535).all()
                continue
            if mean is None:
                assert (normal[:, r, c] == 65535).all()
                stored_normal = float("nan")
            else:
                kharif, flag, top, top_share = oracle.cropland_normal(mean)
                assert normal[:, r, c].tolist() == [oracle.stored_uint16(kharif, 10000), int(flag), top,
                                                    oracle.stored_uint16(top_share, 10000)]
                stored_normal = normal[0, r, c] / 10000
            k, v = share[0, r, c], share[1, r, c]
            want = oracle.area_sown(k, v, stored_normal)
            assert share[2, r, c] == (65535 if np.isnan(float(want)) else oracle.stored_uint16(want))
