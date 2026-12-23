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
from hypothesis import given, strategies as st

from computing.drought.local import cropland
from computing.drought.local.properties.area_sown import oracle, strategies as S
from computing.drought.local.properties.scaffold import to_write


@to_write
@given(shares=S.mean_shares())
def test_NM1_the_normal_matches_the_oracle(shares):
    """NM1. For each pixel: (kharif, cropland, top class, top share) equals oracle.cropland_normal of {class: share}. Also: kharif
    share = classes 8 + 10 + 11 and never negative; the top class is never a kharif class and its share is the largest of
    classes 1-7, 9 and 12; raising a kharif share never turns cropland off."""


@to_write
@given(shares=S.mean_shares())
def test_NM3_ties_and_pixels_without_kharif(shares):
    """NM3. cropland == (kharif > 0) and (kharif >= top share). A tie with the top class counts as cropland. A pixel with no kharif
    land is never cropland, even if every other class is 0 too. Among equal maxima the top class is the lowest class number
    (argmax takes the first); with no other land at all it is class 1, share 0: do not read it as 'land cover 1'."""


@to_write
def test_NM6_the_run_averages_the_normal_years():
    """NM6. Needs cropland.run on a small world with land-cover files for 2017-2024 (world.put_lulc each year; extend world.py with a
    grid and a mask). Each year's share counts once (not weighted by cells); a year with no valid cells adds nothing and is not
    counted; only the years of SOWN_NORMAL_YEARS are used (2016 or 2025 files do not change it); a pixel with no valid cell in
    any normal year is no data. Same run: the normal is stored in ten-thousandths and area sown is computed against the READ-BACK
    value (a normal below 0.00005 is stored as 0, so area sown there is missing); and the pixels outside the India mask are 65535
    in all three bands of a share file (kharif_cells, valid_cells, area_sown_pct)."""
