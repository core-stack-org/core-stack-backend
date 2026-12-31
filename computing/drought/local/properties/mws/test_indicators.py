"""VCI, ET, PET, MAI and area sown of an MWS (primer 2.9; mws.season_layer).

VCI                 mean over the MWS's cropland pixels (the pixels with cropland == 1 in the normal file), missing pixels skipped
MAI                 100 x the sum of ET / the sum of PET over the cropland pixels that have BOTH values
ET, PET             the mean (mm, the stored 0.1 mm / 10) over the same pixels with both values
area sown           the MWS's kharif share (sum of kharif cells / sum of valid cells) as a percent of its average share
                    (sum of normal x valid / sum of valid), over ALL the MWS's pixels that have valid cells, a normal and a count
kharif km2          that kharif share x the MWS's area
An MWS with no cropland pixel gets the rainfall columns only (and area sown, which does not use the cropland mask).
The MAI, ET, PET and area sown are now their own functions, so they can be tested directly, with no files:
    mws.window_moisture(groups, et, pet, n) -> (MAI, ET mm, PET mm), one window, from the cropland pixels' ET and PET (0.1 mm)
    mws.area_sown(groups, kharif, valid, normal_share, n) -> (season share, area sown %)
Start from S.pixel_indicators() for those two. The VCI is group_mean over the cropland pixels (AG1), and which pixels are cropland and
the way the pieces are put together are in season_layer, so IN1 (and any test of the columns) runs the layer on the world: S.pixel_fields()
with put_inputs, then read the columns; the pixels of each MWS are the oracle's centre pixels (oracle.centre_pixels). Oracles:
oracle.vci_of_mws, oracle.mai_of_mws, oracle.sown_of_mws.
"""
import math

import numpy as np
import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

from computing.drought.local import mws
from computing.drought.local.properties.mws import oracle, strategies as S
from computing.drought.local.properties.mws.world import column, mws_world, rect
from computing.drought.local.properties.scaffold import to_write

SLOW = settings(max_examples=10, deadline=None, suppress_health_check=list(HealthCheck))
SEASON = 2020
LAYOUT = {"a": rect(0.25, 0.25, 12.75, 12.75), "b": rect(14.25, 0.25, 22.75, 10.75), "c": rect(0.25, 14.25, 9.75, 22.75)}
COUNTED = [week for week in mws.LAYER_WINDOWS if week >= 25]               # onset 18 June, the window of week 25 on


def run_layer(fields):
    with mws_world(SEASON) as w:
        w.put_watersheds(LAYOUT)
        w.put_inputs(rain={"weekly": 30.0, "onset_day": 170},
                     cropland_={"crop": fields["crop"], "kharif": fields["kharif"], "valid": fields["valid"], "normal_share": fields["normal_share"]},
                     indicators={"vci": fields["vci"], "et": fields["et"], "pet": fields["pet"]})
        ws = w.run_season()
        return w.read_layer(), ws


def pixels_of(uid):
    return sorted(oracle.centre_pixels(LAYOUT[uid])[0])


# A written example, the third idea.
@SLOW
@given(fields=S.pixel_fields())
def test_IN1_vci_mean_over_cropland(fields):
    """IN1. For each MWS and each window that counts: vci_<date> is the mean of the (whole-percent) VCI of the MWS's cropland pixels; pixels
    that are not cropland are left out; None where the MWS has no cropland pixel."""
    layer, _ = run_layer(fields)
    for uid, row in layer.items():
        pixels = pixels_of(uid)
        crop = [bool(fields["crop"][r, c]) for c, r in pixels]
        for week in COUNTED:
            values = [float(fields["vci"][week - 19][r, c]) for c, r in pixels]
            expected = oracle.vci_of_mws(values, crop)
            got = row[column(SEASON, "vci", week)]
            assert (got is None and math.isnan(expected)) or got == pytest.approx(expected, abs=1e-9)


@to_write
@SLOW
@given(fields=S.pixel_fields())
def test_IN2_cropland_flag_decides(fields):
    """IN2. Flip the cropland flag of one pixel of an MWS: VCI, MAI, ET and PET move only if that pixel has values; an MWS whose cropland
    flags are all 0 or missing has no VCI, ET, PET, MAI and no class columns.
    Also covered here (by the exact comparison or a pinned example):
    - World with the same VCI, ET, PET, kharif, valid and normal in every pixel (put_inputs defaults: VCI 60, ET 30, PET 60, season share equal to the normal 0.5): every MWS has VCI 60, MAI 50, ET 30 mm, PET 60 mm, area sown 100.
    - Observation (see vegetation_moisture SR1-SR5): the pixel VCI and MAI files hold whole percents, so the MWS's VCI is the mean of rounded numbers (and its MAI a ratio of sums of window ET and PET in 0.1 mm), while area sown is made from cell counts. Only the pixel layer has the rounding-at-the-limit effect; the MWS values are not rounded again.
    """


@to_write
@SLOW
@given(fields=S.pixel_fields())
def test_IN3_mai_et_pet_of_mws(fields):
    """IN3. Directly: mws.window_moisture(...)[0] on S.pixel_indicators() (all pixels cropland), per group; in the layer: mai_<date> equals oracle.mai_of_mws(et, pet, crop)[0], over the cropland pixels with both ET and PET; NaN where the PET sum is not
    above 0. A pixel with PET 0 or missing and ET set is out of both sums.
    Also covered here (by the exact comparison or a pinned example):
    - Directly: window_moisture's ET and PET (stored 0.1 mm, so / 10); in the layer: et_<date> = mean ET (stored 0.1 mm, so / 10, rounded to 2 decimals in the layer), pet_<date> likewise, over cropland pixels with both ET and PET; MAI = 100 x ET / PET of these (before rounding), so mai ~ 100 * et / pet where both are present.
    """


@to_write
@SLOW
@given(fields=S.pixel_fields())
def test_IN5_area_sown_of_mws(fields):
    """IN5. Directly: mws.area_sown(...)[1] equals oracle.sown_of_mws per group; in the layer: percent_of_area_cropped_kharif_<year> equals oracle.sown_of_mws(kharif, valid, normal)[1] over ALL the MWS's pixels with valid cells,
    a normal and a count (the cropland mask is not used); NaN/None where the usual share is 0. Not the mean of the pixels' area sown.
    Also covered here (by the exact comparison or a pinned example):
    - Directly: mws.area_sown(...)[0] is the season share; in the layer: kharif_cropped_sqkm_<year> = oracle.sown_of_mws(...)[0] x area_km2 of the MWS (the equal-area sinusoidal polygon), rounded to 4 decimals.
    """


@to_write
def test_IN8_no_cropland_columns():
    """IN8. crop=False everywhere: drought_labels, weekly_label, vci, et, pet, mai are None; dryspell_length, monsoon_onset, rain columns and
    area sown are there. (The layer's docstring: 'An MWS without cropland pixels gets the rainfall columns only.')"""


@to_write
def test_IN9_stored_unrounded_values():
    """IN9. VCI, MAI, area sown, deviation and SPI are written unrounded (EXACT) so a value just below a limit does not read as the limit; ET and PET
    to 2 decimals, kharif km2 to 4. Compare a column with a hand-computed value that has more decimals."""
