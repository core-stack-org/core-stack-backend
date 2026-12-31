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
from hypothesis import HealthCheck, given, settings

from computing.drought.local import mws
from computing.drought.local.properties.mws import oracle, strategies as S
from computing.drought.local.properties.mws.world import column, mws_world, rect

SLOW = settings(max_examples=10, deadline=None, suppress_health_check=list(HealthCheck))
SEASON = 2020
LAYOUT = {"a": rect(0.25, 0.25, 12.75, 12.75), "b": rect(14.25, 0.25, 22.75, 10.75), "c": rect(0.25, 14.25, 9.75, 22.75)}
PIXEL = 463.3127165
COUNTED = [week for week in mws.LAYER_WINDOWS if week >= 25]               # onset 18 June, the window of week 25 on


def run_layer(fields):
    with mws_world(SEASON) as w:
        w.put_watersheds(LAYOUT)
        w.put_inputs(rain={"weekly": 30.0, "onset_day": 170},
                     cropland_={"crop": fields["crop"], "kharif": fields["kharif"], "valid": fields["valid"], "normal_share": fields["normal_share"]},
                     indicators={"vci": fields["vci"], "et": fields["et"], "pet": fields["pet"]})
        ws = w.run_season()
        return w.read_layer(), ws


LAYOUT_BOX = {uid: (corners[0][0], corners[0][1], corners[2][0], corners[2][1]) for uid, corners in LAYOUT.items()}


def pixels_of(uid):
    return sorted(oracle.centre_pixels(LAYOUT[uid])[0])


def same(got, want):
    got, want = np.asarray(got, dtype=float), np.asarray(want, dtype=float)
    return got.shape == want.shape and (np.isnan(got) == np.isnan(want)).all() and np.allclose(got[~np.isnan(got)], want[~np.isnan(want)])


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


@SLOW
@given(fields=S.pixel_fields())
def test_IN2_cropland_flag_decides(fields):
    """IN2. Clear the cropland flag of every pixel of one MWS ('a'): that MWS has no VCI, ET, PET and MAI in any window, no labels, no class
    columns and no causality, and the other two MWS are exactly as they were (a flag of one MWS does not reach another). Its rainfall
    columns and area sown are still there (area sown does not use the cropland mask). One cropland pixel is enough: with a single one, the MWS has
    its VCI (that pixel's) and its classes. The flip of a single pixel is otherwise covered by the exact comparison in IN1 and IN3.
    Observation (see vegetation_moisture SR1-SR5): the pixel VCI and MAI files hold whole percents, so the MWS's VCI is the mean of rounded
    numbers (and its MAI a ratio of sums of window ET and PET in 0.1 mm), while area sown is made from cell counts."""
    before, _ = run_layer(fields)
    cleared = dict(fields, crop=fields["crop"].copy())
    for c, r in pixels_of("a"):
        cleared["crop"][r, c] = False
    after, _ = run_layer(cleared)
    assert after["b"] == before["b"] and after["c"] == before["c"]
    assert_without_cropland(after["a"])
    one = dict(fields, crop=np.zeros_like(fields["crop"]))
    c, r = pixels_of("a")[0]
    one["crop"][r, c] = True
    single, _ = run_layer(one)
    assert single["a"][column(SEASON, "vci", COUNTED[0])] == fields["vci"][COUNTED[0] - 19][r, c]       # one cropland pixel is enough: it has a class and values
    assert single["a"][f"drought_labels_{SEASON}"] is not None
    for name in ("percent_of_area_cropped_kharif_2020", "kharif_cropped_sqkm_2020"):
        assert after["a"][name] == before["a"][name]


@given(case=S.pixel_indicators())
def test_IN3_mai_et_pet_directly(case):
    """IN3. mws.window_moisture(groups, et, pet, n) equals oracle.mai_of_mws per group: MAI is 100 x the sum of ET / the sum of PET over the pixels
    that have both, NaN where the PET sum is not above 0, and ET and PET are the means over those pixels in mm (the stored 0.1 mm / 10).
    A pixel with only one of the two is out of both sums. (Pinned: ET 100 and PET 0 beside ET 50 and PET 100 gives MAI 150: a pixel with PET 0
    stays in the sums.)"""
    groups, n = case["groups"], case["n"]
    mai, mean_et, mean_pet = mws.window_moisture(groups, case["et"], case["pet"], n)
    want = [oracle.mai_of_mws(case["et"][groups == j].tolist(), case["pet"][groups == j].tolist(), [True] * int((groups == j).sum())) for j in range(n)]
    assert same(mai, [w[0] for w in want])
    assert same(mean_et, [w[1] / 10 for w in want]) and same(mean_pet, [w[2] / 10 for w in want])
    pinned = mws.window_moisture(np.zeros(2, dtype=np.int64), np.array([100.0, 50.0]), np.array([0.0, 100.0]), 1)
    assert pinned[0].tolist() == [150.0] and pinned[1].tolist() == [7.5] and pinned[2].tolist() == [5.0]


@SLOW
@given(fields=S.pixel_fields())
def test_IN3_mai_et_pet_in_layer(fields):
    """IN3 (in the layer). For each MWS and each window that counts: mai_<date> equals oracle.mai_of_mws over the MWS's cropland pixels, et_<date> and
    pet_<date> are the mean ET and PET of the cropland pixels with both, in mm (the stored 0.1 mm / 10) rounded to 2 decimals; None where
    there is no such pixel (and None for MAI where the PET sum is not above 0)."""
    layer, _ = run_layer(fields)
    for uid, row in layer.items():
        pixels = pixels_of(uid)
        crop = [bool(fields["crop"][r, c]) for c, r in pixels]
        for week in COUNTED:
            i = week - 19
            mai, mean_et, mean_pet = oracle.mai_of_mws([float(fields["et"][i][r, c]) for c, r in pixels],
                                                       [float(fields["pet"][i][r, c]) for c, r in pixels], crop)
            for name, want, digits in (("mai", mai, None), ("et", mean_et / 10, 2), ("pet", mean_pet / 10, 2)):
                got = row[column(SEASON, name, week)]
                if math.isnan(want):
                    assert got is None, (uid, name, week)
                elif digits is None:
                    assert got == pytest.approx(want, abs=1e-9)
                else:
                    assert abs(got - want) <= 0.005 + 1e-9 and round(got, 2) == got


@given(case=S.pixel_indicators())
def test_IN5_area_sown_directly(case):
    """IN5. mws.area_sown(groups, kharif, valid, normal_share, n) equals oracle.sown_of_mws per group, both the season share (sum of kharif cells / sum of
    valid cells) and area sown (that as a percent of the usual share, the sum of normal x valid cells / the sum of valid cells), over the
    pixels with valid cells, a normal and a count; area sown is NaN where the usual share is not above 0. It is not the mean of the pixels' own
    area sown: one pixel with 10 of 100 cells sown and one with 90 of 100, both with a normal of 0.5, give 50 / 50 x 100 = 100."""
    groups, n = case["groups"], case["n"]
    season, sown = mws.area_sown(groups, case["kharif"], case["valid"], case["normal_share"], n)
    want = [oracle.sown_of_mws(case["kharif"][groups == j], case["valid"][groups == j], case["normal_share"][groups == j]) for j in range(n)]
    assert same(season, [float(w[0]) for w in want]) and same(sown, [float(w[1]) for w in want])
    pinned = mws.area_sown(np.zeros(2, dtype=np.int64), np.array([10.0, 90.0]), np.array([100.0, 100.0]), np.array([0.5, 0.5]), 1)
    assert pinned[0].tolist() == [0.5] and pinned[1].tolist() == [100.0]


@SLOW
@given(fields=S.pixel_fields())
def test_IN5_area_sown_in_layer(fields):
    """IN5 (in the layer). percent_of_area_cropped_kharif_<y> equals oracle.sown_of_mws over ALL the MWS's pixels with valid cells, a normal and a count (the
    cropland mask is not used), None where the usual share is 0; kharif_cropped_sqkm_<y> is the season share x the MWS's area in km2
    (the area of the polygon on the equal-area sinusoidal grid, a pixel of 463.3 m a side) rounded to 4 decimals, None where no pixel counts."""
    layer, ws = run_layer(fields)
    for j, (uid, row) in enumerate(layer.items()):
        pixels = pixels_of(uid)
        season, sown = oracle.sown_of_mws([fields["kharif"][r, c] for c, r in pixels], [fields["valid"][r, c] for c, r in pixels],
                                          [fields["normal_share"][r, c] for c, r in pixels])
        got = row[f"percent_of_area_cropped_kharif_{SEASON}"]
        assert (got is None) == math.isnan(sown)
        if got is not None:
            assert got == pytest.approx(float(sown), abs=1e-9)
        area = (LAYOUT_BOX[uid][2] - LAYOUT_BOX[uid][0]) * (LAYOUT_BOX[uid][3] - LAYOUT_BOX[uid][1]) * PIXEL ** 2 / 1e6
        assert ws.area_km2[j] == pytest.approx(area, rel=1e-9)
        got = row[f"kharif_cropped_sqkm_{SEASON}"]
        assert (got is None) == (isinstance(season, float) and math.isnan(season))
        if got is not None:
            assert got == pytest.approx(float(season) * ws.area_km2[j], abs=5.1e-5) and round(got, 4) == got


def assert_without_cropland(row):
    """An MWS with no cropland pixel: no VCI, ET, PET, MAI, labels, weekly label or frequency, no causality; the rainfall columns, the
    trigger and area sown are there."""
    for week in COUNTED:
        for name in ("vci", "et", "pet", "mai", "weekly_label"):
            assert row[column(SEASON, name, week)] is None, (name, week)
    for name in ("drought_labels", "freq_of_drought", "intensity_of_drought"):
        assert all(value is None for key, value in row.items() if key.startswith(name)), name
    assert all(row[f"number_of_weeks_in_{c}_drought_{SEASON}"] is None for c in ("no", "mild", "moderate", "severe"))
    assert row[f"severe_moderate_drought_causality_{SEASON}"] is None and row[f"mild_drought_causality_{SEASON}"] is None


def test_IN8_no_cropland_columns():
    """IN8. crop=False everywhere (the world's rain: onset 18 June, 30 mm a week against a normal of 20): drought_labels, the week counts, the
    frequencies, weekly_label, vci, et, pet, mai and the causality are None; dryspell_length, total_dryspell_weeks, total_weeks,
    monsoon_onset, the rainfall columns of every window that counts (dryspell, deviation, class, SPI, trigger) and area sown are there
    (the layer's docstring: 'An MWS without cropland pixels gets the rainfall columns only')."""
    with mws_world(SEASON) as w:
        w.put_watersheds(LAYOUT)
        w.put_inputs(rain={"weekly": 30.0, "onset_day": 170}, cropland_={"crop": False})
        w.run_season()
        layer = w.read_layer()
    assert set(layer) == set(LAYOUT)
    for uid, row in layer.items():
        assert_without_cropland(row)
        assert row[f"monsoon_onset_{SEASON}"] == "2020-6-18" and row[f"total_weeks_{SEASON}"] == 19
        assert row[f"dryspell_length_{SEASON}"] == 0 and row[f"total_dryspell_weeks_{SEASON}"] == 0
        assert row[f"percent_of_area_cropped_kharif_{SEASON}"] == pytest.approx(100.0)
        assert row[f"kharif_cropped_sqkm_{SEASON}"] > 0
        for week in COUNTED:
            assert row[column(SEASON, "monthly_rainfall_deviation", week)] == pytest.approx(50.0)
            assert row[column(SEASON, "rfdev_class", week)] == "Normal rf" and row[column(SEASON, "dryspell", week)] == 0
            assert row[column(SEASON, "spi", week)] == 0.0 and row[column(SEASON, "meteorological_drought", week)] == 0


def test_IN9_stored_unrounded_values():
    """IN9. VCI, MAI, area sown, deviation and SPI are written as computed, so a value just below a limit does not read as the limit (and agree with
    the class and trigger written beside them); ET and PET are written to 2 decimals and kharif km2 to 4. One MWS with rain 8.000002 mm a week against
    a normal of 20 (deviation -59.99999), SPI -1.4996, VCI 59.99999, MAI 49.99999, area sown 84.99999, ET 12.3456 mm, PET 23.4567 mm and 0.123456789 km2
    sown: each column holds the number as computed and not its rounding (which would be -60.0, -1.5, 60.0, 50.0 and 85.0, a different
    side of the limit, and a trigger or class that the stored values would not give)."""
    rain = mws.mws_rain(SEASON, np.array([170.0]), np.full((52, 1), 8.000002), np.full((52, 1), 20.0), np.full((22, 1), -1.4996))
    vci, mai, sown = np.full((22, 1), 59.99999), np.full((22, 1), 49.99999), np.array([84.99999])
    et, pet = np.full((22, 1), 12.3456), np.full((22, 1), 23.4567)
    labels, summary = mws.mws_classes(rain, vci, mai, sown, np.array([True]))
    columns = {name: values[0] for name, _, values in mws.layer_columns(SEASON, rain, labels, summary, np.array([0.123456789]), sown)}
    columns.update({name: values[0] for name, _, values in mws.window_columns(SEASON, rain, labels, vci, et, pet, mai)})
    date = mws.window_date(SEASON, 25)
    assert columns[f"monthly_rainfall_deviation_{date}"] == pytest.approx(-59.99999, abs=1e-6) and columns[f"monthly_rainfall_deviation_{date}"] != -60.0
    assert columns[f"spi_{date}"] == -1.4996 and columns[f"vci_{date}"] == 59.99999 and columns[f"mai_{date}"] == 49.99999
    assert columns[f"percent_of_area_cropped_kharif_{SEASON}"] == 84.99999
    assert columns[f"et_{date}"] == 12.35 and columns[f"pet_{date}"] == 23.46 and columns[f"kharif_cropped_sqkm_{SEASON}"] == 0.1235
    assert columns[f"meteorological_drought_{date}"] == 0 or columns[f"monthly_rainfall_deviation_{date}"] > -60
