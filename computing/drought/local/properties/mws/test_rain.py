"""The rain of an MWS (primer 2.9, "rain").

Each pixel takes the value of the CHIRPS cell holding its centre; the MWS's value is the mean over its pixels (mws.cell_mean with the
sparse weights: pixels per cell; cells with no value skipped):
    weekly rain and the weekly normal   the MWS's mean rain and mean normal per week
    dry weeks, dry spells               worked out FROM THOSE MEANS (a week is dry if the mean rain is below half of the mean normal),
                                        not by averaging the cells' own dry weeks
    deviation                           from the window totals of the means
    SPI                                 the mean of the cells' SPI (each cell's SPI was fitted for that cell), not an SPI of the mean rain
    onset                               the weighted median of the cells' onset days (weights = pixels per cell)
    trigger                             dry spell, scanty rain, or SPI below -1.5, on these MWS values
Start from: S.cell_fields() (weekly rain in blocks of 4 weeks so dry spells occur, normals 0/20/40, SPI in quarters, onset days), the
world (put_rain, run_season, read_layer, column), oracle.mws_rain and oracle.cell_mean. oracle.mws_rain is the whole rain of one MWS
from its cells' values.
"""
import datetime as dt
import math

import numpy as np
import pytest
from hypothesis import HealthCheck, assume, given, settings, strategies as st
from rasterio.transform import from_origin
from scipy import sparse

from computing.drought.local import mws
from computing.drought.local.properties import reference
from computing.drought.local.properties.mws import oracle, strategies as S
from computing.drought.local.properties.mws.world import cell_counts, column, mws_world, rect

SLOW = settings(max_examples=10, deadline=None, suppress_health_check=list(HealthCheck))
SEASON = 2020
ONSET_DAY = 170                                                           # 18 June: the window of week 25 is the first that counts
LAYOUT = {"a": rect(0.25, 0.25, 12.75, 12.75), "b": rect(14.25, 0.25, 22.75, 10.75), "c": rect(0.25, 14.25, 9.75, 22.75)}


def run_layer(fields, onset_day=ONSET_DAY):
    """The layer of the three watersheds above, with the rain fields; and the cells' pixel counts of each, from the oracle's pixels."""
    with mws_world(SEASON) as w:
        w.put_watersheds(LAYOUT)
        w.put_inputs(rain={"weekly": fields["weekly"], "onset_day": onset_day, "spi": fields["spi"]})
        w.run_season(normals=w.normals(fields["normal"]))
        layer = w.read_layer()
    counts = {uid: cell_counts(oracle.centre_pixels(corners)[0]) for uid, corners in LAYOUT.items()}
    return layer, counts


def cells(array, counts):
    """The 4 x 4 field flattened to 16 cells; for a stack (n, 4, 4) one list of 16 per layer."""
    return [list(map(float, plane.ravel())) for plane in array] if array.ndim == 3 else list(map(float, array.ravel()))


def assume_no_half_ties(fields, counts):
    """Leave out the examples with a week whose mean rain is within 1e-9 of half its mean normal (the float tie of RN1)."""
    for uid in counts:
        rain, normal = (np.array([oracle.cell_mean(counts[uid], band.ravel().tolist()) for band in fields[name]]) for name in ("weekly", "normal"))
        assume(not (np.abs(rain - normal / 2) <= 1e-9).any())


def changed(fields, **replace):
    """A copy of the fields with some of the arrays replaced."""
    return {**{k: v.copy() for k, v in fields.items()}, **replace}


# Written examples, the second idea.
@SLOW
@given(fields=S.cell_fields())
def test_RN1_dry_spells_from_mean_rain(fields):
    """RN1. For each MWS: the season's longest dry spell and weeks in dry spells (from the onset week to week 43) equal those of the
    weeks that are dry on the MWS's mean weekly rain against its mean weekly normal (oracle.mws_rain), whatever the cells' own dry
    weeks are. (A cell dry every week, beside a wet cell, can give a mean that is not dry.)
    Finding, left out of the comparison: a week whose mean rain is exactly half its mean normal is not dry ('below 50%'), but rules.dry_weeks
    works out normal * 50 / 100 and that can round up: a normal of 40/13 = 3.0769... and a rain of 20/13 give dry = True (found by Hypothesis,
    on a mean over 13 pixels; whole-number or quarter values are exact and do not show it). Weeks within 1e-9 of half are skipped here."""
    layer, counts = run_layer(fields)
    assume_no_half_ties(fields, counts)
    for uid, row in layer.items():
        expected = oracle.mws_rain(SEASON, counts[uid], cells(fields["weekly"], counts[uid]), cells(fields["normal"], counts[uid]),
                                   cells(fields["spi"], counts[uid]), [float(ONSET_DAY)] * 16)
        assert row[f"dryspell_length_{SEASON}"] == expected["longest_dry_spell"]
        assert row[f"total_dryspell_weeks_{SEASON}"] == expected["dry_spell_weeks"]


@SLOW
@given(fields=S.cell_fields())
def test_RN2_spi_is_mean_of_cells(fields):
    """RN2. For each window that counts: the MWS's SPI equals the mean of its cells' SPI weighted by pixels per cell (not an SPI of the mean
    rain, and cells with no pixel of the MWS are left out)."""
    layer, counts = run_layer(fields)
    for uid, row in layer.items():
        for week in mws.LAYER_WINDOWS:                                              # weeks 21..40: 19 and 20 never count and have no columns
            i = week - 19
            if week < 25:
                assert row[column(SEASON, "spi", week)] is None                      # before the onset week: no value
            else:
                expected = oracle.cell_mean(counts[uid], cells(fields["spi"], counts[uid])[i])
                assert row[column(SEASON, "spi", week)] == pytest.approx(expected, abs=1e-9)


@SLOW
@given(fields=S.cell_fields())
def test_RN3_pixel_weighted_mean(fields):
    """RN3. The MWS's values are pixel-weighted means over the CHIRPS cells: put other numbers (rain 500 mm a week, a normal of 7, SPI 2.5, onset day 150)
    in every cell that holds none of an MWS's pixels (the whole outer ring of the 4 x 4 grid, and for each MWS the cells that hold only the other
    MWS's): every column of that MWS is exactly as it was. And in the other direction, pinned: with the same rain everywhere (30 mm against a
    normal of 20) every MWS has a deviation of 50% and SPI 0; add 100 mm a week to a cell that holds many pixels of the MWS and its deviation
    moves (to 50 + 100 x 4 / ... the share of the cell's pixels times 500%) while an MWS with no pixel in that cell keeps 50.
    A mean of equal values is that value (one weight matrix serves rain, normal and SPI)."""
    layer, counts = run_layer(fields)
    for uid in LAYOUT:
        empty = [k for k in range(16) if counts[uid][k] == 0]
        weekly, normal, spi, onset = (fields[name].copy() for name in ("weekly", "normal", "spi", "onset_day"))
        for k in empty:
            r, c = divmod(k, 4)
            weekly[:, r, c], normal[:, r, c], spi[:, r, c], onset[r, c] = 500.0, 7.0, 2.5, 150.0
        other, _ = run_layer(changed(fields, weekly=weekly, normal=normal, spi=spi, onset_day=onset))
        assert other[uid] == layer[uid], uid


def test_RN3_moves_with_the_cells():
    """RN3 (the other direction)."""
    base = np.full((52, 4, 4), 30.0)
    spi = np.zeros((22, 4, 4))
    onset = np.full((4, 4), 170.0)
    layer, counts = run_layer({"weekly": base, "normal": np.full((52, 4, 4), 20.0), "spi": spi, "onset_day": onset})
    date = mws.window_date(SEASON, 25)
    assert all(row[f"monthly_rainfall_deviation_{date}"] == pytest.approx(50.0) and row[f"spi_{date}"] == 0.0 for row in layer.values())
    busy = int(np.argmax(counts["a"]))
    r, c = divmod(busy, 4)
    wet = base.copy()
    wet[:, r, c] += 100.0
    moved, _ = run_layer({"weekly": wet, "normal": np.full((52, 4, 4), 20.0), "spi": spi, "onset_day": onset})
    for uid in LAYOUT:
        share = counts[uid][busy] / sum(counts[uid])
        want = (30.0 + 100.0 * share - 20.0) / 20.0 * 100
        assert moved[uid][f"monthly_rainfall_deviation_{date}"] == pytest.approx(want, abs=1e-9)
    assert moved["a"][f"monthly_rainfall_deviation_{date}"] > 50.0


@SLOW
@given(fields=S.cell_fields())
def test_RN4_deviation_and_trigger(fields):
    """RN4. For each MWS and each window that counts: monthly_rainfall_deviation_<date> = (the total of the MWS's mean rain over the 4 weeks - the total of its
    mean normal) / the normal total x 100, not the mean of the cells' deviations, None where the mean normal total is 0; and
    meteorological_drought_<date> = 1 if the window is a dry spell (from the MWS means), or the deviation is -60 or worse, or the MWS's SPI is
    below -1.5, else 0 (oracle.mws_rain's deviation and trigger). Examples with a week at exactly half the normal, as in RN1, are left out."""
    layer, counts = run_layer(fields)
    assume_no_half_ties(fields, counts)
    for uid, row in layer.items():
        expected = oracle.mws_rain(SEASON, counts[uid], cells(fields["weekly"], counts[uid]), cells(fields["normal"], counts[uid]),
                                   cells(fields["spi"], counts[uid]), [float(ONSET_DAY)] * 16)
        for week in mws.LAYER_WINDOWS:
            i = week - 19
            if week < 25:
                assert row[column(SEASON, "monthly_rainfall_deviation", week)] is None and row[column(SEASON, "meteorological_drought", week)] is None
                continue
            want = expected["deviation"][i]
            assume(math.isnan(want) or abs(want + 60) > 1e-9)                     # a deviation within rounding of -60 may fall either side
            got = row[column(SEASON, "monthly_rainfall_deviation", week)]
            assert (got is None) == math.isnan(want)
            if got is not None:
                assert got == pytest.approx(want, rel=1e-9, abs=1e-9)
            assert row[column(SEASON, "meteorological_drought", week)] == int(expected["trigger"][i]), (uid, week)


@given(season=st.sampled_from([2019, 2020, 2021, 2024]))
def test_RN7_onset_day_to_week(season):
    """RN7 (the day to the week). mws_rain turns the onset day of the year into the week of that day, for every day of the year: week 1 from 1 January,
    29 February in a leap year in week 9, 5 March (day 64, or 65 in a leap year) the first day of week 10, 24 to 31 December in
    week 52 (day 366 of a leap year too). (The same mapping exists in onset.season_onset; keep the two identical.)"""
    days = np.arange(1, 367 if season % 4 == 0 else 366, dtype=float)
    rain = mws.mws_rain(season, days, np.zeros((52, len(days))), np.ones((52, len(days))), np.zeros((22, len(days))))
    assert rain["onset_week"].tolist() == [oracle.week_of_day(season, d) for d in days]
    assert rain["onset_week"][0] == 1 and rain["onset_week"][-1] == 52
    leap = season % 4 == 0
    assert rain["onset_week"][62 + leap] == 9 and rain["onset_week"][63 + leap] == 10                  # 4 March, 5 March
    assert not leap or rain["onset_week"][59] == 9                                                  # 29 February


@SLOW
@given(fields=S.cell_fields())
def test_RN7_onset_weighted_median(fields):
    """RN7. monsoon_onset_<year> is the date of the weighted median of the cells' onset days (pixels per cell as weights; cells without an onset skipped):
    a day that occurs in some cell holding the MWS's pixels, not an average, and total_weeks_<y> counts from the week of that day; with no cell
    having an onset the MWS has no onset and its onset, total weeks, dry spells and window columns are all empty."""
    layer, counts = run_layer(fields, onset_day=fields["onset_day"])
    days = fields["onset_day"].ravel().tolist()
    for uid, row in layer.items():
        have = [days[k] for k in range(16) if counts[uid][k] > 0 and not math.isnan(days[k])]
        want = oracle.onset_day_of(counts[uid], days)
        if not have:
            assert math.isnan(want)
            assert row[f"monsoon_onset_{SEASON}"] is None and row[f"total_weeks_{SEASON}"] is None
            assert row[f"dryspell_length_{SEASON}"] is None and row[f"total_dryspell_weeks_{SEASON}"] is None
            assert all(value is None for key, value in row.items() if key.startswith(("monthly_rainfall_deviation_", "spi_", "dryspell_", "weekly_label_")))
            continue
        assert want in have
        date = dt.date(SEASON, 1, 1) + dt.timedelta(days=int(want) - 1)
        assert row[f"monsoon_onset_{SEASON}"] == f"{date.year}-{date.month}-{date.day}"
        assert row[f"total_weeks_{SEASON}"] == 43 - oracle.week_of_day(SEASON, want) + 1


def day_of_week(season, week):
    return (dt.date(season, 3, 5) + dt.timedelta(days=7 * (week - 10)) - dt.date(season, 1, 1)).days + 1


def rain_with_dry(weeks, onset_week):
    """mws_rain of one MWS whose weeks `weeks` (1-52) have no rain (against a normal of 20) and the rest 30; onset on the first day of onset_week."""
    weekly = np.full((52, 1), 30.0)
    weekly[[w - 1 for w in weeks]] = 0.0
    return mws.mws_rain(SEASON, np.array([float(day_of_week(SEASON, onset_week))]), weekly, np.full((52, 1), 20.0), np.zeros((22, 1)))


@given(dry=st.lists(st.booleans(), min_size=52, max_size=52), onset_week=st.integers(21, 30))
def test_RN9_dry_spells_onset_to_week_43(dry, onset_week):
    """RN9. Dry spells are counted from the onset week to week 43: for any dry weeks, the weeks in dry spells (runs of 4 or more) and the longest spell
    are those of reference's counts over weeks onset..43 alone, and making every week before the onset week and every week after week 43 wet
    changes nothing (a run that starts before the onset week counts only from the onset week). Pinned: dry weeks 19-26 with onset in week 28 give
    no spell; dry weeks 41-52 with onset in week 25 give none (only 41-43, three weeks, count); dry weeks 24-29 with onset in week 26 give a spell
    of 4 weeks (26-29)."""
    weeks = [w for w in range(1, 53) if dry[w - 1]]
    rain = rain_with_dry(weeks, onset_week)
    inside = [w in weeks for w in range(onset_week, 44)]
    assert (rain["dry_spell_weeks"][0], rain["longest_dry_spell"][0]) == (reference.dry_spell_total(inside), reference.longest_dry_spell(inside))
    trimmed = rain_with_dry([w for w in weeks if onset_week <= w <= 43], onset_week)
    assert (trimmed["dry_spell_weeks"][0], trimmed["longest_dry_spell"][0]) == (rain["dry_spell_weeks"][0], rain["longest_dry_spell"][0])


def test_RN9_pinned():
    for weeks, onset_week, want in ((range(19, 27), 28, (0, 0)), (range(41, 53), 25, (0, 0)), (range(24, 30), 26, (4, 4))):
        rain = rain_with_dry(list(weeks), onset_week)
        assert (rain["dry_spell_weeks"][0], rain["longest_dry_spell"][0]) == want, (list(weeks), onset_week)


def test_RN11_no_chirps_pixels():
    """RN11. All of an MWS's pixels outside the CHIRPS grid (cell_weights drops them, so its row of weights is empty): no rain value, no onset, so every
    rainfall column and every class column is None, and the layer still has the MWS with its attributes; area sown is still there.
    Observation: cell_mean skips a cell's NaN band by band, so when one cell has NaN rain but a normal, the rain mean uses the other cells
    while the normal mean uses all of them: pinned with rain [NaN, 10] and a normal of [20, 20] in two cells of equal weight, the means are
    10 and 20 (over different cells). Question for the maintainers: can the rain and the normal be missing in different cells?"""
    with mws_world(SEASON) as w:
        w.put_watersheds(LAYOUT)
        w.put_inputs(rain={"weekly": 30.0, "onset_day": 170})
        ws = w.watersheds()
        away = ws.cell_weights(w.grid, from_origin(90.0, 20.05, 0.05, 0.05), (4, 4))                  # a CHIRPS grid far east of the block
        assert away.nnz == 0
        mws.season_layer(w.paths, SEASON, ws, away, w.normals())
        layer = w.read_layer()
    assert set(layer) == set(LAYOUT)
    for row in layer.values():
        for name, value in row.items():
            if name.startswith(("monsoon_onset", "dryspell_length", "total_dryspell", "total_weeks", "monthly_rainfall", "spi_", "meteorological",
                                "rfdev_class", "dryspell_", "drought_labels", "weekly_label", "freq_of", "intensity_of", "number_of_weeks")):
                assert value is None, name
        assert row[f"percent_of_area_cropped_kharif_{SEASON}"] == pytest.approx(100.0)
    weights = sparse.csr_matrix(np.array([[1.0, 1.0]]))
    assert mws.cell_mean(weights, np.array([[[np.nan, 10.0]]])).tolist() == [[10.0]]
    assert mws.cell_mean(weights, np.array([[[20.0, 20.0]]])).tolist() == [[20.0]]


def test_RN12_normal_from_weekly_files():
    """RN12. mws.run works out the weekly normal as the stage does: the mean of the weekly files of the years from RAIN_RECORD_START (1981) to the year
    before the season, divided by the years loaded; the season's own file is not in it; and seasons done in one run each get their own
    normal (the running total grows). Weekly rain of 1981 + k is 1 + k mm a week, 39 files to 2019, so 2020's normal is 20 and the 2020
    deviation (30 mm a week) is 50; 2021's normal is (780 + the 30 of 2020) / 40 = 20.25 and its deviation (30 mm) 48.148...; a second run
    writes nothing (the layers are current)."""
    with mws_world(2020) as w:
        w.put_chirps_day()
        w.put_manifest()
        w.put_watersheds(LAYOUT)
        w.put_history(lambda year: year - 1980)
        for season in (2020, 2021):
            w.season = season
            w.put_inputs(rain={"weekly": 30.0, "onset_day": 170})
        assert w.run([2020, 2021]) == [2020, 2021]
        for season, normal in ((2020, 20.0), (2021, 20.25)):
            w.season = season
            date = mws.window_date(season, 25)
            for row in w.read_layer().values():
                assert row[f"monthly_rainfall_deviation_{date}"] == pytest.approx((30.0 - normal) / normal * 100, abs=1e-9)
        assert w.run([2020, 2021]) == []
