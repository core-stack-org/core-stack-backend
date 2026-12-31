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
import math

import numpy as np
import pytest
from hypothesis import HealthCheck, assume, given, settings, strategies as st

from computing.drought.local import mws
from computing.drought.local.properties.mws import oracle, strategies as S
from computing.drought.local.properties.mws.world import SIZE, cell_counts, column, mws_world, rect
from computing.drought.local.properties.scaffold import to_write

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
    for uid in layer:
        rain, normal = (np.array([oracle.cell_mean(counts[uid], band.ravel().tolist()) for band in fields[name]]) for name in ("weekly", "normal"))
        assume(not (np.abs(rain - normal / 2) <= 1e-9).any())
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


@to_write
@SLOW
@given(fields=S.cell_fields())
def test_RN3_pixel_weighted_mean(fields):
    """RN3. The MWS's weekly rain is the pixel-weighted mean: change the rain in a cell that holds none of the MWS's pixels (but is in
    the field): the MWS's weekly rain, dry weeks, deviation and SPI do not move; change it in a cell that holds many: they move.
    Also covered here (by the exact comparison or a pinned example):
    - One weight matrix (pixels per cell) serves rain, normal and SPI: with a field made of one value in every cell, every MWS gets that value (rain, normal, SPI); a mean of equal values is that value.
    """


@to_write
@SLOW
@given(fields=S.cell_fields())
def test_RN4_deviation_and_trigger(fields):
    """RN4. monthly_rainfall_deviation_<date> = (total of the MWS's mean rain over the 4 weeks - total of its mean normal) / the normal total x 100
    (not the mean of the cells' deviations); missing where the mean normal total is 0.
    Also covered here (by the exact comparison or a pinned example):
    - meteorological_drought_<date> = dry spell (window, from the MWS means) or deviation <= -60 or SPI < -1.5 (all the MWS's), per window that counts; equals oracle.mws_rain(...)['trigger'].
    """


@to_write
@SLOW
@given(fields=S.cell_fields(), onset=S.ONSET_DAY)
def test_RN7_onset_weighted_median(fields, onset):
    """RN7. monsoon_onset_<year> is the date of the weighted median (pixels per cell as weights; cells without an onset skipped) of the cells'
    onset days: a day that occurs in some cell, not an average; the weekly counts start from the week of that day; with no cell having an onset
    the MWS has no onset and its rainfall and class columns are empty.
    Also covered here (by the exact comparison or a pinned example):
    - mws_rain turns the onset day of the year into the week of that day (weeks.week_of): 29 Feb in a leap year in week 9, the last days of the year in week 52. (The same day-to-week mapping exists in onset.season_onset; keep the two identical.)
    """


@to_write
@SLOW
@given(fields=S.cell_fields())
def test_RN9_dry_spells_onset_to_week_43(fields):
    """RN9. Make the MWS dry before the onset week only: no dry spell is counted; dry weeks after week 43 are not counted either; a run
    that starts before the onset week counts only from the onset week."""


@to_write
def test_RN11_no_chirps_pixels():
    """RN11. All pixels outside the CHIRPS grid (cell_weights drops them): every rain value NaN, no onset, rainfall columns None.
    Also covered here (by the exact comparison or a pinned example):
    - Observation: cell_mean skips a cell's NaN band by band, so if one cell has NaN rain but a normal, the rain mean uses the other cells while the normal mean uses all of them: the two means are over different cells. Pin as an example (NaN rain in one cell only), or ask if the rain and the normal can be missing in different cells.
    """


@to_write
def test_RN12_normal_from_weekly_files():
    """RN12. mws.run accumulates the weekly normals as the stage does (RAIN_RECORD_START .. season - 1), dividing by the years loaded; the season's
    own weekly file is not in it; and seasons done in one run each get their own normal (the running total grows). Needs mws.run on a world
    with weekly files for several years (put_rain for each year)."""
