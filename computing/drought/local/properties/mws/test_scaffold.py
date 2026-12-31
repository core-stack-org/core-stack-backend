"""Checks that the scaffolding itself works, so a failing property test points at the code and not at the helpers.
These run (they are not marked to_write)."""
import math

import numpy as np
import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

from computing.drought.local import mws
from computing.drought.local.properties.mws import oracle, strategies as S
from computing.drought.local.properties.mws.world import CHIRPS_TRANSFORM, SIZE, cell_of_pixel, mws_world, rect

SLOW = settings(max_examples=10, deadline=None, suppress_health_check=list(HealthCheck), database=None)


# ---- strategies ---------------------------------------------------------------------------------------------------------

@given(layout=S.layouts())
def test_layouts_are_disjoint_rectangles(layout):
    seen = set()
    for corners in layout.values():
        inside, edge = oracle.centre_pixels(corners)
        assert not edge and not (inside & seen)
        seen |= inside


def test_layouts_reach_a_thin_mws():
    found = []

    @settings(max_examples=200, database=None)
    @given(layout=S.layouts())
    def draw(layout):
        found.extend(not oracle.centre_pixels(c)[0] for c in layout.values())

    draw()
    assert any(found) and not all(found)


@SLOW
@given(case=S.grouped_values())
def test_grouped_values_line_up(case):
    groups, values, weights, n = case
    assert groups.shape == values.shape == weights.shape and (groups < n).all() and (weights >= 1).all()


@SLOW
@given(fields=S.cell_fields())
def test_cell_fields_fit_the_world(fields):
    assert fields["weekly"].shape == fields["normal"].shape == (52, 4, 4) and fields["spi"].shape == (22, 4, 4)
    assert fields["onset_day"].shape == (4, 4)


@SLOW
@given(fields=S.pixel_fields())
def test_pixel_fields_fit_the_world(fields):
    assert fields["vci"].shape == (22, SIZE, SIZE) and fields["crop"].shape == (SIZE, SIZE) and fields["crop"].dtype == bool


@SLOW
@given(case=S.indicator_cases())
def test_indicator_cases_run(case):
    onset, weekly, normal, spi, vci, mai, sown, has_crop = case
    rain = mws.mws_rain(2020, onset, weekly, normal, spi)
    labels, summary = mws.mws_classes(rain, vci, mai, sown, has_crop)
    assert labels.shape[1] == 3 and summary.shape[1] == 3


# ---- the oracle -------------------------------------------------------------------------------------------------------------

def test_oracle_pixels_by_centre():
    inside, edge = oracle.centre_pixels(rect(0.25, 0.25, 2.75, 1.75))
    assert inside == {(c, r) for c in range(3) for r in range(2)} and not edge          # centres at .5, 1.5, 2.5 across; .5, 1.5 down
    assert oracle.centre_pixels(rect(0.75, 0.75, 1.25, 1.25))[0] == set()               # thinner than a pixel, no centre inside
    assert oracle.touched_pixels(rect(0.75, 0.75, 1.25, 1.25)) == {(0, 0), (1, 0), (0, 1), (1, 1)}
    assert oracle.position(rect(0, 0, 2, 2), 1, 0) == "edge"


def test_oracle_weighted_cell_mean():
    assert oracle.cell_mean([2, 1, 0], [10.0, 40.0, 999.0]) == 20.0                   # (2 x 10 + 1 x 40) / 3; the cell with no pixel is out
    assert oracle.cell_mean([1, 1], [4.0, math.nan]) == 4.0
    assert math.isnan(oracle.cell_mean([1, 1], [math.nan, math.nan])) and math.isnan(oracle.cell_mean([0, 0], [1.0, 2.0]))


def test_oracle_dry_weeks_from_mean():
    # two cells of one pixel each: one dry all season, one wet; the mean (rain 15, normal 40) is not below half of the normal (20)... 15 < 20: dry
    weekly = [[0.0, 30.0]] * 52
    normal = [[40.0, 40.0]] * 52
    out = oracle.mws_rain(2020, [1, 1], weekly, normal, [[0.0, 0.0]] * 22, [170.0, 170.0])
    assert out["dry"] == [True] * 52 and out["dry_spell_weeks"] == 19 and out["longest_dry_spell"] == 19
    weekly = [[0.0, 50.0]] * 52                                                      # mean 25: not dry, though one cell is dry every week
    out = oracle.mws_rain(2020, [1, 1], weekly, normal, [[0.0, 0.0]] * 22, [170.0, 170.0])
    assert out["dry"] == [False] * 52 and out["dry_spell_weeks"] == 0


def test_oracle_area_sown_ratio():
    season, sown = oracle.sown_of_mws([10, 0], [100, 100], [0.2, 0.2])
    assert season == pytest.approx(0.05) and float(sown) == pytest.approx(25.0)
    assert math.isnan(oracle.sown_of_mws([5], [10], [0.0])[1]) and math.isnan(oracle.sown_of_mws([0], [0], [0.5])[0])


def test_oracle_combination_text():
    assert oracle.combination(2, False, True, True, 1, 2, 0) == "moderate: scanty rain + SPI; VCI moderate, MAI severe, area sown normal"
    assert oracle.top_three([("a", 1, 3), ("b", 2, 3), ("c", 1, 5), ("d", 1, 1), ("e", 3, 1)]) == {"c": 5, "b": 3, "a": 3}


# ---- the world -------------------------------------------------------------------------------------------------------------

def test_world_pixels_per_mws():
    with mws_world() as w:
        polygons = {"a": rect(0.25, 0.25, 6.75, 6.75), "b": rect(8.25, 0.25, 12.75, 6.75), "tiny": rect(15.1, 15.1, 15.4, 15.4)}
        w.put_watersheds(polygons)
        ws = w.watersheds()
        got = {uid: {(int(c), int(r)) for c, r, m in zip(ws.col, ws.row, ws.mws) if m == i} for i, uid in enumerate(ws.uid)}
    assert got["a"] == oracle.centre_pixels(polygons["a"])[0] and got["b"] == oracle.centre_pixels(polygons["b"])[0]
    assert got["tiny"] == {(15, 15)} == oracle.touched_pixels(polygons["tiny"]) & {(15, 15)}
    assert (ws.area_km2 > 0).all()


def test_cell_weights_count_pixels():
    with mws_world() as w:
        polygons = {"a": rect(0.25, 0.25, 12.75, 12.75)}
        w.put_watersheds(polygons)
        ws = w.watersheds()
        weights = ws.cell_weights(w.grid, CHIRPS_TRANSFORM, (4, 4))
    expected = np.zeros(16)
    for c, r in oracle.centre_pixels(polygons["a"])[0]:
        row, col = cell_of_pixel(c, r)
        expected[row * 4 + col] += 1
    assert weights.shape == (1, 16) and weights.toarray()[0].tolist() == expected.tolist() and expected.sum() == 169


def test_layer_runs_on_the_world():
    with mws_world(2020) as w:
        w.put_watersheds({"a": rect(0.25, 0.25, 6.75, 6.75), "b": rect(8.25, 0.25, 12.75, 6.75)})
        w.put_inputs(rain={"weekly": 30.0}, indicators={"vci": 70})
        w.run_season()
        layer = w.read_layer()
    assert set(layer) == {"a", "b"}
    row = layer["a"]
    assert row["monsoon_onset_2020"] == "2020-6-18" and row["dryspell_length_2020"] == 0
    assert row["vci_2020-6-18"] == 70.0 and row["vci_2020-5-21"] is None              # empty before the onset week
    assert mws.geoserver_column("monthly_rainfall_deviation_2020-6-18") and mws.causality_column("mild_drought_causality_2020")
    assert layer["a"]["uid"] == "a" and layer["b"]["area_in_ha"] == 1.0


# ---- the aggregation functions (extracted from season_layer) ---------------------------------------------------------------------

@SLOW
@given(case=S.pixel_indicators())
def test_indicators_feed_helpers(case):
    groups, n = case["groups"], case["n"]
    mai, et, pet = mws.window_moisture(groups, case["et"], case["pet"], n)
    season_share, sown = mws.area_sown(groups, case["kharif"], case["valid"], case["normal_share"], n)
    assert mai.shape == et.shape == pet.shape == season_share.shape == sown.shape == (n,)
    crop = [True] * len(groups)
    for g in range(n):
        members = [i for i, group in enumerate(groups) if group == g]
        want_mai, want_et, want_pet = oracle.mai_of_mws([case["et"][i] for i in members], [case["pet"][i] for i in members], [True] * len(members))
        assert (math.isnan(mai[g]) and math.isnan(want_mai)) or mai[g] == pytest.approx(want_mai)
        assert (math.isnan(et[g]) and math.isnan(want_et)) or et[g] == pytest.approx(want_et / 10)
        want_season, want_sown = oracle.sown_of_mws([case["kharif"][i] for i in members], [case["valid"][i] for i in members],
                                                    [case["normal_share"][i] for i in members])
        assert (math.isnan(sown[g]) and math.isnan(float(want_sown))) or sown[g] == pytest.approx(float(want_sown))
