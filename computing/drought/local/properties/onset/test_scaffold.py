"""Checks that the scaffolding itself works, so a failing property test points at the code and not at the helpers.
These run (they are not marked to_write)."""
import datetime as dt
import math

import numpy as np
import pytest
from hypothesis import given, settings, strategies as st

from computing.drought.local import onset
from computing.drought.local.properties import reference
from computing.drought.local.properties.onset import oracle, strategies as S
from computing.drought.local.properties.onset.world import COLS, ROWS, TRANSFORM, make_year, tiny_world


# ---- strategies ------------------------------------------------------------------------------------------------------

@given(case=S.station_rain())
def test_station_rain_has_one_row_per_day_read_and_12_stations(case):
    year, days, rain = case
    assert rain.shape == (len(days), 12) and days[0].year == year


@given(case=S.station_rain())
def test_the_oracle_and_the_code_agree_that_a_kerala_date_exists_or_not(case):
    """Not a property of the code: it checks that the generator gives rain the oracle can read."""
    _, days, rain = case
    try:
        want = reference.kerala_date(rain.tolist(), days)
    except ValueError:
        want = None
    try:
        got = onset.kerala_date(rain, days)
    except ValueError:
        got = None
    assert got == want


def test_the_station_generator_produces_both_cases():
    """Over many draws, some years have a Kerala date and some have none (else the properties would test one branch)."""
    found = []

    @settings(max_examples=150, database=None)
    @given(case=S.station_rain())
    def draw(case):
        _, days, rain = case
        try:
            reference.kerala_date(rain.tolist(), days)
            found.append(True)
        except ValueError:
            found.append(False)

    draw()
    assert any(found) and not all(found)


@given(case=S.pair_cases())
def test_pair_cases_have_matching_shapes(case):
    area, first_doy, threshold, earliest = case
    assert area.shape[1] == len(threshold) == len(earliest) and 120 <= first_doy <= 130


@given(case=S.rain_fields())
def test_rain_fields_have_matching_shapes(case):
    daily, india = case
    assert daily.shape[1:] == india.shape


# ---- the oracle ------------------------------------------------------------------------------------------------------

def test_the_oracle_region_table_matches_the_primer_values_it_was_copied_from():
    assert sorted(oracle.PRIMER_REGIONS) == [1, 2, 3, 4, 5, 6, 7]


@given(lags=st.lists(st.one_of(st.integers(0, 60).map(float), st.just(math.nan)), max_size=12))
def test_the_oracle_median_agrees_with_numpy(lags):
    want = float(np.nanmedian(lags)) if any(not math.isnan(x) for x in lags) else 0.0
    assert oracle.median_lag(lags) == pytest.approx(want)


# ---- the synthetic world ---------------------------------------------------------------------------------------------

def test_the_stations_are_inside_the_tiny_grid_and_distinct():
    rows, cols = onset.station_cells(TRANSFORM)
    assert len(set(zip(rows.tolist(), cols.tolist()))) == 12
    assert rows.min() >= 0 and rows.max() < ROWS and cols.min() >= 0 and cols.max() < COLS


def test_the_stations_sit_at_the_centres_of_0_05_degree_cells():
    assert len(onset.KERALA_STATIONS) == 12
    for lon, lat in onset.KERALA_STATIONS.values():
        assert round((lon * 20) % 1, 6) == 0.5 and round((lat * 20) % 1, 6) == 0.5


def test_make_year_puts_the_kerala_pair_on_the_stations_and_nowhere_else_unless_asked():
    year = 1990
    daily = make_year(year, kerala_pair_start=30)
    days = onset.onset_days(year)
    rows, cols = onset.station_cells(TRANSFORM)
    assert onset.kerala_date(daily[:, rows, cols], days) == days[31].timetuple().tm_yday
    assert daily[29].max() == 0 and daily[32].max() == 0


def test_a_world_runs_the_season_end_to_end_and_the_lags_are_readable():
    season = 1985
    with tiny_world(season, lag_days={y: 10 for y in range(1981, season)}, year_rain=make_year(season, kerala_pair_start=20)) as w:
        assert float(np.nanmax(onset.usual_lag(w.paths, season))) == 10.0
        result = onset.season_onset(w.paths, w.season, w.read_day)
    assert result["day"].shape == (ROWS, COLS)
    assert result["kerala"] == onset.onset_days(season)[21].replace(year=season)
    assert (result["source"] > 0).all()                        # every cell is land and got a source


def test_the_world_is_removed_afterwards():
    with tiny_world(1983, lag_days={1981: 1, 1982: 2}) as w:
        folder = w.paths.data_dir
        assert onset.lag_file(w.paths, 1981).is_file()
    assert not folder.exists()
