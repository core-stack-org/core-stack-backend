"""The whole onset step: `onset.season_onset(paths, season, read_day)` on the tiny synthetic India (world.py).

Build a world with tiny_world(season, lag_days=..., year_rain=make_year(season, kerala_pair_start=..., area_wet_days=...)).
The result is a dict: day, week, source, earliest, region, india, kerala. Each test makes a small world, so keep
max_examples small.
"""
import datetime as dt

import numpy as np
from hypothesis import given, settings, strategies as st

from computing.drought.local import onset
from computing.drought.local.properties import reference
from computing.drought.local.properties.onset import strategies as S
from computing.drought.local.properties.onset.world import make_year, region_stripes, same_lag, tiny_world

FEW = settings(max_examples=15, deadline=None)
WET_PAIR = st.one_of(st.none(), st.integers(0, 115))       # index of the first of two days of area rain on every cell


def run_season(season, start, wet_start, lag, region):
    """season_onset on a world: a Kerala pair at day index `start`, every past year with the lag `lag`, and (unless None) two
    wet days of area rain from index `wet_start`. The wet days have 6 mm, not make_year's 5: East India's threshold is exactly
    5.0 mm, and an area mean of exactly 5.0 can come out a rounding step below it in float32, which would make the cell's
    source depend on rounding. 6 mm is clear of every threshold and below the 15 mm that would move the Kerala date."""
    wet = [] if wet_start is None else [wet_start, wet_start + 1]
    year_rain = make_year(season, kerala_pair_start=start, area_wet_days=wet, area_mm=6.0)
    with tiny_world(season, lag_days=same_lag(season, lag), year_rain=year_rain, region=region) as w:
        return onset.season_onset(w.paths, w.season, w.read_day)


@FEW
@given(season=st.integers(1983, 2030), start=st.integers(20, 60), wet_start=WET_PAIR, lag=S.USUAL_LAGS)
def test_O1_the_week_contains_the_onset_day(season, start, wet_start, lag):
    """O1. week == reference.week_of(date of day) for every land cell, and week >= 21 (the micro-watershed layer relies on
    this and raises if it fails)."""
    result = run_season(season, start, wet_start, lag, region_stripes([1, 2, 3, 4, 5, 6, 7]))
    for day in np.unique(result["day"]):
        date = dt.date(season, 1, 1) + dt.timedelta(days=int(day) - 1)
        weeks = result["week"][result["day"] == day]
        assert (weeks == reference.week_of(date)).all() and (weeks >= 21).all(), date


@FEW
@given(season=st.integers(1983, 2030), start=st.integers(20, 60), wet_start=WET_PAIR, lag=S.USUAL_LAGS)
def test_O3_onset_is_after_earliest_and_only_on_land(season, start, wet_start, lag):
    """O3. day >= earliest in every land cell (the earliest day itself is E1; see test_first_pair P8 for the clip at 31
    August: where earliest is after the last day read, the day is the last day read). Cells of region 0: day NaN, week 0,
    source 0."""
    region = region_stripes([0, 1, 2, 3, 4, 5, 6, 7])
    result = run_season(season, start, wet_start, lag, region)
    land = region > 0
    last = dt.date(season, 8, 31).timetuple().tm_yday
    day, earliest = result["day"], result["earliest"]
    within = land & (earliest <= last)
    assert (day[within] >= earliest[within]).all()
    assert (day[land & (earliest > last)] == last).all()
    assert np.isnan(day[~land]).all() and (result["week"][~land] == 0).all() and (result["source"][~land] == 0).all()


@FEW
@given(season=st.integers(1983, 2030), start=st.integers(20, 60), wet_start=WET_PAIR, lag=S.USUAL_LAGS, code=S.REGION_CODES)
def test_O5_only_ladakh_has_no_rain_test(season, start, wet_start, lag, code):
    """O5. A world with Ladakh (region 7) cells among cells of another region `code`: Ladakh cells have source 2 and day ==
    earliest, the others source 1 or 3 (the earliest day's own settings are E1)."""
    region = region_stripes([7, code])
    result = run_season(season, start, wet_start, lag, region)
    last = dt.date(season, 8, 31).timetuple().tm_yday
    ladakh = region == 7
    assert (result["source"][ladakh] == 2).all()
    assert (result["day"][ladakh] == np.minimum(result["earliest"][ladakh], last)).all()
    assert np.isin(result["source"][~ladakh], [1, 3]).all()


@FEW
@given(season=st.integers(1983, 2030), start=st.integers(20, 60), wet_start=st.integers(0, 115), lag=S.USUAL_LAGS)
def test_O7_a_wet_pair_gives_its_second_day(season, start, wet_start, lag):
    """O7. In the regions whose rain test is above what the Kerala rain alone gives (codes 1, 2, 3, 6: 2.5, 5.0, 1.0, 1.0 mm),
    two days of area rain on every cell, from day index `wet_start`, give the onset on the second of them (source 1) in every
    cell whose earliest day is not after it; where it is, the earliest day (source 3). The day is checked against the
    calendar (7 May is day index 0), so a first day read that is a day out would show."""
    result = run_season(season, start, wet_start, lag, region_stripes([1, 2, 3, 6]))
    first_doy = dt.date(season, 5, 7).timetuple().tm_yday
    second = wet_start + 1
    begin = np.minimum(np.maximum(result["earliest"] - first_doy, 1), 116)      # the earliest day as an index, kept within the 117 days read
    found = second >= begin
    assert (result["source"][found] == 1).all() and (result["day"][found] == first_doy + second).all()
    assert (result["source"][~found] == 3).all() and (result["day"][~found] == first_doy + begin[~found]).all()
