"""The years each product is compared with (primer 2.1; config.rain_normal_years, weeks.vci_history_years, config.SOWN_NORMAL_YEARS).

    rain normal and SPI fit   1981 up to the year BEFORE the season (config.rain_normal_years(season) = (1981, season - 1)); the season itself is
                              left out, so a finished season never changes when later years are added
    VCI                       2000 up to the season INCLUDING it (weeks.vci_history_years(season)), never later years
    area sown normal          2017-2024 (config.SOWN_NORMAL_YEARS), whatever the season is (cropland.normal_years())
Start from: S.SEASONS; oracle.vci_history_years.
"""
import pytest
from hypothesis import example, given, strategies as st

from computing.drought.local import config, cropland, weeks
from computing.drought.local.properties.calendar import oracle, strategies as S


# A written example, to set the pattern.
@given(season=S.SEASONS)
def test_YR1_vci_history_to_the_season(season):
    """YR1. weeks.vci_history_years(season) = 2000, 2001, ..., season (so season - 1999 years); equal to oracle.vci_history_years; no later year."""
    years = list(weeks.vci_history_years(season))
    assert years == oracle.vci_history_years(season) and years[0] == 2000 and years[-1] == season and len(years) == season - 1999


@example(season=2020)
@given(season=S.SEASONS)
def test_YR2_rain_normal_to_the_year_before(season):
    """YR2. config.rain_normal_years(season) == (1981, season - 1): the season is not in it, and it does not depend on any later year."""
    first, last = config.rain_normal_years(season)
    assert (first, last) == (1981, season - 1)
    assert last < season and first == config.RAIN_RECORD_START == 1981
    assert config.rain_normal_years(season + 1) == (first, last + 1)


def test_YR3_sown_normal_is_2017_to_2024():
    """YR3. config.SOWN_NORMAL_YEARS == (2017, 2024); cropland.normal_years() lists the 8 years 2017..2024; the same for every season (a season inside
    2017-2024 is compared with an average that includes it: area_sown NM8)."""
    assert config.SOWN_NORMAL_YEARS == (2017, 2024)
    assert cropland.normal_years() == [2017, 2018, 2019, 2020, 2021, 2022, 2023, 2024]
    assert cropland.SOWN_NORMAL_YEARS_SET == set(range(2017, 2025))


@given(season=S.SEASONS)
def test_YR4_each_season_adds_one_year(season):
    """YR4. vci_history_years(season + 1) = vci_history_years(season) + [season + 1]; rain_normal_years(season + 1) ends one year later; the starts
    (2000, 1981) do not move, so older seasons' own history is never changed by newer data (the VCI of season s only uses years <= s)."""
    history = list(weeks.vci_history_years(season))
    assert list(weeks.vci_history_years(season + 1)) == history + [season + 1]
    first, last = config.rain_normal_years(season)
    assert config.rain_normal_years(season + 1) == (first, last + 1)
    assert (history[0], first) == (2000, 1981)                          # the starts do not move
    assert history[-1] == season and last == season - 1                 # a season never sees a later year
