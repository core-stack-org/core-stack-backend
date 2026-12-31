"""The years each product is compared with (primer 2.1; config.rain_normal_years, weeks.vci_history_years, config.SOWN_NORMAL_YEARS).

    rain normal and SPI fit   1981 up to the year BEFORE the season (config.rain_normal_years(season) = (1981, season - 1)); the season itself is
                              left out, so a finished season never changes when later years are added
    VCI                       2000 up to the season INCLUDING it (weeks.vci_history_years(season)), never later years
    area sown normal          2017-2024 (config.SOWN_NORMAL_YEARS), whatever the season is (cropland.normal_years())
Start from: S.SEASONS.
"""

from hypothesis import example, given

from computing.drought.local import config, cropland, weeks
from computing.drought.local.properties.calendar import strategies as S


@given(season=S.SEASONS)
def test_YR1_vci_history_to_the_season(season):
    """YR1. weeks.vci_history_years(season) = 2000, 2001, ..., season (so season - 1999 years); no later year. A pinned example, not a comparison:
    the restatement of this rule would be the same expression as the code.
    Also covered here (by the exact comparison or a pinned example):
    - YR4: vci_history_years(season + 1) = vci_history_years(season) + [season + 1]; rain_normal_years(season + 1) ends one year later; the starts (2000, 1981) do not move, so older seasons' own history is never changed by newer data (the VCI of season s only uses years <= s).
    """
    years = list(weeks.vci_history_years(season))
    assert years[0] == 2000 and years[-1] == season and len(years) == season - 1999 and years == sorted(set(years))
    assert list(weeks.vci_history_years(2003)) == [2000, 2001, 2002, 2003]
    assert list(weeks.vci_history_years(season + 1)) == years + [season + 1]                  # YR4: a season never sees a later year, a later one adds one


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


