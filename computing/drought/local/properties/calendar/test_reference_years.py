"""The years each product is compared with (primer 2.1; config.rain_normal_years, weeks.vci_history_years, config.SOWN_NORMAL_YEARS).

    rain normal and SPI fit   1981 up to the year BEFORE the season (config.rain_normal_years(season) = (1981, season - 1)); the season itself is
                              left out, so a finished season never changes when later years are added
    VCI                       2000 up to the season INCLUDING it (weeks.vci_history_years(season)), never later years
    area sown normal          2017-2024 (config.SOWN_NORMAL_YEARS), whatever the season is (cropland.normal_years())
Start from: S.SEASONS; oracle.vci_history_years.
"""
import pytest
from hypothesis import given, strategies as st

from computing.drought.local import config, cropland, weeks
from computing.drought.local.properties.calendar import oracle, strategies as S
from computing.drought.local.properties.scaffold import to_write


# A written example, to set the pattern.
@given(season=S.SEASONS)
def test_YR1_the_vci_history_runs_from_2000_up_to_and_including_the_season_and_never_later(season):
    """YR1. weeks.vci_history_years(season) = 2000, 2001, ..., season (so season - 1999 years); equal to oracle.vci_history_years; no later year."""
    years = list(weeks.vci_history_years(season))
    assert years == oracle.vci_history_years(season) and years[0] == 2000 and years[-1] == season and len(years) == season - 1999


@to_write
@given(season=S.SEASONS)
def test_YR2_the_rain_normal_runs_from_1981_to_the_year_before_the_season_and_leaves_the_season_out(season):
    """YR2. config.rain_normal_years(season) == (1981, season - 1): the season is not in it, and it does not depend on any later year."""


@to_write
def test_YR3_the_area_sown_normal_is_the_fixed_years_2017_to_2024():
    """YR3. config.SOWN_NORMAL_YEARS == (2017, 2024); cropland.normal_years() lists the 8 years 2017..2024; the same for every season (a season inside
    2017-2024 is compared with an average that includes it: area_sown NM8)."""


@to_write
@given(season=S.SEASONS)
def test_YR4_each_new_season_adds_exactly_one_year_to_the_vci_history_and_to_the_rain_normal(season):
    """YR4. vci_history_years(season + 1) = vci_history_years(season) + [season + 1]; rain_normal_years(season + 1) ends one year later; the starts
    (2000, 1981) do not move, so older seasons' own history is never changed by newer data (the VCI of season s only uses years <= s)."""


@to_write
def test_YR5_the_first_season_has_a_history_of_one_year_and_so_no_vci():
    """YR5. Observation: vci_history_years(2000) = [2000]: a history of one year has no highest above its lowest, so the VCI is missing for 2000
    (vegetation.vci, VC7); the first usable VCI season is 2001. Pin it, or note the first season in the primer."""


@to_write
def test_YR6_a_season_before_the_rain_record_has_an_empty_normal():
    """YR6. Observation: rain_normal_years(1981) = (1981, 1980), an empty range; the first season with a normal is 1982. Pin as an example (the
    pipeline runs seasons from 2001 on, so this only matters if it is called earlier)."""
