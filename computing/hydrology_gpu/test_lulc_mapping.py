"""Properties of lulc_mapping.py: turning a land-use raster into the Dynamic World classes the runoff model uses.

The runoff model looks up a curve number for each pixel from its soil group and its Dynamic World class
(algorithms/runoff.py, `compute_cn2`). With source "dynamicworld" the raster already holds Dynamic World
classes and passes through. With source "indiasatv3" the raster holds `LulcClass` codes
(utilities/constants.py), and some of them depend on the season of the rainfall date: a single-kharif
field counts as cropland in kharif and as shrub/scrub the rest of the year.

The seasons (lulc_mapping.py, `season_from_month`):  kharif = Jul-Oct,  rabi = Nov-Feb,  zaid = Mar-Jun.

On a Mac these tests run on NumPy instead of cupy: see conftest.py in this folder.
"""
from datetime import datetime

import numpy as np
import pytest
from hypothesis import assume, given, strategies as st
from hypothesis.extra.numpy import array_shapes, arrays

from computing.hydrology_gpu.conftest import as_numpy, to_device
from computing.hydrology_gpu.lulc_mapping import (
    LULC_SOURCE_DYNAMICWORLD,
    LULC_SOURCE_INDIASATV3,
    LULC_SOURCES,
    SEASON_KHARIF,
    SEASON_RABI,
    SEASON_STATIC,
    SEASON_ZAID,
    lulc_cache_key_for_timestamp,
    map_indiasatv3_to_dynamic_world,
    map_lulc_to_dynamic_world,
    month_from_timestamp,
    normalize_lulc_source,
    nodata_lulc_value_for_source,
    season_from_month,
)
from utilities.constants import LulcClass

SEASONS = (SEASON_KHARIF, SEASON_RABI, SEASON_ZAID)

# The Dynamic World class numbers, written out from the published dataset description
# (Earth Engine catalog, GOOGLE/DYNAMICWORLD/V1, band "label"), NOT imported from lulc_mapping.py.
# A test that imported them would agree with the code by construction and could never catch a wrong number.
DW_WATER, DW_TREES, DW_GRASS, DW_FLOODED_VEGETATION = 0, 1, 2, 3
DW_CROPS, DW_SHRUB_AND_SCRUB, DW_BUILT, DW_BARE, DW_SNOW_AND_ICE = 4, 5, 6, 7, 8

# The classes the IndiaSAT v3 mapping is meant to produce. Grass, flooded vegetation and snow/ice
# have no IndiaSAT v3 counterpart.
MAPPED_DW_CLASSES = {DW_WATER, DW_TREES, DW_CROPS, DW_SHRUB_AND_SCRUB, DW_BUILT, DW_BARE}


# ----------------------------------------------------------------------------------------------------
# Strategies. `@st.composite` turns a function into a strategy: `draw(...)` takes a value from another one.
# ----------------------------------------------------------------------------------------------------

# Pixel values for an IndiaSAT v3 raster: 0-13 are LulcClass codes, 14-20 are codes the mapping does not know.
RAW_LULC_VALUES = st.integers(min_value=0, max_value=20)

RAW_LULC_RASTERS = arrays(
    dtype=np.uint8,
    shape=array_shapes(min_dims=2, max_dims=2, min_side=1, max_side=6),
    elements=RAW_LULC_VALUES,
)


@st.composite
def spelled_sources(draw):
    """A pair (source, spelling): a valid LULC source name, and the same name in random upper/lower case
    with spaces, tabs or newlines before and after it (never inside). Example: ("indiasatv3", " IndiaSATv3\\n")."""
    source = draw(st.sampled_from(LULC_SOURCES))
    cased = "".join(c.upper() if draw(st.booleans()) else c for c in source)
    padding = st.text(alphabet=" \t\n", max_size=3)
    return source, draw(padding) + cased + draw(padding)


# Years 1900-2100 only: `strftime("%Y")` does not zero-pad years below 1000 on every platform, and
# no rainfall raster is dated outside this range.
MOMENTS = st.datetimes(min_value=datetime(1900, 1, 1), max_value=datetime(2100, 12, 31, 23, 59, 59))


@st.composite
def timestamp_spellings(draw):
    """A pair (moment, spellings): one datetime, and a list of the forms in which a rainfall timestamp
    can reach `month_from_timestamp`: the datetime itself, a date, the rainfall file name forms
    "%Y%m%d" and "%Y%m%d_%H", and ISO 8601 strings with and without a trailing "Z"."""
    moment = draw(MOMENTS)
    spellings = [
        moment,
        moment.date(),
        moment.strftime("%Y%m%d"),
        moment.strftime("%Y%m%d_%H"),
        moment.isoformat(),
        moment.strftime("%Y-%m-%dT%H:%M:%SZ"),
    ]
    return moment, spellings


@st.composite
def raster_with_one_pixel_changed(draw):
    """A triple (raster, changed, position): a raw IndiaSAT v3 raster, a copy of it in which the pixel at
    `position` (a (row, col) tuple) holds a new value, and that position."""
    raster = draw(RAW_LULC_RASTERS)
    row = draw(st.integers(min_value=0, max_value=raster.shape[0] - 1))
    col = draw(st.integers(min_value=0, max_value=raster.shape[1] - 1))
    changed = raster.copy()
    changed[row, col] = draw(RAW_LULC_VALUES)
    return raster, changed, (row, col)


# ----------------------------------------------------------------------------------------------------
# 1. Easiest: plain values, no arrays.
# ----------------------------------------------------------------------------------------------------

@given(month=st.integers(min_value=1, max_value=12))
def test_every_month_is_in_exactly_one_season(month):
    """For each month 1-12, `season_from_month` returns one of SEASONS.
    """
    assert season_from_month(month) in SEASONS


@given(month=st.integers().filter(lambda m: not 1 <= m <= 12))
def test_a_number_that_is_not_a_month_is_rejected(month):
    """Any integer outside 1-12 (0, 13, -5, a huge number) raises ValueError.
    """
    with pytest.raises(ValueError):
        season_from_month(month)


@given(pair=spelled_sources())
def test_case_and_surrounding_spaces_do_not_matter(pair):
    """`normalize_lulc_source` turns any spelling from `spelled_sources()` back into the plain source name.
    """
    source, spelling = pair
    assert normalize_lulc_source(spelling) == source


@given(pair=spelled_sources())
def test_normalizing_twice_changes_nothing(pair):
    """Normalizing an already normalized name returns it unchanged (the function is "idempotent").
    """
    source, spelling = pair
    once = normalize_lulc_source(spelling)
    assert normalize_lulc_source(once) == once


@given(text=st.text())
def test_an_unknown_source_is_rejected(text):
    """A string that is not a source name in any spelling raises ValueError.
    """
    assume(text.strip() != "" and text.strip().lower() not in LULC_SOURCES)
    with pytest.raises(ValueError):
        normalize_lulc_source(text)


# ----------------------------------------------------------------------------------------------------
# 2. Timestamps.
# ----------------------------------------------------------------------------------------------------

@given(moment_and_spellings=timestamp_spellings())
def test_every_spelling_of_a_timestamp_gives_its_month(moment_and_spellings):
    """Each of the spellings from `timestamp_spellings()` gives `moment.month`.
    """
    moment, spellings = moment_and_spellings
    for spelling in spellings:
        assert month_from_timestamp(spelling) == moment.month, spelling


# ----------------------------------------------------------------------------------------------------
# 3. Arrays. Results may be cupy arrays on a GPU machine: compare `as_numpy(result)`, never `result`.
# ----------------------------------------------------------------------------------------------------

@given(raw=RAW_LULC_RASTERS, season=st.sampled_from(SEASONS))
def test_the_output_is_a_dynamic_world_raster_of_the_same_shape(raw, season):
    """`map_indiasatv3_to_dynamic_world(raw, season)` has the same shape as `raw`, dtype uint8, and every
    value in it is in MAPPED_DW_CLASSES, including where `raw` holds an unknown code (14-20).
    """
    out = as_numpy(map_indiasatv3_to_dynamic_world(to_device(raw), season))
    assert out.shape == raw.shape
    assert out.dtype == np.uint8
    assert set(np.unique(out)) <= MAPPED_DW_CLASSES


@given(raw=RAW_LULC_RASTERS, moment=MOMENTS)
def test_dynamic_world_input_passes_through_unchanged(raw, moment):
    """With source "dynamicworld", `map_lulc_to_dynamic_world` returns the raster unchanged, whatever the date.
    """
    assert np.array_equal(as_numpy(map_lulc_to_dynamic_world(to_device(raw), LULC_SOURCE_DYNAMICWORLD, moment)), raw)


@given(raster_and_change=raster_with_one_pixel_changed(), season=st.sampled_from(SEASONS))
def test_each_pixel_is_mapped_on_its_own(raster_and_change, season):
    """Changing one input pixel changes at most that one output pixel: no pixel looks at its neighbours.
    """
    raster, changed, (row, col) = raster_and_change
    before = as_numpy(map_indiasatv3_to_dynamic_world(to_device(raster), season))
    after = as_numpy(map_indiasatv3_to_dynamic_world(to_device(changed), season))
    elsewhere = np.ones(raster.shape, dtype=bool)
    elsewhere[row, col] = False
    assert np.array_equal(before[elsewhere], after[elsewhere])


# ----------------------------------------------------------------------------------------------------
# 4. The mapping table itself. Write the table from the description in the module docstring, not by
#    reading map_indiasatv3_to_dynamic_world, or the test can only repeat the code's mistakes.
# ----------------------------------------------------------------------------------------------------

@given(season=st.sampled_from(SEASONS), shape=array_shapes(min_dims=2, max_dims=2, min_side=1, max_side=4))
def test_crop_classes_are_cropland_only_in_their_seasons(season, shape):
    """For each cropping class, a raster full of it maps to DW_CROPS in the seasons it is cropped, and to
    DW_SHRUB_AND_SCRUB in the others:

        SINGLE_KHARIF            cropped in kharif
        SINGLE_NON_KHARIF        cropped in rabi
        DOUBLE_CROPPING          cropped in kharif and rabi
        TRIPLE_ANNUAL_PERENNIAL  cropped in every season
    """
    cropped_in = {
        LulcClass.SINGLE_KHARIF: {SEASON_KHARIF},
        LulcClass.SINGLE_NON_KHARIF: {SEASON_RABI},
        LulcClass.DOUBLE_CROPPING: {SEASON_KHARIF, SEASON_RABI},
        LulcClass.TRIPLE_ANNUAL_PERENNIAL: set(SEASONS),
    }
    for code, seasons in cropped_in.items():
        out = as_numpy(map_indiasatv3_to_dynamic_world(to_device(np.full(shape, code, dtype=np.uint8)), season))
        expected = DW_CROPS if season in seasons else DW_SHRUB_AND_SCRUB
        assert (out == expected).all(), (code, season)


# The classes whose Dynamic World class does not depend on the season, each written from what the class IS (its name in
# `LulcClass`) and the Dynamic World class of that name, using the numbers written out at the top of this file. The
# cropping classes are in the test above, and CROPS (5) is left to the xfail test below, since where it belongs is an
# open question. The numbers 14-20 are not classes at all: they must not become anything but the catch-all.
SEASON_INDEPENDENT_MAPPING = {
    LulcClass.BACKGROUND: DW_SHRUB_AND_SCRUB,           # "background/unknown stays shrub/scrub instead of becoming water"
    LulcClass.BUILT_UP: DW_BUILT,
    LulcClass.KHARIF_WATER: DW_WATER,
    LulcClass.KHARIF_RABI_WATER: DW_WATER,
    LulcClass.KHARIF_RABI_ZAID_WATER: DW_WATER,
    LulcClass.TREES: DW_TREES,
    LulcClass.BARREN_LAND: DW_BARE,
    LulcClass.SHRUBS_SCRUBS: DW_SHRUB_AND_SCRUB,
    LulcClass.PLANTATION: DW_TREES,                     # v4 only: tea, coffee, rubber and orchards count as trees
    **{code: DW_SHRUB_AND_SCRUB for code in range(14, 21)},
}


@pytest.mark.parametrize("season", SEASONS)
@pytest.mark.parametrize("code", sorted(SEASON_INDEPENDENT_MAPPING), ids=lambda code: f"code{int(code)}")
def test_each_class_maps_to_its_dynamic_world_class(code, season):
    """A raster full of one IndiaSAT class maps to the one Dynamic World class that class stands for, in every season.
    This is also the only test that pins the module's numbers for water, trees, built-up and bare ground: swapping two of
    them would still give a legal output (the test of the output classes only checks the set), and a wrong runoff."""
    out = as_numpy(map_indiasatv3_to_dynamic_world(to_device(np.full((2, 3), code, dtype=np.uint8)), season))
    assert (out == SEASON_INDEPENDENT_MAPPING[code]).all(), (code, season, np.unique(out))


@pytest.mark.xfail(
    strict=True,
    reason="CROPS (5) falls through to shrub/scrub; bug or intended is an open question (primer). PLANTATION (13) was fixed upstream",
)
@given(code=st.sampled_from(list(LulcClass)), season=st.sampled_from(SEASONS))
def test_only_classes_without_a_better_match_become_shrub_and_scrub(code, season):
    """Shrub/scrub is the catch-all class. A pixel should land in it only if it is
    BACKGROUND, SHRUBS_SCRUBS, or a cropping class outside its seasons.

    EXPECTED TO FAIL today, so it is marked xfail (strict: it fails again once the mapping is fixed, which reminds
    whoever fixes it to remove the mark). The failing class is CROPS (5): the mapping does not
    mention it, so it falls through to shrub/scrub, which gives cropland a lower curve number than it deserves.
    (PLANTATION (13) failed too until upstream mapped it to trees.) Whether CROPS is a bug or intended is an open
    question in the hydrology primer, and upstream's own test_runoff_method.py lists it as shrub/scrub "as the v3 code
    mapped it"; it is not decided here.
    """
    cropped_in = {
        LulcClass.SINGLE_KHARIF: {SEASON_KHARIF},
        LulcClass.SINGLE_NON_KHARIF: {SEASON_RABI},
        LulcClass.DOUBLE_CROPPING: {SEASON_KHARIF, SEASON_RABI},
        LulcClass.TRIPLE_ANNUAL_PERENNIAL: set(SEASONS),
    }
    may_be_shrub = {(c, s) for c in (LulcClass.BACKGROUND, LulcClass.SHRUBS_SCRUBS) for s in SEASONS}
    may_be_shrub |= {(c, s) for c, seasons in cropped_in.items() for s in SEASONS if s not in seasons}
    out = as_numpy(map_indiasatv3_to_dynamic_world(to_device(np.full((1, 1), code, dtype=np.uint8)), season))
    assert out[0, 0] != DW_SHRUB_AND_SCRUB or (code, season) in may_be_shrub, (code, season)


# ----------------------------------------------------------------------------------------------------
# 5. Hardest: functions that have to agree with each other.
# ----------------------------------------------------------------------------------------------------

@given(moment=MOMENTS)
def test_the_cache_key_is_static_for_dynamic_world_and_the_season_for_indiasat(moment):
    """Dynamic World land cover does not depend on the date, so its key is always "static". IndiaSAT v3 depends on the
    season, so its key is the season of the date."""
    assert lulc_cache_key_for_timestamp(LULC_SOURCE_DYNAMICWORLD, moment) == SEASON_STATIC
    assert lulc_cache_key_for_timestamp(LULC_SOURCE_INDIASATV3, moment) == season_from_month(moment.month)


@given(source=st.sampled_from(LULC_SOURCES), moment=MOMENTS, shape=array_shapes(min_dims=2, max_dims=2, max_side=4))
def test_the_no_data_value_maps_to_shrub_and_scrub(source, moment, shape):
    """A raster full of `nodata_lulc_value_for_source(source)` maps to all DW_SHRUB_AND_SCRUB, for both
    sources and any date. (The runoff code fills pixels outside the land-use raster with that value.)
    """
    raster = np.full(shape, nodata_lulc_value_for_source(source), dtype=np.uint8)
    out = as_numpy(map_lulc_to_dynamic_world(to_device(raster), source, moment))
    assert (out == DW_SHRUB_AND_SCRUB).all()


@given(raw=RAW_LULC_RASTERS, first=MOMENTS, second=MOMENTS)
def test_dates_with_the_same_cache_key_get_the_same_mapping(raw, first, second):
    """runoff.py computes the retention grid once per `lulc_cache_key_for_timestamp(source, date)` and reuses
    it for every date with that key. That is only correct if two dates with the same key always give the
    same mapped raster. Check it for source "indiasatv3".

    runoff.py computes the retention grid once per cache key and reuses it for every date with that key. That is only
    correct if two dates with the same key always give the same mapped raster. For "dynamicworld" the key is always
    the same and the mapping ignores the date, so it holds there too.
    """
    for source in LULC_SOURCES:
        if lulc_cache_key_for_timestamp(source, first) == lulc_cache_key_for_timestamp(source, second):
            mapped_first = as_numpy(map_lulc_to_dynamic_world(to_device(raw), source, first))
            mapped_second = as_numpy(map_lulc_to_dynamic_world(to_device(raw), source, second))
            assert np.array_equal(mapped_first, mapped_second), source
