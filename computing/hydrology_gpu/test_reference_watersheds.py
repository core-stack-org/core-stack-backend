"""Properties of the reference's other two steps: the 5-day window over time, and the average over a watershed's pixels.

Time: `antecedent_rain` and `runoff_series` turn a stack of daily rain rasters into P5 and runoff, for the days that have
five days of history (the first five do not: DECISION D3 in reference.py).

Space: a watershed is a set of pixels carrying the same id on an `ids` raster (0 = no watershed). The pipeline averages
rain and runoff over each watershed's pixels. Big runs are cut into tiles; each tile reports (sum, count) per watershed
and the pieces are combined at the end (primer, "One number per watershed, per day").

These test the REFERENCE. The real per-watershed code cannot run without a GPU (it calls `.get()`, see conftest.py), so
there is no `test_against_real_code` counterpart for this half: a GPU machine, or a small refactor, is needed first.
"""
import numpy as np
from hypothesis import assume, given, strategies as st
from hypothesis.extra.numpy import array_shapes, arrays

from computing.hydrology_gpu import reference
from computing.hydrology_gpu.reference import (
    ANTECEDENT_DAYS,
    antecedent_rain,
    runoff_series,
    watershed_means,
    watershed_sums_counts,
)

RAIN = st.floats(min_value=0.0, max_value=300.0)
VALUES = st.floats(min_value=0.0, max_value=1e4)


# ----------------------------------------------------------------------------------------------------
# Strategies that build a RELATED group of values: a raster and the watershed ids that go with it, and a stack of days.
# `@st.composite` turns a function into a strategy: `draw(...)` takes a value from another strategy.
# ----------------------------------------------------------------------------------------------------

@st.composite
def values_with_ids(draw):
    """A 2-D raster of values and an integer raster of watershed ids of the same shape (0-3, where 0 = none)."""
    shape = draw(array_shapes(min_dims=2, max_dims=2, min_side=1, max_side=6))
    values = draw(arrays(dtype=float, shape=shape, elements=VALUES))
    ids = draw(arrays(dtype=np.int32, shape=shape, elements=st.integers(min_value=0, max_value=3)))
    return values, ids


@st.composite
def daily_rain(draw, min_days=1, max_days=9):
    """A stack of daily rain rasters, shape (n_days, rows, cols)."""
    n_days = draw(st.integers(min_value=min_days, max_value=max_days))
    rows = draw(st.integers(min_value=1, max_value=3))
    cols = draw(st.integers(min_value=1, max_value=3))
    return draw(arrays(dtype=float, shape=(n_days, rows, cols), elements=RAIN))


# ----------------------------------------------------------------------------------------------------
# 0. An example test, to show the imports work.
# ----------------------------------------------------------------------------------------------------

def test_the_toy_example_from_the_primer():
    """Four pixels, two watersheds (ids 1 and 2) and one pixel with no watershed (0): the means are per watershed."""
    values = np.array([[10.0, 20.0], [30.0, 99.0]])
    ids = np.array([[1, 1], [2, 0]])
    assert watershed_means(values, ids) == {1: 15.0, 2: 30.0}


# ----------------------------------------------------------------------------------------------------
# 1. Easiest: the average over a watershed.
# ----------------------------------------------------------------------------------------------------

@given(values_and_ids=values_with_ids())
def test_a_watershed_mean_lies_between_its_smallest_and_largest_pixel(values_and_ids):
    """For every watershed in the result: min <= mean <= max of the pixels that carry its id.
    """
    values, ids = values_and_ids
    for watershed_id, mean in watershed_means(values, ids).items():
        pixels = values[ids == watershed_id]
        assert pixels.min() <= mean or np.isclose(mean, pixels.min())
        assert mean <= pixels.max() or np.isclose(mean, pixels.max())


@given(values_and_ids=values_with_ids(), junk=VALUES)
def test_pixels_outside_every_watershed_are_ignored(values_and_ids, junk):
    """Overwrite every pixel whose id is 0 with `junk`: no watershed's mean changes.
    """
    values, ids = values_and_ids
    assert watershed_means(np.where(ids == 0, junk, values), ids) == watershed_means(values, ids)


@given(values_and_ids=values_with_ids(), c=VALUES)
def test_a_constant_raster_gives_that_constant_everywhere(values_and_ids, c):
    """If every pixel holds `c`, every watershed's mean is `c`.
    """
    values, ids = values_and_ids
    means = watershed_means(np.full(values.shape, c), ids)
    assert all(np.isclose(mean, c) for mean in means.values())


@given(values_and_ids=values_with_ids())
def test_every_watershed_with_a_pixel_is_reported_and_nothing_else(values_and_ids):
    """The ids in the result are exactly the ids above 0 that appear in `ids`.
    """
    values, ids = values_and_ids
    assert set(np.unique(ids)) - {0} == set(watershed_means(values, ids))


@given(values_and_ids=values_with_ids())
def test_missing_values_are_left_out_of_the_average(values_and_ids):
    """Replace one pixel's value by NaN: that watershed's mean is the mean of its OTHER pixels, and if it had no other
    pixel, the watershed disappears from the result (DECISION D4).
    """
    values, ids = values_and_ids
    assume(ids[0, 0] > 0)
    changed = values.copy()
    changed[0, 0] = np.nan
    watershed_id = int(ids[0, 0])
    others = (ids == watershed_id) & ~np.isnan(changed)
    means = watershed_means(changed, ids)
    if others.any():
        assert np.isclose(means[watershed_id], changed[others].mean())
    else:
        assert watershed_id not in means


# ----------------------------------------------------------------------------------------------------
# 2. Tiles: the same answer in pieces.
# ----------------------------------------------------------------------------------------------------

@given(values_and_ids=values_with_ids(), cut=st.integers(min_value=1, max_value=5))
def test_cutting_the_raster_in_two_tiles_gives_the_same_averages(values_and_ids, cut):
    """Split the raster along its rows at row `cut`; get (sum, count) per watershed for each tile; add the two sums and
    the two counts; divide. The result equals `watershed_means` of the whole raster. This is what the real tiled code
    relies on, so a watershed that straddles a tile boundary still gets its exact average.
    """
    values, ids = values_and_ids
    assume(cut < values.shape[0])
    totals = {}
    for tile in (watershed_sums_counts(values[:cut], ids[:cut]), watershed_sums_counts(values[cut:], ids[cut:])):
        for watershed_id, (total, count) in tile.items():
            so_far, count_so_far = totals.get(watershed_id, (0.0, 0))
            totals[watershed_id] = (so_far + total, count_so_far + count)
    whole = watershed_means(values, ids)
    assert set(totals) == set(whole)
    assert all(np.isclose(totals[wid][0] / totals[wid][1], whole[wid]) for wid in whole)


@given(values_and_ids=values_with_ids())
def test_the_means_do_not_depend_on_pixel_order(values_and_ids):
    """Shuffle the pixels (and their ids, together): every watershed's mean is unchanged.
    """
    values, ids = values_and_ids
    order = np.random.default_rng(0).permutation(values.size)
    shuffled = watershed_means(values.ravel()[order].reshape(values.shape), ids.ravel()[order].reshape(ids.shape))
    original = watershed_means(values, ids)
    assert shuffled.keys() == original.keys()
    assert all(np.isclose(shuffled[wid], original[wid]) for wid in original)


# ----------------------------------------------------------------------------------------------------
# 3. The 5-day window over time.
# ----------------------------------------------------------------------------------------------------

@given(rain=daily_rain(min_days=6))
def test_the_window_has_n_minus_five_entries_and_each_is_the_sum_of_the_five_days_before(rain):
    """`antecedent_rain(rain)` has shape (n_days - 5, rows, cols); entry k is the sum of days k .. k + 4.
    """
    window = antecedent_rain(rain)
    assert window.shape == (rain.shape[0] - 5,) + rain.shape[1:]
    for k in range(window.shape[0]):
        assert np.allclose(window[k], rain[k : k + ANTECEDENT_DAYS].sum(axis=0))


@given(rain=daily_rain(max_days=5))
def test_a_run_of_five_days_or_less_has_no_runoff_at_all(rain):
    """With 5 days or fewer there is no history for any day, so `antecedent_rain` and `runoff_series` are empty
    (DECISION D3): the first five days of a run only ever get rainfall.
    """
    s = np.full(rain.shape[1:], 100.0)
    assert antecedent_rain(rain).shape[0] == 0
    assert runoff_series(rain, s, s, s).shape[0] == 0


@given(rain=daily_rain(min_days=7), c=st.floats(min_value=0.0, max_value=100.0))
def test_a_steady_rain_gives_a_steady_five_day_total(rain, c):
    """If every day brings the same rain `c`, every P5 is `5 c`.
    """
    assert np.allclose(antecedent_rain(np.full(rain.shape, c)), 5 * c)


@given(rain=daily_rain(min_days=6))
def test_runoff_by_day_equals_runoff_on_that_day_alone(rain):
    """`runoff_series` is the single-day formula applied to each day with a history: entry k of the series equals
    `runoff_depth(rain[k + 5], P5_k, s_dry, s_normal, s_wet)`.
    """
    s = np.full(rain.shape[1:], 100.0)
    window = antecedent_rain(rain)
    series = runoff_series(rain, s, s, s)
    for k in range(series.shape[0]):
        assert np.allclose(series[k], reference.runoff_depth(rain[k + 5], window[k], s, s, s))


@given(rain=daily_rain(min_days=6))
def test_no_rain_means_no_runoff(rain):
    """If it never rains (all zeros), the runoff on every day is 0.
    """
    no_rain = np.zeros_like(rain)
    for retention_mm in (100.0, 0.0):          # 0.0 is the edge: the formula's denominator is then 0
        s = np.full(rain.shape[1:], retention_mm)
        assert (runoff_series(no_rain, s, s, s) == 0).all()
