"""Properties of `per_watershed_avg`, the one number per watershed that `TimeSeries` records for each day's raster.

`per_watershed_avg(mws, raster)` takes a raster of watershed ids (`mws`, on the device) and a raster of values
(`raster`, annotated `cp.ndarray | np.ndarray`, so on the device or on the host) and returns two host arrays:
the watershed ids found in `mws`, in increasing order, and the mean of `raster` over each one.

test_end_to_end.py runs it inside the whole pipeline. These tests call it directly, so they say what it promises on its
own: the means are the plain group-by means, the ids are the sorted distinct ids, and a host raster gives the same answer
as a device raster.

What they cover depends on the machine. On a Mac, conftest.py makes `cp` NumPy, so "device" and "host" are the same
kind of array and the host-raster test cannot fail on the type; it still checks the maths. On a GPU, `mws` and the device
raster are cupy arrays and the host raster is a NumPy array, so the host-raster test is the first check of the
`np.ndarray` half of the annotation.
"""
import numpy as np
from hypothesis import given, strategies as st
from hypothesis.extra.numpy import arrays

from computing.hydrology_gpu.algorithms.timeseries import per_watershed_avg
from computing.hydrology_gpu.conftest import to_device
from computing.hydrology_gpu.strategies import label_rasters

# Runoff and rain in mm, as float32 (what the pipeline holds); a day's runoff is at most a few hundred.
VALUES = st.floats(min_value=0.0, max_value=300.0, width=32)


@st.composite
def labels_and_values(draw, with_nan=False):
    """A raster of watershed ids and a raster of values of the same shape (with NaN holes if `with_nan`)."""
    labels = draw(label_rasters())
    elements = st.one_of(VALUES, st.just(np.float32(np.nan))) if with_nan else VALUES
    values = draw(arrays(dtype=np.float32, shape=labels.shape, elements=elements))
    return labels, values


def group_means(labels: np.ndarray, values: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """The oracle: the sorted distinct ids, and for each the plain NumPy mean of the values on its pixels."""
    ids = np.unique(labels)
    means = np.array([values[labels == i].astype(np.float64).mean() for i in ids])
    return means, ids


@given(data=labels_and_values())
def test_each_mean_is_the_mean_of_the_values_on_that_watersheds_pixels(data):
    labels, values = data
    means, ids = per_watershed_avg(to_device(labels), to_device(values))
    expected_means, expected_ids = group_means(labels, values)
    np.testing.assert_array_equal(ids, expected_ids)
    np.testing.assert_allclose(means, expected_means, rtol=1e-6)


@given(data=labels_and_values())
def test_the_ids_are_the_distinct_ids_in_increasing_order(data):
    labels, values = data
    _, ids = per_watershed_avg(to_device(labels), to_device(values))
    assert len(ids) == len(np.unique(labels))
    assert (np.diff(ids) > 0).all()


@given(data=labels_and_values())
def test_a_host_raster_gives_the_same_answer_as_a_device_raster(data):
    """The `raster: cp.ndarray | np.ndarray` annotation: both are accepted and give the same means and ids."""
    labels, values = data
    from_device = per_watershed_avg(to_device(labels), to_device(values))
    from_host = per_watershed_avg(to_device(labels), values)
    np.testing.assert_array_equal(from_host[1], from_device[1])
    np.testing.assert_array_equal(from_host[0], from_device[0])


@given(data=labels_and_values(with_nan=True))
def test_a_nan_pixel_makes_the_mean_nan_for_its_watershed_only(data):
    """The runoff raster has NaN where an input was missing. Averaging does not hide it: the watershed it falls in gets
    NaN, and no other watershed is affected."""
    labels, values = data
    means, ids = per_watershed_avg(to_device(labels), to_device(values))
    expected_means, expected_ids = group_means(labels, values)
    np.testing.assert_array_equal(ids, expected_ids)
    np.testing.assert_allclose(means, expected_means, rtol=1e-6, equal_nan=True)
    has_nan = np.array([np.isnan(values[labels == i]).any() for i in ids])
    np.testing.assert_array_equal(np.isnan(means), has_nan)


@given(labels=label_rasters(), value=VALUES)
def test_a_raster_of_one_value_gives_that_value_for_every_watershed(labels, value):
    values = np.full(labels.shape, value, dtype=np.float32)
    means, _ = per_watershed_avg(to_device(labels), to_device(values))
    np.testing.assert_allclose(means, float(value), rtol=1e-6)
