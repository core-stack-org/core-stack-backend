"""Writing and reading the rasters, and 16-bit storage (primer 2.11; store.write_stack, read_bands, band_names, read_tags, raster_profile, to_int16).

store.write_stack(path, data (bands, rows, cols), transform, crs, names, nodata, tags): writes <name>.tmp and moves it into place, so a file that exists
is always whole; band descriptions are the names; a wrong number of names raises ValueError. store.read_bands(path, names, window): the bands as float32 with
the nodata value turned into NaN, by name, in the order asked (all bands if no names). store.to_int16(values, scale): scaled, rounded half to even,
clipped to -32767..32767, NaN becomes -32768. read_tags returns the file's tags (method_version, manual, written_at, and the ones given).
Start from: S.INT16_VALUES, S.BAND_NAMES; oracle (none needed: the rules are in this docstring).
"""
import datetime as dt
import math
import tempfile
from pathlib import Path

import numpy as np
import pytest
import rasterio
from hypothesis import HealthCheck, given, settings, strategies as st
from hypothesis.extra.numpy import arrays
from rasterio.transform import from_origin
from rasterio.windows import Window

from computing.drought.local import store
from computing.drought.local.config import MANUAL_EDITION, METHOD_VERSION
from computing.drought.local.properties.pipeline import strategies as S

SLOW = settings(max_examples=25, deadline=None, suppress_health_check=list(HealthCheck))
TRANSFORM = from_origin(70.0, 30.0, 0.05, 0.05)


# A written example, to set the pattern: what is written reads back the same, with the nodata value turned into NaN.
@SLOW
@given(names=S.BAND_NAMES, data=st.data())
def test_SW1_stack_round_trip(names, data):
    """SW1. int16 bands with some -32768: read_bands(path) equals the data as float32 with -32768 -> NaN; reading by name in another order gives those
    bands in that order; band_names(path) lists the names; the file has the transform and the nodata."""
    array = data.draw(arrays(np.int16, (len(names), 3, 4), elements=st.one_of(st.integers(-32767, 32767), st.just(-32768))))
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / "x.tif"
        store.write_stack(path, array, TRANSFORM, "EPSG:4326", names, -32768)
        back = store.read_bands(path)
        expected = array.astype(np.float32)
        expected[array == -32768] = np.nan
        assert np.array_equal(back, expected, equal_nan=True) and store.band_names(path) == names
        assert np.array_equal(store.read_bands(path, names[::-1]), expected[::-1], equal_nan=True)
        assert store.raster_profile(path)[0] == TRANSFORM and not list(Path(folder).glob("*.tmp"))


@given(value=S.INT16_VALUES, scale=st.sampled_from([1.0, 10.0, 100.0, 10000.0]))
def test_SW2_int16_storage(value, scale):
    """SW2. to_int16([value], scale): NaN -> -32768; otherwise round(value x scale) half to even, clipped to -32767..32767; a real value never gives -32768;
    dtype int16. (0.5 -> 0, 1.5 -> 2, 2.5 -> 2.)
    Also covered here (by the exact comparison or a pinned example):
    - SW3: a <= b implies to_int16(a, 10) <= to_int16(b, 10); and |to_int16(v, s) / s - v| <= 0.5 / s inside the range (-3276.7 .. 3276.7 at scale 10).
    """
    got = store.to_int16([value], scale)
    assert got.dtype == np.int16 and got.shape == (1,)
    if math.isnan(value):
        assert got[0] == -32768
        return
    want = max(-32767, min(32767, round(value * scale)))      # Python's round is half to even
    assert got[0] == want != -32768
    if abs(value * scale) <= 32767:
        assert abs(int(got[0]) / scale - value) <= 0.5 / scale + 1e-9


@given(a=st.floats(-40000, 40000), b=st.floats(-40000, 40000))
def test_SW3_storage_keeps_order(a, b):
    low, high = sorted([a, b])
    assert store.to_int16([low], 10.0)[0] <= store.to_int16([high], 10.0)[0]


def test_SW2_pinned_rounding():
    got = store.to_int16([0.5, 1.5, 2.5, -0.5, -1.5, float("nan"), 3276.74, 3276.76, -3276.76, 1e9, -1e9], 1.0)
    assert got.tolist() == [0, 2, 2, 0, -2, -32768, 3277, 3277, -3277, 32767, -32767]
    assert store.to_int16([3276.74, 3276.76, -3276.76, 1e9], 10.0).tolist() == [32767, 32767, -32767, 32767]
    assert store.to_int16([5.0, 4.5, -5.0]).tolist() == [5, 4, -5]          # the default scale is 1


def test_SW4_written_whole_or_not():
    """SW4. A write that raises (for example the wrong number of names, or a data array that rasterio rejects) leaves no file at the path and no .tmp;
    an earlier file at that path is not changed by a failed write.
    Also covered here (by the exact comparison or a pinned example):
    - SW5: write_stack with 2 names for 3 bands raises ValueError('2 names for 3 bands') and creates no file; a 2-D array is one band.
    """
    ok = np.arange(12, dtype="int16").reshape(1, 3, 4)
    with tempfile.TemporaryDirectory() as folder:
        folder = Path(folder)
        path = folder / "out.tif"
        for bad, names, error in ((np.zeros((3, 2, 4), dtype="int16"), ["a", "b"], ValueError), (np.zeros((1, 3, 4), dtype=bool), ["a"], TypeError),
                                  (np.zeros((1, 3, 4), dtype="float16"), ["a"], TypeError)):
            with pytest.raises(error):
                store.write_stack(path, bad, TRANSFORM, "EPSG:4326", names, None)
            assert sorted(p.name for p in folder.iterdir()) == []
        store.write_stack(path, ok, TRANSFORM, "EPSG:4326", ["a"], None)
        before = path.read_bytes()
        with pytest.raises(ValueError, match="2 names for 3 bands"):
            store.write_stack(path, np.zeros((3, 2, 4), dtype="int16"), TRANSFORM, "EPSG:4326", ["a", "b"], None)
        with pytest.raises(TypeError):
            store.write_stack(path, np.zeros((1, 3, 4), dtype=bool), TRANSFORM, "EPSG:4326", ["a"], None)
        assert path.read_bytes() == before and sorted(p.name for p in folder.iterdir()) == ["out.tif"]
        store.write_stack(folder / "flat.tif", np.ones((3, 4), dtype="int16"), TRANSFORM, "EPSG:4326", ["only"], None)
        assert store.read_bands(folder / "flat.tif").shape == (1, 3, 4) and store.band_names(folder / "flat.tif") == ["only"]
        assert sorted(p.name for p in folder.iterdir()) == ["flat.tif", "out.tif"]


@given(names=S.BAND_NAMES, data=st.data())
def test_SW6_bands_by_name(names, data):
    """SW6. read_bands(path, ['nope']) raises ValueError (list.index); reading a window gives that window of each band; names=None gives every band in file order."""
    height, width = data.draw(st.integers(2, 9)), data.draw(st.integers(2, 9))
    stack = data.draw(arrays(np.int16, (len(names), height, width), elements=st.integers(-1000, 1000)))
    row, col = data.draw(st.integers(0, height - 1)), data.draw(st.integers(0, width - 1))
    window = Window(col, row, data.draw(st.integers(1, width - col)), data.draw(st.integers(1, height - row)))
    asked = data.draw(st.permutations(names))
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / "s.tif"
        store.write_stack(path, stack, TRANSFORM, "EPSG:4326", names, None)
        assert store.band_names(path) == names
        assert (store.read_bands(path) == stack).all()
        got = store.read_bands(path, asked, window)
        for i, name in enumerate(asked):
            want = stack[names.index(name), row:row + window.height, col:col + window.width]
            assert (got[i] == want).all()
        with pytest.raises(ValueError):
            store.read_bands(path, ["nope"])


def test_SW7_float_nan_and_predictor():
    """SW7. A float32 stack with NaN nodata reads back NaN where it was NaN (no equality-to-nan trap); the file uses predictor 3 for floats and 2 for integers
    (read the profile)."""
    floats = np.array([[[np.nan, 1.5, -2.0], [0.0, np.nan, 3.25]]], dtype="float32")
    with tempfile.TemporaryDirectory() as folder:
        folder = Path(folder)
        store.write_stack(folder / "f.tif", floats, TRANSFORM, "EPSG:4326", ["a"], float("nan"))
        store.write_stack(folder / "i.tif", np.zeros((1, 2, 3), dtype="int16"), TRANSFORM, "EPSG:4326", ["a"], -32768)
        got = store.read_bands(folder / "f.tif")
        assert (np.isnan(got) == np.isnan(floats)).all() and (got[~np.isnan(got)] == floats[~np.isnan(floats)]).all()
        for name, predictor in (("f.tif", "3"), ("i.tif", "2")):
            with rasterio.open(folder / name) as src:
                assert src.tags(ns="IMAGE_STRUCTURE")["PREDICTOR"] == predictor and src.compression.name == "deflate"


@given(extra=st.dictionaries(st.sampled_from(["season", "stage", "manual", "method_version", "n"]), st.one_of(st.integers(0, 9), st.text("abc", min_size=1, max_size=4)), max_size=4))
def test_SW8_tags(extra):
    """SW8. read_tags(path) has method_version, manual, written_at (ISO to the second) and the tags passed, as strings; a given tag overrides a base one of the
    same name.
    Also covered here (by the exact comparison or a pinned example):
    - (A tag with an empty value is not stored by GDAL, so the generator gives non-empty values.)
    - SW9: Rewriting a file gives a later (or equal) written_at (the freshness chain that uses it is in mws/test_layer_files.py LF3 and area_sown FR1-FR5).
    """
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / "t.tif"
        store.write_stack(path, np.zeros((1, 2, 2), dtype="int16"), TRANSFORM, "EPSG:4326", ["a"], None, tags=extra)
        first = store.read_tags(path)
        store.write_stack(path, np.zeros((1, 2, 2), dtype="int16"), TRANSFORM, "EPSG:4326", ["a"], None)
        second = store.read_tags(path)
    base = {"method_version": METHOD_VERSION, "manual": MANUAL_EDITION}
    for key, value in {**base, **{k: str(v) for k, v in extra.items()}}.items():
        assert first[key] == value
    written = dt.datetime.fromisoformat(first["written_at"])
    assert written.microsecond == 0 and "." not in first["written_at"]
    assert dt.datetime.fromisoformat(second["written_at"]) >= written
    assert second["method_version"] == METHOD_VERSION and second["manual"] == MANUAL_EDITION


