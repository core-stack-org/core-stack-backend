"""Writing and reading the rasters, and 16-bit storage (primer 2.11; store.write_stack, read_bands, band_names, read_tags, raster_profile, to_int16).

store.write_stack(path, data (bands, rows, cols), transform, crs, names, nodata, tags): writes <name>.tmp and moves it into place, so a file that exists
is always whole; band descriptions are the names; a wrong number of names raises ValueError. store.read_bands(path, names, window): the bands as float32 with
the nodata value turned into NaN, by name, in the order asked (all bands if no names). store.to_int16(values, scale): scaled, rounded half to even,
clipped to -32767..32767, NaN becomes -32768. read_tags returns the file's tags (method_version, manual, written_at, and the ones given).
Start from: S.INT16_VALUES, S.BAND_NAMES; oracle (none needed: the rules are in this docstring).
"""
import math
import tempfile
from pathlib import Path

import numpy as np
import pytest
from hypothesis import HealthCheck, given, settings, strategies as st
from hypothesis.extra.numpy import arrays
from rasterio.transform import from_origin

from computing.drought.local import store
from computing.drought.local.properties.pipeline import strategies as S
from computing.drought.local.properties.scaffold import to_write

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


@to_write
@given(value=S.INT16_VALUES, scale=st.sampled_from([1.0, 10.0, 100.0, 10000.0]))
def test_SW2_int16_storage(value, scale):
    """SW2. to_int16([value], scale): NaN -> -32768; otherwise round(value x scale) half to even, clipped to -32767..32767; a real value never gives -32768;
    dtype int16. (0.5 -> 0, 1.5 -> 2, 2.5 -> 2.)
    Also covered here (by the exact comparison or a pinned example):
    - SW3: a <= b implies to_int16(a, 10) <= to_int16(b, 10); and |to_int16(v, s) / s - v| <= 0.5 / s inside the range (-3276.7 .. 3276.7 at scale 10).
    """


@to_write
def test_SW4_written_whole_or_not():
    """SW4. A write that raises (for example the wrong number of names, or a data array that rasterio rejects) leaves no file at the path and no .tmp;
    an earlier file at that path is not changed by a failed write.
    Also covered here (by the exact comparison or a pinned example):
    - SW5: write_stack with 2 names for 3 bands raises ValueError('2 names for 3 bands') and creates no file; a 2-D array is one band.
    """


@to_write
def test_SW6_bands_by_name():
    """SW6. read_bands(path, ['nope']) raises ValueError (list.index); reading a window gives that window of each band; names=None gives every band in file order."""


@to_write
def test_SW7_float_nan_and_predictor():
    """SW7. A float32 stack with NaN nodata reads back NaN where it was NaN (no equality-to-nan trap); the file uses predictor 3 for floats and 2 for integers
    (read the profile)."""


@to_write
def test_SW8_tags():
    """SW8. read_tags(path) has method_version, manual, written_at (ISO to the second) and the tags passed, as strings; a given tag overrides a base one of the
    same name.
    Also covered here (by the exact comparison or a pinned example):
    - SW9: Rewriting a file gives a later (or equal) written_at; mws.inputs_stamp joins the inputs' written_at tags, so a rewrite changes the stamp (the freshness chain in mws/test_layer_files.py LF3 and area_sown FR1-FR5).
    """


