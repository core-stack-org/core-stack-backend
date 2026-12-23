"""Hypothesis generators for the VCI and MAI properties. Values are exact in binary (whole numbers, or multiples of 1/16 or
1/8), so the oracle and the code can be compared on the lines themselves, and each generator hugs a place a rule changes
(no-data codes, 32700, a zero sum, a missing composite)."""
import numpy as np
from hypothesis import strategies as st
from hypothesis.extra.numpy import arrays

NAN = float("nan")
NODATA_REFLECTANCE = -28672

# ---- bands and the cloud state ----------------------------------------------------------------------------------------
REFLECTANCE = st.integers(min_value=-100, max_value=16000)                              # MOD09A1 valid range
REFLECTANCE_OR_NODATA = st.one_of(REFLECTANCE, st.just(NODATA_REFLECTANCE))
STATE = st.one_of(st.integers(0, 65535), st.sampled_from([0, 1, 2, 3, 4, 1024, 1028, 65535]))
CLOUD_BITS = st.sampled_from([2, 10])                                                    # shadow, internal cloud flag

# ---- images of one window ---------------------------------------------------------------------------------------------
INDEX_VALUE = st.one_of(st.integers(-16, 16).map(lambda n: np.float32(n / 16)), st.just(np.float32(NAN)))


@st.composite
def image_sets(draw, max_images=5, max_pixels=4):
    """(values, clear): values (images, pixels) float32 indices (multiples of 1/16, some NaN); clear (images, pixels) bool."""
    images, pixels = draw(st.integers(1, max_images)), draw(st.integers(1, max_pixels))
    values = draw(arrays(np.float32, (images, pixels), elements=INDEX_VALUE))
    clear = draw(arrays(np.bool_, (images, pixels), elements=st.booleans()))
    return values, clear


# ---- a value against its history (VCI) --------------------------------------------------------------------------------
HISTORY_VALUE = st.integers(-8, 16).map(lambda n: np.float32(n / 16))


@st.composite
def vci_cases(draw, spread=True, max_years=12, max_pixels=3):
    """(value, history): history (years, pixels) float32, the season being the last row; value (pixels,). With spread,
    every pixel's history has a highest above its lowest."""
    years, pixels = draw(st.integers(2, max_years)), draw(st.integers(1, max_pixels))
    history = draw(arrays(np.float32, (years, pixels), elements=HISTORY_VALUE))
    value = draw(arrays(np.float32, (pixels,), elements=st.integers(-10, 18).map(lambda n: np.float32(n / 16))))
    if spread:
        history[0] = np.minimum(history[0], history.min(axis=0))
        history[-1] = np.maximum(history[-1], history.max(axis=0) + np.float32(0.0625))
    return value, history


# ---- composites of ET and PET (MAI) -----------------------------------------------------------------------------------
RAW_FLUX = st.one_of(st.integers(0, 600), st.sampled_from([0, 32700, 32701, 32761, 32767, -1]))
SHARES = st.integers(1, 8).map(lambda n: n / 8)                                          # share of a composite's days in the window


@st.composite
def composite_sets(draw, max_composites=5, max_pixels=4, allow_missing=False):
    """(et, pet, weights): lists, one entry per composite, of raw int32 arrays (pixels,) (a few coded or negative values);
    with allow_missing an entry can be None (a composite file missing at NASA) in both lists."""
    composites, pixels = draw(st.integers(1, max_composites)), draw(st.integers(1, max_pixels))
    et = [draw(arrays(np.int32, (pixels,), elements=RAW_FLUX)) for _ in range(composites)]
    pet = [draw(arrays(np.int32, (pixels,), elements=RAW_FLUX)) for _ in range(composites)]
    if allow_missing:
        for i in range(composites):
            if draw(st.integers(0, 5)) == 0:
                et[i] = pet[i] = None
    weights = [draw(SHARES) for _ in range(composites)]
    return et, pet, weights


# ---- a window of the season for the file-reading blocks ---------------------------------------------------------------
SEASON_YEARS = st.integers(2001, 2030)
WINDOW_WEEKS = st.sampled_from([19, 21, 25, 30, 36, 40])                                 # window start weeks
