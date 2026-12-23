"""Hypothesis generators for the 2020 rule. Each hugs the places the rule changes: the limits of each indicator (exactly on them, a
hair either side), a missing value, the trigger being 0, 1, missing or another number, the onset week at the ends of the season
(before week 19, 21, the last window 40, 41-43, after 43, no onset)."""
import numpy as np
from hypothesis import strategies as st
from hypothesis.extra.numpy import arrays

NAN = float("nan")
WINDOWS = 22
LIMITS = {"vci": (40.0, 60.0), "mai": (50.0, 75.0), "sown": (75.0, 85.0)}


def around(limit):
    """The limit, a hair below and above it, and a whole unit either side."""
    return [limit - 1, float(np.nextafter(limit, -np.inf)), limit, float(np.nextafter(limit, np.inf)), limit + 1]


def values(name):
    """Values of an indicator: any number in a plausible range, and the places that matter, and missing, and the extremes."""
    low, high = LIMITS[name]
    return st.one_of(st.floats(-20, 250), st.sampled_from(around(low) + around(high) + [0.0, 100.0, -np.inf, np.inf, NAN]))


VCI_VALUES, MAI_VALUES, SOWN_VALUES = values("vci"), values("mai"), values("sown")
IMPACT_CLASSES = st.integers(0, 2)                 # normal, moderate, severe
WINDOW_CLASSES = st.integers(0, 3)                 # none, mild, moderate, severe


@st.composite
def window_inputs(draw, max_size=8):
    """(trigger bool, vci, mai, sown classes): arrays of windows, one entry each."""
    n = draw(st.integers(1, max_size))
    trigger = draw(arrays(np.bool_, (n,), elements=st.booleans()))
    classes = [draw(arrays(np.uint8, (n,), elements=IMPACT_CLASSES)) for _ in range(3)]
    return (trigger, *classes)


@st.composite
def class_matrix(draw, max_windows=22, max_pixels=3):
    """(windows, pixels) uint8 window classes 0-3, for weekly labels."""
    n, p = draw(st.integers(1, max_windows)), draw(st.integers(1, max_pixels))
    return draw(arrays(np.uint8, (n, p), elements=WINDOW_CLASSES))


ONSET_WEEKS = st.sampled_from([NAN, 15.0, 19.0, 20.0, 21.0, 25.0, 30.0, 38.0, 39.0, 40.0, 41.0, 42.0, 43.0, 44.0])
TRIGGER_VALUES = st.sampled_from([0.0, 1.0, 1.0, NAN, 2.0])


@st.composite
def season_cases(draw, pixels=3):
    """The arguments of classify.classify_arrays for a row of `pixels` pixels: onset (1, p), triggers, vci, mai, fallback
    (22, 1, p), sown, crop (1, p), dry_total, dry_longest (1, p)."""
    def field(shape, elements, dtype=np.float64):
        return draw(arrays(dtype, shape, elements=elements))
    return {"onset": field((1, pixels), ONSET_WEEKS),
            "triggers": field((WINDOWS, 1, pixels), TRIGGER_VALUES),
            "vci": field((WINDOWS, 1, pixels), VCI_VALUES),
            "mai": field((WINDOWS, 1, pixels), MAI_VALUES),
            "sown": field((1, pixels), SOWN_VALUES),
            "crop": field((1, pixels), st.booleans(), np.bool_),
            "fallback": field((WINDOWS, 1, pixels), st.sampled_from([0.0, 1.0, NAN])),
            "dry_total": field((1, pixels), st.one_of(st.integers(0, 25).map(float), st.just(NAN))),
            "dry_longest": field((1, pixels), st.one_of(st.integers(0, 25).map(float), st.just(NAN)))}


def pixel(case, j):
    """The arguments of oracle.season for pixel j of a season case."""
    return dict(onset=float(case["onset"][0, j]), triggers=case["triggers"][:, 0, j].tolist(), vci=case["vci"][:, 0, j].tolist(),
                mai=case["mai"][:, 0, j].tolist(), sown=float(case["sown"][0, j]), crop=bool(case["crop"][0, j]),
                fallback=case["fallback"][:, 0, j].tolist(), dry_total=float(case["dry_total"][0, j]),
                dry_longest=float(case["dry_longest"][0, j]))
