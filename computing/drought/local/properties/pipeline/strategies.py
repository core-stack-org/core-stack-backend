"""Hypothesis generators for the plumbing properties."""
import numpy as np
from hypothesis import strategies as st
from hypothesis.extra.numpy import arrays

STAGES = ["rain", "cropland", "vegetation", "mai", "classify", "mws"]
SEASONS = st.integers(2017, 2026)


def spelled(name):
    """A stage name as a person might type it: other case, spaces around it."""
    return st.sampled_from([name, name.upper(), name.capitalize(), f" {name}", f"{name} ", f" {name.upper()} "])


@st.composite
def stage_names(draw, with_unknown=False):
    """A list (possibly with repeats and blanks) of spelled valid stage names, in any order; with_unknown also adds a name that is not a stage."""
    chosen = draw(st.lists(st.sampled_from(STAGES), min_size=0, max_size=9))
    names = [draw(spelled(n)) for n in chosen] + draw(st.lists(st.sampled_from(["", "  "]), max_size=2))
    if with_unknown:
        names.append(draw(st.sampled_from(["foo", "Climate", "rains", "mws2", "x"])))
    return draw(st.permutations(names))


SEASON_LISTS = st.lists(SEASONS, min_size=1, max_size=5)
TILES = st.sampled_from(["h25v07", "h24v07", "h26v06"])
BAD_TILES = st.sampled_from(["", "h25", "25v07", "H25V07", "h25v7", "h251v07", "tile", "h25v07x"])

# ---- the grid ---------------------------------------------------------------------------------------------------------------
LONGITUDES = st.floats(68.0, 98.0)
LATITUDES = st.floats(6.0, 36.0)
PIXEL_ROWS = st.integers(0, 39)
PIXEL_COLS = st.integers(0, 39)


@st.composite
def masks(draw, max_side=12):
    """(height, width) boolean mask of 'inside India' pixels, sometimes with whole blocks empty."""
    h, w = draw(st.integers(1, max_side)), draw(st.integers(1, max_side))
    return draw(arrays(np.bool_, (h, w), elements=st.booleans()))


BLOCK_SIZES = st.integers(1, 6)

# ---- stored values ---------------------------------------------------------------------------------------------------------
INT16_VALUES = st.one_of(st.floats(-40000, 40000), st.sampled_from([0.0, 0.5, 1.5, 2.5, -0.5, 32766.6, 32767.4, -32766.6, -32767.4, float("nan")]))
BAND_NAMES = st.lists(st.sampled_from(["a", "b", "c", "vci_w19", "mai_w19", "onset_week"]), min_size=1, max_size=4, unique=True)

# ---- the status file ---------------------------------------------------------------------------------------------------------
SEASON_KEYS = st.integers(2017, 2026).map(str)
FINISHED = st.fixed_dictionaries({"finished_at": st.sampled_from(["2024-01-01T00:00:00", "2025-06-01T12:00:00"])})


@st.composite
def status_dicts(draw):
    """A status.json: method_version, shared rain seasons, and for a couple of regions the seasons done and the stages' seasons."""
    status = {"method_version": draw(st.sampled_from(["v1", "v0"])),
              "shared": {"rain": {"seasons": draw(st.dictionaries(SEASON_KEYS, FINISHED, max_size=3))}},
              "regions": {}}
    for region in draw(st.lists(st.sampled_from(["india", "h25v07"]), unique=True, max_size=2)):
        status["regions"][region] = {
            "seasons": draw(st.dictionaries(SEASON_KEYS, st.just({"state": "done", "method_version": "v1", "finished_at": "2024-01-01T00:00:00"}), max_size=3)),
            "mws": {"seasons": draw(st.dictionaries(SEASON_KEYS, FINISHED, max_size=3))}}
    return status
