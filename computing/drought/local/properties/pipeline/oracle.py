"""Restatements for the plumbing properties, written from the module docstrings and the primer, not from the code."""
import math

EARTH_RADIUS = 6371007.181                 # metres, the MODIS sinusoidal sphere
STAGES = ["rain", "cropland", "vegetation", "mai", "classify", "mws"]
FILES_PER_STAGE = {"rain": 1, "cropland": 1, "vegetation": 1, "mai": 1, "classify": 3, "mws": 1}
DONE, OUTDATED, READY, WAITING = "done", "outdated", "ready", "waiting"


def sinusoidal_xy(lon, lat):
    """MODIS sinusoidal metres of a longitude/latitude in degrees."""
    phi = math.radians(lat)
    return EARTH_RADIUS * math.radians(lon) * math.cos(phi), EARTH_RADIUS * phi


def lonlat(x, y):
    """The inverse: longitude/latitude in degrees of sinusoidal metres."""
    phi = y / EARTH_RADIUS
    return math.degrees(x / (EARTH_RADIUS * math.cos(phi))), math.degrees(phi)


def stage_list(names):
    """The valid stages among `names` (any case, spaces, duplicates, blanks), in run order; None if any name is unknown."""
    cleaned = {str(n).strip().lower() for n in names if str(n).strip()}
    if cleaned - set(STAGES):
        return None
    return [s for s in STAGES if s in cleaned]


def block_origins(region, size):
    """(row, column) of the upper-left corner of each block of up to size x size pixels that tiles a region (row_off, col_off, height, width)."""
    row_off, col_off, height, width = region
    return [(r, c) for r in range(row_off, row_off + height, size) for c in range(col_off, col_off + width, size)]


def season_state(done_record, method_version_matches, cropland_outdated, gaps):
    """The state of a season: done (finished with this method version and its cropland current), outdated (finished but made from other land
    cover or another method version), else waiting if inputs are missing, else ready."""
    if done_record:
        if cropland_outdated or not method_version_matches:
            return OUTDATED
        return DONE
    return WAITING if gaps else READY


# Which downloaded inputs each stage needs (primer 2.11): a season waits for a stage only if it lacks one of that stage's inputs.
STAGE_NEEDS = {"rain": {"chirps", "boundaries"}, "cropland": {"lulc"}, "vegetation": {"mod09a1"}, "mai": {"mod16a2gf"},
               "classify": {"chirps", "boundaries", "lulc", "mod09a1", "mod16a2gf"}, "mws": {"chirps", "boundaries", "lulc", "mod09a1", "mod16a2gf"}}
INPUTS = ["chirps", "mod09a1", "mod16a2gf", "lulc", "boundaries"]
INPUT_WORDS = {"chirps": "CHIRPS", "mod09a1": "MOD09A1", "mod16a2gf": "MOD16A2GF", "lulc": "lulc_v4", "boundaries": "onset regions"}
