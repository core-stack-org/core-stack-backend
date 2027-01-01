from types import SimpleNamespace
from datetime import date, datetime

import cupy as cp

from utilities.constants import LulcClass


LULC_SOURCE_DYNAMICWORLD = "dynamicworld"
LULC_SOURCE_INDIASATV3 = "indiasatv3"
# v4 = the v3 classes plus 13 plantation.
LULC_SOURCE_INDIASATV4 = "indiasatv4"
LULC_SOURCES = (LULC_SOURCE_DYNAMICWORLD, LULC_SOURCE_INDIASATV3, LULC_SOURCE_INDIASATV4)
INDIASAT_SOURCES = (LULC_SOURCE_INDIASATV3, LULC_SOURCE_INDIASATV4)

# The LulcClass values as plain ints: CuPy (13.x) cannot compare an array with an IntEnum
# member ("operand type(s) all returned NotImplemented"), so `raw == LulcClass.X` fails.
_C = SimpleNamespace(**{member.name: int(member) for member in LulcClass})


def lulc_source_for_version(lulc_version: str) -> str:
    """The IndiaSAT source of an LULC_VERSION such as "v4"."""
    return normalize_lulc_source(f"indiasat{str(lulc_version).strip().lower()}")

SEASON_KHARIF = "kharif"
SEASON_RABI = "rabi"
SEASON_ZAID = "zaid"
SEASON_STATIC = "static"

DW_WATER = 0
DW_TREES = 1
DW_CROPS = 4
DW_SHRUB_AND_SCRUB = 5
DW_BUILT = 6
DW_BARE = 7


def normalize_lulc_source(source: str) -> str:
    normalized = str(source or LULC_SOURCE_DYNAMICWORLD).strip().lower()
    if normalized not in LULC_SOURCES:
        raise ValueError(
            f"Unsupported LULC source {source!r}; expected one of {', '.join(LULC_SOURCES)}"
        )
    return normalized


def month_from_timestamp(timestamp: date | str) -> int:
    if hasattr(timestamp, "month"):
        return int(timestamp.month)

    text = str(timestamp)
    for fmt in ("%Y%m%d_%H", "%Y%m%d"):
        try:
            return datetime.strptime(text, fmt).month
        except ValueError:
            pass

    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00")).month
    except ValueError as exc:
        raise ValueError(f"Cannot parse rainfall timestamp {timestamp!r}") from exc


def season_from_month(month: int) -> str:
    if month in (7, 8, 9, 10):
        return SEASON_KHARIF
    if month in (11, 12, 1, 2):
        return SEASON_RABI
    if month in (3, 4, 5, 6):
        return SEASON_ZAID
    raise ValueError(f"Invalid month {month!r}")


def lulc_cache_key_for_timestamp(source: str, timestamp: date | str) -> str:
    source = normalize_lulc_source(source)
    if source == LULC_SOURCE_DYNAMICWORLD:
        return SEASON_STATIC
    return season_from_month(month_from_timestamp(timestamp))


def nodata_lulc_value_for_source(source: str) -> int:
    source = normalize_lulc_source(source)
    if source == LULC_SOURCE_DYNAMICWORLD:
        return DW_SHRUB_AND_SCRUB
    return int(LulcClass.BACKGROUND)


def map_lulc_to_dynamic_world(raw_lulc: cp.ndarray, source: str, timestamp: date | str) -> cp.ndarray:
    source = normalize_lulc_source(source)
    if source == LULC_SOURCE_DYNAMICWORLD:
        return raw_lulc

    season = season_from_month(month_from_timestamp(timestamp))
    return map_indiasatv3_to_dynamic_world(raw_lulc, season)


def map_indiasatv3_to_dynamic_world(raw_lulc: cp.ndarray, season: str) -> cp.ndarray:
    """IndiaSAT v3/v4 classes to the Dynamic World classes of the curve-number table.

    Used for both versions: v3 has no class 13, so the plantation rule only acts on v4.
    """
    # Background/unknown classes stay shrub/scrub instead of becoming water.
    mapped = cp.full(raw_lulc.shape, DW_SHRUB_AND_SCRUB, dtype=cp.uint8)

    mapped = cp.where(raw_lulc == _C.BUILT_UP, DW_BUILT, mapped)
    mapped = cp.where(raw_lulc == _C.TREES, DW_TREES, mapped)
    # v4 plantation (tea, coffee, rubber, orchards): trees. Its SCS "woods, good"
    # curve numbers are the nearest row to SCS "orchard or tree farm".
    mapped = cp.where(raw_lulc == _C.PLANTATION, DW_TREES, mapped)
    mapped = cp.where(raw_lulc == _C.BARREN_LAND, DW_BARE, mapped)
    mapped = cp.where(raw_lulc == _C.SHRUBS_SCRUBS, DW_SHRUB_AND_SCRUB, mapped)

    water = (
        (raw_lulc == _C.KHARIF_WATER)
        | (raw_lulc == _C.KHARIF_RABI_WATER)
        | (raw_lulc == _C.KHARIF_RABI_ZAID_WATER)
    )
    mapped = cp.where(water, DW_WATER, mapped)

    mapped = cp.where(
        raw_lulc == _C.SINGLE_KHARIF,
        DW_CROPS if season == SEASON_KHARIF else DW_SHRUB_AND_SCRUB,
        mapped,
    )
    mapped = cp.where(
        raw_lulc == _C.SINGLE_NON_KHARIF,
        DW_CROPS if season == SEASON_RABI else DW_SHRUB_AND_SCRUB,
        mapped,
    )
    mapped = cp.where(
        raw_lulc == _C.DOUBLE_CROPPING,
        DW_CROPS if season in (SEASON_KHARIF, SEASON_RABI) else DW_SHRUB_AND_SCRUB,
        mapped,
    )
    mapped = cp.where(raw_lulc == _C.TRIPLE_ANNUAL_PERENNIAL, DW_CROPS, mapped)

    return mapped.astype(cp.uint8, copy=False)
