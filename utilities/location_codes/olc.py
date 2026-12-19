"""
Pure-Python Open Location Code (OLC / Plus Code) implementation.

Implements exact integer-scaled encoding, decoding, validation, shortening,
nearest recovery, and enclosing bounding-cell computation with zero third-party
dependencies.
"""

from __future__ import annotations

from dataclasses import dataclass
import math
import re

ALPHABET = "23456789CFGHJMPQRVWX"
ENCODING_BASE = len(ALPHABET)  # 20
_CHAR_TO_VAL = {ch: idx for idx, ch in enumerate(ALPHABET)}

SEPARATOR = "+"
SEPARATOR_POSITION = 8
PADDING_CHAR = "0"

LATITUDE_MAX = 90.0
LONGITUDE_MAX = 180.0

PAIR_CODE_LENGTH = 10
MAX_DIGIT_COUNT = 15
MIN_TRIMMABLE_CODE_LEN = 6

# Grid refinement beyond pair length 10 uses 5 latitude rows x 4 longitude columns.
GRID_ROWS = 5
GRID_COLUMNS = 4
GRID_CODE_LENGTH = MAX_DIGIT_COUNT - PAIR_CODE_LENGTH  # 5

# Exact integer multipliers for the finest (length 15) grid:
# Pair precision at length 10 is 1/8000 degree (20^-3).
# Five subsequent grid steps divide lat by 5^5 = 3125 and lon by 4^5 = 1024.
PAIR_PRECISION = 8000  # 20^3
GRID_LAT_MULTIPLIER = GRID_ROWS**GRID_CODE_LENGTH  # 3125
GRID_LNG_MULTIPLIER = GRID_COLUMNS**GRID_CODE_LENGTH  # 1024
LAT_INTEGER_MULTIPLIER = PAIR_PRECISION * GRID_LAT_MULTIPLIER  # 25_000_000
LNG_INTEGER_MULTIPLIER = PAIR_PRECISION * GRID_LNG_MULTIPLIER  # 8_192_000

# Resolutions in degrees for pair positions (lengths 2, 4, 6, 8, 10).
PAIR_RESOLUTIONS = (20.0, 1.0, 0.05, 0.0025, 0.000125)
VALID_PAIR_LENGTHS = (2, 4, 6, 8, 10)
DEFAULT_RESOLUTION_LENGTHS = (2, 4, 6, 8, 10, 11)

_METERS_PER_DEG_LAT = 111_320.0
_OLC_TOKEN_RE = re.compile(r"^[23456789CFGHJMPQRVWX0]+\+[23456789CFGHJMPQRVWX]*$")


@dataclass(frozen=True)
class OLCArea:
    """Decoded Open Location Code cell geometry."""

    code: str
    code_length: int
    south: float
    west: float
    north: float
    east: float
    latitude_center: float
    longitude_center: float
    approx_width_m: float
    approx_height_m: float

    @property
    def bbox(self) -> tuple[float, float, float, float]:
        """Return GeoJSON/Shapely bounding box tuple (west, south, east, north)."""
        return (self.west, self.south, self.east, self.north)

    def to_dict(self) -> dict:
        return {
            "code": self.code,
            "code_length": self.code_length,
            "south": round(self.south, 8),
            "west": round(self.west, 8),
            "north": round(self.north, 8),
            "east": round(self.east, 8),
            "latitude_center": round(self.latitude_center, 6),
            "longitude_center": round(self.longitude_center, 6),
            "approx_width_m": round(self.approx_width_m, 2),
            "approx_height_m": round(self.approx_height_m, 2),
            "bbox": [
                round(self.west, 8),
                round(self.south, 8),
                round(self.east, 8),
                round(self.north, 8),
            ],
        }


def _clip_latitude(lat: float) -> float:
    return min(LATITUDE_MAX, max(-LATITUDE_MAX, float(lat)))


def _normalize_longitude(lon: float) -> float:
    val = float(lon)
    while val < -LONGITUDE_MAX:
        val += 360.0
    while val >= LONGITUDE_MAX:
        val -= 360.0
    return val


def _precision_by_length(code_length: int) -> tuple[float, float]:
    """Return (lat_deg, lon_deg) cell dimensions for an OLC code length."""
    if code_length <= PAIR_CODE_LENGTH:
        res = PAIR_RESOLUTIONS[(code_length // 2) - 1]
        return res, res
    extra = min(code_length, MAX_DIGIT_COUNT) - PAIR_CODE_LENGTH
    base = PAIR_RESOLUTIONS[-1]
    return base / (GRID_ROWS**extra), base / (GRID_COLUMNS**extra)


def cell_dimensions_deg(code_length: int) -> tuple[float, float]:
    """Public helper returning (lat_step_deg, lon_step_deg) for a valid OLC length."""
    if code_length < 2 or (code_length < PAIR_CODE_LENGTH and code_length % 2 == 1):
        raise ValueError(f"Invalid OLC code length: {code_length}")
    clamped = min(int(code_length), MAX_DIGIT_COUNT)
    return _precision_by_length(clamped)


def normalize_olc(code: str) -> str:
    """Normalize whitespace and casing for an OLC string without altering structure."""
    if not isinstance(code, str):
        raise ValueError("OLC code must be a string.")
    cleaned = code.strip().upper()
    if not is_valid(cleaned):
        raise ValueError(f"Invalid Open Location Code: {code!r}")
    return cleaned


def is_valid(code: str) -> bool:
    """Return True if ``code`` is a syntactically valid full or short OLC."""
    if not isinstance(code, str):
        return False
    code = code.strip().upper()
    if not code or SEPARATOR not in code:
        return False
    sep_idx = code.find(SEPARATOR)
    # Only one '+' is allowed.
    if code.find(SEPARATOR, sep_idx + 1) != -1:
        return False
    # '+' must be at an even position <= SEPARATOR_POSITION, and never at 0.
    if sep_idx == 0 or sep_idx > SEPARATOR_POSITION or sep_idx % 2 == 1:
        return False
    # Single character after '+' is invalid (valid suffixes are 0 or >=2 chars).
    after_sep = code[sep_idx + 1 :]
    if len(after_sep) == 1:
        return False
    if not _OLC_TOKEN_RE.match(code):
        return False

    # Validate padding rules: padding only appears before '+' and only in pairs
    # for full codes (sep_idx == 8), with no non-pad chars after padding and no chars after '+'.
    if PADDING_CHAR in code:
        if sep_idx < SEPARATOR_POSITION:
            return False
        if len(after_sep) > 0:
            return False
        first_pad = code.find(PADDING_CHAR)
        if first_pad == 0 or first_pad % 2 == 1:
            return False
        pad_section = code[first_pad:sep_idx]
        if any(ch != PADDING_CHAR for ch in pad_section):
            return False

    # Validate first pair bounds for full codes (lat in [0..8], lon in [0..17]).
    if sep_idx == SEPARATOR_POSITION:
        if _CHAR_TO_VAL[code[0]] >= 9:
            return False
        if _CHAR_TO_VAL[code[1]] >= 18:
            return False

    return True


def is_short(code: str) -> bool:
    """Return True if ``code`` is a valid shortened OLC."""
    if not is_valid(code):
        return False
    cleaned = code.strip().upper()
    return 0 < cleaned.find(SEPARATOR) < SEPARATOR_POSITION


def is_full(code: str) -> bool:
    """Return True if ``code`` is a valid full global OLC."""
    if not is_valid(code):
        return False
    cleaned = code.strip().upper()
    return cleaned.find(SEPARATOR) == SEPARATOR_POSITION


def encode(lat: float, lon: float, code_length: int = PAIR_CODE_LENGTH) -> str:
    """
    Encode WGS84 (latitude, longitude) into a full Open Location Code.

    Supported ``code_length`` values: 2, 4, 6, 8, 10, 11, 12, 13, 14, 15.
    """
    if not (math.isfinite(float(lat)) and math.isfinite(float(lon))):
        raise ValueError("Latitude and longitude must be finite numbers.")
    length = int(code_length)
    if length < 2 or (length < PAIR_CODE_LENGTH and length % 2 == 1):
        raise ValueError(
            f"Invalid OLC code_length {code_length}. Use 2, 4, 6, 8, or 10..15."
        )
    if length > MAX_DIGIT_COUNT:
        length = MAX_DIGIT_COUNT

    lat_c = _clip_latitude(lat)
    lon_c = _normalize_longitude(lon)

    # Keep the North Pole strictly inside the topmost cell of the requested resolution.
    if lat_c == LATITUDE_MAX:
        lat_res, _ = _precision_by_length(length)
        lat_c = lat_c - (lat_res * 0.5)

    # Exact integer scaling avoids floating-point boundary drift.
    # Add tiny epsilon (1e-6 of a length-15 cell, ~1e-13 deg) only to stabilize
    # binary representation of exact multiples like 1.0 or 0.05.
    lat_val = int(math.floor((lat_c + LATITUDE_MAX) * LAT_INTEGER_MULTIPLIER + 1e-6))
    lng_val = int(math.floor((lon_c + LONGITUDE_MAX) * LNG_INTEGER_MULTIPLIER + 1e-6))

    max_lat_int = int(2 * LATITUDE_MAX * LAT_INTEGER_MULTIPLIER) - 1
    max_lng_int = int(2 * LONGITUDE_MAX * LNG_INTEGER_MULTIPLIER) - 1
    lat_val = max(0, min(lat_val, max_lat_int))
    lng_val = max(0, min(lng_val, max_lng_int))

    # Extract grid refinement digits (positions 11..15, least significant first).
    grid_chars: list[str] = []
    if length > PAIR_CODE_LENGTH:
        for _ in range(GRID_CODE_LENGTH):
            lat_digit = lat_val % GRID_ROWS
            lng_digit = lng_val % GRID_COLUMNS
            grid_chars.append(ALPHABET[lat_digit * GRID_COLUMNS + lng_digit])
            lat_val //= GRID_ROWS
            lng_val //= GRID_COLUMNS
        grid_chars.reverse()
    else:
        lat_val //= GRID_LAT_MULTIPLIER
        lng_val //= GRID_LNG_MULTIPLIER

    # Extract 5 base-20 pairs (least significant first).
    pair_chars: list[str] = []
    for _ in range(PAIR_CODE_LENGTH // 2):
        lat_digit = lat_val % ENCODING_BASE
        lng_digit = lng_val % ENCODING_BASE
        pair_chars.append(ALPHABET[lng_digit])
        pair_chars.append(ALPHABET[lat_digit])
        lat_val //= ENCODING_BASE
        lng_val //= ENCODING_BASE
    pair_chars.reverse()

    if length < SEPARATOR_POSITION:
        prefix = "".join(pair_chars[:length]) + (
            PADDING_CHAR * (SEPARATOR_POSITION - length)
        )
        return prefix + SEPARATOR

    if length == SEPARATOR_POSITION:
        return "".join(pair_chars[:SEPARATOR_POSITION]) + SEPARATOR

    suffix_pairs = "".join(pair_chars[SEPARATOR_POSITION:PAIR_CODE_LENGTH])
    suffix_grid = "".join(grid_chars[: max(0, length - PAIR_CODE_LENGTH)])
    return "".join(pair_chars[:SEPARATOR_POSITION]) + SEPARATOR + suffix_pairs + suffix_grid


def encode_resolutions(
    lat: float,
    lon: float,
    lengths: tuple[int, ...] | list[int] = DEFAULT_RESOLUTION_LENGTHS,
) -> dict[str, str]:
    """Encode (lat, lon) across multiple OLC resolutions."""
    return {str(int(length)): encode(lat, lon, code_length=int(length)) for length in lengths}


def decode(code: str) -> OLCArea:
    """Decode a valid full OLC (including padded coarse codes) into an OLCArea."""
    cleaned = normalize_olc(code)
    if not is_full(cleaned):
        raise ValueError(
            f"Cannot decode shortened OLC {code!r} without a reference location."
        )

    stripped = cleaned.replace(SEPARATOR, "").replace(PADDING_CHAR, "")
    significant_len = min(len(stripped), MAX_DIGIT_COUNT)

    lat_lo = -LATITUDE_MAX
    lng_lo = -LONGITUDE_MAX
    lat_res = 400.0
    lng_res = 400.0

    pair_limit = min(significant_len, PAIR_CODE_LENGTH)
    for idx in range(0, pair_limit, 2):
        lat_res /= ENCODING_BASE
        lng_res /= ENCODING_BASE
        lat_lo += _CHAR_TO_VAL[stripped[idx]] * lat_res
        lng_lo += _CHAR_TO_VAL[stripped[idx + 1]] * lng_res

    if significant_len > PAIR_CODE_LENGTH:
        for ch in stripped[PAIR_CODE_LENGTH:significant_len]:
            val = _CHAR_TO_VAL[ch]
            row = val // GRID_COLUMNS
            col = val % GRID_COLUMNS
            lat_res /= GRID_ROWS
            lng_res /= GRID_COLUMNS
            lat_lo += row * lat_res
            lng_lo += col * lng_res

    lat_hi = min(LATITUDE_MAX, lat_lo + lat_res)
    lng_hi = min(LONGITUDE_MAX, lng_lo + lng_res)
    lat_center = min(LATITUDE_MAX, (lat_lo + lat_hi) * 0.5)
    lng_center = min(LONGITUDE_MAX, (lng_lo + lng_hi) * 0.5)

    cos_lat = max(math.cos(math.radians(abs(lat_center))), 1e-6)
    approx_height_m = (lat_hi - lat_lo) * _METERS_PER_DEG_LAT
    approx_width_m = (lng_hi - lng_lo) * _METERS_PER_DEG_LAT * cos_lat

    return OLCArea(
        code=cleaned,
        code_length=significant_len,
        south=lat_lo,
        west=lng_lo,
        north=lat_hi,
        east=lng_hi,
        latitude_center=lat_center,
        longitude_center=lng_center,
        approx_width_m=approx_width_m,
        approx_height_m=approx_height_m,
    )


def shorten(
    code: str,
    ref_lat: float,
    ref_lon: float,
    *,
    max_trim: int = 4,
) -> str:
    """
    Shorten a full OLC relative to a nearby reference coordinate.

    ``max_trim=4`` (default) produces locality-safe 6-character short codes
    (``XXXX+XX``) whenever the reference point is within 0.25 degrees (~27 km).
    Passing ``max_trim=6`` also allows 4-character codes (``XX+XX``) within
    0.0125 degrees (~1.4 km).
    """
    cleaned = normalize_olc(code)
    if not is_full(cleaned):
        raise ValueError("Passed code is not a valid full Open Location Code.")
    if PADDING_CHAR in cleaned:
        raise ValueError("Cannot shorten a padded coarse Open Location Code.")

    area = decode(cleaned)
    if area.code_length < MIN_TRIMMABLE_CODE_LEN:
        raise ValueError(f"Code length must be at least {MIN_TRIMMABLE_CODE_LEN}.")

    ref_lat_c = _clip_latitude(ref_lat)
    ref_lon_c = _normalize_longitude(ref_lon)

    lat_diff = abs(area.latitude_center - ref_lat_c)
    lon_diff = abs(area.longitude_center - ref_lon_c)
    if lon_diff > 180.0:
        lon_diff = 360.0 - lon_diff
    max_range = max(lat_diff, lon_diff)

    # Check longest trim first: 8 chars (rare), 6 chars (0.0125 deg), 4 chars (0.25 deg).
    allowed_trims = [t for t in (8, 6, 4) if t <= int(max_trim)]
    for trim_len in allowed_trims:
        pair_index = (trim_len // 2) - 1
        threshold = PAIR_RESOLUTIONS[pair_index] * 0.25
        if max_range < threshold:
            return cleaned[trim_len:]
    return cleaned


def recover_nearest(short_code: str, ref_lat: float, ref_lon: float) -> str:
    """Recover the full OLC closest to (ref_lat, ref_lon) from a short OLC."""
    cleaned = normalize_olc(short_code)
    if is_full(cleaned):
        return cleaned
    if not is_short(cleaned):
        raise ValueError(f"Invalid short Open Location Code: {short_code!r}")

    ref_lat_c = _clip_latitude(ref_lat)
    ref_lon_c = _normalize_longitude(ref_lon)

    sep_idx = cleaned.find(SEPARATOR)
    padding_len = SEPARATOR_POSITION - sep_idx
    resolution = 20.0 ** (2 - (padding_len // 2))
    half_res = resolution * 0.5

    ref_code = encode(ref_lat_c, ref_lon_c, code_length=PAIR_CODE_LENGTH)
    recovered = ref_code[:padding_len] + cleaned
    area = decode(recovered)

    lat = area.latitude_center
    lon = area.longitude_center

    if ref_lat_c + half_res < lat and lat - resolution >= -LATITUDE_MAX:
        lat -= resolution
    elif ref_lat_c - half_res > lat and lat + resolution <= LATITUDE_MAX:
        lat += resolution

    if ref_lon_c + half_res < lon:
        lon -= resolution
    elif ref_lon_c - half_res > lon:
        lon += resolution

    return encode(lat, lon, code_length=area.code_length)


def common_enclosing_olc(
    min_lat: float,
    min_lon: float,
    max_lat: float,
    max_lon: float,
) -> str | None:
    """
    Return the finest single pair-level OLC (10, 8, 6, 4, or 2) that completely
    encloses the bounding box [min_lat..max_lat] x [min_lon..max_lon].
    Returns None if the bounding box spans multiple 20-degree coarse cells.
    """
    sw = encode(min_lat, min_lon, code_length=PAIR_CODE_LENGTH).replace(SEPARATOR, "")
    ne = encode(max_lat, max_lon, code_length=PAIR_CODE_LENGTH).replace(SEPARATOR, "")
    matched_pairs = 0
    for idx in range(0, PAIR_CODE_LENGTH, 2):
        if sw[idx : idx + 2] == ne[idx : idx + 2]:
            matched_pairs += 1
        else:
            break
    if matched_pairs == 0:
        return None
    length = matched_pairs * 2
    if length < SEPARATOR_POSITION:
        return sw[:length] + (PADDING_CHAR * (SEPARATOR_POSITION - length)) + SEPARATOR
    if length == SEPARATOR_POSITION:
        return sw[:SEPARATOR_POSITION] + SEPARATOR
    return sw[:SEPARATOR_POSITION] + SEPARATOR + sw[SEPARATOR_POSITION:length]
