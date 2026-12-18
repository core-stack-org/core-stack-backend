"""
Pure-Python DIGIPIN (Digital Postal Index Number) implementation.

Follows the official India Post / IIT Hyderabad / NRSC-ISRO final technical
specification (EPSG:4326 bounding box 2.5..38.5 N, 63.5..99.5 E, 10-level
4x4 hierarchical quadtree grid, 16-character alphabet, continuous 10-char
canonical API format and 3-4-3 spaced display format).
"""

from __future__ import annotations

from dataclasses import dataclass
import math
import re

MIN_LAT = 2.5
MAX_LAT = 38.5
MIN_LON = 63.5
MAX_LON = 99.5

LAT_SPAN = MAX_LAT - MIN_LAT  # 36.0 deg
LON_SPAN = MAX_LON - MIN_LON  # 36.0 deg

MAX_LEVEL = 10
MIN_LEVEL = 1

# Official 4x4 DIGIPIN grid matrix:
# row 0 = northernmost quarter, row 3 = southernmost quarter
# col 0 = westernmost quarter, col 3 = easternmost quarter
DIGIPIN_GRID = (
    ("F", "C", "9", "8"),
    ("J", "3", "2", "7"),
    ("K", "4", "5", "6"),
    ("L", "M", "P", "T"),
)

ALLOWED_CHARS = frozenset("23456789CJKLMPFT")
CHAR_TO_ROW_COL = {
    ch: (r, c)
    for r, row in enumerate(DIGIPIN_GRID)
    for c, ch in enumerate(row)
}

_METERS_PER_DEG_LAT = 111_320.0
_PREFIX_LABEL_RE = re.compile(r"^(?:DIGIPIN\s*[:#-]?\s*)", re.IGNORECASE)


@dataclass(frozen=True)
class DigipinArea:
    """Decoded DIGIPIN cell geometry at any hierarchical level (1..10)."""

    code: str
    display: str
    level: int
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
            "display": self.display,
            "level": self.level,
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


def in_digipin_bounds(lat: float, lon: float) -> bool:
    """Return True if (lat, lon) lies inside the official DIGIPIN bounding box."""
    try:
        lat_f = float(lat)
        lon_f = float(lon)
    except (TypeError, ValueError):
        return False
    if not (math.isfinite(lat_f) and math.isfinite(lon_f)):
        return False
    return (MIN_LAT <= lat_f <= MAX_LAT) and (MIN_LON <= lon_f <= MAX_LON)


def level_cell_size_deg(level: int) -> float:
    """Return grid cell width/height in degrees at DIGIPIN level (1..10)."""
    lvl = int(level)
    if not (MIN_LEVEL <= lvl <= MAX_LEVEL):
        raise ValueError(f"DIGIPIN level must be between {MIN_LEVEL} and {MAX_LEVEL}.")
    return LAT_SPAN / (4**lvl)


def format_digipin_display(code: str) -> str:
    """
    Format a DIGIPIN using the official 3-4-3 space-grouped display pattern.
    Examples:
      '4T396F42L7' -> '4T3 96F4 2L7'
      '4T396F'     -> '4T3 96F'
      '4T3'        -> '4T3'
    """
    cleaned = normalize_digipin(code, allow_prefix=True)
    n = len(cleaned)
    if n <= 3:
        return cleaned
    if n <= 7:
        return f"{cleaned[:3]} {cleaned[3:]}"
    return f"{cleaned[:3]} {cleaned[3:7]} {cleaned[7:]}"


def normalize_digipin(code: str, *, allow_prefix: bool = True) -> str:
    """
    Normalize a DIGIPIN string to canonical continuous uppercase form.

    Accepts canonical continuous strings ('4T396F42L7'), official 3-4-3 spaced
    display strings ('4T3 96F4 2L7'), legacy hyphenated strings ('4T3-96F-42L7'),
    dotted strings ('4T3.96F4.2L7'), and optional 'DIGIPIN ' prefixes.
    """
    if not isinstance(code, str):
        raise ValueError("DIGIPIN must be a string.")
    raw = _PREFIX_LABEL_RE.sub("", code.strip())
    cleaned = re.sub(r"[\s\-\.]+", "", raw).upper()
    if not cleaned:
        raise ValueError("DIGIPIN cannot be empty.")
    if allow_prefix:
        if not (MIN_LEVEL <= len(cleaned) <= MAX_LEVEL):
            raise ValueError(
                f"DIGIPIN length must be between {MIN_LEVEL} and {MAX_LEVEL} characters."
            )
    elif len(cleaned) != MAX_LEVEL:
        raise ValueError("Full DIGIPIN must be a continuous 10-character string.")

    invalid = [ch for ch in cleaned if ch not in ALLOWED_CHARS]
    if invalid:
        raise ValueError(
            f"Invalid character(s) {''.join(sorted(set(invalid)))!r} in DIGIPIN. "
            "Allowed characters: 2,3,4,5,6,7,8,9,C,J,K,L,M,P,F,T."
        )
    return cleaned


def is_valid_digipin(code: str, *, allow_prefix: bool = True) -> bool:
    """Return True if ``code`` is a valid DIGIPIN (or coarse prefix when enabled)."""
    try:
        normalize_digipin(code, allow_prefix=allow_prefix)
        return True
    except ValueError:
        return False


def encode_digipin(
    lat: float,
    lon: float,
    level: int = MAX_LEVEL,
    *,
    strict: bool = False,
) -> str | None:
    """
    Encode WGS84 (latitude, longitude) to a canonical DIGIPIN at level 1..10.

    Returns ``None`` outside the official DIGIPIN bounding box unless
    ``strict=True`` is specified, in which case ``ValueError`` is raised.
    """
    lvl = int(level)
    if not (MIN_LEVEL <= lvl <= MAX_LEVEL):
        raise ValueError(f"DIGIPIN level must be between {MIN_LEVEL} and {MAX_LEVEL}.")

    lat_f = float(lat)
    lon_f = float(lon)
    if not in_digipin_bounds(lat_f, lon_f):
        if strict:
            raise ValueError(
                f"Coordinates ({lat_f}, {lon_f}) are outside the DIGIPIN bounding box "
                f"(lat {MIN_LAT}..{MAX_LAT}, lon {MIN_LON}..{MAX_LON})."
            )
        return None

    min_lat, max_lat = MIN_LAT, MAX_LAT
    min_lon, max_lon = MIN_LON, MAX_LON
    chars: list[str] = []

    for _ in range(lvl):
        lat_div = (max_lat - min_lat) / 4.0
        lon_div = (max_lon - min_lon) / 4.0

        row = 3 - math.floor((lat_f - min_lat) / lat_div)
        col = math.floor((lon_f - min_lon) / lon_div)

        row = max(0, min(row, 3))
        col = max(0, min(col, 3))

        chars.append(DIGIPIN_GRID[row][col])

        next_max_lat = min_lat + lat_div * (4 - row)
        next_min_lat = min_lat + lat_div * (3 - row)
        next_min_lon = min_lon + lon_div * col
        next_max_lon = next_min_lon + lon_div

        min_lat, max_lat = next_min_lat, next_max_lat
        min_lon, max_lon = next_min_lon, next_max_lon

    return "".join(chars)


def encode_digipin_resolutions(
    lat: float,
    lon: float,
    levels: tuple[int, ...] | list[int] | range = range(1, MAX_LEVEL + 1),
) -> dict[str, str] | None:
    """Encode (lat, lon) into all requested DIGIPIN prefix levels (1..10)."""
    full = encode_digipin(lat, lon, level=MAX_LEVEL, strict=False)
    if full is None:
        return None
    out: dict[str, str] = {}
    for lvl in levels:
        lvl_i = int(lvl)
        if not (MIN_LEVEL <= lvl_i <= MAX_LEVEL):
            raise ValueError(f"DIGIPIN level must be between {MIN_LEVEL} and {MAX_LEVEL}.")
        out[str(lvl_i)] = full[:lvl_i]
    return out


def decode_digipin(code: str) -> DigipinArea:
    """Decode any valid DIGIPIN (levels 1..10) into its bounding box and center."""
    cleaned = normalize_digipin(code, allow_prefix=True)
    min_lat, max_lat = MIN_LAT, MAX_LAT
    min_lon, max_lon = MIN_LON, MAX_LON

    for ch in cleaned:
        ri, ci = CHAR_TO_ROW_COL[ch]
        lat_div = (max_lat - min_lat) / 4.0
        lon_div = (max_lon - min_lon) / 4.0

        lat1 = max_lat - lat_div * (ri + 1)
        lat2 = max_lat - lat_div * ri
        lon1 = min_lon + lon_div * ci
        lon2 = min_lon + lon_div * (ci + 1)

        min_lat, max_lat = lat1, lat2
        min_lon, max_lon = lon1, lon2

    center_lat = (min_lat + max_lat) * 0.5
    center_lon = (min_lon + max_lon) * 0.5
    cos_lat = max(math.cos(math.radians(abs(center_lat))), 1e-6)
    approx_height_m = (max_lat - min_lat) * _METERS_PER_DEG_LAT
    approx_width_m = (max_lon - min_lon) * _METERS_PER_DEG_LAT * cos_lat

    return DigipinArea(
        code=cleaned,
        display=format_digipin_display(cleaned),
        level=len(cleaned),
        south=min_lat,
        west=min_lon,
        north=max_lat,
        east=max_lon,
        latitude_center=center_lat,
        longitude_center=center_lon,
        approx_width_m=approx_width_m,
        approx_height_m=approx_height_m,
    )


def common_enclosing_digipin(
    min_lat: float,
    min_lon: float,
    max_lat: float,
    max_lon: float,
) -> str | None:
    """
    Return the longest single DIGIPIN prefix (1..10) that completely encloses the
    bounding box, or None if outside DIGIPIN bounds or spanning multiple level-1 cells.
    """
    if not (in_digipin_bounds(min_lat, min_lon) and in_digipin_bounds(max_lat, max_lon)):
        return None
    sw = encode_digipin(min_lat, min_lon, level=MAX_LEVEL, strict=False)
    ne = encode_digipin(max_lat, max_lon, level=MAX_LEVEL, strict=False)
    if not sw or not ne:
        return None
    prefix: list[str] = []
    for c1, c2 in zip(sw, ne):
        if c1 == c2:
            prefix.append(c1)
        else:
            break
    return "".join(prefix) if prefix else None
