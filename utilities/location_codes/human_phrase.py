"""
Human-interpretable location phrases, CoRE Stack entity handles, and universal
location code input parsing.

Combines Open Location Codes (Plus Codes), India Post DIGIPINs, relative
compass/distance landmarks, and CoRE Stack entity handles into a single
human-readable and map-pasteable representation across CoRE Stack.
"""

from __future__ import annotations

from dataclasses import dataclass
import math
import re
from typing import Any, Callable

from .digipin import (
    MAX_LEVEL as DIGIPIN_MAX_LEVEL,
    decode_digipin,
    encode_digipin,
    encode_digipin_resolutions,
    format_digipin_display,
    is_valid_digipin,
    normalize_digipin,
)
from .olc import (
    DEFAULT_RESOLUTION_LENGTHS,
    decode as decode_olc,
    encode as encode_olc,
    encode_resolutions as encode_olc_resolutions,
    is_full as is_full_olc,
    is_short as is_short_olc,
    is_valid as is_valid_olc,
    normalize_olc,
    recover_nearest as recover_nearest_olc,
    shorten as shorten_olc,
)
from .polygon_cover import (
    approx_polygon_area_ha,
    coerce_shapely_geometry,
    cover_polygon_adaptive,
    cover_polygon_fixed,
    enclosing_codes_for_geometry,
    interior_anchor_point,
    natural_resolutions_for_area_ha,
)

ENTITY_PREFIX_MAP = {
    "state": "CS-STATE",
    "district": "CS-DIST",
    "tehsil": "CS-TEH",
    "block": "CS-TEH",
    "gram_panchayat": "CS-GP",
    "gp": "CS-GP",
    "basin": "CS-BASIN",
    "sub_basin": "CS-SUBBASIN",
    "mws": "CS-MWS",
    "village": "CS-VIL",
    "waterbody": "CS-WB",
    "zoi": "CS-ZOI",
    "plan": "CS-PLAN",
    "settlement": "CS-SETTLEMENT",
    "well": "CS-WELL",
    "waterbody_structure": "CS-WBSTRUCT",
    "groundwater_structure": "CS-GW",
    "agri_structure": "CS-AGRI",
    "crop_grid": "CS-CROP",
    "livelihood": "CS-LIVELIHOOD",
    "agrohorticulture": "CS-AGROHORT",
    "maintenance": "CS-MAINT",
    "desilting": "CS-DESILT",
    "commons_item": "CS-CC",
    "stac_item": "CS-STAC",
    "point": "CS-PT",
}

PREFIX_TO_ENTITY_TYPE = {
    "CS-STATE": "state",
    "CS-DIST": "district",
    "CS-TEH": "tehsil",
    "CS-GP": "gram_panchayat",
    "CS-BASIN": "basin",
    "CS-SUBBASIN": "sub_basin",
    "CS-MWS": "mws",
    "CS-VIL": "village",
    "CS-WB": "waterbody",
    "CS-ZOI": "zoi",
    "CS-PLAN": "plan",
    "CS-SETTLEMENT": "settlement",
    "CS-WELL": "well",
    "CS-WBSTRUCT": "waterbody_structure",
    "CS-GW": "groundwater_structure",
    "CS-AGRI": "agri_structure",
    "CS-CROP": "crop_grid",
    "CS-LIVELIHOOD": "livelihood",
    "CS-AGROHORT": "agrohorticulture",
    "CS-MAINT": "maintenance",
    "CS-DESILT": "desilting",
    "CS-CC": "commons_item",
    "CS-STAC": "stac_item",
    "CS-PT": "point",
}

_CS_HANDLE_RE = re.compile(
    r"^(?P<prefix>CS-[A-Z]+)(?::(?P<entity_id>[^@\s]+))?@(?P<code>.+)$",
    re.IGNORECASE,
)
_SHORT_OLC_PHRASE_RE = re.compile(
    r"^(?P<code>[23456789CFGHJMPQRVWX]{2,6}\+[23456789CFGHJMPQRVWX]{2,})(?:[\s,]+(?P<locality>.+))?$",
    re.IGNORECASE,
)
_FULL_OLC_PHRASE_RE = re.compile(
    r"^(?P<code>[23456789CFGHJMPQRVWX0]{8}\+[23456789CFGHJMPQRVWX]*)(?:[\s,]+(?P<locality>.+))?$",
    re.IGNORECASE,
)
_LAT_LON_RE = re.compile(
    r"^\s*(?P<lat>[+-]?\d+(?:\.\d+)?)\s*[,;\s]\s*(?P<lon>[+-]?\d+(?:\.\d+)?)\s*$"
)

_COMPASS_8 = ("N", "NE", "E", "SE", "S", "SW", "W", "NW")
_EARTH_RADIUS_KM = 6371.0088


@dataclass(frozen=True)
class ResolvedCodeInput:
    """Normalized geometry and entity metadata decoded from a user code string."""

    scheme: str  # "olc" | "digipin" | "latlon"
    raw_input: str
    canonical_code: str
    display_code: str
    latitude: float
    longitude: float
    south: float
    west: float
    north: float
    east: float
    resolution: int | None
    is_coarse: bool
    entity_type: str | None = None
    entity_id: str | None = None
    locality_hint: str | None = None

    @property
    def bbox(self) -> tuple[float, float, float, float]:
        return (self.west, self.south, self.east, self.north)

    def to_dict(self) -> dict:
        return {
            "scheme": self.scheme,
            "raw_input": self.raw_input,
            "canonical_code": self.canonical_code,
            "display_code": self.display_code,
            "latitude": round(self.latitude, 6),
            "longitude": round(self.longitude, 6),
            "bbox": [
                round(self.west, 8),
                round(self.south, 8),
                round(self.east, 8),
                round(self.north, 8),
            ],
            "resolution": self.resolution,
            "is_coarse": self.is_coarse,
            "entity_type": self.entity_type,
            "entity_id": self.entity_id,
            "locality_hint": self.locality_hint,
        }


def haversine_km_and_bearing(
    lat1: float,
    lon1: float,
    lat2: float,
    lon2: float,
) -> tuple[float, str]:
    """Return geodesic distance in km and 8-point compass bearing from point 1 to point 2."""
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lon2 - lon1)

    a = (
        math.sin(dphi / 2.0) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2.0) ** 2
    )
    c = 2.0 * math.atan2(math.sqrt(a), math.sqrt(max(0.0, 1.0 - a)))
    dist_km = _EARTH_RADIUS_KM * c

    y = math.sin(dlambda) * math.cos(phi2)
    x = math.cos(phi1) * math.sin(phi2) - math.sin(phi1) * math.cos(phi2) * math.cos(dlambda)
    deg = (math.degrees(math.atan2(y, x)) + 360.0) % 360.0
    compass = _COMPASS_8[int((deg + 22.5) // 45.0) % 8]
    return dist_km, compass


def build_core_stack_code(
    olc_code: str,
    *,
    entity_type: str | None = None,
    entity_id: str | int | None = None,
) -> str:
    """Build a canonical queryable CoRE Stack entity handle, e.g. 'CS-MWS:12_1001@7JWV439J+26'."""
    etype_key = str(entity_type or "point").strip().lower()
    prefix = ENTITY_PREFIX_MAP.get(etype_key, "CS-PT")
    if entity_id is not None and str(entity_id).strip():
        clean_id = re.sub(r"\s+", "_", str(entity_id).strip())
        return f"{prefix}:{clean_id}@{olc_code}"
    return f"{prefix}@{olc_code}"


def parse_core_stack_code(raw: str) -> tuple[str | None, str | None, str]:
    """Parse 'CS-<TYPE>:<ID>@<CODE>' into (entity_type, entity_id, inner_code)."""
    if not isinstance(raw, str):
        return None, None, ""
    m = _CS_HANDLE_RE.match(raw.strip())
    if not m:
        return None, None, raw.strip()
    prefix = m.group("prefix").upper()
    etype = PREFIX_TO_ENTITY_TYPE.get(prefix, prefix.lower().replace("cs-", ""))
    eid = m.group("entity_id")
    inner = m.group("code").strip()
    return etype, eid, inner


def _clean_place_parts(*parts: str | None) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for p in parts:
        txt = str(p or "").strip()
        if not txt:
            continue
        key = txt.lower()
        if key not in seen:
            seen.add(key)
            out.append(txt)
    return out


def format_relative_phrase(
    lat: float,
    lon: float,
    *,
    pasteable_code: str,
    digipin_display: str | None = None,
    entity_label: str | None = None,
    village: str | None = None,
    tehsil: str | None = None,
    district: str | None = None,
    state: str | None = None,
    ref_landmark_lat: float | None = None,
    ref_landmark_lon: float | None = None,
    ref_landmark_name: str | None = None,
) -> str:
    """Build a human-understandable spatial descriptor combining place, relative offset, OLC, and DIGIPIN."""
    code_tail = pasteable_code
    if digipin_display:
        code_tail = f"{pasteable_code} · DIGIPIN {digipin_display}"

    admin_parts = _clean_place_parts(tehsil, district, state)
    admin_str = ", ".join(admin_parts)

    if (
        ref_landmark_lat is not None
        and ref_landmark_lon is not None
        and ref_landmark_name
    ):
        dist_km, bearing = haversine_km_and_bearing(
            float(ref_landmark_lat), float(ref_landmark_lon), float(lat), float(lon)
        )
        landmark_str = str(ref_landmark_name).strip()
        place_chain = ", ".join(_clean_place_parts(landmark_str, tehsil, district, state))
        if dist_km < 0.15:
            prefix = f"{entity_label} · " if entity_label else ""
            return f"{prefix}{place_chain} ({code_tail})"
        prefix = f"{entity_label} · " if entity_label else ""
        return f"{prefix}{dist_km:.1f} km {bearing} of {place_chain} ({code_tail})"

    full_place_parts = _clean_place_parts(village, tehsil, district, state)
    full_place = ", ".join(full_place_parts)
    if entity_label and full_place:
        return f"{entity_label} · {full_place} ({code_tail})"
    if entity_label:
        return f"{entity_label} ({code_tail})"
    if full_place:
        return f"{full_place} ({code_tail})"
    if admin_str:
        return f"{admin_str} ({code_tail})"
    return code_tail


def build_point_location_codes(
    lat: float,
    lon: float,
    *,
    entity_type: str | None = None,
    entity_id: str | int | None = None,
    entity_name: str | None = None,
    state: str | None = None,
    district: str | None = None,
    tehsil: str | None = None,
    village: str | None = None,
    ref_lat: float | None = None,
    ref_lon: float | None = None,
    ref_locality: str | None = None,
    ref_landmark_lat: float | None = None,
    ref_landmark_lon: float | None = None,
    ref_landmark_name: str | None = None,
    precise: bool = False,
    olc_lengths: tuple[int, ...] | list[int] = DEFAULT_RESOLUTION_LENGTHS,
    digipin_levels: tuple[int, ...] | list[int] | range = range(1, DIGIPIN_MAX_LEVEL + 1),
) -> dict:
    """Build the standardized CoRE Stack location-code bundle for any WGS84 point."""
    lat_f = float(lat)
    lon_f = float(lon)

    olc_10 = encode_olc(lat_f, lon_f, code_length=10)
    olc_11 = encode_olc(lat_f, lon_f, code_length=11)
    primary_olc = olc_11 if precise else olc_10

    locality_label = ref_locality
    if not locality_label:
        loc_parts = _clean_place_parts(tehsil or district, state)
        locality_label = ", ".join(loc_parts) if loc_parts else None

    if ref_lat is not None and ref_lon is not None and locality_label:
        short_olc = shorten_olc(primary_olc, float(ref_lat), float(ref_lon), max_trim=4)
        olc_locality = (
            f"{short_olc}, {locality_label}"
            if short_olc != primary_olc
            else primary_olc
        )
    else:
        short_olc = primary_olc
        olc_locality = primary_olc

    dp_10 = encode_digipin(lat_f, lon_f, level=DIGIPIN_MAX_LEVEL, strict=False)
    dp_display = format_digipin_display(dp_10) if dp_10 else None
    dp_res = encode_digipin_resolutions(lat_f, lon_f, levels=digipin_levels)
    olc_res = encode_olc_resolutions(lat_f, lon_f, lengths=olc_lengths)

    cs_code = build_core_stack_code(
        primary_olc, entity_type=entity_type, entity_id=entity_id
    )

    entity_label = None
    if entity_name:
        entity_label = str(entity_name).strip()
    elif entity_type and entity_id is not None:
        entity_label = f"{str(entity_type).replace('_', ' ').upper()} {entity_id}"

    human_phrase = format_relative_phrase(
        lat_f,
        lon_f,
        pasteable_code=olc_locality if olc_locality != primary_olc else primary_olc,
        digipin_display=dp_display,
        entity_label=entity_label,
        village=village,
        tehsil=tehsil,
        district=district,
        state=state,
        ref_landmark_lat=ref_landmark_lat,
        ref_landmark_lon=ref_landmark_lon,
        ref_landmark_name=ref_landmark_name,
    )

    return {
        "olc": olc_10,
        "olc_precise": olc_11,
        "olc_short": short_olc,
        "olc_locality": olc_locality,
        "digipin": dp_10,
        "digipin_display": dp_display,
        "core_stack_code": cs_code,
        "human_phrase": human_phrase,
        "olc_resolutions": olc_res,
        "digipin_resolutions": dp_res,
        "links": {
            "geo_uri": f"geo:{lat_f:.6f},{lon_f:.6f}",
            "osm_url": (
                f"https://www.openstreetmap.org/?mlat={lat_f:.6f}&mlon={lon_f:.6f}"
                f"#map=17/{lat_f:.6f}/{lon_f:.6f}"
            ),
            "plus_codes_url": f"https://plus.codes/{primary_olc}",
        },
    }


def build_polygon_location_codes(
    geom_or_geojson: Any,
    *,
    include_full_coverage: bool = False,
    requested_olc_resolutions: list[int] | tuple[int, ...] | None = None,
    requested_digipin_levels: list[int] | tuple[int, ...] | None = None,
    adaptive: bool = True,
    max_cells: int = 64,
    **context_kwargs,
) -> dict:
    """
    Build standardized CoRE Stack location codes for any polygon entity.

    Always includes instant interior anchor codes, enclosing prefixes, and
    scale-matched coarse ``natural_coverage``. When ``include_full_coverage=True``
    or explicit resolutions are supplied, also attaches detailed multi-resolution
    weighted cell coverage under ``coverage``.
    """
    geom = coerce_shapely_geometry(geom_or_geojson)
    if geom is None:
        raise ValueError("Cannot build polygon location codes for an empty geometry.")

    anchor_lat, anchor_lon, anchor_method = interior_anchor_point(geom)
    area_ha = approx_polygon_area_ha(geom)
    nat = natural_resolutions_for_area_ha(area_ha)
    enclosing = enclosing_codes_for_geometry(geom)

    bundle = build_point_location_codes(
        anchor_lat,
        anchor_lon,
        **context_kwargs,
    )
    bundle["anchor"] = {
        "latitude": round(anchor_lat, 6),
        "longitude": round(anchor_lon, 6),
        "method": anchor_method,
    }
    bundle["area_ha"] = round(area_ha, 4)
    bundle["enclosing"] = enclosing
    bundle["natural_resolutions"] = nat

    # Always-ready coarse codification at the entity's natural scale.
    coarse_cap = 16 if not include_full_coverage else max(16, int(max_cells))
    natural_coverage: dict[str, Any] = {}
    try:
        natural_coverage["olc"] = cover_polygon_fixed(
            geom,
            scheme="olc",
            resolution=nat["olc_coarse"],
            anchor_lat=anchor_lat,
            anchor_lon=anchor_lon,
            max_cells=coarse_cap,
        )
    except ValueError:
        natural_coverage["olc"] = cover_polygon_adaptive(
            geom,
            scheme="olc",
            min_res=max(2, nat["olc_coarse"] - 2),
            max_res=nat["olc_coarse"],
            anchor_lat=anchor_lat,
            anchor_lon=anchor_lon,
            max_cells=coarse_cap,
        )

    try:
        natural_coverage["digipin"] = cover_polygon_fixed(
            geom,
            scheme="digipin",
            resolution=nat["digipin_coarse"],
            anchor_lat=anchor_lat,
            anchor_lon=anchor_lon,
            max_cells=coarse_cap,
        )
    except ValueError:
        natural_coverage["digipin"] = cover_polygon_adaptive(
            geom,
            scheme="digipin",
            min_res=max(1, nat["digipin_coarse"] - 1),
            max_res=nat["digipin_coarse"],
            anchor_lat=anchor_lat,
            anchor_lon=anchor_lon,
            max_cells=coarse_cap,
        )

    bundle["natural_coverage"] = natural_coverage

    if include_full_coverage or requested_olc_resolutions or requested_digipin_levels:
        olc_res_list = (
            [int(r) for r in requested_olc_resolutions]
            if requested_olc_resolutions
            else sorted({nat["olc_coarse"], nat["olc_fine"]})
        )
        dp_lvl_list = (
            [int(lvl) for lvl in requested_digipin_levels]
            if requested_digipin_levels
            else sorted({nat["digipin_coarse"], nat["digipin_fine"]})
        )

        olc_by_res: dict[str, Any] = {}
        for r in olc_res_list:
            try:
                olc_by_res[str(r)] = cover_polygon_fixed(
                    geom,
                    scheme="olc",
                    resolution=r,
                    anchor_lat=anchor_lat,
                    anchor_lon=anchor_lon,
                    max_cells=max_cells,
                )
            except ValueError as exc:
                olc_by_res[str(r)] = {
                    "scheme": "olc",
                    "resolution": r,
                    "error": str(exc),
                }

        dp_by_lvl: dict[str, Any] = {}
        for lvl in dp_lvl_list:
            try:
                dp_by_lvl[str(lvl)] = cover_polygon_fixed(
                    geom,
                    scheme="digipin",
                    resolution=lvl,
                    anchor_lat=anchor_lat,
                    anchor_lon=anchor_lon,
                    max_cells=max_cells,
                )
            except ValueError as exc:
                dp_by_lvl[str(lvl)] = {
                    "scheme": "digipin",
                    "resolution": lvl,
                    "error": str(exc),
                }

        coverage_block: dict[str, Any] = {
            "olc_by_resolution": olc_by_res,
            "digipin_by_level": dp_by_lvl,
        }
        if adaptive:
            coverage_block["adaptive_multi_resolution"] = {
                "olc": cover_polygon_adaptive(
                    geom,
                    scheme="olc",
                    min_res=nat["olc_coarse"],
                    max_res=nat["olc_fine"],
                    anchor_lat=anchor_lat,
                    anchor_lon=anchor_lon,
                    max_cells=max_cells,
                ),
                "digipin": cover_polygon_adaptive(
                    geom,
                    scheme="digipin",
                    min_res=nat["digipin_coarse"],
                    max_res=nat["digipin_fine"],
                    anchor_lat=anchor_lat,
                    anchor_lon=anchor_lon,
                    max_cells=max_cells,
                ),
            }
        bundle["coverage"] = coverage_block

    return bundle


def parse_location_code_input(
    raw_input: str,
    *,
    locality_resolver: Callable[[str], tuple[float, float, str] | None] | None = None,
    ref_lat: float | None = None,
    ref_lon: float | None = None,
) -> ResolvedCodeInput:
    """
    Universally parse any user-supplied spatial code string into coordinates & bounds.

    Supported formats:
    - CoRE Stack entity handle: ``CS-MWS:12_1001@7JWV439J+26`` or ``CS-VIL:101@3P48K63M4M``
    - Full OLC (including padded coarse codes): ``7JWV439J+26``, ``7JWV4300+``, ``7JWV439J+268``
    - Short OLC + locality phrase: ``439J+26, Mandalgarh, Rajasthan``
    - DIGIPIN (levels 1..10, continuous, 3-4-3 spaced, hyphenated, or ``DIGIPIN ...``)
    - Coordinate string: ``25.1234, 75.0812``
    """
    if not isinstance(raw_input, str) or not raw_input.strip():
        raise ValueError("Location code input must be a non-empty string.")

    original = raw_input.strip()
    entity_type, entity_id, candidate = parse_core_stack_code(original)

    # 1. Plain lat, lon string
    latlon_match = _LAT_LON_RE.match(candidate)
    if latlon_match:
        lat = float(latlon_match.group("lat"))
        lon = float(latlon_match.group("lon"))
        if not (-90.0 <= lat <= 90.0 and -180.0 <= lon <= 180.0):
            raise ValueError(
                "Latitude must be between -90 and 90, longitude between -180 and 180."
            )
        olc_10 = encode_olc(lat, lon, code_length=10)
        return ResolvedCodeInput(
            scheme="latlon",
            raw_input=original,
            canonical_code=olc_10,
            display_code=f"{lat:.6f}, {lon:.6f}",
            latitude=lat,
            longitude=lon,
            south=lat,
            west=lon,
            north=lat,
            east=lon,
            resolution=None,
            is_coarse=False,
            entity_type=entity_type,
            entity_id=entity_id,
        )

    # 2. Full OLC (with optional trailing locality label)
    full_m = _FULL_OLC_PHRASE_RE.match(candidate)
    if full_m and is_full_olc(full_m.group("code")):
        code_token = normalize_olc(full_m.group("code"))
        locality = (full_m.group("locality") or "").strip() or None
        area = decode_olc(code_token)
        return ResolvedCodeInput(
            scheme="olc",
            raw_input=original,
            canonical_code=area.code,
            display_code=area.code,
            latitude=area.latitude_center,
            longitude=area.longitude_center,
            south=area.south,
            west=area.west,
            north=area.north,
            east=area.east,
            resolution=area.code_length,
            is_coarse=area.code_length <= 8,
            entity_type=entity_type,
            entity_id=entity_id,
            locality_hint=locality,
        )

    # 3. Short OLC + locality (or explicit ref_lat/ref_lon)
    short_m = _SHORT_OLC_PHRASE_RE.match(candidate)
    if short_m and is_short_olc(short_m.group("code")):
        short_token = normalize_olc(short_m.group("code"))
        locality = (short_m.group("locality") or "").strip() or None
        r_lat, r_lon, resolved_label = ref_lat, ref_lon, locality
        if (r_lat is None or r_lon is None) and locality and locality_resolver is not None:
            resolved = locality_resolver(locality)
            if resolved is not None:
                r_lat, r_lon, resolved_label = resolved
        if r_lat is None or r_lon is None:
            raise ValueError(
                f"Short Open Location Code {short_token!r} requires a recognized locality "
                "(e.g. '439J+26, Mandalgarh, Rajasthan') or reference coordinates."
            )
        recovered = recover_nearest_olc(short_token, float(r_lat), float(r_lon))
        area = decode_olc(recovered)
        return ResolvedCodeInput(
            scheme="olc",
            raw_input=original,
            canonical_code=area.code,
            display_code=f"{short_token}, {resolved_label}" if resolved_label else area.code,
            latitude=area.latitude_center,
            longitude=area.longitude_center,
            south=area.south,
            west=area.west,
            north=area.north,
            east=area.east,
            resolution=area.code_length,
            is_coarse=area.code_length <= 8,
            entity_type=entity_type,
            entity_id=entity_id,
            locality_hint=resolved_label,
        )

    # 4. DIGIPIN (any level 1..10, continuous / 3-4-3 spaced / hyphenated)
    # Also support "3P4 8K63 M4M, Mandalgarh" by taking part before comma if comma present.
    dp_candidate = candidate
    dp_locality = None
    if "," in candidate:
        head, tail = candidate.split(",", 1)
        if is_valid_digipin(head, allow_prefix=True):
            dp_candidate = head.strip()
            dp_locality = tail.strip() or None

    if is_valid_digipin(dp_candidate, allow_prefix=True):
        norm = normalize_digipin(dp_candidate, allow_prefix=True)
        area = decode_digipin(norm)
        return ResolvedCodeInput(
            scheme="digipin",
            raw_input=original,
            canonical_code=area.code,
            display_code=area.display,
            latitude=area.latitude_center,
            longitude=area.longitude_center,
            south=area.south,
            west=area.west,
            north=area.north,
            east=area.east,
            resolution=area.level,
            is_coarse=area.level <= 8,
            entity_type=entity_type,
            entity_id=entity_id,
            locality_hint=dp_locality,
        )

    raise ValueError(
        f"Unrecognized location code {raw_input!r}. Expected a valid Open Location Code "
        "(e.g. '7JWV439J+26' or '439J+26, Mandalgarh, Rajasthan'), DIGIPIN "
        "(e.g. '4T396F42L7' or '4T3 96F4 2L7'), CoRE Stack handle ('CS-MWS:...'), or 'lat, lon'."
    )
