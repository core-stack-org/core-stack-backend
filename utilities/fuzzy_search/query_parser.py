"""Universal query parser for places, coordinates, location codes, IDs, and spatial intents."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
import math
import re
from typing import Any, Callable, Iterable

from utilities.location_codes import (
    is_full_olc,
    is_short_olc,
    is_valid_digipin,
    parse_core_stack_code,
    parse_location_code_input,
)

from .normalizer import (
    ALL_STATE_NAMES,
    NormalizedNameBundle,
    STATE_ABBREVIATIONS,
    canonical_state_key,
    normalize_name_bundle,
    normalize_state_token,
    to_ascii,
    translate_indic_digits,
)

_SHRID2_RE = re.compile(r"^\d{2}-\d{2,3}-\d{2,5}-(?:\d{0,6}-)?\d{4,8}$")
_PREFIXED_ID_RE = re.compile(
    r"^(?P<kind>mws|uid|vil|village|gp|pin|pincode|wb|waterbody|basin|subbasin|sub_basin|fid|fac|facility|shrid2?)\s*:\s*(?P<val>[^\s,;]+)$",
    re.IGNORECASE,
)
_SPACE_MWS_RE = re.compile(
    r"^(?:mws|micro[\s-]*watershed|watershed|uid)\s+(?:id\s*)?(?P<a>\d+)[_\s-]+(?P<b>\d+)$",
    re.IGNORECASE,
)
_SPACE_WB_RE = re.compile(
    r"^(?:wb|water[\s-]*body|pond|lake|tank|talab)\s+(?:id\s*|uid\s*)?"
    r"(?P<val>(?:\d+_\d+_\d+|\d{5,12}|\d+/\d{2}/\d{3}/\d+/\d+/\d+))$",
    re.IGNORECASE,
)
_BARE_CS_HANDLE_RE = re.compile(
    r"^(?P<prefix>CS-[A-Z]+):(?P<eid>[^@\s]+)$",
    re.IGNORECASE,
)
_BARE_6DIGIT_RE = re.compile(r"^\d{6}$")
_LABELED_PIN_RE = re.compile(
    r"^(?:pin(?:\s*code)?|postal(?:\s*code)?)\s*[:=\-\s]\s*(?P<a>[1-8]\d{2})[\s\-]?(?P<b>\d{3})$",
    re.IGNORECASE,
)
_SPACED_PIN_RE = re.compile(r"^(?P<a>[1-8]\d{2})[\s\-]+(?P<b>\d{3})$")
_TRAILING_PIN_RE = re.compile(
    r"(?:,\s*|;\s*|\s+[-–—]\s*|\s+)(?:pin(?:\s*code)?\s*[:=\-\s]\s*)?(?P<a>[1-8]\d{2})[\s\-]?(?P<b>\d{3})\s*$",
    re.IGNORECASE,
)
_BARE_MWS_UID_RE = re.compile(r"^\d+_\d+$")
_BARE_SWB_UID_RE = re.compile(r"^\d+_\d+_\d+$")
_BARE_MMI_WB_ID_RE = re.compile(r"^\d+/\d{2}/\d{3}/\d{4,7}/\d{4,8}/\d{2,5}$")
_DIGIPIN_PREFIX_RE = re.compile(r"^\s*DIGIPIN\s*[:#-]?\s*", re.IGNORECASE)
_DOTTED_DIGIPIN_RE = re.compile(
    r"^(?:DIGIPIN\s*[:#-]?\s*)?(?P<p1>[23456789CJKLMPFT]{2,4})\.(?P<p2>[23456789CJKLMPFT]{2,4})(?:\.(?P<p3>[23456789CJKLMPFT]{1,4}))?$",
    re.IGNORECASE,
)

from urllib.parse import unquote

_SHORT_MAP_URL_RE = re.compile(
    r"https?://(?:www\.)?(?:maps\.app\.goo\.gl|goo\.gl/maps|g\.co/maps)(?:/[^\s]*)?",
    re.IGNORECASE,
)
_GENERIC_HTTP_URL_RE = re.compile(r"^\s*https?://\S+", re.IGNORECASE)
_DECIMAL_PAIR_RE = re.compile(
    r"^\s*(?P<a>[+-]?\d+(?:\.\d+)?)\s*[,;\s]\s*(?P<b>[+-]?\d+(?:\.\d+)?)\s*$"
)
_LABELED_PREFIX_PAIR_RE = re.compile(
    r"^\s*(?:location|loc|coords?|coordinates?|gps)\s*[:=-]\s*"
    r"(?P<a>[+-]?\d{1,3}(?:\.\d+)?)\s*[,;\s]+\s*(?P<b>[+-]?\d{1,3}(?:\.\d+)?)\s*$",
    re.IGNORECASE,
)
_LABELED_LATLON_RE = re.compile(
    r"^\s*(?:(?:location|loc|coords?|coordinates?|gps)\s*[:=-]\s*)?"
    r"(?:lat(?:itude)?)\s*[:=\s]\s*(?P<lat>[+-]?\d{1,2}(?:\.\d+)?)\s*[,;\s]+\s*"
    r"(?:lon(?:gitude)?|lng)\s*[:=\s]\s*(?P<lon>[+-]?\d{1,3}(?:\.\d+)?)\s*$",
    re.IGNORECASE,
)
_LABELED_LONLAT_RE = re.compile(
    r"^\s*(?:(?:location|loc|coords?|coordinates?|gps)\s*[:=-]\s*)?"
    r"(?:lon(?:gitude)?|lng)\s*[:=\s]\s*(?P<lon>[+-]?\d{1,3}(?:\.\d+)?)\s*[,;\s]+\s*"
    r"(?:lat(?:itude)?)\s*[:=\s]\s*(?P<lat>[+-]?\d{1,2}(?:\.\d+)?)\s*$",
    re.IGNORECASE,
)
_DECIMAL_CARDINAL_SUFFIX_RE = re.compile(
    r"^\s*(?P<v1>\d{1,3}(?:\.\d+)?)\s*(?:°|deg)?\s*(?P<h1>[NSEW])\s*[,;\s]*\s*"
    r"(?P<v2>\d{1,3}(?:\.\d+)?)\s*(?:°|deg)?\s*(?P<h2>[NSEW])\s*$",
    re.IGNORECASE,
)
_DECIMAL_CARDINAL_PREFIX_RE = re.compile(
    r"^\s*(?P<h1>[NSEW])\s*(?P<v1>\d{1,3}(?:\.\d+)?)\s*(?:°|deg)?\s*[,;\s]+\s*"
    r"(?P<h2>[NSEW])\s*(?P<v2>\d{1,3}(?:\.\d+)?)\s*(?:°|deg)?\s*$",
    re.IGNORECASE,
)
_GEO_URI_RE = re.compile(
    r"^\s*geo:\s*(?P<a>[+-]?\d+(?:\.\d+)?)\s*,\s*(?P<b>[+-]?\d+(?:\.\d+)?)(?:[?;].*)?$",
    re.IGNORECASE,
)
_AT_LATLON_RE = re.compile(
    r"@(?P<a>[+-]?\d+(?:\.\d+)?),(?P<b>[+-]?\d+(?:\.\d+)?)(?:,\d+(?:\.\d+)?[zm])?"
)
_GMAPS_PLACE_RE = re.compile(r"/place/([^/?#]+)", re.IGNORECASE)
_GMAPS_3D4D_RE = re.compile(
    r"!3d(?P<a>[+-]?\d+(?:\.\d+)?)!4d(?P<b>[+-]?\d+(?:\.\d+)?)"
)
_OSM_HASH_RE = re.compile(
    r"#map=\d+/(?P<a>[+-]?\d+(?:\.\d+)?)/(?P<b>[+-]?\d+(?:\.\d+)?)"
)
_URL_MLAT_MLON_RE = re.compile(
    r"[?&](?:mlat|lat)=(?P<a>[+-]?\d+(?:\.\d+)?)[^#]*[?&](?:mlon|lon|lng)=(?P<b>[+-]?\d+(?:\.\d+)?)",
    re.IGNORECASE,
)
_URL_MLON_MLAT_RE = re.compile(
    r"[?&](?:mlon|lon|lng)=(?P<b>[+-]?\d+(?:\.\d+)?)[^#]*[?&](?:mlat|lat)=(?P<a>[+-]?\d+(?:\.\d+)?)",
    re.IGNORECASE,
)
_URL_Q_LL_RE = re.compile(
    r"[?&](?:q|query|ll|center)=(?P<a>[+-]?\d+(?:\.\d+)?)(?:,|%2C)(?P<b>[+-]?\d+(?:\.\d+)?)",
    re.IGNORECASE,
)

# DMS / DDM coordinate parts (anchored at non-digit/non-dot boundary so decimal degrees never truncate)
_DMS_PART_RE = re.compile(
    r"(?<![\d.])(?:(?P<hemi_pre>[NSEW])\s*)?"
    r"(?P<deg>\d{1,3}(?:\.\d+)?)\s*(?:°|deg|d)?\s*"
    r"(?:(?P<min>\d{1,2}(?:\.\d+)?)\s*(?:'|′|’|min|m)\s*)?"
    r"(?:(?P<sec>\d{1,2}(?:\.\d+)?)\s*(?:\"|″|”|sec|s)\s*)?"
    r"(?P<hemi_post>[NSEW])?(?![\d.])",
    re.IGNORECASE,
)

_DIRECTION_TO_BEARING: dict[str, float] = {
    "n": 0.0,
    "north": 0.0,
    "nne": 22.5,
    "ne": 45.0,
    "northeast": 45.0,
    "north east": 45.0,
    "north-east": 45.0,
    "ene": 67.5,
    "e": 90.0,
    "east": 90.0,
    "ese": 112.5,
    "se": 135.0,
    "southeast": 135.0,
    "south east": 135.0,
    "south-east": 135.0,
    "sse": 157.5,
    "s": 180.0,
    "south": 180.0,
    "ssw": 202.5,
    "sw": 225.0,
    "southwest": 225.0,
    "south west": 225.0,
    "south-west": 225.0,
    "wsw": 247.5,
    "w": 270.0,
    "west": 270.0,
    "wnw": 292.5,
    "nw": 315.0,
    "northwest": 315.0,
    "north west": 315.0,
    "north-west": 315.0,
    "nnw": 337.5,
}
_OFFSET_PHRASE_RE = re.compile(
    r"^(?:(?P<target>.+?)\s+)?(?P<dist>\d+(?:\.\d+)?)\s*"
    r"(?P<unit>km|kms|kilometers?|kilometres?|m|meters?|metres?|mi|miles?)\s+"
    r"(?P<dir>north[\s-]*east|north[\s-]*west|south[\s-]*east|south[\s-]*west|"
    r"northeast|northwest|southeast|southwest|north|south|east|west|"
    r"nne|ene|ese|sse|ssw|wsw|wnw|nnw|ne|nw|se|sw|n|e|s|w)\s+"
    r"(?:of|from)\s+(?P<anchor>.+?)$",
    re.IGNORECASE,
)
_HINGLISH_NEAR_RE = re.compile(
    r"^(?P<anchor>.+?)\s+(?:ke\s+(?:paas|pas|aas[\s-]*paas|najdeek|nazdeek)|k\s+paas)$",
    re.IGNORECASE,
)

# Indian rural/urban postal & revenue address field labels
_ADDR_LABEL_PATTERN = (
    r"(?P<label>"
    r"at\s*/\s*p\.?\s*o\.?|at\s*/\s*post|at\s*&\s*p\.?\s*o\.?|v\.?\s*p\.?\s*o\.?|"
    r"vill\.?|village|gaon|gram\s+panchayat|gram|mouza|mauza|"
    r"p\.?\s*o\.?|post\s+office|post|"
    r"p\.?\s*s\.?|thana|via|"
    r"g\.?\s*p\.?|panchayat|"
    r"sub[\s-]*dist(?:rict)?\.?|c\.?\s*d\.?\s*block|"
    r"teh\.?|tah\.?|tehsil|tahsil|tal\.?|taluk|taluka|"
    r"block|prakhand|anchal|hobli|mandal|circle|"
    r"distt\.?|dist\.?|district|zila|zilla|jilha|jila|"
    r"state|"
    r"ward(?:\s*no\.?)?|mohalla|tola|patti|pin(?:\s*code)?|at"
    r")"
)
_ADDR_FIELD_RE = re.compile(
    rf"^\s*{_ADDR_LABEL_PATTERN}\s*(?:[:=\-–—.]\s*|\s+)(?P<val>.+?)\s*$",
    re.IGNORECASE,
)
_ADDR_KEY_MAP: dict[str, str] = {
    "at/po": "village_and_post",
    "at/post": "village_and_post",
    "at&po": "village_and_post",
    "vpo": "village_and_post",
    "vill": "village",
    "village": "village",
    "gaon": "village",
    "gram": "village",
    "mouza": "village",
    "mauza": "village",
    "at": "village",
    "po": "post",
    "post": "post",
    "postoffice": "post",
    "ps": "ps",
    "thana": "ps",
    "via": "via",
    "gp": "gp",
    "grampanchayat": "gp",
    "panchayat": "gp",
    "teh": "tehsil",
    "tah": "tehsil",
    "tehsil": "tehsil",
    "tahsil": "tehsil",
    "tal": "tehsil",
    "taluk": "tehsil",
    "taluka": "tehsil",
    "block": "tehsil",
    "cdblock": "tehsil",
    "subdist": "tehsil",
    "subdistrict": "tehsil",
    "prakhand": "tehsil",
    "anchal": "tehsil",
    "hobli": "tehsil",
    "mandal": "tehsil",
    "circle": "tehsil",
    "dist": "district",
    "distt": "district",
    "district": "district",
    "zila": "district",
    "zilla": "district",
    "jilha": "district",
    "jila": "district",
    "state": "state",
    "ward": "noise",
    "wardno": "noise",
    "mohalla": "noise",
    "tola": "noise",
    "patti": "noise",
    "pin": "pin",
    "pincode": "pin",
}

_FULL_OLC_CANDIDATE_RE = re.compile(
    r"^(?P<code>[23456789CFGHJMPQRVWX0]{8}\+[23456789CFGHJMPQRVWX]*)(?:[\s,]+(?P<locality>.+))?$",
    re.IGNORECASE,
)
_SHORT_OLC_CANDIDATE_RE = re.compile(
    r"^(?P<code>[23456789CFGHJMPQRVWX]{2,6}\+[23456789CFGHJMPQRVWX]{2,})(?:[\s,]+(?P<locality>.+))?$",
    re.IGNORECASE,
)

_WITHIN_RADIUS_RE = re.compile(
    r"^(?:(?P<target>.+?)\s+)?within\s+(?P<dist>\d+(?:\.\d+)?)\s*"
    r"(?P<unit>km|kms|kilometers?|kilometres?|m|meters?|metres?|mi|miles?)\s+"
    r"(?:of|from|around)\s+(?P<anchor>.+?)$",
    re.IGNORECASE,
)
_NEAR_PHRASE_RE = re.compile(
    r"^(?:(?P<target>.+?)\s+)?\b(?:near|around|nearby|close\s+to)\b\s+(?P<anchor>.+?)$",
    re.IGNORECASE,
)
_IN_PHRASE_RE = re.compile(
    r"^(?P<left>.+?)\s+\b(?:in|for|of|across|within)\b\s+(?P<right>.+?)$",
    re.IGNORECASE,
)
_DEICTIC_VIEW_ANCHOR_RE = re.compile(
    r"^(?:here|me|my\s+location|this\s+(?:area|place|view|map|viewport|screen)|"
    r"(?:current|active)\s+(?:map(?:\s*view)?|view(?:port)?|area|location)|"
    r"map(?:\s*view)?|mapview|view(?:port)?|screen|yahan|yahaan|idhar|aas[\s-]*paas|nearby)$",
    re.IGNORECASE,
)
_ON_VIEW_PHRASE_RE = re.compile(
    r"^(?:(?P<target>.+?)\s+)?\b(?:in|on)\s+(?P<anchor>(?:this\s+|current\s+|active\s+)?(?:map(?:\s*view)?|mapview|view(?:port)?|area|screen)|here)$",
    re.IGNORECASE,
)
_HINGLISH_DEICTIC_PREFIX_RE = re.compile(
    r"^(?:yahan|yahaan|idhar)\s+(?:ke\s+(?:paas|pas|aas[\s-]*paas|najdeek|nazdeek)|k\s+paas)(?:\s+(?P<target>.+))?$",
    re.IGNORECASE,
)
_STANDALONE_DEICTIC_RE = re.compile(
    r"^(?:near(?:by)?(?:\s+(?:here|me))?|around\s+here|close\s+by|"
    r"aas[\s-]*paas|yahan\s+ke\s+(?:paas|pas|aas[\s-]*paas|najdeek|nazdeek))$",
    re.IGNORECASE,
)
_TRAILING_DEICTIC_SUFFIX_RE = re.compile(
    r"^(?P<target>.+?)\s+(?:nearby|near\s+here|around\s+here|aas[\s-]*paas|yahan\s+ke\s+(?:paas|pas|aas[\s-]*paas|najdeek|nazdeek))$",
    re.IGNORECASE,
)

ENTITY_TYPE_ALIASES: dict[str, str] = {
    "state": "state",
    "states": "state",
    "district": "district",
    "districts": "district",
    "dist": "district",
    "tehsil": "tehsil",
    "tehsils": "tehsil",
    "block": "tehsil",
    "blocks": "tehsil",
    "taluk": "tehsil",
    "taluks": "tehsil",
    "taluka": "tehsil",
    "talukas": "tehsil",
    "mandal": "tehsil",
    "mandals": "tehsil",
    "subdistrict": "tehsil",
    "subdistricts": "tehsil",
    "sub-district": "tehsil",
    "sub-districts": "tehsil",
    "gp": "gram_panchayat",
    "gps": "gram_panchayat",
    "panchayat": "gram_panchayat",
    "panchayats": "gram_panchayat",
    "gram panchayat": "gram_panchayat",
    "gram panchayats": "gram_panchayat",
    "village": "village",
    "villages": "village",
    "mws": "mws",
    "microwatershed": "mws",
    "microwatersheds": "mws",
    "micro-watershed": "mws",
    "micro-watersheds": "mws",
    "watershed": "mws",
    "watersheds": "mws",
    "waterbody": "waterbody",
    "waterbodies": "waterbody",
    "water body": "waterbody",
    "water bodies": "waterbody",
    "pond": "waterbody",
    "ponds": "waterbody",
    "lake": "waterbody",
    "lakes": "waterbody",
    "tank": "waterbody",
    "tanks": "waterbody",
    "talab": "waterbody",
    "reservoir": "waterbody",
    "basin": "basin",
    "basins": "basin",
    "river basin": "basin",
    "river basins": "basin",
    "sub-basin": "sub_basin",
    "sub-basins": "sub_basin",
    "subbasin": "sub_basin",
    "subbasins": "sub_basin",
    "pincode": "pincode",
    "pincodes": "pincode",
    "pin code": "pincode",
    "pin codes": "pincode",
    "postal": "pincode",
    "facility": "facility",
    "facilities": "facility",
    "school": "facility",
    "schools": "facility",
    "phc": "facility",
    "phcs": "facility",
    "chc": "facility",
    "hospital": "facility",
    "hospitals": "facility",
    "anganwadi": "facility",
    "bank": "facility",
    "banks": "facility",
    "atm": "facility",
    "csc": "facility",
    "pds": "facility",
    "mandi": "facility",
    "apmc": "facility",
    "pipeline": "pipeline",
    "pipelines": "pipeline",
    "dataset": "pipeline",
    "datasets": "pipeline",
    "layer": "pipeline",
    "layers": "pipeline",
}

FACILITY_SUBTYPE_KEYWORDS: dict[str, str] = {
    "school": "school",
    "schools": "school",
    "college": "college",
    "colleges": "college",
    "university": "universities",
    "universities": "universities",
    "phc": "health_phc",
    "phcs": "health_phc",
    "chc": "health_chc",
    "hospital": "health",
    "hospitals": "health",
    "clinic": "health",
    "health": "health",
    "anganwadi": "anganwadi",
    "bank": "bank_branch",
    "banks": "bank_branch",
    "atm": "bank_atm",
    "atms": "bank_atm",
    "csc": "csc",
    "pds": "pds",
    "ration": "pds",
    "mandi": "apmc",
    "apmc": "apmc",
    "warehouse": "agri_industry",
}

PIPELINE_INTENT_ALIASES: dict[str, str] = {
    "pm25": "pm25",
    "pm2.5": "pm25",
    "pm 2.5": "pm25",
    "air pollution": "pm25",
    "pollution": "pm25",
    "particulate matter": "pm25",
    "rwi": "rwi",
    "relative wealth": "rwi",
    "wealth": "rwi",
    "wealth index": "rwi",
    "population": "rwi",
    "hrsl": "rwi",
    "viirs": "viirs_nightlights",
    "nightlight": "viirs_nightlights",
    "nightlights": "viirs_nightlights",
    "night light": "viirs_nightlights",
    "night lights": "viirs_nightlights",
    "night-time lights": "viirs_nightlights",
    "radiance": "viirs_nightlights",
    "vcf": "vcf_forest",
    "tree cover": "vcf_forest",
    "forest cover": "vcf_forest",
    "canopy": "vcf_forest",
    "canopy cover": "vcf_forest",
    "secc": "secc_consumption",
    "consumption": "secc_consumption",
    "poverty": "secc_consumption",
    "income": "secc_consumption",
    "economic census": "economic_census",
    "ec13": "economic_census",
    "enterprises": "economic_census",
    "employment": "economic_census",
    "firms": "economic_census",
    "antyodaya": "antyodaya",
    "mission antyodaya": "antyodaya",
    "livestock": "livestocks",
    "livestocks": "livestocks",
    "cattle": "livestocks",
    "facilities proximity": "facilities",
    "facilities layer": "facilities",
    "drought": "drought",
    "lulc": "lulc",
    "land use": "lulc",
    "land cover": "lulc",
    "hydrology": "hydrology",
    "water balance": "hydrology",
    "surface waterbodies": "waterbodies",
    "surface water bodies": "waterbodies",
    "swb": "waterbodies",
    "waterbodies layer": "waterbodies",
    "aquifer": "aquifer",
    "groundwater": "aquifer",
    "terrain": "terrain",
    "dem": "dem",
    "elevation": "dem",
    "cropping intensity": "cropping_intensity",
}

_KIND_PREFIX_TO_TYPE = {
    "mws": "mws",
    "uid": "mws",
    "vil": "village",
    "village": "village",
    "gp": "gram_panchayat",
    "pin": "pincode",
    "pincode": "pincode",
    "wb": "waterbody",
    "waterbody": "waterbody",
    "basin": "basin",
    "subbasin": "sub_basin",
    "sub_basin": "sub_basin",
    "fid": "village",
    "fac": "facility",
    "facility": "facility",
    "shrid": "village",
    "shrid2": "village",
}


@dataclass(frozen=True)
class ParsedQuery:
    """Structured parse output produced from any universal CoRE Stack search query."""

    raw_query: str
    query_kind: str
    text_query: str = ""
    name_bundle: NormalizedNameBundle | None = None
    lat: float | None = None
    lon: float | None = None
    swapped_lon_lat: bool = False
    bbox: tuple[float, float, float, float] | None = None
    view_bbox: tuple[float, float, float, float] | None = None
    radius_km: float | None = None
    bias_lat: float | None = None
    bias_lon: float | None = None
    zoom: float | None = None
    search_scope: str = "auto"
    soft_scope: bool = False
    has_inline_hierarchy: bool = False
    viewport_anchored: bool = False
    near_query: str | None = None
    location_code: dict[str, Any] | None = None
    id_kind: str | None = None
    id_value: str | None = None
    candidate_id_kinds: tuple[str, ...] = ()
    state_hint: str | None = None
    district_hint: str | None = None
    tehsil_hint: str | None = None
    pincode_hint: str | None = None
    offset_km: float | None = None
    offset_bearing_deg: float | None = None
    offset_direction: str | None = None
    hierarchy_parts: tuple[str, ...] = ()
    type_hints: tuple[str, ...] = ()
    explicit_types: tuple[str, ...] = ()
    facility_subtype_hint: str | None = None
    pipeline_hint: str | None = None
    intent: str | None = None
    warnings: tuple[str, ...] = ()
    parse_trace: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        if self.name_bundle is not None:
            payload["name_bundle"] = asdict(self.name_bundle)
        payload["trace"] = list(self.parse_trace)
        return payload


def normalize_entity_type(value: str | None) -> str | None:
    if not value:
        return None
    low = re.sub(r"\s+", " ", str(value).strip().lower().replace("_", " "))
    if low == "gram panchayat":
        return "gram_panchayat"
    if low == "sub basin":
        return "sub_basin"
    return ENTITY_TYPE_ALIASES.get(low, low.replace(" ", "_"))


def _coerce_types(types: Iterable[str] | str | None) -> tuple[str, ...]:
    if types is None:
        return ()
    items = [types] if isinstance(types, str) else list(types)
    out: list[str] = []
    for item in items:
        for part in str(item).split(","):
            norm = normalize_entity_type(part)
            if norm and norm not in out:
                out.append(norm)
    return tuple(out)


def _normalize_search_scope(raw: str | None) -> str:
    if not raw:
        return "auto"
    val = re.sub(r"[\s\-]+", "_", str(raw).strip().lower())
    if val in {"auto", "smart", "default"}:
        return "auto"
    if val in {"view", "in_view", "map", "mapview", "map_view", "viewport", "screen"}:
        return "view"
    if val in {"nearby", "surroundings", "around", "local"}:
        return "nearby"
    if val in {"india", "all", "all_india", "global", "pan_india"}:
        return "india"
    return "auto"


def _bbox_midpoint(bbox: tuple[float, float, float, float] | None) -> tuple[float, float] | None:
    if not bbox or len(bbox) != 4:
        return None
    return ((float(bbox[1]) + float(bbox[3])) * 0.5, (float(bbox[0]) + float(bbox[2])) * 0.5)


def _coerce_bbox(bbox: Any) -> tuple[float, float, float, float] | None:
    if bbox is None:
        return None
    if isinstance(bbox, str):
        parts = [float(p.strip()) for p in bbox.split(",") if p.strip()]
    else:
        parts = [float(p) for p in bbox]
    if len(parts) != 4:
        raise ValueError("bbox must contain four numbers: [minx, miny, maxx, maxy].")
    minx, miny, maxx, maxy = parts
    if minx > maxx or miny > maxy:
        raise ValueError("bbox coordinates must satisfy minx <= maxx and miny <= maxy.")
    return (minx, miny, maxx, maxy)


def _maybe_swap_india_lat_lon(val1: float, val2: float) -> tuple[float, float, bool]:
    """Detect (lon, lat) order inside India bounds and normalize to (lat, lon)."""

    if (68.0 <= val1 <= 98.5) and (6.0 <= val2 <= 38.5):
        return val2, val1, True
    return val1, val2, False


def _validate_lat_lon(lat: float, lon: float) -> bool:
    return (
        math.isfinite(lat)
        and math.isfinite(lon)
        and (-90.0 <= lat <= 90.0)
        and (-180.0 <= lon <= 180.0)
    )


def _resolve_cardinal_pair(
    v1: float,
    h1: str,
    v2: float,
    h2: str,
) -> tuple[float, float, bool] | None:
    h1u, h2u = h1.upper(), h2.upper()
    s1 = -v1 if h1u in {"S", "W"} else v1
    s2 = -v2 if h2u in {"S", "W"} else v2
    if h1u in {"N", "S"} and h2u in {"E", "W"}:
        lat, lon = s1, s2
    elif h1u in {"E", "W"} and h2u in {"N", "S"}:
        lat, lon = s2, s1
    else:
        return None
    if not _validate_lat_lon(lat, lon):
        return None
    return lat, lon, False


def _try_parse_dms_pair(raw: str) -> tuple[float, float, bool] | None:
    text = str(raw or "").strip()
    if not any(ch in text for ch in ("°", "'", '"', "′", "″", "’", "”")) and not re.search(
        r"\d\s*[NS]\b.*\d\s*[EW]\b", text, re.IGNORECASE
    ):
        return None
    matches = []
    spans = []
    for m in _DMS_PART_RE.finditer(text):
        deg_s = m.group("deg")
        hemi = (m.group("hemi_pre") or m.group("hemi_post") or "").upper()
        if not deg_s or not hemi:
            continue
        if m.group("hemi_pre") and m.group("hemi_post"):
            return None
        deg = float(deg_s)
        mins = float(m.group("min") or 0.0)
        secs = float(m.group("sec") or 0.0)
        if ("." in deg_s) and (mins > 0.0 or secs > 0.0):
            return None
        if mins >= 60.0 or secs >= 60.0:
            return None
        val = deg + mins / 60.0 + secs / 3600.0
        if hemi in {"S", "W"}:
            val = -val
        matches.append((hemi, val))
        spans.append((m.start(), m.end()))
    if len(matches) != 2:
        return None
    # Reject leftover non-punctuation text containing digits (prevents partial truncation bugs)
    residue = text[: spans[0][0]] + text[spans[0][1] : spans[1][0]] + text[spans[1][1] :]
    if re.search(r"\d", residue):
        return None
    h1, v1 = matches[0]
    h2, v2 = matches[1]
    if h1 in {"N", "S"} and h2 in {"E", "W"}:
        lat, lon = v1, v2
    elif h1 in {"E", "W"} and h2 in {"N", "S"}:
        lat, lon = v2, v1
    else:
        return None
    if not _validate_lat_lon(lat, lon):
        return None
    return lat, lon, False


def geodesic_destination(
    lat_deg: float,
    lon_deg: float,
    distance_km: float,
    bearing_deg: float,
) -> tuple[float, float]:
    """Compute spherical destination (lat, lon) from start, distance_km, and bearing_deg."""

    r_earth = 6371.0088
    ang = float(distance_km) / r_earth
    brg = math.radians(float(bearing_deg))
    lat1 = math.radians(float(lat_deg))
    lon1 = math.radians(float(lon_deg))
    sin_lat2 = math.sin(lat1) * math.cos(ang) + math.cos(lat1) * math.sin(ang) * math.cos(brg)
    lat2 = math.asin(max(-1.0, min(1.0, sin_lat2)))
    lon2 = lon1 + math.atan2(
        math.sin(brg) * math.sin(ang) * math.cos(lat1),
        math.cos(ang) - math.sin(lat1) * math.sin(lat2),
    )
    lon2_deg = (math.degrees(lon2) + 540.0) % 360.0 - 180.0
    return (round(math.degrees(lat2), 6), round(lon2_deg, 6))


def _try_parse_coordinates(raw: str) -> tuple[float, float, bool, str] | None:
    text = unquote(str(raw or "").strip())
    if not text:
        return None

    m_geo = _GEO_URI_RE.match(text)
    if m_geo:
        lat, lon, swapped = _maybe_swap_india_lat_lon(
            float(m_geo.group("a")), float(m_geo.group("b"))
        )
        if _validate_lat_lon(lat, lon):
            return lat, lon, swapped, "geo_uri"

    if "@" in text or text.lower().startswith(("http://", "https://")) or "#map=" in text:
        for place_seg in _GMAPS_PLACE_RE.findall(text):
            seg_clean = place_seg.replace("+", " ").strip()
            seg_dms = _try_parse_dms_pair(seg_clean)
            if seg_dms is not None:
                return seg_dms[0], seg_dms[1], seg_dms[2], "map_url"
            seg_pair = _DECIMAL_PAIR_RE.match(seg_clean)
            if seg_pair:
                lat, lon, swapped = _maybe_swap_india_lat_lon(
                    float(seg_pair.group("a")), float(seg_pair.group("b"))
                )
                if _validate_lat_lon(lat, lon):
                    return lat, lon, swapped, "map_url"
        for pat, fmt in (
            (_AT_LATLON_RE, "map_url"),
            (_GMAPS_3D4D_RE, "map_url"),
            (_OSM_HASH_RE, "osm_url"),
            (_URL_MLAT_MLON_RE, "osm_url"),
            (_URL_MLON_MLAT_RE, "osm_url"),
            (_URL_Q_LL_RE, "map_url"),
        ):
            m = pat.search(text)
            if m:
                lat, lon, swapped = _maybe_swap_india_lat_lon(
                    float(m.group("a")), float(m.group("b"))
                )
                if _validate_lat_lon(lat, lon):
                    return lat, lon, swapped, fmt

    m_lp = _LABELED_PREFIX_PAIR_RE.match(text)
    if m_lp:
        lat, lon, swapped = _maybe_swap_india_lat_lon(
            float(m_lp.group("a")), float(m_lp.group("b"))
        )
        if _validate_lat_lon(lat, lon):
            return lat, lon, swapped, "labeled_latlon"

    for pat in (_LABELED_LATLON_RE, _LABELED_LONLAT_RE):
        m_lbl = pat.match(text)
        if m_lbl:
            lat = float(m_lbl.group("lat"))
            lon = float(m_lbl.group("lon"))
            if _validate_lat_lon(lat, lon):
                return lat, lon, False, "labeled_latlon"

    for pat in (_DECIMAL_CARDINAL_SUFFIX_RE, _DECIMAL_CARDINAL_PREFIX_RE):
        m_card = pat.match(text)
        if m_card:
            res = _resolve_cardinal_pair(
                float(m_card.group("v1")),
                m_card.group("h1"),
                float(m_card.group("v2")),
                m_card.group("h2"),
            )
            if res is not None:
                return res[0], res[1], res[2], "decimal_cardinal"

    dms = _try_parse_dms_pair(text)
    if dms is not None:
        return dms[0], dms[1], dms[2], "dms"

    m_pair = _DECIMAL_PAIR_RE.match(text)
    if m_pair:
        v1 = float(m_pair.group("a"))
        v2 = float(m_pair.group("b"))
        lat, lon, swapped = _maybe_swap_india_lat_lon(v1, v2)
        if _validate_lat_lon(lat, lon):
            return lat, lon, swapped, "decimal"

    return None


def _normalize_dotted_digipin_text(raw: str) -> str:
    text = str(raw or "").strip()
    m = _DOTTED_DIGIPIN_RE.match(text)
    if not m:
        return text
    parts = [m.group("p1"), m.group("p2"), m.group("p3") or ""]
    return "".join(parts).upper()


def _looks_like_digipin(raw: str) -> bool:
    text = str(raw or "").strip()
    if not text:
        return False
    if _DOTTED_DIGIPIN_RE.match(text):
        return is_valid_digipin(_normalize_dotted_digipin_text(text), allow_prefix=True)
    if _DIGIPIN_PREFIX_RE.match(text):
        stripped = _DIGIPIN_PREFIX_RE.sub("", text).strip().replace(".", "")
        return is_valid_digipin(stripped, allow_prefix=True)

    head = text.split(",", 1)[0].strip()
    if not is_valid_digipin(head, allow_prefix=True):
        return False

    cleaned = re.sub(r"[\s\-]+", "", head).upper()
    has_digit = any(ch.isdigit() for ch in cleaned)
    has_alpha = any(ch.isalpha() for ch in cleaned)
    if len(cleaned) == 10:
        return (has_digit and has_alpha) or (" " in head) or ("-" in head)
    return len(cleaned) >= 3 and has_digit and has_alpha


def _try_parse_location_code(
    raw: str,
    *,
    bias_lat: float | None = None,
    bias_lon: float | None = None,
    locality_resolver: Callable[[str], tuple[float, float, str] | None] | None = None,
) -> tuple[dict[str, Any] | None, str | None, str | None]:
    """Return (resolved_code_dict, warning, error_warning) if query is a spatial code."""

    text = str(raw or "").strip()
    if not text:
        return None, None, None

    etype, eid, inner = parse_core_stack_code(text)
    is_cs = etype is not None
    candidate = inner if is_cs else text

    full_m = _FULL_OLC_CANDIDATE_RE.match(candidate)
    short_m = _SHORT_OLC_CANDIDATE_RE.match(candidate)

    is_olc = bool(full_m and is_full_olc(full_m.group("code"))) or bool(
        short_m and is_short_olc(short_m.group("code"))
    )
    is_dp = _looks_like_digipin(candidate)
    if not (is_cs or is_olc or is_dp):
        return None, None, None

    parse_input = text
    if not is_cs and is_dp:
        if _DOTTED_DIGIPIN_RE.match(candidate):
            parse_input = _normalize_dotted_digipin_text(candidate)
        elif _DIGIPIN_PREFIX_RE.match(candidate) and "." in candidate:
            parse_input = _DIGIPIN_PREFIX_RE.sub("", candidate).strip().replace(".", "")

    try:
        parsed = parse_location_code_input(
            parse_input,
            locality_resolver=locality_resolver,
            ref_lat=bias_lat,
            ref_lon=bias_lon,
        )
        return parsed.to_dict(), None, None
    except ValueError as exc:
        if short_m and locality_resolver is None and (bias_lat is None or bias_lon is None):
            return None, None, str(exc)
        if is_cs and not (is_olc or is_dp):
            return None, None, str(exc)
        return None, None, str(exc)


def _extract_type_and_pipeline_hints(
    text: str,
) -> tuple[str, tuple[str, ...], str | None, str | None]:
    """Extract inline entity-type hints, facility subtype, and pipeline intent."""

    raw = re.sub(r"\s+", " ", str(text or "").strip())
    if not raw:
        return "", (), None, None

    lower = raw.lower()
    # Direct full-string match for a pipeline/dataset alias
    if lower in PIPELINE_INTENT_ALIASES:
        return raw, ("pipeline",), None, PIPELINE_INTENT_ALIASES[lower]

    tokens = raw.split()
    type_hints: list[str] = []
    facility_subtype: str | None = None
    pipeline_hint: str | None = None

    # Check multi-word type hints at boundaries
    cleaned = raw
    for multi in (
        "gram panchayat",
        "gram panchayats",
        "river basin",
        "river basins",
        "water body",
        "water bodies",
        "pin code",
        "pin codes",
        "sub basin",
        "sub-basin",
        "sub district",
        "sub-district",
        "micro watershed",
        "micro-watershed",
    ):
        pat = re.compile(rf"(?i)\b{re.escape(multi)}\b")
        if pat.search(cleaned):
            etype = ENTITY_TYPE_ALIASES.get(multi.replace("-", " "), None) or ENTITY_TYPE_ALIASES.get(multi)
            if etype and etype not in type_hints:
                type_hints.append(etype)
            stripped = pat.sub(" ", cleaned).strip()
            cleaned = re.sub(r"\s+", " ", stripped)

    # Check single-word leading/trailing type/facility keywords when other words exist
    parts = cleaned.split() if cleaned else []
    kept: list[str] = []
    for idx, tok in enumerate(parts):
        tl = tok.lower().strip(",.;:")
        # Only treat trailing/leading admin keyword as a type hint when other tokens remain,
        # OR when the whole query is a plural category like "schools" or "waterbodies"
        is_edge = idx == 0 or idx == len(parts) - 1
        if tl in FACILITY_SUBTYPE_KEYWORDS and (len(parts) == 1 or is_edge):
            facility_subtype = FACILITY_SUBTYPE_KEYWORDS[tl]
            if "facility" not in type_hints:
                type_hints.append("facility")
            continue
        if tl in ENTITY_TYPE_ALIASES and (len(parts) == 1 or is_edge):
            etype = ENTITY_TYPE_ALIASES[tl]
            if etype not in type_hints:
                type_hints.append(etype)
            continue
        kept.append(tok)

    # Also detect trailing pipeline keyword (e.g. "Dumka nightlights")
    if len(kept) >= 2:
        tail2 = " ".join(kept[-2:]).lower()
        tail1 = kept[-1].lower()
        if tail2 in PIPELINE_INTENT_ALIASES:
            pipeline_hint = PIPELINE_INTENT_ALIASES[tail2]
            kept = kept[:-2]
        elif tail1 in PIPELINE_INTENT_ALIASES:
            pipeline_hint = PIPELINE_INTENT_ALIASES[tail1]
            kept = kept[:-1]

    remaining = " ".join(kept).strip()
    if not remaining and len(tokens) == 1 and type_hints == ["pipeline"]:
        remaining = raw

    return remaining, tuple(type_hints), facility_subtype, pipeline_hint


def _convert_distance_to_km(value: float, unit: str) -> float:
    u = unit.lower()
    if u.startswith("m") and not u.startswith("mi"):
        return value / 1000.0
    if u.startswith("mi"):
        return value * 1.609344
    return value


def _is_state_name_or_abbr(value: str) -> tuple[bool, str]:
    tok = normalize_state_token(value)
    if not tok:
        return False, ""
    if tok in STATE_ABBREVIATIONS:
        return True, STATE_ABBREVIATIONS[tok]
    if canonical_state_key(tok) != tok or tok in ALL_STATE_NAMES:
        return True, value.strip()
    return False, ""


def _parse_indian_postal_address(text: str) -> dict[str, Any] | None:
    """Parse structured/semi-structured Indian rural or urban postal/revenue addresses."""

    if not text or ("," not in text and ";" not in text and "\n" not in text):
        return None
    segments = [p.strip() for p in re.split(r"[,;\n]+", text) if p.strip()]
    if len(segments) < 2:
        return None

    fields: dict[str, str] = {}
    unlabeled: list[str] = []
    matched_labels = 0
    pin_code: str | None = None

    for seg in segments:
        # Check for trailing or embedded PIN inside segment (e.g. "Jharkhand - 814 141")
        pin_m = _TRAILING_PIN_RE.search(seg)
        if pin_m and pin_m.start() > 0:
            pin_code = f"{pin_m.group('a')}{pin_m.group('b')}"
            seg = seg[: pin_m.start()].strip(" ,;-–—")
            if not seg:
                continue

        lab_pin = _LABELED_PIN_RE.match(seg)
        if lab_pin:
            pin_code = f"{lab_pin.group('a')}{lab_pin.group('b')}"
            matched_labels += 1
            continue
        sp_pin = _SPACED_PIN_RE.match(seg) or _BARE_6DIGIT_RE.match(seg)
        if sp_pin and re.match(r"^[1-8]", seg):
            pin_code = re.sub(r"[\s\-]+", "", seg)
            continue

        m = _ADDR_FIELD_RE.match(seg)
        if m:
            raw_key = re.sub(r"[^a-z/]+", "", m.group("label").lower())
            if raw_key == "at&po":
                raw_key = "at/po"
            key = _ADDR_KEY_MAP.get(raw_key)
            val = m.group("val").strip(" .,-–—")
            if key and val:
                matched_labels += 1
                if key == "village_and_post":
                    fields.setdefault("village", val)
                    fields.setdefault("post", val)
                elif key == "pin":
                    pdigits = re.sub(r"[\s\-]+", "", val)
                    if re.fullmatch(r"[1-8]\d{5}", pdigits):
                        pin_code = pdigits
                elif key != "noise":
                    fields.setdefault(key, val)
                continue
        unlabeled.append(seg)

    if matched_labels == 0:
        return None
    # Require at least one genuine Indian address field label (not just "Ward 3, Rampur")
    if not any(k in fields for k in ("village", "post", "ps", "gp", "tehsil", "district", "state")):
        return None

    # Strip trailing "India"/"Bharat"
    if unlabeled and unlabeled[-1].lower() in {"india", "bharat"}:
        unlabeled.pop()

    # Infer state from trailing unlabeled segment if state wasn't explicitly labeled
    if "state" not in fields and unlabeled:
        is_st, st_val = _is_state_name_or_abbr(unlabeled[-1])
        if is_st:
            fields["state"] = st_val
            unlabeled.pop()

    target = (
        fields.get("village")
        or fields.get("gp")
        or fields.get("tehsil")
        or fields.get("district")
        or (unlabeled[0] if unlabeled else "")
        or fields.get("post")
        or fields.get("state")
        or ""
    )
    if not target:
        return None

    state_val = fields.get("state")
    if state_val:
        is_st, st_exp = _is_state_name_or_abbr(state_val)
        if is_st:
            state_val = st_exp

    return {
        "target": target,
        "tehsil": fields.get("tehsil"),
        "district": fields.get("district"),
        "state": state_val,
        "gp": fields.get("gp"),
        "pincode": pin_code,
        "fields": fields,
    }


def parse_universal_query(
    q: str = "",
    *,
    lat: float | None = None,
    lon: float | None = None,
    near: str | None = None,
    radius_km: float | None = None,
    bbox: Any = None,
    view_bbox: Any = None,
    state: str | None = None,
    district: str | None = None,
    tehsil: str | None = None,
    types: Iterable[str] | str | None = None,
    bias_lat: float | None = None,
    bias_lon: float | None = None,
    zoom: int | float | None = None,
    search_scope: str | None = None,
    soft_scope: bool = False,
    locality_resolver: Callable[[str], tuple[float, float, str] | None] | None = None,
) -> ParsedQuery:
    """Parse any natural-language, spatial, code, or ID query into a ParsedQuery."""

    raw_orig = str(q or "").strip()
    raw_digits = translate_indic_digits(raw_orig).strip()
    trace: list[str] = []
    if raw_orig and raw_digits != raw_orig:
        trace.append("translated_indic_digits")
    raw = to_ascii(raw_digits).strip()
    if raw_digits and raw != raw_digits and any("\u0900" <= ch <= "\u0DFF" for ch in raw_digits):
        trace.append(f"transliterated_indic_script:{raw}")

    explicit_types = _coerce_types(types)
    parsed_bbox = _coerce_bbox(bbox)
    parsed_view_bbox = _coerce_bbox(view_bbox)
    parsed_radius = float(radius_km) if radius_km is not None else None
    parsed_zoom = float(zoom) if zoom is not None else None
    norm_scope = _normalize_search_scope(search_scope)
    soft_scope_flag = bool(soft_scope)
    has_inline_hierarchy = False
    viewport_anchored = False
    state_hint = str(state).strip() if state and str(state).strip() else None
    district_hint = str(district).strip() if district and str(district).strip() else None
    tehsil_hint = str(tehsil).strip() if tehsil and str(tehsil).strip() else None
    near_query = str(near).strip() if near and str(near).strip() else None
    pincode_hint: str | None = None
    offset_km: float | None = None
    offset_bearing_deg: float | None = None
    offset_direction: str | None = None
    warnings: list[str] = []

    resolved_lat: float | None = None
    resolved_lon: float | None = None
    swapped = False
    if lat is not None and lon is not None:
        resolved_lat, resolved_lon, swapped = _maybe_swap_india_lat_lon(float(lat), float(lon))
        if not _validate_lat_lon(resolved_lat, resolved_lon):
            raise ValueError("lat must be in [-90, 90] and lon in [-180, 180].")
        if swapped:
            warnings.append("Detected (lon, lat) order in India bounds and swapped to (lat, lon).")
            trace.append("swapped_india_lon_lat")

    b_lat = float(bias_lat) if bias_lat is not None else None
    b_lon = float(bias_lon) if bias_lon is not None else None
    if (b_lat is None or b_lon is None) and parsed_view_bbox is not None:
        mid = _bbox_midpoint(parsed_view_bbox)
        if mid is not None:
            b_lat, b_lon = mid

    def _viewport_anchor_coords() -> tuple[float, float] | None:
        if resolved_lat is not None and resolved_lon is not None:
            return (resolved_lat, resolved_lon)
        if b_lat is not None and b_lon is not None:
            return (b_lat, b_lon)
        mid_vb = _bbox_midpoint(parsed_view_bbox)
        if mid_vb is not None:
            return mid_vb
        return _bbox_midpoint(parsed_bbox)

    if not raw_digits:
        vp_empty = (
            norm_scope in {"view", "nearby"}
            and (_viewport_anchor_coords() is not None)
        )
        if vp_empty:
            vp_lat, vp_lon = _viewport_anchor_coords() or (None, None)
            if resolved_lat is None and vp_lat is not None and vp_lon is not None:
                resolved_lat, resolved_lon = vp_lat, vp_lon
            viewport_anchored = True
            kind = "spatial_phrase"
        else:
            kind = "coordinates" if (resolved_lat is not None and resolved_lon is not None) else (
                "spatial_phrase" if near_query or parsed_bbox else (
                    "admin_hierarchy" if (state_hint or district_hint or tehsil_hint) else "empty"
                )
            )
        trace.append(f"classified:{kind}")
        return ParsedQuery(
            raw_query="",
            query_kind=kind,
            lat=resolved_lat,
            lon=resolved_lon,
            swapped_lon_lat=swapped,
            bbox=parsed_bbox,
            view_bbox=parsed_view_bbox,
            radius_km=parsed_radius,
            bias_lat=b_lat,
            bias_lon=b_lon,
            zoom=parsed_zoom,
            search_scope=norm_scope,
            soft_scope=soft_scope_flag,
            viewport_anchored=viewport_anchored,
            near_query=near_query,
            state_hint=state_hint,
            district_hint=district_hint,
            tehsil_hint=tehsil_hint,
            explicit_types=explicit_types,
            intent="nearby" if (near_query or parsed_radius or viewport_anchored) else ("coordinates" if resolved_lat is not None else None),
            warnings=tuple(warnings),
            parse_trace=tuple(trace),
        )

    # 0. Shortened map URLs (WhatsApp / maps.app.goo.gl / goo.gl/maps) — cannot expand offline
    if _SHORT_MAP_URL_RE.search(raw_digits):
        warn_msg = (
            "Shortened map URLs cannot be expanded offline; please paste coordinates, "
            "Plus Code, DIGIPIN, or place name."
        )
        warnings.append(warn_msg)
        trace.append("detected_short_map_url")
        return ParsedQuery(
            raw_query=raw_digits,
            query_kind="short_map_url",
            bbox=parsed_bbox,
            radius_km=parsed_radius,
            bias_lat=b_lat,
            bias_lon=b_lon,
            near_query=near_query,
            state_hint=state_hint,
            district_hint=district_hint,
            tehsil_hint=tehsil_hint,
            explicit_types=explicit_types,
            intent="coordinates",
            warnings=tuple(warnings),
            parse_trace=tuple(trace),
        )

    # 1. Coordinates in query text (run on Indic-digit-normalized raw_digits BEFORE stripping °/′/″!)
    coords = _try_parse_coordinates(raw_digits)
    if coords is not None:
        c_lat, c_lon, c_swap, c_fmt = coords
        trace.append(f"parsed_coordinates:{c_fmt}")
        if c_swap:
            warnings.append("Detected (lon, lat) order in India bounds and swapped to (lat, lon).")
            trace.append("swapped_india_lon_lat")
        return ParsedQuery(
            raw_query=raw_digits,
            query_kind="coordinates",
            lat=c_lat,
            lon=c_lon,
            swapped_lon_lat=c_swap,
            bbox=parsed_bbox,
            radius_km=parsed_radius,
            bias_lat=b_lat,
            bias_lon=b_lon,
            near_query=near_query,
            state_hint=state_hint,
            district_hint=district_hint,
            tehsil_hint=tehsil_hint,
            explicit_types=explicit_types,
            intent="coordinates",
            warnings=tuple(warnings),
            parse_trace=tuple(trace),
        )

    # 1b. Reject non-coordinate HTTP(S) URLs so they never leak into admin or pipeline search
    if _GENERIC_HTTP_URL_RE.match(raw_digits):
        warn_msg = "URL did not contain recognizable coordinates."
        warnings.append(warn_msg)
        trace.append("rejected_non_coord_url")
        return ParsedQuery(
            raw_query=raw_digits,
            query_kind="empty",
            bbox=parsed_bbox,
            radius_km=parsed_radius,
            bias_lat=b_lat,
            bias_lon=b_lon,
            near_query=near_query,
            state_hint=state_hint,
            district_hint=district_hint,
            tehsil_hint=tehsil_hint,
            explicit_types=explicit_types,
            intent="unsupported_url",
            warnings=tuple(warnings),
            parse_trace=tuple(trace),
        )

    # 2. Bare CoRE Stack handle without @code (e.g. CS-MWS:12_1001)
    bare_cs = _BARE_CS_HANDLE_RE.match(raw)
    if bare_cs:
        prefix = bare_cs.group("prefix").upper()
        eid = bare_cs.group("eid").strip()
        from utilities.location_codes import PREFIX_TO_ENTITY_TYPE

        etype = PREFIX_TO_ENTITY_TYPE.get(prefix, prefix.lower().replace("cs-", ""))
        id_kind = {
            "mws": "mws_id",
            "village": "village_id",
            "gram_panchayat": "gp_id",
            "waterbody": "waterbody_id",
            "basin": "basin_id",
            "sub_basin": "basin_id",
        }.get(etype, "entity_id")
        trace.append(f"parsed_bare_cs_handle:{prefix}")
        return ParsedQuery(
            raw_query=raw,
            query_kind="domain_id",
            text_query=eid,
            id_kind=id_kind,
            id_value=eid,
            candidate_id_kinds=(id_kind,),
            type_hints=(etype,),
            explicit_types=explicit_types,
            lat=resolved_lat,
            lon=resolved_lon,
            bbox=parsed_bbox,
            radius_km=parsed_radius,
            bias_lat=b_lat,
            bias_lon=b_lon,
            state_hint=state_hint,
            district_hint=district_hint,
            tehsil_hint=tehsil_hint,
            intent="id",
            warnings=tuple(warnings),
            parse_trace=tuple(trace),
        )

    # 3. Location Codes (full OLC, short OLC + locality/bias, DIGIPIN incl. dotted, CS-*@code)
    anchor_lat = b_lat if b_lat is not None else resolved_lat
    anchor_lon = b_lon if b_lon is not None else resolved_lon
    if anchor_lat is None and near_query and locality_resolver is not None:
        resolved_near = locality_resolver(near_query)
        if resolved_near is not None:
            anchor_lat, anchor_lon = resolved_near[0], resolved_near[1]
    loc_code, _ok_warn, loc_err = _try_parse_location_code(
        raw,
        bias_lat=anchor_lat,
        bias_lon=anchor_lon,
        locality_resolver=locality_resolver,
    )
    if loc_code is not None:
        c_lat = float(loc_code["latitude"])
        c_lon = float(loc_code["longitude"])
        c_bbox = tuple(float(v) for v in loc_code["bbox"]) if loc_code.get("is_coarse") else parsed_bbox
        etype = loc_code.get("entity_type")
        t_hints = (etype,) if etype else ()
        eid = loc_code.get("entity_id")
        resolved_id_kind = {
            "mws": "mws_id",
            "village": "village_id",
            "gram_panchayat": "gp_id",
            "waterbody": "waterbody_id",
            "basin": "basin_id",
            "sub_basin": "basin_id",
        }.get(str(etype or ""), "entity_id") if eid else None
        trace.append(f"parsed_location_code:{loc_code.get('scheme')}")
        return ParsedQuery(
            raw_query=raw,
            query_kind="location_code",
            lat=c_lat,
            lon=c_lon,
            bbox=c_bbox,
            radius_km=parsed_radius,
            bias_lat=b_lat,
            bias_lon=b_lon,
            near_query=near_query,
            location_code=loc_code,
            id_kind=resolved_id_kind,
            id_value=eid,
            candidate_id_kinds=(resolved_id_kind,) if resolved_id_kind else (),
            state_hint=state_hint,
            district_hint=district_hint,
            tehsil_hint=tehsil_hint,
            type_hints=t_hints,
            explicit_types=explicit_types,
            intent="code",
            warnings=tuple(warnings),
            parse_trace=tuple(trace),
        )
    if loc_err:
        warnings.append(loc_err)

    # 4. Domain IDs (shrid2, prefixed IDs, space-separated MWS, spaced/labeled PIN, bare 6-digit, bare MWS UID)
    if _SHRID2_RE.match(raw):
        trace.append("parsed_domain_id:shrid2")
        return ParsedQuery(
            raw_query=raw,
            query_kind="domain_id",
            text_query=raw,
            id_kind="shrid2",
            id_value=raw,
            candidate_id_kinds=("shrid2",),
            type_hints=("village",),
            explicit_types=explicit_types,
            lat=resolved_lat,
            lon=resolved_lon,
            bbox=parsed_bbox,
            radius_km=parsed_radius,
            bias_lat=b_lat,
            bias_lon=b_lon,
            state_hint=state_hint,
            district_hint=district_hint,
            tehsil_hint=tehsil_hint,
            intent="id",
            warnings=tuple(warnings),
            parse_trace=tuple(trace),
        )

    m_space_mws = _SPACE_MWS_RE.match(raw)
    if m_space_mws:
        mws_val = f"{m_space_mws.group('a')}_{m_space_mws.group('b')}"
        trace.append(f"parsed_domain_id:space_mws:{mws_val}")
        return ParsedQuery(
            raw_query=raw,
            query_kind="domain_id",
            text_query=mws_val,
            id_kind="mws_id",
            id_value=mws_val,
            candidate_id_kinds=("mws_id",),
            type_hints=("mws",),
            explicit_types=explicit_types,
            lat=resolved_lat,
            lon=resolved_lon,
            bbox=parsed_bbox,
            radius_km=parsed_radius,
            bias_lat=b_lat,
            bias_lon=b_lon,
            state_hint=state_hint,
            district_hint=district_hint,
            tehsil_hint=tehsil_hint,
            intent="id",
            warnings=tuple(warnings),
            parse_trace=tuple(trace),
        )

    m_space_wb = _SPACE_WB_RE.match(raw)
    if m_space_wb:
        wb_val = m_space_wb.group("val").strip()
        trace.append(f"parsed_domain_id:space_waterbody:{wb_val}")
        return ParsedQuery(
            raw_query=raw,
            query_kind="domain_id",
            text_query=wb_val,
            id_kind="waterbody_id",
            id_value=wb_val,
            candidate_id_kinds=("waterbody_id",),
            type_hints=("waterbody",),
            explicit_types=explicit_types,
            lat=resolved_lat,
            lon=resolved_lon,
            bbox=parsed_bbox,
            radius_km=parsed_radius,
            bias_lat=b_lat,
            bias_lon=b_lon,
            state_hint=state_hint,
            district_hint=district_hint,
            tehsil_hint=tehsil_hint,
            intent="id",
            warnings=tuple(warnings),
            parse_trace=tuple(trace),
        )

    m_lbl_pin = _LABELED_PIN_RE.match(raw)
    m_sp_pin = _SPACED_PIN_RE.match(raw) if not m_lbl_pin else None
    if m_lbl_pin or m_sp_pin:
        mp = m_lbl_pin or m_sp_pin
        pin_val = f"{mp.group('a')}{mp.group('b')}"
        trace.append(f"parsed_pincode:{pin_val}")
        return ParsedQuery(
            raw_query=raw,
            query_kind="domain_id",
            text_query=pin_val,
            id_kind="pincode",
            id_value=pin_val,
            candidate_id_kinds=("pincode",),
            type_hints=("pincode",),
            explicit_types=explicit_types,
            pincode_hint=pin_val,
            lat=resolved_lat,
            lon=resolved_lon,
            bbox=parsed_bbox,
            radius_km=parsed_radius,
            bias_lat=b_lat,
            bias_lon=b_lon,
            state_hint=state_hint,
            district_hint=district_hint,
            tehsil_hint=tehsil_hint,
            intent="id",
            warnings=tuple(warnings),
            parse_trace=tuple(trace),
        )

    pref_m = _PREFIXED_ID_RE.match(raw)
    if pref_m:
        raw_kind = pref_m.group("kind").lower()
        val = pref_m.group("val").strip()
        canon_type = _KIND_PREFIX_TO_TYPE.get(raw_kind, raw_kind)
        id_kind_map = {
            "mws": "mws_id",
            "uid": "mws_id",
            "vil": "village_id",
            "village": "village_id",
            "gp": "gp_id",
            "pin": "pincode",
            "pincode": "pincode",
            "wb": "waterbody_id",
            "waterbody": "waterbody_id",
            "basin": "basin_id",
            "subbasin": "basin_id",
            "sub_basin": "basin_id",
            "fid": "fid",
            "fac": "facility_uid",
            "facility": "facility_uid",
            "shrid": "shrid2",
            "shrid2": "shrid2",
        }
        ikind = id_kind_map.get(raw_kind, raw_kind)
        trace.append(f"parsed_domain_id:{ikind}")
        return ParsedQuery(
            raw_query=raw,
            query_kind="domain_id",
            text_query=val,
            id_kind=ikind,
            id_value=val,
            candidate_id_kinds=(ikind,),
            type_hints=(canon_type,),
            explicit_types=explicit_types,
            pincode_hint=val if ikind == "pincode" else None,
            lat=resolved_lat,
            lon=resolved_lon,
            bbox=parsed_bbox,
            radius_km=parsed_radius,
            bias_lat=b_lat,
            bias_lon=b_lon,
            state_hint=state_hint,
            district_hint=district_hint,
            tehsil_hint=tehsil_hint,
            intent="id",
            warnings=tuple(warnings),
            parse_trace=tuple(trace),
        )

    if _BARE_6DIGIT_RE.match(raw):
        trace.append("parsed_domain_id:bare_6digit")
        return ParsedQuery(
            raw_query=raw,
            query_kind="domain_id",
            text_query=raw,
            id_kind="bare_6digit",
            id_value=raw,
            candidate_id_kinds=("pincode", "village_id", "gp_id"),
            explicit_types=explicit_types,
            pincode_hint=raw if raw[0] in "12345678" else None,
            lat=resolved_lat,
            lon=resolved_lon,
            bbox=parsed_bbox,
            radius_km=parsed_radius,
            bias_lat=b_lat,
            bias_lon=b_lon,
            state_hint=state_hint,
            district_hint=district_hint,
            tehsil_hint=tehsil_hint,
            intent="id",
            warnings=tuple(warnings),
            parse_trace=tuple(trace),
        )

    if _BARE_MWS_UID_RE.match(raw):
        trace.append("parsed_domain_id:mws_id")
        return ParsedQuery(
            raw_query=raw,
            query_kind="domain_id",
            text_query=raw,
            id_kind="mws_id",
            id_value=raw,
            candidate_id_kinds=("mws_id",),
            type_hints=("mws",),
            explicit_types=explicit_types,
            lat=resolved_lat,
            lon=resolved_lon,
            bbox=parsed_bbox,
            radius_km=parsed_radius,
            bias_lat=b_lat,
            bias_lon=b_lon,
            state_hint=state_hint,
            district_hint=district_hint,
            tehsil_hint=tehsil_hint,
            intent="id",
            warnings=tuple(warnings),
            parse_trace=tuple(trace),
        )

    if _BARE_SWB_UID_RE.match(raw) or _BARE_MMI_WB_ID_RE.match(raw):
        trace.append("parsed_domain_id:waterbody_id")
        return ParsedQuery(
            raw_query=raw,
            query_kind="domain_id",
            text_query=raw,
            id_kind="waterbody_id",
            id_value=raw,
            candidate_id_kinds=("waterbody_id",),
            type_hints=("waterbody",),
            explicit_types=explicit_types,
            lat=resolved_lat,
            lon=resolved_lon,
            bbox=parsed_bbox,
            radius_km=parsed_radius,
            bias_lat=b_lat,
            bias_lon=b_lon,
            state_hint=state_hint,
            district_hint=district_hint,
            tehsil_hint=tehsil_hint,
            intent="id",
            warnings=tuple(warnings),
            parse_trace=tuple(trace),
        )

    # 5. Structured Indian rural/urban postal & revenue address (before type/pipeline hints!)
    working = raw
    pipeline_hint: str | None = None
    facility_subtype: str | None = None
    type_hints_acc: list[str] = []
    hierarchy_parts: tuple[str, ...] = ()
    intent: str | None = "nearby" if (near_query or parsed_radius is not None) else None
    is_postal_address = False

    addr = _parse_indian_postal_address(working)
    if addr is not None:
        is_postal_address = True
        working = addr["target"]
        if addr["tehsil"] or addr["district"] or addr["state"]:
            has_inline_hierarchy = True
        tehsil_hint = addr["tehsil"] or tehsil_hint
        district_hint = addr["district"] or district_hint
        state_hint = addr["state"] or state_hint
        pincode_hint = addr["pincode"]
        h_list = [p for p in (addr["tehsil"], addr["district"], addr["state"]) if p]
        hierarchy_parts = tuple(h_list)
        if pincode_hint:
            trace.append(f"extracted_pincode:{pincode_hint}")
        trace.append(f"parsed_indian_address:{','.join(sorted(addr['fields'].keys()))}")

    # 6. Inline geospatial, directional offset, Hinglish near, deictic map-view, and dataset intent phrases
    if not is_postal_address:
        m_offset = _OFFSET_PHRASE_RE.match(working)
        if m_offset:
            dir_raw = re.sub(r"[\s-]+", " ", m_offset.group("dir").lower()).strip()
            offset_bearing_deg = _DIRECTION_TO_BEARING.get(dir_raw)
            if offset_bearing_deg is not None:
                offset_km = _convert_distance_to_km(
                    float(m_offset.group("dist")), m_offset.group("unit")
                )
                offset_direction = dir_raw.upper().replace(" ", "")
                near_query = m_offset.group("anchor").strip()
                working = (m_offset.group("target") or "").strip()
                intent = "nearby"
                trace.append(f"parsed_directional_offset:{offset_km:g}km_{offset_direction}")

        if offset_km is None:
            m_standalone_deictic = _STANDALONE_DEICTIC_RE.match(working)
            m_hinglish_prefix = _HINGLISH_DEICTIC_PREFIX_RE.match(working)
            m_trailing_deictic = _TRAILING_DEICTIC_SUFFIX_RE.match(working)
            m_on_view = _ON_VIEW_PHRASE_RE.match(working)
            m_hinglish = _HINGLISH_NEAR_RE.match(working)
            m_within = _WITHIN_RADIUS_RE.match(working)
            m_dist_from = re.match(
                r"^(?:(?P<target>.+?)\s+)?(?P<dist>\d+(?:\.\d+)?)\s*"
                r"(?P<unit>km|kms|kilometers?|kilometres?|m|meters?|metres?|mi|miles?)\s+"
                r"(?:from|around|of)\s+(?P<anchor>.+?)$",
                working,
                re.IGNORECASE,
            )
            if m_standalone_deictic and _viewport_anchor_coords() is not None:
                vp_lat, vp_lon = _viewport_anchor_coords()
                resolved_lat, resolved_lon = vp_lat, vp_lon
                near_query = None
                working = ""
                viewport_anchored = True
                intent = "nearby"
                trace.append("resolved_deictic_viewport_anchor")
            elif m_hinglish_prefix and _viewport_anchor_coords() is not None:
                vp_lat, vp_lon = _viewport_anchor_coords()
                resolved_lat, resolved_lon = vp_lat, vp_lon
                near_query = None
                working = (m_hinglish_prefix.group("target") or "").strip()
                viewport_anchored = True
                intent = "nearby"
                trace.append("resolved_deictic_viewport_anchor")
            elif m_on_view and _viewport_anchor_coords() is not None:
                vp_lat, vp_lon = _viewport_anchor_coords()
                resolved_lat, resolved_lon = vp_lat, vp_lon
                near_query = None
                working = (m_on_view.group("target") or "").strip()
                viewport_anchored = True
                intent = "nearby"
                trace.append("resolved_deictic_viewport_anchor")
            elif m_trailing_deictic and _viewport_anchor_coords() is not None:
                vp_lat, vp_lon = _viewport_anchor_coords()
                resolved_lat, resolved_lon = vp_lat, vp_lon
                near_query = None
                working = (m_trailing_deictic.group("target") or "").strip()
                viewport_anchored = True
                intent = "nearby"
                trace.append("resolved_deictic_viewport_anchor")
            elif m_hinglish:
                near_query = m_hinglish.group("anchor").strip()
                working = ""
                intent = "nearby"
                trace.append(f"parsed_hinglish_near:{near_query}")
            elif m_within:
                target = (m_within.group("target") or "").strip()
                parsed_radius = _convert_distance_to_km(
                    float(m_within.group("dist")), m_within.group("unit")
                )
                near_query = m_within.group("anchor").strip()
                working = target
                intent = "nearby"
                trace.append(f"parsed_within_radius:{parsed_radius:g}km")
            elif m_dist_from:
                target = (m_dist_from.group("target") or "").strip()
                parsed_radius = _convert_distance_to_km(
                    float(m_dist_from.group("dist")), m_dist_from.group("unit")
                )
                near_query = m_dist_from.group("anchor").strip()
                working = target
                intent = "nearby"
                trace.append(f"parsed_distance_from:{parsed_radius:g}km")
            else:
                m_near = _NEAR_PHRASE_RE.match(working)
                if m_near:
                    target = (m_near.group("target") or "").strip()
                    near_query = m_near.group("anchor").strip()
                    working = target
                    intent = "nearby"
                    trace.append(f"parsed_near_phrase:{near_query}")
                else:
                    m_in = _IN_PHRASE_RE.match(working)
                    if m_in:
                        left = m_in.group("left").strip()
                        right = m_in.group("right").strip()
                        left_low = left.lower()
                        if left_low in PIPELINE_INTENT_ALIASES:
                            pipeline_hint = PIPELINE_INTENT_ALIASES[left_low]
                            working = right
                            intent = "pipeline"
                            trace.append(f"parsed_pipeline_intent:{pipeline_hint}")
                        else:
                            rem_left, l_types, l_sub, l_pipe = _extract_type_and_pipeline_hints(left)
                            if l_pipe and not rem_left:
                                pipeline_hint = l_pipe
                                working = right
                                intent = "pipeline"
                                trace.append(f"parsed_pipeline_intent:{pipeline_hint}")
                            elif l_types and not rem_left:
                                type_hints_acc.extend(l_types)
                                facility_subtype = facility_subtype or l_sub
                                near_query = near_query or right
                                working = ""
                                intent = "nearby"
                                trace.append(f"parsed_typed_near:{','.join(l_types)}")

        # Resolve deictic near_query ("here", "this area", "map view", "yahan", etc.) against active viewport
        if near_query and _DEICTIC_VIEW_ANCHOR_RE.match(near_query.strip()) and _viewport_anchor_coords() is not None:
            vp_lat, vp_lon = _viewport_anchor_coords()
            resolved_lat, resolved_lon = vp_lat, vp_lon
            near_query = None
            viewport_anchored = True
            intent = "nearby"
            trace.append("resolved_deictic_viewport_anchor")

        # Strip trailing PIN from non-address free-text hierarchies (e.g. "Dumka, Jharkhand - 814 141")
        if working and "," in working:
            m_tpin = _TRAILING_PIN_RE.search(working)
            if m_tpin and m_tpin.start() > 0:
                pincode_hint = pincode_hint or f"{m_tpin.group('a')}{m_tpin.group('b')}"
                working = working[: m_tpin.start()].strip(" ,;-–—")
                trace.append(f"extracted_pincode:{pincode_hint}")

        # Extract remaining type/facility/pipeline hints from working text
        working, w_types, w_sub, w_pipe = _extract_type_and_pipeline_hints(working)
        for t in w_types:
            if t not in type_hints_acc:
                type_hints_acc.append(t)
        facility_subtype = facility_subtype or w_sub
        pipeline_hint = pipeline_hint or w_pipe
        if w_types:
            trace.append(f"extracted_type_hints:{','.join(w_types)}")
        if pipeline_hint and intent is None:
            intent = "pipeline"
            trace.append(f"extracted_pipeline_hint:{pipeline_hint}")

        # Bare category discovery while zoomed into a map view (e.g., "schools", "PHC", "waterbodies", "villages", "mws")
        if (
            not working
            and not pipeline_hint
            and type_hints_acc
            and any(t != "pipeline" for t in type_hints_acc)
            and not near_query
            and norm_scope != "india"
            and _viewport_anchor_coords() is not None
        ):
            vp_lat, vp_lon = _viewport_anchor_coords()
            if resolved_lat is None or resolved_lon is None:
                resolved_lat, resolved_lon = vp_lat, vp_lon
            viewport_anchored = True
            intent = "nearby"
            trace.append("viewport_category_discovery")

    # 7. Comma-separated or 3-segment slash-separated hierarchies
    if not is_postal_address and "," not in working and working.count("/") >= 2:
        s_parts = [p.strip() for p in working.split("/") if p.strip()]
        if s_parts and s_parts[-1].lower() in {"india", "bharat"}:
            s_parts = s_parts[:-1]
        if len(s_parts) >= 3:
            has_inline_hierarchy = True
            p0_is_state, p0_st = _is_state_name_or_abbr(s_parts[0])
            if p0_is_state:
                state_hint = p0_st
                district_hint = s_parts[1]
                if len(s_parts) >= 4:
                    tehsil_hint = s_parts[2]
                working = s_parts[-1]
                hierarchy_parts = tuple(s_parts[:-1])
            else:
                working = s_parts[0]
                hierarchy_parts = tuple(s_parts[1:])
                district_hint = s_parts[1]
                p_is_st, p_st = _is_state_name_or_abbr(s_parts[-1])
                state_hint = p_st if p_is_st else s_parts[-1]
            trace.append("parsed_slash_hierarchy")

    if not is_postal_address and "," in working:
        parts = [p.strip() for p in working.split(",") if p.strip()]
        if parts and parts[-1].lower() in {"india", "bharat"}:
            parts = parts[:-1]
        if len(parts) >= 2:
            has_inline_hierarchy = True
            working = parts[0]
            hierarchy_parts = tuple(parts[1:])
            if len(parts) == 2:
                p1_is_st, p1_st = _is_state_name_or_abbr(parts[1])
                if p1_is_st:
                    state_hint = p1_st
            elif len(parts) == 3:
                district_hint = parts[1]
                p2_is_st, p2_st = _is_state_name_or_abbr(parts[2])
                state_hint = p2_st if p2_is_st else parts[2]
            else:
                tehsil_hint = parts[1]
                district_hint = parts[2]
                p_last_is_st, p_last_st = _is_state_name_or_abbr(parts[-1])
                state_hint = p_last_st if p_last_is_st else parts[-1]
            trace.append(f"parsed_comma_hierarchy:{len(parts)}_parts")

    # 8. Trailing space-separated state code (e.g. "Badlapur UP", "Mandalgarh RJ", "Dumka JH", "Jamkhed M.H.")
    if working and (not state_hint or soft_scope_flag):
        w_toks = working.split()
        if len(w_toks) >= 2:
            tail_norm = normalize_state_token(w_toks[-1])
            if tail_norm in STATE_ABBREVIATIONS:
                head_text = " ".join(w_toks[:-1]).strip(" ,;-")
                if len(re.sub(r"[^a-z0-9]", "", head_text.lower())) >= 3:
                    state_hint = STATE_ABBREVIATIONS[tail_norm]
                    has_inline_hierarchy = True
                    working = head_text
                    hierarchy_parts = (*hierarchy_parts, state_hint) if hierarchy_parts else (state_hint,)
                    trace.append(f"extracted_trailing_state_code:{tail_norm}->{state_hint}")

    bundle = (
        normalize_name_bundle(
            working,
            include_state_abbreviations=(not type_hints_acc or "state" in type_hints_acc),
        )
        if working
        else None
    )

    if intent is None:
        intent = "place"

    query_kind = (
        "postal_address"
        if is_postal_address
        else (
            "pipeline_intent"
            if pipeline_hint
            else (
                "spatial_phrase"
                if (near_query or parsed_radius is not None or offset_km is not None or viewport_anchored)
                else ("admin_hierarchy" if hierarchy_parts else "name")
            )
        )
    )
    trace.append(f"classified:{query_kind}")

    return ParsedQuery(
        raw_query=raw,
        query_kind=query_kind,
        text_query=working,
        name_bundle=bundle,
        lat=resolved_lat,
        lon=resolved_lon,
        swapped_lon_lat=swapped,
        bbox=parsed_bbox,
        view_bbox=parsed_view_bbox,
        radius_km=parsed_radius,
        bias_lat=b_lat,
        bias_lon=b_lon,
        zoom=parsed_zoom,
        search_scope=norm_scope,
        soft_scope=soft_scope_flag,
        has_inline_hierarchy=has_inline_hierarchy,
        viewport_anchored=viewport_anchored,
        near_query=near_query,
        state_hint=state_hint,
        district_hint=district_hint,
        tehsil_hint=tehsil_hint,
        pincode_hint=pincode_hint,
        offset_km=offset_km,
        offset_bearing_deg=offset_bearing_deg,
        offset_direction=offset_direction,
        hierarchy_parts=hierarchy_parts,
        type_hints=tuple(type_hints_acc),
        explicit_types=explicit_types,
        facility_subtype_hint=facility_subtype,
        pipeline_hint=pipeline_hint,
        intent=intent,
        warnings=tuple(warnings),
        parse_trace=tuple(trace),
    )
