"""Reusable helpers for auto-populating indexed OLC & DIGIPIN fields on Django models."""

from __future__ import annotations

import ast
import json
import math
from typing import Any

from .digipin import encode_digipin
from .human_phrase import parse_location_code_input
from .olc import encode as encode_olc


def extract_lat_lon_from_raw_coordinates(raw: Any) -> tuple[float | None, float | None]:
    """
    Parse coordinates from a dict, JSON string, Python literal dict, 'lat, lon'
    string, or an Open Location Code / DIGIPIN string.
    """
    if raw is None:
        return None, None
    if isinstance(raw, dict):
        lat = raw.get("lat") if "lat" in raw else raw.get("latitude")
        lon = raw.get("lon") if "lon" in raw else raw.get("longitude")
        if lon is None:
            lon = raw.get("lng")
        if lat is not None and lon is not None:
            try:
                lat_f, lon_f = float(lat), float(lon)
                if math.isfinite(lat_f) and math.isfinite(lon_f):
                    return lat_f, lon_f
            except (TypeError, ValueError):
                return None, None
        return None, None

    text = str(raw).strip()
    if not text:
        return None, None

    if text.startswith("{"):
        for parser in (json.loads, ast.literal_eval):
            try:
                parsed = parser(text)
                if isinstance(parsed, dict):
                    return extract_lat_lon_from_raw_coordinates(parsed)
            except Exception:
                continue

    try:
        resolved = parse_location_code_input(text)
        return resolved.latitude, resolved.longitude
    except ValueError:
        return None, None


def compute_model_code_pair(
    lat: Any, lon: Any, *, code_length: int = 10
) -> tuple[str | None, str | None]:
    """Return ``(olc_code, digipin_code)`` for numeric coordinates, or ``(None, None)``."""
    if lat is None or lon is None:
        return None, None
    try:
        lat_f = float(lat)
        lon_f = float(lon)
    except (TypeError, ValueError):
        return None, None
    if not (
        math.isfinite(lat_f)
        and math.isfinite(lon_f)
        and -90.0 <= lat_f <= 90.0
        and -180.0 <= lon_f <= 180.0
    ):
        return None, None
    olc = encode_olc(lat_f, lon_f, code_length=code_length)
    dp = encode_digipin(lat_f, lon_f, level=10, strict=False)
    return olc, dp
