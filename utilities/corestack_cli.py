#!/usr/bin/env python3
"""
Zero-dependency CoRE Stack CLI & lightweight Python helper.

Provides direct, low-cost access to CoRE Stack data (JSON or CSV) and completely
offline Open Location Code (Plus Code) + official India Post DIGIPIN encoding
and decoding — without requiring an MCP server or third-party HTTP dependencies.

Examples:
    python -m utilities.corestack_cli encode --lat 28.622788 --lon 77.213033
    python -m utilities.corestack_cli decode "39J 49LL 8T4"
    python -m utilities.corestack_cli search "schools within 5 km of Mandalgarh"
    python -m utilities.corestack_cli dossier "39J 49LL 8T4" --years latest --out place.json
    python -m utilities.corestack_cli dossier "Mandlgarh, Bhilwara" --format csv --out place.csv
    python -m utilities.corestack_cli catalog --search drought
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from utilities.location_codes import (
    build_point_location_codes,
    parse_location_code_input,
)

DEFAULT_BASE_URL = "https://geoserver.core-stack.org"


def _http_get(
    url: str,
    *,
    api_key: str | None = None,
    timeout: int = 45,
) -> tuple[int, str, str]:
    """Perform a stdlib HTTP GET returning ``(status_code, content_type, body_text)``."""
    headers = {"Accept": "application/json, text/csv;q=0.9, */*;q=0.8"}
    if api_key:
        headers["X-API-Key"] = api_key
    req = Request(url, headers=headers, method="GET")
    try:
        with urlopen(req, timeout=timeout) as resp:
            ctype = resp.headers.get("Content-Type", "")
            body = resp.read().decode("utf-8", errors="replace")
            return int(resp.status), ctype, body
    except HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace") if exc.fp else str(exc)
        return int(exc.code), exc.headers.get("Content-Type", "") if exc.headers else "", body
    except URLError as exc:
        raise RuntimeError(f"Network error contacting CoRE Stack API: {exc.reason}") from exc


def _looks_like_code_or_coords(text: str) -> bool:
    raw = str(text or "").strip()
    if not raw:
        return False
    try:
        parse_location_code_input(raw)
        return True
    except Exception:
        pass
    # Also handle short Plus Codes with locality (e.g. '439J+26, Mandalgarh, Rajasthan')
    if "+" in raw.split(",", 1)[0]:
        return True
    return False


def fetch_search(
    *,
    q: str = "",
    types: str | None = None,
    state: str | None = None,
    district: str | None = None,
    tehsil: str | None = None,
    near: str | None = None,
    lat: float | None = None,
    lon: float | None = None,
    radius_km: float | None = None,
    bbox: str | None = None,
    limit: int | None = None,
    api_key: str | None = None,
    base_url: str = DEFAULT_BASE_URL,
    timeout: int = 30,
) -> tuple[int, Any]:
    """Fetch `/api/v2/search/`."""
    params: dict[str, Any] = {}
    if q:
        params["q"] = q
    if types:
        params["types"] = types
    if state:
        params["state"] = state
    if district:
        params["district"] = district
    if tehsil:
        params["tehsil"] = tehsil
    if near:
        params["near"] = near
    if lat is not None and lon is not None:
        params["lat"] = lat
        params["lon"] = lon
    if radius_km is not None:
        params["radius_km"] = radius_km
    if bbox:
        params["bbox"] = bbox
    if limit is not None:
        params["limit"] = limit

    qs = f"?{urlencode(params)}" if params else ""
    url = f"{base_url.rstrip('/')}/api/v2/search/{qs}"
    status_code, _ctype, body = _http_get(url, api_key=api_key, timeout=timeout)
    try:
        return status_code, json.loads(body)
    except json.JSONDecodeError:
        return status_code, body


def fetch_place_dossier(
    *,
    q: str | None = None,
    code: str | None = None,
    latitude: float | None = None,
    longitude: float | None = None,
    state: str | None = None,
    district: str | None = None,
    tehsil: str | None = None,
    mws_id: str | None = None,
    village_id: str | None = None,
    datasets: str | None = None,
    fields: str | None = None,
    years: str | None = None,
    summary: str | None = None,
    output_format: str = "json",
    include_fortnight: bool = False,
    include_coverage: bool = False,
    api_key: str | None = None,
    base_url: str = DEFAULT_BASE_URL,
    timeout: int = 45,
) -> tuple[int, Any]:
    """Fetch `/api/v2/place_dossier/` as parsed JSON or raw CSV text."""
    params: dict[str, Any] = {}
    if q:
        params["q"] = q
    if code:
        params["code"] = code
    if latitude is not None and longitude is not None:
        params["latitude"] = latitude
        params["longitude"] = longitude
    if state:
        params["state"] = state
    if district:
        params["district"] = district
    if tehsil:
        params["tehsil"] = tehsil
    if mws_id:
        params["mws_id"] = mws_id
    if village_id:
        params["village_id"] = village_id
    if datasets:
        params["datasets"] = datasets
    if fields:
        params["fields"] = fields
    if years:
        params["years"] = years
    if summary:
        params["summary"] = summary
    if output_format and output_format != "json":
        params["output_format"] = output_format
    if include_fortnight:
        params["include_fortnight"] = "true"
    if include_coverage:
        params["include_coverage"] = "true"

    url = f"{base_url.rstrip('/')}/api/v2/place_dossier/?{urlencode(params)}"
    status_code, ctype, body = _http_get(url, api_key=api_key, timeout=timeout)
    if "csv" in ctype.lower() or (output_format == "csv" and status_code == 200):
        return status_code, body
    try:
        return status_code, json.loads(body)
    except json.JSONDecodeError:
        return status_code, body


def fetch_data_catalog(
    *,
    dataset: str | None = None,
    search: str | None = None,
    detail: str | None = None,
    api_key: str | None = None,
    base_url: str = DEFAULT_BASE_URL,
    timeout: int = 30,
) -> tuple[int, Any]:
    """Fetch `/api/v2/data_catalog/`."""
    params: dict[str, str] = {}
    if dataset:
        params["dataset"] = dataset
    if search:
        params["search"] = search
    if detail:
        params["detail"] = detail
    qs = f"?{urlencode(params)}" if params else ""
    url = f"{base_url.rstrip('/')}/api/v2/data_catalog/{qs}"
    status_code, _ctype, body = _http_get(url, api_key=api_key, timeout=timeout)
    try:
        return status_code, json.loads(body)
    except json.JSONDecodeError:
        return status_code, body


def _write_output(text: str, out_path: str | None) -> None:
    if out_path:
        with open(out_path, "w", encoding="utf-8") as fh:
            fh.write(text)
    else:
        sys.stdout.write(text)
        if not text.endswith("\n"):
            sys.stdout.write("\n")


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="corestack_cli",
        description=(
            "Zero-dependency CoRE Stack CLI for offline OLC/DIGIPIN encoding and "
            "direct 1-call place dossiers & data catalog access."
        ),
    )
    parser.add_argument(
        "--base-url",
        default=os.environ.get("CORESTACK_BASE_URL", DEFAULT_BASE_URL),
        help=f"CoRE Stack API base URL (default: {DEFAULT_BASE_URL} or $CORESTACK_BASE_URL)",
    )
    parser.add_argument(
        "--api-key",
        default=os.environ.get("CORESTACK_API_KEY", ""),
        help="CoRE Stack X-API-Key (default: $CORESTACK_API_KEY)",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    # 1. encode (offline)
    p_enc = sub.add_parser("encode", help="Offline encode lat/lon into OLC (Plus Code), DIGIPIN, and CS-* handle.")
    p_enc.add_argument("--lat", type=float, required=True, help="Latitude (-90..90)")
    p_enc.add_argument("--lon", type=float, required=True, help="Longitude (-180..180)")
    p_enc.add_argument("--entity-type", default=None, help="Optional entity type (mws, village, tehsil, waterbody)")
    p_enc.add_argument("--entity-id", default=None, help="Optional entity ID")
    p_enc.add_argument("--state", default=None)
    p_enc.add_argument("--district", default=None)
    p_enc.add_argument("--tehsil", default=None)
    p_enc.add_argument("--out", default=None, help="Optional output file path")

    # 2. decode (offline)
    p_dec = sub.add_parser("decode", help="Offline decode any full OLC, DIGIPIN (levels 1..10), or CS-* handle.")
    p_dec.add_argument("code", help="Location code string (e.g. '39J 49LL 8T4' or '7JWVJ6F7+46')")
    p_dec.add_argument("--out", default=None, help="Optional output file path")

    # 3. dossier (1-call API)
    p_dos = sub.add_parser("dossier", help="Fetch a complete 1-call Place Dossier from CoRE Stack API v2.")
    p_dos.add_argument(
        "query",
        nargs="?",
        default=None,
        help="Any fuzzy place name, village, GP, tehsil, district, state, PIN code, shrid2, DIGIPIN, Plus Code, CS-* handle, or 'lat,lon'",
    )
    p_dos.add_argument("--lat", type=float, default=None)
    p_dos.add_argument("--lon", type=float, default=None)
    p_dos.add_argument("--state", default=None)
    p_dos.add_argument("--district", default=None)
    p_dos.add_argument("--tehsil", default=None)
    p_dos.add_argument("--mws-id", default=None)
    p_dos.add_argument("--village-id", default=None)
    p_dos.add_argument("--datasets", default=None, help="Comma-separated sheet keys, 'all', or 'none'")
    p_dos.add_argument("--fields", default=None, help="Optional field filter")
    p_dos.add_argument("--years", default=None, help="Optional year filter (e.g. 'latest' or '2020-2024')")
    p_dos.add_argument("--summary", choices=["auto", "mws", "tehsil"], default=None)
    p_dos.add_argument("--format", dest="output_format", choices=["json", "csv"], default="json")
    p_dos.add_argument("--include-fortnight", action="store_true")
    p_dos.add_argument("--include-coverage", action="store_true")
    p_dos.add_argument("--out", default=None, help="Optional output file path")

    # 4. search (API or offline gazetteer)
    p_sea = sub.add_parser("search", help="Search Pan-India places, location codes, IDs, facilities, or pipelines.")
    p_sea.add_argument("query", nargs="?", default="", help="Universal search query")
    p_sea.add_argument("--types", default=None, help="Comma-separated entity types")
    p_sea.add_argument("--state", default=None)
    p_sea.add_argument("--district", default=None)
    p_sea.add_argument("--tehsil", default=None)
    p_sea.add_argument("--near", default=None)
    p_sea.add_argument("--lat", type=float, default=None)
    p_sea.add_argument("--lon", type=float, default=None)
    p_sea.add_argument("--radius-km", type=float, default=None)
    p_sea.add_argument("--bbox", default=None)
    p_sea.add_argument("--limit", type=int, default=15)
    p_sea.add_argument("--offline", action="store_true", help="Run against local fuzzy gazetteer without HTTP call")
    p_sea.add_argument("--out", default=None, help="Optional output file path")

    # 5. catalog (API)
    p_cat = sub.add_parser("catalog", help="Browse or search CoRE Stack's dataset & variable catalog.")
    p_cat.add_argument("--dataset", default=None, help="Comma-separated dataset keys")
    p_cat.add_argument("--search", default=None, help="Keyword search across variables & units")
    p_cat.add_argument("--detail", choices=["summary", "full"], default=None)
    p_cat.add_argument("--out", default=None, help="Optional output file path")

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    if args.command == "encode":
        bundle = build_point_location_codes(
            args.lat,
            args.lon,
            entity_type=args.entity_type,
            entity_id=args.entity_id,
            state=args.state,
            district=args.district,
            tehsil=args.tehsil,
        )
        _write_output(json.dumps(bundle, indent=2, ensure_ascii=False), args.out)
        return 0

    if args.command == "decode":
        try:
            parsed = parse_location_code_input(args.code)
        except ValueError as exc:
            sys.stderr.write(f"Error: {exc}\n")
            return 2
        _write_output(json.dumps(parsed.to_dict(), indent=2, ensure_ascii=False), args.out)
        return 0

    if args.command == "dossier":
        if not args.api_key:
            sys.stderr.write(
                "Error: API key required. Set CORESTACK_API_KEY or pass --api-key.\n"
            )
            return 2
        dos_code = args.query if (args.query and _looks_like_code_or_coords(args.query)) else None
        dos_q = args.query if (args.query and dos_code is None) else None
        status_code, payload = fetch_place_dossier(
            q=dos_q,
            code=dos_code,
            latitude=args.lat,
            longitude=args.lon,
            state=args.state,
            district=args.district,
            tehsil=args.tehsil,
            mws_id=args.mws_id,
            village_id=args.village_id,
            datasets=args.datasets,
            fields=args.fields,
            years=args.years,
            summary=args.summary,
            output_format=args.output_format,
            include_fortnight=args.include_fortnight,
            include_coverage=args.include_coverage,
            api_key=args.api_key,
            base_url=args.base_url,
        )
        if isinstance(payload, str):
            _write_output(payload, args.out)
        else:
            _write_output(json.dumps(payload, indent=2, ensure_ascii=False), args.out)
        return 0 if 200 <= status_code < 300 else 1

    if args.command == "search":
        if args.offline:
            from utilities.fuzzy_search import search_anything

            payload = search_anything(
                args.query,
                types=args.types,
                state=args.state,
                district=args.district,
                tehsil=args.tehsil,
                near=args.near,
                lat=args.lat,
                lon=args.lon,
                radius_km=args.radius_km,
                bbox=args.bbox,
                limit=args.limit,
            )
            _write_output(json.dumps(payload, indent=2, ensure_ascii=False), args.out)
            return 0
        status_code, payload = fetch_search(
            q=args.query,
            types=args.types,
            state=args.state,
            district=args.district,
            tehsil=args.tehsil,
            near=args.near,
            lat=args.lat,
            lon=args.lon,
            radius_km=args.radius_km,
            bbox=args.bbox,
            limit=args.limit,
            api_key=args.api_key or None,
            base_url=args.base_url,
        )
        if isinstance(payload, str):
            _write_output(payload, args.out)
        else:
            _write_output(json.dumps(payload, indent=2, ensure_ascii=False), args.out)
        return 0 if 200 <= status_code < 300 else 1

    if args.command == "catalog":
        if not args.api_key:
            sys.stderr.write(
                "Error: API key required. Set CORESTACK_API_KEY or pass --api-key.\n"
            )
            return 2
        status_code, payload = fetch_data_catalog(
            dataset=args.dataset,
            search=args.search,
            detail=args.detail,
            api_key=args.api_key,
            base_url=args.base_url,
        )
        if isinstance(payload, str):
            _write_output(payload, args.out)
        else:
            _write_output(json.dumps(payload, indent=2, ensure_ascii=False), args.out)
        return 0 if 200 <= status_code < 300 else 1

    return 2


if __name__ == "__main__":
    raise SystemExit(main())
