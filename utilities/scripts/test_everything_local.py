#!/usr/bin/env python3
"""Turnkey 100% local verification matrix and interactive REPL for CoRE Stack.

Runs a 45+ case everyday-Indian location & spatial verification suite completely
offline (with optional strict socket guard rejecting any non-loopback network
connections), plus an interactive terminal playground where anyone can test
arbitrary Indic scripts, messy rural postal addresses, PIN codes, DIGIPIN,
Plus Codes, coordinates, map links, MWS IDs, SHRUG pipelines, WhatsApp bot text
resolution, and local 3D watershed scene resolution.

Examples:
    python utilities/scripts/test_everything_local.py --all --offline-strict
    python utilities/scripts/test_everything_local.py --interactive
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import socket
import sys
import tempfile
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Callable
from unittest.mock import patch

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


@contextlib.contextmanager
def strict_offline_socket_guard():
    """Block all outbound non-loopback TCP connections to prove 100% local execution."""
    orig_create_connection = socket.create_connection
    orig_connect = socket.socket.connect
    allowed_hosts = {"127.0.0.1", "localhost", "::1", ""}

    def _is_local_addr(addr: Any) -> bool:
        if isinstance(addr, (str, bytes)):
            # Unix domain socket path
            return True
        if isinstance(addr, tuple) and addr:
            host = str(addr[0]).strip().lower()
            return host in allowed_hosts or host.startswith("127.")
        return False

    def _guarded_create_connection(address, *args, **kwargs):
        if not _is_local_addr(address):
            raise RuntimeError(f"STRICT OFFLINE VIOLATION: attempted outbound connection to {address!r}")
        return orig_create_connection(address, *args, **kwargs)

    def _guarded_connect(self, address):
        if getattr(self, "family", None) in (socket.AF_INET, socket.AF_INET6) and not _is_local_addr(address):
            raise RuntimeError(f"STRICT OFFLINE VIOLATION: attempted outbound socket.connect to {address!r}")
        return orig_connect(self, address)

    socket.create_connection = _guarded_create_connection
    socket.socket.connect = _guarded_connect
    try:
        yield
    finally:
        socket.create_connection = orig_create_connection
        socket.socket.connect = orig_connect


def _setup_django_and_paths(tmp_root: Path) -> None:
    os.environ.setdefault("DJANGO_SETTINGS_MODULE", "nrm_app.settings")
    os.environ.setdefault("CORESTACK_LOCAL_MODE", "1")
    from utilities.pipelines.data_paths import resolve_data_path

    base_res = str(resolve_data_path("data/base_resources").resolve())
    shrug_res = str(resolve_data_path("data/base_resources/shrug").resolve())
    forge_res = str(resolve_data_path("data/forge3d").resolve())
    storage_map_file = tmp_root / "storage_map.json"
    storage_map_file.write_text(
        json.dumps(
            {
                "data/base_resources": base_res,
                "data/base_resources/shrug": shrug_res,
                "data/forge3d": forge_res,
            }
        ),
        encoding="utf-8",
    )
    os.environ.setdefault("CORESTACK_STORAGE_MAP", str(storage_map_file))
    import django

    django.setup()


def _top_hit(resp: dict[str, Any]) -> dict[str, Any]:
    results = resp.get("results") or []
    return results[0] if results else {}


def _build_verification_cases() -> list[tuple[str, str, Callable[[], tuple[bool, str]]]]:
    from utilities.fuzzy_search import parse_universal_query, search_anything, search_nearby
    from utilities.fuzzy_search.normalizer import fold_indic_digits, transliterate_indic_scripts
    from bot_interface.helper import resolve_user_location_message
    from computing.forge3d_local.resolver import resolve_scene

    cases: list[tuple[str, str, Callable[[], tuple[bool, str]]]] = []

    def add_search_case(category: str, query: str, check: Callable[[dict[str, Any]], tuple[bool, str]], **kwargs):
        def _run() -> tuple[bool, str]:
            resp = search_anything(query, limit=kwargs.pop("limit", 5), **kwargs)
            return check(resp)

        cases.append((category, query, _run))

    # --- 1. 9 Indic Scripts & Indic Digits ---
    indic_script_cases = [
        ("Indic: Devanagari (Hindi)", "मासलिया, दुमका", "masalia"),
        ("Indic: Devanagari (Marathi)", "अहमदनगर", "ahamadnagar"),
        ("Indic: Gujarati", "અમદાવાદ", "ahmadabad"),
        ("Indic: Bengali", "দার্জিলিং", "darjiling"),
        ("Indic: Gurmukhi (Punjabi)", "ਅੰਮ੍ਰਿਤਸਰ", "amritsar"),
        ("Indic: Odia", "କଟକ", "cuttack"),
        ("Indic: Tamil", "மதுரை", "madurai"),
        ("Indic: Telugu", "హైదరాబాద్", "hyderabad"),
        ("Indic: Kannada", "ಬೆಂಗಳೂರು", "bengaluru"),
        ("Indic: Malayalam", "തിരുവനന്തപുരം", "thiruvananthapuram"),
    ]
    for label, q, expected_sub in indic_script_cases:
        def _mk_indic(q_val: str, exp: str):
            def _check(resp: dict[str, Any]) -> tuple[bool, str]:
                hits = resp.get("results") or []
                if not hits:
                    return False, f"no hits (latin={transliterate_indic_scripts(q_val)!r})"
                top_names = " | ".join(
                    f"{h.get('name')} ({h.get('entity_type')})" for h in hits[:3]
                )
                joined = " ".join(
                    f"{h.get('name', '')} {h.get('display_title', '')} {h.get('hierarchy', '')}"
                    for h in hits[:3]
                ).lower()
                # Accept either expected substring or phonetic equivalence in top 3
                ok = exp in joined or (exp == "cuttack" and ("katak" in joined or "cuttack" in joined)) or (
                    exp == "bengaluru" and ("bangalore" in joined or "bengaluru" in joined)
                ) or (exp == "thiruvananthapuram" and "thiruvananthapuram" in joined) or (
                    exp == "ahmadabad" and ("ahmadabad" in joined or "ahmedabad" in joined)
                ) or (exp == "ahamadnagar" and ("ahamadnagar" in joined or "ahmednagar" in joined))
                return ok, f"top={top_names}"
            return _check
        add_search_case(label, q, _mk_indic(q, expected_sub))

    # Indic digits
    def _check_indic_digits() -> tuple[bool, str]:
        p1 = parse_universal_query("८१४१४१")
        p2 = parse_universal_query("२४.२८, ८७.२५")
        ok = (
            fold_indic_digits("८१४१४१") == "814141"
            and p1.id_value == "814141"
            and p2.lat is not None
            and abs(p2.lat - 24.28) < 1e-4
            and abs((p2.lon or 0) - 87.25) < 1e-4
        )
        return ok, f"pin={p1.id_value}, coords=({p2.lat}, {p2.lon})"

    cases.append(("Indic Digits", "८१४१४१ & २४.२८, ८७.२५", _check_indic_digits))

    # --- 2. Everyday Indian Postal / Revenue Addresses & State Abbreviations ---
    address_cases = [
        ("Postal Address (Rural)", "Vill - Masaliya, PO - Masalia, PS - Masalia, Tehsil - Masalia, Dist - Dumka, Jharkhand - 814 141", "masalia"),
        ("Postal Address (Maharashtra)", "At/Post Jamkhed, Tal. Jamkhed, Dist. Ahmednagar, MH", "jamkhed"),
        ("Postal Address (GP)", "GP: Baganpara, Baksa, AS", "baganpara"),
        ("State Abbr (Space)", "Mandalgarh RJ", "mandalgarh"),
        ("State Abbr (Comma)", "Dumka, JH", "dumka"),
        ("State Abbr (Dotted)", "Jamkhed, Ahmednagar, M.H.", "jamkhed"),
        ("Alias / Rename", "Kurseong", "karsiyang"),
        ("Alias / Spelling", "Anantapur", "ananthapur"),
        ("Alias / Historical", "Orissa", "odisha"),
        ("Alias / Transliteration", "Bandipora", "bandipura"),
        ("Phonetic / Suffix", "Bhim Bujurg", "bhim"),
    ]
    for label, q, exp in address_cases:
        def _mk_addr(expected: str):
            def _check(resp: dict[str, Any]) -> tuple[bool, str]:
                top = _top_hit(resp)
                blob = f"{top.get('name', '')} {top.get('display_title', '')}".lower()
                ok = bool(top) and (expected in blob or any(
                    expected in f"{r.get('name', '')} {r.get('display_title', '')}".lower()
                    for r in (resp.get("results") or [])[:3]
                ))
                return ok, f"top={top.get('display_title') or top.get('name')} ({top.get('entity_type')})"
            return _check
        add_search_case(label, q, _mk_addr(exp))

    # Ordinal Guard
    def _check_ordinal_guard() -> tuple[bool, str]:
        r1 = search_anything("Amritsar 2", types=["tehsil"], limit=3)
        top = _top_hit(r1)
        ok = bool(top) and "2" in str(top.get("name", ""))
        return ok, f"top={top.get('name')} ({top.get('entity_type')})"

    cases.append(("Ordinal Guard", "Amritsar 2", _check_ordinal_guard))

    # --- 3. Spaced PIN Codes & Post Office Names ---
    for label, q, exp_pin in [
        ("PIN (Plain)", "110001", "110001"),
        ("PIN (Spaced)", "814 141", "814141"),
        ("PIN (Hyphen)", "110-001", "110001"),
    ]:
        def _mk_pin(pin: str):
            def _check(resp: dict[str, Any]) -> tuple[bool, str]:
                hits = resp.get("results") or []
                ok = any(h.get("entity_type") == "pincode" and str(h.get("entity_id")) == pin for h in hits[:3])
                top = _top_hit(resp)
                return ok, f"top={top.get('display_title')} ({top.get('entity_type')})"
            return _check
        add_search_case(label, q, _mk_pin(exp_pin))

    # --- 4. Coordinates, Cardinal, DDM/DMS, Swapped Lon/Lat, & Map URLs ---
    coord_cases = [
        ("Coords (Decimal)", "24.2831, 87.2514", 24.2831, 87.2514),
        ("Coords (India Lon/Lat Swap)", "87.2514, 24.2831", 24.2831, 87.2514),
        ("Coords (Cardinal Suffix)", "24.28 N, 87.25 E", 24.28, 87.25),
        ("Coords (Cardinal Prefix)", "N 24.28, E 87.25", 24.28, 87.25),
        ("Coords (Labeled lat/lon)", "lat 24.28 lon 87.25", 24.28, 87.25),
        ("Coords (WhatsApp Location)", "Location: 24.28, 87.25", 24.28, 87.25),
        ("Coords (DMS)", "24°16'48\"N 87°15'00\"E", 24.28, 87.25),
        ("Coords (DDM)", "24° 16.8' N, 87° 15.0' E", 24.28, 87.25),
        ("URL (geo URI)", "geo:24.2831,87.2514", 24.2831, 87.2514),
        ("URL (Google Maps ?q=)", "https://maps.google.com/?q=24.2831,87.2514", 24.2831, 87.2514),
        ("URL (OpenStreetMap)", "https://www.openstreetmap.org/?mlat=24.2831&mlon=87.2514#map=14/24.2831/87.2514", 24.2831, 87.2514),
    ]
    for label, q, elat, elon in coord_cases:
        def _mk_coord(q_val: str, target_lat: float, target_lon: float):
            def _run() -> tuple[bool, str]:
                p = parse_universal_query(q_val)
                ok = (
                    p.lat is not None
                    and p.lon is not None
                    and abs(p.lat - target_lat) < 0.02
                    and abs(p.lon - target_lon) < 0.02
                )
                return ok, f"lat={p.lat}, lon={p.lon}, swapped={p.swapped_lon_lat}"
            return _run
        cases.append((label, q, _mk_coord(q, elat, elon)))

    # Non-coordinate short URL guard
    def _check_short_url() -> tuple[bool, str]:
        p = parse_universal_query("https://maps.app.goo.gl/AbCdEf123456")
        resp = search_anything("https://maps.app.goo.gl/AbCdEf123456", limit=3)
        ok = (
            p.query_kind == "short_map_url"
            and bool(p.warnings)
            and len(resp.get("pipeline_matches") or []) == 0
        )
        return ok, f"kind={p.query_kind}, warnings={len(p.warnings)}, pipeline_leaks={len(resp.get('pipeline_matches') or [])}"

    cases.append(("URL Guard (Short Link)", "https://maps.app.goo.gl/AbCdEf123456", _check_short_url))

    # --- 5. OLC, DIGIPIN, & CoRE Stack Entity Handles ---
    code_cases = [
        ("OLC (Full)", "7JWVJ6F7+46"),
        ("OLC (Short + Fuzzy Locality)", "439J+26, Mandlgarh"),
        ("DIGIPIN (L10 Hyphen)", "39J-49L-L8T4"),
        ("DIGIPIN (L10 Dotted)", "39J.49LL.8T4"),
        ("DIGIPIN (Coarse L5)", "DIGIPIN:39J49"),
        ("CS-* Handle (MWS)", "CS-MWS:12_312558@7MP964CX+WJ"),
    ]
    for label, q in code_cases:
        def _check_code(resp: dict[str, Any]) -> tuple[bool, str]:
            pq = resp.get("parsed_query") or {}
            hits = resp.get("results") or []
            nearby = resp.get("nearby") or []
            ok = (pq.get("lat") is not None or pq.get("bbox") is not None) and (bool(hits) or bool(nearby))
            top = _top_hit(resp)
            return ok, f"kind={pq.get('code_kind')}, top={top.get('display_title') or top.get('name')}"
        add_search_case(label, q, _check_code)

    # --- 6. Domain IDs, Waterbodies, Facilities, & Geodesic Spatial Queries ---
    add_search_case(
        "Domain ID (SHRID2)",
        "11-01-001-00001-000001",
        lambda r: (bool(r.get("results")), f"top={_top_hit(r).get('display_title')}"),
    )
    add_search_case(
        "Domain ID (MWS)",
        "12_312558",
        lambda r: (
            any(h.get("entity_type") == "mws" for h in (r.get("results") or [])[:3]),
            f"top={_top_hit(r).get('display_title')} ({_top_hit(r).get('entity_type')})",
        ),
    )
    add_search_case(
        "Place-Anchored Facility",
        "PHC Masalia",
        lambda r: (
            any(h.get("entity_type") == "facility" for h in (r.get("results") or [])),
            f"hits={len(r.get('results') or [])}, top={_top_hit(r).get('display_title')}",
        ),
    )
    add_search_case(
        "Radial Spatial (Within km)",
        "schools within 5 km of Mandalgarh",
        lambda r: (bool(r.get("results")), f"hits={len(r.get('results') or [])}, top={_top_hit(r).get('display_title')}"),
    )
    add_search_case(
        "Spatial (Distance From)",
        "5km from Masalia",
        lambda r: (bool(r.get("results") or r.get("nearby")), f"top={_top_hit(r).get('display_title')}"),
    )

    # --- 6b. Map-View & Cross-Border Nearby Surroundings Search ---
    def _check_viewport_rampur() -> tuple[bool, str]:
        resp = search_anything(
            "Rampur",
            view_bbox=[87.10, 24.18, 87.40, 24.38],
            bias_lat=24.28,
            bias_lon=87.25,
            zoom=13,
            search_scope="auto",
            soft_scope=True,
            state="Jharkhand",
            district="Dumka",
            tehsil="Masalia",
            limit=5,
            include_nearby=False,
        )
        top = _top_hit(resp)
        dist = (top.get("match_meta") or {}).get("distance_km")
        ok = bool(top) and dist is not None and float(dist) < 35.0
        return ok, f"top={top.get('display_title')}, dist_km={dist}, in_view={(top.get('match_meta') or {}).get('in_view')}"

    cases.append(("Map-View Common Name (Rampur)", "Rampur @ Masalia view_bbox", _check_viewport_rampur))

    def _check_viewport_category() -> tuple[bool, str]:
        resp = search_anything(
            "schools",
            view_bbox=[87.10, 24.18, 87.40, 24.38],
            bias_lat=24.28,
            bias_lon=87.25,
            zoom=13,
            search_scope="auto",
            soft_scope=True,
            limit=5,
            include_nearby=False,
        )
        top = _top_hit(resp)
        ok = bool(resp.get("results")) and bool((resp.get("parsed_query") or {}).get("viewport_anchored"))
        return ok, f"hits={len(resp.get('results') or [])}, top={top.get('display_title')}"

    cases.append(("Map-View Bare Category (schools)", "schools @ Masalia view_bbox", _check_viewport_category))

    def _check_viewport_deictic() -> tuple[bool, str]:
        resp = search_anything(
            "waterbodies in map view",
            view_bbox=[87.10, 24.18, 87.40, 24.38],
            bias_lat=24.28,
            bias_lon=87.25,
            zoom=13,
            search_scope="nearby",
            soft_scope=True,
            limit=5,
            include_nearby=False,
        )
        top = _top_hit(resp)
        ok = bool(resp.get("results")) and bool((resp.get("parsed_query") or {}).get("viewport_anchored"))
        return ok, f"hits={len(resp.get('results') or [])}, top={top.get('display_title')}"

    cases.append(("Map-View Deictic (waterbodies)", "waterbodies in map view", _check_viewport_deictic))
    add_search_case(
        "Spatial (Around PIN)",
        "around 814 141",
        lambda r: (
            ((r.get("parsed_query") or {}).get("resolved_anchor") or {}).get("lat") is not None
            and bool(r.get("results") or r.get("nearby")),
            f"anchor={((r.get('parsed_query') or {}).get('resolved_anchor') or {}).get('display_title')}, hits={len(r.get('results') or [])}",
        ),
    )
    add_search_case(
        "Geodesic Directional Offset",
        "5 km north of Masalia",
        lambda r: (
            ((r.get("parsed_query") or {}).get("offset_point") or {}).get("lat") is not None
            and bool(r.get("results") or r.get("nearby")),
            f"offset=({((r.get('parsed_query') or {}).get('offset_point') or {}).get('lat')}, {((r.get('parsed_query') or {}).get('offset_point') or {}).get('lon')}), top={_top_hit(r).get('display_title')}",
        ),
    )
    add_search_case(
        "Waterbody Search (MMI Census)",
        "waterbodies near Masalia",
        lambda r: (
            any(h.get("entity_type") == "waterbody" for h in (r.get("results") or []) + (r.get("nearby") or [])),
            f"results={len(r.get('results') or [])}, nearby={len(r.get('nearby') or [])}",
        ),
        types=["waterbody"],
    )
    add_search_case(
        "Pipeline + Fuzzy Place Intent",
        "PM2.5 in Ananthapur",
        lambda r: (
            bool(r.get("pipeline_matches")) and bool(r.get("results")),
            f"pipelines={[p.get('entity_id') for p in (r.get('pipeline_matches') or [])[:2]]}, place={_top_hit(r).get('name')}",
        ),
    )

    # --- 7. Nearby API Helper, WhatsApp Bot Local Resolution, & Astra 3D Forge3D ---
    def _check_nearby_fn() -> tuple[bool, str]:
        resp = search_nearby(24.16, 87.14, radius_km=10.0, limit=5)
        hits = resp if isinstance(resp, list) else (resp.get("results") or [])
        return bool(hits), f"nearby_hits={len(hits)}, nearest={hits[0].get('display_title') if hits else None}"

    cases.append(("Geospatial Nearby", "search_nearby(24.16, 87.14, 10km)", _check_nearby_fn))

    def _check_whatsapp_bot() -> tuple[bool, str]:
        loc = resolve_user_location_message("Vill - Masaliya, Dist - Dumka, JH - 814 141")
        ok = isinstance(loc, dict) and bool(loc.get("latitude")) and bool(loc.get("longitude"))
        return ok, f"lat={loc.get('latitude') if loc else None}, lon={loc.get('longitude') if loc else None}, name={loc.get('name') if loc else None}"

    cases.append(("WhatsApp Bot Local Text", "resolve_user_location_message(postal addr)", _check_whatsapp_bot))

    def _check_forge3d() -> tuple[bool, str]:
        scene = resolve_scene(q="मासलिया, दुमका", offline=True)
        ok = (
            scene.get("state") == "jharkhand"
            and scene.get("block") == "masalia"
            and bool(scene.get("ready"))
            and bool(scene.get("utm_epsg"))
        )
        return ok, f"block={scene.get('block')}, utm={scene.get('utm_epsg')}, digipin={scene.get('digipin')}, ready={scene.get('ready')}"

    cases.append(("Astra 3D forge3d_local", "resolve_scene(q='मासलिया, दुमका', offline=True)", _check_forge3d))

    # --- 8. Live Local DRF API Checks (Search, Nearby, Dossier, Catalog, SHRUG PM2.5) ---
    def _check_drf_endpoints() -> tuple[bool, str]:
        from rest_framework.test import APIRequestFactory, force_authenticate
        from computing import api as computing_api
        from public_api import api as public_api

        factory = APIRequestFactory()
        user = SimpleNamespace(is_authenticated=True, is_staff=True)

        req_search = factory.get("/api/v2/search/", {"q": "मासलिया, दुमका", "limit": 3})
        resp_search = public_api.search_v2(req_search)
        if resp_search.status_code != 200 or not (resp_search.data.get("data") or {}).get("results"):
            return False, f"search_v2 failed: {resp_search.status_code}"

        req_near = factory.get("/api/v2/nearby/", {"near": "39J-49L-L8T4", "radius_km": 10, "limit": 3})
        resp_near = public_api.nearby_v2(req_near)
        if resp_near.status_code != 200:
            return False, f"nearby_v2 failed: {resp_near.status_code}"

        req_cat = factory.get("/api/v2/data_catalog/", {"search": "air pollution"})
        force_authenticate(req_cat, user=user)
        resp_cat = public_api.data_catalog_v2(req_cat)
        cat_ok = resp_cat.status_code == 200 and bool((resp_cat.data.get("data") or {}).get("datasets"))

        with tempfile.TemporaryDirectory(prefix="local_verify_shrug_") as tmp_out:
            with patch("utilities.pipelines.data_paths.DATA_DIR", Path(tmp_out)):
                req_pm25 = factory.post(
                    "/api/v1/generate_pm25/",
                    {
                        "q": "Kurseong",
                        "detail_level": "compact",
                        "sync_to_geoserver": False,
                        "register_layers": False,
                        "return_result": True,
                    },
                    format="json",
                )
                force_authenticate(req_pm25, user=user)
                resp_pm25 = computing_api.generate_pm25(req_pm25)
                if resp_pm25.status_code != 200:
                    return False, f"generate_pm25 failed: {resp_pm25.status_code} {resp_pm25.data}"
                res_pm25 = resp_pm25.data.get("result") or {}
                rows = res_pm25.get("rows", 0)
                sr = res_pm25.get("scope_resolution") or {}
                if rows < 1:
                    return False, f"generate_pm25 empty rows: {res_pm25}"
                return (
                    cat_ok and True,
                    f"search_v2=200, nearby_v2=200, pm25(Kurseong->Karsiyang) rows={rows}, resolved={sr.get('resolved_tehsil') or res_pm25.get('tehsil_name')}",
                )

    cases.append(("DRF Local API + SHRUG PM2.5", "search_v2 + nearby_v2 + generate_pm25(q='Kurseong')", _check_drf_endpoints))

    return cases


def run_all_checks(*, offline_strict: bool) -> int:
    with tempfile.TemporaryDirectory(prefix="corestack_local_harness_") as tmp_dir:
        _setup_django_and_paths(Path(tmp_dir))
        cm = strict_offline_socket_guard() if offline_strict else contextlib.nullcontext()
        with cm:
            cases = _build_verification_cases()
            passed = 0
            failed = 0
            total_ms = 0.0
            print(
                f"\n=== CoRE Stack Local Verification Matrix ({len(cases)} cases, "
                f"offline_strict={offline_strict}) ==="
            )
            for idx, (category, query, fn) in enumerate(cases, start=1):
                t0 = time.perf_counter()
                try:
                    ok, detail = fn()
                except Exception as exc:
                    ok = False
                    detail = f"EXCEPTION: {type(exc).__name__}: {exc}"
                dt_ms = (time.perf_counter() - t0) * 1000.0
                total_ms += dt_ms
                status = "PASS" if ok else "FAIL"
                if ok:
                    passed += 1
                else:
                    failed += 1
                print(f"[{idx:02d}/{len(cases):02d}] {status} | {dt_ms:6.1f} ms | {category:<30} | {query!r} -> {detail}")

            avg_ms = total_ms / max(len(cases), 1)
            print(
                f"\nSummary: {passed}/{len(cases)} PASSED, {failed} FAILED | "
                f"Total {total_ms/1000.0:.2f}s (avg {avg_ms:.1f} ms/case)\n"
            )
            return 0 if failed == 0 else 1


def run_interactive_repl(*, offline_strict: bool) -> int:
    with tempfile.TemporaryDirectory(prefix="corestack_local_repl_") as tmp_dir:
        _setup_django_and_paths(Path(tmp_dir))
        from utilities.fuzzy_search import search_anything
        from computing.forge3d_local.resolver import resolve_scene

        cm = strict_offline_socket_guard() if offline_strict else contextlib.nullcontext()
        with cm:
            print("\nCoRE Stack Local Interactive Search & Spatial Playground (100% offline)")
            print("Type ANY place, Hindi/Indic script, postal address, PIN, DIGIPIN, Plus Code, coords, MWS ID, or pipeline.")
            print("Commands: ':3d <query>' to inspect local 3D forge3d scene resolution, ':quit' to exit.\n")
            while True:
                try:
                    raw = input("core-stack> ").strip()
                except (EOFError, KeyboardInterrupt):
                    print("\nBye.")
                    return 0
                if not raw:
                    continue
                if raw.lower() in {":q", ":quit", "quit", "exit"}:
                    return 0
                if raw.lower().startswith(":3d "):
                    q3d = raw[4:].strip()
                    try:
                        scene = resolve_scene(q=q3d, offline=True)
                        print(json.dumps(scene, indent=2, ensure_ascii=False))
                    except Exception as exc:
                        print(f"3D resolve error: {exc}")
                    continue

                t0 = time.perf_counter()
                resp = search_anything(raw, limit=5, include_codes=True, include_nearby=True)
                dt_ms = (time.perf_counter() - t0) * 1000.0
                pq = resp.get("parsed_query") or {}
                print(f"\nParsed ({dt_ms:.1f} ms): kind={pq.get('intent') or pq.get('query_kind')} | lat={pq.get('lat')}, lon={pq.get('lon')} | swapped={pq.get('swapped_lon_lat')}")
                if pq.get("trace"):
                    print("Trace:", " -> ".join(str(s) for s in pq["trace"]))
                for i, hit in enumerate(resp.get("results") or [], start=1):
                    mm = hit.get("match_meta") or {}
                    lc = hit.get("location_codes") or {}
                    dist = f", {mm['distance_km']:.1f} km {mm.get('bearing', '')}" if mm.get("distance_km") is not None else ""
                    print(
                        f"  {i}. [{hit.get('entity_type')}] {hit.get('display_title') or hit.get('name')} "
                        f"(score={mm.get('score')}, conf={mm.get('confidence')}{dist})"
                    )
                    if lc.get("digipin") or lc.get("olc"):
                        print(f"     OLC={lc.get('olc')} | DIGIPIN={lc.get('digipin')} | Handle={lc.get('core_stack_code')}")
                if resp.get("pipeline_matches"):
                    pipes = ", ".join(p.get("entity_id", "") for p in resp["pipeline_matches"][:4])
                    print(f"  Pipelines: {pipes}")
                if resp.get("nearby"):
                    nb = ", ".join(f"{n.get('name')} ({n.get('entity_type')})" for n in resp["nearby"][:3])
                    print(f"  Nearby: {nb}")
                print()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="CoRE Stack 100% Local Fuzzy, Spatial & 3D Verification Harness")
    parser.add_argument("--all", action="store_true", help="Run the full 45+ case offline verification matrix (default).")
    parser.add_argument("--interactive", action="store_true", help="Start an interactive local search & 3D playground REPL.")
    parser.add_argument(
        "--offline-strict",
        action="store_true",
        help="Reject any non-loopback TCP connection during execution to prove zero external calls.",
    )
    args = parser.parse_args(argv)
    if args.interactive:
        return run_interactive_repl(offline_strict=args.offline_strict)
    return run_all_checks(offline_strict=args.offline_strict)


if __name__ == "__main__":
    raise SystemExit(main())
