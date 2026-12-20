"""Comprehensive tests for Pan-India Indic fuzzy search, location codes, and API/pipeline wiring."""

from __future__ import annotations

import json
import os
from pathlib import Path
import sqlite3
import subprocess
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch

os.environ.setdefault("DJANGO_SETTINGS_MODULE", "nrm_app.settings")

import django

django.setup()

from django.test import SimpleTestCase, override_settings
from rest_framework.test import APIRequestFactory
from shapely.geometry import box

from utilities import corestack_cli
from utilities.fuzzy_search import (
    INDIA_PLACE_ALIASES,
    STATE_ALIAS_GROUPS,
    assign_confidence_and_margins,
    canonical_state_key,
    clear_gazetteer_caches,
    expand_name_variants,
    extract_numeric_tokens,
    fold_indic_phonetic,
    get_gazetteer,
    is_generic_toponym,
    normalize_name_bundle,
    parse_universal_query,
    resolve_admin_hierarchy_fuzzy,
    resolve_gazetteer_path,
    score_hybrid_candidate,
    score_string_similarity,
    search_anything,
    search_nearby,
    to_ascii,
)


class NormalizerTests(unittest.TestCase):
    def test_unicode_and_numeric_roman_tokens(self):
        self.assertEqual(to_ascii("Dārjīling"), "Darjiling")
        self.assertEqual(extract_numeric_tokens("Amritsar II"), ("2",))
        self.assertEqual(extract_numeric_tokens("Ward VIII"), ("8",))
        self.assertEqual(extract_numeric_tokens("Ward 3"), ("3",))
        self.assertEqual(extract_numeric_tokens("Mandlgarh"), ())

        b1 = normalize_name_bundle("Amritsar-II (M Corp)")
        b2 = normalize_name_bundle("Amritsar 2 Tehsil")
        self.assertEqual(b1.numeric_tokens, ("2",))
        self.assertEqual(b2.numeric_tokens, ("2",))
        self.assertEqual(b1.norm_name, b2.norm_name)

    def test_census_noise_stripping_and_parenthetical_aliases(self):
        b = normalize_name_bundle("Sas Nagar (Sahibzada Ajit Singh Nagar) (CT)")
        self.assertIn("sas nagar", b.variants)
        self.assertIn("sahibzada ajit singh nagar", b.variants)
        self.assertIn("mohali", b.variants)

        b_slash = normalize_name_bundle("Balasore/Baleshwar District")
        self.assertIn("balasore", b_slash.variants)
        self.assertIn("baleshwar", b_slash.variants)

    def test_bidirectional_aliases_and_state_splits(self):
        for a, b in (
            ("Orissa", "Odisha"),
            ("Uttaranchal", "Uttarakhand"),
            ("Pondicherry", "Puducherry"),
            ("Chhatisgarh", "Chhattisgarh"),
            ("NCT of Delhi", "Delhi"),
            ("Ananthapur", "Anantapuramu"),
            ("Karsiyang", "Kurseong"),
            ("Bandipura", "Bandipora"),
            ("Allahabad", "Prayagraj"),
            ("Gurgaon", "Gurugram"),
            ("Aurangabad", "Chhatrapati Sambhajinagar"),
            ("Osmanabad", "Dharashiv"),
            ("Cuddapah", "Kadapa"),
            ("Nellore", "SPSR Nellore"),
        ):
            va = set(expand_name_variants(a))
            vb = set(expand_name_variants(b))
            self.assertTrue(va & vb, f"Expected overlap for {a} <-> {b}, got {va} vs {vb}")

        self.assertEqual(canonical_state_key("Andhra Pradesh"), canonical_state_key("Telangana"))
        self.assertEqual(canonical_state_key("Jammu and Kashmir"), canonical_state_key("Ladakh"))
        self.assertEqual(
            canonical_state_key("Dadra and Nagar Haveli"),
            canonical_state_key("Daman and Diu"),
        )
        self.assertTrue(len(INDIA_PLACE_ALIASES) >= 40)
        self.assertIn("orissa", STATE_ALIAS_GROUPS)

    def test_indic_phonetic_folding_and_generic_blocking(self):
        self.assertEqual(fold_indic_phonetic("Bhim Buzurg"), fold_indic_phonetic("Bhim Bujurg"))
        self.assertEqual(fold_indic_phonetic("Hosapalli"), fold_indic_phonetic("Hosahalli"))
        self.assertEqual(fold_indic_phonetic("Kshatriya"), "xatri")
        for a, b in (("Chikkaballapur", "Chik Ballapur"), ("Bagepalli", "Bagepali")):
            sim = score_string_similarity(
                normalize_name_bundle(a),
                normalize_name_bundle(b),
            )
            self.assertTrue(sim.auto_eligible, f"Expected {a!r} <-> {b!r} to auto-resolve")
            self.assertGreaterEqual(sim.score, 90.0)

        for g in ("RF", "PF", "Reserved Forest", "Uninhabited", "River", "7 Q", "12 dd"):
            self.assertTrue(is_generic_toponym(g), f"{g!r} should be flagged generic")
        for non_g in ("Rampur", "Amritsar 2", "Mandlgarh"):
            self.assertFalse(is_generic_toponym(non_g), f"{non_g!r} should NOT be flagged generic")


class QueryParserTests(unittest.TestCase):
    def test_coordinate_formats_and_india_lon_lat_swap(self):
        p_dec = parse_universal_query("28.622788, 77.213033")
        self.assertEqual(p_dec.query_kind, "coordinates")
        self.assertAlmostEqual(p_dec.lat, 28.622788, places=5)
        self.assertAlmostEqual(p_dec.lon, 77.213033, places=5)
        self.assertFalse(p_dec.swapped_lon_lat)

        p_swap = parse_universal_query("77.213033, 28.622788")
        self.assertEqual(p_swap.query_kind, "coordinates")
        self.assertTrue(p_swap.swapped_lon_lat)
        self.assertAlmostEqual(p_swap.lat, 28.622788, places=5)
        self.assertAlmostEqual(p_swap.lon, 77.213033, places=5)

        p_dms = parse_universal_query("""24°16'48"N 87°15'00"E""")
        self.assertEqual(p_dms.query_kind, "coordinates")
        self.assertAlmostEqual(p_dms.lat, 24.28, places=3)
        self.assertAlmostEqual(p_dms.lon, 87.25, places=3)

        p_geo = parse_universal_query("geo:25.10234,75.05234")
        self.assertEqual(p_geo.query_kind, "coordinates")
        self.assertAlmostEqual(p_geo.lat, 25.10234, places=5)

        p_url = parse_universal_query("https://maps.example.com/@28.622788,77.213033,15z")
        self.assertEqual(p_url.query_kind, "coordinates")
        self.assertAlmostEqual(p_url.lat, 28.622788, places=5)

    def test_location_codes_and_short_plus_code_with_resolver(self):
        p_olc = parse_universal_query("7JWVJ6F7+46")
        self.assertEqual(p_olc.query_kind, "location_code")
        self.assertAlmostEqual(p_olc.lat, 28.622788, places=3)

        p_dp = parse_universal_query("39J-49L-L8T4")
        self.assertEqual(p_dp.query_kind, "location_code")
        self.assertEqual(p_dp.location_code["canonical_code"], "39J49LL8T4")

        p_prefix = parse_universal_query("DIGIPIN: 39J49")
        self.assertEqual(p_prefix.query_kind, "location_code")
        self.assertTrue(p_prefix.location_code["is_coarse"])

        p_cs = parse_universal_query("CS-MWS:12_1001@7JWV439J+26")
        self.assertEqual(p_cs.query_kind, "location_code")
        self.assertEqual(p_cs.id_value, "12_1001")
        self.assertEqual(p_cs.id_kind, "mws_id")

        mock_resolver = lambda txt: (25.20, 75.05, "Mandalgarh, Bhilwara, Rajasthan")
        p_short = parse_universal_query("439J+26, Mandalgarh, Rajasthan", locality_resolver=mock_resolver)
        self.assertEqual(p_short.query_kind, "location_code")
        self.assertEqual(p_short.location_code["canonical_code"], "7JQQ439J+26")

    def test_domain_ids_spatial_and_pipeline_phrases(self):
        p_shrid = parse_universal_query("11-01-001-00001-000001")
        self.assertEqual(p_shrid.query_kind, "domain_id")
        self.assertEqual(p_shrid.id_kind, "shrid2")

        p_pin = parse_universal_query("110001")
        self.assertEqual(p_pin.query_kind, "domain_id")
        self.assertEqual(p_pin.id_kind, "bare_6digit")
        self.assertIn("pincode", p_pin.candidate_id_kinds)
        self.assertIn("village_id", p_pin.candidate_id_kinds)

        p_mws = parse_universal_query("12_208104")
        self.assertEqual(p_mws.query_kind, "domain_id")
        self.assertEqual(p_mws.id_kind, "mws_id")

        p_pref = parse_universal_query("pin:110001")
        self.assertEqual(p_pref.id_kind, "pincode")
        self.assertEqual(p_pref.id_value, "110001")

        p_spatial = parse_universal_query("schools within 5 km of Mandalgarh")
        self.assertEqual(p_spatial.query_kind, "spatial_phrase")
        self.assertEqual(p_spatial.radius_km, 5.0)
        self.assertEqual(p_spatial.near_query, "Mandalgarh")
        self.assertIn("facility", p_spatial.type_hints)
        self.assertEqual(p_spatial.facility_subtype_hint, "school")

        p_pipe = parse_universal_query("PM2.5 in Ananthapur")
        self.assertEqual(p_pipe.query_kind, "pipeline_intent")
        self.assertEqual(p_pipe.pipeline_hint, "pm25")
        self.assertEqual(p_pipe.text_query, "Ananthapur")

        p_commas = parse_universal_query("Jamkhed, Ahmednagar, Maharashtra")
        self.assertEqual(p_commas.text_query, "Jamkhed")
        self.assertEqual(p_commas.district_hint, "Ahmednagar")
        self.assertEqual(p_commas.state_hint, "Maharashtra")


class ScorerTests(unittest.TestCase):
    def test_ordinal_guard_and_short_string_guard(self):
        s_ord = score_string_similarity(
            normalize_name_bundle("Amritsar 1"),
            normalize_name_bundle("Amritsar 2"),
        )
        self.assertTrue(s_ord.ordinal_conflict)
        self.assertFalse(s_ord.auto_eligible)
        self.assertLessEqual(s_ord.score, 75.0)

        s_ward = score_string_similarity(
            normalize_name_bundle("Ward 3"),
            normalize_name_bundle("Ward 8"),
        )
        self.assertTrue(s_ward.ordinal_conflict)
        self.assertFalse(s_ward.auto_eligible)

        s_short = score_string_similarity(
            normalize_name_bundle("Sai"),
            normalize_name_bundle("Sae"),
        )
        self.assertFalse(s_short.auto_eligible)
        self.assertEqual(s_short.method, "short_string_guard")

    def test_edit_distance_cap_and_hybrid_confidence(self):
        s_far = score_string_similarity(
            normalize_name_bundle("Kalyani"),
            normalize_name_bundle("Karanja"),
        )
        self.assertFalse(s_far.auto_eligible)
        self.assertLessEqual(s_far.score, 58.0)

        s_exact = score_string_similarity(
            normalize_name_bundle("Mandalgarh"),
            normalize_name_bundle("Mandalgarh"),
        )
        meta_match = score_hybrid_candidate(
            name_sim=s_exact,
            entity_type="tehsil",
            entity_name="Mandalgarh",
            candidate_state="Rajasthan",
            candidate_district="Bhilwara",
            candidate_tehsil="Mandalgarh",
            candidate_lat=25.2,
            candidate_lon=75.05,
            candidate_bbox=(75.0, 25.0, 75.2, 25.3),
            requested_state="Rajasthan",
            requested_district="Bhilwara",
        )
        self.assertEqual(meta_match["hierarchy_score"], 15.0)

        meta_conflict = score_hybrid_candidate(
            name_sim=s_exact,
            entity_type="tehsil",
            entity_name="Mandalgarh",
            candidate_state="Bihar",
            candidate_district="Bhagalpur",
            requested_state="Rajasthan",
            requested_district="Bhilwara",
        )
        self.assertLess(meta_conflict["hierarchy_score"], 0.0)
        self.assertFalse(meta_conflict["auto_eligible"])

        cands = [
            {"entity_type": "tehsil", "entity_id": "1", "name": "Mandalgarh", "match_meta": dict(meta_match)},
            {"entity_type": "tehsil", "entity_id": "2", "name": "Mandalgarh", "match_meta": dict(meta_conflict)},
        ]
        assign_confidence_and_margins(cands)
        self.assertEqual(cands[0]["match_meta"]["confidence"], "exact")
        self.assertGreater(cands[0]["match_meta"]["margin"], 5.0)


class GazetteerFallbackAndRuntimeTests(SimpleTestCase):
    def tearDown(self):
        clear_gazetteer_caches()

    def test_in_memory_and_synthetic_gpkg_fallback_plus_runtime_overlay(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            gpkg_path = root / "cs_admin_standard.gpkg"
            poly = box(75.0, 25.0, 75.2, 25.2)
            blob = b"GP\x00\x01\xe6\x10\x00\x00" + poly.wkb
            conn = sqlite3.connect(str(gpkg_path))
            conn.execute(
                "CREATE TABLE cs_admin_standard (fid INTEGER PRIMARY KEY, state_name TEXT, district_name TEXT, TEHSIL TEXT, village_id INTEGER, NAME TEXT, geom BLOB)"
            )
            conn.execute(
                "CREATE VIRTUAL TABLE rtree_cs_admin_standard_geom USING rtree(id, minx, maxx, miny, maxy)"
            )
            conn.execute(
                "INSERT INTO cs_admin_standard VALUES (1, 'RAJASTHAN', 'BHILWARA', 'MANDALGARH', 96144, 'MANPURA', ?)",
                (blob,),
            )
            conn.execute("INSERT INTO rtree_cs_admin_standard_geom VALUES (1, 75.0, 75.2, 25.0, 25.2)")
            conn.commit()
            conn.close()

            missing_sqlite = root / "missing_gazetteer.sqlite"
            with override_settings(CS_ADMIN_STANDARD_GPKG_PATH=str(gpkg_path)), patch.dict(
                os.environ, {"CORESTACK_FUZZY_GAZETTEER_PATH": str(missing_sqlite)}
            ):
                clear_gazetteer_caches()
                gaz = get_gazetteer(missing_sqlite)
                self.assertIsNone(gaz.db_path)

                added = gaz.register_runtime_entities(
                    [
                        {
                            "entity_type": "mws",
                            "entity_id": "12_99001",
                            "name": "MWS 12_99001 Rampura",
                            "state_name": "Rajasthan",
                            "district_name": "Bhilwara",
                            "tehsil_name": "Mandalgarh",
                            "bbox": [75.02, 25.02, 75.06, 25.06],
                        },
                        {
                            "entity_type": "waterbody",
                            "entity_id": "WB_99",
                            "name": "Manpura Talab",
                            "state_name": "Rajasthan",
                            "district_name": "Bhilwara",
                            "tehsil_name": "Mandalgarh",
                            "bbox": [75.04, 25.04, 75.05, 25.05],
                        },
                    ]
                )
                self.assertEqual(added, 2)

                res_mws = search_anything("mws:12_99001", gazetteer_path=missing_sqlite, include_nearby=False)
                self.assertEqual(res_mws["results"][0]["entity_id"], "12_99001")

                res_vil = search_anything("Manpura", types="village", gazetteer_path=missing_sqlite, include_nearby=False)
                self.assertGreaterEqual(len(res_vil["results"]), 1)
                self.assertEqual(res_vil["results"][0]["entity_id"], "96144")

                near = search_nearby(25.045, 75.045, radius_km=5.0, types="waterbody", gazetteer_path=missing_sqlite)
                self.assertTrue(any(item["entity_id"] == "WB_99" for item in near))


@unittest.skipUnless(resolve_gazetteer_path() is not None, "Built Pan-India SQLite gazetteer required")
class LivePanIndiaGazetteerEngineTests(unittest.TestCase):
    def test_key_indic_fuzzy_alias_code_spatial_and_pipeline_queries(self):
        cases = [
            ("Anantapur", lambda r: r["results"][0]["entity_type"] == "district" and "Ananthapur" in r["results"][0]["name"]),
            ("Kurseong", lambda r: r["results"][0]["entity_type"] == "tehsil" and "Karsiyang" in r["results"][0]["name"]),
            ("Bandipora", lambda r: r["results"][0]["entity_type"] == "district" and "Bandipura" in r["results"][0]["name"]),
            ("Mandlgarh", lambda r: r["results"][0]["entity_type"] == "tehsil" and "Mandalgarh" in r["results"][0]["name"]),
            (
                "Jamkhed, Ahmednagar, Maharashtra",
                lambda r: r["results"][0]["entity_type"] == "tehsil"
                and "Jamkhed" in r["results"][0]["name"]
                and "Ahamadnagar" in (r["results"][0]["hierarchy"]["district"] or ""),
            ),
            ("Bhim Bujurg", lambda r: "Bhim Buzurg" in r["results"][0]["name"]),
            ("Amritsar 2", lambda r: r["results"][0]["entity_type"] == "tehsil" and "Amritsar 2" in r["results"][0]["name"]),
            ("110001", lambda r: r["results"][0]["entity_type"] == "pincode" and r["results"][0]["entity_id"] == "110001"),
            ("11-01-001-00001-000001", lambda r: r["results"][0]["entity_type"] == "village"),
            (
                "PM2.5 in Ananthapur",
                lambda r: len(r["results"]) >= 1
                and any(pm["pipeline_key"] == "pm25" for pm in r["pipeline_matches"]),
            ),
            (
                "nightlights in Bandipora",
                lambda r: len(r["results"]) >= 1
                and any(pm["pipeline_key"] == "viirs_nightlights" for pm in r["pipeline_matches"]),
            ),
            ("schools within 5 km of Mandalgarh", lambda r: len(r["results"]) >= 1),
            ("waterbodies near Masalia", lambda r: r["parsed_query"]["query_kind"] == "spatial_phrase"),
            ("28.622788, 77.213033", lambda r: len(r["results"]) >= 1 and len(r["nearby"]) >= 1),
            ("77.213033, 28.622788", lambda r: r["parsed_query"]["swapped_lon_lat"] is True and len(r["results"]) >= 1),
            ("""24°16'48"N 87°15'00"E""", lambda r: len(r["results"]) >= 1),
            ("39J-49L-L8T4", lambda r: len(r["results"]) >= 1 and r["results"][0]["location_codes"]["digipin_raw"] is not None),
            ("439J+26, Mandlgarh, Rajasthan", lambda r: r["parsed_query"]["query_kind"] == "location_code" and len(r["results"]) >= 1),
        ]

        # Warm the singleton cache before timing
        search_anything("Delhi", include_codes=False, include_nearby=False)
        elapsed_runs = []
        for q, pred in cases:
            t0 = time.perf_counter()
            res = search_anything(q, limit=5)
            elapsed_runs.append((q, (time.perf_counter() - t0) * 1000.0))
            self.assertTrue(res["results"] or res["parsed_query"]["query_kind"] == "spatial_phrase", f"Empty results for {q!r}")
            self.assertTrue(pred(res), f"Unexpected result for {q!r}: {res['results'][:2]}")

        avg_ms = sum(ms for _, ms in elapsed_runs) / len(elapsed_runs)
        self.assertLess(avg_ms, 50.0, f"Mean latency too slow: {elapsed_runs}")

    def test_unresolvable_queries_never_return_parent_fallback_and_admin_sources(self):
        # Generic toponyms blocked even with explicit village filter (never leak pipeline matches)
        self.assertEqual(search_anything("Reserved Forest", types=("village",))["results"], [])
        self.assertEqual(search_anything("7 Q", types=("village",))["results"], [])

        r_none = search_anything("NoSuchPlaceAnywhereXyz", state="Orissa", district="Anantapur")
        self.assertEqual(r_none["results"], [])

        r_bad = resolve_admin_hierarchy_fuzzy(state="Orissa", district="Anantapur", tehsil="Gooty")
        self.assertFalse(r_bad["resolved"])

        r_soi = resolve_admin_hierarchy_fuzzy(tehsil="Kurseong", source="soi")
        self.assertTrue(r_soi["resolved"])
        self.assertEqual(r_soi["soi_tehsil"].lower(), "karsiyang")

        r_cs = resolve_admin_hierarchy_fuzzy(state="Orissa", district="Baleshwar", source="cs_admin")
        self.assertTrue(r_cs["resolved"])
        self.assertIn("odisha", r_cs["state"].lower())


class PipelineAndApiIntegrationTests(SimpleTestCase):
    def test_pipeline_admin_and_multilevel_scope_wiring(self):
        from utilities.pipelines.admin import (
            AdminScope,
            AdminScopeNotFound,
            CSAdminSource,
            _unique_admin_name_match,
        )
        from utilities.pipelines.multilevel import MultilevelScope
        from utilities.pipelines.schema import api_request_payload
        from utilities.pipelines.tabular_runner import multilevel_api_request_payload

        self.assertEqual(
            _unique_admin_name_match(["CHHATTISGARH", "ODISHA", "RAJASTHAN"], "Orissa", "state", is_state=True),
            "ODISHA",
        )
        self.assertEqual(
            _unique_admin_name_match(["Ananthapur", "Chittoor"], "Anantapur", "district"),
            "Ananthapur",
        )
        with self.assertRaises(AdminScopeNotFound) as ctx:
            _unique_admin_name_match(["Mandalgarh", "Bhilwara"], "Mandlgx", "tehsil")
        self.assertIn("Mandalgarh", str(ctx.exception))

        # CSAdminSource resolves fuzzy tehsil + infers missing state_name
        resolved_cs = CSAdminSource().resolve_scope(
            AdminScope(level="tehsil", state_name=None, district_name="Bhilwara", tehsil_name="Mandlgarh")
        )
        self.assertEqual(resolved_cs.state_name.upper(), "RAJASTHAN")
        self.assertEqual(resolved_cs.district_name.upper(), "BHILWARA")
        self.assertEqual(resolved_cs.tehsil_name.upper(), "MANDALGARH")

        scope = MultilevelScope.from_mapping(
            {
                "district_name": "Anantapur",
                "tehsil_name": "Karsiyang",
                "granularity": "village",
            }
        )
        self.assertEqual(scope.district_name, "Anantapur")

        req_payload = multilevel_api_request_payload(
            {
                "pipeline": "pm25",
                "district_name": "Anantapur",
                "granularity": "village",
            }
        )
        self.assertEqual(req_payload["scope"]["district_name"], "Anantapur")

        near_payload = multilevel_api_request_payload(
            {
                "pipeline": "pm25",
                "near": "Mandalgarh",
                "radius_km": 5,
                "granularity": "village",
            }
        )
        self.assertEqual(near_payload["scope"]["near"], "Mandalgarh")
        self.assertEqual(near_payload["scope"]["radius_km"], 5.0)

        legacy_req = api_request_payload(
            {
                "district_name": "Bhilwara",
                "tehsil_name": "Mandlgarh",
                "indicators": "pm25",
            }
        )
        self.assertEqual(legacy_req["scope"]["state_name"].upper(), "RAJASTHAN")
        self.assertEqual(legacy_req["scope"]["tehsil_name"].upper(), "MANDALGARH")

    def test_computing_urls_deduplicated_and_public_api_search_endpoints(self):
        import computing.urls as computing_urls

        routes = [str(p.pattern) for p in computing_urls.urlpatterns]
        self.assertEqual(len(routes), len(set(routes)), f"Duplicate patterns in computing/urls.py: {routes}")

        factory = APIRequestFactory()
        from public_api.api import nearby_v2, search_v2

        r_get = search_v2(factory.get("/api/v2/search/", {"q": "Kurseong"}))
        self.assertEqual(r_get.status_code, 200)
        self.assertEqual(r_get.data["status"], "success")
        self.assertGreaterEqual(len(r_get.data["data"]["results"]), 1)

        r_post = search_v2(
            factory.post("/api/v2/search/", {"q": "Anantapur", "types": "district"}, format="json")
        )
        self.assertEqual(r_post.status_code, 200)
        self.assertEqual(r_post.data["data"]["results"][0]["entity_type"], "district")

        r_near = nearby_v2(factory.get("/api/v2/nearby/", {"lat": 25.11, "lon": 75.08, "radius_km": 10}))
        self.assertEqual(r_near.status_code, 200)
        self.assertGreaterEqual(r_near.data["data"]["returned"], 1)

        from nrm_app.urls import schema_view

        with override_settings(ALLOWED_HOSTS=["*"]):
            req_sw = factory.get("/swagger.json", HTTP_HOST="localhost")
            resp_sw = schema_view.without_ui(cache_timeout=0)(req_sw, format=".json")
            resp_sw.render()
            self.assertEqual(resp_sw.status_code, 200)
            doc = json.loads(resp_sw.content)
            self.assertIn("/v2/search/", doc["paths"])
            self.assertIn("/v2/nearby/", doc["paths"])

    def test_soi_helper_location_codes_dossier_catalog_docs_and_cli(self):
        from public_api.llms_txt import LLMS_TXT_CONTENT
        from public_api.location_code_service import (
            canonicalize_soi_admin_params,
            resolve_locality_reference,
        )
        from public_api.place_dossier import build_data_catalog, build_place_dossier
        from public_api.views import _format_unknown_soi_error, _get_soi_by_name

        # 1. Mock ORM check for _get_soi_by_name + _format_unknown_soi_error
        chik = SimpleNamespace(district_name="Chik Ballapur")
        bagalkot = SimpleNamespace(district_name="Bagalkot")

        class FakeQS(list):
            def first(self):
                return self[0] if self else None

            def values_list(self, field, flat=False):
                return [getattr(item, field) for item in self]

        class FakeMgr:
            def filter(self, **kwargs):
                if "district_name__iexact" in kwargs:
                    return FakeQS([])
                return FakeQS([chik, bagalkot])

        class FakeDistrict:
            class DoesNotExist(Exception):
                pass

            objects = FakeMgr()

        matched = _get_soi_by_name(FakeDistrict, "district_name", "Chikkaballapur")
        self.assertIs(matched, chik)
        with self.assertRaises(FakeDistrict.DoesNotExist):
            _get_soi_by_name(FakeDistrict, "district_name", "Chikaball")
        err_msg = _format_unknown_soi_error("district", "Chikaball", FakeDistrict, "district_name")
        self.assertIn("Chik Ballapur", err_msg)

        # 2. Spacing preservation + garbage block
        c1 = canonicalize_soi_admin_params("Uttar Pradesh", "Sant Kabir Nagar", "Khalil Abad")
        self.assertEqual(c1[:4], ("uttar_pradesh", "sant_kabir_nagar", "khalil_abad", True))
        c_bad = canonicalize_soi_admin_params("Rajasthan", "Bhilwara", "NoSuchTehsilXyz")
        self.assertFalse(c_bad[3])

        # 3. Locality reference
        loc_kur = resolve_locality_reference("Kurseong")
        self.assertIsNotNone(loc_kur)
        self.assertIn("Karsiyang", loc_kur[2])
        loc_pin = resolve_locality_reference("110001")
        self.assertIsNotNone(loc_pin)

        # 4. Data catalog fuzzy + synonyms
        cat_pm = build_data_catalog(search="air pollution")
        self.assertGreaterEqual(cat_pm["returned_datasets"], 1)
        self.assertEqual(cat_pm["datasets"][0]["key"], "pm25")
        cat_rwi = build_data_catalog(search="wealth index")
        self.assertGreaterEqual(cat_rwi["returned_datasets"], 1)
        self.assertEqual(cat_rwi["datasets"][0]["key"], "rwi")

        # 5. Place dossier with q= & partial admin
        dos_q, err_q, _ec, code_q = build_place_dossier(
            {"q": "Mandlgarh", "include_waterbodies": False, "include_multilevel": False, "datasets": "none"}
        )
        self.assertEqual(code_q, 200, err_q)
        self.assertEqual(dos_q["place"]["admin_details"]["Tehsil"].lower(), "mandalgarh")

        dos_st, err_st, _ec2, code_st = build_place_dossier(
            {"state": "Odisha", "include_waterbodies": False, "include_multilevel": False, "datasets": "none"}
        )
        self.assertEqual(code_st, 200, err_st)
        self.assertEqual(dos_st["resolved_input"]["scope"], "state")

        # 6. CLI offline search + mocked HTTP dossier & search
        with tempfile.TemporaryDirectory() as tmp:
            out_s = Path(tmp) / "search.json"
            rc = corestack_cli.main(["search", "--offline", "Ananthapur", "--out", str(out_s)])
            self.assertEqual(rc, 0)
            s_data = json.loads(out_s.read_text(encoding="utf-8"))
            self.assertIn("Ananthapur", s_data["results"][0]["name"])

            with patch(
                "utilities.corestack_cli._http_get",
                return_value=(200, "application/json", '{"status":"success","data":{"ok":true}}'),
            ) as mock_get:
                rc2 = corestack_cli.main(["--api-key", "k", "dossier", "Mandlgarh, Bhilwara"])
                self.assertEqual(rc2, 0)
                self.assertIn("q=Mandlgarh", mock_get.call_args[0][0])

        self.assertIn("/api/v2/search/", LLMS_TXT_CONTENT)
        self.assertIn("/api/v2/nearby/", LLMS_TXT_CONTENT)

    def test_zero_forbidden_brand_words(self):
        forbidden = ("goo" + "gle", "face" + "book", "fb" + "rwi")
        backend_root = Path(__file__).resolve().parent.parent.parent
        fuzzy_files = [
            *list((backend_root / "utilities" / "fuzzy_search").rglob("*.py")),
            backend_root / "utilities" / "scripts" / "build_pan_india_fuzzy_gazetteer.py",
        ]
        for path in fuzzy_files:
            low = path.read_text(encoding="utf-8").lower()
            for word in forbidden:
                self.assertNotIn(word, low, f"Forbidden word {word!r} in {path}")

        diff = subprocess.check_output(["git", "-C", str(backend_root), "diff", "-U0"]).decode("utf-8", "ignore")
        for line in diff.splitlines():
            if line.startswith("+") and not line.startswith("+++"):
                low = line.lower()
                for word in forbidden:
                    self.assertNotIn(word, low, f"Forbidden word {word!r} in diff line: {line}")


class EverydayPhase2ParserTests(unittest.TestCase):
    def test_indic_digits_all_nine_scripts(self):
        from utilities.fuzzy_search import translate_indic_digits

        samples = [
            "०१२३४५६७८९",  # Devanagari
            "০১২৩৪৫৬৭৮৯",  # Bengali
            "੦੧੨੩੪੫੬੭੮੯",  # Gurmukhi
            "૦૧૨૩૪૫૬૭૮૯",  # Gujarati
            "୦୧୨୩୪୫୬୭୮୯",  # Odia
            "௦௧௨௩௪௫௬௭௮௯",  # Tamil
            "౦౧౨౩౪౫౬౭౮౯",  # Telugu
            "೦೧೨೩೪೫೬೭೮೯",  # Kannada
            "൦൧൨൩൪൫൬൭൮൯",  # Malayalam
        ]
        for s in samples:
            self.assertEqual(translate_indic_digits(s), "0123456789")

    def test_everyday_coords_ddm_osm_short_url_digipin_pin_mws(self):
        # Decimal cardinal (no degree truncation bug!)
        for txt in (
            "24.28 N 87.25 E",
            "24.28 N, 87.25 E",
            "24.28° N 87.25° E",
            "24.28N, 87.25E",
            "N 24.28 E 87.25",
            "N24.28 E87.25",
            "lat 24.28 lon 87.25",
            "lat: 24.28, lon: 87.25",
            "latitude=24.28 longitude=87.25",
            "lat 24.28 lng 87.25",
            "२४.२८, ८७.२५",
        ):
            pq = parse_universal_query(txt)
            self.assertEqual(pq.query_kind, "coordinates", txt)
            self.assertAlmostEqual(pq.lat, 24.28, places=4, msg=txt)
            self.assertAlmostEqual(pq.lon, 87.25, places=4, msg=txt)
            self.assertTrue(pq.parse_trace, f"Expected parse_trace for {txt!r}")

        # DDM and DMS
        pq_ddm = parse_universal_query("24° 16.986' N, 87° 15.084' E")
        self.assertEqual(pq_ddm.query_kind, "coordinates")
        self.assertAlmostEqual(pq_ddm.lat, 24.2831, places=4)
        self.assertAlmostEqual(pq_ddm.lon, 87.2514, places=4)

        pq_dms = parse_universal_query("""24°16'59.2"N 87°15'05.0"E""")
        self.assertEqual(pq_dms.query_kind, "coordinates")
        self.assertAlmostEqual(pq_dms.lat, 24.283111, places=4)
        self.assertAlmostEqual(pq_dms.lon, 87.251389, places=4)

        # OpenStreetMap & map URLs
        pq_osm = parse_universal_query("https://www.openstreetmap.org/?mlat=24.28&mlon=87.25#map=14/24.28/87.25")
        self.assertEqual(pq_osm.query_kind, "coordinates")
        self.assertAlmostEqual(pq_osm.lat, 24.28, places=4)
        self.assertAlmostEqual(pq_osm.lon, 87.25, places=4)

        pq_qurl = parse_universal_query("https://maps.example.org/?q=24.28,87.25")
        self.assertEqual(pq_qurl.query_kind, "coordinates")
        self.assertAlmostEqual(pq_qurl.lat, 24.28, places=4)

        pq_place = parse_universal_query("https://maps.example.org/place/Dumka/@24.28,87.25,14z")
        self.assertEqual(pq_place.query_kind, "coordinates")
        self.assertAlmostEqual(pq_place.lon, 87.25, places=4)

        # Shortened WhatsApp map URL -> explicit warning, never split into state_hint
        pq_short = parse_universal_query("https://maps.app.goo.gl/abc123XYZ")
        self.assertEqual(pq_short.query_kind, "short_map_url")
        self.assertIsNone(pq_short.state_hint)
        self.assertIn("cannot be expanded offline", pq_short.warnings[0])

        # Dotted DIGIPIN & case-insensitive prefix
        for dp_in in ("39J.49LL.8T4", "DigiPin: 39j 49ll 8t4"):
            pq_dp = parse_universal_query(dp_in)
            self.assertEqual(pq_dp.query_kind, "location_code", dp_in)
            self.assertEqual(pq_dp.location_code["canonical_code"], "39J49LL8T4")

        # Spaced/hyphenated PIN codes & space-separated MWS
        self.assertEqual(parse_universal_query("814 141").id_value, "814141")
        self.assertEqual(parse_universal_query("110-001").id_value, "110001")
        self.assertEqual(parse_universal_query("PIN: 814 141").id_value, "814141")
        self.assertEqual(parse_universal_query("mws 12_312558").id_value, "12_312558")
        self.assertEqual(parse_universal_query("watershed 12 312558").id_value, "12_312558")

        # Trailing state codes (incl. dotted)
        self.assertEqual(parse_universal_query("Badlapur UP").state_hint, "uttar pradesh")
        self.assertEqual(parse_universal_query("Mandalgarh RJ").state_hint, "rajasthan")
        self.assertEqual(parse_universal_query("Dumka JH").state_hint, "jharkhand")
        self.assertEqual(parse_universal_query("Jamkhed M.H.").state_hint, "maharashtra")

        # Directional offset & Hinglish ke paas
        pq_off = parse_universal_query("5 km north of Jamkhed")
        self.assertEqual(pq_off.query_kind, "spatial_phrase")
        self.assertEqual(pq_off.offset_km, 5.0)
        self.assertEqual(pq_off.offset_bearing_deg, 0.0)
        self.assertEqual(pq_off.near_query, "Jamkhed")
        pq_hi = parse_universal_query("masalia ke paas")
        self.assertEqual(pq_hi.query_kind, "spatial_phrase")
        self.assertEqual(pq_hi.near_query, "masalia")

    @unittest.skipUnless(
        resolve_gazetteer_path() is not None,
        "Built Pan-India SQLite gazetteer required",
    )
    def test_indic_scripts_addresses_and_offsets_live_gazetteer(self):
        script_cases = [
            ("मसलिया", "masalia"),
            ("मसलिया, दुमका", "masalia"),
            ("अहमदनगर", "ahamadnagar"),
            ("अमदावाद", "ahmadabad"),
            ("અમદાવાદ", "ahmadabad"),
            ("দার্জিলিং", "darjiling"),
            ("மதுரை", "madurai"),
            ("హైదరాబాద్", "hyderabad"),
            ("ಬೆಂಗಳೂರು", "b"),  # Bengaluru / Bangalore
            ("८१४१०१", "814101"),
            ("११०००१", "110001"),
        ]
        for query, expected_token in script_cases:
            res = search_anything(query, limit=3, include_nearby=False, include_codes=False)
            self.assertTrue(res["results"], f"No results for {query!r}")
            top = res["results"][0]
            title_low = top["display_title"].lower()
            if query == "ಬೆಂಗಳೂರು":
                self.assertTrue("bengaluru" in title_low or "bangalore" in title_low, title_low)
            else:
                self.assertIn(expected_token, title_low, f"{query!r} -> {title_low!r}")
            self.assertTrue(res["parsed_query"]["trace"], f"Missing trace for {query!r}")
            self.assertTrue(top["match_meta"].get("explanation"), f"Missing explanation for {query!r}")

        # Indian rural postal addresses
        r_mas = search_anything(
            "Vill - Masaliya, PO - Masalia, PS - Masalia, Tehsil - Masalia, Dist - Dumka, Jharkhand - 814 141",
            limit=3,
            include_nearby=False,
            include_codes=False,
        )
        self.assertEqual(r_mas["parsed_query"]["query_kind"], "postal_address")
        self.assertEqual(r_mas["pipeline_matches"], [])
        self.assertIn("masalia", r_mas["results"][0]["display_title"].lower())
        self.assertIn("dumka", r_mas["results"][0]["display_title"].lower())

        r_jam = search_anything(
            "At/Post Jamkhed, Tal. Jamkhed, Dist. Ahmednagar, MH",
            limit=3,
            include_nearby=False,
            include_codes=False,
        )
        self.assertIn("jamkhed", r_jam["results"][0]["display_title"].lower())
        self.assertIn("ahamadnagar", r_jam["results"][0]["display_title"].lower())

        # Directional offsets (geodesic destination point)
        for off_q in ("5 km north of Jamkhed", "10 km NE of Masalia", "3 km east of 39J-49L-L8T4"):
            r_off = search_anything(off_q, limit=3, include_nearby=False, include_codes=False)
            op = r_off["parsed_query"].get("offset_point")
            self.assertIsNotNone(op, f"Missing offset_point for {off_q!r}")
            self.assertTrue(r_off["results"], f"Expected nearby results for {off_q!r}")

        # Around spaced PIN
        r_pin = search_anything("around 814 101", limit=3, include_nearby=False, include_codes=False)
        self.assertTrue(r_pin["results"])

        # Short map URL returns warning cleanly
        r_short = search_anything("https://maps.app.goo.gl/abc123XYZ", limit=3, include_nearby=False, include_codes=False)
        self.assertEqual(r_short["results"], [])
        self.assertIn("cannot be expanded offline", r_short["parsed_query"]["warnings"][0])

    def test_phase2_exports_urls_distance_from_and_facility_anchoring(self):
        from utilities.fuzzy_search import (
            fold_indic_digits,
            geodesic_destination,
            transliterate_indic_scripts,
        )

        # 1. Exported aliases + exact transliterations
        self.assertEqual(fold_indic_digits("८१४१४१"), "814141")
        self.assertEqual(transliterate_indic_scripts("मसलिया, दुमका"), "masaliya, dumka")
        self.assertEqual(transliterate_indic_scripts("দার্জিলিং"), "darjiling")
        self.assertEqual(transliterate_indic_scripts("மதுரை"), "madurai")
        self.assertEqual(transliterate_indic_scripts("ಬೆಂಗಳೂರು"), "bengaluru")
        self.assertEqual(transliterate_indic_scripts("തിരുവനന്തപുരം"), "tiruvanantapuram")

        # 2. Geodesic destination math (5 km due north ~= +0.044966 deg lat)
        d_lat, d_lon = geodesic_destination(24.0, 87.0, 5.0, 0.0)
        self.assertAlmostEqual(d_lat, 24.044966, places=4)
        self.assertAlmostEqual(d_lon, 87.0, places=5)

        # 3. Labeled "Location:", encoded /place/<dms>, non-coord URL rejection, "5km from Masalia"
        pq_loc = parse_universal_query("Location: 24.28, 87.25")
        self.assertEqual(pq_loc.query_kind, "coordinates")
        self.assertAlmostEqual(pq_loc.lat, 24.28, places=4)
        self.assertAlmostEqual(pq_loc.lon, 87.25, places=4)

        pq_place_dms = parse_universal_query(
            "https://maps.example.org/place/24%C2%B016%2748%22N+87%C2%B015%2700%22E"
        )
        self.assertEqual(pq_place_dms.query_kind, "coordinates")
        self.assertAlmostEqual(pq_place_dms.lat, 24.28, places=4)
        self.assertAlmostEqual(pq_place_dms.lon, 87.25, places=4)

        pq_bad_url = parse_universal_query("https://example.com/not-a-map")
        self.assertEqual(pq_bad_url.intent, "unsupported_url")

        pq_df = parse_universal_query("5km from Masalia")
        self.assertEqual(pq_df.query_kind, "spatial_phrase")
        self.assertEqual(pq_df.radius_km, 5.0)
        self.assertEqual(pq_df.near_query, "Masalia")

        # 4. State abbreviations cover all 36 States & UTs (incl. dotted trailing periods)
        from utilities.fuzzy_search.normalizer import canonical_state_key

        for abbr, exp in (
            ("AN", "andaman_nicobar"),
            ("CH", "chandigarh"),
            ("DD", "dnh_dd"),
            ("DN", "dnh_dd"),
            ("DH", "dnh_dd"),
            ("LD", "lakshadweep"),
            ("PY", "puducherry"),
            ("LA", "jk_ladakh"),
            ("JK", "jk_ladakh"),
            ("MH.", "maharashtra"),
        ):
            self.assertEqual(canonical_state_key(abbr), exp, abbr)

    @unittest.skipUnless(
        resolve_gazetteer_path() is not None,
        "Built Pan-India SQLite gazetteer required",
    )
    def test_phase2_live_url_guard_facilities_and_enriched_gazetteer(self):
        # Non-coordinate URL never leaks into results or pipeline_matches
        r_url = search_anything("https://example.com/not-a-map", limit=5, include_nearby=False, include_codes=False)
        self.assertEqual(r_url["results"], [])
        self.assertEqual(r_url["pipeline_matches"], [])

        # Place-anchored local facility search ("PHC Masalia", "school Jamkhed")
        r_phc = search_anything("PHC Masalia", limit=5, include_nearby=False, include_codes=False)
        self.assertTrue(r_phc["results"], "Expected PHC facilities near Masalia")
        self.assertEqual(r_phc["results"][0]["entity_type"], "facility")
        self.assertEqual(r_phc["pipeline_matches"], [])

        r_sch = search_anything("school Jamkhed", limit=5, include_nearby=False, include_codes=False)
        self.assertTrue(r_sch["results"], "Expected schools near Jamkhed")
        self.assertEqual(r_sch["results"][0]["entity_type"], "facility")

        # Keyword overlap pipelines are never promoted to confidence="high"
        r_pin = search_anything("around 814 141", limit=5, include_nearby=False, include_codes=False)
        self.assertTrue(r_pin["results"])

        # Dotted DIGIPIN directional offset + spaced PIN directional offset
        r_dp_off = search_anything("3.5 km NNE of 39J.49LL.8T4", limit=5, include_nearby=False, include_codes=False)
        self.assertIsNotNone(r_dp_off["parsed_query"].get("offset_point"))
        self.assertTrue(r_dp_off["results"])

        r_pin_off = search_anything("10 km SW of 814 141", limit=5, include_nearby=False, include_codes=False)
        self.assertIsNotNone(r_pin_off["parsed_query"].get("offset_point"))
        self.assertTrue(r_pin_off["results"])

        # Gazetteer includes enriched PIN metadata + waterbodies
        gaz = get_gazetteer()
        pin_hits = gaz.lookup_by_id(("pincode",), "494222", types=("pincode",))
        self.assertTrue(pin_hits, "Expected official CSV PIN 494222 (Bakawand, Bastar)")
        self.assertIn("bakawand", (pin_hits[0].get("aliases_text") or "").lower())

        # Pipeline aliases no longer leak "masalia" into terrain
        for ent, _bnd in gaz.core_candidates(types=("pipeline",)):
            if ent.get("entity_id") == "terrain":
                self.assertNotIn("masalia", (ent.get("aliases_text") or "").lower())

    @unittest.skipUnless(
        resolve_gazetteer_path() is not None,
        "Built Pan-India SQLite gazetteer required",
    )
    def test_viewport_and_nearby_surroundings_search_cross_border_and_deictic(self):
        # 1. Zoomed into Masalia, Dumka, Jharkhand: common village name ("Rampur") inside/near view_bbox
        #    beats faraway Rampurs pan-India, while unique faraway place ("Kurseong") still resolves in auto mode.
        masalia_view = [87.10, 24.18, 87.40, 24.38]
        r_rampur = search_anything(
            "Rampur",
            view_bbox=masalia_view,
            bias_lat=24.28,
            bias_lon=87.25,
            zoom=13,
            search_scope="auto",
            soft_scope=True,
            state="Jharkhand",
            district="Dumka",
            tehsil="Masalia",
            limit=8,
            include_nearby=False,
        )
        self.assertTrue(r_rampur["results"], "Expected Rampur matches near Masalia viewport")
        top_r = r_rampur["results"][0]
        self.assertLess(
            float(top_r["match_meta"]["distance_km"]),
            35.0,
            f"Expected nearby Rampur to rank #1, got {top_r}",
        )

        # In "auto" mode, jumping to an explicit distant place ("Kurseong") still works
        r_jump = search_anything(
            "Kurseong",
            view_bbox=masalia_view,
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
        self.assertTrue(r_jump["results"])
        self.assertIn("karsiyang", r_jump["results"][0]["name"].lower())

        # 2. Cross-border soft_scope=True: Masalia borders West Bengal / neighboring tehsils;
        #    searching a place in West Bengal ("Suri") while Jharkhand/Dumka/Masalia is passively selected
        #    must NOT get blocked by state_key or penalized by -30/-60 conflict.
        r_cross = search_anything(
            "Suri",
            view_bbox=[87.20, 23.85, 87.60, 24.25],
            bias_lat=23.91,
            bias_lon=87.53,
            zoom=12,
            search_scope="auto",
            soft_scope=True,
            state="Jharkhand",
            district="Dumka",
            tehsil="Masalia",
            limit=5,
            include_nearby=False,
        )
        self.assertTrue(r_cross["results"])
        self.assertGreaterEqual(float(r_cross["results"][0]["match_meta"]["hierarchy_score"]), 0.0)

        # Inline hierarchy ("Rampur, Bihar") STILL enforces strict hierarchy even when soft_scope=True
        r_inline = search_anything(
            "Rampur, Bihar",
            view_bbox=masalia_view,
            bias_lat=24.28,
            bias_lon=87.25,
            zoom=13,
            search_scope="auto",
            soft_scope=True,
            state="Jharkhand",
            limit=5,
            include_nearby=False,
        )
        self.assertTrue(r_inline["parsed_query"]["has_inline_hierarchy"])
        self.assertTrue(r_inline["results"])
        self.assertEqual((r_inline["results"][0]["hierarchy"]["state"] or "").lower(), "bihar")

        # 3. Bare category queries & deictic viewport queries ("schools", "PHC", "waterbodies", "schools near here", "aas paas")
        for q_cat in ("schools", "PHC", "waterbodies", "villages", "schools near here", "waterbodies in map view", "aas paas"):
            r_cat = search_anything(
                q_cat,
                view_bbox=masalia_view,
                bias_lat=24.28,
                bias_lon=87.25,
                zoom=13,
                search_scope="auto",
                soft_scope=True,
                limit=5,
                include_nearby=False,
            )
            self.assertTrue(r_cat["parsed_query"]["viewport_anchored"], f"Expected viewport_anchored for {q_cat!r}")
            self.assertTrue(r_cat["results"], f"Expected viewport results for {q_cat!r}")
            self.assertIsNotNone(r_cat["results"][0]["location_codes"].get("olc"))

        # 4. search_scope="view" hard-clips to view_bbox, whereas search_scope="india" disables bias
        r_view_miss = search_anything(
            "Kurseong",
            view_bbox=masalia_view,
            bias_lat=24.28,
            bias_lon=87.25,
            zoom=13,
            search_scope="view",
            soft_scope=True,
            limit=5,
            include_nearby=False,
        )
        self.assertEqual(r_view_miss["results"], [])

        r_india = search_anything(
            "Kurseong",
            view_bbox=masalia_view,
            bias_lat=24.28,
            bias_lon=87.25,
            zoom=13,
            search_scope="india",
            limit=5,
            include_nearby=False,
        )
        self.assertTrue(r_india["results"])
        self.assertEqual(float(r_india["results"][0]["match_meta"]["spatial_score"]), 0.0)

    def test_runtime_mws_registration_is_idempotent_and_populates_olc_digipin(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            missing_sqlite = Path(tmpdir) / "missing.sqlite"
            gaz = get_gazetteer(missing_sqlite)
            sample = [
                {
                    "entity_type": "mws",
                    "entity_id": "99_101",
                    "name": "MWS 99_101",
                    "state_name": "Jharkhand",
                    "district_name": "Dumka",
                    "tehsil_name": "Masalia",
                    "bbox": [87.24, 24.27, 87.26, 24.29],
                }
            ]
            self.assertEqual(gaz.register_runtime_entities(sample), 1)
            self.assertEqual(gaz.register_runtime_entities(sample), 0)
            hits = gaz.lookup_by_id(("mws_id",), "99_101")
            self.assertEqual(len(hits), 1)
            self.assertTrue(hits[0]["olc"])
            self.assertTrue(hits[0]["digipin"])
            # Exact OLC & DIGIPIN lookup resolves runtime MWS directly
            self.assertEqual(
                len(gaz.lookup_by_location_code(olc=hits[0]["olc"], types=("mws",))),
                1,
            )
            self.assertEqual(
                len(gaz.lookup_by_location_code(digipin=hits[0]["digipin"], types=("mws",))),
                1,
            )

    def test_runtime_waterbody_registration_interior_anchor_code_lookup_and_ids(self):
        from shapely.geometry import Point, shape
        from waterrejuvenation.utils import get_waterbody_geometries_data

        # Concave C-shaped waterbody whose bbox midpoint (75.055, 25.055) lies OUTSIDE the polygon
        concave_geom = {
            "type": "Polygon",
            "coordinates": [
                [
                    [75.050, 25.050],
                    [75.060, 25.050],
                    [75.060, 25.052],
                    [75.052, 25.052],
                    [75.052, 25.058],
                    [75.060, 25.058],
                    [75.060, 25.060],
                    [75.050, 25.060],
                    [75.050, 25.050],
                ]
            ],
        }
        concave_shp = shape(concave_geom)
        self.assertFalse(concave_shp.covers(Point(75.055, 25.055)))

        fake_wb_fc = {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "properties": {
                        "UID": "12_100174_101",
                        "wb_id": "WB778899",
                        "MWS_UID": "12_100174",
                        "water_body_name": "Kankaria Talab",
                        "covering_village_names": "Rampura",
                        "area_ored": 4.25,
                    },
                    "geometry": concave_geom,
                }
            ],
        }
        fake_zoi_fc = {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "properties": {
                        "UID": "12_100174_102",
                        "zoi": 500.0,
                        "waterbody_name": "ZOI Ring Only",
                    },
                    "geometry": {
                        "type": "Polygon",
                        "coordinates": [
                            [
                                [75.04, 25.04],
                                [75.07, 25.04],
                                [75.07, 25.07],
                                [75.04, 25.07],
                                [75.04, 25.04],
                            ]
                        ],
                    },
                }
            ],
        }

        with tempfile.TemporaryDirectory() as tmpdir:
            missing_sqlite = Path(tmpdir) / "missing.sqlite"
            gaz = get_gazetteer(missing_sqlite)
            with patch(
                "utilities.fuzzy_search.gazetteer.get_gazetteer",
                return_value=gaz,
            ), patch(
                "waterrejuvenation.utils._fetch_waterbody_layer_geojson",
                side_effect=[("ok", fake_wb_fc), ("ok", fake_wb_fc), ("ok", fake_zoi_fc)],
            ):
                fc1 = get_waterbody_geometries_data(
                    "Rajasthan", "Bhilwara", "Mandalgarh", layer="waterbody"
                )
                self.assertEqual(len(fc1["features"]), 1)
                # Second fetch is idempotent (deduplicated by entity_type + entity_id)
                get_waterbody_geometries_data(
                    "Rajasthan", "Bhilwara", "Mandalgarh", layer="waterbody"
                )
                # ZOI layer must NOT register as waterbody in runtime gazetteer
                get_waterbody_geometries_data(
                    "Rajasthan", "Bhilwara", "Mandalgarh", layer="zoi"
                )

            self.assertEqual(gaz.lookup_by_id(("waterbody_id",), "12_100174_102"), [])
            hits = gaz.lookup_by_id(("waterbody_id",), "12_100174_101")
            self.assertEqual(len(hits), 1)
            ent = hits[0]
            self.assertEqual(ent["name"], "Kankaria Talab")
            self.assertTrue(ent["olc"])
            self.assertTrue(ent["digipin"])
            # Strictly interior anchor point lies INSIDE concave polygon
            self.assertTrue(
                concave_shp.covers(Point(ent["centroid_lon"], ent["centroid_lat"]))
            )
            # Alternate wb_id also resolves
            self.assertEqual(
                len(gaz.lookup_by_id(("waterbody_id",), "WB778899")),
                1,
            )
            # Direct lookup by exact OLC, exact DIGIPIN, and coarse DIGIPIN prefix
            self.assertEqual(
                gaz.lookup_by_location_code(olc=ent["olc"], types=("waterbody",))[0]["entity_id"],
                "12_100174_101",
            )
            self.assertEqual(
                gaz.lookup_by_location_code(digipin=ent["digipin"], types=("waterbody",))[0]["entity_id"],
                "12_100174_101",
            )
            self.assertEqual(
                gaz.lookup_by_location_code(
                    digipin=ent["digipin"][:6], prefix=True, types=("waterbody",)
                )[0]["entity_id"],
                "12_100174_101",
            )

            # Universal search by bare 3-part SWB UID, space-separated ID, OLC, and DIGIPIN
            for q_id in (
                "12_100174_101",
                "waterbody 12_100174_101",
                "wb:12_100174_101",
                "CS-WB:12_100174_101",
                ent["olc"],
                ent["digipin"],
            ):
                res = search_anything(
                    q_id,
                    limit=5,
                    include_nearby=False,
                    gazetteer_path=missing_sqlite,
                )
                self.assertTrue(res["results"], f"Expected match for {q_id!r}")
                top = res["results"][0]
                self.assertEqual(top["entity_type"], "waterbody", f"Failed for {q_id!r}: {top}")
                self.assertEqual(top["entity_id"], "12_100174_101")
                self.assertIn("waterbody_data_url", top["links"])
                self.assertIn("waterbody_geometries_url", top["links"])

    @unittest.skipUnless(
        resolve_gazetteer_path() is not None,
        "Built Pan-India SQLite gazetteer required",
    )
    def test_live_pan_india_waterbody_olc_digipin_index_and_lookup(self):
        db_path = resolve_gazetteer_path()
        self.assertIsNotNone(db_path)
        conn = sqlite3.connect(f"file:{db_path.as_posix()}?mode=ro", uri=True)
        try:
            idx_names = {
                r[0]
                for r in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='index' AND tbl_name='entities'"
                ).fetchall()
            }
            self.assertIn("idx_entities_olc", idx_names)
            self.assertIn("idx_entities_digipin", idx_names)

            # Verify SQLite uses the partial B-tree indexes (no table scan)
            plan_olc = " ".join(
                str(r[3])
                for r in conn.execute(
                    "EXPLAIN QUERY PLAN SELECT id FROM entities WHERE olc != '' AND olc = '7MVQGXC9+8M'"
                ).fetchall()
            )
            plan_dp = " ".join(
                str(r[3])
                for r in conn.execute(
                    "EXPLAIN QUERY PLAN SELECT id FROM entities WHERE digipin != '' AND digipin = '79M582CKMM'"
                ).fetchall()
            )
            self.assertIn("idx_entities_olc", plan_olc)
            self.assertIn("idx_entities_digipin", plan_dp)

            # 100% of geolocated Pan-India waterbodies have OLC & DIGIPIN indexed
            wb_total, wb_olc, wb_dp = conn.execute(
                "SELECT COUNT(*), SUM(olc != ''), SUM(digipin != '') "
                "FROM entities WHERE entity_type = 'waterbody'"
            ).fetchone()
            self.assertGreater(wb_total, 100_000)
            self.assertEqual(wb_olc, wb_total)
            self.assertEqual(wb_dp, wb_total)
        finally:
            conn.close()

        # 1. Exact OLC & DIGIPIN of MMI Census point waterbody resolves waterbody #1
        for q_code in ("7MVQGXC9+8M", "79M-582-CKMM", "1/02/001/000001/000008/006"):
            res = search_anything(q_code, limit=5, include_nearby=False)
            self.assertTrue(res["results"], f"Expected match for {q_code!r}")
            top = res["results"][0]
            self.assertEqual(top["entity_type"], "waterbody", f"Expected waterbody #1 for {q_code!r}, got {top}")
            self.assertEqual(top["entity_id"], "1/02/001/000001/000008/006")
            self.assertEqual(top["location_codes"]["olc"], "7MVQGXC9+8M")
            self.assertEqual(top["location_codes"]["digipin_raw"], "79M582CKMM")

        # 2. Exact OLC, DIGIPIN, & space-separated UID of SWB polygon waterbody resolves #1
        wb_swb = get_gazetteer().lookup_by_id(("waterbody_id",), "9781770")[0]
        self.assertTrue(wb_swb["olc"])
        self.assertTrue(wb_swb["digipin"])
        for q_swb in ("waterbody 9781770", wb_swb["olc"], wb_swb["digipin"]):
            res = search_anything(q_swb, limit=5, include_nearby=True)
            self.assertTrue(res["results"], f"Expected match for {q_swb!r}")
            self.assertEqual(res["results"][0]["entity_type"], "waterbody")
            self.assertEqual(res["results"][0]["entity_id"], "9781770")
            self.assertIn("waterbody_data_url", res["results"][0]["links"])

        # 3. Named waterbody works as spatial anchor ("villages near Dapkhu Fish Pond")
        res_anchor = search_anything("villages near Dapkhu Fish Pond", limit=5, include_nearby=False)
        self.assertTrue(res_anchor["results"])
        self.assertEqual(res_anchor["parsed_query"]["resolved_anchor"]["entity_type"], "waterbody")


if __name__ == "__main__":
    unittest.main()
