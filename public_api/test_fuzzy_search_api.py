"""DRF APIRequestFactory tests for Pan-India fuzzy search, dossier, catalog, SOI, and typo-protection endpoints."""

from __future__ import annotations

import os
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

os.environ.setdefault("DJANGO_SETTINGS_MODULE", "nrm_app.settings")

import django

django.setup()

from django.test import SimpleTestCase
from django.urls import resolve
from rest_framework.test import APIRequestFactory

from public_api.api import (
    data_catalog_v2,
    generate_tehsil_data_v2,
    get_mws_geometries_v2,
    nearby_v2,
    place_dossier_v2,
    search_v2,
)
from public_api.views import _format_unknown_soi_error, _get_soi_by_name
from utilities.fuzzy_search import clear_gazetteer_caches, resolve_gazetteer_path
from waterrejuvenation.api import get_waterbodies_by_admin_and_uid_v2
from waterrejuvenation.utils import WaterbodyLayerNotFoundError


@unittest.skipUnless(
    resolve_gazetteer_path() is not None,
    "Built Pan-India SQLite gazetteer required (cs_pan_india_fuzzy_gazetteer.sqlite)",
)
class FuzzySearchApiTests(SimpleTestCase):
    def setUp(self):
        self.factory = APIRequestFactory()

    @classmethod
    def tearDownClass(cls):
        clear_gazetteer_caches()
        super().tearDownClass()

    def test_v2_search_get_post_allow_any_optional_api_key_and_v1_alias(self):
        # URL routing check for both /api/v1/search/ and /api/v2/search/
        match_v1 = resolve("/api/v1/search/")
        match_v2 = resolve("/api/v2/search/")
        self.assertIs(match_v1.func, search_v2)
        self.assertIs(match_v2.func, search_v2)

        # Unauthenticated GET /api/v2/search/ (AllowAny browser access)
        req_get = self.factory.get("/api/v2/search/", {"q": "Anantapur", "types": "district"})
        resp_get = search_v2(req_get)
        self.assertEqual(resp_get.status_code, 200)
        self.assertEqual(resp_get.data["status"], "success")
        self.assertGreaterEqual(len(resp_get.data["data"]["results"]), 1)
        self.assertIn("ananthapur", resp_get.data["data"]["results"][0]["name"].lower())

        # Unauthenticated GET /api/v1/search/ alias
        req_v1 = self.factory.get("/api/v1/search/", {"q": "Kurseong", "types": "tehsil"})
        resp_v1 = match_v1.func(req_v1)
        self.assertEqual(resp_v1.status_code, 200)
        self.assertEqual(resp_v1.data["status"], "success")
        self.assertIn("karsiyang", resp_v1.data["data"]["results"][0]["name"].lower())

        # POST /api/v2/search/ with optional X-API-Key header
        fake_user = SimpleNamespace(id=42, is_authenticated=True)
        with patch("public_api.api.validate_api_key", return_value=(True, {"id": 42})), patch(
            "django.contrib.auth.get_user_model"
        ) as mock_gum:
            mock_gum.return_value.objects.get.return_value = fake_user
            req_post = self.factory.post(
                "/api/v2/search/",
                {"q": "Bandipora", "types": "district", "limit": 5},
                format="json",
                HTTP_X_API_KEY="optional-partner-key",
            )
            resp_post = search_v2(req_post)
        self.assertEqual(resp_post.status_code, 200)
        self.assertEqual(resp_post.data["status"], "success")
        self.assertEqual(resp_post.data["data"]["results"][0]["entity_type"], "district")
        self.assertIn("bandipura", resp_post.data["data"]["results"][0]["name"].lower())

    def test_v2_nearby_get_and_post_coords_digipin_and_place_filter(self):
        # 1. GET with coordinates
        req_coords = self.factory.get(
            "/api/v2/nearby/",
            {"lat": 25.11, "lon": 75.08, "radius_km": 10, "limit": 10},
        )
        resp_coords = nearby_v2(req_coords)
        self.assertEqual(resp_coords.status_code, 200)
        self.assertEqual(resp_coords.data["status"], "success")
        self.assertGreaterEqual(resp_coords.data["data"]["returned"], 1)

        # 2. GET with DIGIPIN anchor
        req_dp = self.factory.get(
            "/api/v2/nearby/",
            {"near": "33L-2PM-2J5F", "radius_km": 10, "limit": 10},
        )
        resp_dp = nearby_v2(req_dp)
        self.assertEqual(resp_dp.status_code, 200)
        self.assertGreaterEqual(resp_dp.data["data"]["returned"], 1)

        # 3. POST with fuzzy place name anchor + optional q= filter
        req_post = self.factory.post(
            "/api/v2/nearby/",
            {"near": "Mandlgarh", "q": "Manpura", "radius_km": 20, "limit": 10},
            format="json",
        )
        resp_post = nearby_v2(req_post)
        self.assertEqual(resp_post.status_code, 200)
        self.assertEqual(resp_post.data["status"], "success")
        self.assertGreaterEqual(resp_post.data["data"]["returned"], 1)
        self.assertTrue(
            any("manpura" in r["name"].lower() for r in resp_post.data["data"]["results"]),
            resp_post.data["data"]["results"],
        )

    def test_v2_place_dossier_fuzzy_q_partial_admin_and_location_codes(self):
        # Offline patches so place_dossier runs deterministically without PostgreSQL or GeoServer
        patches = (
            patch("utilities.auth_check_decorator.validate_api_key", return_value=(True, None)),
            patch("public_api.batch_lookup.wfs_get_features", return_value=None),
            patch("public_api.batch_lookup.get_location_info_by_lat_lon", side_effect=RuntimeError("offline")),
            patch("public_api.batch_lookup.get_village_geometries_data", return_value=(False, "offline")),
            patch("waterrejuvenation.utils.get_waterbody_geometries_data", side_effect=RuntimeError("offline")),
            patch("public_api.place_dossier.excel_file_exists", return_value=(None, False)),
            patch("public_api.place_dossier.record_geography_demand"),
        )
        with patches[0], patches[1], patches[2], patches[3], patches[4], patches[5], patches[6]:
            # 1. Fuzzy place name q=
            req_q = self.factory.get(
                "/api/v2/place_dossier/",
                {"q": "Mandlgarh", "datasets": "none", "include_waterbodies": "false", "include_shrug": "false"},
                HTTP_X_API_KEY="test-key",
            )
            resp_q = place_dossier_v2(req_q)
            self.assertEqual(resp_q.status_code, 200, resp_q.data)
            self.assertEqual(resp_q.data["data"]["place"]["admin_details"]["Tehsil"].lower(), "mandalgarh")

            # 2. Partial admin scope (district=Bandipora without state)
            req_partial = self.factory.get(
                "/api/v2/place_dossier/",
                {"district": "Bandipora", "datasets": "none", "include_waterbodies": "false", "include_shrug": "false"},
                HTTP_X_API_KEY="test-key",
            )
            resp_partial = place_dossier_v2(req_partial)
            self.assertEqual(resp_partial.status_code, 200, resp_partial.data)
            self.assertEqual(resp_partial.data["data"]["resolved_input"]["scope"], "district")
            self.assertIn("bandipura", resp_partial.data["data"]["place"]["admin_details"]["District"].lower())

            # 3. DIGIPIN and OLC codes
            for code, expected_prefix in (("39J-49L-L8T4", "39J49LL8T4"), ("7JWVJ6F7+46", "39J49LL8T")):
                req_code = self.factory.get(
                    "/api/v2/place_dossier/",
                    {"q": code, "datasets": "none", "include_waterbodies": "false", "include_shrug": "false"},
                    HTTP_X_API_KEY="test-key",
                )
                resp_code = place_dossier_v2(req_code)
                self.assertEqual(resp_code.status_code, 200, f"{code}: {resp_code.data}")
                self.assertTrue(
                    resp_code.data["data"]["location_codes"]["digipin"].startswith(expected_prefix),
                    resp_code.data["data"]["location_codes"],
                )
                self.assertTrue(resp_code.data["data"]["location_codes"]["olc"].startswith("7JWVJ6F7+"))

    def test_v2_data_catalog_fuzzy_and_synonym_search(self):
        with patch("utilities.auth_check_decorator.validate_api_key", return_value=(True, None)):
            cases = [
                ("air pollution", "shrug_pm25"),
                ("nightlights", "shrug_viirs_nightlights"),
                ("wealth", "shrug_rwi"),
            ]
            for term, expected_key in cases:
                req = self.factory.get(
                    "/api/v2/data_catalog/",
                    {"search": term},
                    HTTP_X_API_KEY="test-key",
                )
                resp = data_catalog_v2(req)
                self.assertEqual(resp.status_code, 200)
                keys = [d["key"] for d in resp.data["data"]["datasets"]]
                self.assertIn(expected_key, keys, f"Missing {expected_key} for search={term!r}: {keys}")

    def test_get_soi_by_name_fuzzy_resolution_vs_ambiguous_or_garbage(self):
        chik = SimpleNamespace(district_name="Chik Ballapur")
        bagalkot = SimpleNamespace(district_name="Bagalkot")
        amr1 = SimpleNamespace(tehsil_name="Amritsar 1")
        amr2 = SimpleNamespace(tehsil_name="Amritsar 2")

        class FakeQS(list):
            def first(self):
                return self[0] if self else None

            def values_list(self, field, flat=False):
                return [getattr(item, field) for item in self]

        class FakeDistrict:
            class DoesNotExist(Exception):
                pass

            class objects:
                @staticmethod
                def filter(**kwargs):
                    if "district_name__iexact" in kwargs:
                        return FakeQS([])
                    return FakeQS([chik, bagalkot])

        class FakeTehsil:
            class DoesNotExist(Exception):
                pass

            class objects:
                @staticmethod
                def filter(**kwargs):
                    if "tehsil_name__iexact" in kwargs:
                        return FakeQS([])
                    return FakeQS([amr1, amr2])

        # High-confidence fuzzy match succeeds
        self.assertIs(_get_soi_by_name(FakeDistrict, "district_name", "Chikkaballapur"), chik)

        # Ambiguous / low-confidence / garbage raises DoesNotExist and formats ranked suggestions
        with self.assertRaises(FakeDistrict.DoesNotExist):
            _get_soi_by_name(FakeDistrict, "district_name", "Chikaball")
        err_msg = _format_unknown_soi_error("district", "Chikaball", FakeDistrict, "district_name")
        self.assertIn("Chik Ballapur", err_msg)

        with self.assertRaises(FakeDistrict.DoesNotExist):
            _get_soi_by_name(FakeDistrict, "district_name", "Xyzqwertynotaplace")

        # Ordinal ambiguity / mismatch does not cross-match
        with self.assertRaises(FakeTehsil.DoesNotExist):
            _get_soi_by_name(FakeTehsil, "tehsil_name", "Amritsar 3")

    def test_demand_queue_typo_protection_across_v2_tehsil_mws_and_waterbody(self):
        garbage_params = {
            "state": "Xyzqwertyland",
            "district": "Zzznope",
            "tehsil": "Notaplace",
        }
        near_typo_params = {
            "state": "Rajasthan",
            "district": "Bhilwara",
            "tehsil": "Mandlgx",
        }

        with patch("utilities.auth_check_decorator.validate_api_key", return_value=(True, None)), patch(
            "public_api.api.excel_file_exists", return_value=("/tmp/missing.xlsx", False)
        ), patch("public_api.api.get_mws_geometries_data", return_value=(False, "missing")), patch(
            "public_api.api.get_mws_geometry", return_value=(None, SimpleNamespace(status_code=404, data={}))
        ), patch(
            "waterrejuvenation.api._load_or_generate_merged_data",
            side_effect=WaterbodyLayerNotFoundError(["swb:surface_waterbodies_zzznope_notaplace"]),
        ), patch(
            "public_api.api.record_geography_demand"
        ) as mock_api_demand, patch(
            "public_api.location_code_service.record_geography_demand"
        ) as mock_svc_demand:
            # 1. Garbage typo -> 404 UNKNOWN_LOCATION, demand queue NOT called
            for view, path in (
                (generate_tehsil_data_v2, "/api/v2/get_tehsil_data/"),
                (get_mws_geometries_v2, "/api/v2/get_mws_geometries/"),
                (get_waterbodies_by_admin_and_uid_v2, "/api/v2/get_waterbodies_by_admin_and_uid/"),
            ):
                req = self.factory.get(path, garbage_params, HTTP_X_API_KEY="test-key")
                resp = view(req)
                self.assertEqual(resp.status_code, 404, f"{path}: {resp.data}")
                self.assertEqual(resp.data.get("code"), "UNKNOWN_LOCATION", f"{path}: {resp.data}")

            # 2. Near-typo -> 404 UNKNOWN_LOCATION WITH ranked suggestions, demand queue NOT called
            for view, path in (
                (generate_tehsil_data_v2, "/api/v2/get_tehsil_data/"),
                (get_mws_geometries_v2, "/api/v2/get_mws_geometries/"),
                (get_waterbodies_by_admin_and_uid_v2, "/api/v2/get_waterbodies_by_admin_and_uid/"),
            ):
                req = self.factory.get(path, near_typo_params, HTTP_X_API_KEY="test-key")
                resp = view(req)
                self.assertEqual(resp.status_code, 404, f"{path}: {resp.data}")
                self.assertEqual(resp.data.get("code"), "UNKNOWN_LOCATION", f"{path}: {resp.data}")
                details = resp.data.get("details") or {}
                self.assertTrue(details.get("suggestions"), f"Expected suggestions for {path}: {resp.data}")
                titles = " ".join(s.get("display_title", "") for s in details["suggestions"])
                self.assertIn("Mandalgarh", titles)

            mock_api_demand.assert_not_called()
            mock_svc_demand.assert_not_called()

    def test_v2_search_and_nearby_expose_parse_trace_and_short_url_warning(self):
        req_s = self.factory.get("/api/v2/search/", {"q": "24.28 N 87.25 E", "limit": 3})
        resp_s = search_v2(req_s)
        self.assertEqual(resp_s.status_code, 200)
        self.assertIn("trace", resp_s.data["data"]["parsed_query"])
        self.assertAlmostEqual(resp_s.data["data"]["parsed_query"]["lat"], 24.28, places=4)
        self.assertAlmostEqual(resp_s.data["data"]["parsed_query"]["lon"], 87.25, places=4)
        self.assertTrue(resp_s.data["data"]["results"][0]["match_meta"].get("explanation"))

        req_n = self.factory.get("/api/v2/nearby/", {"near": "5 km north of Jamkhed", "radius_km": 10, "limit": 5})
        resp_n = nearby_v2(req_n)
        self.assertEqual(resp_n.status_code, 200)
        self.assertIn("trace", resp_n.data["data"]["parsed_query"])
        self.assertIsNotNone(resp_n.data["data"]["parsed_query"].get("offset_point"))

        req_short = self.factory.get("/api/v2/nearby/", {"near": "https://maps.app.goo.gl/abc123XYZ"})
        resp_short = nearby_v2(req_short)
        self.assertEqual(resp_short.status_code, 400)
        self.assertEqual(resp_short.data.get("code"), "SHORT_MAP_URL_UNSUPPORTED")

    def test_local_mode_loopback_auth_and_offline_admin_fallback(self):
        from django.test import override_settings
        from computing.local_compute_helper import get_compute_mode
        from public_api.views import get_location_info_by_lat_lon
        from utilities.auth_check_decorator import check_authentication

        req_local = self.factory.get("/api/v2/place_dossier/", REMOTE_ADDR="127.0.0.1")
        with override_settings(CORESTACK_LOCAL_MODE=True):
            auth_res = check_authentication(req_local, "API_key")
            self.assertTrue(auth_res["valid"])
            self.assertEqual(auth_res["auth_method"], "local_loopback")
            self.assertEqual(get_compute_mode(SimpleNamespace(data={})), "local")
            self.assertEqual(get_compute_mode(SimpleNamespace(data={"compute": "gee"})), "gee")
            with patch("public_api.views.wfs_get_features", side_effect=RuntimeError("should not hit network")):
                loc = get_location_info_by_lat_lon(24.28, 87.25)
                self.assertIsInstance(loc, dict)
                self.assertEqual(loc["District"].lower(), "dumka")

    def test_bot_interface_text_location_and_whole_stack_app_helpers(self):
        from bot_interface.utils import check_event_type
        from community_engagement.utils import get_communities
        from dpr.tehsil_report import resolve_location
        from geoadmin.api import _filter_rows_fuzzy
        from plans.serializers import _resolve_plan_location_input

        # 1. Bot interface resolves free-text Hindi/DIGIPIN/address location offline
        pkt = {"type": "text", "data": "मसलिया, दुमका", "wa_id": "910000000000"}
        ok = check_event_type(1, pkt, "location", False, None, "hi", None)
        self.assertTrue(ok)
        self.assertEqual(pkt["type"], "location")
        self.assertIn("latitude", pkt["misc"])
        self.assertIn("masalia", pkt["misc"]["name"].lower())

        # 2. Community engagement get_communities uses block_obj in ORM filters!
        fake_state = SimpleNamespace(state_name="Maharashtra")
        fake_dist = SimpleNamespace(district_name="Ahamadnagar")
        fake_block = SimpleNamespace(block_name="Jamkhed")
        captured_filters = []

        class FakeQS:
            def distinct(self):
                return self
            def __or__(self, other):
                return self
            def __iter__(self):
                return iter([])

        def fake_filter(**kwargs):
            captured_filters.append(kwargs)
            return FakeQS()

        with patch("community_engagement.utils.State.objects.filter") as ms, patch(
            "community_engagement.utils.District.objects.filter"
        ) as md, patch("community_engagement.utils.Block.objects.filter") as mb, patch(
            "community_engagement.utils.Community.objects.filter", side_effect=fake_filter
        ):
            ms.return_value.first.return_value = fake_state
            md.return_value.first.return_value = fake_dist
            mb.return_value.first.return_value = fake_block
            get_communities("Maharashtra", "Ahamadnagar", "Jamkhed")
        self.assertTrue(any(f.get("locations__block") is fake_block for f in captured_filters), captured_filters)

        # 3. DPR resolve_location falls back to fuzzy_search when DB misses / offline
        with patch("dpr.tehsil_report.TehsilSOI.objects.select_related", side_effect=RuntimeError("db offline")):
            st, dt, bl = resolve_location("MH", "Ahmednagar", "Jamkhed")
            self.assertEqual(st.lower(), "maharashtra")
            self.assertIn("ahamadnagar", dt.lower())
            self.assertEqual(bl.lower(), "jamkhed")

        # 4. GeoAdmin fuzzy row filter
        rows = [{"district_name": "Ahamadnagar"}, {"district_name": "Pune"}]
        filtered = _filter_rows_fuzzy(rows, "district_name", "अहमदनगर")
        self.assertEqual(filtered[0]["district_name"], "Ahamadnagar")

        # 5. Plans serializer accepts universal location inputs (DIGIPIN, Hindi, coords)
        lat_dp, lon_dp = _resolve_plan_location_input("39J.49LL.8T4")
        self.assertAlmostEqual(lat_dp, 28.622793, places=4)
        self.assertAlmostEqual(lon_dp, 77.213049, places=4)
        lat_hi, lon_hi = _resolve_plan_location_input("मसलिया, दुमका")
        self.assertTrue(23.5 < lat_hi < 25.0 and 86.5 < lon_hi < 88.0)

    def test_phase2_local_first_gpkg_and_all_app_wiring(self):
        import json
        import tempfile
        from bot_interface.helper import resolve_user_location_message
        from computing import api as computing_api
        from django.test import override_settings
        from dpr import api as dpr_api
        from geoadmin import api as geoadmin_api
        from plans import api as plans_api
        from public_api.views import get_location_info_by_lat_lon
        from stats_generator import api as stats_api
        from utilities.pipelines.schema import api_request_payload

        # 1. Local-first get_location_info_by_lat_lon works with CORESTACK_LOCAL_MODE=False
        with override_settings(CORESTACK_LOCAL_MODE=False), patch(
            "public_api.views.wfs_get_features", side_effect=RuntimeError("must not call WFS")
        ):
            loc = get_location_info_by_lat_lon(24.28, 87.25)
            self.assertIsInstance(loc, dict)
            self.assertEqual(loc["District"].lower(), "dumka")

        # 2. bot_interface.helper.resolve_user_location_message handles Hindi, PIN, DIGIPIN, coords
        for msg in ("मसलिया, दुमका", "814 141", "39J.49LL.8T4", "24.28 N, 87.25 E"):
            resolved = resolve_user_location_message(msg)
            self.assertIsNotNone(resolved, msg)
            self.assertIn("latitude", resolved)
            self.assertIn("longitude", resolved)

        # 3. utilities.pipelines.schema.api_request_payload canonicalizes level="village" too
        payload = api_request_payload(
            {
                "level": "village",
                "state_name": "JH",
                "district_name": "Dumka",
                "tehsil_name": "Masaliya",
                "village_ids": ["12345"],
            }
        )
        self.assertEqual(payload["scope"]["state_name"].lower(), "jharkhand")
        self.assertEqual(payload["scope"]["tehsil_name"].lower(), "masalia")

        # 4. computing STAC endpoints canonicalize misspelled/aliased names
        from rest_framework.test import force_authenticate

        fake_user = SimpleNamespace(is_authenticated=True, is_active=True, is_staff=False, pk=1)

        def _authed(path, params=None):
            req = self.factory.get(path, params or {}, REMOTE_ADDR="127.0.0.1")
            force_authenticate(req, user=fake_user)
            return req

        with tempfile.TemporaryDirectory() as tmpdir:
            item_dir = Path(tmpdir) / computing_api._TEHSIL / "maharashtra" / "ahamadnagar" / "jamkhed"
            (item_dir / "item1").mkdir(parents=True)
            (Path(tmpdir) / computing_api._TEHSIL / "maharashtra" / "collection.json").write_text(json.dumps({"id": "mh"}))
            (Path(tmpdir) / computing_api._TEHSIL / "maharashtra" / "ahamadnagar" / "collection.json").write_text(json.dumps({"id": "ah"}))
            (item_dir / "collection.json").write_text(json.dumps({"id": "jm"}))
            (item_dir / "item1" / "item1.json").write_text(json.dumps({"id": "item1"}))
            with override_settings(CORESTACK_LOCAL_MODE=True), patch.object(computing_api, "_STAC_ROOT", tmpdir), patch.object(
                computing_api, "STACConfig", return_value=SimpleNamespace(stac_files_dir=tmpdir)
            ):
                r_cat = computing_api.get_stac_catalog(
                    _authed("/api/stac/", {"state": "MH", "district": "Ahmednagar", "block": "Jamkhed"})
                )
                self.assertEqual(r_cat.status_code, 200)
                r_st = computing_api.stac_state_collection(_authed("/stac/MH/"), "MH")
                self.assertEqual(r_st.status_code, 200)
                r_dt = computing_api.stac_district_collection(_authed("/stac/MH/Ahmednagar/"), "MH", "Ahmednagar")
                self.assertEqual(r_dt.status_code, 200)
                r_bl = computing_api.stac_block_collection(_authed("/stac/MH/Ahmednagar/Jamkhed/"), "MH", "Ahmednagar", "Jamkhed")
                self.assertEqual(r_bl.status_code, 200)
                r_it = computing_api.stac_item(_authed("/stac/item/"), "MH", "Ahmednagar", "Jamkhed", "item1")
                self.assertEqual(r_it.status_code, 200)

        # 5. stats_generator, dpr, plans, geoadmin helpers
        st_s, dt_s, bl_s = stats_api._canonicalize_stats_admin(
            SimpleNamespace(query_params={"state": "MH", "district": "Ahmednagar", "block": "Jamkhed"})
        )
        self.assertEqual(st_s, "maharashtra")
        self.assertEqual(dt_s, "ahamadnagar")
        self.assertEqual(bl_s, "jamkhed")

        st_d, dt_d, bl_d = dpr_api._canonicalize_dpr_admin(
            {"state": "JH", "district": "Dumka", "block": "Masaliya"}, slugify=True
        )
        self.assertEqual((st_d.lower(), dt_d.lower(), bl_d.lower()), ("jharkhand", "dumka", "masalia"))

        req_p = SimpleNamespace(
            data={
                "layer_name": "test_l",
                "resource_type": "pond",
                "plan_id": 1,
                "plan_name": "p1",
                "district_name": "Ahmednagar",
                "block_name": "Jamkhed",
            }
        )
        pl_out, pl_miss = plans_api._extract_payload(req_p, "resources")
        self.assertEqual(pl_miss, [])
        self.assertEqual(pl_out["district"], "ahamadnagar")
        self.assertEqual(pl_out["block"], "jamkhed")

        with patch("geoadmin.api.activated_tehsils", return_value=[{
            "state_id": 1,
            "state_name": "Maharashtra",
            "districts": [{
                "district_id": 2,
                "district_name": "Ahamadnagar",
                "blocks": [{"block_id": 3, "block_name": "Jamkhed"}],
            }],
        }]):
            r_pb = geoadmin_api.proposed_blocks(self.factory.get("/geoadmin/proposed_blocks/", {"q": "अहमदनगर"}))
            self.assertEqual(r_pb.status_code, 200)
            self.assertEqual(len(r_pb.data), 1)
            self.assertEqual(r_pb.data[0]["district"][0]["label"], "Ahamadnagar")

    def test_search_v2_viewport_scope_and_soft_scope_params(self):
        # Viewport-scoped category discovery via /api/v2/search/
        req = self.factory.get(
            "/api/v2/search/",
            {
                "q": "schools",
                "view_bbox": "87.10,24.18,87.40,24.38",
                "bias_lat": "24.28",
                "bias_lon": "87.25",
                "zoom": "13",
                "search_scope": "nearby",
                "soft_scope": "true",
                "state": "Jharkhand",
                "district": "Dumka",
                "tehsil": "Masalia",
                "limit": "5",
            },
        )
        resp = search_v2(req)
        self.assertEqual(resp.status_code, 200)
        data = resp.data["data"]
        self.assertTrue(data["parsed_query"]["viewport_anchored"])
        self.assertEqual(data["parsed_query"]["search_scope"], "nearby")
        self.assertTrue(data["parsed_query"]["soft_scope"])
        self.assertGreaterEqual(len(data["results"]), 1)

        # Strict view_bbox scope clips distant places
        req_clip = self.factory.get(
            "/api/v2/search/",
            {
                "q": "Kurseong",
                "view_bbox": "87.10,24.18,87.40,24.38",
                "zoom": "13",
                "search_scope": "view",
                "soft_scope": "true",
            },
        )
        resp_clip = search_v2(req_clip)
        self.assertEqual(resp_clip.status_code, 200)
        self.assertEqual(resp_clip.data["data"]["results"], [])


if __name__ == "__main__":
    unittest.main()
