"""Unit and endpoint tests for Public API v2 geocoder (/api/v2/geocode/)."""

from pathlib import Path
import sqlite3
import tempfile
from unittest.mock import patch

from django.test import TestCase, override_settings
from rest_framework.test import APIRequestFactory

from geoadmin.models import DistrictSOI, StateSOI, TehsilSOI
from public_api.api import geocode_v2
from public_api.geocoder_service import (
    GeocoderUnavailableError,
    clear_geocoder_cache,
    geocode_batch_locations,
    geocode_single_location,
)


def _build_synthetic_gazetteer(db_path: Path, *, state_id: int, dist_id: int, tehsil_active_id: int, tehsil_inactive_id: int):
    from core_geocoder.db import SCHEMA_SQL
    from core_geocoder.normalize import phonetic_key

    conn = sqlite3.connect(db_path)
    conn.executescript(SCHEMA_SQL)
    conn.executemany(
        "INSERT INTO metadata(key, value) VALUES (?, ?)",
        [
            ("gazetteer_version", "test-2026.12"),
            ("admin_hierarchy", "Survey of India (~2020)"),
            ("villages_census", "Census of India 2011"),
            ("panchayats_and_village_lgd", "LGD GP Mapping (01Apr2026)"),
            ("built_at", "2026-12-23T00:00:00Z"),
        ],
    )
    conn.execute(
        "INSERT INTO states VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        (state_id, "Rajasthan", "rajasthan", phonetic_key("rajasthan"), 8, "8", 26.5, 73.8),
    )
    conn.execute(
        "INSERT INTO districts VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (dist_id, state_id, "Bhilwara", "bhilwara", phonetic_key("bhilwara"), 92, "122", 25.35, 74.64),
    )
    conn.executemany(
        "INSERT INTO tehsils VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            (
                tehsil_active_id,
                dist_id,
                state_id,
                "Mandalgarh",
                "mandalgarh",
                phonetic_key("mandalgarh"),
                637,
                "637",
                25.2979,
                75.1859,
            ),
            (
                tehsil_inactive_id,
                dist_id,
                state_id,
                "Jahazpur",
                "jahazpur",
                phonetic_key("jahazpur"),
                638,
                "638",
                25.6200,
                75.2800,
            ),
        ],
    )
    conn.executemany(
        "INSERT INTO panchayats VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            (
                35826,
                "Barundni",
                "barundni",
                phonetic_key("barundni"),
                tehsil_active_id,
                dist_id,
                state_id,
                637,
                92,
                8,
                25.1604,
                74.9435,
                "panchayat_villages_medoid",
            ),
        ],
    )
    conn.executemany(
        """
        INSERT INTO villages (
            village_name, norm_name, alt_norm_name, phonetic_key, feature_type,
            village_census_2011_code, village_lgd_code, panchayat_lgd_code,
            tehsil_soi_id, district_soi_id, state_soi_id,
            subdistrict_lgd_code, district_lgd_code, state_lgd_code,
            subdistrict_census_2011_code, district_census_2011_code, state_census_2011_code,
            rep_lat, rep_lon, point_source, source
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [
            (
                "Barundni",
                "barundni",
                "baroondni",
                phonetic_key("barundni"),
                "village",
                "96173",
                96173,
                35826,
                tehsil_active_id,
                dist_id,
                state_id,
                637,
                92,
                8,
                "637",
                "122",
                "8",
                25.160392,
                74.94348,
                "village_polygon",
                "polygon+lgd",
            ),
            (
                "Rampur",
                "rampur",
                None,
                phonetic_key("rampur"),
                "village",
                "96174",
                96174,
                35826,
                tehsil_active_id,
                dist_id,
                state_id,
                637,
                92,
                8,
                "637",
                "122",
                "8",
                25.20,
                75.10,
                "village_polygon",
                "polygon+lgd",
            ),
            (
                "Rampur",
                "rampur",
                None,
                phonetic_key("rampur"),
                "village",
                "96200",
                96200,
                None,
                tehsil_inactive_id,
                dist_id,
                state_id,
                638,
                92,
                8,
                "638",
                "122",
                "8",
                25.63,
                75.29,
                "village_polygon",
                "polygon+lgd",
            ),
        ],
    )
    conn.execute("INSERT INTO aliases(entity_type, entity_id, alias_norm, alias_type) VALUES ('state', ?, 'rj', 'state_alias')", (state_id,))
    conn.execute("INSERT INTO villages_fts(villages_fts) VALUES('rebuild');")
    conn.execute("INSERT INTO villages_trigram_fts(villages_trigram_fts) VALUES('rebuild');")
    conn.execute("INSERT INTO panchayats_fts(panchayats_fts) VALUES('rebuild');")
    conn.execute("INSERT INTO panchayats_trigram_fts(panchayats_trigram_fts) VALUES('rebuild');")
    conn.commit()
    conn.close()


class GeocodeV2APITests(TestCase):
    def setUp(self):
        clear_geocoder_cache()
        self.tmpdir = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmpdir.cleanup)
        self.addCleanup(clear_geocoder_cache)

        self.factory = APIRequestFactory()
        self.rj = StateSOI.objects.create(state_name="Rajasthan", active_status=True)
        self.bhilwara = DistrictSOI.objects.create(
            state=self.rj, district_name="Bhilwara", active_status=True
        )
        self.mandalgarh = TehsilSOI.objects.create(
            district=self.bhilwara, tehsil_name="Mandalgarh", active_status=True
        )
        self.jahazpur = TehsilSOI.objects.create(
            district=self.bhilwara, tehsil_name="Jahazpur", active_status=False
        )

        self.db_path = Path(self.tmpdir.name) / "gazetteer.sqlite"
        _build_synthetic_gazetteer(
            self.db_path,
            state_id=self.rj.id,
            dist_id=self.bhilwara.id,
            tehsil_active_id=self.mandalgarh.id,
            tehsil_inactive_id=self.jahazpur.id,
        )

    def _get(self, params):
        req = self.factory.get("/api/v2/geocode/", params, HTTP_X_API_KEY="k")
        with (
            override_settings(CORE_GEOCODER_DB_PATH=str(self.db_path)),
            patch("utilities.auth_check_decorator.validate_api_key", return_value=(True, None)),
        ):
            return geocode_v2(req)

    def _post(self, body):
        req = self.factory.post("/api/v2/geocode/", body, format="json", HTTP_X_API_KEY="k")
        with (
            override_settings(CORE_GEOCODER_DB_PATH=str(self.db_path)),
            patch("utilities.auth_check_decorator.validate_api_key", return_value=(True, None)),
        ):
            return geocode_v2(req)

    def test_get_structured_exact_and_active_status(self):
        resp = self._get(
            {
                "state": "Rajasthan",
                "district": "Bhilwara",
                "block_or_tehsil": "Mandalgarh",
                "village": "Baroondni",
            }
        )
        self.assertEqual(resp.status_code, 200)
        self.assertEqual(resp.data["status"], "success")
        data = resp.data["data"]
        self.assertEqual(data["status"], "exact")
        self.assertEqual(len(data["candidates"]), 1)
        cand = data["candidates"][0]
        self.assertEqual(cand["codes"]["tehsil_soi_id"], self.mandalgarh.id)
        self.assertEqual(cand["codes"]["village_lgd_code"], 96173)
        self.assertEqual(cand["codes"]["panchayat_lgd_code"], 35826)
        self.assertTrue(cand["is_active"])
        self.assertAlmostEqual(cand["representative_point"]["latitude"], 25.160392, places=6)
        resp.render()
        self.assertIn(b"25.160392", resp.content)

    def test_get_free_text_frontend_search_and_ambiguous_enrichment(self):
        resp = self._get({"query": "Rampur, Bhilwara, RJ"})
        self.assertEqual(resp.status_code, 200)
        data = resp.data["data"]
        self.assertEqual(data["status"], "ambiguous")
        self.assertEqual(len(data["candidates"]), 2)
        active_by_tehsil = {c["names"]["tehsil"]: c["is_active"] for c in data["candidates"]}
        self.assertEqual(active_by_tehsil, {"Mandalgarh": True, "Jahazpur": False})

    def test_get_validation_errors(self):
        resp_empty = self._get({})
        self.assertEqual(resp_empty.status_code, 400)
        self.assertEqual(resp_empty.data["status"], "error")

        resp_bad_limit = self._get({"state": "Rajasthan", "limit": "999"})
        self.assertEqual(resp_bad_limit.status_code, 400)

    def test_get_returns_503_when_gazetteer_missing(self):
        req = self.factory.get("/api/v2/geocode/", {"state": "Rajasthan"}, HTTP_X_API_KEY="k")
        missing = str(Path(self.tmpdir.name) / "missing.sqlite")
        with (
            override_settings(CORE_GEOCODER_DB_PATH=missing),
            patch("utilities.auth_check_decorator.validate_api_key", return_value=(True, None)),
        ):
            resp = geocode_v2(req)
        self.assertEqual(resp.status_code, 503)
        self.assertEqual(resp.data["code"], "GEOCODER_UNAVAILABLE")

    def test_post_batch_geocode_and_limits(self):
        resp = self._post(
            {
                "locations": [
                    {
                        "id": "loc-1",
                        "state": "RJ",
                        "district": "Bhilwara",
                        "tehsil": "Mandalgarh",
                        "village": "Barundni",
                    },
                    {
                        "id": "loc-2",
                        "state": "Rajasthan",
                        "district": "Bhilwara",
                        "village": "Rampur",
                    },
                    {
                        "id": "loc-3",
                        "state": "Rajasthan",
                        "district": "Bhilwara",
                        "block_or_tehsil": "Jahazpur",
                    },
                ]
            }
        )
        self.assertEqual(resp.status_code, 200)
        self.assertEqual(resp.data["request"]["location_count"], 3)
        data = resp.data["data"]
        self.assertEqual(data["total"], 3)
        self.assertEqual(data["resolved"], 2)
        self.assertEqual(data["ambiguous"], 1)
        self.assertEqual(data["errors"], 0)
        self.assertTrue(data["results"][0]["candidates"][0]["is_active"])
        self.assertFalse(data["results"][2]["candidates"][0]["is_active"])

        # > 500 items rejected with 400
        resp_over = self._post({"locations": [{"state": "Rajasthan"}] * 501})
        self.assertEqual(resp_over.status_code, 400)
