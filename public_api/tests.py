"""Tests for public API v2 get_mws_data: Open-Meteo fortnight format and units."""

import json
import re
from datetime import timedelta
from unittest.mock import MagicMock, patch

from django.test import SimpleTestCase, TestCase
from django.urls import reverse
from django.utils import timezone
from rest_framework import status
from rest_framework.test import APIClient

from geoadmin.models import DistrictSOI, StateSOI, TehsilSOI, UserAPIKey
from users.models import User
from utilities.openmeteo_format import (
    fortnight_structure_from_mws,
    legacy_hourly_to_fortnight_inner_block,
    success_envelope,
)

EXPECTED_FORTNIGHT_UNITS = {
    "time": "iso8601",
    "time_step": "14_days",
    "et": "mm",
    "runoff": "mm",
    "precipitation": "mm",
}

FORTNIGHT_METRIC_KEYS = ("et", "runoff", "precipitation")
ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _sample_mws_timeseries():
    return {
        "mws_id": "12_208104",
        "time_series": [
            {
                "date": "2024-01-01",
                "et": 2.555,
                "runoff": 1.333,
                "precipitation": 10.219,
            },
            {
                "date": "2024-01-15",
                "et": 3.14159,
                "runoff": 0.8,
                "precipitation": 5.4,
            },
        ],
    }


def _assert_fortnight_inner_block(testcase, data):
    """Validate Open-Meteo-style MWS fortnight block: keys, units, alignment, types."""
    testcase.assertIsInstance(data, dict)
    testcase.assertEqual(
        set(data.keys()),
        {"metadata", "fortnight", "fortnight_units"},
    )
    testcase.assertNotIn("time_series", data)
    testcase.assertNotIn("hourly", data)
    testcase.assertNotIn("hourly_units", data)

    metadata = data["metadata"]
    testcase.assertIsInstance(metadata, dict)
    testcase.assertIn("mws_id", metadata)
    testcase.assertIsInstance(metadata["mws_id"], str)

    fortnight = data["fortnight"]
    units = data["fortnight_units"]
    testcase.assertIsInstance(fortnight, dict)
    testcase.assertIsInstance(units, dict)

    testcase.assertEqual(units, EXPECTED_FORTNIGHT_UNITS)
    testcase.assertEqual(
        set(fortnight.keys()),
        {"time", *FORTNIGHT_METRIC_KEYS},
    )

    times = fortnight["time"]
    testcase.assertIsInstance(times, list)
    testcase.assertGreater(len(times), 0)
    for t in times:
        testcase.assertIsInstance(t, str)
        testcase.assertRegex(t, ISO_DATE_RE)

    n = len(times)
    for metric in FORTNIGHT_METRIC_KEYS:
        series = fortnight[metric]
        testcase.assertIsInstance(series, list)
        testcase.assertEqual(
            len(series),
            n,
            msg=f"{metric} length must match time ({n})",
        )
        for value in series:
            testcase.assertTrue(
                value is None or isinstance(value, (int, float)),
                msg=f"{metric} values must be numeric or null, got {type(value)}",
            )
            if isinstance(value, float):
                # round_floats(..., precision=2)
                testcase.assertEqual(value, round(value, 2))


class FortnightStructureFromMwsTests(SimpleTestCase):
    def test_units_and_aligned_arrays(self):
        payload = fortnight_structure_from_mws(_sample_mws_timeseries())
        _assert_fortnight_inner_block(self, payload)
        self.assertEqual(payload["metadata"]["mws_id"], "12_208104")
        self.assertEqual(payload["fortnight"]["time"], ["2024-01-01", "2024-01-15"])
        self.assertEqual(payload["fortnight"]["et"], [2.56, 3.14])
        self.assertEqual(payload["fortnight"]["runoff"], [1.33, 0.8])
        self.assertEqual(payload["fortnight"]["precipitation"], [10.22, 5.4])

    def test_sanitizes_empty_strings_and_drops_trailing_empty_fortnights(self):
        payload = fortnight_structure_from_mws(
            {
                "mws_id": "12_208104",
                "time_series": [
                    {"date": "2024-07-01", "et": 3.5, "runoff": 0.0, "precipitation": 0.0},
                    {"date": "2024-07-16", "et": 4.0, "runoff": "", "precipitation": None},
                    {"date": "2024-08-01", "et": None, "runoff": "", "precipitation": None},
                ],
            }
        )
        _assert_fortnight_inner_block(self, payload)
        self.assertEqual(payload["fortnight"]["time"], ["2024-07-01", "2024-07-16"])
        self.assertEqual(payload["fortnight"]["et"], [3.5, 4.0])
        self.assertEqual(payload["fortnight"]["runoff"], [0.0, None])
        self.assertEqual(payload["fortnight"]["precipitation"], [0.0, None])

        # Cached Mongo payload with "" and trailing all-null period is cleaned too
        cleaned = legacy_hourly_to_fortnight_inner_block(
            {
                "metadata": {"mws_id": "12_208104"},
                "fortnight": {
                    "time": ["2024-07-01", "2024-07-16"],
                    "et": [3.5, ""],
                    "runoff": [0.0, ""],
                    "precipitation": [12.0, ""],
                },
                "fortnight_units": dict(EXPECTED_FORTNIGHT_UNITS),
            }
        )
        self.assertEqual(cleaned["fortnight"]["time"], ["2024-07-01"])
        self.assertEqual(cleaned["fortnight"]["et"], [3.5])

    def test_success_envelope_json_formatting(self):
        inner = fortnight_structure_from_mws(_sample_mws_timeseries())
        envelope = success_envelope(inner)

        self.assertEqual(set(envelope.keys()), {"status", "error_message", "data"})
        self.assertEqual(envelope["status"], "success")
        self.assertIsNone(envelope["error_message"])
        _assert_fortnight_inner_block(self, envelope["data"])

        # Must serialize cleanly as JSON (no NaN/Infinity, native types only).
        encoded = json.dumps(envelope)
        decoded = json.loads(encoded)
        self.assertEqual(decoded["status"], "success")
        _assert_fortnight_inner_block(self, decoded["data"])

    def test_empty_time_series_keeps_units(self):
        payload = fortnight_structure_from_mws({"mws_id": "1_2", "time_series": []})
        self.assertEqual(payload["fortnight"]["time"], [])
        self.assertEqual(payload["fortnight_units"], EXPECTED_FORTNIGHT_UNITS)
        for metric in FORTNIGHT_METRIC_KEYS:
            self.assertEqual(payload["fortnight"][metric], [])

    def test_legacy_hourly_keys_migrate_to_fortnight(self):
        legacy = {
            "metadata": {"mws_id": "12_208104"},
            "hourly": {
                "time": ["2024-01-01"],
                "et": [1.0],
                "runoff": [2.0],
                "precipitation": [3.0],
            },
            "hourly_units": dict(EXPECTED_FORTNIGHT_UNITS),
        }
        migrated = legacy_hourly_to_fortnight_inner_block(legacy)
        self.assertIn("fortnight", migrated)
        self.assertIn("fortnight_units", migrated)
        self.assertNotIn("hourly", migrated)
        self.assertNotIn("hourly_units", migrated)
        self.assertEqual(migrated["fortnight_units"], EXPECTED_FORTNIGHT_UNITS)


class GetMwsDataV2ApiTests(TestCase):
    def setUp(self):
        self.client = APIClient()
        self.user = User.objects.create_user(
            username="mws_v2_tester",
            email="mws_v2_tester@example.com",
            password="password123",
        )
        self.api_key_obj, self.api_key = UserAPIKey.objects.create_key(
            user=self.user,
            name="mws-v2-test-key",
            expires_at=timezone.now() + timedelta(days=30),
        )
        self.api_key_obj.api_key = self.api_key
        self.api_key_obj.save()
        self.url = reverse("get-mws-data-v2")
        self.query = {
            "state": "Uttar Pradesh",
            "district": "Jaunpur",
            "tehsil": "Badlapur",
            "mws_id": "12_208104",
        }

    def _get(self, *, with_key=True, extra_query=None, **kwargs):
        params = dict(self.query)
        if extra_query:
            params.update(extra_query)
        headers = {}
        if with_key:
            headers["HTTP_X_API_KEY"] = self.api_key
        return self.client.get(self.url, params, **headers, **kwargs)

    def test_missing_api_key_returns_401(self):
        response = self._get(with_key=False)
        self.assertEqual(response.status_code, status.HTTP_401_UNAUTHORIZED)

    def test_missing_params_returns_400_error_envelope(self):
        response = self.client.get(
            self.url,
            {"state": "Uttar Pradesh"},
            HTTP_X_API_KEY=self.api_key,
        )
        self.assertEqual(response.status_code, status.HTTP_400_BAD_REQUEST)
        body = response.json()
        self.assertEqual(body["status"], "error")
        self.assertIn("error_message", body)
        self.assertIsInstance(body["error_message"], str)

    @patch("public_api.api._save_mws_v2_to_mongo")
    @patch("public_api.api._load_mws_v2_from_mongo", return_value=None)
    @patch("public_api.api.get_mws_time_series_data")
    def test_success_validates_units_and_json_format(
        self, mock_get_mws, _mock_load, mock_save
    ):
        mock_get_mws.return_value = _sample_mws_timeseries()

        response = self._get()
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(response["Content-Type"].split(";")[0], "application/json")

        body = response.json()
        self.assertEqual(
            set(body.keys()), {"status", "error_message", "request", "data"}
        )
        self.assertEqual(body["status"], "success")
        self.assertIsNone(body["error_message"])
        self.assertEqual(body["request"], self.query)
        _assert_fortnight_inner_block(self, body["data"])

        # Round-trip JSON encoding of the live response body.
        reloaded = json.loads(json.dumps(body))
        _assert_fortnight_inner_block(self, reloaded["data"])

        mock_save.assert_called_once()
        saved_payload = mock_save.call_args[0][4]
        _assert_fortnight_inner_block(self, saved_payload)

    @patch("public_api.api._save_mws_v2_to_mongo")
    @patch("public_api.api._load_mws_v2_from_mongo")
    @patch("public_api.api.get_mws_time_series_data")
    def test_cached_legacy_hourly_is_exposed_as_fortnight(
        self, mock_get_mws, mock_load, mock_save
    ):
        mock_load.return_value = {
            "metadata": {"mws_id": "12_208104"},
            "hourly": {
                "time": ["2024-01-01", "2024-01-15"],
                "et": [2.5, 3.1],
                "runoff": [1.3, 0.8],
                "precipitation": [10.2, 5.4],
            },
            "hourly_units": dict(EXPECTED_FORTNIGHT_UNITS),
        }

        response = self._get()
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        body = response.json()
        _assert_fortnight_inner_block(self, body["data"])
        mock_get_mws.assert_not_called()
        mock_save.assert_not_called()

    @patch("public_api.api._save_mws_v2_to_mongo")
    @patch("public_api.api._load_mws_v2_from_mongo", return_value=None)
    @patch("public_api.api.get_mws_time_series_data", return_value=None)
    def test_not_found_error_envelope(self, *_mocks):
        response = self._get()
        self.assertEqual(response.status_code, status.HTTP_404_NOT_FOUND)
        body = response.json()
        self.assertEqual(body["status"], "error")
        self.assertEqual(body["error_message"], "Data not found for the given mws_id")

    @patch("public_api.api._save_mws_v2_to_mongo")
    @patch("public_api.api._load_mws_v2_from_mongo", return_value=None)
    @patch("public_api.api.get_mws_time_series_data")
    def test_fields_filter_keeps_requested_metrics_and_caches_full_payload(
        self, mock_get_mws, _mock_load, mock_save
    ):
        mock_get_mws.return_value = _sample_mws_timeseries()

        response = self._get(extra_query={"fields": "et,precipitation"})
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        body = response.json()
        self.assertEqual(body["status"], "success")
        data = body["data"]
        self.assertEqual(data["metadata"]["mws_id"], "12_208104")
        self.assertEqual(
            set(data["fortnight"].keys()), {"time", "et", "precipitation"}
        )
        self.assertNotIn("runoff", data["fortnight"])
        self.assertEqual(
            set(data["fortnight_units"].keys()),
            {"time", "time_step", "et", "precipitation"},
        )
        # Full unfiltered payload must still be stored in Mongo cache.
        mock_save.assert_called_once()
        saved_payload = mock_save.call_args[0][4]
        self.assertEqual(
            set(saved_payload["fortnight"].keys()),
            {"time", "et", "runoff", "precipitation"},
        )

    @patch("public_api.api._save_mws_v2_to_mongo")
    @patch("public_api.api._load_mws_v2_from_mongo")
    @patch("public_api.api.get_mws_time_series_data")
    def test_fields_filter_applies_on_cache_hit(
        self, mock_get_mws, mock_load, mock_save
    ):
        mock_load.return_value = {
            "metadata": {"mws_id": "12_208104"},
            "fortnight": {
                "time": ["2024-01-01", "2024-01-15"],
                "et": [2.5, 3.1],
                "runoff": [1.3, 0.8],
                "precipitation": [10.2, 5.4],
            },
            "fortnight_units": dict(EXPECTED_FORTNIGHT_UNITS),
        }

        response = self._get(extra_query={"fields": "runoff"})
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        data = response.json()["data"]
        self.assertEqual(set(data["fortnight"].keys()), {"time", "runoff"})
        self.assertEqual(
            set(data["fortnight_units"].keys()), {"time", "time_step", "runoff"}
        )
        mock_get_mws.assert_not_called()
        mock_save.assert_not_called()

    @patch("public_api.api._load_mws_v2_from_mongo")
    @patch("public_api.api.get_mws_time_series_data")
    def test_unknown_field_returns_400_with_valid_names(
        self, mock_get_mws, mock_load
    ):
        response = self._get(extra_query={"fields": "et,not_a_real_metric"})
        self.assertEqual(response.status_code, status.HTTP_400_BAD_REQUEST)
        body = response.json()
        self.assertEqual(body["status"], "error")
        self.assertIn("not_a_real_metric", body["error_message"])
        for valid in ("et", "runoff", "precipitation"):
            self.assertIn(valid, body["error_message"])
        mock_load.assert_not_called()
        mock_get_mws.assert_not_called()


class GetMwsDataMultiWordGeoLookupTests(TestCase):
    """End-to-end SOI lookup tests for get_mws_data (v1 and v2) with multi-word names."""

    def setUp(self):
        self.client = APIClient()
        self.user = User.objects.create_user(
            username="mws_geo_tester",
            email="mws_geo_tester@example.com",
            password="password123",
        )
        self.api_key_obj, self.api_key = UserAPIKey.objects.create_key(
            user=self.user,
            name="mws-geo-test-key",
            expires_at=timezone.now() + timedelta(days=30),
        )
        self.api_key_obj.api_key = self.api_key
        self.api_key_obj.save()

        self.url_v2 = reverse("get-mws-data-v2")
        self.url_v1 = reverse("get-mws-data")

        self.karnataka = StateSOI.objects.create(state_name="Karnataka")
        self.chik_ballapur = DistrictSOI.objects.create(
            state=self.karnataka, district_name="Chik Ballapur"
        )
        self.bagepalli = TehsilSOI.objects.create(
            district=self.chik_ballapur, tehsil_name="Bagepalli"
        )

        # Multi-word state, district, and tehsil all at once.
        self.uttar_pradesh = StateSOI.objects.create(state_name="Uttar Pradesh")
        self.sant_kabir_nagar = DistrictSOI.objects.create(
            state=self.uttar_pradesh, district_name="Sant Kabir Nagar"
        )
        self.khalil_abad = TehsilSOI.objects.create(
            district=self.sant_kabir_nagar, tehsil_name="Khalil Abad"
        )

    @staticmethod
    def _mock_geoserver_response():
        resp = MagicMock()
        resp.raise_for_status.return_value = None
        resp.json.return_value = {
            "features": [
                {
                    "properties": {
                        "2024-01-01": json.dumps(
                            {"ET": 2.555, "RunOff": 1.333, "Precipitation": 10.219}
                        ),
                        "2024-01-15": json.dumps(
                            {"ET": 3.14159, "RunOff": 0.8, "Precipitation": 5.4}
                        ),
                    }
                }
            ]
        }
        return resp

    @patch("public_api.api._save_mws_v2_to_mongo")
    @patch("public_api.api._load_mws_v2_from_mongo", return_value=None)
    @patch("public_api.views.requests.get")
    def test_two_word_district_succeeds_v2(
        self, mock_requests_get, _mock_load, _mock_save
    ):
        mock_requests_get.return_value = self._mock_geoserver_response()

        response = self.client.get(
            self.url_v2,
            {
                "state": "Karnataka",
                "district": "Chik Ballapur",
                "tehsil": "Bagepalli",
                "mws_id": "12_208104",
            },
            HTTP_X_API_KEY=self.api_key,
        )

        self.assertEqual(response.status_code, status.HTTP_200_OK)
        body = response.json()
        self.assertEqual(body["status"], "success")
        _assert_fortnight_inner_block(self, body["data"])
        self.assertEqual(
            mock_requests_get.call_args.kwargs["params"]["typeName"],
            "mws_layers:deltaG_fortnight_chik_ballapur_bagepalli",
        )

    @patch("public_api.api._save_mws_v2_to_mongo")
    @patch("public_api.api._load_mws_v2_from_mongo", return_value=None)
    @patch("public_api.views.requests.get")
    def test_multi_word_state_district_and_tehsil_succeed_v2(
        self, mock_requests_get, _mock_load, _mock_save
    ):
        mock_requests_get.return_value = self._mock_geoserver_response()

        response = self.client.get(
            self.url_v2,
            {
                "state": "Uttar Pradesh",
                "district": "Sant Kabir Nagar",
                "tehsil": "Khalil Abad",
                "mws_id": "12_208104",
            },
            HTTP_X_API_KEY=self.api_key,
        )

        self.assertEqual(response.status_code, status.HTTP_200_OK)
        body = response.json()
        self.assertEqual(body["status"], "success")
        _assert_fortnight_inner_block(self, body["data"])
        self.assertEqual(
            mock_requests_get.call_args.kwargs["params"]["typeName"],
            "mws_layers:deltaG_fortnight_sant_kabir_nagar_khalil_abad",
        )

    @patch("public_api.api._save_mws_v2_to_mongo")
    @patch("public_api.api._load_mws_v2_from_mongo", return_value=None)
    @patch("public_api.views.requests.get")
    def test_unknown_district_returns_clean_404_with_accepted_name(
        self, mock_requests_get, *_mocks
    ):
        mock_requests_get.return_value = self._mock_geoserver_response()

        # High-confidence Indic phonetic/spelling variant auto-resolves
        fuzzy_resp = self.client.get(
            self.url_v2,
            {
                "state": "Karnataka",
                "district": "Chikkaballapur",
                "tehsil": "Bagepalli",
                "mws_id": "12_208104",
            },
            HTTP_X_API_KEY=self.api_key,
        )
        self.assertEqual(fuzzy_resp.status_code, status.HTTP_200_OK)

        # Low-confidence/unrecognized district still returns clean 404 + ranked suggestion
        response = self.client.get(
            self.url_v2,
            {
                "state": "Karnataka",
                "district": "Chik Blpr",
                "tehsil": "Bagepalli",
                "mws_id": "12_208104",
            },
            HTTP_X_API_KEY=self.api_key,
        )

        self.assertEqual(response.status_code, status.HTTP_404_NOT_FOUND)
        body = response.json()
        self.assertEqual(body["status"], "error")
        msg = body["error_message"]
        self.assertIn("unknown district", msg.lower())
        self.assertIn("Chik Ballapur", msg)
        self.assertNotIn("DistrictSOI matching query does not exist", msg)

    @patch("public_api.api._save_mws_v2_to_mongo")
    @patch("public_api.api._load_mws_v2_from_mongo", return_value=None)
    @patch("public_api.views.requests.get")
    def test_unknown_state_and_tehsil_return_clean_404(
        self, mock_requests_get, *_mocks
    ):
        mock_requests_get.return_value = self._mock_geoserver_response()

        # Single-character state/tehsil typos auto-resolve cleanly
        for params in (
            {
                "state": "Karnatka",
                "district": "Chik Ballapur",
                "tehsil": "Bagepalli",
                "mws_id": "12_208104",
            },
            {
                "state": "Karnataka",
                "district": "Chik Ballapur",
                "tehsil": "Bagepali",
                "mws_id": "12_208104",
            },
        ):
            ok_resp = self.client.get(self.url_v2, params, HTTP_X_API_KEY=self.api_key)
            self.assertEqual(ok_resp.status_code, status.HTTP_200_OK)

        # Unresolvable state & tehsil return clean 404 + ranked suggestions
        state_resp = self.client.get(
            self.url_v2,
            {
                "state": "Krnatax",
                "district": "Chik Ballapur",
                "tehsil": "Bagepalli",
                "mws_id": "12_208104",
            },
            HTTP_X_API_KEY=self.api_key,
        )
        self.assertEqual(state_resp.status_code, status.HTTP_404_NOT_FOUND)
        state_msg = state_resp.json()["error_message"]
        self.assertIn("unknown state", state_msg.lower())
        self.assertIn("Karnataka", state_msg)
        self.assertNotIn("StateSOI matching query does not exist", state_msg)

        tehsil_resp = self.client.get(
            self.url_v2,
            {
                "state": "Karnataka",
                "district": "Chik Ballapur",
                "tehsil": "Bageplx",
                "mws_id": "12_208104",
            },
            HTTP_X_API_KEY=self.api_key,
        )
        self.assertEqual(tehsil_resp.status_code, status.HTTP_404_NOT_FOUND)
        tehsil_msg = tehsil_resp.json()["error_message"]
        self.assertIn("unknown tehsil", tehsil_msg.lower())
        self.assertIn("Bagepalli", tehsil_msg)
        self.assertNotIn("TehsilSOI matching query does not exist", tehsil_msg)

    @patch("public_api.views.requests.get")
    def test_v1_two_word_district_and_unknown_district(self, mock_requests_get):
        mock_requests_get.return_value = self._mock_geoserver_response()

        ok_resp = self.client.get(
            self.url_v1,
            {
                "state": "Karnataka",
                "district": "Chik Ballapur",
                "tehsil": "Bagepalli",
                "mws_id": "12_208104",
            },
            HTTP_X_API_KEY=self.api_key,
        )
        self.assertEqual(ok_resp.status_code, status.HTTP_200_OK)
        self.assertEqual(ok_resp.json()["mws_id"], "12_208104")

        err_resp = self.client.get(
            self.url_v1,
            {
                "state": "Karnataka",
                "district": "Chik Blpr",
                "tehsil": "Bagepalli",
                "mws_id": "12_208104",
            },
            HTTP_X_API_KEY=self.api_key,
        )
        self.assertEqual(err_resp.status_code, status.HTTP_404_NOT_FOUND)
        err_msg = err_resp.json()["error"]
        self.assertIn("unknown district", err_msg.lower())
        self.assertIn("Chik Ballapur", err_msg)

    @patch("public_api.api._save_mws_v2_to_mongo")
    @patch("public_api.api._load_mws_v2_from_mongo", return_value=None)
    @patch("public_api.views.requests.get")
    def test_missing_and_unparseable_fortnights_return_null_and_drop_trailing_empty(
        self, mock_requests_get, *_mocks
    ):
        mock_resp = MagicMock()
        mock_resp.raise_for_status.return_value = None
        mock_resp.json.return_value = {
            "features": [
                {
                    "properties": {
                        "uid": "12_208104",
                        # Real zero rain & runoff must stay 0.0
                        "2024-07-01": json.dumps(
                            {"ET": 3.5, "RunOff": 0, "Precipitation": 0.0}
                        ),
                        # Partial missing + bad string -> null, never 0.0 or ""
                        "2024-07-16": json.dumps(
                            {"ET": 4.25, "RunOff": None, "Precipitation": "bad"}
                        ),
                        # Corrupt JSON in middle -> all nulls, never ""
                        "2024-08-01": "{not valid json",
                        # Subsequent valid period -> keeps interior gap above
                        "2024-08-16": json.dumps(
                            {"ET": 5.1, "RunOff": 2.2, "Precipitation": 48.9}
                        ),
                        # Trailing empty/unpopulated periods -> dropped!
                        "2024-09-01": "{}",
                        "2024-09-16": None,
                    }
                }
            ]
        }
        mock_requests_get.return_value = mock_resp

        v2_resp = self.client.get(
            self.url_v2,
            {
                "state": "Karnataka",
                "district": "Chik Ballapur",
                "tehsil": "Bagepalli",
                "mws_id": "12_208104",
            },
            HTTP_X_API_KEY=self.api_key,
        )
        self.assertEqual(v2_resp.status_code, status.HTTP_200_OK)
        fortnight = v2_resp.json()["data"]["fortnight"]
        self.assertEqual(
            fortnight["time"],
            ["2024-07-01", "2024-07-16", "2024-08-01", "2024-08-16"],
        )
        self.assertEqual(fortnight["et"], [3.5, 4.25, None, 5.1])
        self.assertEqual(fortnight["runoff"], [0.0, None, None, 2.2])
        self.assertEqual(fortnight["precipitation"], [0.0, None, None, 48.9])

        # v1 must also never emit "" in number fields and must drop trailing empty periods
        v1_resp = self.client.get(
            self.url_v1,
            {
                "state": "Karnataka",
                "district": "Chik Ballapur",
                "tehsil": "Bagepalli",
                "mws_id": "12_208104",
            },
            HTTP_X_API_KEY=self.api_key,
        )
        self.assertEqual(v1_resp.status_code, status.HTTP_200_OK)
        ts = v1_resp.json()["time_series"]
        self.assertEqual([r["date"] for r in ts], ["2024-07-01", "2024-07-16", "2024-08-01", "2024-08-16"])
        self.assertIsNone(ts[1]["runoff"])
        self.assertIsNone(ts[1]["precipitation"])
        self.assertIsNone(ts[2]["et"])
        for row in ts:
            for key in ("et", "runoff", "precipitation", "ndvi_crop", "ndvi_shrub", "ndvi_tree"):
                self.assertNotEqual(row[key], "")


class WfsHelperAndP0FixesTests(TestCase):
    """Verify P0 honest-failure fixes, zero-default forest_fire/mining, and API docs."""

    def setUp(self):
        self.client = APIClient()
        self.user = User.objects.create_user(
            username="p0_tester",
            email="p0_tester@example.com",
            password="testpassword123",
        )
        self.api_key_obj, self.api_key = UserAPIKey.objects.create_key(
            user=self.user,
            name="p0-test-key",
            expires_at=timezone.now() + timedelta(days=7),
        )
        self.api_key_obj.api_key = self.api_key
        self.api_key_obj.save()
        self.punjab = StateSOI.objects.create(state_name="Punjab")
        self.ludhiana_d = DistrictSOI.objects.create(
            state=self.punjab, district_name="Ludhiana"
        )
        self.ludhiana_t = TehsilSOI.objects.create(
            district=self.ludhiana_d, tehsil_name="Ludhiana"
        )

    @patch("public_api.views.requests.get")
    def test_wfs_helper_maps_http200_xml_exception_to_layer_not_published(self, mock_get):
        from public_api.views import LayerNotPublished, wfs_get_features

        xml_resp = MagicMock()
        xml_resp.status_code = 200
        xml_resp.headers = {"Content-Type": "application/xml"}
        xml_resp.text = '<?xml version="1.0"?><ServiceExceptionReport><ServiceException>Unknown feature type</ServiceException></ServiceExceptionReport>'
        mock_get.return_value = xml_resp

        with self.assertRaises(LayerNotPublished):
            wfs_get_features("mws", "mws:mws_leh_leh")

    @patch("public_api.views.lookup_mws_uid_from_fgb", side_effect=FileNotFoundError("no fgb"))
    @patch("public_api.views.requests.get")
    def test_get_mwsid_by_latlon_v2_returns_404_layer_not_published_for_xml(
        self, mock_get, _mock_fgb
    ):
        admin_resp = MagicMock()
        admin_resp.status_code = 200
        admin_resp.headers = {"Content-Type": "application/json"}
        admin_resp.text = '{"features": []}'
        admin_resp.json.return_value = {
            "features": [
                {
                    "properties": {
                        "STATE": "LADAKH",
                        "District": "LEH",
                        "TEHSIL": "LEH",
                    }
                }
            ]
        }
        mws_xml_resp = MagicMock()
        mws_xml_resp.status_code = 200
        mws_xml_resp.headers = {"Content-Type": "text/xml"}
        mws_xml_resp.text = "<ServiceExceptionReport>Feature type mws:mws_leh_leh unknown</ServiceExceptionReport>"
        mock_get.side_effect = [admin_resp, mws_xml_resp]

        resp = self.client.get(
            reverse("get_mwsid_by_latlon_v2"),
            {"latitude": "34.15", "longitude": "77.57"},
            HTTP_X_API_KEY=self.api_key,
        )
        self.assertEqual(resp.status_code, status.HTTP_404_NOT_FOUND)
        body = resp.json()
        self.assertEqual(body["status"], "error")
        self.assertEqual(body["code"], "LAYER_NOT_PUBLISHED")

    @patch("public_api.views.requests.get")
    def test_get_mwsid_by_latlon_v2_falls_back_to_pan_india_fgb_when_layer_unpublished(
        self, mock_get
    ):
        import tempfile
        import geopandas as gpd
        from shapely.geometry import box

        admin_resp = MagicMock()
        admin_resp.status_code = 200
        admin_resp.headers = {"Content-Type": "application/json"}
        admin_resp.text = '{"features": []}'
        admin_resp.json.return_value = {
            "features": [
                {
                    "properties": {
                        "STATE": "LADAKH",
                        "District": "LEH",
                        "TEHSIL": "LEH",
                    }
                }
            ]
        }
        mws_xml_resp = MagicMock()
        mws_xml_resp.status_code = 200
        mws_xml_resp.headers = {"Content-Type": "text/xml"}
        mws_xml_resp.text = "<ServiceExceptionReport>Feature type mws:mws_leh_leh unknown</ServiceExceptionReport>"
        mock_get.side_effect = [admin_resp, mws_xml_resp]

        with tempfile.TemporaryDirectory() as tmpdir:
            fgb_path = f"{tmpdir}/Microwatershed_v2_with_details.fgb"
            gdf = gpd.GeoDataFrame(
                {"uid": ["99_12345"]},
                geometry=[box(77.5, 34.1, 77.6, 34.2)],
                crs="EPSG:4326",
            )
            gdf.to_file(fgb_path, driver="FlatGeobuf")

            with patch(
                "public_api.views._resolve_pan_india_mws_fgb_path",
                return_value=fgb_path,
            ):
                resp = self.client.get(
                    reverse("get_mwsid_by_latlon_v2"),
                    {"latitude": "34.15", "longitude": "77.57"},
                    HTTP_X_API_KEY=self.api_key,
                )

        self.assertEqual(resp.status_code, status.HTTP_200_OK)
        body = resp.json()
        self.assertEqual(body["status"], "success")
        self.assertEqual(body["data"]["mws_details"]["uid"], "99_12345")
        self.assertEqual(body["data"]["mws_details"]["Tehsil"], "LEH")

    @patch("public_api.views.requests.get")
    def test_get_admin_details_by_latlon_v2_returns_502_on_upstream_error(self, mock_get):
        import requests as req_lib

        mock_get.side_effect = req_lib.exceptions.ConnectionError("geoserver down")
        resp = self.client.get(
            reverse("get_admin_details_by_lat_lon_v2"),
            {"latitude": "30.9", "longitude": "75.85"},
            HTTP_X_API_KEY=self.api_key,
        )
        self.assertEqual(resp.status_code, status.HTTP_502_BAD_GATEWAY)
        body = resp.json()
        self.assertEqual(body["status"], "error")
        self.assertEqual(body["code"], "UPSTREAM_UNAVAILABLE")

    @patch("public_api.api._load_mws_v2_from_mongo", return_value=None)
    @patch("public_api.views.requests.get")
    def test_get_mws_data_v2_returns_404_layer_not_published_with_fallback(
        self, mock_get, _mock_mongo
    ):
        xml_resp = MagicMock()
        xml_resp.status_code = 200
        xml_resp.headers = {"Content-Type": "application/xml"}
        xml_resp.text = "<ServiceExceptionReport>Unknown layer</ServiceExceptionReport>"
        mock_get.return_value = xml_resp

        resp = self.client.get(
            reverse("get-mws-data-v2"),
            {
                "state": "Punjab",
                "district": "Ludhiana",
                "tehsil": "Ludhiana",
                "mws_id": "13_119514",
            },
            HTTP_X_API_KEY=self.api_key,
        )
        self.assertEqual(resp.status_code, status.HTTP_404_NOT_FOUND)
        body = resp.json()
        self.assertEqual(body["code"], "LAYER_NOT_PUBLISHED")
        self.assertEqual(
            body["details"]["fallback"],
            "get_tehsil_data?data=hydrological_seasonal",
        )

    @patch("public_api.api.excel_file_exists", return_value=("/tmp/missing.xlsx", False))
    def test_kyl_endpoints_respect_false_excel_file_exists_tuple(self, _mock_exists):
        params = {
            "state": "Punjab",
            "district": "Ludhiana",
            "tehsil": "Ludhiana",
            "mws_id": "13_119514",
        }
        v2_resp = self.client.get(
            reverse("get_mws_kyl_indicators_v2"),
            params,
            HTTP_X_API_KEY=self.api_key,
        )
        self.assertEqual(v2_resp.status_code, status.HTTP_404_NOT_FOUND)
        self.assertEqual(v2_resp.json()["code"], "DATA_NOT_GENERATED")

        v1_resp = self.client.get(
            reverse("get-mws-kyl-indicator"),
            params,
            HTTP_X_API_KEY=self.api_key,
        )
        self.assertEqual(v1_resp.status_code, status.HTTP_404_NOT_FOUND)

    @patch("public_api.api.get_tehsil_json")
    @patch("public_api.api.excel_file_exists", return_value=("/tmp/x.xlsx", True))
    def test_tehsil_data_v2_returns_zero_for_absent_forest_fire_and_mining(
        self, _mock_exists, mock_json
    ):
        mock_json.return_value = {
            "mws": [{"uid": "13_1"}, {"uid": "13_2"}],
            "forest_fire": [
                {
                    "uid": "13_1",
                    "fire_count_per_year": -9999,
                    "fire_frp_max_in_mw": None,
                    "fire_frp_mean_in_mw": -9999,
                }
            ],
        }
        # 1. Existing forest_fire with -9999/None -> normalized to 0
        fire_resp = self.client.get(
            reverse("get_tehsil_data_v2"),
            {
                "state": "Punjab",
                "district": "Ludhiana",
                "tehsil": "Ludhiana",
                "data": "forest_fire",
            },
            HTTP_X_API_KEY=self.api_key,
        )
        self.assertEqual(fire_resp.status_code, status.HTTP_200_OK)
        fire_rows = fire_resp.json()["data"]["tehsil_data"]["forest_fire"]
        self.assertEqual(fire_rows[0]["fire_count_per_year"], 0)
        self.assertEqual(fire_rows[0]["fire_frp_max_in_mw"], 0)
        self.assertEqual(fire_rows[0]["fire_frp_mean_in_mw"], 0)

        # 2. Missing mining sheet -> 200 OK with mining_count=0 per MWS (not 404)
        mining_resp = self.client.get(
            reverse("get_tehsil_data_v2"),
            {
                "state": "Punjab",
                "district": "Ludhiana",
                "tehsil": "Ludhiana",
                "data": "mining",
            },
            HTTP_X_API_KEY=self.api_key,
        )
        self.assertEqual(mining_resp.status_code, status.HTTP_200_OK)
        mining_data = mining_resp.json()["data"]
        mining_rows = mining_data["tehsil_data"]["mining"]
        self.assertEqual(
            mining_rows,
            [{"uid": "13_1", "mining": 0}, {"uid": "13_2", "mining": 0}],
        )
        self.assertEqual(mining_data["tehsil_units"]["mining"]["mining"], "count")

    def test_tehsil_data_type_docs_has_no_duplicates_and_docs_mention_mws_overlap(self):
        from nrm_app.urls import _PUBLIC_API_REDOC_DESCRIPTION
        from public_api.dataset_filters import TEHSIL_DATA_TYPE_DOCS
        from public_api.swagger_schemas import (
            dataset_coverage_schema_v2,
            list_tehsils_schema_v2,
            mws_geometries_schema_v2,
            state_summary_schema_v2,
            tehsil_data_schema_v2,
        )
        from waterrejuvenation.swagger_schemas import (
            waterbodies_by_admin_schema,
            waterbodies_by_admin_schema_v2,
            waterbody_geometries_schema_v2,
        )

        keys = [k for k, _ in TEHSIL_DATA_TYPE_DOCS]
        self.assertEqual(len(keys), len(set(keys)))
        for doc in (
            _PUBLIC_API_REDOC_DESCRIPTION,
            tehsil_data_schema_v2["operation_description"],
            mws_geometries_schema_v2["operation_description"],
            state_summary_schema_v2["operation_description"],
            waterbodies_by_admin_schema["operation_description"],
            waterbodies_by_admin_schema_v2["operation_description"],
            waterbody_geometries_schema_v2["operation_description"],
        ):
            self.assertIn("overlapping", doc.lower())
            self.assertIn("de-duplicat", doc.lower())

        for doc in (
            list_tehsils_schema_v2["operation_description"],
            dataset_coverage_schema_v2["operation_description"],
        ):
            self.assertIn("boundary mws overlap", doc.lower())
            self.assertIn("mws_count", doc.lower())


class PublicApiSchemaDocsTests(SimpleTestCase):
    def test_active_locations_docs_describe_app_enabled_not_coverage_list(self):
        import json
        from pathlib import Path

        from nrm_app.urls import _PUBLIC_API_REDOC_DESCRIPTION
        from public_api.schema import PUBLIC_API_TAGS
        from public_api.swagger_schemas import (
            admin_by_latlon_schema,
            admin_by_latlon_schema_v2,
            generate_active_locations_schema,
            generate_active_locations_schema_v2,
            tehsil_data_schema,
            tehsil_data_schema_v2,
        )

        for schema in (
            generate_active_locations_schema,
            generate_active_locations_schema_v2,
        ):
            summary = schema["operation_summary"].lower()
            desc = schema["operation_description"].lower()
            self.assertIn("app-enabled", summary)
            self.assertIn("app-enabled", desc)
            self.assertIn("kyl", desc)
            self.assertIn("pan-india", desc)
            self.assertIn("not a dataset coverage list", desc)
            self.assertNotIn("full core stack dataset", desc)

        for schema in (admin_by_latlon_schema, admin_by_latlon_schema_v2):
            desc = schema["operation_description"].lower()
            self.assertIn("pan-india", desc)
            self.assertNotIn("confirm the tehsil", desc)

        for schema in (tehsil_data_schema, tehsil_data_schema_v2):
            desc = schema["operation_description"].lower()
            self.assertIn("pan-india", desc)
            self.assertNotIn("see list active locations", desc)

        redoc_lower = _PUBLIC_API_REDOC_DESCRIPTION.lower()
        self.assertIn("list app-enabled locations", redoc_lower)
        self.assertIn("dataset coverage list", redoc_lower)
        self.assertIn("pan-india", redoc_lower)

        v2_tag = next(t for t in PUBLIC_API_TAGS if t["name"] == "Dataset APIs v2")
        self.assertIn("app-enabled locations", v2_tag["description"].lower())

        data_dict_path = (
            Path(__file__).resolve().parent
            / "data_dictionary"
            / "other_public_api.json"
        )
        data_dict = json.loads(data_dict_path.read_text(encoding="utf-8"))
        entry = data_dict["get_active_locations_api"]
        self.assertIn("app-enabled", entry["name"].lower())
        entry_desc = entry["description"].lower()
        self.assertIn("not a dataset coverage list", entry_desc)
        self.assertIn("pan-india", entry_desc)

    def test_kharif_cropped_area_and_lulc_metadata_in_response_not_swagger_prose(self):
        import json
        from pathlib import Path

        from public_api.aggregation import summarize_tehsil_payload
        from public_api.dataset_filters import (
            filter_tehsil_fields,
            filter_tehsil_payload,
        )
        from public_api.swagger_schemas import tehsil_data_schema_v2
        from utilities.openmeteo_format import tehsil_structure_from_dict

        structured = tehsil_structure_from_dict(
            {
                "croppingDrought_kharif": [
                    {
                        "uid": "13_1",
                        "kharif_cropped_area_percent_2024": 117.2,
                        "mild_2024": 1.0,
                    }
                ],
                "lulc_vector": [
                    {"uid": "13_1", "barrenlands_area_in_ha_2024": 5.0}
                ],
                "stream_order": [{"uid": "13_1", "stream_order": 3}],
            }
        )
        unit = structured["tehsil_units"]["croppingdrought_kharif"]["kharif_cropped_area"]
        self.assertEqual(unit, "% of 2017-2024 normal kharif area")

        # Field definitions & LULC legend are returned in the response metadata.
        meta = structured["tehsil_field_metadata"]
        self.assertIn("2017-2024 normal", meta["croppingdrought_kharif"]["kharif_cropped_area"]["unit"])
        self.assertIn("Drought Manual", meta["croppingdrought_kharif"]["kharif_cropped_area"]["notes"])
        self.assertEqual(len(meta["lulc_vector"]["lulc_classes"]["legend"]), 12)
        self.assertEqual(meta["lulc_vector"]["lulc_classes"]["legend"]["1"], "Built-up")
        self.assertNotIn("stream_order", meta)

        # Filtering sheets or fields trims tehsil_field_metadata accordingly.
        only_stream = filter_tehsil_payload(structured, {"stream_order"})
        self.assertNotIn("tehsil_field_metadata", only_stream)

        only_mild = filter_tehsil_fields(
            filter_tehsil_payload(structured, {"croppingdrought_kharif"}), ["mild"]
        )
        self.assertNotIn("tehsil_field_metadata", only_mild)

        # Tehsil summary preserves tehsil_field_metadata.
        summarized = summarize_tehsil_payload(structured, uid_to_area={"13_1": 100.0})
        self.assertIn("croppingdrought_kharif", summarized["tehsil_field_metadata"])
        self.assertIn("lulc_vector", summarized["tehsil_field_metadata"])

        # State summary helper builds sheet-level field_metadata when applicable.
        from utilities.openmeteo_format import tehsil_field_metadata_for_sheet

        drought_meta = tehsil_field_metadata_for_sheet(
            "croppingdrought_kharif", ["kharif_cropped_area", "mild"]
        )
        self.assertIn("kharif_cropped_area", drought_meta)
        self.assertEqual(
            tehsil_field_metadata_for_sheet("croppingdrought_kharif", ["mild"]), {}
        )
        lulc_meta = tehsil_field_metadata_for_sheet(
            "lulc_vector", ["time", "barrenlands_area"]
        )
        self.assertIn("lulc_classes", lulc_meta)
        self.assertIn("time", lulc_meta)

        # Swagger description stays clean: no hardcoded field prose or giant sheet table.
        desc = tehsil_data_schema_v2["operation_description"]
        self.assertIn("tehsil_field_metadata", desc)
        self.assertIn("list_tehsils", desc)
        self.assertNotIn("Key field definitions", desc)
        self.assertNotIn("| ``data`` value |", desc)

        dd_path = (
            Path(__file__).resolve().parent
            / "data_dictionary"
            / "get_tehsil_data.json"
        )
        dd = json.loads(dd_path.read_text(encoding="utf-8"))
        entry = dd["croppingDrought_kharif"]["variables"]["kharif_cropped_area_percent_2024"]
        self.assertIn("2017-2024 normal", entry["unit"])
        self.assertIn("100%", entry["description"])

    def test_tehsil_data_sorted_and_trailing_all_null_year_dropped(self):
        from utilities.openmeteo_format import tehsil_structure_from_dict

        structured = tehsil_structure_from_dict(
            {
                "terrain": [
                    {"uid": "13_10", "plain_area_percent": 50.0},
                    {"uid": "13_2", "plain_area_percent": 80.0},
                    {"uid": "13_100", "plain_area_percent": 30.0},
                ],
                "lulc_vector": [
                    {
                        "uid": "13_10",
                        "barrenlands_area_in_ha_2024": 1.0,
                        "barrenlands_area_in_ha_2025": 2.0,
                        "barrenlands_area_in_ha_2026": None,
                        "plantation_area_in_ha_2024": 0.5,
                        "plantation_area_in_ha_2025": 0.7,
                        "plantation_area_in_ha_2026": None,
                    },
                    {
                        "uid": "13_2",
                        "barrenlands_area_in_ha_2024": 3.0,
                        "barrenlands_area_in_ha_2025": 4.0,
                        "barrenlands_area_in_ha_2026": None,
                        "plantation_area_in_ha_2024": 1.5,
                        "plantation_area_in_ha_2025": 1.7,
                        "plantation_area_in_ha_2026": None,
                    },
                ],
            }
        )
        # Sheets sorted alphabetically
        self.assertEqual(list(structured["tehsil_data"].keys()), ["lulc_vector", "terrain"])
        # Flat rows sorted naturally by UID (13_2 < 13_10 < 13_100)
        self.assertEqual(
            [r["uid"] for r in structured["tehsil_data"]["terrain"]],
            ["13_2", "13_10", "13_100"],
        )
        # Annual rows sorted naturally by UID and trailing all-null 2026 dropped
        lulc_rows = structured["tehsil_data"]["lulc_vector"]
        self.assertEqual([r["metadata"]["uid"] for r in lulc_rows], ["13_2", "13_10"])
        self.assertEqual(lulc_rows[0]["annual"]["time"], ["2024", "2025"])
        self.assertEqual(lulc_rows[0]["annual"]["plantation_area"], [1.5, 1.7])
        self.assertEqual(
            structured["tehsil_units"]["lulc_vector"]["plantation_area"], "ha"
        )

    def test_docs_advise_preferring_tabular_apis_over_geometries_and_layers(self):
        from nrm_app.urls import _PUBLIC_API_REDOC_DESCRIPTION
        from public_api.swagger_schemas import (
            generated_layer_urls_schema_v2,
            mws_geometries_schema_v2,
            mws_report_urls_schema,
            mws_report_urls_schema_v2,
            village_geometries_schema_v2,
        )
        from waterrejuvenation.swagger_schemas import waterbody_geometries_schema_v2

        self.assertIn("prefer tabular apis", _PUBLIC_API_REDOC_DESCRIPTION.lower())
        self.assertIn("mws_intersect_villages", _PUBLIC_API_REDOC_DESCRIPTION.lower())
        self.assertIn("get_mws_report", _PUBLIC_API_REDOC_DESCRIPTION.lower())
        for schema in (
            generated_layer_urls_schema_v2,
            mws_geometries_schema_v2,
            village_geometries_schema_v2,
            waterbody_geometries_schema_v2,
            mws_report_urls_schema,
            mws_report_urls_schema_v2,
        ):
            desc = schema["operation_description"].lower()
            self.assertIn("when to use", desc)
            self.assertIn("get_tehsil_data", desc)

        for schema in (mws_report_urls_schema, mws_report_urls_schema_v2):
            desc = schema["operation_description"].lower()
            self.assertIn("expert", desc)
            self.assertIn("tabular api", desc)

    def test_latlon_schemas_use_plain_latitude_longitude_without_wgs84(self):
        from public_api.swagger_schemas import (
            admin_by_latlon_schema,
            admin_by_latlon_schema_v2,
            latitude_param,
            longitude_param,
            mws_by_latlon_schema,
            mws_by_latlon_schema_v2,
        )

        for schema in (
            admin_by_latlon_schema,
            admin_by_latlon_schema_v2,
            mws_by_latlon_schema,
            mws_by_latlon_schema_v2,
        ):
            desc = schema["operation_description"]
            self.assertNotIn("wgs84", desc.lower())
            self.assertIn("latitude and longitude", desc.lower())

        for param in (latitude_param, longitude_param):
            self.assertNotIn("wgs84", param.description.lower())


class GeoNameValidationAndInventoryTests(SimpleTestCase):
    def test_is_valid_string_accepts_real_soi_names_and_rejects_traversal(self):
        from public_api.views import is_valid_string
        from utilities.gee_utils import valid_gee_text

        valid_names = [
            "AMRITSAR 1",
            "AMRITSAR 2",
            "JALANDHAR-1",
            "JALANDHAR-2",
            "Katghora -1",
            "Kotagir1",
            "South 24 Parganas",
            "Dadra & Nagar Haveli & Daman & Diu",
            "Andaman & Nicobar",
            "Lahul & Spiti",
            "Sas Nagar (Sahibzada Ajit Singh Nagar)",
            "St. Thomas Mount",
        ]
        for name in valid_names:
            self.assertTrue(is_valid_string(name), f"Expected raw name valid: {name!r}")
            slug = valid_gee_text(name.lower())
            self.assertTrue(
                is_valid_string(slug),
                f"Expected normalized slug valid: {name!r} -> {slug!r}",
            )

        invalid_names = [
            "../etc/passwd",
            "punjab/amritsar",
            "punjab\\amritsar",
            "amritsar..1",
            "amritsar;drop",
            "amritsar' OR 1=1",
            "---",
            "...",
            "()",
            "   ",
        ]
        for bad in invalid_names:
            self.assertFalse(is_valid_string(bad), f"Expected invalid: {bad!r}")

    def test_inspect_xlsx_metadata_reads_non_empty_sheets_and_mws_count(self):
        import os
        import tempfile
        import zipfile
        from public_api.inventory import (
            _inspect_xlsx_metadata,
            clear_inventory_caches,
        )

        clear_inventory_caches()
        with tempfile.TemporaryDirectory() as tmpdir:
            xlsx_path = os.path.join(tmpdir, "amritsar_amritsar_1.xlsx")
            with zipfile.ZipFile(xlsx_path, "w") as zf:
                zf.writestr(
                    "xl/workbook.xml",
                    '<?xml version="1.0" encoding="UTF-8"?>'
                    '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
                    'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
                    "<sheets>"
                    '<sheet name="mws" sheetId="1" r:id="rId1"/>'
                    '<sheet name="croppingIntensity_annual" sheetId="2" r:id="rId2"/>'
                    '<sheet name="nrega_annual" sheetId="3" r:id="rId3"/>'
                    "</sheets></workbook>",
                )
                zf.writestr(
                    "xl/_rels/workbook.xml.rels",
                    '<?xml version="1.0" encoding="UTF-8"?>'
                    '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
                    '<Relationship Id="rId1" Target="worksheets/sheet1.xml"/>'
                    '<Relationship Id="rId2" Target="worksheets/sheet2.xml"/>'
                    '<Relationship Id="rId3" Target="worksheets/sheet3.xml"/>'
                    "</Relationships>",
                )
                zf.writestr(
                    "xl/worksheets/sheet1.xml",
                    '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
                    '<dimension ref="A1:C6"/><sheetData/></worksheet>',
                )
                zf.writestr(
                    "xl/worksheets/sheet2.xml",
                    '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
                    '<dimension ref="A1:D6"/><sheetData/></worksheet>',
                )
                zf.writestr(
                    "xl/worksheets/sheet3.xml",
                    '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
                    '<dimension ref="A1:E1"/><sheetData/></worksheet>',
                )

            sheets, mws_count = _inspect_xlsx_metadata(xlsx_path)
            self.assertEqual(mws_count, 5)
            self.assertIn("mws", sheets)
            self.assertIn("croppingintensity_annual", sheets)
            self.assertNotIn("nrega_annual", sheets)
            # Zero-default sheets are marked available when MWS rows exist
            self.assertIn("forest_fire", sheets)
            self.assertIn("mining", sheets)

    def test_parse_coverage_dataset_filter_aliases_and_errors(self):
        from public_api.dataset_filters import parse_coverage_dataset_filter

        self.assertEqual(
            parse_coverage_dataset_filter(["drought,kyl,waterbodies"]),
            ["croppingdrought_kharif", "kyl_indicators", "waterbodies"],
        )
        self.assertIsNone(parse_coverage_dataset_filter([], required=False))
        with self.assertRaises(ValueError):
            parse_coverage_dataset_filter([], required=True)
        with self.assertRaises(ValueError):
            parse_coverage_dataset_filter(["not_a_real_dataset"])

    @patch("utilities.auth_check_decorator.validate_api_key", return_value=(True, None))
    @patch("public_api.api.list_tehsils_inventory")
    def test_list_tehsils_v2_endpoint(self, mock_inv, _mock_auth):
        from rest_framework.test import APIRequestFactory
        from public_api.api import list_tehsils_v2

        rf = APIRequestFactory()

        # Missing state -> 400
        req = rf.get("/api/v2/list_tehsils/", HTTP_X_API_KEY="k")
        resp = list_tehsils_v2(req)
        self.assertEqual(resp.status_code, status.HTTP_400_BAD_REQUEST)

        # Invalid state chars -> 400
        req = rf.get("/api/v2/list_tehsils/", {"state": "../etc"}, HTTP_X_API_KEY="k")
        resp = list_tehsils_v2(req)
        self.assertEqual(resp.status_code, status.HTTP_400_BAD_REQUEST)

        # Unknown dataset filter -> 400
        req = rf.get(
            "/api/v2/list_tehsils/",
            {"state": "Punjab", "dataset": "bad_key"},
            HTTP_X_API_KEY="k",
        )
        resp = list_tehsils_v2(req)
        self.assertEqual(resp.status_code, status.HTTP_400_BAD_REQUEST)

        # Success
        mock_inv.return_value = {
            "state": "Punjab",
            "state_id": 32,
            "district_filter": "Amritsar",
            "tehsil_count": 2,
            "tehsils": [
                {
                    "tehsil_id": 4874,
                    "tehsil": "Amritsar 1",
                    "district_id": 456,
                    "district": "Amritsar",
                    "app_enabled": False,
                    "mws_count": 62,
                    "layer_count": 1,
                    "datasets": {"croppingintensity_annual": True, "kyl_indicators": True},
                }
            ],
            "tehsil_field_hints": {},
        }
        req = rf.get(
            "/api/v2/list_tehsils/",
            {
                "state": "Punjab",
                "district": "Amritsar",
                "dataset": "croppingintensity_annual,kyl",
            },
            HTTP_X_API_KEY="k",
        )
        resp = list_tehsils_v2(req)
        self.assertEqual(resp.status_code, status.HTTP_200_OK)
        self.assertEqual(resp.data["status"], "success")
        self.assertEqual(resp.data["data"]["state"], "Punjab")
        mock_inv.assert_called_once_with(
            "Punjab",
            district_name="Amritsar",
            requested_datasets=["croppingintensity_annual", "kyl_indicators"],
        )

    @patch("utilities.auth_check_decorator.validate_api_key", return_value=(True, None))
    @patch("public_api.api.get_dataset_coverage_summary")
    def test_get_dataset_coverage_v2_endpoint(self, mock_cov, _mock_auth):
        from rest_framework.test import APIRequestFactory
        from public_api.api import get_dataset_coverage_v2
        from public_api.inventory import UnknownLocationError

        rf = APIRequestFactory()

        # Missing dataset -> 400
        req = rf.get("/api/v2/get_dataset_coverage/", HTTP_X_API_KEY="k")
        resp = get_dataset_coverage_v2(req)
        self.assertEqual(resp.status_code, status.HTTP_400_BAD_REQUEST)

        # Unknown state -> 404
        mock_cov.side_effect = UnknownLocationError("Unknown state 'Punjb'.")
        req = rf.get(
            "/api/v2/get_dataset_coverage/",
            {"dataset": "drought", "state": "Punjb"},
            HTTP_X_API_KEY="k",
        )
        resp = get_dataset_coverage_v2(req)
        self.assertEqual(resp.status_code, status.HTTP_404_NOT_FOUND)
        self.assertEqual(resp.data["code"], "UNKNOWN_LOCATION")

        # Success
        mock_cov.side_effect = None
        mock_cov.return_value = {
            "dataset": "croppingdrought_kharif",
            "state": "Punjab",
            "state_id": 32,
            "district_filter": None,
            "total_tehsils": 78,
            "available_tehsils": 78,
            "missing_tehsils": 0,
            "coverage_pct": 100.0,
            "tehsils": [],
            "coverage_field_hints": {},
        }
        req = rf.get(
            "/api/v2/get_dataset_coverage/",
            {"dataset": "drought", "state": "Punjab"},
            HTTP_X_API_KEY="k",
        )
        resp = get_dataset_coverage_v2(req)
        self.assertEqual(resp.status_code, status.HTTP_200_OK)
        self.assertEqual(resp.data["status"], "success")
        self.assertEqual(resp.data["data"]["available_tehsils"], 78)


class TehsilDataFilteringAndCompactTests(SimpleTestCase):
    def _sample_structured_payload(self):
        return {
            "tehsil_data": {
                "croppingdrought_kharif": [
                    {
                        "metadata": {"uid": "12_1", "area": 10.5},
                        "metadata_units": {"uid": "id", "area": "ha"},
                        "annual": {
                            "time": ["2021", "2022", "2023", "2024"],
                            "mild": [0, 1, 0, 1],
                            "moderate": [1, 0, 0, 0],
                            "severe": [0, 0, 1, 0],
                            "dry_spell": [2, 1, 3, 0],
                        },
                        "annual_units": {
                            "time": "agricultural_year",
                            "mild": "count",
                            "moderate": "count",
                            "severe": "count",
                            "dry_spell": "count",
                        },
                    },
                    {
                        "metadata": {"uid": "12_2", "area": 20.0},
                        "metadata_units": {"uid": "id", "area": "ha"},
                        "annual": {
                            "time": ["2021", "2022", "2023", "2024"],
                            "mild": [1, 0, 0, 0],
                            "moderate": [0, 1, 0, 1],
                            "severe": [0, 0, 0, 0],
                            "dry_spell": [0, 2, 1, 1],
                        },
                        "annual_units": {
                            "time": "agricultural_year",
                            "mild": "count",
                            "moderate": "count",
                            "severe": "count",
                            "dry_spell": "count",
                        },
                    },
                ]
            },
            "tehsil_units": {
                "croppingdrought_kharif": {
                    "uid": "id",
                    "area": "ha",
                    "time": "agricultural_year",
                    "mild": "count",
                    "moderate": "count",
                    "severe": "count",
                    "dry_spell": "count",
                }
            },
        }

    def test_parse_years_filter_variants(self):
        from public_api.dataset_filters import parse_years_filter

        self.assertIsNone(parse_years_filter([]))
        self.assertEqual(parse_years_filter(["latest"]), "latest")
        self.assertEqual(
            parse_years_filter(["2020-2022,2024"]),
            {"2020", "2021", "2022", "2024"},
        )
        for bad in (["2024-2020"], ["abc"], ["latest,2024"], ["1800"]):
            with self.assertRaises(ValueError):
                parse_years_filter(bad)

    def test_fields_years_mws_id_and_compact_helpers(self):
        from public_api.dataset_filters import (
            compact_tehsil_payload,
            filter_tehsil_fields,
            filter_tehsil_mws_ids,
            filter_tehsil_years,
        )

        payload = self._sample_structured_payload()

        # Filter by mws_id
        by_mws = filter_tehsil_mws_ids(payload, ["12_2"])
        self.assertEqual(len(by_mws["tehsil_data"]["croppingdrought_kharif"]), 1)
        self.assertEqual(
            by_mws["tehsil_data"]["croppingdrought_kharif"][0]["metadata"]["uid"],
            "12_2",
        )

        # Filter by fields
        by_fields = filter_tehsil_fields(payload, ["mild", "severe"])
        row0 = by_fields["tehsil_data"]["croppingdrought_kharif"][0]
        self.assertEqual(set(row0["metadata"].keys()), {"uid"})
        self.assertEqual(set(row0["annual"].keys()), {"time", "mild", "severe"})
        self.assertEqual(
            set(by_fields["tehsil_units"]["croppingdrought_kharif"].keys()),
            {"uid", "time", "mild", "severe"},
        )
        with self.assertRaises(ValueError):
            filter_tehsil_fields(payload, ["nonexistent_field"])

        # Filter by years (range and latest)
        by_years = filter_tehsil_years(by_fields, {"2023", "2024"})
        self.assertEqual(
            by_years["tehsil_data"]["croppingdrought_kharif"][0]["annual"]["time"],
            ["2023", "2024"],
        )
        self.assertEqual(
            by_years["tehsil_data"]["croppingdrought_kharif"][0]["annual"]["severe"],
            [1, 0],
        )
        by_latest = filter_tehsil_years(by_fields, "latest")
        self.assertEqual(
            by_latest["tehsil_data"]["croppingdrought_kharif"][0]["annual"]["time"],
            ["2024"],
        )

        # Compact mode strips per-row units and hoists shared time
        compacted = compact_tehsil_payload(by_years)
        c_row0 = compacted["tehsil_data"]["croppingdrought_kharif"][0]
        self.assertNotIn("annual_units", c_row0)
        self.assertNotIn("metadata_units", c_row0)
        self.assertNotIn("time", c_row0["annual"])
        self.assertEqual(
            compacted["tehsil_time"],
            {"croppingdrought_kharif": ["2023", "2024"]},
        )
        self.assertEqual(
            set(compacted["tehsil_units"]["croppingdrought_kharif"].keys()),
            {"uid", "time", "mild", "severe"},
        )

    @patch("utilities.auth_check_decorator.validate_api_key", return_value=(True, None))
    @patch("public_api.api.excel_file_exists", return_value=("/tmp/x.xlsx", True))
    @patch("public_api.api.get_tehsil_json")
    def test_generate_tehsil_data_v2_with_fields_years_mws_id_compact(
        self, mock_json, _mock_exists, _mock_auth
    ):
        from rest_framework.test import APIRequestFactory
        from public_api.api import generate_tehsil_data_v2

        mock_json.return_value = {
            "croppingDrought_kharif": [
                {
                    "uid": "12_1",
                    "area_in_ha": 10.5,
                    "mild_2022": 1,
                    "mild_2023": 0,
                    "mild_2024": 2,
                    "severe_2022": 0,
                    "severe_2023": 1,
                    "severe_2024": 0,
                    "dry_spell_2022": 3,
                    "dry_spell_2023": 1,
                    "dry_spell_2024": 0,
                },
                {
                    "uid": "12_2",
                    "area_in_ha": 15.0,
                    "mild_2022": 0,
                    "mild_2023": 0,
                    "mild_2024": 1,
                    "severe_2022": 0,
                    "severe_2023": 0,
                    "severe_2024": 0,
                    "dry_spell_2022": 1,
                    "dry_spell_2023": 2,
                    "dry_spell_2024": 0,
                },
            ]
        }

        rf = APIRequestFactory()
        req = rf.get(
            "/api/v2/get_tehsil_data/",
            {
                "state": "Punjab",
                "district": "Ludhiana",
                "tehsil": "Raikot",
                "data": "croppingdrought_kharif",
                "fields": "mild,severe",
                "years": "2023-2024",
                "mws_id": "12_1",
                "compact": "true",
            },
            HTTP_X_API_KEY="k",
        )
        resp = generate_tehsil_data_v2(req)
        self.assertEqual(resp.status_code, status.HTTP_200_OK)
        data = resp.data["data"]
        rows = data["tehsil_data"]["croppingdrought_kharif"]
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["metadata"], {"uid": "12_1"})
        self.assertEqual(rows[0]["annual"], {"mild": [0, 2], "severe": [1, 0]})
        self.assertNotIn("annual_units", rows[0])
        self.assertNotIn("metadata_units", rows[0])
        self.assertEqual(
            data["tehsil_time"], {"croppingdrought_kharif": ["2023", "2024"]}
        )

        # Invalid years -> 400
        bad_years = rf.get(
            "/api/v2/get_tehsil_data/",
            {
                "state": "Punjab",
                "district": "Ludhiana",
                "tehsil": "Raikot",
                "data": "croppingdrought_kharif",
                "years": "2024-2020",
            },
            HTTP_X_API_KEY="k",
        )
        self.assertEqual(
            generate_tehsil_data_v2(bad_years).status_code,
            status.HTTP_400_BAD_REQUEST,
        )

        # Unknown mws_id -> 404
        missing_mws = rf.get(
            "/api/v2/get_tehsil_data/",
            {
                "state": "Punjab",
                "district": "Ludhiana",
                "tehsil": "Raikot",
                "data": "croppingdrought_kharif",
                "mws_id": "99_999999",
            },
            HTTP_X_API_KEY="k",
        )
        self.assertEqual(
            generate_tehsil_data_v2(missing_mws).status_code,
            status.HTTP_404_NOT_FOUND,
        )

    @patch("utilities.auth_check_decorator.validate_api_key", return_value=(True, None))
    @patch("public_api.api.excel_file_exists", return_value=("/tmp/x.xlsx", True))
    @patch("public_api.api.get_tehsil_json")
    def test_multi_dataset_lockstep_pagination_and_missing_datasets(
        self, mock_json, _mock_exists, _mock_auth
    ):
        from rest_framework.test import APIRequestFactory
        from public_api.api import generate_tehsil_data_v2

        mock_json.return_value = {
            "croppingDrought_kharif": [
                {"uid": f"12_{i}", "mild_2024": i} for i in range(1, 6)
            ],
            "hydrological_annual": [
                {"uid": f"12_{i}", "precipitation_2024": 100.0 + i} for i in range(1, 6)
            ],
        }
        rf = APIRequestFactory()

        # Partial hit surfaces missing_datasets explicitly (never silently dropped)
        req_partial = rf.get(
            "/api/v2/get_tehsil_data/",
            {
                "state": "Punjab",
                "district": "Bathinda",
                "tehsil": "Bathinda",
                "data": "croppingdrought_kharif,solar_power",
            },
            HTTP_X_API_KEY="k",
        )
        resp_partial = generate_tehsil_data_v2(req_partial)
        self.assertEqual(resp_partial.status_code, status.HTTP_200_OK)
        self.assertEqual(
            resp_partial.data["data"]["missing_datasets"], ["solar_power"]
        )
        self.assertIn(
            "croppingdrought_kharif", resp_partial.data["data"]["tehsil_data"]
        )

        # Lockstep limit/offset keeps BOTH datasets intact
        req_page1 = rf.get(
            "/api/v2/get_tehsil_data/",
            {
                "state": "Punjab",
                "district": "Bathinda",
                "tehsil": "Bathinda",
                "data": "croppingdrought_kharif,hydrological_annual",
                "limit": "2",
                "offset": "0",
                "compact": "true",
            },
            HTTP_X_API_KEY="k",
        )
        resp1 = generate_tehsil_data_v2(req_page1)
        self.assertEqual(resp1.status_code, status.HTTP_200_OK)
        d1 = resp1.data["data"]
        self.assertEqual(
            set(d1["tehsil_data"].keys()),
            {"croppingdrought_kharif", "hydrological_annual"},
        )
        self.assertEqual(len(d1["tehsil_data"]["croppingdrought_kharif"]), 2)
        self.assertEqual(len(d1["tehsil_data"]["hydrological_annual"]), 2)
        self.assertEqual(d1["pagination"]["total_count"], 5)
        self.assertEqual(d1["pagination"]["returned_count"], 2)
        self.assertTrue(d1["pagination"]["has_more"])
        self.assertEqual(d1["pagination"]["next_offset"], 2)
        self.assertNotIn("missing_datasets", d1)

        # Final page sets has_more=False and next_offset=None
        req_last = rf.get(
            "/api/v2/get_tehsil_data/",
            {
                "state": "Punjab",
                "district": "Bathinda",
                "tehsil": "Bathinda",
                "data": "croppingdrought_kharif,hydrological_annual",
                "limit": "2",
                "offset": "4",
            },
            HTTP_X_API_KEY="k",
        )
        resp_last = generate_tehsil_data_v2(req_last)
        self.assertEqual(resp_last.status_code, status.HTTP_200_OK)
        d_last = resp_last.data["data"]
        self.assertEqual(d_last["pagination"]["returned_count"], 1)
        self.assertFalse(d_last["pagination"]["has_more"])
        self.assertIsNone(d_last["pagination"]["next_offset"])

        # Invalid limit / offset -> 400
        for bad_params in ({"limit": "0"}, {"limit": "-3"}, {"offset": "-1"}, {"limit": "abc"}):
            bad_req = rf.get(
                "/api/v2/get_tehsil_data/",
                {
                    "state": "Punjab",
                    "district": "Bathinda",
                    "tehsil": "Bathinda",
                    "data": "croppingdrought_kharif",
                    **bad_params,
                },
                HTTP_X_API_KEY="k",
            )
            self.assertEqual(
                generate_tehsil_data_v2(bad_req).status_code,
                status.HTTP_400_BAD_REQUEST,
            )


class TehsilAndStateSummaryTests(SimpleTestCase):
    def test_area_weighted_annual_and_flat_aggregation_math(self):
        from public_api.aggregation import (
            aggregate_sheet_rows_to_tehsil,
            extract_mws_area_map,
        )

        area_map = extract_mws_area_map(
            {
                "mws": [
                    {"uid": "13_1", "area_in_ha": 100.0},
                    {"uid": "13_2", "area_in_ha": 300.0},
                ]
            }
        )
        self.assertEqual(area_map, {"13_1": 100.0, "13_2": 300.0})

        # Annual sheet WITHOUT area column (uses mws area_map):
        # precipitation (mm) -> area_weighted_mean: (100*100 + 300*200)/400 = 175.0
        # kharif_cropped (sqkm) -> sum: 10 + 30 = 40.0
        # monsoon_onset (iso8601) -> area_weighted_mode: 2024-06-28 (weight 300 > 100)
        annual_rows = [
            {
                "metadata": {"uid": "13_1"},
                "annual": {
                    "time": ["2023", "2024"],
                    "precipitation": [100.0, 200.0],
                    "kharif_cropped": [10.0, 12.0],
                    "monsoon_onset": ["2023-07-01", "2024-07-05"],
                },
            },
            {
                "metadata": {"uid": "13_2"},
                "annual": {
                    "time": ["2023", "2024"],
                    "precipitation": [200.0, None],
                    "kharif_cropped": [30.0, 35.0],
                    "monsoon_onset": ["2023-06-25", "2024-06-28"],
                },
            },
        ]
        units = {
            "time": "agricultural_year",
            "precipitation": "mm",
            "kharif_cropped": "sqkm",
            "monsoon_onset": "iso8601",
        }
        summary, kept_units, methods = aggregate_sheet_rows_to_tehsil(
            annual_rows, sheet_units=units, uid_to_area=area_map
        )
        self.assertEqual(summary["mws_count"], 2)
        self.assertEqual(summary["total_mws_area_ha"], 400.0)
        self.assertEqual(summary["annual"]["time"], ["2023", "2024"])
        # 2024 ignores None from 13_2 -> returns 200.0 from 13_1
        self.assertEqual(summary["annual"]["precipitation"], [175.0, 200.0])
        self.assertEqual(summary["annual"]["kharif_cropped"], [40.0, 47.0])
        self.assertEqual(
            summary["annual"]["monsoon_onset"], ["2023-06-25", "2024-06-28"]
        )
        self.assertEqual(methods["precipitation"], "area_weighted_mean")
        self.assertEqual(methods["kharif_cropped"], "sum")
        self.assertEqual(methods["monsoon_onset"], "area_weighted_mode")
        self.assertEqual(kept_units["precipitation"], "mm")

        # Flat DEM sheet: min -> min, max -> max, mean -> area_weighted_mean
        flat_rows = [
            {"uid": "13_1", "min_elevation": 210.0, "max_elevation": 240.0, "mean_elevation": 220.0},
            {"uid": "13_2", "min_elevation": 225.0, "max_elevation": 280.0, "mean_elevation": 260.0},
        ]
        dem_units = {"uid": "id", "min_elevation": "m", "max_elevation": "m", "mean_elevation": "m"}
        dem_sum, _, dem_methods = aggregate_sheet_rows_to_tehsil(
            flat_rows, sheet_units=dem_units, uid_to_area=area_map
        )
        self.assertEqual(dem_sum["values"]["min_elevation"], 210.0)
        self.assertEqual(dem_sum["values"]["max_elevation"], 280.0)
        # (100*220 + 300*260)/400 = 250.0
        self.assertEqual(dem_sum["values"]["mean_elevation"], 250.0)
        self.assertEqual(dem_methods["min_elevation"], "min")
        self.assertEqual(dem_methods["max_elevation"], "max")
        self.assertEqual(dem_methods["mean_elevation"], "area_weighted_mean")

    @patch("utilities.auth_check_decorator.validate_api_key", return_value=(True, None))
    @patch("public_api.api.excel_file_exists", return_value=("/tmp/x.xlsx", True))
    @patch("public_api.api.get_tehsil_json")
    def test_generate_tehsil_data_v2_summary_tehsil(
        self, mock_json, _mock_exists, _mock_auth
    ):
        from rest_framework.test import APIRequestFactory
        from public_api.api import generate_tehsil_data_v2

        mock_json.return_value = {
            "mws": [
                {"uid": "13_1", "area_in_ha": 100.0},
                {"uid": "13_2", "area_in_ha": 300.0},
            ],
            "croppingDrought_kharif": [
                {"uid": "13_1", "mild_2023": 2.0, "mild_2024": 4.0, "severe_2023": 0.0, "severe_2024": 0.0},
                {"uid": "13_2", "mild_2023": 6.0, "mild_2024": 0.0, "severe_2023": 2.0, "severe_2024": 0.0},
            ],
        }
        rf = APIRequestFactory()
        req = rf.get(
            "/api/v2/get_tehsil_data/",
            {
                "state": "Punjab",
                "district": "Ludhiana",
                "tehsil": "Raikot",
                "data": "croppingdrought_kharif",
                "fields": "mild",
                "years": "2023-2024",
                "summary": "tehsil",
            },
            HTTP_X_API_KEY="k",
        )
        resp = generate_tehsil_data_v2(req)
        self.assertEqual(resp.status_code, status.HTTP_200_OK)
        data = resp.data["data"]
        self.assertEqual(data["summary_level"], "tehsil")
        sheet = data["tehsil_data"]["croppingdrought_kharif"]
        self.assertEqual(sheet["mws_count"], 2)
        self.assertEqual(sheet["total_mws_area_ha"], 400.0)
        # 2023: (100*2 + 300*6)/400 = 5.0; 2024: (100*4 + 300*0)/400 = 1.0
        self.assertEqual(sheet["annual"], {"time": ["2023", "2024"], "mild": [5.0, 1.0]})
        self.assertEqual(
            data["aggregation_methods"]["croppingdrought_kharif"]["mild"],
            "area_weighted_mean",
        )

        # Invalid summary value -> 400
        bad = rf.get(
            "/api/v2/get_tehsil_data/",
            {
                "state": "Punjab",
                "district": "Ludhiana",
                "tehsil": "Raikot",
                "summary": "district",
            },
            HTTP_X_API_KEY="k",
        )
        self.assertEqual(
            generate_tehsil_data_v2(bad).status_code, status.HTTP_400_BAD_REQUEST
        )

    @patch("utilities.auth_check_decorator.validate_api_key", return_value=(True, None))
    @patch("public_api.api.build_state_summary")
    def test_get_state_summary_v2_endpoint(self, mock_summary, _mock_auth):
        from rest_framework.test import APIRequestFactory
        from public_api.api import get_state_summary_v2
        from public_api.inventory import UnknownLocationError

        rf = APIRequestFactory()

        # Missing required params -> 400
        req = rf.get("/api/v2/get_state_summary/", {"state": "Punjab"}, HTTP_X_API_KEY="k")
        self.assertEqual(get_state_summary_v2(req).status_code, status.HTTP_400_BAD_REQUEST)

        # Unknown state -> 404
        mock_summary.side_effect = UnknownLocationError("Unknown state 'Punjb'.")
        req = rf.get(
            "/api/v2/get_state_summary/",
            {"state": "Punjb", "dataset": "drought"},
            HTTP_X_API_KEY="k",
        )
        resp = get_state_summary_v2(req)
        self.assertEqual(resp.status_code, status.HTTP_404_NOT_FOUND)
        self.assertEqual(resp.data["code"], "UNKNOWN_LOCATION")

        # Success
        mock_summary.reset_mock()
        mock_summary.side_effect = None
        mock_summary.return_value = {
            "state": "Punjab",
            "state_id": 32,
            "district_filter": None,
            "dataset": "croppingdrought_kharif",
            "tehsil_count": 78,
            "tehsils_with_data": 78,
            "tehsils_missing_data": 0,
            "time": ["2024"],
            "units": {"time": "agricultural_year", "mild": "weeks"},
            "aggregation_methods": {"mild": "area_weighted_mean"},
            "tehsils": [],
            "missing_tehsils": [],
            "notes": [],
            "summary_field_hints": {},
        }
        req = rf.get(
            "/api/v2/get_state_summary/",
            {
                "state": "Punjab",
                "dataset": "drought",
                "fields": "mild",
                "years": "latest",
            },
            HTTP_X_API_KEY="k",
        )
        resp = get_state_summary_v2(req)
        self.assertEqual(resp.status_code, status.HTTP_200_OK)
        self.assertEqual(resp.data["status"], "success")
        self.assertEqual(resp.data["data"]["tehsils_with_data"], 78)
        mock_summary.assert_called_once_with(
            "Punjab",
            "drought",
            district_name=None,
            fields_raw=["mild"],
            years_raw=["latest"],
        )

    def test_request_echo_and_key_ordering_and_secret_stripping(self):
        from rest_framework.test import APIRequestFactory
        from utilities.openmeteo_format import echo_query_params, success_envelope

        rf = APIRequestFactory()
        req = rf.get(
            "/api/v2/get_tehsil_data/",
            {
                "state": "Punjab",
                "district": "Ludhiana",
                "tehsil": "Raikot",
                "data": "croppingdrought_kharif,hydrological_annual",
                "fields": "mild,severe",
                "years": "2020-2025",
                "api_key": "SUPER_SECRET",
                "token": "JWT_SECRET",
                "regenerate": "true",
            },
        )
        echo = echo_query_params(req)
        self.assertEqual(
            echo,
            {
                "state": "Punjab",
                "district": "Ludhiana",
                "tehsil": "Raikot",
                "data": "croppingdrought_kharif,hydrological_annual",
                "fields": "mild,severe",
                "years": "2020-2025",
            },
        )
        self.assertNotIn("api_key", echo)
        self.assertNotIn("token", echo)
        self.assertNotIn("regenerate", echo)

        env = success_envelope({"ok": True}, request_params=echo)
        keys = list(env.keys())
        self.assertEqual(keys, ["status", "error_message", "request", "data"])
        self.assertEqual(env["request"], echo)

    @patch("utilities.auth_check_decorator.validate_api_key", return_value=(True, None))
    @patch("public_api.api.excel_file_exists", return_value=("/tmp/x.xlsx", True))
    @patch("public_api.api.get_tehsil_json")
    def test_v2_endpoints_echo_request_params(self, mock_json, _mock_exists, _mock_auth):
        from rest_framework.test import APIRequestFactory
        from public_api.api import generate_tehsil_data_v2

        mock_json.return_value = {
            "croppingDrought_kharif": [{"uid": "13_1", "mild_2024": 1.0}]
        }
        rf = APIRequestFactory()
        req = rf.get(
            "/api/v2/get_tehsil_data/",
            {
                "state": "Punjab",
                "district": "Ludhiana",
                "tehsil": "Raikot",
                "data": "croppingdrought_kharif",
                "compact": "true",
            },
            HTTP_X_API_KEY="k",
        )
        resp = generate_tehsil_data_v2(req)
        self.assertEqual(resp.status_code, status.HTTP_200_OK)
        self.assertEqual(
            list(resp.data.keys()),
            ["status", "error_message", "request", "data"],
        )
        self.assertEqual(
            resp.data["request"],
            {
                "state": "Punjab",
                "district": "Ludhiana",
                "tehsil": "Raikot",
                "data": "croppingdrought_kharif",
                "compact": "true",
            },
        )
