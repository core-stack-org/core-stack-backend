"""Unit tests: Open-Meteo envelope + annual format for waterbody /api/v2/ routes."""

import json
import tempfile
from datetime import timedelta
from unittest.mock import MagicMock, patch

import requests
from django.test import SimpleTestCase, TestCase, override_settings
from django.urls import reverse
from django.utils import timezone
from rest_framework import status
from rest_framework.test import APIClient

from geoadmin.models import UserAPIKey
from users.models import User
from utilities.openmeteo_format import success_envelope, waterbody_structure_from_dict

SUCCESS_ENVELOPE_KEYS = {"status", "error_message", "data"}
GEO = {
    "state": "Rajasthan",
    "district": "Bhilwara",
    "tehsil": "Mandalgarh",
}
UID = "12_100174_101"

SAMPLE_WATERBODY = {
    "UID": "12_100174_101",
    "MWS_UID": "12_100174",
    "waterbody_name": "Talab",
    "sum": 2.555,
    "area_encroached_percentage": 12.5,
    "latitude_dec": 25.123,
    "longitude_dec": 75.456,
    "max_depth_water_body_fully_filled": 4.2,
    "zoi": 385.4,
    "zoi_area": 46.66,
    "total_cropable_area_ever_hydroyear_2017_2024": 50.019,
    "cropping_intensity_2017": 1.234,
    "cropping_intensity_2018": 1.456,
    "single_cropped_area_2017": 1.119,
    "single_cropped_area_2018": 1.221,
    "doubly_cropped_area_2017": 0.5,
    "doubly_cropped_area_2018": 0.6,
    "zoi_properties": {"extra_flag": 1},
}


def _merged_dataset():
    return {UID: dict(SAMPLE_WATERBODY)}


def assert_json_roundtrip(testcase, body):
    encoded = json.dumps(body, allow_nan=False)
    decoded = json.loads(encoded)
    testcase.assertEqual(decoded["status"], body["status"])
    return decoded


def assert_success_envelope(testcase, body, extra_keys=()):
    testcase.assertTrue(SUCCESS_ENVELOPE_KEYS.issubset(set(body.keys())))
    allowed = SUCCESS_ENVELOPE_KEYS | {"request"} | set(extra_keys)
    testcase.assertTrue(set(body.keys()).issubset(allowed))
    if "request" in body:
        testcase.assertIsInstance(body["request"], dict)
    testcase.assertEqual(body["status"], "success")
    testcase.assertIsNone(body["error_message"])
    return assert_json_roundtrip(testcase, body)


def assert_error_envelope(testcase, body):
    testcase.assertEqual(body["status"], "error")
    testcase.assertIn("error_message", body)
    testcase.assertIsInstance(body["error_message"], str)
    testcase.assertGreater(len(body["error_message"]), 0)
    json.dumps(body, allow_nan=False)


def assert_waterbody_item(testcase, item):
    testcase.assertIsInstance(item, dict)
    for key in ("metadata", "metadata_units", "annual", "annual_units"):
        testcase.assertIn(key, item)
    metadata = item["metadata"]
    meta_units = item["metadata_units"]
    annual = item["annual"]
    annual_units = item["annual_units"]

    testcase.assertEqual(metadata.get("UID") or metadata.get("uid"), UID)
    testcase.assertEqual(meta_units.get("UID") or meta_units.get("uid"), "id")
    if "sum" in metadata:
        testcase.assertEqual(meta_units["sum"], "ha")
        testcase.assertEqual(metadata["sum"], 2.56)
    if "zoi_radius" in metadata:
        testcase.assertEqual(meta_units["zoi_radius"], "m")
        testcase.assertNotIn("zoi", metadata)
    if "zoi_area" in metadata:
        testcase.assertEqual(meta_units["zoi_area"], "ha")
    if "MWS_UID" in metadata:
        testcase.assertEqual(meta_units["MWS_UID"], "id")
    if "area_encroached_percentage" in metadata:
        testcase.assertEqual(meta_units["area_encroached_percentage"], "%")
    if "latitude_dec" in metadata:
        testcase.assertEqual(meta_units["latitude_dec"], "degrees")
    if "max_depth_water_body_fully_filled" in metadata:
        testcase.assertEqual(meta_units["max_depth_water_body_fully_filled"], "m")
    if "waterbody_name" in metadata:
        testcase.assertEqual(meta_units["waterbody_name"], "name")
    if "total_cropable_area_ever_hydroyear" in metadata:
        testcase.assertEqual(
            meta_units["total_cropable_area_ever_hydroyear"], "ha"
        )
        testcase.assertEqual(metadata["total_cropable_area_ever_hydroyear"], 50.02)

    testcase.assertEqual(annual["time"], ["2017", "2018"])
    testcase.assertEqual(annual_units["time"], "agricultural_year")
    testcase.assertEqual(annual_units["cropping_intensity"], "ratio")
    testcase.assertEqual(annual_units["single_cropped_area"], "ha")
    testcase.assertEqual(annual_units["doubly_cropped_area"], "ha")
    n = len(annual["time"])
    for metric, series in annual.items():
        if metric == "time":
            continue
        testcase.assertIsInstance(series, list)
        testcase.assertEqual(len(series), n, msg=metric)
        testcase.assertIn(metric, annual_units)
        for value in series:
            if isinstance(value, float):
                testcase.assertEqual(value, round(value, 2), msg=metric)
    testcase.assertEqual(annual["cropping_intensity"], [1.23, 1.46])


class WaterbodyStructureTests(SimpleTestCase):
    def test_annual_block_units_and_envelope_json(self):
        inner = waterbody_structure_from_dict(SAMPLE_WATERBODY)
        assert_waterbody_item(self, inner)
        self.assertIn("extra_flag", inner["metadata"])
        envelope = success_envelope(inner)
        self.assertEqual(set(envelope.keys()), SUCCESS_ENVELOPE_KEYS)
        assert_json_roundtrip(self, envelope)
        assert_waterbody_item(self, envelope["data"])

    def test_zoi_does_not_overwrite_waterbody_uid_and_normalizes_zoi_radius(self):
        raw = {
            "UID": "12_100174_101",
            "MWS_UID": "12_100174",
            "waterbody_name": "Main Pond",
            "zoi_properties": {
                "uid": "12_100174_101",
                "zoi_wb": 412.6,
                "zoi_area": 53.48,
                "waterbody_name": "ZOI Label",
            },
        }
        inner = waterbody_structure_from_dict(raw)
        meta = inner["metadata"]
        units = inner["metadata_units"]
        self.assertEqual(meta["UID"], "12_100174_101")
        self.assertNotIn("uid", meta)
        self.assertEqual(meta["waterbody_name"], "Main Pond")
        self.assertEqual(meta["zoi_radius"], 412.6)
        self.assertNotIn("zoi", meta)
        self.assertNotIn("zoi_wb", meta)
        self.assertEqual(units["zoi_radius"], "m")
        self.assertEqual(units["zoi_area"], "ha")
        self.assertEqual(units["MWS_UID"], "id")

    def test_waterbody_geometries_named_urls(self):
        self.assertEqual(
            reverse("get-waterbody-geometries"), "/api/v1/get_waterbody_geometries/"
        )
        self.assertEqual(
            reverse("get_waterbody_geometries_v2"), "/api/v2/get_waterbody_geometries/"
        )

    @patch("waterrejuvenation.utils._fetch_wfs_geojson", return_value=("not_found", None))
    def test_local_gpkg_fallback_for_merged_data_and_geometries(self, _mock_wfs):
        from pathlib import Path
        import geopandas as gpd
        from shapely.geometry import box

        from waterrejuvenation.utils import (
            get_merged_waterbodies_with_zoi,
            get_waterbody_geometries_data,
        )

        with tempfile.TemporaryDirectory() as tmp:
            data_dir = Path(tmp)
            swb_dir = (
                data_dir
                / "layers"
                / "rajasthan"
                / "bhilwara"
                / "mandalgarh"
                / "surface_water_bodies"
            )
            zoi_dir = (
                data_dir
                / "layers"
                / "rajasthan"
                / "bhilwara"
                / "mandalgarh"
                / "zoi"
            )
            swb_dir.mkdir(parents=True)
            zoi_dir.mkdir(parents=True)

            # Two waterbodies: one with matching ZOI (even with un-underscored UID!), one without ZOI
            swb_gdf = gpd.GeoDataFrame(
                {
                    "UID": ["12_100174_101", "12_100174_102"],
                    "MWS_UID": ["12_100174", "12_100174"],
                    "waterbody_name": ["Talab A", "Talab B"],
                    "area_ored": [1.5, 0.8],
                },
                geometry=[box(75.0, 25.0, 75.01, 25.01), box(75.02, 25.0, 75.03, 25.01)],
                crs="EPSG:4326",
            )
            swb_gdf.to_file(
                swb_dir / "surface_waterbodies_bhilwara_mandalgarh.gpkg", driver="GPKG"
            )

            zoi_gdf = gpd.GeoDataFrame(
                {
                    "UID": ["12100174101"],
                    "MWS_UID": ["12_100174"],
                    "zoi": [380.0],
                    "zoi_area": [45.36],
                },
                geometry=[box(74.99, 24.99, 75.02, 25.02)],
                crs="EPSG:4326",
            )
            zoi_gdf.to_file(
                zoi_dir / "waterbodies_zoi_bhilwara_mandalgarh.gpkg", driver="GPKG"
            )

            with patch("computing.config_loader.DATA_DIR", data_dir), override_settings(
                MEDIA_ROOT=tmp
            ):
                merged = get_merged_waterbodies_with_zoi(
                    state="Rajasthan",
                    district="Bhilwara",
                    block="Mandalgarh",
                    regenerate=True,
                )
                # Both waterbody IDs are returned; normalized UID joined ZOI onto 12_100174_101
                self.assertEqual(sorted(merged.keys()), ["12_100174_101", "12_100174_102"])
                self.assertIsNotNone(merged["12_100174_101"]["zoi_properties"])
                self.assertIsNone(merged["12_100174_102"]["zoi_properties"])

                # Waterbody geometries (all & single uid)
                wb_fc = get_waterbody_geometries_data(
                    "Rajasthan", "Bhilwara", "Mandalgarh", layer="waterbody"
                )
                self.assertEqual(len(wb_fc["features"]), 2)
                self.assertEqual(
                    [f["properties"]["UID"] for f in wb_fc["features"]],
                    ["12_100174_101", "12_100174_102"],
                )
                self.assertEqual(wb_fc["features"][0]["geometry"]["type"], "Polygon")

                single_fc = get_waterbody_geometries_data(
                    "Rajasthan",
                    "Bhilwara",
                    "Mandalgarh",
                    uid="12_100174_102",
                    layer="waterbody",
                )
                self.assertEqual(len(single_fc["features"]), 1)
                self.assertEqual(single_fc["features"][0]["properties"]["UID"], "12_100174_102")

                # ZOI geometries (normalizes zoi -> zoi_radius)
                zoi_fc = get_waterbody_geometries_data(
                    "Rajasthan", "Bhilwara", "Mandalgarh", layer="zoi"
                )
                self.assertEqual(len(zoi_fc["features"]), 1)
                self.assertEqual(zoi_fc["features"][0]["properties"]["UID"], "12_100174_101")
                self.assertEqual(zoi_fc["features"][0]["properties"]["zoi_radius"], 380.0)
                self.assertEqual(zoi_fc["features"][0]["properties"]["zoi_area"], 45.36)

    @patch("waterrejuvenation.utils._fetch_waterbody_layer_geojson")
    def test_waterbody_geometries_preserves_mws_uid_list_separately_from_mws_uid(
        self, mock_fetch
    ):
        from waterrejuvenation.utils import get_waterbody_geometries_data

        mock_fetch.return_value = (
            "ok",
            {
                "type": "FeatureCollection",
                "features": [
                    {
                        "type": "Feature",
                        "properties": {
                            "UID": "6433694",
                            "mws_uid_list": "13_110297|13_110298",
                            "area_ored": 0.68,
                        },
                        "geometry": {
                            "type": "Polygon",
                            "coordinates": [
                                [[75.0, 31.0], [75.01, 31.0], [75.01, 31.01], [75.0, 31.0]]
                            ],
                        },
                    }
                ],
            },
        )

        fc = get_waterbody_geometries_data(
            "Punjab", "Firozpur", "Zira", layer="waterbody"
        )
        self.assertEqual(len(fc["features"]), 1)
        props = fc["features"][0]["properties"]
        self.assertEqual(props["UID"], "6433694")
        self.assertNotIn("MWS_UID", props)
        self.assertEqual(props["mws_uid_list"], "13_110297|13_110298")


class WaterbodyV2ApiTestCase(TestCase):
    def setUp(self):
        self.client = APIClient()
        self.user = User.objects.create_user(
            username="wb_v2_tester",
            email="wb_v2_tester@example.com",
            password="password123",
        )
        self.api_key_obj, self.api_key = UserAPIKey.objects.create_key(
            user=self.user,
            name="wb-v2-test-key",
            expires_at=timezone.now() + timedelta(days=30),
        )
        self.api_key_obj.api_key = self.api_key
        self.api_key_obj.save()

    def _get(self, url_name, params=None, *, with_key=True):
        headers = {}
        if with_key:
            headers["HTTP_X_API_KEY"] = self.api_key
        return self.client.get(reverse(url_name), params or {}, **headers)


class WaterbodiesByAdminV2Tests(WaterbodyV2ApiTestCase):
    url_name = "generate_waterbodies_data_v2"

    def test_missing_api_key_returns_401(self):
        response = self._get(self.url_name, GEO, with_key=False)
        self.assertEqual(response.status_code, status.HTTP_401_UNAUTHORIZED)

    def test_missing_params_returns_400_error_envelope(self):
        response = self._get(self.url_name, {"state": "Rajasthan"})
        self.assertEqual(response.status_code, status.HTTP_400_BAD_REQUEST)
        assert_error_envelope(self, response.json())

    @patch("waterrejuvenation.api._load_or_generate_merged_data")
    def test_success_format(self, mock_load):
        mock_load.return_value = _merged_dataset()
        response = self._get(self.url_name, GEO)
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(response["Content-Type"].split(";")[0], "application/json")
        body = response.json()
        assert_success_envelope(self, body, extra_keys=("location",))
        self.assertEqual(
            body["location"],
            {"state": "RAJASTHAN", "district": "bhilwara", "tehsil": "mandalgarh"},
        )
        self.assertIsInstance(body["data"], list)
        self.assertEqual(len(body["data"]), 1)
        assert_waterbody_item(self, body["data"][0])

    @patch("waterrejuvenation.api._load_or_generate_merged_data", return_value=None)
    def test_unavailable_dataset_error_envelope(self, _mock_load):
        response = self._get(self.url_name, GEO)
        self.assertEqual(response.status_code, status.HTTP_404_NOT_FOUND)
        body = response.json()
        assert_error_envelope(self, body)
        self.assertEqual(body["code"], "DATA_NOT_GENERATED")
        self.assertEqual(body["layer"], "swb:surface_waterbodies_bhilwara_mandalgarh")
        self.assertIn("surface_waterbodies_bhilwara_mandalgarh", body["error_message"])


class WaterbodyByUidV2Tests(WaterbodyV2ApiTestCase):
    url_name = "generate_waterbody_data_v2"

    def test_missing_api_key_returns_401(self):
        response = self._get(self.url_name, {**GEO, "uid": UID}, with_key=False)
        self.assertEqual(response.status_code, status.HTTP_401_UNAUTHORIZED)

    def test_missing_uid_returns_400_error_envelope(self):
        response = self._get(self.url_name, GEO)
        self.assertEqual(response.status_code, status.HTTP_400_BAD_REQUEST)
        assert_error_envelope(self, response.json())

    @patch("waterrejuvenation.api._load_or_generate_merged_data")
    def test_success_format(self, mock_load):
        mock_load.return_value = _merged_dataset()
        response = self._get(self.url_name, {**GEO, "uid": UID})
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        body = response.json()
        assert_success_envelope(self, body, extra_keys=("location", "uid"))
        self.assertEqual(body["uid"], UID)
        self.assertEqual(body["location"]["tehsil"], "mandalgarh")
        assert_waterbody_item(self, body["data"])

    @patch("waterrejuvenation.api._load_or_generate_merged_data")
    def test_unknown_uid_returns_404_error_envelope(self, mock_load):
        mock_load.return_value = _merged_dataset()
        response = self._get(self.url_name, {**GEO, "uid": "99_99_99"})
        self.assertEqual(response.status_code, status.HTTP_404_NOT_FOUND)
        assert_error_envelope(self, response.json())


class WaterbodiesMultiWordAndGeoServerTests(WaterbodyV2ApiTestCase):
    """End-to-end tests for multi-word names, GEOSERVER_URL, and 404 vs 502 handling."""

    def setUp(self):
        super().setUp()
        self._tmpdir = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmpdir.cleanup)

    @staticmethod
    def _wfs_json_response(features):
        resp = MagicMock()
        resp.status_code = 200
        resp.text = json.dumps({"features": features})
        resp.json.return_value = {"features": features}
        return resp

    @patch("waterrejuvenation.api._save_to_mongo")
    @patch("waterrejuvenation.api._load_from_mongo", return_value=None)
    @patch("waterrejuvenation.utils.requests.get")
    def test_multi_word_district_uses_valid_gee_text_and_geoserver_url(
        self, mock_requests_get, _mock_load, _mock_save
    ):
        wb_props = {k: v for k, v in SAMPLE_WATERBODY.items() if k != "zoi_properties"}
        zoi_props = {"UID": UID, "extra_flag": 1}
        mock_requests_get.side_effect = [
            self._wfs_json_response([{"properties": wb_props}]),
            self._wfs_json_response([{"properties": zoi_props}]),
        ]

        with override_settings(
            MEDIA_ROOT=self._tmpdir.name,
            GEOSERVER_URL="https://uat-geoserver.example.org/geoserver/",
        ):
            params = {
                "state": "Karnataka",
                "district": "Chik Ballapur",
                "tehsil": "Chintamani",
            }
            admin_resp = self._get("generate_waterbodies_data_v2", params)
            self.assertEqual(admin_resp.status_code, status.HTTP_200_OK)
            admin_body = admin_resp.json()
            assert_success_envelope(self, admin_body, extra_keys=("location",))
            self.assertEqual(
                admin_body["location"],
                {
                    "state": "KARNATAKA",
                    "district": "chik_ballapur",
                    "tehsil": "chintamani",
                },
            )
            assert_waterbody_item(self, admin_body["data"][0])

            called_urls = [call.args[0] for call in mock_requests_get.call_args_list]
            self.assertEqual(len(called_urls), 2)
            self.assertTrue(
                called_urls[0].startswith(
                    "https://uat-geoserver.example.org/geoserver/swb/ows?"
                )
            )
            self.assertIn(
                "typeName=swb:surface_waterbodies_chik_ballapur_chintamani",
                called_urls[0],
            )
            self.assertIn(
                "typeName=swb:waterbodies_zoi_chik_ballapur_chintamani",
                called_urls[1],
            )
            for url in called_urls:
                self.assertNotIn("geoserver.core-stack.org:8443", url)

            # Single-waterbody route also succeeds for the same multi-word district.
            uid_resp = self._get(
                "generate_waterbody_data_v2", {**params, "uid": UID}
            )
            self.assertEqual(uid_resp.status_code, status.HTTP_200_OK)
            uid_body = uid_resp.json()
            assert_success_envelope(self, uid_body, extra_keys=("location", "uid"))
            self.assertEqual(uid_body["uid"], UID)
            assert_waterbody_item(self, uid_body["data"])

    @patch("waterrejuvenation.api._save_to_mongo")
    @patch("waterrejuvenation.api._load_from_mongo", return_value=None)
    @patch("waterrejuvenation.utils.requests.get")
    def test_missing_geoserver_layer_xml_service_exception_returns_404_data_not_generated(
        self, mock_requests_get, _mock_load, _mock_save
    ):
        xml_resp = MagicMock()
        xml_resp.status_code = 200
        xml_resp.text = (
            "<ServiceExceptionReport><ServiceException>"
            "Feature type swb:surface_waterbodies_chik_ballapur_chintamani unknown"
            "</ServiceException></ServiceExceptionReport>"
        )
        xml_resp.json.side_effect = ValueError("Not JSON")
        mock_requests_get.return_value = xml_resp

        with override_settings(
            MEDIA_ROOT=self._tmpdir.name,
            GEOSERVER_URL="https://uat-geoserver.example.org/geoserver/",
        ):
            response = self._get(
                "generate_waterbodies_data_v2",
                {
                    "state": "Karnataka",
                    "district": "Chik Ballapur",
                    "tehsil": "Chintamani",
                },
            )

        self.assertEqual(response.status_code, status.HTTP_404_NOT_FOUND)
        body = response.json()
        assert_error_envelope(self, body)
        self.assertEqual(body["code"], "DATA_NOT_GENERATED")
        self.assertEqual(
            body["layer"], "swb:surface_waterbodies_chik_ballapur_chintamani"
        )
        self.assertIn(
            "swb:surface_waterbodies_chik_ballapur_chintamani",
            body["error_message"],
        )

    @patch("waterrejuvenation.api._save_to_mongo")
    @patch("waterrejuvenation.api._load_from_mongo", return_value=None)
    @patch("waterrejuvenation.utils.requests.get")
    def test_missing_geoserver_layer_http_404_returns_404_data_not_generated(
        self, mock_requests_get, _mock_load, _mock_save
    ):
        not_found_resp = MagicMock()
        not_found_resp.status_code = 404
        not_found_resp.text = "Not Found"
        mock_requests_get.return_value = not_found_resp

        with override_settings(
            MEDIA_ROOT=self._tmpdir.name,
            GEOSERVER_URL="https://uat-geoserver.example.org/geoserver/",
        ):
            response = self._get(
                "generate_waterbody_data_v2",
                {
                    "state": "Uttar Pradesh",
                    "district": "Sant Kabir Nagar",
                    "tehsil": "Khalil Abad",
                    "uid": UID,
                },
            )

        self.assertEqual(response.status_code, status.HTTP_404_NOT_FOUND)
        body = response.json()
        assert_error_envelope(self, body)
        self.assertEqual(body["code"], "DATA_NOT_GENERATED")
        self.assertEqual(
            body["layer"], "swb:surface_waterbodies_sant_kabir_nagar_khalil_abad"
        )

    @patch("waterrejuvenation.api._save_to_mongo")
    @patch("waterrejuvenation.api._load_from_mongo", return_value=None)
    @patch(
        "waterrejuvenation.utils.requests.get",
        side_effect=requests.exceptions.ConnectionError("GeoServer unreachable"),
    )
    def test_geoserver_connection_error_still_returns_502(
        self, _mock_requests_get, _mock_load, _mock_save
    ):
        with override_settings(
            MEDIA_ROOT=self._tmpdir.name,
            GEOSERVER_URL="https://uat-geoserver.example.org/geoserver/",
        ):
            response = self._get(
                "generate_waterbodies_data_v2",
                {
                    "state": "Karnataka",
                    "district": "Chik Ballapur",
                    "tehsil": "Chintamani",
                },
            )

        self.assertEqual(response.status_code, status.HTTP_502_BAD_GATEWAY)
        body = response.json()
        assert_error_envelope(self, body)
