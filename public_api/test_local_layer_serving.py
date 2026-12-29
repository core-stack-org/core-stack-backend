"""Tests for signed local layer serving and get_generated_layer_urls routing."""

import json
import sqlite3
import tempfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch
from urllib.parse import parse_qs, urlencode, urlparse

import requests
from django.test import RequestFactory, SimpleTestCase, override_settings

from computing.models import LayerType
from public_api.api import download_local_layer, query_local_layer
from public_api.local_layer_serving import (
    LocalLayerUpstreamError,
    build_local_layer_download_url,
    build_local_layer_query_url,
    compute_signature,
    extract_relative_layer_path,
    fetch_local_layer_features,
    local_layer_tls_verify,
    local_layer_url_expires_at,
    verify_local_layer_query_signature,
    verify_local_layer_signature,
)
from public_api.views import (
    LayerNotPublished,
    _get_soi_by_name,
    excel_file_exists,
    fetch_generated_layer_urls,
    filter_village_feature_collection,
    generate_mws_report_url,
    get_mws_geometries_data,
    get_mws_geometry,
    get_mws_json_from_kyl_indicator,
    get_mws_time_series_data,
    get_village_geometries_data,
)


def _fake_layer(
    *,
    layer_name="buldhana_kahamgaon_drought",
    dataset_name="Drought",
    workspace="drought",
    layer_type=LayerType.VECTOR,
    gee_asset_path="/storage/ssd2tb-01/cs-data/data/layers/maharashtra/buldhana/kahamgaon/drought/buldhana_kahamgaon_drought",
    is_sync_to_geoserver=False,
    is_generated_locally=True,
    layer_version="1.0",
    state_name="Maharashtra",
    district_name="Buldhana",
    tehsil_name="Kahamgaon",
):
    return SimpleNamespace(
        layer_name=layer_name,
        gee_asset_path=gee_asset_path,
        is_sync_to_geoserver=is_sync_to_geoserver,
        layer_version=layer_version,
        misc={"is_generated_locally": is_generated_locally},
        dataset=SimpleNamespace(
            name=dataset_name,
            workspace=workspace,
            layer_type=layer_type,
            misc={},
        ),
        state=SimpleNamespace(state_name=state_name),
        district=SimpleNamespace(district_name=district_name),
        block=SimpleNamespace(tehsil_name=tehsil_name),
    )


class LocalLayerPathAndSigningTests(SimpleTestCase):
    def test_extract_relative_layer_path(self):
        self.assertEqual(
            extract_relative_layer_path(
                "/storage/ssd2tb-01/cs-data/data/layers/maharashtra/buldhana/kahamgaon/drought/buldhana_kahamgaon_drought"
            ),
            "maharashtra/buldhana/kahamgaon/drought/buldhana_kahamgaon_drought",
        )
        self.assertEqual(
            extract_relative_layer_path(
                "data/layers/bihar/banka/banka/terrain/banka.tif"
            ),
            "bihar/banka/banka/terrain/banka.tif",
        )
        self.assertEqual(
            extract_relative_layer_path(
                "/home/corestk/developer/repos/core-stack-backend/data/hydrology/hydrology_local/punjab/firozpur/zira/deltaG_fortnight_firozpur_zira.gpkg"
            ),
            "hydrology/hydrology_local/punjab/firozpur/zira/deltaG_fortnight_firozpur_zira.gpkg",
        )
        self.assertIsNone(
            extract_relative_layer_path("projects/ee-corestackdev/assets/foo")
        )
        self.assertIsNone(extract_relative_layer_path("/etc/passwd"))
        self.assertIsNone(
            extract_relative_layer_path("maharashtra/../../etc/passwd")
        )
        self.assertIsNone(extract_relative_layer_path(""))

    @override_settings(
        LOCAL_LAYER_DOWNLOAD_BASE_URL="https://www.cse.iitd.ac.in/act4dws6",
        LOCAL_LAYER_SIGNING_SECRET="test-secret-key",
        LOCAL_LAYER_URL_TTL_SECONDS=3600,
    )
    def test_sign_and_verify_roundtrip(self):
        layer = _fake_layer()
        url = build_local_layer_download_url(layer, now=1_700_000_000)
        self.assertIsNotNone(url)
        self.assertTrue(
            url.startswith(
                "https://www.cse.iitd.ac.in/act4dws6/api/v1/download_local_layer/?"
            )
        )

        parsed = urlparse(url)
        params = {k: v[0] for k, v in parse_qs(parsed.query).items()}
        ok, err = verify_local_layer_signature(
            params, "test-secret-key", now=1_700_000_100
        )
        self.assertTrue(ok)
        self.assertIsNone(err)

        # Expired
        ok, err = verify_local_layer_signature(
            params, "test-secret-key", now=1_700_005_000
        )
        self.assertFalse(ok)
        self.assertIn("expired", err.lower())

        # Tampered path
        tampered = {**params, "path": "maharashtra/buldhana/kahamgaon/other.gpkg"}
        ok, err = verify_local_layer_signature(
            tampered, "test-secret-key", now=1_700_000_100
        )
        self.assertFalse(ok)
        self.assertIn("invalid", err.lower())

    @override_settings(
        LOCAL_LAYER_DOWNLOAD_BASE_URL="",
        LOCAL_LAYER_SIGNING_SECRET="test-secret-key",
    )
    def test_build_url_returns_none_when_unconfigured(self):
        self.assertIsNone(build_local_layer_download_url(_fake_layer()))

    @override_settings(
        LOCAL_LAYER_DOWNLOAD_BASE_URL="https://www.cse.iitd.ac.in/act4dws6",
        LOCAL_LAYER_SIGNING_SECRET="test-secret-key",
        LOCAL_LAYER_URL_TTL_SECONDS=0,
    )
    def test_non_expiring_url_when_ttl_is_zero(self):
        layer = _fake_layer()
        url_t1 = build_local_layer_download_url(layer, now=1_700_000_000)
        url_t2 = build_local_layer_download_url(layer, now=2_500_000_000)
        self.assertEqual(url_t1, url_t2)

        params = {k: v[0] for k, v in parse_qs(urlparse(url_t1).query).items()}
        self.assertEqual(params["exp"], "0")

        # Never expires even far in the future
        ok, err = verify_local_layer_signature(
            params, "test-secret-key", now=9_999_999_999
        )
        self.assertTrue(ok)
        self.assertIsNone(err)

        # Tampered path is still rejected
        tampered = {**params, "path": "maharashtra/buldhana/kahamgaon/other.gpkg"}
        ok, err = verify_local_layer_signature(
            tampered, "test-secret-key", now=1_700_000_000
        )
        self.assertFalse(ok)
        self.assertIn("invalid", err.lower())

        # Negative exp is rejected
        neg = {**params, "exp": "-1"}
        ok, err = verify_local_layer_signature(
            neg, "test-secret-key", now=1_700_000_000
        )
        self.assertFalse(ok)
        self.assertIn("invalid", err.lower())


class DownloadLocalLayerViewTests(SimpleTestCase):
    def setUp(self):
        self.factory = RequestFactory()
        self.tmpdir = tempfile.TemporaryDirectory()
        self.data_dir = Path(self.tmpdir.name)
        self.layers_dir = self.data_dir / "layers"
        self.layer_dir = (
            self.layers_dir / "maharashtra" / "buldhana" / "kahamgaon" / "drought"
        )
        self.layer_dir.mkdir(parents=True)
        self.gpkg_file = self.layer_dir / "buldhana_kahamgaon_drought.gpkg"
        self.gpkg_file.write_bytes(b"SQLite format 3\x00test-gpkg-bytes")

    def tearDown(self):
        self.tmpdir.cleanup()

    def _signed_query_string(self, layer=None):
        layer = layer or _fake_layer()
        url = build_local_layer_download_url(layer)
        return urlparse(url).query

    @override_settings(LOCAL_LAYER_SIGNING_SECRET="")
    def test_returns_503_when_secret_unconfigured(self):
        request = self.factory.get("/api/v1/download_local_layer/")
        response = download_local_layer(request)
        self.assertEqual(response.status_code, 503)

    @override_settings(LOCAL_LAYER_SIGNING_SECRET="test-secret")
    def test_returns_403_on_bad_signature(self):
        request = self.factory.get(
            "/api/v1/download_local_layer/?path=a/b.gpkg&exp=9999999999&sig=deadbeef"
        )
        response = download_local_layer(request)
        self.assertEqual(response.status_code, 403)

    @override_settings(
        LOCAL_LAYER_DOWNLOAD_BASE_URL="https://www.cse.iitd.ac.in/act4dws6",
        LOCAL_LAYER_SIGNING_SECRET="test-secret",
        LOCAL_LAYER_SENDFILE_HEADER="",
    )
    def test_streams_gpkg_with_extension_inference(self):
        qs = self._signed_query_string()
        request = self.factory.get(f"/api/v1/download_local_layer/?{qs}")
        with patch("computing.config_loader.DATA_DIR", str(self.data_dir)):
            response = download_local_layer(request)
            self.assertEqual(response.status_code, 200)
            self.assertEqual(
                response["Content-Type"], "application/geopackage+sqlite3"
            )
            self.assertIn(
                "buldhana_kahamgaon_drought.gpkg", response["Content-Disposition"]
            )
            body = b"".join(response.streaming_content)
            response.close()
            self.assertEqual(body, b"SQLite format 3\x00test-gpkg-bytes")

    @override_settings(
        LOCAL_LAYER_DOWNLOAD_BASE_URL="https://www.cse.iitd.ac.in/act4dws6",
        LOCAL_LAYER_SIGNING_SECRET="test-secret",
        LOCAL_LAYER_SENDFILE_HEADER="",
    )
    def test_head_returns_content_length(self):
        qs = self._signed_query_string()
        request = self.factory.head(f"/api/v1/download_local_layer/?{qs}")
        with patch("computing.config_loader.DATA_DIR", str(self.data_dir)):
            response = download_local_layer(request)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            int(response["Content-Length"]), len(b"SQLite format 3\x00test-gpkg-bytes")
        )

    @override_settings(
        LOCAL_LAYER_DOWNLOAD_BASE_URL="https://www.cse.iitd.ac.in/act4dws6",
        LOCAL_LAYER_SIGNING_SECRET="test-secret",
        LOCAL_LAYER_SENDFILE_HEADER="X-Sendfile",
    )
    def test_x_sendfile_mode(self):
        qs = self._signed_query_string()
        request = self.factory.get(f"/api/v1/download_local_layer/?{qs}")
        with patch("computing.config_loader.DATA_DIR", str(self.data_dir)):
            response = download_local_layer(request)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response["X-Sendfile"], str(self.gpkg_file.resolve()))

    @override_settings(
        LOCAL_LAYER_DOWNLOAD_BASE_URL="https://www.cse.iitd.ac.in/act4dws6",
        LOCAL_LAYER_SIGNING_SECRET="test-secret",
        LOCAL_LAYER_SENDFILE_HEADER="X-Accel-Redirect",
        LOCAL_LAYER_ACCEL_PREFIX="/internal_layers",
    )
    def test_x_accel_redirect_mode(self):
        qs = self._signed_query_string()
        request = self.factory.get(f"/api/v1/download_local_layer/?{qs}")
        with patch("computing.config_loader.DATA_DIR", str(self.data_dir)):
            response = download_local_layer(request)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            response["X-Accel-Redirect"],
            "/internal_layers/maharashtra/buldhana/kahamgaon/drought/buldhana_kahamgaon_drought.gpkg",
        )

    @override_settings(
        LOCAL_LAYER_DOWNLOAD_BASE_URL="https://www.cse.iitd.ac.in/act4dws6",
        LOCAL_LAYER_SIGNING_SECRET="test-secret",
    )
    def test_rejects_disallowed_extension_and_symlink_escape(self):
        secret_file = self.data_dir / "outside.gpkg"
        secret_file.write_bytes(b"secret")
        escape_link = self.layer_dir / "escape.gpkg"
        escape_link.symlink_to(secret_file)

        escaped_layer = _fake_layer(
            gee_asset_path="/storage/ssd2tb-01/cs-data/data/layers/maharashtra/buldhana/kahamgaon/drought/escape.gpkg"
        )
        qs = self._signed_query_string(escaped_layer)
        request = self.factory.get(f"/api/v1/download_local_layer/?{qs}")
        with patch("computing.config_loader.DATA_DIR", str(self.data_dir)):
            response = download_local_layer(request)
        self.assertEqual(response.status_code, 404)

        env_file = self.layer_dir / "secret.env"
        env_file.write_text("KEY=1")
        env_layer = _fake_layer(
            gee_asset_path="/storage/ssd2tb-01/cs-data/data/layers/maharashtra/buldhana/kahamgaon/drought/secret.env"
        )
        # Signer itself refuses to generate a download URL for disallowed extensions
        self.assertIsNone(build_local_layer_download_url(env_layer))
        # Defense-in-depth: even with a valid signature, download_local_layer returns 404
        env_params = {
            "path": "maharashtra/buldhana/kahamgaon/drought/secret.env",
            "state": "Maharashtra",
            "district": "Buldhana",
            "block": "Kahamgaon",
            "workspace": "drought",
            "layer_type": LayerType.VECTOR,
            "exp": "0",
        }
        env_params["sig"] = compute_signature(env_params, "test-secret")
        request = self.factory.get(
            f"/api/v1/download_local_layer/?{urlencode(env_params)}"
        )
        with patch("computing.config_loader.DATA_DIR", str(self.data_dir)):
            response = download_local_layer(request)
        self.assertEqual(response.status_code, 404)


class FetchGeneratedLayerUrlsRoutingTests(SimpleTestCase):
    def _mock_queryset(self, items):
        qs = MagicMock()
        qs.select_related.return_value = qs
        qs.filter.return_value = qs
        qs.exclude.return_value = qs
        qs.__iter__.return_value = iter(items)
        return qs

    @override_settings(
        LOCAL_LAYER_DOWNLOAD_BASE_URL="https://www.cse.iitd.ac.in/act4dws6",
        LOCAL_LAYER_SIGNING_SECRET="test-secret",
    )
    @patch("public_api.views.get_url", return_value="https://geoserver.example/wfs/synced")
    @patch("public_api.views.raster_tiff_download_url", return_value="https://geoserver.example/wcs/synced")
    @patch("public_api.views.Layer")
    @patch("public_api.views._get_soi_by_name")
    def test_routes_synced_to_geoserver_and_unsynced_local_to_signed_url(
        self, mock_soi, mock_layer_model, _mock_wcs, _mock_wfs
    ):
        mock_soi.side_effect = [
            SimpleNamespace(state_name="Maharashtra"),
            SimpleNamespace(district_name="Buldhana"),
            SimpleNamespace(tehsil_name="Kahamgaon"),
        ]
        synced_vec = _fake_layer(
            layer_name="synced_vec",
            is_sync_to_geoserver=True,
        )
        unsynced_local = _fake_layer(
            layer_name="local_only_drought",
            is_sync_to_geoserver=False,
            is_generated_locally=True,
        )
        unsynced_gee = _fake_layer(
            layer_name="unsynced_gee",
            gee_asset_path="projects/ee-corestackdev/assets/foo",
            is_sync_to_geoserver=False,
            is_generated_locally=False,
        )
        # Duplicate name at same version: synced should win over local-only
        dup_local = _fake_layer(
            layer_name="dup_layer",
            is_sync_to_geoserver=False,
            is_generated_locally=True,
            layer_version="1.0",
        )
        dup_synced = _fake_layer(
            layer_name="dup_layer",
            is_sync_to_geoserver=True,
            is_generated_locally=True,
            layer_version="1.0",
        )

        mock_layer_model.objects.filter.return_value = self._mock_queryset(
            [synced_vec, unsynced_local, unsynced_gee, dup_local, dup_synced]
        )

        results = fetch_generated_layer_urls("Maharashtra", "Buldhana", "Kahamgaon")
        by_name = {item["layer_name"]: item for item in results}

        self.assertEqual(
            by_name["synced_vec"]["layer_url"],
            "https://geoserver.example/wfs/synced",
        )
        self.assertTrue(
            by_name["local_only_drought"]["layer_url"].startswith(
                "https://www.cse.iitd.ac.in/act4dws6/api/v1/download_local_layer/?"
            )
        )
        self.assertNotIn("unsynced_gee", by_name)
        self.assertEqual(
            by_name["dup_layer"]["layer_url"],
            "https://geoserver.example/wfs/synced",
        )
        self.assertEqual(by_name["synced_vec"]["source"], "geoserver")
        self.assertEqual(by_name["synced_vec"]["delivery"], "wfs")
        self.assertEqual(by_name["local_only_drought"]["source"], "local")
        self.assertEqual(by_name["local_only_drought"]["delivery"], "download")
        # Host filesystem paths must be scrubbed from gee_asset_path
        self.assertIsNone(by_name["local_only_drought"]["gee_asset_path"])

    @override_settings(
        LOCAL_LAYER_DOWNLOAD_BASE_URL="https://www.cse.iitd.ac.in/act4dws6",
        LOCAL_LAYER_SIGNING_SECRET="test-secret",
        LOCAL_LAYER_URL_TTL_SECONDS=3600,
    )
    @patch("public_api.views.Layer")
    @patch("public_api.views._get_soi_by_name")
    def test_remote_s3_layer_is_skipped_and_local_reports_expiry_and_format(
        self, mock_soi, mock_layer_model
    ):
        mock_soi.side_effect = [
            SimpleNamespace(state_name="Uttar Pradesh"),
            SimpleNamespace(district_name="Jaunpur"),
            SimpleNamespace(tehsil_name="Badlapur"),
        ]
        s3_url = "https://corestack-farm-dataset.s3.ap-south-1.amazonaws.com/uttar pradesh/jaunpur/badlapur.pmtiles"
        farm = _fake_layer(
            layer_name="farm_boundaries",
            gee_asset_path=s3_url,
            is_sync_to_geoserver=False,
            is_generated_locally=True,
        )
        local = _fake_layer(
            layer_name="local_only_drought",
            gee_asset_path="/storage/ssd2tb-01/cs-data/layers/uttar_pradesh/jaunpur/badlapur/drought/drought.gpkg",
            is_sync_to_geoserver=False,
            is_generated_locally=True,
        )
        versioned = _fake_layer(
            layer_name="local_versioned",
            gee_asset_path="/storage/ssd2tb-01/cs-data/layers/uttar_pradesh/jaunpur/badlapur/drought/layer_v1.0",
            is_sync_to_geoserver=False,
            is_generated_locally=True,
        )
        mock_layer_model.objects.filter.return_value = self._mock_queryset(
            [farm, local, versioned]
        )

        by_name = {
            item["layer_name"]: item
            for item in fetch_generated_layer_urls("Uttar Pradesh", "Jaunpur", "Badlapur")
        }

        self.assertNotIn("farm_boundaries", by_name)
        self.assertEqual(by_name["local_only_drought"]["format"], "gpkg")
        self.assertIsNotNone(by_name["local_only_drought"]["expires_at"])
        self.assertIsNone(by_name["local_only_drought"]["gee_asset_path"])
        self.assertIsNone(by_name["local_versioned"]["format"])


class LocalLayerTlsAndErrorTests(SimpleTestCase):
    def test_tls_verify_setting_parsing(self):
        for raw, expected in (
            ("true", True),
            ("", True),
            ("false", False),
            ("0", False),
            (False, False),
            ("/etc/core-stack/iitd-ca.pem", "/etc/core-stack/iitd-ca.pem"),
        ):
            with self.subTest(raw=raw), override_settings(LOCAL_LAYER_TLS_VERIFY=raw):
                self.assertEqual(local_layer_tls_verify(), expected)

    def test_expires_at_from_signed_url(self):
        self.assertIsNone(local_layer_url_expires_at("https://h/x?exp=0&sig=a"))
        self.assertEqual(
            local_layer_url_expires_at("https://h/x?exp=1796127379&sig=a"),
            1796127379,
        )

    def test_remote_url_and_disallowed_extension_rejected(self):
        self.assertIsNone(
            extract_relative_layer_path(
                "https://corestack-farm-dataset.s3.amazonaws.com/a/b.pmtiles"
            )
        )
        self.assertIsNone(extract_relative_layer_path("s3://bucket/a/b.gpkg"))
        with override_settings(
            LOCAL_LAYER_DOWNLOAD_BASE_URL="https://www.cse.iitd.ac.in/act4dws6",
            LOCAL_LAYER_SIGNING_SECRET="test-secret",
        ):
            self.assertIsNone(
                build_local_layer_download_url(
                    _fake_layer(
                        gee_asset_path="/storage/ssd2tb-01/cs-data/layers/a/b/c.pmtiles"
                    )
                )
            )

    @override_settings(
        LOCAL_LAYER_DOWNLOAD_BASE_URL="https://www.cse.iitd.ac.in/act4dws6",
        LOCAL_LAYER_SIGNING_SECRET="test-secret",
        LOCAL_LAYER_TLS_VERIFY="/etc/core-stack/iitd-ca.pem",
    )
    @patch(
        "public_api.local_layer_serving.resolve_queryable_local_file",
        return_value=(None, None),
    )
    @patch("public_api.local_layer_serving.requests.get")
    def test_upstream_tls_failure_uses_bundle_and_hides_signed_url(
        self, mock_get, _mock_resolve
    ):
        mock_get.side_effect = requests.exceptions.SSLError(
            "HTTPSConnectionPool(host='www.cse.iitd.ac.in'): /act4dws6/api/v1/query_local_layer/?sig=deadbeef"
        )
        with self.assertLogs("public_api.local_layer_serving", level="WARNING") as cm:
            with self.assertRaises(LocalLayerUpstreamError) as ctx:
                fetch_local_layer_features(
                    "maharashtra/buldhana/lonar/hydrology/x.gpkg", uid="4_106034"
                )

        self.assertEqual(
            mock_get.call_args.kwargs["verify"], "/etc/core-stack/iitd-ca.pem"
        )
        message = str(ctx.exception)
        self.assertEqual(message, "TLS verification failed for the local layer service.")
        self.assertNotIn("sig=", message)
        self.assertNotIn("query_local_layer", message)
        # Signature must also be redacted in server warning logs
        self.assertTrue(any("sig=<redacted>" in line for line in cm.output))
        self.assertFalse(any("deadbeef" in line for line in cm.output))


def _create_sample_fortnight_gpkg(path: Path):
    conn = sqlite3.connect(str(path))
    try:
        conn.execute(
            "CREATE TABLE gpkg_contents (table_name TEXT, data_type TEXT)"
        )
        conn.execute(
            "CREATE TABLE gpkg_geometry_columns (table_name TEXT, column_name TEXT)"
        )
        conn.execute(
            'CREATE TABLE deltaG_fortnight (fid INTEGER PRIMARY KEY, geom BLOB, uid TEXT, "2024-01-01" TEXT, "2024-01-16" TEXT)'
        )
        conn.execute(
            "INSERT INTO gpkg_contents VALUES ('deltaG_fortnight', 'features')"
        )
        conn.execute(
            "INSERT INTO gpkg_geometry_columns VALUES ('deltaG_fortnight', 'geom')"
        )
        conn.execute(
            "INSERT INTO deltaG_fortnight VALUES (1, X'00', '12_1001', ?, ?)",
            (
                json.dumps({"ET": 2.5, "RunOff": 1.25, "Precipitation": 10.0}),
                json.dumps({"ET": 3.0, "RunOff": 0.5, "Precipitation": 4.2}),
            ),
        )
        conn.execute(
            "INSERT INTO deltaG_fortnight VALUES (2, X'00', '12_1002', ?, ?)",
            (
                json.dumps({"ET": 9.9, "RunOff": 8.8, "Precipitation": 7.7}),
                json.dumps({"ET": 6.6, "RunOff": 5.5, "Precipitation": 4.4}),
            ),
        )
        conn.commit()
    finally:
        conn.close()


class QueryLocalLayerEndpointTests(SimpleTestCase):
    def setUp(self):
        self.factory = RequestFactory()
        self.tmpdir = tempfile.TemporaryDirectory()
        self.data_dir = Path(self.tmpdir.name)
        self.hydro_dir = (
            self.data_dir
            / "layers"
            / "maharashtra"
            / "buldhana"
            / "kahamgaon"
            / "hydrology"
        )
        self.hydro_dir.mkdir(parents=True)
        self.gpkg_path = self.hydro_dir / "deltaG_fortnight_buldhana_kahamgaon.gpkg"
        _create_sample_fortnight_gpkg(self.gpkg_path)

        self.mws_dir = (
            self.data_dir
            / "base_layers"
            / "tehsil_mws"
            / "maharashtra"
            / "buldhana"
            / "kahamgaon"
        )
        self.mws_dir.mkdir(parents=True)
        (self.mws_dir / "filtered_mws_buldhana_kahamgaon_uid.geojson").write_text(
            json.dumps(
                {
                    "type": "FeatureCollection",
                    "features": [
                        {
                            "type": "Feature",
                            "properties": {"uid": "12_1001", "extra": "drop"},
                            "geometry": {
                                "type": "Polygon",
                                "coordinates": [
                                    [[76.0, 20.0], [76.1, 20.0], [76.1, 20.1], [76.0, 20.0]]
                                ],
                            },
                        },
                        {
                            "type": "Feature",
                            "properties": {"uid": "12_1002", "extra": "keep"},
                            "geometry": {
                                "type": "Polygon",
                                "coordinates": [
                                    [[76.2, 20.0], [76.3, 20.0], [76.3, 20.1], [76.2, 20.0]]
                                ],
                            },
                        },
                    ],
                }
            ),
            encoding="utf-8",
        )

    def tearDown(self):
        self.tmpdir.cleanup()

    @override_settings(
        LOCAL_LAYER_DOWNLOAD_BASE_URL="https://www.cse.iitd.ac.in/act4dws6",
        LOCAL_LAYER_SIGNING_SECRET="query-secret",
    )
    def test_query_gpkg_by_uid_without_geometry(self):
        url = build_local_layer_query_url(
            "maharashtra/buldhana/kahamgaon/hydrology/deltaG_fortnight_buldhana_kahamgaon.gpkg",
            state="Maharashtra",
            district="Buldhana",
            block="Kahamgaon",
            workspace="mws_layers",
            uid="12_1001",
            include_geom=False,
        )
        qs = urlparse(url).query
        ok, err = verify_local_layer_query_signature(
            {k: v[0] for k, v in parse_qs(qs).items()}, "query-secret"
        )
        self.assertTrue(ok, err)

        request = self.factory.get(f"/api/v1/query_local_layer/?{qs}")
        with patch("computing.config_loader.DATA_DIR", str(self.data_dir)):
            response = query_local_layer(request)

        self.assertEqual(response.status_code, 200)
        body = json.loads(response.content)
        self.assertEqual(body["type"], "FeatureCollection")
        self.assertEqual(len(body["features"]), 1)
        feat = body["features"][0]
        self.assertIsNone(feat["geometry"])
        self.assertEqual(feat["properties"]["uid"], "12_1001")
        self.assertNotIn("fid", feat["properties"])
        self.assertNotIn("geom", feat["properties"])
        self.assertEqual(json.loads(feat["properties"]["2024-01-01"])["ET"], 2.5)

    @override_settings(
        LOCAL_LAYER_DOWNLOAD_BASE_URL="https://www.cse.iitd.ac.in/act4dws6",
        LOCAL_LAYER_SIGNING_SECRET="query-secret",
    )
    def test_query_base_layer_mws_geojson_and_reject_disallowed_base_dir(self):
        url = build_local_layer_query_url(
            "base_layers/tehsil_mws/maharashtra/buldhana/kahamgaon/filtered_mws_buldhana_kahamgaon_uid.geojson",
            uid="12_1001",
            include_geom=True,
            properties="uid",
        )
        request = self.factory.get(f"/api/v1/query_local_layer/?{urlparse(url).query}")
        with patch("computing.config_loader.DATA_DIR", str(self.data_dir)):
            response = query_local_layer(request)
        self.assertEqual(response.status_code, 200)
        body = json.loads(response.content)
        self.assertEqual(len(body["features"]), 1)
        self.assertEqual(body["features"][0]["properties"], {"uid": "12_1001"})
        self.assertEqual(body["features"][0]["geometry"]["type"], "Polygon")

        # File directly under base_layers/ (outside allowed subdirs) must be rejected
        secret_geojson = self.data_dir / "base_layers" / "secret.geojson"
        secret_geojson.write_text('{"type": "FeatureCollection", "features": []}')
        bad_url = build_local_layer_query_url("base_layers/secret.geojson")
        bad_req = self.factory.get(
            f"/api/v1/query_local_layer/?{urlparse(bad_url).query}"
        )
        with patch("computing.config_loader.DATA_DIR", str(self.data_dir)):
            bad_resp = query_local_layer(bad_req)
        self.assertEqual(bad_resp.status_code, 404)

    @override_settings(LOCAL_LAYER_SIGNING_SECRET="query-secret")
    def test_query_rejects_bad_signature(self):
        request = self.factory.get(
            "/api/v1/query_local_layer/?path=a/b.gpkg&exp=0&sig=deadbeef"
        )
        response = query_local_layer(request)
        self.assertEqual(response.status_code, 403)


class LocalFallbackAndDataDirTests(SimpleTestCase):
    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        self.data_dir = Path(self.tmpdir.name) / "data_root"
        self.excel_root = Path(self.tmpdir.name) / "legacy_root"
        self.data_dir.mkdir(parents=True)
        self.excel_root.mkdir(parents=True)

    def tearDown(self):
        self.tmpdir.cleanup()

    def test_stats_excel_prefers_data_dir_and_accepts_json_only(self):
        stats_dir = self.data_dir / "stats_excel_files" / "BIHAR" / "BANKA"
        stats_dir.mkdir(parents=True)
        (stats_dir / "banka_banka.json").write_text(
            json.dumps({"mws": [{"uid": "12_1001"}]}), encoding="utf-8"
        )
        (stats_dir / "banka_banka_KYL_filter_data.json").write_text(
            json.dumps([{"mws_id": "12_1001", "avg_precipitation": 950.5}]),
            encoding="utf-8",
        )

        with patch("public_api.views.DATA_DIR", self.data_dir), patch(
            "public_api.views.EXCEL_PATH", str(self.excel_root)
        ):
            path, exists = excel_file_exists("bihar", "banka", "banka")
            self.assertTrue(exists)
            self.assertTrue(path.startswith(str(self.data_dir)))

            kyl = get_mws_json_from_kyl_indicator("bihar", "banka", "banka", "12_1001")
            self.assertIsInstance(kyl, list)
            self.assertEqual(len(kyl), 1)
            self.assertEqual(kyl[0]["avg_precipitation"], 950.5)

            # generate_mws_report_url validates mws_id locally without calling GEE
            with patch("public_api.views.ee_initialize") as mock_ee:
                result, err = generate_mws_report_url(
                    "bihar", "banka", "banka", "12_1001", "https://api.example"
                )
                self.assertIsNone(err)
                self.assertIn("uid=12_1001", result["Mws_report_url"])
                mock_ee.assert_not_called()

                bad_result, bad_err = generate_mws_report_url(
                    "bihar", "banka", "banka", "99_9999", "https://api.example"
                )
                self.assertIsNone(bad_result)
                self.assertEqual(bad_err.status_code, 404)
                mock_ee.assert_not_called()

    @patch("public_api.views.wfs_get_features", side_effect=LayerNotPublished("missing"))
    @patch("public_api.views.Layer")
    @patch("public_api.views._get_soi_by_name")
    def test_get_mws_time_series_falls_back_to_local_gpkg(
        self, mock_soi, mock_layer_model, _mock_wfs
    ):
        mock_soi.side_effect = [
            SimpleNamespace(state_name="Maharashtra"),
            SimpleNamespace(district_name="Buldhana"),
            SimpleNamespace(tehsil_name="Kahamgaon"),
        ]
        qs = MagicMock()
        qs.exclude.return_value = qs
        qs.exists.return_value = False
        qs.order_by.return_value = qs
        qs.first.return_value = None
        mock_layer_model.objects.filter.return_value = qs

        hydro_dir = (
            self.data_dir
            / "layers"
            / "maharashtra"
            / "buldhana"
            / "kahamgaon"
            / "hydrology"
        )
        hydro_dir.mkdir(parents=True)
        _create_sample_fortnight_gpkg(
            hydro_dir / "deltaG_fortnight_buldhana_kahamgaon.gpkg"
        )

        with patch("computing.config_loader.DATA_DIR", str(self.data_dir)):
            result = get_mws_time_series_data(
                "maharashtra", "buldhana", "kahamgaon", "12_1001"
            )

        self.assertEqual(result["mws_id"], "12_1001")
        self.assertEqual(len(result["time_series"]), 2)
        self.assertEqual(result["time_series"][0]["date"], "2024-01-01")
        self.assertEqual(result["time_series"][0]["et"], 2.5)
        self.assertEqual(result["time_series"][0]["runoff"], 1.25)
        self.assertEqual(result["time_series"][0]["precipitation"], 10.0)
        self.assertIsNone(result["time_series"][0]["ndvi_crop"])

    @patch("public_api.views.wfs_get_features", side_effect=LayerNotPublished("missing"))
    def test_mws_and_village_geometries_fall_back_to_local_layers(self, _mock_wfs):
        mws_dir = (
            self.data_dir
            / "base_layers"
            / "tehsil_mws"
            / "maharashtra"
            / "buldhana"
            / "kahamgaon"
        )
        mws_dir.mkdir(parents=True)
        (mws_dir / "filtered_mws_buldhana_kahamgaon_uid.geojson").write_text(
            json.dumps(
                {
                    "type": "FeatureCollection",
                    "features": [
                        {
                            "type": "Feature",
                            "properties": {"uid": "12_1001"},
                            "geometry": {
                                "type": "Polygon",
                                "coordinates": [
                                    [[76.0, 20.0], [76.1, 20.0], [76.1, 20.1], [76.0, 20.0]]
                                ],
                            },
                        }
                    ],
                }
            ),
            encoding="utf-8",
        )

        vil_dir = (
            self.data_dir
            / "base_layers"
            / "admin-boundary"
            / "output"
            / "maharashtra"
            / "buldhana"
            / "kahamgaon"
        )
        vil_dir.mkdir(parents=True)
        (vil_dir / "buldhana_kahamgaon.geojson").write_text(
            json.dumps(
                {
                    "type": "FeatureCollection",
                    "features": [
                        {
                            "type": "Feature",
                            "properties": {"vill_ID": "501", "vill_name": "Rampur"},
                            "geometry": {
                                "type": "Polygon",
                                "coordinates": [
                                    [[76.0, 20.0], [76.1, 20.0], [76.1, 20.1], [76.0, 20.0]]
                                ],
                            },
                        }
                    ],
                }
            ),
            encoding="utf-8",
        )

        with patch("computing.config_loader.DATA_DIR", str(self.data_dir)):
            ok_mws, mws_fc = get_mws_geometries_data(
                "maharashtra", "buldhana", "kahamgaon"
            )
            self.assertTrue(ok_mws)
            self.assertEqual(len(mws_fc["features"]), 1)
            self.assertEqual(mws_fc["features"][0]["properties"]["uid"], "12_1001")

            with patch("public_api.views.ee_initialize") as mock_ee:
                single, err = get_mws_geometry(
                    "maharashtra", "buldhana", "kahamgaon", mws_id="12_1001"
                )
                self.assertIsNone(err)
                self.assertEqual(single["uid"], "12_1001")
                self.assertEqual(single["geometry"]["type"], "Polygon")
                mock_ee.assert_not_called()

            ok_vil, vil_fc = get_village_geometries_data(
                "maharashtra", "buldhana", "kahamgaon"
            )
            self.assertTrue(ok_vil)
            self.assertEqual(len(vil_fc["features"]), 1)
            self.assertEqual(vil_fc["features"][0]["properties"]["vill_ID"], "501")

    @patch("public_api.views.wfs_get_features", side_effect=LayerNotPublished("missing"))
    def test_village_geometries_normalizes_float_vill_id_and_filters(self, _mock_wfs):
        from public_api.local_layer_serving import query_local_layer_file

        vil_dir = (
            self.data_dir
            / "base_layers"
            / "admin-boundary"
            / "output"
            / "uttarakhand"
            / "almora"
            / "almora"
        )
        vil_dir.mkdir(parents=True)
        vil_file = vil_dir / "almora_almora.geojson"
        vil_file.write_text(
            json.dumps(
                {
                    "type": "FeatureCollection",
                    "features": [
                        {
                            "type": "Feature",
                            "properties": {"vill_ID": 51222.0, "vill_name": "REGARIYA"},
                            "geometry": {
                                "type": "Polygon",
                                "coordinates": [
                                    [[79.6, 29.6], [79.7, 29.6], [79.7, 29.7], [79.6, 29.6]]
                                ],
                            },
                        },
                        {
                            "type": "Feature",
                            "properties": {"vill_ID": 0.0, "vill_name": "FOREST"},
                            "geometry": {
                                "type": "Polygon",
                                "coordinates": [
                                    [[79.6, 29.6], [79.7, 29.6], [79.7, 29.7], [79.6, 29.6]]
                                ],
                            },
                        },
                    ],
                }
            ),
            encoding="utf-8",
        )

        with patch("computing.config_loader.DATA_DIR", str(self.data_dir)):
            ok_vil, vil_fc = get_village_geometries_data("uttarakhand", "almora", "almora")
            self.assertTrue(ok_vil)
            self.assertEqual(vil_fc["features"][0]["properties"]["vill_ID"], "51222")

            filtered = filter_village_feature_collection(vil_fc, "51222")
            self.assertEqual(len(filtered["features"]), 1)
            self.assertEqual(filtered["features"][0]["properties"]["vill_name"], "REGARIYA")

            # Also verify raw un-normalized float vill_ID matches directly
            raw_fc = {"type": "FeatureCollection", "features": [{"properties": {"vill_ID": 51222.0}}]}
            self.assertEqual(len(filter_village_feature_collection(raw_fc, "51222")["features"]), 1)

            # Direct query_local_layer_file with uid="51222" matches float vill_ID
            direct_fc = query_local_layer_file(vil_file, uid="51222", include_geom=True)
            self.assertEqual(len(direct_fc["features"]), 1)

    def test_get_soi_by_name_matches_punctuated_names_via_slug_fallback(self):
        class FakeDoesNotExist(Exception):
            pass

        sas_nagar = SimpleNamespace(district_name="Sas Nagar (Sahibzada Ajit Singh Nagar)")
        firozpur = SimpleNamespace(district_name="Firozpur")

        class FakeQuerySet(list):
            def first(self):
                return self[0] if self else None

        class FakeManager:
            def filter(self, **kwargs):
                if "district_name__iexact" in kwargs:
                    return FakeQuerySet([])
                return FakeQuerySet([firozpur, sas_nagar])

        class FakeDistrictModel:
            DoesNotExist = FakeDoesNotExist
            objects = FakeManager()

        matched = _get_soi_by_name(
            FakeDistrictModel,
            "district_name",
            "sas_nagar_sahibzada_ajit_singh_nagar",
            state=SimpleNamespace(id=1),
        )
        self.assertIs(matched, sas_nagar)
