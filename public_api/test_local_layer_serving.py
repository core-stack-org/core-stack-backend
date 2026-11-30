"""Tests for signed local layer serving and get_generated_layer_urls routing."""

import tempfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch
from urllib.parse import parse_qs, urlparse

from django.test import RequestFactory, SimpleTestCase, override_settings

from computing.models import LayerType
from public_api.api import download_local_layer
from public_api.local_layer_serving import (
    build_local_layer_download_url,
    extract_relative_layer_path,
    verify_local_layer_signature,
)
from public_api.views import fetch_generated_layer_urls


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
        qs = self._signed_query_string(env_layer)
        request = self.factory.get(f"/api/v1/download_local_layer/?{qs}")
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
