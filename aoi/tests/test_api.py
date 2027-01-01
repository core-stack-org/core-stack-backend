"""The public API, as the portal and scripts call it."""

import io
import json
import zipfile
from unittest import mock

import requests
from django.contrib.staticfiles import finders
from django.core.files.uploadedfile import SimpleUploadedFile
from django.db import connection
from django.test import SimpleTestCase, TestCase, override_settings
from django.test.utils import CaptureQueriesContext
from google.auth import exceptions as google_exceptions
from rest_framework.test import APIClient, APIRequestFactory

from aoi import orchestration, worker_views
from aoi.auth import GOOGLE_KEYS, GoogleKeysRequest, user_for_google_identity
from aoi.models import Aoi, AoiFile, AoiProject, AoiRun, AoiStep
from aoi.tests.helpers import TempDataMixin, square
from geoadmin.models import UserAPIKey

V2 = "/api/v2"


class ApiTestCase(TempDataMixin, TestCase):
    def setUp(self):
        super().setUp()
        self.alice = user_for_google_identity("alice-sub", "alice@example.org")
        self.bob = user_for_google_identity("bob-sub", "bob@example.org")
        self.client = APIClient()
        self.client.force_login(self.alice, backend="django.contrib.auth.backends.ModelBackend")
        self.anon = APIClient()
        self.bob_client = APIClient()
        self.bob_client.force_login(self.bob, backend="django.contrib.auth.backends.ModelBackend")

    def register(self, client=None, geojson=None, **fields):
        body = {"name": "Test", "geometry": geojson or square(), "datasets": ["dem_raster"], **fields}
        return (client or self.client).post(f"{V2}/aois/", body, format="json")

    def data(self, response):
        return response.json()["data"]


class SignInTests(ApiTestCase):
    def test_me_when_signed_out(self):
        response = self.anon.get(f"{V2}/auth/me/")
        self.assertEqual(self.data(response), {"authenticated": False})

    @override_settings(AOI_DEV_LOGIN=True)
    def test_dev_sign_in_needs_the_csrf_token(self):
        client = APIClient(enforce_csrf_checks=True)
        refused = client.post(f"{V2}/auth/dev/", {"email": "carol@example.org"}, format="json")
        self.assertEqual(refused.status_code, 403)

        portal = client.get("/")
        self.assertEqual(portal.status_code, 200)
        token = client.cookies["aoi_csrftoken"].value
        response = client.post(
            f"{V2}/auth/dev/", {"email": "Carol@Example.org"}, format="json", HTTP_X_CSRFTOKEN=token
        )
        self.assertEqual(response.status_code, 200, response.content)
        me = self.data(client.get(f"{V2}/auth/me/"))
        self.assertEqual((me["authenticated"], me["via"], me["user"]["email"]), (True, "session", "carol@example.org"))

    @override_settings(AOI_DEV_LOGIN=False)
    def test_dev_sign_in_can_be_off(self):
        response = self.anon.post(f"{V2}/auth/dev/", {"email": "carol@example.org"}, format="json")
        self.assertEqual(response.status_code, 401)

    def test_portal_files_are_there(self):
        html = self.anon.get("/").content.decode()
        for name in ("portal.js", "portal.css", "vendor/ol-10.4.0/ol.js", "vendor/ol-10.4.0/ol.css"):
            self.assertIn(f"/static/aoi/{name}", html)
            self.assertIsNotNone(finders.find(f"aoi/{name}"), name)

    def test_google_sign_in_checks_the_token(self):
        claims = {"sub": "g-1", "email": "Dana@Example.org", "email_verified": True,
                  "iss": "accounts.google.com", "given_name": "Dana"}
        with override_settings(GOOGLE_CLIENT_ID="client-id"), \
                mock.patch("google.oauth2.id_token.verify_oauth2_token", return_value=claims) as verify:
            response = self.anon.post(f"{V2}/auth/google/", {"credential": "token"}, format="json")
        self.assertEqual(response.status_code, 200, response.content)
        self.assertIs(verify.call_args.args[1], GOOGLE_KEYS)
        self.assertEqual(verify.call_args.args[2], "client-id")
        self.assertEqual(self.data(response)["email"], "dana@example.org")

    def test_unverified_google_email_is_refused(self):
        claims = {"sub": "g-2", "email": "e@example.org", "email_verified": False, "iss": "accounts.google.com"}
        with override_settings(GOOGLE_CLIENT_ID="client-id"), \
                mock.patch("google.oauth2.id_token.verify_oauth2_token", return_value=claims):
            response = self.anon.post(f"{V2}/auth/google/", {"credential": "token"}, format="json")
        self.assertEqual(response.status_code, 401)

    def test_google_auth_refusals_are_invalid_tokens(self):
        wrong_issuer = google_exceptions.GoogleAuthError("Wrong issuer")
        with override_settings(GOOGLE_CLIENT_ID="client-id"), \
                mock.patch("google.oauth2.id_token.verify_oauth2_token", side_effect=wrong_issuer):
            response = self.anon.post(f"{V2}/auth/google/", {"credential": "token"}, format="json")
        self.assertEqual(response.status_code, 401)
        self.assertIn("Invalid Google token", response.content.decode())

    def test_google_out_of_reach_is_the_servers_fault(self):
        unreachable = google_exceptions.TransportError("Network is unreachable")
        with override_settings(GOOGLE_CLIENT_ID="client-id"), \
                mock.patch("google.oauth2.id_token.verify_oauth2_token", side_effect=unreachable), \
                self.assertLogs("aoi.auth", "ERROR"):
            response = self.anon.post(f"{V2}/auth/google/", {"credential": "token"}, format="json")
        self.assertEqual(response.status_code, 503)
        self.assertFalse(self.data(self.anon.get(f"{V2}/auth/me/"))["authenticated"])

    def test_portal_lets_the_google_popup_reply(self):
        response = self.anon.get("/")
        self.assertEqual(response["Cross-Origin-Opener-Policy"], "same-origin-allow-popups")
        self.assertEqual(response["Referrer-Policy"], "strict-origin-when-cross-origin")

    def test_sign_out(self):
        self.assertEqual(self.client.post(f"{V2}/auth/logout/").status_code, 200)
        self.assertFalse(self.data(self.client.get(f"{V2}/auth/me/"))["authenticated"])


def google_reply(cache_control="public, max-age=100, must-revalidate", status=200):
    reply = requests.Response()
    reply.status_code = status
    reply.headers["Cache-Control"] = cache_control
    reply._content = b"{}"
    return reply


class GoogleKeysTests(SimpleTestCase):
    """Fetching Google's sign-in keys: through the proxy, kept for max-age."""

    CERTS = "https://www.googleapis.com/oauth2/v1/certs"

    def setUp(self):
        self.now = 1000.0
        clock = mock.patch("aoi.auth.time.monotonic", side_effect=lambda: self.now)
        clock.start()
        self.addCleanup(clock.stop)

    def fetch(self, keys, reply):
        with mock.patch("requests.Session.request", return_value=reply) as request:
            response = keys(self.CERTS, method="GET")
        return response, request

    @override_settings(AOI_GOOGLE_PROXY="http://proxy.example:3128")
    def test_keys_come_through_the_proxy_and_are_kept_for_max_age(self):
        keys = GoogleKeysRequest()
        response, request = self.fetch(keys, google_reply())
        self.assertEqual((response.status, response.data), (200, b"{}"))
        self.assertEqual(request.call_args.args, ("GET", self.CERTS))
        self.assertEqual(request.call_args.kwargs["proxies"],
                         {"http": "http://proxy.example:3128", "https": "http://proxy.example:3128"})
        self.assertEqual(request.call_args.kwargs["timeout"], (2, 10))

        self.now = 1099.0
        _, request = self.fetch(keys, google_reply())
        request.assert_not_called()

        self.now = 1100.5
        _, request = self.fetch(keys, google_reply())
        request.assert_called_once()

    @override_settings(AOI_GOOGLE_PROXY="")
    def test_no_proxy_setting_and_replies_not_to_keep(self):
        keys = GoogleKeysRequest()
        _, request = self.fetch(keys, google_reply(cache_control="no-cache"))
        self.assertNotIn("proxies", request.call_args.kwargs)
        _, request = self.fetch(keys, google_reply(status=500))
        request.assert_called_once()
        _, request = self.fetch(keys, google_reply())
        request.assert_called_once()


class RegisterTests(ApiTestCase):
    def test_register_with_geojson(self):
        response = self.register()
        self.assertEqual(response.status_code, 201, response.content)
        body = self.data(response)
        aoi = Aoi.objects.get(uid=body["aoi"]["uid"])
        self.assertTrue(aoi.geometry_path.exists())
        self.assertEqual(aoi.status, Aoi.Status.QUEUED)
        self.assertEqual(
            [s["dataset"] for s in body["run"]["steps"]], ["aoi_overlap", "dem_raster", "aoi_finalize"]
        )
        self.assertEqual(body["run"]["executor"], "local")

    def test_the_same_boundary_returns_the_existing_aoi(self):
        first = self.data(self.register())["aoi"]["uid"]
        response = self.register(name="Again")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(self.data(response)["aoi"]["uid"], first)
        self.assertTrue(self.data(response)["duplicate"])
        # Another user's identical boundary is their own AOI.
        self.assertEqual(self.register(client=self.bob_client).status_code, 201)

    def test_register_with_a_file(self):
        upload = SimpleUploadedFile("my-farm.geojson", json.dumps(square()).encode())
        response = self.client.post(
            f"{V2}/aois/", {"file": upload, "datasets": ["dem_raster", "rivers"]}, format="multipart"
        )
        self.assertEqual(response.status_code, 201, response.content)
        body = self.data(response)
        self.assertEqual(body["aoi"]["name"], "my-farm")
        self.assertEqual(body["run"]["datasets"], ["dem_raster", "rivers"])

    def test_bad_boundaries_are_explained(self):
        response = self.register(geojson=square(x=10.0, y=50.0))
        self.assertEqual(response.status_code, 400)
        self.assertIn("outside India", response.json()["error_message"])

    def test_unknown_datasets_are_refused(self):
        response = self.register(datasets=["nope"])
        self.assertEqual(response.status_code, 400)
        self.assertIn("nope", response.json()["error_message"])

    def test_no_datasets_means_every_available_one(self):
        catalog = {"layers": {"dem_raster": {"available": True}, "rivers": {"available": False}}, "overlap": {}}
        with mock.patch.object(orchestration, "worker_datasets", return_value=catalog):
            response = self.register(datasets=[])
        # Layers the worker does not list are unavailable too.
        self.assertEqual(self.data(response)["run"]["datasets"], ["dem_raster"])

    @override_settings(AOI_DAILY_QUOTA=1)
    def test_daily_quota(self):
        self.assertEqual(self.register().status_code, 201)
        response = self.register(geojson=square(x=77.3))
        self.assertEqual(response.status_code, 429)

    @override_settings(AOI_ACTIVE_QUOTA=1)
    def test_active_run_quota(self):
        self.assertEqual(self.register().status_code, 201)
        self.assertEqual(self.register(geojson=square(x=77.3)).status_code, 429)

    def test_signed_out_cannot_register(self):
        self.assertIn(self.register(client=self.anon).status_code, (401, 403))

    def test_the_run_is_handed_over_after_commit(self):
        with mock.patch.object(orchestration, "dispatch") as dispatch, \
                self.captureOnCommitCallbacks(execute=True):
            body = self.data(self.register())
        dispatch.assert_called_once()
        self.assertEqual(dispatch.call_args.args[0].uid, body["run"]["uid"])


class AccessTests(ApiTestCase):
    def setUp(self):
        super().setUp()
        self.uid = self.data(self.register())["aoi"]["uid"]

    def test_private_aois_are_invisible_to_others(self):
        for client in (self.anon, self.bob_client):
            for path in ("", "status/", "layers/"):
                self.assertEqual(client.get(f"{V2}/aois/{self.uid}/{path}").status_code, 404)
        self.assertEqual(self.data(self.bob_client.get(f"{V2}/aois/")), {"my_aois": [], "public_aois": []})

    def test_public_aois_are_readable_by_anyone_but_editable_by_the_owner(self):
        response = self.client.patch(f"{V2}/aois/{self.uid}/", {"visibility": "public"}, format="json")
        self.assertEqual(response.status_code, 200)
        detail = self.anon.get(f"{V2}/aois/{self.uid}/")
        self.assertEqual(detail.status_code, 200)
        self.assertEqual(self.data(detail)["geometry"]["type"], "MultiPolygon")
        self.assertFalse(self.data(detail)["can_edit"])
        self.assertEqual(self.bob_client.patch(f"{V2}/aois/{self.uid}/", {"name": "Mine"}, format="json").status_code, 403)
        self.assertIn(self.anon.delete(f"{V2}/aois/{self.uid}/").status_code, (401, 403))

    def test_the_list_has_mine_and_everyone_elses_public_aois(self):
        def register(client, x, name, **fields):
            return self.data(self.register(client=client, geojson=square(x=x), name=name, **fields))["aoi"]["uid"]

        def listed(client, **query):
            lists = self.data(client.get(f"{V2}/aois/", query))
            self.assertEqual(list(lists), ["my_aois", "public_aois"])
            return [[a["uid"] for a in aois] for aois in lists.values()]

        gone = register(self.bob_client, 77.6, "Gone", visibility="public")
        self.assertEqual(self.bob_client.delete(f"{V2}/aois/{gone}/").status_code, 200)
        project = self.data(self.client.post(f"{V2}/projects/", {"name": "Pilot"}, format="json"))["uid"]
        shown = register(self.client, 77.3, "Shown", visibility="public", project=project)
        bobs = register(self.bob_client, 77.4, "Bob's", visibility="public")
        hidden = register(self.bob_client, 77.5, "Bob's own")

        self.assertEqual(listed(self.client), [[shown, self.uid], [bobs]])  # newest first; his private one not
        self.assertEqual(listed(self.bob_client), [[hidden, bobs], [shown]])
        self.assertEqual(listed(self.client, project=project), [[shown], []])
        self.assertEqual(listed(self.bob_client, project=project), [[], [shown]])

        lists = self.data(self.client.get(f"{V2}/aois/"))
        self.assertEqual([a["visibility"] for a in lists["my_aois"]], ["public", "private"])
        self.assertEqual(list(lists["my_aois"][0]), list(lists["public_aois"][0]))  # the same details in both
        self.assertEqual((lists["my_aois"][0]["can_edit"], lists["public_aois"][0]["can_edit"]), (True, False))
        self.assertNotIn("example.org", json.dumps(lists))  # nothing about the owners
        self.assertIn(self.anon.get(f"{V2}/aois/").status_code, (401, 403))

        # Once Bob is in the project its AOI is among his, and in one list only.
        self.client.post(f"{V2}/projects/{project}/members/", {"email": "bob@example.org"}, format="json")
        self.assertEqual(listed(self.bob_client), [[hidden, bobs, shown], []])

    def test_lists_are_whole_and_take_the_same_queries_however_long(self):
        project = AoiProject.objects.create(name="Big", owner=Aoi.objects.get(uid=self.uid).owner)
        self.client.post(f"{V2}/projects/{project.uid}/members/", {"email": "bob@example.org", "role": "editor"},
                         format="json")

        def add(first, last):
            Aoi.objects.bulk_create([
                Aoi(owner=project.owner, project=project, name=f"AOI {i}", fingerprint=f"f{i}", area_sqkm=1.0,
                    bbox=[0, 0, 1, 1], n_parts=1, n_vertices=5) for i in range(first, last)])

        counts = []
        for first, last in ((0, 3), (3, 250)):
            add(first, last)
            for path in ("aois/", f"projects/{project.uid}/"):
                with CaptureQueriesContext(connection) as queries:
                    data = self.data(self.bob_client.get(f"{V2}/{path}"))
                aois = data["my_aois"] if path == "aois/" else data["aois"]
                self.assertEqual(len(aois), last)
                self.assertTrue(all(a["can_edit"] for a in aois))
                counts.append(len(queries))
        self.assertEqual(counts[:2], counts[2:])

    def test_project_members(self):
        project = self.data(self.client.post(f"{V2}/projects/", {"name": "Pilot"}, format="json"))
        uid = self.data(self.register(geojson=square(x=77.3), project=project["uid"]))["aoi"]["uid"]
        self.assertEqual(self.bob_client.get(f"{V2}/aois/{uid}/").status_code, 404)

        added = self.client.post(f"{V2}/projects/{project['uid']}/members/", {"email": "BOB@example.org"}, format="json")
        self.assertEqual(added.status_code, 201, added.content)
        self.assertEqual(self.bob_client.get(f"{V2}/aois/{uid}/").status_code, 200)
        self.assertEqual(self.bob_client.patch(f"{V2}/aois/{uid}/", {"name": "x"}, format="json").status_code, 403)
        # A viewer cannot add AOIs to the project.
        self.assertEqual(self.register(client=self.bob_client, project=project["uid"]).status_code, 403)

        self.client.post(f"{V2}/projects/{project['uid']}/members/", {"email": "bob@example.org", "role": "editor"}, format="json")
        self.assertEqual(self.bob_client.patch(f"{V2}/aois/{uid}/", {"name": "x"}, format="json").status_code, 200)
        # The first AOI is not in the project, so Bob still cannot see it.
        self.assertEqual(self.bob_client.get(f"{V2}/aois/{self.uid}/").status_code, 404)

    def test_downloads(self):
        aoi = Aoi.objects.get(uid=self.uid)
        target = aoi.folder / "rasters" / "dem.tif"
        target.parent.mkdir(parents=True)
        target.write_bytes(b"raster bytes")
        aoi_file = AoiFile.objects.create(
            aoi=aoi, dataset="dem_raster", name="dem", kind="raster", path="rasters/dem.tif",
            size_bytes=12, sha256="0" * 64,
        )
        url = f"{V2}/aois/{self.uid}/layers/{aoi_file.id}/download/"
        response = self.client.get(url)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(b"".join(response.streaming_content), b"raster bytes")
        self.assertEqual(self.bob_client.get(url).status_code, 404)

        with override_settings(AOI_ACCEL_REDIRECT_PREFIX="/_aoi_files/"):
            response = self.client.get(url)
        self.assertEqual(response["X-Accel-Redirect"], f"/_aoi_files/_api/{self.uid}/rasters/dem.tif")

        layers = self.data(self.client.get(f"{V2}/aois/{self.uid}/layers/"))
        self.assertTrue(layers["files"][0]["download_url"].endswith(f"/{aoi_file.id}/download/"))

    def test_download_all_as_zip(self):
        aoi = Aoi.objects.get(uid=self.uid)
        (aoi.folder / "rasters").mkdir(parents=True)
        (aoi.folder / "rasters" / "dem.tif").write_bytes(b"raster bytes")
        (aoi.folder / "rasters" / ".dem.partial.tif").write_bytes(b"half written")
        (aoi.folder / "outputs").mkdir()
        (aoi.folder / "outputs" / "aoi_data.json").write_text('{"a": 1}')
        AoiFile.objects.create(
            aoi=aoi, dataset="aoi_finalize", name="aoi_summary", kind=AoiFile.Kind.EXCEL,
            path="outputs/aoi_summary.xlsx", size_bytes=1, sha256="0" * 64,
        )

        url = f"{V2}/aois/{self.uid}/download/"
        response = self.client.get(url)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response["Content-Type"], "application/zip")
        self.assertIn(f"test-{self.uid}.zip", response["Content-Disposition"])
        archive = zipfile.ZipFile(io.BytesIO(b"".join(response.streaming_content)))
        self.assertIsNone(archive.testzip())
        root = f"test-{self.uid}"
        self.assertEqual(
            sorted(archive.namelist()),
            [f"{root}/aoi.geojson", f"{root}/outputs/aoi_data.json", f"{root}/rasters/dem.tif"],
        )
        self.assertEqual(archive.read(f"{root}/rasters/dem.tif"), b"raster bytes")
        self.assertEqual(self.bob_client.get(url).status_code, 404)

        layers = self.data(self.client.get(f"{V2}/aois/{self.uid}/layers/"))
        self.assertTrue(layers["zip_url"].endswith(f"/aois/{self.uid}/download/"))
        self.assertTrue(layers["excel_url"].endswith("/download/"))

    def test_a_file_outside_the_folder_is_never_served(self):
        aoi = Aoi.objects.get(uid=self.uid)
        aoi_file = AoiFile.objects.create(
            aoi=aoi, dataset="x", name="x", kind="raster", path="../../../etc/passwd",
            size_bytes=1, sha256="0" * 64,
        )
        response = self.client.get(f"{V2}/aois/{self.uid}/layers/{aoi_file.id}/download/")
        self.assertEqual(response.status_code, 404)

    def test_delete_moves_files_to_the_trash_and_frees_the_boundary(self):
        folder = Aoi.objects.get(uid=self.uid).folder
        AoiStep.objects.filter(run__aoi__uid=self.uid, dataset="aoi_overlap").update(state=AoiStep.State.RUNNING)
        with self.captureOnCommitCallbacks(execute=True):
            response = self.client.delete(f"{V2}/aois/{self.uid}/")
        self.assertEqual(response.status_code, 200)
        self.assertFalse(folder.exists())
        self.assertEqual(len(list((self.data_dir / "aoi_tmp" / "deleted").iterdir())), 1)
        self.assertEqual(self.client.get(f"{V2}/aois/{self.uid}/").status_code, 404)
        run = AoiRun.objects.get(aoi__uid=self.uid)
        self.assertEqual(run.state, AoiRun.State.FAILED)
        self.assertFalse(run.steps.filter(state__in=[AoiStep.State.PENDING, AoiStep.State.RUNNING]).exists())
        self.assertEqual(self.register().status_code, 201)

    @override_settings(AIRFLOW_API_BASE="http://airflow:8080/airflow", AIRFLOW_DAG_ID="CoreStack_DAG_AOI")
    def test_delete_stops_the_airflow_run(self):
        AoiRun.objects.filter(aoi__uid=self.uid).update(executor="airflow", airflow_run_id="aoi__r1")
        reply = mock.Mock(status_code=200)
        with mock.patch("aoi.orchestration.requests.patch", return_value=reply) as patch, \
                self.captureOnCommitCallbacks(execute=True):
            response = self.client.delete(f"{V2}/aois/{self.uid}/")
        self.assertEqual(response.status_code, 200)
        patch.assert_called_once()
        self.assertEqual(
            patch.call_args.args[0], "http://airflow:8080/airflow/api/v1/dags/CoreStack_DAG_AOI/dagRuns/aoi__r1"
        )
        self.assertEqual(patch.call_args.kwargs["json"], {"state": "failed"})

    @override_settings(AIRFLOW_API_BASE="http://airflow:8080/airflow")
    def test_delete_works_when_airflow_is_down(self):
        AoiRun.objects.filter(aoi__uid=self.uid).update(executor="airflow", airflow_run_id="aoi__r1")
        with mock.patch("aoi.orchestration.requests.patch", side_effect=orchestration.requests.ConnectionError()), \
                self.captureOnCommitCallbacks(execute=True):
            response = self.client.delete(f"{V2}/aois/{self.uid}/")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(self.client.get(f"{V2}/aois/{self.uid}/").status_code, 404)

    def test_deleting_a_finished_aoi_leaves_airflow_alone(self):
        AoiRun.objects.filter(aoi__uid=self.uid).update(
            executor="airflow", airflow_run_id="aoi__r1", state=AoiRun.State.COMPLETED
        )
        with override_settings(AIRFLOW_API_BASE="http://airflow:8080/airflow"), \
                mock.patch("aoi.orchestration.requests.patch") as patch, \
                self.captureOnCommitCallbacks(execute=True):
            self.client.delete(f"{V2}/aois/{self.uid}/")
        patch.assert_not_called()

    def test_recompute_waits_for_the_current_run(self):
        self.assertEqual(self.client.post(f"{V2}/aois/{self.uid}/refresh/").status_code, 409)
        AoiRun.objects.filter(aoi__uid=self.uid).update(state=AoiRun.State.COMPLETED)
        response = self.client.post(f"{V2}/aois/{self.uid}/refresh/", {"datasets": ["rivers"]}, format="json")
        self.assertEqual(response.status_code, 202)
        self.assertEqual(self.data(response)["datasets"], ["rivers"])


class ApiKeyTests(ApiTestCase):
    def test_key_lifecycle(self):
        response = self.client.post(f"{V2}/keys/", {"name": "laptop", "expires_in_days": 30}, format="json")
        self.assertEqual(response.status_code, 201, response.content)
        key = self.data(response)["key"]
        prefix = self.data(response)["prefix"]
        # Only the hash is stored.
        self.assertIsNone(UserAPIKey.objects.get(prefix=prefix).api_key)
        self.assertNotIn("key", self.data(self.client.get(f"{V2}/keys/"))[0])

        script = APIClient(HTTP_X_API_KEY=key)
        me = self.data(script.get(f"{V2}/auth/me/"))
        self.assertEqual((me["via"], me["user"]["email"]), ("api_key", "alice@example.org"))
        self.assertEqual(self.register(client=script).status_code, 201)
        # A key cannot mint or list keys.
        self.assertEqual(script.post(f"{V2}/keys/", {"name": "more"}, format="json").status_code, 403)

        self.assertEqual(self.client.delete(f"{V2}/keys/{prefix}/").status_code, 200)
        self.assertIn(script.get(f"{V2}/aois/").status_code, (401, 403))

    def test_bad_and_expired_keys(self):
        self.assertIn(APIClient(HTTP_X_API_KEY="nope.nope").get(f"{V2}/aois/").status_code, (401, 403))
        _, key = UserAPIKey.objects.create_key(name="old", user=self.alice, expires_at="2020-01-01T00:00:00Z")
        self.assertIn(APIClient(HTTP_X_API_KEY=key).get(f"{V2}/aois/").status_code, (401, 403))


class ServiceTests(ApiTestCase):
    def setUp(self):
        super().setUp()
        self.run_uid = self.data(self.register())["run"]["uid"]

    def test_callback_needs_the_service_token(self):
        url = f"/api/v1/aoi/runs/{self.run_uid}/callback/"
        self.assertIn(self.anon.post(url, {}, format="json").status_code, (401, 403))
        self.assertIn(self.client.post(url, {}, format="json").status_code, (401, 403))
        from django.conf import settings

        response = self.anon.post(url, {"message": "DAG failed"}, format="json",
                                  HTTP_X_SERVICE_TOKEN=settings.AOI_SERVICE_TOKEN)
        self.assertEqual(response.status_code, 200)
        run = AoiRun.objects.get(uid=self.run_uid)
        self.assertEqual((run.state, run.message), (AoiRun.State.FAILED, "DAG failed"))
        self.assertEqual(Aoi.objects.get(runs=run).status, Aoi.Status.FAILED)

    def test_worker_endpoints_need_the_service_token(self):
        from django.conf import settings

        factory = APIRequestFactory()
        request = factory.post("/api/v1/aoi/steps/dem_raster/", {"run_uid": self.run_uid}, format="json")
        self.assertIn(worker_views.step(request, dataset="dem_raster").status_code, (401, 403))

        alice_key = UserAPIKey.objects.create_key(name="k", user=self.alice)[1]
        request = factory.post("/api/v1/aoi/steps/dem_raster/", {"run_uid": self.run_uid}, format="json",
                               HTTP_X_API_KEY=alice_key)
        self.assertIn(worker_views.step(request, dataset="dem_raster").status_code, (401, 403))

        request = factory.post("/api/v1/aoi/steps/dem_raster/", {"run_uid": self.run_uid}, format="json",
                               HTTP_X_SERVICE_TOKEN=settings.AOI_SERVICE_TOKEN)
        with mock.patch.object(worker_views, "execute_step", return_value={"status": "success"}) as run_step:
            response = worker_views.step(request, dataset="dem_raster")
        self.assertEqual(response.status_code, 200)
        run_step.assert_called_once_with(self.run_uid, "dem_raster")

    @override_settings(AIRFLOW_API_BASE="http://airflow:8080/act4dws5/airflow", AIRFLOW_DAG_ID="CoreStack_DAG_AOI")
    def test_airflow_trigger(self):
        AoiRun.objects.filter(uid=self.run_uid).update(executor="airflow")
        run = AoiRun.objects.get(uid=self.run_uid)
        reply = mock.Mock(status_code=200, json=lambda: {"dag_run_id": f"aoi__{run.uid}"})
        with mock.patch("aoi.orchestration.requests.post", return_value=reply) as post:
            orchestration.dispatch(run)
        url = post.call_args.args[0]
        self.assertEqual(url, "http://airflow:8080/act4dws5/airflow/api/v1/dags/CoreStack_DAG_AOI/dagRuns")
        conf = post.call_args.kwargs["json"]["conf"]
        self.assertEqual(conf["run_uid"], run.uid)
        self.assertEqual(conf["targets"], ["dem_raster"])
        self.assertTrue(conf["callback_url"].endswith(f"/api/v1/aoi/runs/{run.uid}/callback/"))
        self.assertEqual(AoiRun.objects.get(pk=run.pk).airflow_run_id, f"aoi__{run.uid}")

    def test_a_run_nobody_accepts_is_failed(self):
        run = AoiRun.objects.get(uid=self.run_uid)
        with mock.patch("aoi.orchestration.requests.post", side_effect=orchestration.requests.ConnectionError()):
            orchestration.dispatch(run)
        run.refresh_from_db()
        self.assertEqual(run.state, AoiRun.State.FAILED)
        self.assertIn("aoi-worker is unreachable", run.message)
        self.assertEqual(run.steps.filter(state=AoiStep.State.FAILED).count(), 3)


@override_settings(
    ALLOWED_HOSTS=["testserver", "www.example.org", "aoi"], CSRF_TRUSTED_ORIGINS=["https://www.example.org"],
    AOI_SCRIPT_NAME="/tower/aoi",
)
class PublicLinkTests(ApiTestCase):
    """Behind ws5's nginx a request looks like http and has lost the path prefix."""

    def zip_url(self, host):
        uid = self.data(self.register())["aoi"]["uid"]
        response = self.client.get(f"{V2}/aois/{uid}/layers/", HTTP_HOST=host)
        return uid, self.data(response)["zip_url"]

    def test_links_use_the_public_https_address(self):
        uid, url = self.zip_url("www.example.org")
        self.assertEqual(url, f"https://www.example.org/tower/aoi/api/v2/aois/{uid}/download/")

    def test_links_on_another_address_follow_the_request(self):
        uid, url = self.zip_url("aoi")
        self.assertEqual(url, f"http://aoi/tower/aoi/api/v2/aois/{uid}/download/")
