from io import StringIO

from django.core.management import call_command
from django.test import Client, TestCase, override_settings

from status_monitor.models import Endpoint


class SetupStatusMonitorTests(TestCase):
    @override_settings(ODK_SETTLEMENT_FORM_URL="", API_KEY="test-api-key")
    def test_skips_odk_settlement_form_when_url_not_configured(self):
        out = StringIO()
        call_command("setup_status_monitor", stdout=out)

        self.assertFalse(Endpoint.objects.filter(name="ODK Form - Settlement").exists())
        self.assertIn("ODK_SETTLEMENT_FORM_URL not set", out.getvalue())

    @override_settings(
        ODK_SETTLEMENT_FORM_URL="https://odk.core-stack.org/-/single/new-form?st=new-token",
        API_KEY="test-api-key",
    )
    def test_creates_and_rotates_odk_settlement_form_url_from_settings(self):
        Endpoint.objects.create(
            name="ODK Form - Settlement",
            url="https://odk.core-stack.org/-/single/old-form?st=old-token",
        )

        call_command("setup_status_monitor", stdout=StringIO())

        endpoints = Endpoint.objects.filter(name="ODK Form - Settlement")
        self.assertEqual(endpoints.count(), 1)
        self.assertEqual(
            endpoints.first().url,
            "https://odk.core-stack.org/-/single/new-form?st=new-token",
        )

    def test_status_page_does_not_leak_endpoint_url_or_tokens(self):
        secret_token = "super-secret-odk-token-12345"
        Endpoint.objects.create(
            name="ODK Form - Settlement",
            url=f"https://odk.core-stack.org/-/single/form?st={secret_token}",
        )

        resp = Client().get("/status/")
        self.assertEqual(resp.status_code, 200)
        self.assertNotIn(secret_token, resp.content.decode("utf-8"))
        for ep_ctx in resp.context["endpoints"]:
            self.assertNotIn("url", ep_ctx)
