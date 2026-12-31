from django.test import Client, SimpleTestCase, override_settings

from bot_interface.auth import get_ce_api_headers


class WhatsappWebhookVerificationTests(SimpleTestCase):
    def setUp(self):
        self.client = Client()

    @override_settings(WHATSAPP_WEBHOOK_VERIFY_TOKEN="")
    def test_webhook_fails_closed_when_token_unconfigured(self):
        resp = self.client.get(
            "/api/v1/webhook",
            {
                "hub.mode": "subscribe",
                "hub.challenge": "12345",
                "hub.verify_token": "",
            },
        )
        self.assertEqual(resp.status_code, 403)

    @override_settings(WHATSAPP_WEBHOOK_VERIFY_TOKEN="")
    def test_webhook_rejects_arbitrary_token_when_unconfigured(self):
        resp = self.client.get(
            "/api/v1/webhook",
            {
                "hub.mode": "subscribe",
                "hub.challenge": "12345",
                "hub.verify_token": "some-token",
            },
        )
        self.assertEqual(resp.status_code, 403)

    @override_settings(WHATSAPP_WEBHOOK_VERIFY_TOKEN="rotated-secret-token")
    def test_webhook_accepts_configured_token(self):
        resp = self.client.get(
            "/api/v1/webhook",
            {
                "hub.mode": "subscribe",
                "hub.challenge": "challenge-value",
                "hub.verify_token": "rotated-secret-token",
            },
        )
        self.assertEqual(resp.status_code, 200)
        self.assertEqual(resp.content.decode("utf-8"), "challenge-value")

    @override_settings(WHATSAPP_WEBHOOK_VERIFY_TOKEN="rotated-secret-token")
    def test_webhook_rejects_mismatched_token_or_mode(self):
        wrong_token = self.client.get(
            "/api/v1/webhook",
            {
                "hub.mode": "subscribe",
                "hub.challenge": "challenge-value",
                "hub.verify_token": "wrong-token",
            },
        )
        self.assertEqual(wrong_token.status_code, 403)

        wrong_mode = self.client.get(
            "/api/v1/webhook",
            {
                "hub.mode": "unsubscribe",
                "hub.challenge": "challenge-value",
                "hub.verify_token": "rotated-secret-token",
            },
        )
        self.assertEqual(wrong_mode.status_code, 403)


class CeApiHeadersTests(SimpleTestCase):
    @override_settings(CE_API_KEY="dedicated-ce-key", API_KEY="general-key")
    def test_prefers_ce_api_key(self):
        headers = get_ce_api_headers({"Accept": "application/json"})
        self.assertEqual(
            headers,
            {"Accept": "application/json", "X-API-Key": "dedicated-ce-key"},
        )

    @override_settings(CE_API_KEY="", API_KEY="general-key")
    def test_falls_back_to_api_key(self):
        self.assertEqual(get_ce_api_headers(), {"X-API-Key": "general-key"})

    @override_settings(CE_API_KEY="", API_KEY="")
    def test_omits_header_when_unconfigured(self):
        self.assertEqual(get_ce_api_headers(), {})
