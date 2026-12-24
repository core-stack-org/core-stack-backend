"""Tests for GET /api/v1/auth/verify/, which other services use to check a token."""

from datetime import timedelta

from django.test import TestCase, override_settings
from django.urls import reverse
from rest_framework import status
from rest_framework.test import APIClient
from rest_framework_simplejwt.tokens import AccessToken, RefreshToken

from users.models import User


PLATFORM_KEYS = {"seft": "seft-key", "other": "other-key", "blank": ""}


@override_settings(PLATFORM_KEYS=PLATFORM_KEYS)
class VerifyTokenTests(TestCase):
    def setUp(self):
        self.client = APIClient()
        self.user = User.objects.create_user(
            username="verify_tester",
            password="password123",
            first_name="Asha",
            last_name="Rao",
        )
        self.url = reverse("verify-token")

    def _verify(self, token, platform_key="seft-key"):
        headers = {"Authorization": f"Bearer {token}"}
        if platform_key is not None:
            headers["X-Platform-Key"] = platform_key
        return self.client.get(self.url, headers=headers)

    def _assert_rejected(self, response):
        self.assertEqual(response.status_code, status.HTTP_401_UNAUTHORIZED)
        self.assertNotIn("user", response.json())

    def test_token_from_login_returns_the_user(self):
        login = self.client.post(
            reverse("login"),
            {"username": "verify_tester", "password": "password123"},
        )
        response = self._verify(login.json()["access"])

        self.assertEqual(response.status_code, status.HTTP_200_OK)
        body = response.json()
        self.assertEqual(set(body), {"valid", "expires_at", "user"})
        self.assertIs(body["valid"], True)
        self.assertEqual(
            body["user"],
            {
                "id": self.user.id,
                "username": "verify_tester",
                "first_name": "Asha",
                "last_name": "Rao",
            },
        )

    def test_expires_at_is_the_token_expiry_in_utc(self):
        token = AccessToken.for_user(self.user)
        token["exp"] = 1893456000

        response = self._verify(token)

        self.assertEqual(response.json()["expires_at"], "2030-01-01T00:00:00+00:00")

    def test_missing_token_is_rejected(self):
        response = self.client.get(self.url, headers={"X-Platform-Key": "seft-key"})

        self._assert_rejected(response)

    def test_malformed_token_is_rejected(self):
        self._assert_rejected(self._verify("not-a-token"))

    def test_token_with_changed_payload_is_rejected(self):
        other = User.objects.create_user(username="other", password="password123")
        header, _, signature = str(AccessToken.for_user(self.user)).split(".")
        payload = str(AccessToken.for_user(other)).split(".")[1]

        self._assert_rejected(self._verify(f"{header}.{payload}.{signature}"))

    def test_expired_token_is_rejected(self):
        token = AccessToken.for_user(self.user)
        token.set_exp(lifetime=-timedelta(seconds=1))

        self._assert_rejected(self._verify(token))

    def test_refresh_token_is_rejected(self):
        self._assert_rejected(self._verify(RefreshToken.for_user(self.user)))

    def test_inactive_user_is_rejected(self):
        token = AccessToken.for_user(self.user)
        self.user.is_active = False
        self.user.save()

        self._assert_rejected(self._verify(token))

    def test_deleted_user_is_rejected(self):
        token = AccessToken.for_user(self.user)
        self.user.delete()

        self._assert_rejected(self._verify(token))

    def test_missing_wrong_or_blank_platform_key_is_refused(self):
        token = AccessToken.for_user(self.user)
        for key in (None, "", "wrong", "seft", "seft-key\u00e9"):
            with self.subTest(key=key):
                response = self._verify(token, platform_key=key)
                self.assertEqual(response.status_code, status.HTTP_403_FORBIDDEN)
                self.assertNotIn("user", response.json())

    @override_settings(PLATFORM_KEYS={})
    def test_everyone_is_refused_when_no_platform_is_configured(self):
        response = self._verify(AccessToken.for_user(self.user))
        self.assertEqual(response.status_code, status.HTTP_403_FORBIDDEN)

    def test_without_platform_key_valid_and_invalid_tokens_look_the_same(self):
        valid = self._verify(AccessToken.for_user(self.user), platform_key=None)
        invalid = self._verify("not-a-token", platform_key=None)

        self.assertEqual(valid.status_code, invalid.status_code)
        self.assertEqual(valid.json(), invalid.json())

    def test_calling_platform_is_logged(self):
        token = AccessToken.for_user(self.user)
        for name in ("seft", "other"):
            with self.subTest(platform=name), self.assertLogs("users.views", "INFO") as logs:
                self._verify(token, platform_key=PLATFORM_KEYS[name])
                self.assertIn(f"platform {name},", logs.output[0])
