import json
from datetime import datetime, timedelta, timezone

import jwt
from django.conf import settings
from django.test import Client, TestCase

from community_engagement.models import (
    Community,
    Item,
    Item_state,
    Item_type,
    Media,
    Media_source,
    Media_type,
)
from geoadmin.models import UserAPIKey
from users.models import User


class CommunityEndpointAuthTests(TestCase):
    ENDPOINTS = [
        ("POST", "/api/v1/upsert_item/"),
        ("POST", "/api/v1/map_users_to_community/"),
        ("POST", "/api/v1/add_user_to_community/"),
        ("POST", "/api/v1/attach_media_to_item/"),
        ("GET", "/api/v1/get_communities_by_location/"),
        ("GET", "/api/v1/get_communities_by_lat_lon/"),
        ("POST", "/api/v1/is_user_in_community/"),
        ("GET", "/api/v1/get_community_by_user/"),
        ("GET", "/api/v1/get_items_by_community/"),
        ("GET", "/api/v1/get_districts_with_community/"),
        ("GET", "/api/v1/get_tehsils_with_community/"),
        ("POST", "/api/v1/update_last_accessed_community/"),
        ("GET", "/api/v1/get_items_status/"),
        ("GET", "/api/v1/get_community_details/"),
        ("POST", "/api/v1/create_community/"),
    ]

    def setUp(self):
        self.client = Client()
        self.user = User.objects.create_user(
            username="ce_tester",
            password="test-password-123",
            contact_number="919876543210",
        )
        self.api_key_obj, self.api_key = UserAPIKey.objects.create_key(
            name="ce-test-key",
            user=self.user,
            is_active=True,
        )
        self.jwt_token = jwt.encode(
            {
                "user_id": self.user.id,
                "exp": datetime.now(timezone.utc) + timedelta(hours=1),
            },
            settings.SECRET_KEY,
            algorithm="HS256",
        )

    def _call(self, method, path, **extra):
        if method == "GET":
            return self.client.get(path, **extra)
        return self.client.post(
            path,
            data=json.dumps({}),
            content_type="application/json",
            **extra,
        )

    def test_all_community_endpoints_reject_unauthenticated_requests(self):
        for method, path in self.ENDPOINTS:
            with self.subTest(method=method, path=path):
                resp = self._call(method, path)
                self.assertEqual(resp.status_code, 401)

    def test_all_community_endpoints_reject_invalid_api_key(self):
        for method, path in self.ENDPOINTS:
            with self.subTest(method=method, path=path):
                resp = self._call(method, path, HTTP_X_API_KEY="invalid.key")
                self.assertEqual(resp.status_code, 401)

    def test_all_community_endpoints_reject_invalid_jwt(self):
        for method, path in self.ENDPOINTS:
            with self.subTest(method=method, path=path):
                resp = self._call(
                    method, path, HTTP_AUTHORIZATION="Bearer not-a-valid-token"
                )
                self.assertEqual(resp.status_code, 401)

    def test_all_community_endpoints_accept_valid_api_key(self):
        for method, path in self.ENDPOINTS:
            with self.subTest(method=method, path=path):
                resp = self._call(method, path, HTTP_X_API_KEY=self.api_key)
                self.assertNotEqual(resp.status_code, 401)

    def test_all_community_endpoints_accept_valid_jwt(self):
        for method, path in self.ENDPOINTS:
            with self.subTest(method=method, path=path):
                resp = self._call(
                    method,
                    path,
                    HTTP_AUTHORIZATION=f"Bearer {self.jwt_token}",
                )
                self.assertNotEqual(resp.status_code, 401)

    def test_get_items_by_community_protects_pii_and_returns_data_with_key(self):
        community = Community.objects.create()
        item = Item.objects.create(
            title="Test Demand",
            item_type=Item_type.ASSET_DEMAND,
            coordinates='{"lat": 24.9, "lon": 86.2}',
            state=Item_state.UNMODERATED,
            user=self.user,
            community=community,
        )
        img = Media.objects.create(
            user=self.user,
            media_type=Media_type.IMAGE,
            media_path="https://example.com/photo.jpg",
            source=Media_source.BOT,
        )
        audio = Media.objects.create(
            user=self.user,
            media_type=Media_type.AUDIO,
            media_path="https://example.com/audio.wav",
            source=Media_source.BOT,
        )
        item.media.add(img, audio)

        unauth_resp = self.client.get(
            f"/api/v1/get_items_by_community/?community_id={community.id}"
        )
        self.assertEqual(unauth_resp.status_code, 401)
        self.assertNotIn(self.user.contact_number, unauth_resp.content.decode("utf-8"))

        auth_resp = self.client.get(
            f"/api/v1/get_items_by_community/?community_id={community.id}",
            HTTP_X_API_KEY=self.api_key,
        )
        self.assertEqual(auth_resp.status_code, 200)
        payload = auth_resp.json()
        self.assertTrue(payload["success"])
        self.assertEqual(len(payload["data"]), 1)
        self.assertEqual(payload["data"][0]["number"], self.user.contact_number)
        self.assertEqual(payload["data"][0]["images"], ["https://example.com/photo.jpg"])
        self.assertEqual(payload["data"][0]["audios"], ["https://example.com/audio.wav"])
