"""
Who is calling the AOI service.

- People in a browser: Google sign-in, verified here, then a Django session
  (HttpOnly cookie, CSRF-checked).
- Scripts: `X-API-Key`, a backend `UserAPIKey` created in the portal.
- Airflow and the local runner: `X-Service-Token`, only on aoi-worker and on
  the run callback.
"""

import hmac
import logging
import re
import threading
import time
from datetime import timedelta

from django.conf import settings
from django.contrib.auth import get_user_model
from django.db import transaction
from django.utils import timezone
from rest_framework import authentication, exceptions

from aoi.models import GoogleIdentity
from geoadmin.models import UserAPIKey

logger = logging.getLogger(__name__)
User = get_user_model()

GOOGLE_ISSUERS = ("accounts.google.com", "https://accounts.google.com")
LAST_USED_WRITE_INTERVAL = timedelta(minutes=5)


class ApiKeyAuthentication(authentication.BaseAuthentication):
    header = "HTTP_X_API_KEY"

    def authenticate(self, request):
        key = request.META.get(self.header, "").strip()
        if not key:
            return None
        try:
            # get_from_key lives on the manager, not on querysets.
            api_key = UserAPIKey.objects.get_from_key(key)
        except UserAPIKey.DoesNotExist:
            raise exceptions.AuthenticationFailed("Invalid API key")
        if (
            not api_key.is_active
            or api_key.revoked
            or api_key.has_expired
            or api_key.is_expired
            or not api_key.user.is_active
        ):
            raise exceptions.AuthenticationFailed("API key is inactive or expired")
        now = timezone.now()
        if not api_key.last_used_at or now - api_key.last_used_at > LAST_USED_WRITE_INTERVAL:
            UserAPIKey.objects.filter(pk=api_key.pk).update(last_used_at=now)
        return api_key.user, api_key

    def authenticate_header(self, request):
        return "Api-Key"


class CsrfSessionAuthentication(authentication.SessionAuthentication):
    """The portal's session cookie; unsafe methods need the CSRF token."""


class ServicePrincipal:
    """The caller behind a valid service token: Airflow or the local runner."""

    is_authenticated = True
    is_active = True
    pk = None
    id = None
    username = "aoi-service"

    def __str__(self):
        return self.username


class ServiceTokenAuthentication(authentication.BaseAuthentication):
    header = "HTTP_X_SERVICE_TOKEN"

    def authenticate(self, request):
        token = request.META.get(self.header, "")
        if not token:
            return None
        if not hmac.compare_digest(token.encode(), settings.AOI_SERVICE_TOKEN.encode()):
            raise exceptions.AuthenticationFailed("Invalid service token")
        return ServicePrincipal(), None

    def authenticate_header(self, request):
        return "Service-Token"


class SignInError(Exception):
    status = 401


class SignInUnavailable(SignInError):
    """Google could not be reached to check a sign-in: the server's fault."""

    status = 503


# Seconds to connect and to answer; a sign-in should not hang on Google. The first
# counts for each of Google's 8 or so addresses, tried in turn when it is blocked.
GOOGLE_KEYS_TIMEOUT = (2, 10)


def _max_age(cache_control: str) -> int:
    match = re.search(r"max-age=(\d+)", cache_control or "")
    return int(match.group(1)) if match else 0


class GoogleKeysRequest:
    """google-auth's transport for fetching Google's sign-in keys.

    Goes through AOI_GOOGLE_PROXY when set and gives up after
    GOOGLE_KEYS_TIMEOUT. Google rotates the keys and says to fetch them again
    when their Cache-Control max-age runs out, so each reply is kept until then
    instead of being fetched on every sign-in.
    """

    def __init__(self):
        self._lock = threading.Lock()
        self._cache = {}  # url -> (expires at, response)

    def __call__(self, url, method="GET", body=None, headers=None, timeout=None, **kwargs):
        import requests
        from google.auth.transport import requests as google_requests

        cacheable = method == "GET" and body is None and not headers
        if cacheable:
            with self._lock:
                expires, response = self._cache.get(url, (0, None))
            if time.monotonic() < expires:
                return response
        if settings.AOI_GOOGLE_PROXY:
            # Per request, so it wins over any HTTPS_PROXY in the environment.
            kwargs["proxies"] = {"http": settings.AOI_GOOGLE_PROXY, "https": settings.AOI_GOOGLE_PROXY}
        with requests.Session() as session:
            # requests reads the whole body here, so closing the session is safe.
            response = google_requests.Request(session=session)(
                url, method=method, body=body, headers=headers,
                timeout=timeout or GOOGLE_KEYS_TIMEOUT, **kwargs,
            )
        age = _max_age(response.headers.get("Cache-Control", ""))
        if cacheable and response.status == 200 and age:
            with self._lock:
                self._cache[url] = (time.monotonic() + age, response)
        return response


GOOGLE_KEYS = GoogleKeysRequest()


def verify_google_id_token(token: str) -> dict:
    """Check a Google ID token's signature, audience, issuer and email."""
    if not settings.GOOGLE_CLIENT_ID:
        raise SignInError("Google sign-in is not configured")
    from google.auth import exceptions as google_exceptions
    from google.oauth2 import id_token

    try:
        claims = id_token.verify_oauth2_token(token, GOOGLE_KEYS, settings.GOOGLE_CLIENT_ID)
    except google_exceptions.TransportError as exc:
        logger.error("Could not fetch Google's sign-in keys: %s", exc)
        raise SignInUnavailable("Could not reach Google to check the sign-in. Try again later.") from exc
    except (ValueError, google_exceptions.GoogleAuthError) as exc:
        # GoogleAuthError: e.g. a wrong issuer, which google-auth checks too.
        raise SignInError("Invalid Google token") from exc
    if claims.get("iss") not in GOOGLE_ISSUERS:
        raise SignInError("Invalid Google token issuer")
    if not claims.get("email") or not claims.get("email_verified"):
        raise SignInError("The Google account has no verified email")
    return claims


@transaction.atomic
def user_for_google_identity(sub: str, email: str, given_name="", family_name="") -> User:
    """The user for a Google account; created on first sign-in."""
    identity = GoogleIdentity.objects.select_related("user").filter(sub=sub).first()
    now = timezone.now()
    if identity:
        if not identity.user.is_active:
            raise SignInError("This account is disabled")
        GoogleIdentity.objects.filter(pk=identity.pk).update(email=email, last_sign_in_at=now)
        if identity.user.email != email:
            User.objects.filter(pk=identity.user_id).update(email=email)
            identity.user.email = email
        return identity.user

    user = User(
        username=f"google-{sub}"[:150],
        email=email,
        first_name=given_name[:150],
        last_name=family_name[:150],
        account_type="individual",
    )
    user.set_unusable_password()
    user.save()
    GoogleIdentity.objects.create(user=user, sub=sub, email=email, last_sign_in_at=now)
    logger.info("New AOI user %s", user.pk)
    return user


def user_for_google_token(token: str) -> User:
    claims = verify_google_id_token(token)
    return user_for_google_identity(
        sub=claims["sub"],
        email=claims["email"].lower(),
        given_name=claims.get("given_name", ""),
        family_name=claims.get("family_name", ""),
    )


def user_for_dev_login(email: str) -> User:
    """Local testing only: sign in by email, with no Google check."""
    if not settings.AOI_DEV_LOGIN:
        raise SignInError("Development sign-in is off")
    email = email.strip().lower()
    if "@" not in email:
        raise SignInError("Enter an email address")
    return user_for_google_identity(sub=f"dev:{email}", email=email)
