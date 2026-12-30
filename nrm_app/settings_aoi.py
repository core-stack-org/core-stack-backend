"""
Settings for the AOI service, a Tower service on ws5.

It runs the same code and apps as the backend, so migrations and models stay
shared, but routes only AOI URLs. Settings the AOI service never uses (ODK,
GEE, email, S3, WhatsApp) default to empty, so it starts without those secrets.

AOI_ROLE picks the container:
    api     the `aoi` container: portal, sign-in, API keys, the public API.
    worker  the `aoi-worker` container: AOI steps, called only by Airflow
            (or, with AIRFLOW_API_BASE empty, by the local runner).
"""

import os
from pathlib import Path

from django.core.exceptions import ImproperlyConfigured

_UNUSED_BY_AOI = (
    "ODK_USERNAME", "ODK_PASSWORD", "ODK_USER_EMAIL_SYNC", "ODK_USER_PASSWORD_SYNC",
    "AUTH_TOKEN_FB_META", "AUTH_TOKEN_360", "ES_AUTH", "CALL_PATCH_API_KEY",
    "USERNAME_GESDISC", "PASSWORD_GESDISC", "EARTH_DATA_USER", "EARTH_DATA_PASSWORD",
    "GEE_HELPER_ACCOUNT_ID", "GEE_DEFAULT_ACCOUNT_ID", "GEE_SERVICE_ACCOUNT_KEY_PATH",
    "GEE_HELPER_SERVICE_ACCOUNT_KEY_PATH", "GEE_DATASETS_SERVICE_ACCOUNT_KEY_PATH",
    "GEE_STORAGE_PROJECT", "GEE_STORAGE_PROJECT_HELPER", "GCS_BUCKET_NAME",
    "ADMIN_GROUP_ID", "CE_API_URL", "CE_BUCKET_NAME", "CE_BUCKET_URL",
    "OVERPASS_URL", "BASE_API_URL", "EMAIL_HOST_USER", "EMAIL_HOST_PASSWORD",
    "LOCAL_COMPUTE_API_URL", "NREGA_BUCKET", "S3_ACCESS_KEY", "S3_SECRET_KEY",
    "S3_BUCKET", "S3_REGION", "FERNET_KEY", "MISSING_LAYER_RECIPIENTS",
)
for _name in _UNUSED_BY_AOI:
    os.environ.setdefault(_name, "")

from nrm_app.settings import *  # noqa: E402,F401,F403
from nrm_app.settings import BASE_DIR, INSTALLED_APPS, REST_FRAMEWORK, env  # noqa: E402

AOI_ROLE = env("AOI_ROLE", default="api")
if AOI_ROLE not in ("api", "worker"):
    raise ImproperlyConfigured("AOI_ROLE must be 'api' or 'worker'")

# deploy/aoi/.env.example is public, so its "change-me" values protect nothing.
for _name in ("SECRET_KEY", "DB_PASSWORD", "AOI_SERVICE_TOKEN"):
    if env(_name, default="").strip().lower().startswith("change-me"):
        raise ImproperlyConfigured(f"{_name} still has the placeholder from .env.example: set your own value")

INSTALLED_APPS = [*INSTALLED_APPS, "aoi.apps.AoiConfig"]
ROOT_URLCONF = "aoi.urls_worker" if AOI_ROLE == "worker" else "aoi.urls"

# The portal is served from the same origin as the API (Tower checklist §6).
CORS_ALLOW_ALL_ORIGINS = False
CORS_ALLOWED_ORIGINS = []
CORS_ALLOWED_ORIGIN_REGEXES = []

# Tower's nginx serves the app under a path such as /act4dws5/aoi and strips it.
AOI_SCRIPT_NAME = env("AOI_SCRIPT_NAME", default="").rstrip("/")
FORCE_SCRIPT_NAME = AOI_SCRIPT_NAME or None
STATIC_URL = f"{AOI_SCRIPT_NAME}/static/"
WHITENOISE_USE_FINDERS = True  # serve aoi/static without a collectstatic step
# WhiteNoise reads each file's size once, at start: a file edited in place is
# then served cut short. On for local work, where files change under it.
WHITENOISE_AUTOREFRESH = env.bool("AOI_STATIC_AUTOREFRESH", default=False)

SESSION_COOKIE_NAME = "aoi_session"
SESSION_COOKIE_PATH = AOI_SCRIPT_NAME or "/"
SESSION_COOKIE_HTTPONLY = True
SESSION_COOKIE_SAMESITE = "Lax"
SESSION_COOKIE_SECURE = env.bool("AOI_SECURE_COOKIES", default=True)
SESSION_COOKIE_AGE = env.int("AOI_SESSION_DAYS", default=14) * 24 * 3600
CSRF_COOKIE_NAME = "aoi_csrftoken"
CSRF_COOKIE_PATH = SESSION_COOKIE_PATH
CSRF_COOKIE_SECURE = SESSION_COOKIE_SECURE
CSRF_COOKIE_SAMESITE = "Lax"

# Google's sign-in button opens a popup on accounts.google.com that hands the
# result back to the portal; Django's default "same-origin" cuts that link and
# leaves the popup blank. Google recommends this referrer policy for loading its
# sign-in script, a cross-origin request.
SECURE_CROSS_ORIGIN_OPENER_POLICY = "same-origin-allow-popups"
SECURE_REFERRER_POLICY = "strict-origin-when-cross-origin"

if AOI_ROLE == "worker":
    _AUTHENTICATION = ("aoi.auth.ServiceTokenAuthentication",)
else:
    _AUTHENTICATION = (
        "aoi.auth.ApiKeyAuthentication",
        "aoi.auth.CsrfSessionAuthentication",
    )
REST_FRAMEWORK = {
    **REST_FRAMEWORK,
    "DEFAULT_AUTHENTICATION_CLASSES": _AUTHENTICATION,
    "DEFAULT_PERMISSION_CLASSES": ("rest_framework.permissions.IsAuthenticated",),
    "DEFAULT_THROTTLE_RATES": {
        "aoi_register": env("AOI_REGISTER_RATE", default="30/hour"),
        "aoi_sign_in": env("AOI_SIGN_IN_RATE", default="30/hour"),
    },
    "EXCEPTION_HANDLER": "aoi.responses.exception_handler",
}

# --- Paths -----------------------------------------------------------------
# DATA_DIR is the read-only base-layer root (it holds base_layers/ and
# base_resources/); computing.config_loader resolves base-layer paths from it.
# AOI_DATA_DIR is the Tower data/ mount, the only place the service writes.
AOI_BASE_ROOT = Path(env("DATA_DIR", default="/base"))
AOI_DATA_DIR = Path(env("AOI_DATA_DIR", default="/app/data"))
AOI_OUTPUT_DIR = AOI_DATA_DIR / "aoi"
AOI_TMP_DIR = AOI_DATA_DIR / "aoi_tmp"
AOI_LOG_DIR = AOI_DATA_DIR / "logs" / "aoi"
TMP_LOCATION = f"{AOI_TMP_DIR}/"
AOI_REGISTRY_PATH = Path(BASE_DIR) / "computing" / "layer_registry.yaml"

# --- Sign-in, keys and service calls ----------------------------------------
GOOGLE_CLIENT_ID = env("GOOGLE_CLIENT_ID", default="")
# Proxy for fetching Google's sign-in keys, where containers reach the internet
# only through one (e.g. http://proxy21.iitd.ac.in:3128 on act4dws11). Empty:
# direct, or the HTTPS_PROXY the container is given.
AOI_GOOGLE_PROXY = env("AOI_GOOGLE_PROXY", default="")
AOI_DEV_LOGIN = env.bool("AOI_DEV_LOGIN", default=False)
if AOI_DEV_LOGIN and SESSION_COOKIE_SECURE:
    raise ImproperlyConfigured("AOI_DEV_LOGIN signs anyone in by email: only for local http testing")
AOI_SERVICE_TOKEN = env("AOI_SERVICE_TOKEN", default="")
if len(AOI_SERVICE_TOKEN) < 32:
    raise ImproperlyConfigured("AOI_SERVICE_TOKEN must be set, 32 characters or more")
AOI_WORKER_URL = env("AOI_WORKER_URL", default="http://aoi-worker:8000").rstrip("/")

# --- Orchestration (Tower contract) -----------------------------------------
# Empty AIRFLOW_API_BASE: runs execute in aoi-worker without Airflow.
AIRFLOW_API_BASE = env("AIRFLOW_API_BASE", default="").rstrip("/")
AIRFLOW_DAG_ID = env("AIRFLOW_DAG_ID", default="CoreStack_DAG_AOI")
AIRFLOW_USERNAME = env("AIRFLOW_USERNAME", default="")
AIRFLOW_PASSWORD = env("AIRFLOW_PASSWORD", default="")
CORESTACK_API_BASE = env("CORESTACK_API_BASE", default="http://aoi:8000").rstrip("/")

# --- Portal maps ---------------------------------------------------------------
# Background tiles for AOI maps; the same Google satellite-with-labels tiles as
# the backend's reports (templates/block-report.html).
AOI_BASEMAP_URL = env("AOI_BASEMAP_URL", default="https://mt1.google.com/vt/lyrs=y&x={x}&y={y}&z={z}")
AOI_BASEMAP_ATTRIBUTION = env("AOI_BASEMAP_ATTRIBUTION", default="Imagery © Google")

# --- Files -------------------------------------------------------------------
# nginx internal location over data/aoi/, e.g. /_aoi_files/; empty streams files.
AOI_ACCEL_REDIRECT_PREFIX = env("AOI_ACCEL_REDIRECT_PREFIX", default="")
AOI_MAX_UPLOAD_MB = env.int("AOI_MAX_UPLOAD_MB", default=10)
DATA_UPLOAD_MAX_MEMORY_SIZE = AOI_MAX_UPLOAD_MB * 1024 * 1024
FILE_UPLOAD_MAX_MEMORY_SIZE = DATA_UPLOAD_MAX_MEMORY_SIZE

# --- AOI checks and quotas ---------------------------------------------------
AOI_MIN_AREA_HA = env.float("AOI_MIN_AREA_HA", default=1.0)
AOI_MAX_AREA_SQKM = env.float("AOI_MAX_AREA_SQKM", default=1700.0)
AOI_MAX_BBOX_DEG = env.float("AOI_MAX_BBOX_DEG", default=1.0)
AOI_MAX_PARTS = env.int("AOI_MAX_PARTS", default=50)
AOI_MAX_VERTICES = env.int("AOI_MAX_VERTICES", default=20000)
AOI_DAILY_QUOTA = env.int("AOI_DAILY_QUOTA", default=10)
AOI_ACTIVE_QUOTA = env.int("AOI_ACTIVE_QUOTA", default=2)
AOI_STEP_TIMEOUT_S = env.int("AOI_STEP_TIMEOUT_S", default=7500)

# --- Logs under data/logs/aoi/ (Tower contract) -------------------------------
LOG_LEVEL = env("LOG_LEVEL", default="info").upper()
if LOG_LEVEL not in ("DEBUG", "INFO", "ERROR"):
    raise ImproperlyConfigured("LOG_LEVEL must be debug, info or error")
AOI_LOG_DIR.mkdir(parents=True, exist_ok=True)
LOGGING = {
    "version": 1,
    "disable_existing_loggers": False,
    "formatters": {
        "verbose": {"format": "[{levelname}] {asctime} {name} | {message}", "style": "{"},
    },
    "handlers": {
        "console": {"class": "logging.StreamHandler", "formatter": "verbose"},
        "file": {
            "class": "logging.handlers.RotatingFileHandler",
            "filename": str(AOI_LOG_DIR / f"{AOI_ROLE}.log"),
            "maxBytes": 20 * 1024 * 1024,
            "backupCount": 5,
            "formatter": "verbose",
        },
    },
    "loggers": {
        "django": {"handlers": ["console", "file"], "level": "ERROR" if LOG_LEVEL == "ERROR" else "INFO"},
        "aoi": {"handlers": ["console", "file"], "level": LOG_LEVEL, "propagate": False},
    },
}
