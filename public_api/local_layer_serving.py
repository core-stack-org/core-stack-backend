"""
Signed direct-download and feature-query serving for locally generated layers
that are not published to GeoServer (``Layer.is_sync_to_geoserver=False``).

EC2 signs download URLs (optionally non-expiring when
``LOCAL_LAYER_URL_TTL_SECONDS=0``) and short-lived feature-query URLs pointing
at the local compute host using ``LOCAL_LAYER_DOWNLOAD_BASE_URL`` and
``LOCAL_LAYER_SIGNING_SECRET``.

- ``download_local_layer`` verifies the HMAC signature and expiry, resolves
  the file strictly within ``{DATA_DIR}/layers/``, and streams it via
  ``FileResponse`` (or an optional ``X-Sendfile`` / ``X-Accel-Redirect``).
- ``query_local_layer`` verifies the HMAC signature and expiry, resolves a
  vector layer within ``{DATA_DIR}/layers/`` or allowed ``base_layers/``
  subtrees, and returns a compact GeoJSON FeatureCollection (using direct
  read-only SQLite queries for attribute-only ``.gpkg`` lookups).
"""

import hashlib
import hmac
import json
import logging
import math
import os
import re
import sqlite3
import time
import warnings
from pathlib import Path
from urllib.parse import parse_qs, urlencode, urlparse

import requests
from django.conf import settings
from urllib3.exceptions import InsecureRequestWarning

logger = logging.getLogger(__name__)
_ALPHA_EXTENSION_RE = re.compile(r"^\.[a-z][a-z0-9]*$")
_SIG_REDACT_RE = re.compile(r"(sig=)[^&\s\"'()]+")

ALLOWED_LOCAL_LAYER_EXTENSIONS = frozenset(
    {".tif", ".tiff", ".gpkg", ".geojson", ".fgb", ".zip"}
)

ALLOWED_QUERYABLE_EXTENSIONS = frozenset({".gpkg", ".geojson", ".fgb"})

ALLOWED_QUERY_BASE_SUBDIRS = (
    "base_layers/tehsil_mws",
    "base_layers/admin-boundary",
)

EXTENSION_CONTENT_TYPES = {
    ".tif": "image/tiff",
    ".tiff": "image/tiff",
    ".gpkg": "application/geopackage+sqlite3",
    ".geojson": "application/geo+json",
    ".fgb": "application/octet-stream",
    ".zip": "application/zip",
}

_SIGNED_PARAM_KEYS = (
    "path",
    "state",
    "district",
    "block",
    "workspace",
    "layer_type",
    "exp",
)

_QUERY_SIGNED_PARAM_KEYS = (
    "path",
    "state",
    "district",
    "block",
    "workspace",
    "layer_type",
    "uid",
    "include_geom",
    "properties",
    "exp",
)

_UID_COLUMN_CANDIDATES = (
    "uid",
    "mws_id",
    "vill_id",
    "villid",
    "village_id",
    "id",
)

_GEOM_PROP_NAMES = frozenset({"geom", "the_geom", "geometry"})

_FALLBACK_EXTENSIONS = (".gpkg", ".tif", ".tiff", ".geojson", ".fgb", ".zip")
_QUERY_FALLBACK_EXTENSIONS = (".gpkg", ".geojson", ".fgb")


class LocalLayerNotFound(Exception):
    """Requested local layer does not exist on disk or on the compute host."""


class LocalLayerUpstreamError(Exception):
    """Local compute host returned 5xx, invalid JSON, or was unreachable."""


def local_layer_tls_verify():
    """
    ``requests`` ``verify`` value for calls to the local compute host, from
    ``LOCAL_LAYER_TLS_VERIFY``: ``true`` (system/certifi CAs), ``false``
    (no verification), or a path to a CA bundle that includes the host's
    intermediate certificate.
    """
    raw = getattr(settings, "LOCAL_LAYER_TLS_VERIFY", True)
    if isinstance(raw, bool):
        return raw
    text = str(raw).strip()
    if text.lower() in ("", "1", "true", "yes", "on"):
        return True
    if text.lower() in ("0", "false", "no", "off"):
        return False
    return text


def _describe_request_failure(exc):
    if isinstance(exc, requests.exceptions.SSLError):
        return "TLS verification failed for the local layer service."
    if isinstance(exc, requests.exceptions.Timeout):
        return "Local layer service timed out."
    if isinstance(exc, requests.exceptions.ConnectionError):
        return "Could not connect to the local layer service."
    return "Request to the local layer service failed."


def local_layer_url_expires_at(layer_url):
    """Unix ``exp`` from a signed local-layer URL, or ``None`` when it never expires."""
    values = parse_qs(urlparse(layer_url).query).get("exp")
    try:
        exp = int(values[0]) if values else 0
    except ValueError:
        return None
    return exp if exp > 0 else None


def local_layer_serving_configured():
    """Return True when EC2 has both base URL and signing secret configured."""
    base_url = getattr(settings, "LOCAL_LAYER_DOWNLOAD_BASE_URL", "").strip()
    secret = getattr(settings, "LOCAL_LAYER_SIGNING_SECRET", "").strip()
    return bool(base_url and secret)


def extract_relative_layer_path(raw_path):
    """
    Normalize a local ``Layer.gee_asset_path`` to a safe relative path under
    ``layers/`` (without a leading slash or ``..`` traversal).

    Returns ``None`` for empty paths, GEE asset paths (``projects/...``), or
    paths containing traversal segments.
    """
    if not raw_path:
        return None
    raw = str(raw_path).strip().replace("\\", "/")
    if not raw or raw.startswith("projects/") or "://" in raw:
        return None

    parts = [p for p in Path(raw).parts if p not in ("", "/")]
    if not parts or ".." in parts:
        return None

    # Anchor at allowed base_layers subtrees (admin boundaries & tehsil MWS) or
    # at the last 'layers' segment when present.
    for idx in range(len(parts) - 1, -1, -1):
        if parts[idx] == "base_layers" and idx + 1 < len(parts):
            candidate = "/".join(parts[idx:])
            if any(
                candidate.startswith(prefix + "/")
                for prefix in ALLOWED_QUERY_BASE_SUBDIRS
            ):
                return candidate
            return None
        if parts[idx] == "layers" and idx + 1 < len(parts):
            return "/".join(parts[idx + 1 :])

    # Legacy relative or absolute paths under .../data/<subdir>/... (e.g.
    # /home/.../data/hydrology/hydrology_local/... -> hydrology/hydrology_local/...).
    # Resolved paths remain strictly jailed inside {DATA_DIR}/layers/.
    for idx in range(len(parts) - 1, -1, -1):
        if parts[idx] == "data" and idx + 1 < len(parts):
            return "/".join(parts[idx + 1 :])

    # Reject arbitrary absolute paths that don't reference a layers/ or data/ directory
    if os.path.isabs(raw):
        return None

    return "/".join(parts)


def _normalize_query_rel_path(raw_path):
    """Normalize a relative path for query_local_layer (layers/ or allowed base_layers/)."""
    if not raw_path:
        return None
    raw = str(raw_path).strip().replace("\\", "/")
    if not raw or raw.startswith("projects/") or "://" in raw:
        return None

    parts = [p for p in Path(raw).parts if p not in ("", "/")]
    if not parts or ".." in parts:
        return None

    for idx in range(len(parts) - 1, -1, -1):
        if parts[idx] == "base_layers" and idx + 1 < len(parts):
            candidate = "/".join(parts[idx:])
            if any(
                candidate.startswith(prefix + "/")
                for prefix in ALLOWED_QUERY_BASE_SUBDIRS
            ):
                return candidate
        if parts[idx] == "layers" and idx + 1 < len(parts):
            return "/".join(parts[idx + 1 :])

    for idx in range(len(parts) - 1, -1, -1):
        if parts[idx] == "data" and idx + 1 < len(parts):
            return "/".join(parts[idx + 1 :])

    if os.path.isabs(raw):
        return None

    return "/".join(parts)


def _canonical_signing_payload(params, keys=_SIGNED_PARAM_KEYS):
    return "&".join(f"{key}={params.get(key, '')}" for key in keys)


def compute_signature(params, secret, *, keys=_SIGNED_PARAM_KEYS):
    payload = _canonical_signing_payload(params, keys=keys).encode("utf-8")
    return hmac.new(secret.encode("utf-8"), payload, hashlib.sha256).hexdigest()


def _compute_exp(ttl, *, now=None):
    """Return '0' for non-expiring URLs (ttl <= 0) or an integer unix timestamp string."""
    if ttl <= 0:
        return "0"
    current_ts = int(time.time() if now is None else now)
    return str(current_ts + max(ttl, 60))


def _verify_exp(exp_raw, *, now=None):
    try:
        exp_ts = int(exp_raw)
    except ValueError:
        return False, "Invalid expiry timestamp."

    if exp_ts < 0:
        return False, "Invalid expiry timestamp."

    if exp_ts != 0:
        current_ts = int(time.time() if now is None else now)
        if current_ts > exp_ts:
            return False, "Download link has expired."

    return True, None


def build_local_path_download_url(
    raw_path,
    *,
    state="",
    district="",
    block="",
    workspace="",
    layer_type="",
    now=None,
):
    """
    Build a signed download URL directly from a local file path under
    ``{DATA_DIR}/layers/`` or allowed ``base_layers/`` subtrees (no DB ``Layer``
    row required).

    Set ``LOCAL_LAYER_URL_TTL_SECONDS=0`` (or negative) to generate permanent,
    non-expiring signed URLs (``exp=0``).
    """
    base_url = getattr(settings, "LOCAL_LAYER_DOWNLOAD_BASE_URL", "").strip().rstrip("/")
    secret = getattr(settings, "LOCAL_LAYER_SIGNING_SECRET", "").strip()
    if not base_url or not secret:
        return None

    rel_path = extract_relative_layer_path(raw_path)
    if not rel_path:
        return None

    suffix = Path(rel_path).suffix.lower()
    if (
        suffix
        and _ALPHA_EXTENSION_RE.match(suffix)
        and suffix not in ALLOWED_LOCAL_LAYER_EXTENSIONS
    ):
        return None

    raw_ttl = getattr(settings, "LOCAL_LAYER_URL_TTL_SECONDS", 0)
    ttl = 0 if raw_ttl is None or raw_ttl == "" else int(raw_ttl)
    exp = _compute_exp(ttl, now=now)

    params = {
        "path": rel_path,
        "state": str(state or ""),
        "district": str(district or ""),
        "block": str(block or ""),
        "workspace": str(workspace or ""),
        "layer_type": str(layer_type or ""),
        "exp": exp,
    }
    params["sig"] = compute_signature(params, secret)

    query = urlencode(params)
    return f"{base_url}/api/v1/download_local_layer/?{query}"


def build_local_layer_download_url(layer, *, now=None):
    """
    Build a signed download URL for a locally generated ``Layer`` instance,
    or return ``None`` if local layer serving is not configured or the layer
    does not have a valid local path.

    Set ``LOCAL_LAYER_URL_TTL_SECONDS=0`` (or negative) to generate permanent,
    non-expiring signed URLs (``exp=0``).
    """
    dataset = getattr(layer, "dataset", None)
    state = getattr(layer, "state", None)
    district = getattr(layer, "district", None)
    block = getattr(layer, "block", None)
    return build_local_path_download_url(
        getattr(layer, "gee_asset_path", None),
        state=getattr(state, "state_name", "") or "",
        district=getattr(district, "district_name", "") or "",
        block=getattr(block, "tehsil_name", "") or "",
        workspace=getattr(dataset, "workspace", "") or "",
        layer_type=getattr(dataset, "layer_type", "") or "",
        now=now,
    )


def verify_local_layer_signature(query_params, secret, *, now=None):
    """
    Verify HMAC signature and expiry on incoming download query parameters.

    ``exp=0`` represents a non-expiring signed URL (signature is still strictly
    verified). Returns ``(True, None)`` on success or ``(False, reason)`` on
    failure.
    """
    if not secret:
        return False, "Local layer download signing is not configured."

    sig = (query_params.get("sig") or "").strip()
    exp_raw = (query_params.get("exp") or "").strip()
    rel_path = (query_params.get("path") or "").strip()
    if not sig or not exp_raw or not rel_path:
        return False, "Missing required signature parameters."

    ok_exp, exp_err = _verify_exp(exp_raw, now=now)
    if not ok_exp:
        return False, exp_err

    params = {key: (query_params.get(key) or "") for key in _SIGNED_PARAM_KEYS}
    expected_sig = compute_signature(params, secret)
    if not hmac.compare_digest(sig, expected_sig):
        return False, "Invalid download signature."

    return True, None


def build_local_layer_query_url(
    rel_path,
    *,
    state="",
    district="",
    block="",
    workspace="",
    layer_type="vector",
    uid="",
    include_geom=False,
    properties="",
    now=None,
    ttl=300,
):
    """
    Build an HMAC-signed URL for ``/api/v1/query_local_layer/`` on the local
    compute host, or return ``None`` if unconfigured / invalid path.
    """
    base_url = getattr(settings, "LOCAL_LAYER_DOWNLOAD_BASE_URL", "").strip().rstrip("/")
    secret = getattr(settings, "LOCAL_LAYER_SIGNING_SECRET", "").strip()
    if not base_url or not secret:
        return None

    norm_path = _normalize_query_rel_path(rel_path)
    if not norm_path:
        return None

    exp = _compute_exp(int(ttl), now=now)
    params = {
        "path": norm_path,
        "state": str(state or ""),
        "district": str(district or ""),
        "block": str(block or ""),
        "workspace": str(workspace or ""),
        "layer_type": str(layer_type or ""),
        "uid": str(uid or ""),
        "include_geom": "1" if include_geom else "0",
        "properties": str(properties or ""),
        "exp": exp,
    }
    params["sig"] = compute_signature(params, secret, keys=_QUERY_SIGNED_PARAM_KEYS)
    return f"{base_url}/api/v1/query_local_layer/?{urlencode(params)}"


def verify_local_layer_query_signature(query_params, secret, *, now=None):
    """Verify HMAC signature and expiry on incoming ``query_local_layer`` requests."""
    if not secret:
        return False, "Local layer query signing is not configured."

    sig = (query_params.get("sig") or "").strip()
    exp_raw = (query_params.get("exp") or "").strip()
    rel_path = (query_params.get("path") or "").strip()
    if not sig or not exp_raw or not rel_path:
        return False, "Missing required signature parameters."

    ok_exp, exp_err = _verify_exp(exp_raw, now=now)
    if not ok_exp:
        return False, exp_err

    params = {key: (query_params.get(key) or "") for key in _QUERY_SIGNED_PARAM_KEYS}
    expected_sig = compute_signature(params, secret, keys=_QUERY_SIGNED_PARAM_KEYS)
    if not hmac.compare_digest(sig, expected_sig):
        return False, "Invalid query signature."

    return True, None


def _pick_existing_file(
    candidate_str,
    *,
    allowed_extensions=ALLOWED_LOCAL_LAYER_EXTENSIONS,
    fallback_extensions=_FALLBACK_EXTENSIONS,
):
    candidate = Path(candidate_str)
    if candidate.is_file():
        return candidate
    if candidate.suffix.lower() not in allowed_extensions:
        for ext in fallback_extensions:
            with_ext = Path(f"{candidate_str}{ext}")
            if with_ext.is_file():
                return with_ext
    return None


def resolve_downloadable_local_file(query_params):
    """
    Resolve signed download query parameters to a verified file strictly under
    ``{DATA_DIR}/layers/``.

    Returns ``(resolved_path, rel_to_layers_root)`` or ``(None, None)``.
    """
    from computing import config_loader
    from computing.pending_geoserver_sync import _resolve_local_path

    raw_rel = (query_params.get("path") or "").strip().replace("\\", "/")
    if not raw_rel or ".." in Path(raw_rel).parts or os.path.isabs(raw_rel):
        return None, None

    data_root = Path(config_loader.DATA_DIR).resolve()
    for prefix in ALLOWED_QUERY_BASE_SUBDIRS:
        if raw_rel.startswith(prefix + "/"):
            allowed_root = (data_root / prefix).resolve()
            if not allowed_root.is_dir():
                return None, None
            found = _pick_existing_file(str(data_root / raw_rel))
            if found is None:
                return None, None
            try:
                resolved = found.resolve(strict=True)
                resolved.relative_to(allowed_root)
                rel_to_data = resolved.relative_to(data_root)
            except (OSError, ValueError):
                return None, None
            if (
                not resolved.is_file()
                or resolved.suffix.lower() not in ALLOWED_LOCAL_LAYER_EXTENSIONS
            ):
                return None, None
            return resolved, rel_to_data.as_posix()

    layers_root = (data_root / "layers").resolve()
    if not layers_root.is_dir():
        return None, None

    entry = {
        "state": query_params.get("state") or "",
        "district": query_params.get("district") or "",
        "block": query_params.get("block") or "",
        "workspace": query_params.get("workspace") or "",
        "layer_type": query_params.get("layer_type") or "",
    }

    # Try direct {DATA_DIR}/layers/{path} first, then fall back to the full
    # pending_geoserver_sync resolver (handles relocated/legacy layouts).
    direct_candidate = str(layers_root / raw_rel)
    found = _pick_existing_file(direct_candidate)
    if found is None:
        resolved_str = _resolve_local_path(f"layers/{raw_rel}", entry=entry)
        found = _pick_existing_file(resolved_str)
    if found is None:
        return None, None

    try:
        resolved = found.resolve(strict=True)
        rel_to_root = resolved.relative_to(layers_root)
    except (OSError, ValueError):
        return None, None

    if not resolved.is_file():
        return None, None
    if resolved.suffix.lower() not in ALLOWED_LOCAL_LAYER_EXTENSIONS:
        return None, None

    return resolved, rel_to_root.as_posix()


def resolve_queryable_local_file(query_params):
    """
    Resolve a vector layer path for read-only feature queries.

    Allows files strictly within:
    - ``{DATA_DIR}/layers/`` (default relative paths), or
    - ``{DATA_DIR}/base_layers/tehsil_mws/`` and
      ``{DATA_DIR}/base_layers/admin-boundary/`` (when prefixed accordingly).

    Returns ``(resolved_path, rel_to_data_root)`` or ``(None, None)``.
    """
    from computing import config_loader
    from computing.pending_geoserver_sync import _resolve_local_path

    raw_rel = (query_params.get("path") or "").strip().replace("\\", "/")
    if not raw_rel or ".." in Path(raw_rel).parts or os.path.isabs(raw_rel):
        return None, None

    data_root = Path(config_loader.DATA_DIR).resolve()
    if not data_root.is_dir():
        return None, None

    # Base-layer subtree path (e.g. base_layers/tehsil_mws/...)
    for prefix in ALLOWED_QUERY_BASE_SUBDIRS:
        if raw_rel.startswith(prefix + "/"):
            allowed_root = (data_root / prefix).resolve()
            if not allowed_root.is_dir():
                return None, None
            found = _pick_existing_file(
                str(data_root / raw_rel),
                allowed_extensions=ALLOWED_QUERYABLE_EXTENSIONS,
                fallback_extensions=_QUERY_FALLBACK_EXTENSIONS,
            )
            if found is None:
                return None, None
            try:
                resolved = found.resolve(strict=True)
                resolved.relative_to(allowed_root)
                rel_to_data = resolved.relative_to(data_root)
            except (OSError, ValueError):
                return None, None
            if (
                not resolved.is_file()
                or resolved.suffix.lower() not in ALLOWED_QUERYABLE_EXTENSIONS
            ):
                return None, None
            return resolved, rel_to_data.as_posix()

    # Standard {DATA_DIR}/layers/ path
    layers_root = (data_root / "layers").resolve()
    if not layers_root.is_dir():
        return None, None

    entry = {
        "state": query_params.get("state") or "",
        "district": query_params.get("district") or "",
        "block": query_params.get("block") or "",
        "workspace": query_params.get("workspace") or "",
        "layer_type": query_params.get("layer_type") or "",
    }

    found = _pick_existing_file(
        str(layers_root / raw_rel),
        allowed_extensions=ALLOWED_QUERYABLE_EXTENSIONS,
        fallback_extensions=_QUERY_FALLBACK_EXTENSIONS,
    )
    if found is None:
        resolved_str = _resolve_local_path(f"layers/{raw_rel}", entry=entry)
        found = _pick_existing_file(
            resolved_str,
            allowed_extensions=ALLOWED_QUERYABLE_EXTENSIONS,
            fallback_extensions=_QUERY_FALLBACK_EXTENSIONS,
        )
    if found is None:
        return None, None

    try:
        resolved = found.resolve(strict=True)
        resolved.relative_to(layers_root)
        rel_to_data = resolved.relative_to(data_root)
    except (OSError, ValueError):
        return None, None

    if (
        not resolved.is_file()
        or resolved.suffix.lower() not in ALLOWED_QUERYABLE_EXTENSIONS
    ):
        return None, None

    return resolved, rel_to_data.as_posix()


def _sanitize_json_value(value):
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, (bytes, bytearray)):
        try:
            return value.decode("utf-8")
        except UnicodeDecodeError:
            return None
    if isinstance(value, dict):
        return {k: _sanitize_json_value(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_sanitize_json_value(item) for item in value]
    # Handle numpy scalars without importing numpy eagerly
    item_fn = getattr(value, "item", None)
    if callable(item_fn):
        try:
            return _sanitize_json_value(item_fn())
        except Exception:
            pass
    return str(value)


def _parse_requested_properties(properties):
    if not properties:
        return None
    tokens = [
        p.strip().lower()
        for p in str(properties).split(",")
        if p and p.strip() and p.strip().lower() not in _GEOM_PROP_NAMES
    ]
    return set(tokens) if tokens else None


def _filter_props_dict(props, requested_lower):
    if not isinstance(props, dict):
        return {}
    if not requested_lower:
        return {k: _sanitize_json_value(v) for k, v in props.items()}
    return {
        k: _sanitize_json_value(v)
        for k, v in props.items()
        if str(k).strip().lower() in requested_lower
    }


def _normalize_uid_value(value):
    """Normalize integer-valued float/string IDs (e.g. 51222.0 -> '51222')."""
    if value is None or isinstance(value, bool):
        return ""
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if not math.isfinite(value):
            return ""
        return str(int(value)) if value.is_integer() else str(value)
    text = str(value).strip()
    if text.endswith(".0"):
        head = text[:-2]
        if head.lstrip("+-").isdigit():
            return head
    return text


def _match_uid_in_props(props, wanted_uid):
    if not isinstance(props, dict):
        return False
    wanted = _normalize_uid_value(wanted_uid)
    if not wanted:
        return False
    lower_lookup = {str(k).strip().lower(): v for k, v in props.items()}
    for col in _UID_COLUMN_CANDIDATES:
        if col in lower_lookup and lower_lookup[col] is not None:
            if _normalize_uid_value(lower_lookup[col]) == wanted:
                return True
    return False


def _quote_sql_ident(name):
    return '"' + str(name).replace('"', '""') + '"'


def _query_gpkg_attributes_sqlite(resolved_path, *, uid="", requested_lower=None):
    """Fast attribute-only GeoPackage query via built-in read-only sqlite3."""
    conn = sqlite3.connect(f"file:{resolved_path}?mode=ro", uri=True)
    try:
        cur = conn.cursor()
        row = cur.execute(
            "SELECT table_name FROM gpkg_contents WHERE data_type = 'features' LIMIT 1"
        ).fetchone()
        if row is None:
            row = cur.execute(
                "SELECT table_name FROM gpkg_contents LIMIT 1"
            ).fetchone()
        if row is None:
            return {"type": "FeatureCollection", "features": []}
        table_name = row[0]

        geom_rows = cur.execute(
            "SELECT column_name FROM gpkg_geometry_columns WHERE table_name = ?",
            (table_name,),
        ).fetchall()
        geom_cols = {r[0].lower() for r in geom_rows if r and r[0]}

        table_info = cur.execute(
            f"PRAGMA table_info({_quote_sql_ident(table_name)})"
        ).fetchall()
        all_non_geom_cols = [
            col_info[1]
            for col_info in table_info
            if col_info[1].lower() not in geom_cols
        ]
        # Drop SQLite rowid/fid column unless explicitly requested
        selected_cols = [
            c
            for c in all_non_geom_cols
            if (requested_lower and c.lower() in requested_lower)
            or (not requested_lower and c.lower() != "fid")
        ]
        if not selected_cols:
            selected_cols = [c for c in all_non_geom_cols if c.lower() != "fid"]

        col_lookup = {c.lower(): c for c in all_non_geom_cols}
        where_clause = ""
        params = []
        if uid:
            id_col = next(
                (col_lookup[c] for c in _UID_COLUMN_CANDIDATES if c in col_lookup),
                None,
            )
            if id_col is None:
                return {"type": "FeatureCollection", "features": []}
            wanted = _normalize_uid_value(uid)
            col_sql = _quote_sql_ident(id_col)
            if wanted.lstrip("+-").isdigit():
                where_clause = (
                    f" WHERE CAST({col_sql} AS TEXT) = ?"
                    f" OR CAST({col_sql} AS TEXT) = ?"
                )
                params.extend([wanted, f"{wanted}.0"])
            else:
                where_clause = f" WHERE CAST({col_sql} AS TEXT) = ?"
                params.append(wanted)

        cols_sql = ", ".join(_quote_sql_ident(c) for c in selected_cols)
        sql = f"SELECT {cols_sql} FROM {_quote_sql_ident(table_name)}{where_clause}"
        features = []
        for db_row in cur.execute(sql, params):
            props = {
                col: _sanitize_json_value(val)
                for col, val in zip(selected_cols, db_row)
            }
            features.append(
                {
                    "type": "Feature",
                    "properties": props,
                    "geometry": None,
                }
            )
        return {"type": "FeatureCollection", "features": features}
    finally:
        conn.close()


def _query_geojson_file(
    resolved_path, *, uid="", include_geom=False, requested_lower=None
):
    with open(resolved_path, "r", encoding="utf-8") as fh:
        payload = json.load(fh)
    raw_features = payload.get("features") if isinstance(payload, dict) else []
    wanted_uid = str(uid).strip() if uid else ""
    features = []
    for feat in raw_features or []:
        if not isinstance(feat, dict):
            continue
        props = feat.get("properties") or {}
        if wanted_uid and not _match_uid_in_props(props, wanted_uid):
            continue
        features.append(
            {
                "type": "Feature",
                "properties": _filter_props_dict(props, requested_lower),
                "geometry": (
                    _sanitize_json_value(feat.get("geometry"))
                    if include_geom
                    else None
                ),
            }
        )
    return {"type": "FeatureCollection", "features": features}


def _query_vector_with_geopandas(
    resolved_path, *, uid="", include_geom=False, requested_lower=None
):
    import geopandas as gpd

    try:
        gdf = gpd.read_file(resolved_path, engine="pyogrio")
    except Exception:
        gdf = gpd.read_file(resolved_path)

    if gdf.empty:
        return {"type": "FeatureCollection", "features": []}

    if include_geom and gdf.crs is not None:
        try:
            if gdf.crs.to_epsg() != 4326:
                gdf = gdf.to_crs(epsg=4326)
        except Exception:
            pass

    geom_col = gdf.geometry.name if hasattr(gdf, "geometry") else "geometry"
    non_geom_cols = [c for c in gdf.columns if c != geom_col]

    wanted_uid = _normalize_uid_value(uid) if uid else ""
    if wanted_uid:
        col_lookup = {str(c).strip().lower(): c for c in non_geom_cols}
        id_col = next(
            (col_lookup[c] for c in _UID_COLUMN_CANDIDATES if c in col_lookup),
            None,
        )
        if id_col is None:
            return {"type": "FeatureCollection", "features": []}
        gdf = gdf[gdf[id_col].map(_normalize_uid_value) == wanted_uid]
        if gdf.empty:
            return {"type": "FeatureCollection", "features": []}

    if requested_lower:
        keep_cols = [c for c in non_geom_cols if str(c).strip().lower() in requested_lower]
    else:
        keep_cols = non_geom_cols

    features = []
    for _, row in gdf.iterrows():
        props = {c: _sanitize_json_value(row[c]) for c in keep_cols}
        geom = None
        if include_geom:
            raw_geom = row[geom_col]
            if raw_geom is not None and not getattr(raw_geom, "is_empty", False):
                geom = _sanitize_json_value(raw_geom.__geo_interface__)
        features.append(
            {
                "type": "Feature",
                "properties": props,
                "geometry": geom,
            }
        )
    return {"type": "FeatureCollection", "features": features}


def query_local_layer_file(
    resolved_path, *, uid="", include_geom=False, properties=""
):
    """
    Read features from a verified local vector layer file and return a
    GeoServer-WFS-shaped GeoJSON FeatureCollection dict.
    """
    path = Path(resolved_path)
    suffix = path.suffix.lower()
    requested_lower = _parse_requested_properties(properties)

    if suffix == ".gpkg" and not include_geom:
        return _query_gpkg_attributes_sqlite(
            path, uid=uid, requested_lower=requested_lower
        )
    if suffix == ".geojson":
        return _query_geojson_file(
            path,
            uid=uid,
            include_geom=include_geom,
            requested_lower=requested_lower,
        )
    return _query_vector_with_geopandas(
        path,
        uid=uid,
        include_geom=include_geom,
        requested_lower=requested_lower,
    )


def fetch_local_layer_features(
    rel_path,
    *,
    state="",
    district="",
    block="",
    workspace="",
    layer_type="vector",
    uid="",
    include_geom=False,
    properties="",
    timeout=30,
):
    """
    Fetch features from a locally generated vector layer.

    1. If the file exists on this host under ``DATA_DIR``, queries it directly
       in-process (no HTTP roundtrip).
    2. Otherwise, if ``LOCAL_LAYER_DOWNLOAD_BASE_URL`` and
       ``LOCAL_LAYER_SIGNING_SECRET`` are configured, signs a short-lived
       ``/api/v1/query_local_layer/`` request to the compute host.
    3. Raises ``LocalLayerNotFound`` when unavailable or 404, or
       ``LocalLayerUpstreamError`` on 5xx / connectivity failures.
    """
    norm_path = _normalize_query_rel_path(rel_path)
    if not norm_path:
        raise LocalLayerNotFound("Invalid local layer path.")

    local_params = {
        "path": norm_path,
        "state": state,
        "district": district,
        "block": block,
        "workspace": workspace,
        "layer_type": layer_type,
    }
    resolved_path, _ = resolve_queryable_local_file(local_params)
    if resolved_path is not None:
        return query_local_layer_file(
            resolved_path,
            uid=uid,
            include_geom=include_geom,
            properties=properties,
        )

    if not local_layer_serving_configured():
        raise LocalLayerNotFound(
            f"Local layer '{norm_path}' not found locally and remote local serving is not configured."
        )

    url = build_local_layer_query_url(
        norm_path,
        state=state,
        district=district,
        block=block,
        workspace=workspace,
        layer_type=layer_type,
        uid=uid,
        include_geom=include_geom,
        properties=properties,
    )
    if not url:
        raise LocalLayerNotFound(f"Unable to sign local query URL for '{norm_path}'.")

    verify = local_layer_tls_verify()
    try:
        with warnings.catch_warnings():
            if verify is False:
                warnings.simplefilter("ignore", InsecureRequestWarning)
            response = requests.get(url, timeout=timeout, verify=verify)
    except requests.exceptions.RequestException as exc:
        logger.warning(
            "Local layer query failed for %s: %s",
            norm_path,
            _SIG_REDACT_RE.sub(r"\1<redacted>", str(exc)),
        )
        raise LocalLayerUpstreamError(_describe_request_failure(exc)) from exc

    status_code = getattr(response, "status_code", None)
    if isinstance(status_code, int):
        if status_code in (400, 403, 404):
            raise LocalLayerNotFound(
                f"Local layer '{norm_path}' not available on compute host (HTTP {status_code})."
            )
        if status_code >= 500:
            raise LocalLayerUpstreamError(
                f"Local compute host failed with HTTP {status_code}."
            )

    try:
        payload = response.json()
    except ValueError as exc:
        raise LocalLayerUpstreamError(
            "Invalid JSON response from local compute host."
        ) from exc

    if not isinstance(payload, dict) or "features" not in payload:
        raise LocalLayerNotFound(
            f"Unexpected payload for local layer '{norm_path}'."
        )
    return payload


def content_type_for_path(path):
    return EXTENSION_CONTENT_TYPES.get(
        Path(path).suffix.lower(), "application/octet-stream"
    )
