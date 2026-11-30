"""
Signed direct-download serving for locally generated layers that are not
published to GeoServer (``Layer.is_sync_to_geoserver=False``).

EC2 signs short-lived download URLs pointing at the local compute host using
``LOCAL_LAYER_DOWNLOAD_BASE_URL`` and ``LOCAL_LAYER_SIGNING_SECRET``.
The local compute host verifies the HMAC signature and expiry, resolves the
layer file strictly within ``{DATA_DIR}/layers/``, and serves it via
``FileResponse`` (or an optional ``X-Sendfile`` / ``X-Accel-Redirect`` header).
"""

import hashlib
import hmac
import os
import time
from pathlib import Path
from urllib.parse import urlencode

from django.conf import settings

ALLOWED_LOCAL_LAYER_EXTENSIONS = frozenset(
    {".tif", ".tiff", ".gpkg", ".geojson", ".fgb", ".zip"}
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

_FALLBACK_EXTENSIONS = (".gpkg", ".tif", ".tiff", ".geojson", ".fgb", ".zip")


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
    if not raw or raw.startswith("projects/"):
        return None

    parts = [p for p in Path(raw).parts if p not in ("", "/")]
    if not parts or ".." in parts:
        return None

    # Anchor at the last 'layers' segment when present (e.g.
    # /storage/ssd2tb-01/cs-data/data/layers/maharashtra/... -> maharashtra/...)
    for idx in range(len(parts) - 1, -1, -1):
        if parts[idx] == "layers" and idx + 1 < len(parts):
            return "/".join(parts[idx + 1 :])

    # Legacy relative path starting with data/
    if parts[0] == "data" and len(parts) > 1:
        return "/".join(parts[1:])

    # Reject arbitrary absolute paths that don't reference a layers/ directory
    if os.path.isabs(raw):
        return None

    return "/".join(parts)


def _canonical_signing_payload(params):
    return "&".join(f"{key}={params.get(key, '')}" for key in _SIGNED_PARAM_KEYS)


def compute_signature(params, secret):
    payload = _canonical_signing_payload(params).encode("utf-8")
    return hmac.new(secret.encode("utf-8"), payload, hashlib.sha256).hexdigest()


def build_local_layer_download_url(layer, *, now=None):
    """
    Build a signed download URL for a locally generated ``Layer`` instance,
    or return ``None`` if local layer serving is not configured or the layer
    does not have a valid local path.
    """
    base_url = getattr(settings, "LOCAL_LAYER_DOWNLOAD_BASE_URL", "").strip().rstrip("/")
    secret = getattr(settings, "LOCAL_LAYER_SIGNING_SECRET", "").strip()
    if not base_url or not secret:
        return None

    rel_path = extract_relative_layer_path(getattr(layer, "gee_asset_path", None))
    if not rel_path:
        return None

    ttl = int(getattr(settings, "LOCAL_LAYER_URL_TTL_SECONDS", 21600) or 21600)
    current_ts = int(time.time() if now is None else now)
    exp = str(current_ts + max(ttl, 60))

    dataset = getattr(layer, "dataset", None)
    state = getattr(layer, "state", None)
    district = getattr(layer, "district", None)
    block = getattr(layer, "block", None)

    params = {
        "path": rel_path,
        "state": getattr(state, "state_name", "") or "",
        "district": getattr(district, "district_name", "") or "",
        "block": getattr(block, "tehsil_name", "") or "",
        "workspace": getattr(dataset, "workspace", "") or "",
        "layer_type": getattr(dataset, "layer_type", "") or "",
        "exp": exp,
    }
    params["sig"] = compute_signature(params, secret)

    query = urlencode(params)
    return f"{base_url}/api/v1/download_local_layer/?{query}"


def verify_local_layer_signature(query_params, secret, *, now=None):
    """
    Verify HMAC signature and expiry on incoming download query parameters.

    Returns ``(True, None)`` on success or ``(False, reason)`` on failure.
    """
    if not secret:
        return False, "Local layer download signing is not configured."

    sig = (query_params.get("sig") or "").strip()
    exp_raw = (query_params.get("exp") or "").strip()
    rel_path = (query_params.get("path") or "").strip()
    if not sig or not exp_raw or not rel_path:
        return False, "Missing required signature parameters."

    try:
        exp_ts = int(exp_raw)
    except ValueError:
        return False, "Invalid expiry timestamp."

    current_ts = int(time.time() if now is None else now)
    if current_ts > exp_ts:
        return False, "Download link has expired."

    params = {key: (query_params.get(key) or "") for key in _SIGNED_PARAM_KEYS}
    expected_sig = compute_signature(params, secret)
    if not hmac.compare_digest(sig, expected_sig):
        return False, "Invalid download signature."

    return True, None


def _pick_existing_file(candidate_str):
    candidate = Path(candidate_str)
    if candidate.is_file():
        return candidate
    if candidate.suffix.lower() not in ALLOWED_LOCAL_LAYER_EXTENSIONS:
        for ext in _FALLBACK_EXTENSIONS:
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

    layers_root = (Path(config_loader.DATA_DIR) / "layers").resolve()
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


def content_type_for_path(path):
    return EXTENSION_CONTENT_TYPES.get(
        Path(path).suffix.lower(), "application/octet-stream"
    )
