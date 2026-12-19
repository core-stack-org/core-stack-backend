"""Resolve CoRE Stack data paths with optional local storage overrides.

All tracked code points to paths under ``data/`` or ``{DATA_DIR}/``.
A local developer can place an optional, gitignored JSON map at
``data/.local_storage_map.json`` (or set ``CORESTACK_STORAGE_MAP``) to redirect
large base-resource directories to another drive without changing tracked code.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

from computing.config_loader import DATA_DIR, PROJECT_ROOT


DEFAULT_STORAGE_MAP_NAME = ".local_storage_map.json"


def _repo_root(base_dir: str | Path | None = None) -> Path:
    if base_dir is not None:
        return Path(base_dir).expanduser().resolve()
    try:
        from django.conf import settings

        if settings.configured and getattr(settings, "BASE_DIR", None):
            return Path(settings.BASE_DIR).expanduser().resolve()
    except Exception:
        pass
    return PROJECT_ROOT.resolve()


def _storage_map_candidates(root: Path) -> list[Path]:
    candidates: list[Path] = []
    env_path = os.environ.get("CORESTACK_STORAGE_MAP", "").strip()
    if env_path:
        candidates.append(Path(env_path).expanduser())
    candidates.append(DATA_DIR / DEFAULT_STORAGE_MAP_NAME)
    candidates.append(root / "data" / DEFAULT_STORAGE_MAP_NAME)
    unique: list[Path] = []
    seen: set[str] = set()
    for item in candidates:
        key = item.as_posix()
        if key not in seen:
            seen.add(key)
            unique.append(item)
    return unique


def load_local_storage_map(base_dir: str | Path | None = None) -> dict[str, Path]:
    """Load optional gitignored local directory mappings when present."""

    root = _repo_root(base_dir)
    for map_path in _storage_map_candidates(root):
        if not map_path.is_file():
            continue
        try:
            raw: Any = json.loads(map_path.read_text(encoding="utf-8"))
        except Exception:
            continue
        if not isinstance(raw, dict):
            continue
        resolved: dict[str, Path] = {}
        for source_prefix, target_dir in raw.items():
            key = str(source_prefix).strip().strip("/")
            target = str(target_dir).strip()
            if key and target:
                resolved[key] = Path(target).expanduser()
        return resolved
    return {}


def resolve_data_path(
    path: str | Path,
    *,
    base_dir: str | Path | None = None,
    prefer_storage_map: bool = True,
) -> Path:
    """Resolve a tracked ``data/...`` or ``{DATA_DIR}/...`` path.

    Rules:
    1. Expand ``{DATA_DIR}`` to the configured ``DATA_DIR``.
    2. If the path already exists on disk (including a symlink), return it.
    3. Otherwise, apply any longest matching prefix from the local storage map.
    4. Fall back to the canonical path under ``DATA_DIR`` or the repository root.
    """

    root = _repo_root(base_dir)
    raw_text = str(path)
    if "{DATA_DIR}" in raw_text:
        candidate = Path(raw_text.replace("{DATA_DIR}", str(DATA_DIR))).expanduser()
    else:
        parsed = Path(raw_text).expanduser()
        candidate = parsed if parsed.is_absolute() else (root / parsed)

    if candidate.exists():
        return candidate

    if not prefer_storage_map:
        return candidate

    storage_map = load_local_storage_map(root)
    if not storage_map:
        return candidate

    rel_candidates: list[str] = []
    for anchor in (root, DATA_DIR.parent):
        try:
            rel_candidates.append(candidate.relative_to(anchor).as_posix())
        except ValueError:
            pass
    try:
        rel_from_data = candidate.relative_to(DATA_DIR).as_posix()
        rel_candidates.append(f"data/{rel_from_data}")
        rel_candidates.append(rel_from_data)
    except ValueError:
        pass

    ordered_prefixes = sorted(storage_map.items(), key=lambda item: -len(item[0]))
    for rel_text in rel_candidates:
        clean_rel = rel_text.strip("/")
        for prefix, target_root in ordered_prefixes:
            if clean_rel == prefix:
                return target_root
            if clean_rel.startswith(prefix + "/"):
                suffix = clean_rel[len(prefix) + 1 :]
                return target_root / suffix

    return candidate


def resolve_shrug_resource(
    filename: str,
    *,
    base_dir: str | Path | None = None,
) -> Path:
    """Resolve a SHRUG base resource file under ``data/base_resources/shrug``."""

    canonical = Path("data") / "base_resources" / "shrug" / filename
    return resolve_data_path(canonical, base_dir=base_dir)
