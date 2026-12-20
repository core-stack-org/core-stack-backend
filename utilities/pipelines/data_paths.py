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

_LEGACY_MULTILEVEL_FILENAMES: dict[str, str] = {
    "pm25.sqlite": "shrug_pm25.sqlite",
    "rwi.sqlite": "shrug_rwi_pop.sqlite",
    "viirs_nightlights.sqlite": "shrug_viirs_annual.sqlite",
    "vcf_forest.sqlite": "shrug_vcf.sqlite",
    "secc_consumption.sqlite": "shrug_secc_cons.sqlite",
    "economic_census.sqlite": "shrug_ec13.sqlite",
    "shrid_keys.sqlite": "shrug_keys.sqlite",
}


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


def _resolve_single_path(
    raw_text: str,
    *,
    root: Path,
    prefer_storage_map: bool,
) -> Path:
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
    4. For multilevel base resources, transparently fall back to legacy on-disk
       filenames or the legacy ``base_resources/shrug`` directory if present.
    5. Fall back to the canonical path under ``DATA_DIR`` or the repository root.
    """

    root = _repo_root(base_dir)
    raw_text = str(path)
    resolved = _resolve_single_path(raw_text, root=root, prefer_storage_map=prefer_storage_map)
    if resolved.exists():
        return resolved

    legacy_name = _LEGACY_MULTILEVEL_FILENAMES.get(resolved.name)
    if legacy_name:
        sibling_alt = resolved.with_name(legacy_name)
        if sibling_alt.exists():
            return sibling_alt

    normalized_raw = raw_text.replace("\\", "/")
    if "base_resources/multilevel" in normalized_raw:
        legacy_dir_raw = normalized_raw.replace("base_resources/multilevel", "base_resources/shrug", 1)
        legacy_candidates = [legacy_dir_raw]
        if legacy_name and legacy_dir_raw.endswith("/" + resolved.name):
            legacy_candidates.append(legacy_dir_raw[: -len(resolved.name)] + legacy_name)
        for legacy_raw in legacy_candidates:
            legacy_resolved = _resolve_single_path(
                legacy_raw, root=root, prefer_storage_map=prefer_storage_map
            )
            if legacy_resolved.exists():
                return legacy_resolved
            if legacy_name:
                alt = legacy_resolved.with_name(legacy_name)
                if alt.exists():
                    return alt

    return resolved


def resolve_multilevel_resource(
    filename: str = "",
    *,
    base_dir: str | Path | None = None,
) -> Path:
    """Resolve a multilevel base resource file under ``data/base_resources/multilevel``."""

    canonical = Path("data") / "base_resources" / "multilevel"
    if filename:
        canonical = canonical / filename
    return resolve_data_path(canonical, base_dir=base_dir)
