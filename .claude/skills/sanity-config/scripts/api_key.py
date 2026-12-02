"""Find the CoRE Stack public API key without ever printing it.

Lookup order:
  1. an explicit key file (--key-file), if given;
  2. the PUBLIC_API_X_API_KEY environment variable;
  3. the per-user config file written by set_api_key.py:
     $XDG_CONFIG_HOME/core-stack/public-api.env (default ~/.config/...),
     a .env file readable only by its owner (mode 0600).

Callers get the key and a description of where it came from; only the
description is ever shown.
"""

import os
import stat
from pathlib import Path
from typing import Optional, Tuple

ENV_VAR = "PUBLIC_API_X_API_KEY"
CONFIG_PATH = (
    Path(os.environ.get("XDG_CONFIG_HOME") or Path.home() / ".config") / "core-stack" / "public-api.env"
)
SETUP_HINT = (
    "No CoRE Stack API key is configured. Run this in your own terminal (not through Claude), "
    "from the repo root:\n"
    "  ~/miniconda3/bin/conda run -n corestackenv python .claude/skills/sanity-config/scripts/set_api_key.py\n"
    "It prompts for the key without echoing it and stores it in "
    f"{CONFIG_PATH} (readable only by you). Get a key at https://dashboard.core-stack.org/."
)


def read_env_file(path: Path) -> dict:
    values = {}
    for line in path.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        name, _, value = line.partition("=")
        values[name.strip()] = value.strip().strip("'\"")
    return values


def resolve_api_key(key_file: Optional[str] = None) -> Tuple[Optional[str], str]:
    """Return (key, source). key is None when nothing is configured."""
    if key_file:
        path = Path(key_file).expanduser()
        if not path.is_file():
            return None, f"key file {path} not found"
        return path.read_text().strip() or None, f"key file {path}"
    if os.environ.get(ENV_VAR, "").strip():
        return os.environ[ENV_VAR].strip(), f"environment variable {ENV_VAR}"
    if CONFIG_PATH.is_file():
        mode = stat.S_IMODE(CONFIG_PATH.stat().st_mode)
        if mode & 0o077:
            return None, f"{CONFIG_PATH} is readable by others (mode {oct(mode)}); run chmod 600 on it"
        key = read_env_file(CONFIG_PATH).get(ENV_VAR, "").strip()
        if key:
            return key, f"config file {CONFIG_PATH}"
    return None, "not configured"
