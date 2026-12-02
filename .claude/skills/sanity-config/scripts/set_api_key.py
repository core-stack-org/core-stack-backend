"""Store the CoRE Stack public API key for the sanity-config scripts.

Run this yourself, in your own terminal, so the key never passes through a
chat or a log:

  ~/miniconda3/bin/conda run -n corestackenv python .claude/skills/sanity-config/scripts/set_api_key.py

It asks for the key without echoing it, checks it against the API, and writes
$XDG_CONFIG_HOME/core-stack/public-api.env (default ~/.config/...) with mode
0600 in a 0700 folder. The scripts then find it on their own. To replace the
key, run this again; to remove it, delete that file.
"""

import argparse
import getpass
import json
import os
import sys
import urllib.error
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from api_key import CONFIG_PATH, ENV_VAR  # noqa: E402

BASE_URL = "https://geoserver.core-stack.org/api/v1"


def check(key: str) -> str:
    """Call a cheap endpoint with the key; return an error message or ''."""
    request = urllib.request.Request(
        f"{BASE_URL}/get_active_locations/",
        headers={"X-API-Key": key, "User-Agent": "corestack-sanity-config"},
    )
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            json.load(response)
        return ""
    except urllib.error.HTTPError as exc:
        return f"the API answered HTTP {exc.code}"
    except Exception as exc:  # network trouble, bad JSON
        return f"could not check the key ({type(exc).__name__})"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--no-check", action="store_true", help="Store the key without checking it against the API")
    args = parser.parse_args()

    if not sys.stdin.isatty():
        sys.exit("Run this in an interactive terminal: it reads the key with a hidden prompt.")
    key = getpass.getpass("CoRE Stack API key (input hidden): ").strip()
    if not key:
        sys.exit("No key entered; nothing stored.")
    if not args.no_check:
        problem = check(key)
        if problem:
            sys.exit(f"Not stored: {problem}. Check the key, or use --no-check to store it anyway.")

    CONFIG_PATH.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(CONFIG_PATH.parent, 0o700)
    tmp = CONFIG_PATH.with_suffix(".tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as handle:
        handle.write(f"# CoRE Stack public API key, written by set_api_key.py\n{ENV_VAR}={key}\n")
    os.replace(tmp, CONFIG_PATH)
    os.chmod(CONFIG_PATH, 0o600)
    print(f"Stored in {CONFIG_PATH} (mode 600).")


if __name__ == "__main__":
    main()
