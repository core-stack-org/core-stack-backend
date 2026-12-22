"""Fetch one tehsil's prod data for sanity-config testing.

Downloads, into <cache>/<state>__<district>__<tehsil>/:
  metadata/                  layer catalog + tehsil_data (via public_api_client)
  vector/<config>.geojson    the prod vector layer each config validates
  stats.xlsx                 one sheet per config sheet_name found in tehsil_data

Run inside the conda env (geo libraries need it), from the repo root:
  conda run -n corestackenv python .claude/skills/sanity-config/scripts/fetch_tehsil.py \
      --state jharkhand --district dumka --tehsil masalia [--configs cropping_intensity,terrain]
  ... fetch_tehsil.py --check-key     # is an API key configured? (never prints it)
  ... fetch_tehsil.py --locations     # list active states/districts/tehsils

A layer the catalog doesn't list is fetched from GeoServer by its
wfs_fallback name (references/layer_map.yaml). For a tehsil that isn't active
in the API (no catalog, no stats sheets, e.g. Latur / Latur), --wfs-only
fetches every layer GeoServer has by those names; no API key is needed, and
there is no stats.xlsx, so only vector rules run:
  ... fetch_tehsil.py --wfs-only --state maharashtra --district latur --tehsil latur

The API key comes from --key-file, else PUBLIC_API_X_API_KEY, else the per-user
file written by set_api_key.py (see api_key.py). It is passed to the client
through the environment and never printed.
"""

import argparse
import json
import os
import re
import subprocess
import sys
import urllib.request
from pathlib import Path

import pandas as pd
import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
from api_key import SETUP_HINT, resolve_api_key  # noqa: E402

SKILL_DIR = Path(__file__).resolve().parents[1]
REPO_DIR = SKILL_DIR.parents[2]
CONFIG_DIR = REPO_DIR / "utilities" / "sanity" / "configs"
DEFAULT_CACHE = Path.home() / ".cache" / "core-stack-sanity-latest"
GEOSERVER_WFS = (
    "https://geoserver.core-stack.org:8443/geoserver/{workspace}/ows?service=WFS"
    "&version=1.0.0&request=GetFeature&typeName={workspace}:{name}"
)


def slug(value: str) -> str:
    return re.sub(r"[^a-z0-9]+", "_", value.strip().lower()).strip("_")


def geoserver_name(value: str) -> str:
    """A location as GeoServer layer names spell it: valid_gee_text
    (utilities/gee_utils.py) of the lowercased name, which keeps hyphens
    ("Shirur-Anantpal" is "shirur-an" in the catalog's location names)."""
    return re.sub(r"[^a-z0-9 ,:;_-]", "", value.strip().lower()).replace(" ", "_")


def load_config(stem: str) -> dict:
    return yaml.safe_load((CONFIG_DIR / f"{stem}.yaml").read_text(encoding="utf-8-sig"))


def run_client(args, out_dir: Path, cache: Path) -> None:
    key, source = resolve_api_key(args.key_file)
    if key is None:
        sys.exit(f"API key: {source}.\n{SETUP_HINT}")
    env = dict(os.environ, PUBLIC_API_X_API_KEY=key)
    active = cache / "active_locations.json"
    cmd = [
        sys.executable,
        str(REPO_DIR / "installation" / "public_api_client.py"),
        "--active-locations-file", str(active),
    ]
    if not active.is_file():
        cmd.append("--refresh-active-locations")
    cmd += [
        "download",
        "--state", args.state, "--district", args.district, "--tehsil", args.tehsil,
        "--datasets", "layer_catalog,tehsil_data", "--metadata-only",
        "--output-dir", str(out_dir),
    ]
    result = subprocess.run(cmd, env=env, capture_output=True, text=True)
    if result.returncode != 0:
        # The client explains unmatched locations; surface that, nothing else.
        sys.exit(result.stdout[-2000:] + result.stderr[-2000:])


def fetch_vector(url: str, dest: Path) -> int:
    if "outputFormat" not in url:
        url += "&outputFormat=application/json"
    with urllib.request.urlopen(url, timeout=300) as response:
        data = response.read()
    if data.lstrip()[:1] == b"<":
        # GeoServer answers an unknown typeName with an XML exception report.
        raise RuntimeError("not on GeoServer")
    dest.write_bytes(data)
    return len(json.loads(data).get("features", []))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--state")
    parser.add_argument("--district")
    parser.add_argument("--tehsil")
    parser.add_argument("--configs", help="Comma-separated config stems (default: all)")
    parser.add_argument("--cache", type=Path, default=DEFAULT_CACHE)
    parser.add_argument("--key-file", help="File holding only the API key (default: environment, then the "
                        "per-user config file written by set_api_key.py)")
    parser.add_argument("--check-key", action="store_true",
                        help="Report whether an API key is configured (never prints it) and exit")
    parser.add_argument("--locations", action="store_true",
                        help="List the active states/districts/tehsils and exit")
    parser.add_argument("--wfs-only", action="store_true",
                        help="Skip the API (for a tehsil that isn't active there) and fetch every layer "
                        "from GeoServer by its wfs_fallback name; no stats sheets")
    args = parser.parse_args()
    if args.check_key:
        key, source = resolve_api_key(args.key_file)
        print(f"API key: configured ({source})" if key else f"API key: {source}.\n{SETUP_HINT}")
        sys.exit(0 if key else 1)
    if args.locations:
        key, source = resolve_api_key(args.key_file)
        if key is None:
            sys.exit(f"API key: {source}.\n{SETUP_HINT}")
        client = REPO_DIR / "installation" / "public_api_client.py"
        sys.exit(subprocess.call([sys.executable, str(client), "locations"],
                                 env=dict(os.environ, PUBLIC_API_X_API_KEY=key)))
    if not (args.state and args.district and args.tehsil):
        parser.error("--state, --district and --tehsil are required to fetch")

    args.cache.mkdir(parents=True, exist_ok=True)
    out_dir = args.cache / "__".join(slug(v) for v in (args.state, args.district, args.tehsil))
    (out_dir / "vector").mkdir(parents=True, exist_ok=True)

    meta = out_dir / "metadata"
    if args.wfs_only:
        # No catalog and no tehsil_data: the location is the one given, and
        # validate.py finds the folder by its metadata directory.
        meta.mkdir(exist_ok=True)
        resolved = {"state": args.state, "district": args.district, "tehsil": args.tehsil, "source": "wfs-only"}
        (meta / "resolved_location.json").write_text(json.dumps(resolved, indent=2))
        layers, tehsil_data = [], {}
    else:
        if not (meta / "tehsil_data.json").is_file():
            run_client(args, out_dir, args.cache)
        resolved = json.loads((meta / "resolved_location.json").read_text())
        layers = json.loads((meta / "generated_layer_urls.json").read_text())
        layers = layers if isinstance(layers, list) else layers.get("layers", layers)
        tehsil_data = json.loads((meta / "tehsil_data.json").read_text())
    district, tehsil = geoserver_name(resolved["district"]), geoserver_name(resolved["tehsil"])
    print(f"{resolved['state']} / {resolved['district']} / {resolved['tehsil']} -> {out_dir}"
          + (" (WFS only: no catalog, no stats sheets)" if args.wfs_only else ""))
    layer_map = yaml.safe_load((SKILL_DIR / "references" / "layer_map.yaml").read_text())

    all_stems = sorted(p.stem for p in CONFIG_DIR.glob("*.yaml"))
    # Sheets are free (already in tehsil_data), so always write every config's
    # sheet; --configs only limits which vector layers get downloaded.
    sheets = {}
    for stem in all_stems:
        for sheet in load_config(stem).get("sheet_names") or []:
            rows = tehsil_data.get(sheet)
            if rows:
                sheets[sheet] = pd.DataFrame(rows)

    for stem in args.configs.split(",") if args.configs else all_stems:
        target = layer_map.get(stem)
        if target is None:
            print(f"  {stem:34} vector: none on prod (layer_map: null)")
            continue
        def wfs_match(type_name):
            workspace, name = type_name.format(district=district, tehsil=tehsil).split(":", 1)
            return {"layer_name": name, "layer_url": GEOSERVER_WFS.format(workspace=workspace, name=name),
                    "layer_version": "wfs"}

        if "wfs" in target:
            # On prod GeoServer but never in the generated-layer catalog.
            match = wfs_match(target["wfs"])
        elif args.wfs_only:
            if "wfs_fallback" not in target:
                print(f"  {stem:34} vector: skipped (no wfs_fallback name in layer_map)")
                continue
            match = wfs_match(target["wfs_fallback"])
        else:
            pattern = re.compile(target["layer"].format(district=district, tehsil=tehsil))
            candidates = [
                l for l in layers if l.get("layer_type") == "vector"
                and l.get("dataset_name") == target["dataset"] and pattern.search(l["layer_name"])
            ]
            if target.get("pick") == "latest_year":
                # Year-suffixed layers (e.g. soge_vector_<d>_<t>_2025): prefer the newest.
                def year(layer):
                    found = re.search(r"_(\d{4})$", layer["layer_name"])
                    return int(found.group(1)) if found else 0
                candidates.sort(key=year, reverse=True)
            match = candidates[0] if candidates else None
            if match is None and "wfs_fallback" in target:
                # The catalog drops some layers GeoServer still serves.
                match = wfs_match(target["wfs_fallback"])
                match["layer_version"] = "wfs (not in catalog)"
            if match is None:
                print(f"  {stem:34} vector: NOT FOUND ({target['dataset']} / {pattern.pattern})")
                continue
        dest = out_dir / "vector" / f"{stem}.geojson"
        if dest.is_file():
            print(f"  {stem:34} vector: cached {match['layer_name']}")
            continue
        try:
            n = fetch_vector(match["layer_url"], dest)
            print(f"  {stem:34} vector: {match['layer_name']} v{match.get('layer_version')} ({n} features)")
        except Exception as exc:  # one broken layer shouldn't stop the rest
            dest.unlink(missing_ok=True)
            print(f"  {stem:34} vector: FAILED {match['layer_name']}: {exc}")

    if sheets:
        with pd.ExcelWriter(out_dir / "stats.xlsx") as writer:
            for sheet, frame in sheets.items():
                frame.to_excel(writer, sheet_name=sheet[:31], index=False)
    print(f"  excel sheets written: {len(sheets)}")


if __name__ == "__main__":
    main()
