#!/usr/bin/env python3
"""Single-command local/production readiness check and deployment verifier.

This script verifies all prerequisites for the six multilevel SHRUG v2.2
pipelines without pushing to Git or modifying live GeoServer/production DB:

1. Checks all required SQLite sidecars, crosswalk, and boundary cache under
   ``data/base_resources/shrug/`` (resolved via ``utilities.pipelines.data_paths``).
2. Verifies the 200-400 line top-two-file budget across all six pipelines.
3. Validates all 10 Markdown documentation files and every local code link.
4. Optionally registers STAC vector metadata and units (``--register-stac``).
5. Runs core unit tests, STAC unit schema tests, and the 52-location API suite
   (skip the slow API suite with ``--quick`` when doing a fast smoke check).
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from utilities.pipelines.data_paths import resolve_data_path, resolve_shrug_resource

PIPELINES = (
    "pm25",
    "rwi",
    "viirs_nightlights",
    "vcf_forest",
    "secc_consumption",
    "economic_census",
)

REQUIRED_SHRUG_FILES = (
    "shrug_keys.sqlite",
    "shrug_pm25.sqlite",
    "shrug_rwi_pop.sqlite",
    "shrug_viirs_annual.sqlite",
    "shrug_vcf.sqlite",
    "shrug_secc_cons.sqlite",
    "shrug_ec13.sqlite",
    "cs_admin_shrid_crosswalk.sqlite",
    "cs_admin_multilevel_boundaries.gpkg",
    "cs_admin_shrid_crosswalk_audit.json",
)


def _check_storage() -> dict[str, object]:
    admin_path = resolve_data_path("data/base_resources/cs_admin_standard.gpkg")
    missing: list[str] = []
    if not admin_path.is_file():
        missing.append("data/base_resources/cs_admin_standard.gpkg")
    total_bytes = 0
    for fname in REQUIRED_SHRUG_FILES:
        resolved = resolve_shrug_resource(fname)
        if not resolved.is_file():
            missing.append(f"data/base_resources/shrug/{fname}")
        else:
            total_bytes += resolved.stat().st_size
    if missing:
        raise FileNotFoundError(f"Missing required SHRUG runtime files: {missing}")

    audit_path = resolve_shrug_resource("cs_admin_shrid_crosswalk_audit.json")
    audit = json.loads(audit_path.read_text(encoding="utf-8"))
    return {
        "admin_gpkg": str(admin_path),
        "shrug_runtime_gb": round(total_bytes / 1e9, 2),
        "crosswalk_match_pct": audit.get("overall_match_pct"),
        "matched_admin_rows": audit.get("matched_admin_rows"),
        "total_admin_rows": audit.get("total_admin_rows"),
    }


def _check_line_budget() -> dict[str, int]:
    totals: dict[str, int] = {}
    for pkg in PIPELINES:
        pkg_dir = REPO_ROOT / "computing" / "misc" / pkg
        n_ind = len((pkg_dir / "indicators.py").read_text(encoding="utf-8").splitlines())
        n_pip = len((pkg_dir / "pipeline.py").read_text(encoding="utf-8").splitlines())
        total = n_ind + n_pip
        if not (200 <= total <= 400):
            raise AssertionError(f"{pkg} top-two-file line budget out of range: {total}")
        totals[pkg] = total
    return totals


def _check_markdown_docs() -> dict[str, int]:
    md_files = sorted([
        *REPO_ROOT.glob("docs/shrug_pipelines/*.md"),
        *[REPO_ROOT / f"computing/misc/{p}/README.md" for p in PIPELINES],
    ])
    if len(md_files) > 10:
        raise AssertionError(f"Markdown file count {len(md_files)} exceeds maximum 10.")
    link_re = re.compile(r"\[[^\]]+\]\(([^)]+)\)")
    checked = 0
    broken: list[tuple[str, str]] = []
    for md in md_files:
        for raw_target in link_re.findall(md.read_text(encoding="utf-8")):
            if raw_target.startswith(("http://", "https://", "mailto:", "#")):
                continue
            target_path = raw_target.split("#", 1)[0]
            if not target_path:
                continue
            checked += 1
            if not (md.parent / target_path).resolve().exists():
                broken.append((str(md.relative_to(REPO_ROOT)), raw_target))
    if broken:
        raise AssertionError(f"Broken local Markdown links: {broken}")
    return {"markdown_files": len(md_files), "local_links_verified": checked}


def _run_py(rel_script: str, *extra_args: str) -> float:
    t0 = time.perf_counter()
    env = dict(os.environ)
    env["PYTHONPATH"] = str(REPO_ROOT)
    proc = subprocess.run(
        [sys.executable, str(REPO_ROOT / rel_script), *extra_args],
        cwd=str(REPO_ROOT),
        env=env,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"Command failed ({proc.returncode}): {rel_script}")
    return round(time.perf_counter() - t0, 2)


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Verify and prepare the six multilevel SHRUG pipelines for deployment."
    )
    parser.add_argument(
        "--register-stac",
        action="store_true",
        help="Re-run register_shrug_stac_metadata.py before verifying tests.",
    )
    parser.add_argument(
        "--quick",
        action="store_true",
        help="Skip the 52-location API suite for a fast 2-second preflight check.",
    )
    parser.add_argument(
        "--export-docx",
        action="store_true",
        help="Regenerate the team review Word brief under outputs/.",
    )
    args = parser.parse_args()

    print("[1/5] Checking data/base_resources/shrug/ runtime files...")
    storage_info = _check_storage()
    print("      OK:", json.dumps(storage_info))

    print("[2/5] Checking 200-400 line top-two-file budget...")
    line_info = _check_line_budget()
    print("      OK:", json.dumps(line_info))

    print("[3/5] Checking all 10 Markdown guides and local code links...")
    md_info = _check_markdown_docs()
    print("      OK:", json.dumps(md_info))

    if args.register_stac:
        print("[4/5] Registering STAC metadata and units...")
        sec = _run_py("utilities/scripts/register_shrug_stac_metadata.py")
        print(f"      OK ({sec}s)")
    else:
        print("[4/5] Skipping STAC rewrite (pass --register-stac to refresh CSVs).")

    print("[5/5] Running automated verification suites...")
    s1 = _run_py("computing/misc/tests/test_shrug_core_helpers.py", "-v")
    s2 = _run_py("utilities/test_populate_stac_vector_units.py", "-v")
    print(f"      Core helpers OK ({s1}s), STAC unit schema OK ({s2}s)")
    if not args.quick:
        s3 = _run_py("computing/misc/tests/test_shrug_multilevel_api_40plus.py")
        print(f"      52-location multilevel API suite OK ({s3}s)")

    if args.export_docx:
        s4 = _run_py("utilities/scripts/export_shrug_brief_docx.py")
        print(f"      Word brief regenerated OK ({s4}s)")

    print("\nREADY: All six multilevel SHRUG pipelines passed local deployment checks.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
