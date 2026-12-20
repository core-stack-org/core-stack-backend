#!/usr/bin/env python3
"""Download all Aspirational Blocks Programme (ABP) datasets from Champions of Change.

Downloads every public JSON API endpoint, metadata config, geospatial coordinate
table, quarterly delta ranking snapshot, and official Excel workbook exposed by
``https://abp.championsofchange.gov.in/`` into ``data/abp/raw/`` (resolved via
``utilities.pipelines.data_paths.resolve_data_path``), writing a deterministic
``download_manifest.json`` with byte sizes, SHA-256 digests, and timestamps.

Usage::

    python utilities/scripts/download_abp_datasets.py
    python utilities/scripts/download_abp_datasets.py --force
    python utilities/scripts/download_abp_datasets.py --out-dir data/abp/raw
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

def _default_out_dir() -> Path:
    try:
        from utilities.pipelines.data_paths import resolve_data_path

        return resolve_data_path("data/abp/raw")
    except Exception:
        return REPO_ROOT / "data" / "abp" / "raw"

BASE_URL = "https://abp.championsofchange.gov.in/"
USER_AGENT = "Mozilla/5.0 (compatible; CoRE-Stack-ABP-Downloader/1.0)"

STATIC_ENDPOINTS: tuple[tuple[str, str], ...] = (
    # Core configuration & indicator dictionaries
    ("config/scorecard-config.json", "config/scorecard-config.json"),
    ("config/scorecards.json", "config/scorecards.json"),
    ("config/india_data.json", "config/india_data.json"),
    ("config/params.json", "config/params.json"),
    # Master lists & coordinates
    ("aspirational_blocks", "api/aspirational_blocks.json"),
    ("aspirational_districts", "api/aspirational_districts.json"),
    ("assets/lat_longs_final.json", "assets/lat_longs_final.json"),
    # Complete block, district & state scorecard payloads
    ("block_scorecard_data", "api/block_scorecard_data.json"),
    ("state_scorecard_data", "api/state_scorecard_data.json"),
    # Portal KPI metadata, ranking calendar, and best-practices catalog
    ("wp_home_kpi", "api/wp_home_kpi.json"),
    ("resource-master", "api/resource_master.json"),
    ("ranking_month_year_master", "api/ranking_month_year_master.json"),
    ("themes_kpi", "api/themes_kpi_best_practices.json"),
    # Official downloadable Excel workbooks
    ("public-assets/resources/ABP_KPI-Data.xlsx", "workbooks/ABP_KPI-Data.xlsx"),
    ("public-assets/resources/ABP_Quarterly_Ranks.xlsx", "workbooks/ABP_Quarterly_Ranks.xlsx"),
    ("indicators_download", "workbooks/indicators_download.xlsx"),
)


def utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def fetch_bytes(url: str, *, timeout: int = 45, retries: int = 3) -> tuple[bytes, str]:
    last_err: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.read(), str(resp.headers.get("Content-Type") or "")
        except Exception as exc:
            last_err = exc
            if attempt < retries:
                time.sleep(1.5 * attempt)
    raise RuntimeError(f"Failed to fetch {url}: {last_err}") from last_err


def download_file(
    url: str,
    dest: Path,
    *,
    force: bool = False,
    expect_json: bool = False,
) -> dict[str, Any]:
    dest.parent.mkdir(parents=True, exist_ok=True)
    if not force and dest.is_file() and dest.stat().st_size > 0:
        data = dest.read_bytes()
        return {
            "url": url,
            "path": str(dest),
            "bytes": len(data),
            "sha256": sha256_bytes(data),
            "status": "skipped_existing",
        }

    t0 = time.perf_counter()
    data, content_type = fetch_bytes(url)
    if expect_json:
        # Validate JSON integrity before persisting
        json.loads(data.decode("utf-8"))
    tmp = dest.with_suffix(dest.suffix + ".part")
    tmp.write_bytes(data)
    tmp.replace(dest)
    elapsed = round(time.perf_counter() - t0, 2)
    return {
        "url": url,
        "path": str(dest),
        "content_type": content_type,
        "bytes": len(data),
        "sha256": sha256_bytes(data),
        "elapsed_seconds": elapsed,
        "status": "downloaded",
    }


def download_all(
    out_dir: Path,
    *,
    force: bool = False,
    include_best_practices: bool = True,
) -> dict[str, Any]:
    out_dir.mkdir(parents=True, exist_ok=True)
    records: list[dict[str, Any]] = []

    for endpoint, rel_path in STATIC_ENDPOINTS:
        if not include_best_practices and endpoint == "themes_kpi":
            continue
        url = urllib.parse.urljoin(BASE_URL, endpoint)
        dest = out_dir / rel_path
        expect_json = rel_path.endswith(".json")
        rec = download_file(url, dest, force=force, expect_json=expect_json)
        rec["endpoint"] = endpoint
        rec["relative_path"] = rel_path
        records.append(rec)
        print(f"[{rec['status']:16s}] {rel_path:42s} ({rec['bytes']:>10,} bytes)")

    # Download all quarterly ranking snapshots from ranking_month_year_master
    master_path = out_dir / "api/ranking_month_year_master.json"
    periods = json.loads(master_path.read_text(encoding="utf-8"))
    combined_rankings: list[dict[str, Any]] = []
    for period in periods:
        year = str(period["year"]).strip()
        month = str(period["month"]).strip()
        qs = urllib.parse.urlencode({"filter_type": "rank", "month": month, "year": year})
        endpoint = f"get_data_ranking?{qs}"
        url = urllib.parse.urljoin(BASE_URL, endpoint)
        safe_period = f"{year}_{month}".replace(" ", "_").lower()
        rel_path = f"rankings/ranking_{safe_period}.json"
        dest = out_dir / rel_path
        rec = download_file(url, dest, force=force, expect_json=True)
        rec["endpoint"] = endpoint
        rec["relative_path"] = rel_path
        rows = json.loads(dest.read_text(encoding="utf-8"))
        rec["row_count"] = len(rows)
        records.append(rec)
        for row in rows:
            entry = dict(row)
            entry.setdefault("year", year)
            entry.setdefault("month", month)
            combined_rankings.append(entry)
        print(f"[{rec['status']:16s}] {rel_path:42s} ({len(rows):>4} rows, {rec['bytes']:>8,} bytes)")

    combined_path = out_dir / "rankings/all_quarterly_rankings.json"
    combined_bytes = json.dumps(combined_rankings, ensure_ascii=False, indent=2).encode("utf-8")
    combined_path.write_bytes(combined_bytes)

    # Also unpack block_scorecard_data sub-tables as standalone JSON files for easy inspection
    bsd_path = out_dir / "api/block_scorecard_data.json"
    bsd = json.loads(bsd_path.read_text(encoding="utf-8"))
    unpacked_dir = out_dir / "unpacked"
    unpacked_dir.mkdir(parents=True, exist_ok=True)
    unpacked_counts: dict[str, int] = {}
    for key, rows in bsd.items():
        if isinstance(rows, list):
            (unpacked_dir / f"{key}.json").write_text(
                json.dumps(rows, ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
            unpacked_counts[key] = len(rows)

    manifest: dict[str, Any] = {
        "source": BASE_URL,
        "downloaded_at_utc": utc_now(),
        "out_dir": str(out_dir),
        "file_count": len(records),
        "total_bytes": sum(int(r["bytes"]) for r in records),
        "ranking_periods": periods,
        "combined_ranking_rows": len(combined_rankings),
        "block_scorecard_tables": unpacked_counts,
        "files": records,
    }
    manifest_path = out_dir / "download_manifest.json"
    manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"\nSaved manifest -> {manifest_path} ({manifest['file_count']} files, {manifest['total_bytes'] / 1e6:.2f} MB)")
    return manifest


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Download all NITI Aayog Aspirational Blocks Programme (ABP) datasets."
    )
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=_default_out_dir(),
        help="Destination directory for raw downloads (default: data/abp/raw).",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Re-download files even if they already exist locally.",
    )
    parser.add_argument(
        "--skip-best-practices",
        action="store_true",
        help="Skip downloading the 4.7 MB themes_kpi best-practices catalog.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    download_all(
        args.out_dir,
        force=args.force,
        include_best_practices=not args.skip_best_practices,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
