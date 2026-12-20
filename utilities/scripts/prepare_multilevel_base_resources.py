#!/usr/bin/env python3
"""Download upstream SHRUG v2.2 source archives and build indexed wide SQLite sidecars.

This script writes raw source archives to an external or local raw directory and
materializes indexed SQLite sidecars into ``data/base_resources/multilevel/``
(resolved through ``utilities.pipelines.data_paths``). Each SQLite sidecar
keeps full detail across all years, categories, and aggregation tables
(SHRID, Census 2011 subdistrict, and Census 2011 district).
"""

from __future__ import annotations

import argparse
import io
import json
import os
import shutil
import sqlite3
import sys
import tempfile
import time
import urllib.request
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

import pandas as pd
import polars as pl

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from utilities.pipelines.data_paths import resolve_data_path

SHRUG_CATALOG_URL = "https://www.devdatalab.org/shrug_download/data"
USER_AGENT = "CoRE-Stack-Multilevel-Builder/1.0"

REQUIRED_ARCHIVES: tuple[str, ...] = (
    # Core keys and weights
    "shrug-pc-keys-csv.zip",
    "shrug-shrid-keys-csv.zip",
    "shrug-shrid-wt-csv.zip",
    "shrug-pc11subdist-wt-csv.zip",
    "shrug-pc11dist-wt-csv.zip",
    # Open polygons (GeoPackage)
    "shrug-shrid-poly-gpkg.zip",
    "shrug-pc11state-poly-gpkg.zip",
    "shrug-pc11dist-poly-gpkg.zip",
    "shrug-pc11subdist-poly-gpkg.zip",
    # Six SHRUG dataset modules (RWI and HRSL pop archives matched by suffix below)
    "shrug-pm25-csv.zip",
    "shrug-viirs-annual-csv.zip",
    "shrug-vcf-csv.zip",
    "shrug-secc-cons-rural-csv.zip",
    "shrug-secc-cons-urban-csv.zip",
    "shrug-ec13-csv.zip",
)

REQUIRED_ARCHIVE_SUFFIXES: tuple[str, ...] = (
    "-rwi-csv.zip",
    "-pop-csv.zip",
)


def utc_now() -> str:
    """Return an ISO UTC timestamp without microseconds."""

    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def fetch_catalog_urls() -> dict[str, str]:
    """Fetch fresh presigned download URLs indexed by archive file name."""

    req = urllib.request.Request(SHRUG_CATALOG_URL, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(req, timeout=30) as resp:
        rows = json.loads(resp.read().decode("utf-8"))
    mapping: dict[str, str] = {}
    for row in rows:
        for field in ("primary_download", "secondary_download"):
            url = str(row.get(field) or "").strip()
            if not url:
                continue
            name = url.split("?")[0].split("/")[-1]
            if name:
                mapping[name] = url
    return mapping


def _valid_zip(path: Path) -> bool:
    if not path.is_file() or path.stat().st_size < 100:
        return False
    try:
        with zipfile.ZipFile(path, "r") as zf:
            return len(zf.namelist()) > 0
    except zipfile.BadZipFile:
        return False


def download_archive(name: str, url: str, raw_dir: Path, *, force: bool = False) -> Path:
    """Download one SHRUG archive if missing or corrupted."""

    raw_dir.mkdir(parents=True, exist_ok=True)
    target = raw_dir / name
    if not force and _valid_zip(target):
        print(f"[skip] {name} already present ({target.stat().st_size / 1e6:.1f} MB)")
        return target

    tmp = raw_dir / f".{name}.part"
    for attempt in range(1, 4):
        try:
            t0 = time.perf_counter()
            req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
            with urllib.request.urlopen(req, timeout=180) as resp, tmp.open("wb") as out:
                shutil.copyfileobj(resp, out, length=1024 * 1024)
            if not _valid_zip(tmp):
                raise RuntimeError(f"Downloaded archive {name} is not a valid zip file.")
            tmp.replace(target)
            elapsed = time.perf_counter() - t0
            mb = target.stat().st_size / 1e6
            print(f"[ok]   {name} ({mb:.1f} MB in {elapsed:.1f}s)")
            return target
        except Exception as exc:
            if tmp.exists():
                tmp.unlink()
            if attempt == 3:
                raise RuntimeError(f"Failed to download {name}: {exc}") from exc
            print(f"[retry {attempt}] {name}: {exc}")
            time.sleep(2 * attempt)
    return target


def extract_zip_member(zip_path: Path, suffix: str, dest_dir: Path) -> list[Path]:
    """Extract files matching a suffix from a zip archive into a target folder."""

    dest_dir.mkdir(parents=True, exist_ok=True)
    extracted: list[Path] = []
    with zipfile.ZipFile(zip_path, "r") as zf:
        for member in zf.namelist():
            if member.endswith("/") or "__MACOSX" in member:
                continue
            if not member.lower().endswith(suffix.lower()):
                continue
            out_path = dest_dir / Path(member).name
            if not out_path.exists() or out_path.stat().st_size == 0:
                with zf.open(member, "r") as src, out_path.open("wb") as dst:
                    shutil.copyfileobj(src, dst, length=1024 * 1024)
            extracted.append(out_path)
    return extracted


def _find_csv_member(zf: zipfile.ZipFile, must_contain: Iterable[str]) -> str | None:
    tokens = [token.lower() for token in must_contain]
    for name in zf.namelist():
        lower = Path(name).name.lower()
        if not lower.endswith(".csv") or "__MACOSX" in name:
            continue
        if all(token in lower for token in tokens):
            return name
    return None


def _read_zip_csv_polars(
    zip_path: Path,
    must_contain: Iterable[str],
    *,
    schema_overrides: dict[str, Any] | None = None,
) -> tuple[str, pl.DataFrame]:
    """Read one matching CSV member from a zip archive with Polars."""

    with zipfile.ZipFile(zip_path, "r") as zf:
        member = _find_csv_member(zf, must_contain)
        if not member:
            raise FileNotFoundError(
                f"No CSV matching {list(must_contain)} in {zip_path.name}. "
                f"Members: {zf.namelist()}"
            )
        raw_bytes = zf.read(member)
    frame = pl.read_csv(
        io.BytesIO(raw_bytes),
        infer_schema_length=20000,
        schema_overrides=schema_overrides or {},
        null_values=["", "NA", "NaN", "."],
        ignore_errors=False,
    )
    return Path(member).name, frame


def _open_fast_sqlite(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(path)
    conn.execute("PRAGMA journal_mode = DELETE")
    conn.execute("PRAGMA synchronous = OFF")
    conn.execute("PRAGMA temp_store = MEMORY")
    conn.execute("PRAGMA cache_size = -128000")
    return conn


def _polars_sql_type(dtype: pl.DataType) -> str:
    if dtype.is_integer():
        return "INTEGER"
    if dtype.is_float():
        return "REAL"
    return "TEXT"


def _write_polars_table(
    conn: sqlite3.Connection,
    frame: pl.DataFrame,
    table_name: str,
    *,
    index_columns: tuple[str, ...] = (),
    unique_index: bool = False,
) -> int:
    """Write a Polars DataFrame into SQLite directly in chunks and index key columns."""

    conn.execute(f'DROP TABLE IF EXISTS "{table_name}"')
    col_defs = ", ".join(f'"{col}" {_polars_sql_type(dtype)}' for col, dtype in frame.schema.items())
    conn.execute(f'CREATE TABLE "{table_name}" ({col_defs})')
    placeholders = ", ".join(["?"] * len(frame.columns))
    insert_sql = f'INSERT INTO "{table_name}" VALUES ({placeholders})'
    chunk_size = 50_000
    total = frame.height
    for offset in range(0, total, chunk_size):
        chunk = frame.slice(offset, chunk_size)
        conn.executemany(insert_sql, chunk.iter_rows())
    if index_columns:
        cols_sql = ", ".join(f'"{col}"' for col in index_columns)
        idx_name = f"idx_{table_name}_{'_'.join(index_columns)}"
        uniq = "UNIQUE " if unique_index else ""
        conn.execute(
            f'CREATE {uniq}INDEX IF NOT EXISTS "{idx_name}" ON "{table_name}" ({cols_sql})'
        )
    return int(total)


def _write_sidecar_metadata(
    conn: sqlite3.Connection,
    dataset_name: str,
    details: dict[str, Any],
) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS local_pipeline_sidecar_metadata (
            dataset_name TEXT PRIMARY KEY,
            created_at_utc TEXT NOT NULL,
            details_json TEXT NOT NULL
        )
        """
    )
    conn.execute(
        """
        INSERT OR REPLACE INTO local_pipeline_sidecar_metadata
        (dataset_name, created_at_utc, details_json)
        VALUES (?, ?, ?)
        """,
        (dataset_name, utc_now(), json.dumps(details, sort_keys=True)),
    )


def _finalize_sqlite(tmp_db: Path, final_db: Path) -> None:
    with sqlite3.connect(tmp_db) as conn:
        conn.execute("PRAGMA optimize")
        conn.commit()
    final_db.parent.mkdir(parents=True, exist_ok=True)
    if final_db.exists():
        final_db.unlink()
    shutil.move(str(tmp_db), str(final_db))


def _normalize_pc11_ids(df: pl.DataFrame) -> pl.DataFrame:
    """Cast Census 2011 ID columns to nullable Int64 for exact joins."""

    exprs = []
    for col in ("pc11_state_id", "pc11_district_id", "pc11_subdistrict_id", "pc11_village_id", "pc11_town_id"):
        if col in df.columns:
            exprs.append(
                pl.col(col)
                .cast(pl.Utf8)
                .str.strip_chars()
                .cast(pl.Int64, strict=False)
                .alias(col)
            )
    return df.with_columns(exprs) if exprs else df


def build_keys_sqlite(raw_dir: Path, output_dir: Path, gp_csv_path: Path | None) -> Path:
    """Build ``shrid_keys.sqlite`` with PC11, location name, weight, and GP tables."""

    final_db = output_dir / "shrid_keys.sqlite"
    pc_zip = raw_dir / "shrug-pc-keys-csv.zip"
    shrid_zip = raw_dir / "shrug-shrid-keys-csv.zip"
    wt_zip = raw_dir / "shrug-shrid-wt-csv.zip"

    _, pc11r = _read_zip_csv_polars(pc_zip, ["pc11r_shrid_key"], schema_overrides={"shrid2": pl.Utf8})
    _, pc11u = _read_zip_csv_polars(pc_zip, ["pc11u_shrid_key"], schema_overrides={"shrid2": pl.Utf8})
    pc11r = _normalize_pc11_ids(pc11r)
    pc11u = _normalize_pc11_ids(pc11u)

    def _standard_pc11(df: pl.DataFrame, sector: str) -> pl.DataFrame:
        id_col = "pc11_village_id" if "pc11_village_id" in df.columns else "pc11_town_id"
        pop_col = next((c for c in df.columns if "tot_p" in c or "pop" in c), None)
        area_col = next((c for c in df.columns if "land_area" in c or "area" in c), None)
        select_exprs = [
            pl.col("shrid2").cast(pl.Utf8),
            pl.col("pc11_state_id").cast(pl.Int64, strict=False),
            pl.col("pc11_district_id").cast(pl.Int64, strict=False),
            (
                pl.col("pc11_subdistrict_id").cast(pl.Int64, strict=False)
                if "pc11_subdistrict_id" in df.columns
                else pl.lit(None, dtype=pl.Int64).alias("pc11_subdistrict_id")
            ),
            pl.col(id_col).cast(pl.Int64, strict=False).alias("pc11_village_id"),
            pl.lit(sector).alias("sector"),
            (
                pl.col(pop_col).cast(pl.Float64, strict=False).alias("pc11_pop")
                if pop_col
                else pl.lit(None, dtype=pl.Float64).alias("pc11_pop")
            ),
            (
                pl.col(area_col).cast(pl.Float64, strict=False).alias("pc11_area")
                if area_col
                else pl.lit(None, dtype=pl.Float64).alias("pc11_area")
            ),
        ]
        return df.select(select_exprs)

    pc11_all = pl.concat([_standard_pc11(pc11r, "rural"), _standard_pc11(pc11u, "urban")], how="vertical")
    # Compute each census unit's population and area share inside its SHRID
    shrid_totals = pc11_all.group_by("shrid2").agg(
        pl.len().alias("shrid_unit_count"),
        pl.col("pc11_pop").fill_null(0.0).sum().alias("_shrid_pop_sum"),
        pl.col("pc11_area").fill_null(0.0).sum().alias("_shrid_area_sum"),
    )
    pc11_all = (
        pc11_all.join(shrid_totals, on="shrid2", how="left")
        .with_columns(
            pl.when(pl.col("_shrid_pop_sum") > 0)
            .then(pl.col("pc11_pop").fill_null(0.0) / pl.col("_shrid_pop_sum"))
            .otherwise(1.0 / pl.col("shrid_unit_count"))
            .alias("within_shrid_pop_share"),
            pl.when(pl.col("_shrid_area_sum") > 0)
            .then(pl.col("pc11_area").fill_null(0.0) / pl.col("_shrid_area_sum"))
            .otherwise(1.0 / pl.col("shrid_unit_count"))
            .alias("within_shrid_area_share"),
        )
        .drop(["_shrid_pop_sum", "_shrid_area_sum"])
    )

    _, loc_names = _read_zip_csv_polars(shrid_zip, ["shrid_loc_names"], schema_overrides={"shrid2": pl.Utf8})
    _, shrid_wt = _read_zip_csv_polars(wt_zip, ["shrid"], schema_overrides={"shrid2": pl.Utf8})
    _, subdist_key = _read_zip_csv_polars(pc_zip, ["shrid_pc11subdist_key"], schema_overrides={"shrid2": pl.Utf8})
    _, dist_key = _read_zip_csv_polars(pc_zip, ["shrid_pc11dist_key"], schema_overrides={"shrid2": pl.Utf8})
    subdist_key = _normalize_pc11_ids(subdist_key)
    dist_key = _normalize_pc11_ids(dist_key)

    with tempfile.TemporaryDirectory(prefix="shrid_keys_") as tmpdir:
        tmp_db = Path(tmpdir) / "shrid_keys.sqlite"
        conn = _open_fast_sqlite(tmp_db)
        try:
            counts: dict[str, int] = {}
            counts["pc11_shrid_key"] = _write_polars_table(
                conn,
                pc11_all,
                "pc11_shrid_key",
                index_columns=("pc11_state_id", "pc11_district_id", "pc11_subdistrict_id", "pc11_village_id"),
            )
            conn.execute(
                'CREATE INDEX IF NOT EXISTS "idx_pc11_shrid_key_vid" '
                'ON "pc11_shrid_key" ("pc11_village_id")'
            )
            conn.execute(
                'CREATE INDEX IF NOT EXISTS "idx_pc11_shrid_key_shrid2" '
                'ON "pc11_shrid_key" ("shrid2")'
            )
            counts["shrid_loc_names"] = _write_polars_table(
                conn, loc_names, "shrid_loc_names", index_columns=("shrid2",), unique_index=True
            )
            counts["shrid_weights"] = _write_polars_table(
                conn, shrid_wt, "shrid_weights", index_columns=("shrid2",), unique_index=True
            )
            counts["shrid_pc11subdist_key"] = _write_polars_table(
                conn, subdist_key, "shrid_pc11subdist_key", index_columns=("shrid2",)
            )
            counts["shrid_pc11dist_key"] = _write_polars_table(
                conn, dist_key, "shrid_pc11dist_key", index_columns=("shrid2",)
            )
            if gp_csv_path and gp_csv_path.is_file():
                gp_df = pl.read_csv(
                    gp_csv_path,
                    schema_overrides={"village_id": pl.Int64, "gp_id": pl.Utf8, "gp_name": pl.Utf8},
                    ignore_errors=True,
                )
                keep = [c for c in ("village_id", "village_name", "gp_id", "gp_name") if c in gp_df.columns]
                gp_df = gp_df.select(keep).drop_nulls(subset=["village_id", "gp_id"]).unique(subset=["village_id"])
                counts["gp_village_crosswalk"] = _write_polars_table(
                    conn, gp_df, "gp_village_crosswalk", index_columns=("village_id",), unique_index=True
                )
                conn.execute(
                    'CREATE INDEX IF NOT EXISTS "idx_gp_village_crosswalk_gp_id" '
                    'ON "gp_village_crosswalk" ("gp_id")'
                )
            _write_sidecar_metadata(conn, "shrid_keys", {"counts": counts})
            conn.commit()
        finally:
            conn.close()
        _finalize_sqlite(tmp_db, final_db)
    print(f"[built] {final_db} ({final_db.stat().st_size / 1e6:.1f} MB) counts={counts}")
    return final_db


def _pivot_annual_table(
    df: pl.DataFrame,
    *,
    key_cols: list[str],
    value_cols: list[str],
    num_cells_col: str | None,
    category_col: str | None = None,
    prefix: str,
) -> pl.DataFrame:
    """Pivot a long annual SHRUG table into one wide row per geographic key."""

    work = _normalize_pc11_ids(df)
    work = work.with_columns(pl.col("year").cast(pl.Int64).alias("year"))

    # Keep representative pixel count (max across years) as one clean column
    base = None
    if num_cells_col and num_cells_col in work.columns:
        base = work.group_by(key_cols).agg(
            pl.col(num_cells_col).cast(pl.Float64, strict=False).max().alias(f"{prefix}_num_cells")
        )

    if category_col and category_col in work.columns:
        work = work.with_columns(
            (
                pl.col(category_col)
                .cast(pl.Utf8)
                .str.to_lowercase()
                .str.replace_all(r"[^a-z0-9]+", "_")
                .str.strip_chars("_")
                + pl.lit("_")
                + pl.col("year").cast(pl.Utf8)
            ).alias("_pivot_col")
        )
        pivoted_frames: list[pl.DataFrame] = []
        for stat_col in value_cols:
            if stat_col not in work.columns:
                continue
            stat_short = stat_col.split("_")[-1]
            piv = work.pivot(
                values=stat_col,
                index=key_cols,
                on="_pivot_col",
                aggregate_function="first",
            )
            rename_map = {}
            for col in piv.columns:
                if col in key_cols:
                    continue
                # col is like "median_masked_2021" or "median_2021"
                parts = col.rsplit("_", 1)
                cat_clean = "median" if "median" in parts[0] else ("mean" if "mean" in parts[0] else parts[0])
                year_str = parts[1]
                rename_map[col] = f"{prefix}_{cat_clean}_{stat_short}_{year_str}"
            piv = piv.rename(rename_map)
            pivoted_frames.append(piv)
    else:
        work = work.with_columns(pl.col("year").cast(pl.Utf8).alias("_year_str"))
        pivoted_frames = []
        for stat_col in value_cols:
            if stat_col not in work.columns:
                continue
            stat_short = stat_col.split("_")[-1]
            piv = work.pivot(
                values=stat_col,
                index=key_cols,
                on="_year_str",
                aggregate_function="first",
            )
            rename_map = {
                col: f"{prefix}_{stat_short}_{col}"
                for col in piv.columns
                if col not in key_cols
            }
            piv = piv.rename(rename_map)
            pivoted_frames.append(piv)

    result = base
    for piv in pivoted_frames:
        result = piv if result is None else result.join(piv, on=key_cols, how="full", coalesce=True)
    assert result is not None

    # Sort non-key columns predictably
    non_keys = sorted(col for col in result.columns if col not in key_cols)
    return result.select([*key_cols, *non_keys])


def build_annual_sqlite(
    raw_dir: Path,
    shrug_dir: Path,
    *,
    dataset_name: str,
    zip_name: str,
    output_db_name: str,
    prefix: str,
    value_cols: list[str],
    num_cells_col: str,
    category_col: str | None = None,
) -> Path:
    """Build a wide multi-level SQLite sidecar for an annual SHRUG module."""

    zip_path = raw_dir / zip_name
    final_db = shrug_dir / output_db_name
    level_specs = (
        ("shrid_wide", ["_shrid"], ["shrid2"], True),
        (
            "pc11subdist_wide",
            ["pc11subdist"],
            ["pc11_state_id", "pc11_district_id", "pc11_subdistrict_id"],
            True,
        ),
        ("pc11dist_wide", ["pc11dist"], ["pc11_state_id", "pc11_district_id"], True),
    )

    with tempfile.TemporaryDirectory(prefix=f"{dataset_name}_") as tmpdir:
        tmp_db = Path(tmpdir) / output_db_name
        conn = _open_fast_sqlite(tmp_db)
        counts: dict[str, Any] = {}
        try:
            for table_name, tokens, key_cols, unique_idx in level_specs:
                schema = {"shrid2": pl.Utf8} if "shrid2" in key_cols else None
                member_name, raw_df = _read_zip_csv_polars(zip_path, tokens, schema_overrides=schema)
                wide_df = _pivot_annual_table(
                    raw_df,
                    key_cols=key_cols,
                    value_cols=value_cols,
                    num_cells_col=num_cells_col,
                    category_col=category_col,
                    prefix=prefix,
                )
                row_count = _write_polars_table(
                    conn,
                    wide_df,
                    table_name,
                    index_columns=tuple(key_cols),
                    unique_index=unique_idx,
                )
                counts[table_name] = {
                    "source_member": member_name,
                    "rows": row_count,
                    "columns": len(wide_df.columns),
                }
            _write_sidecar_metadata(
                conn,
                dataset_name,
                {"zip_name": zip_name, "zip_size": zip_path.stat().st_size, "tables": counts},
            )
            conn.commit()
        finally:
            conn.close()
        _finalize_sqlite(tmp_db, final_db)
    print(f"[built] {final_db} ({final_db.stat().st_size / 1e6:.1f} MB) tables={counts}")
    return final_db


RWI_COLUMN_SUFFIX_RENAMES: tuple[tuple[str, str], ...] = (
    ("_mean_rwi", "rwi_mean"),
    ("_min_rwi", "rwi_min"),
    ("_max_rwi", "rwi_max"),
    ("_num_cells_rwi", "rwi_num_cells"),
    ("_mean_error", "rwi_mean_error"),
    ("_min_error", "rwi_min_error"),
    ("_max_error", "rwi_max_error"),
    ("_num_cells_error", "rwi_error_num_cells"),
    ("_pop_sum", "pop_2021_sum"),
    ("_pop_num_cells", "pop_2021_num_cells"),
)


def _find_archive_by_suffix(raw_dir: Path, suffix: str) -> Path:
    matches = sorted(raw_dir.glob(f"*{suffix}"))
    if not matches:
        raise FileNotFoundError(f"No archive matching *{suffix} found in {raw_dir}")
    return matches[0]


def _normalize_rwi_columns(df: pl.DataFrame) -> pl.DataFrame:
    rename_map: dict[str, str] = {}
    for col in df.columns:
        for suffix, clean_name in RWI_COLUMN_SUFFIX_RENAMES:
            if col.endswith(suffix) and col != clean_name:
                rename_map[col] = clean_name
                break
    return df.rename(rename_map) if rename_map else df


def build_rwi_pop_sqlite(raw_dir: Path, output_dir: Path) -> Path:
    """Build combined ``rwi.sqlite`` across all 3 levels with clean column names."""

    rwi_zip = _find_archive_by_suffix(raw_dir, "-rwi-csv.zip")
    pop_zip = _find_archive_by_suffix(raw_dir, "-pop-csv.zip")
    final_db = output_dir / "rwi.sqlite"
    level_specs = (
        ("shrid_wide", ["_shrid"], ["shrid2"]),
        ("pc11subdist_wide", ["pc11subdist"], ["pc11_state_id", "pc11_district_id", "pc11_subdistrict_id"]),
        ("pc11dist_wide", ["pc11dist"], ["pc11_state_id", "pc11_district_id"]),
    )

    with tempfile.TemporaryDirectory(prefix="rwi_pop_") as tmpdir:
        tmp_db = Path(tmpdir) / "rwi.sqlite"
        conn = _open_fast_sqlite(tmp_db)
        counts: dict[str, Any] = {}
        try:
            for table_name, tokens, key_cols in level_specs:
                schema = {"shrid2": pl.Utf8} if "shrid2" in key_cols else None
                _m_rwi, df_rwi = _read_zip_csv_polars(rwi_zip, tokens, schema_overrides=schema)
                _m_pop, df_pop = _read_zip_csv_polars(pop_zip, tokens, schema_overrides=schema)
                df_rwi = _normalize_pc11_ids(df_rwi)
                df_pop = _normalize_pc11_ids(df_pop)
                merged = _normalize_rwi_columns(df_rwi.join(df_pop, on=key_cols, how="full", coalesce=True))
                row_count = _write_polars_table(
                    conn, merged, table_name, index_columns=tuple(key_cols), unique_index=True
                )
                counts[table_name] = {
                    "sources": [f"rwi_{table_name}", f"hrsl_pop_{table_name}"],
                    "rows": row_count,
                    "columns": len(merged.columns),
                }
            _write_sidecar_metadata(conn, "rwi", {"tables": counts})
            conn.commit()
        finally:
            conn.close()
        _finalize_sqlite(tmp_db, final_db)
    print(f"[built] {final_db} ({final_db.stat().st_size / 1e6:.1f} MB) tables={counts}")
    return final_db


def build_secc_cons_sqlite(raw_dir: Path, output_dir: Path) -> Path:
    """Build combined rural and urban ``secc_consumption.sqlite``."""

    rural_zip = raw_dir / "shrug-secc-cons-rural-csv.zip"
    urban_zip = raw_dir / "shrug-secc-cons-urban-csv.zip"
    wt_zip = raw_dir / "shrug-shrid-wt-csv.zip"
    final_db = output_dir / "secc_consumption.sqlite"

    _, shrid_wt = _read_zip_csv_polars(wt_zip, ["shrid"], schema_overrides={"shrid2": pl.Utf8})
    wt_cols = [c for c in ("shrid2", "shrid_pc11_pca_tot_p_r", "shrid_pc11_pca_tot_p_u", "shrid_pc11_pca_tot_p") if c in shrid_wt.columns]
    shrid_wt_sub = shrid_wt.select(wt_cols)

    level_specs = (
        ("shrid_wide", ["_shrid"], ["shrid2"]),
        ("pc11subdist_wide", ["pc11subdist"], ["pc11_state_id", "pc11_district_id", "pc11_subdistrict_id"]),
        ("pc11dist_wide", ["pc11dist"], ["pc11_state_id", "pc11_district_id"]),
    )

    with tempfile.TemporaryDirectory(prefix="secc_cons_") as tmpdir:
        tmp_db = Path(tmpdir) / "secc_consumption.sqlite"
        conn = _open_fast_sqlite(tmp_db)
        counts: dict[str, Any] = {}
        try:
            for table_name, tokens, key_cols in level_specs:
                schema = {"shrid2": pl.Utf8} if "shrid2" in key_cols else None
                m_r, df_r = _read_zip_csv_polars(rural_zip, tokens, schema_overrides=schema)
                m_u, df_u = _read_zip_csv_polars(urban_zip, tokens, schema_overrides=schema)
                df_r = _normalize_pc11_ids(df_r)
                df_u = _normalize_pc11_ids(df_u)
                merged = df_r.join(df_u, on=key_cols, how="full", coalesce=True)
                if table_name == "shrid_wide" and "shrid2" in shrid_wt_sub.columns:
                    merged = merged.join(shrid_wt_sub, on="shrid2", how="left")
                row_count = _write_polars_table(
                    conn, merged, table_name, index_columns=tuple(key_cols), unique_index=True
                )
                counts[table_name] = {
                    "sources": [m_r, m_u],
                    "rows": row_count,
                    "columns": len(merged.columns),
                }
            _write_sidecar_metadata(conn, "secc_consumption", {"tables": counts})
            conn.commit()
        finally:
            conn.close()
        _finalize_sqlite(tmp_db, final_db)
    print(f"[built] {final_db} ({final_db.stat().st_size / 1e6:.1f} MB) tables={counts}")
    return final_db


def build_ec13_sqlite(raw_dir: Path, output_dir: Path) -> Path:
    """Build ``economic_census.sqlite`` keeping all 2013 Economic Census fields."""

    ec_zip = raw_dir / "shrug-ec13-csv.zip"
    final_db = output_dir / "economic_census.sqlite"
    level_specs = (
        ("shrid_wide", ["_shrid"], ["shrid2"]),
        ("pc11subdist_wide", ["pc11subdist"], ["pc11_state_id", "pc11_district_id", "pc11_subdistrict_id"]),
        ("pc11dist_wide", ["pc11dist"], ["pc11_state_id", "pc11_district_id"]),
    )

    with tempfile.TemporaryDirectory(prefix="ec13_") as tmpdir:
        tmp_db = Path(tmpdir) / "economic_census.sqlite"
        conn = _open_fast_sqlite(tmp_db)
        counts: dict[str, Any] = {}
        try:
            for table_name, tokens, key_cols in level_specs:
                schema = {"shrid2": pl.Utf8} if "shrid2" in key_cols else None
                member_name, df = _read_zip_csv_polars(ec_zip, tokens, schema_overrides=schema)
                df = _normalize_pc11_ids(df)
                row_count = _write_polars_table(
                    conn, df, table_name, index_columns=tuple(key_cols), unique_index=True
                )
                counts[table_name] = {
                    "source_member": member_name,
                    "rows": row_count,
                    "columns": len(df.columns),
                }
            _write_sidecar_metadata(conn, "economic_census", {"tables": counts})
            conn.commit()
        finally:
            conn.close()
        _finalize_sqlite(tmp_db, final_db)
    print(f"[built] {final_db} ({final_db.stat().st_size / 1e6:.1f} MB) tables={counts}")
    return final_db


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--raw-dir",
        type=Path,
        default=REPO_ROOT / "data" / "base_resources" / "multilevel_raw_zips",
        help="Directory for downloaded upstream SHRUG v2.2 zip archives.",
    )
    parser.add_argument(
        "--output-dir",
        "--shrug-dir",
        dest="output_dir",
        type=Path,
        default=None,
        help="Output directory for SQLite sidecars (defaults to data/base_resources/multilevel).",
    )
    parser.add_argument(
        "--skip-download",
        action="store_true",
        help="Reuse existing archives in --raw-dir without hitting the network.",
    )
    parser.add_argument(
        "--only",
        nargs="*",
        default=None,
        help="Optional subset of builders: polygons keys pm25 rwi viirs vcf secc_cons ec13",
    )
    args = parser.parse_args()

    output_dir = args.output_dir or resolve_data_path("data/base_resources/multilevel")
    output_dir.mkdir(parents=True, exist_ok=True)
    raw_dir = args.raw_dir
    selected = set(args.only) if args.only else {
        "polygons",
        "keys",
        "pm25",
        "rwi",
        "viirs",
        "vcf",
        "secc_cons",
        "ec13",
    }

    if not args.skip_download:
        print("Fetching fresh SHRUG v2.2 download links...")
        urls = fetch_catalog_urls()
        resolved_names = list(REQUIRED_ARCHIVES)
        for suffix in REQUIRED_ARCHIVE_SUFFIXES:
            matched = [name for name in urls if name.endswith(suffix)]
            if not matched:
                raise RuntimeError(f"Upstream catalog is missing archive matching *{suffix}")
            resolved_names.append(sorted(matched)[0])
        missing = [name for name in resolved_names if name not in urls]
        if missing:
            raise RuntimeError(f"Upstream catalog is missing expected archives: {missing}")
        for name in resolved_names:
            download_archive(name, urls[name], raw_dir)

    if "polygons" in selected:
        poly_dir = output_dir / "polygons"
        for zname in (
            "shrug-shrid-poly-gpkg.zip",
            "shrug-pc11state-poly-gpkg.zip",
            "shrug-pc11dist-poly-gpkg.zip",
            "shrug-pc11subdist-poly-gpkg.zip",
        ):
            files = extract_zip_member(raw_dir / zname, ".gpkg", poly_dir)
            print(f"[poly] {zname} -> {[p.name for p in files]}")

    if "keys" in selected:
        gp_csv = resolve_data_path(
            "data/admin-boundary/cs_gp_integration/core_stack_gp_village_mapping.csv"
        )
        build_keys_sqlite(raw_dir, output_dir, gp_csv if gp_csv.is_file() else None)

    if "pm25" in selected:
        build_annual_sqlite(
            raw_dir,
            output_dir,
            dataset_name="pm25",
            zip_name="shrug-pm25-csv.zip",
            output_db_name="pm25.sqlite",
            prefix="pm25",
            value_cols=["pm25_mean", "pm25_min", "pm25_max"],
            num_cells_col="pm25_num_cells",
        )

    if "rwi" in selected:
        build_rwi_pop_sqlite(raw_dir, output_dir)

    if "viirs" in selected:
        build_annual_sqlite(
            raw_dir,
            output_dir,
            dataset_name="viirs_nightlights",
            zip_name="shrug-viirs-annual-csv.zip",
            output_db_name="viirs_nightlights.sqlite",
            prefix="viirs",
            value_cols=[
                "viirs_annual_mean",
                "viirs_annual_sum",
                "viirs_annual_max",
                "viirs_annual_min",
            ],
            num_cells_col="viirs_annual_num_cells",
            category_col="category",
        )

    if "vcf" in selected:
        build_annual_sqlite(
            raw_dir,
            output_dir,
            dataset_name="vcf_forest",
            zip_name="shrug-vcf-csv.zip",
            output_db_name="vcf_forest.sqlite",
            prefix="vcf",
            value_cols=["vcf_mean", "vcf_min", "vcf_max"],
            num_cells_col="vcf_num_cells",
        )

    if "secc_cons" in selected:
        build_secc_cons_sqlite(raw_dir, output_dir)

    if "ec13" in selected:
        build_ec13_sqlite(raw_dir, output_dir)

    print("All requested multilevel base resources are ready.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
