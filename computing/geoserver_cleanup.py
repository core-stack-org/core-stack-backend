"""Safe, throttled cleanup of GeoServer stores belonging to non-active tehsils.

Designed for low-overhead execution against an 8-core GeoServer EC2 host:
- Strictly sequential (concurrency = 1); never spawns worker threads.
- Operates only on an explicit allowlist of tehsil workspaces.
- Protects all active locations AND loose punctuation/spelling variants
  (e.g. ``bengaluru_urban_bengaluru__south``, ``bid__parli-vai``) as well as
  unparsed or legacy block-only names.
- Deletes at the store level (``datastores`` / ``coveragestores`` with
  ``?recurse=true``) with configurable per-request delay, periodic batch
  pauses, adaptive latency/5xx backoff, and a resumable JSONL checkpoint.
- Never calls ``/rest/reload``.
"""

from __future__ import annotations

import json
import logging
import os
import re
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Iterable
from urllib.parse import quote

import requests
import urllib3
from django.conf import settings

from utilities.gee_utils import valid_gee_text

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

logger = logging.getLogger(__name__)


# Curated tehsil-level production workspaces eligible for inactive cleanup.
# Non-tehsil / project / pan-india / ad-hoc workspaces are intentionally excluded.
TEHSIL_VECTOR_WORKSPACES = (
    "panchayat_boundaries",
    "mws",
    "terrain",
    "terrain_lulc",
    "lulc_vector",
    "change_detection",
    "soge",
    "nrega_assets",
    "drainage",
    "swb",
    "stream_order",
    "mws_layers",
    "crop_intensity",
    "restoration",
    "dem",
    "drought",
    "drought_causality",
    "aquifer",
    "antyodaya_2020",
    "soil_health_vector",
    "mws_centroid",
    "lcw",
    "factory_csr",
    "agroecological",
    "mws_connectivity",
    "drainage_density",
    "river",
    "canal",
    "soil_type",
    "green_credit",
    "mining",
    "livestocks",
    "forest_fringes",
    "tree_in_grassland",
    "canopy_height_vector",
    "tree_ccd_vector",
    "tree_overall_vector",
    "forest_fire",
    "crop_grid_layers",
    "facilities_proximity",
    "pm25",
    "rwi",
    "viirs_nightlights",
    "vcf_forest",
    "secc_consumption",
    "economic_census",
    "abp_block_scorecard",
    "abp_block_trajectory",
    "abp_district_profile",
    "ndvi_timeseries",
)

TEHSIL_RASTER_WORKSPACES = (
    "terrain",
    "change_detection",
    "LULC_level_3",
    "LULC_level_2",
    "LULC_v3",
    "tree_ccd_raster",
    "tree_ch_raster",
    "tree_overall_raster",
    "soil_health_raster",
    "stream_order",
    "restoration",
    "dem",
    "catchment_area_singleflow",
    "plantation",
    "slope_percentage",
    "distance_nearest_upstream_DL",
    "natural_depression",
    "clart",
)

ALL_TEHSIL_WORKSPACES = tuple(
    dict.fromkeys((*TEHSIL_VECTOR_WORKSPACES, *TEHSIL_RASTER_WORKSPACES))
)


def _norm_slug(value: str) -> str:
    return valid_gee_text(str(value or "")).lower().strip()


def _loose_key(value: str) -> str:
    return re.sub(r"[^a-z0-9]", "", str(value or "").lower())


def build_active_lookup(locations: Iterable) -> tuple[set[str], set[str], set[str]]:
    """Build (exact_db_keys, loose_db_keys, active_block_slugs) from Location objects."""
    exact_db: set[str] = set()
    loose_db: set[str] = set()
    active_blocks: set[str] = set()
    for loc in locations:
        d_slug = _norm_slug(loc.district)
        b_slug = _norm_slug(loc.block)
        if not (d_slug and b_slug):
            continue
        db = f"{d_slug}_{b_slug}"
        exact_db.add(db)
        loose_db.add(_loose_key(db))
        active_blocks.add(b_slug)
    return exact_db, loose_db, active_blocks


def extract_district_block(workspace: str, store_name: str) -> str | None:
    """Extract normalized ``{district}_{block}`` from a GeoServer store/layer name."""
    l = str(store_name or "").strip().lower()
    if not l:
        return None

    if workspace in ("panchayat_boundaries", "drainage", "nrega_assets"):
        return l if "_" in l else None
    if workspace == "mws":
        return l[4:] if l.startswith("mws_") else None
    if workspace == "terrain":
        for suf in ("_terrain_raster", "_cluster"):
            if l.endswith(suf):
                return l[: -len(suf)]
        return None
    if workspace == "terrain_lulc":
        for suf in ("_lulc_plain", "_lulc_slope"):
            if l.endswith(suf):
                return l[: -len(suf)]
        return None
    if workspace == "soge":
        if l.startswith("soge_vector_"):
            return re.sub(r"_\d{4}$", "", l[len("soge_vector_") :])
        return None
    if workspace in ("LULC_level_3", "LULC_v3"):
        m = re.match(r"^lulc_\d{2}_\d{2}_(.+)_level_3$", l)
        return m.group(1) if m else None
    if workspace == "LULC_level_2":
        m = re.match(r"^lulc_\d{2}_\d{2}_(.+)_level_2$", l)
        return m.group(1) if m else None
    if workspace == "lulc_vector":
        return l[len("lulc_vector_") :] if l.startswith("lulc_vector_") else None
    if workspace == "change_detection":
        m = re.match(
            r"^change_(?:vector_)?(.+)_(afforestation|deforestation|degradation|urbanization|cropintensity|shrubchange)(?:_\d{4}_\d{4})?$",
            l,
        )
        return m.group(1) if m else None
    if workspace == "tree_ccd_raster":
        m = re.match(r"^(?:tree_health_)?ccd_raster_(.+)_\d{4}$", l)
        return m.group(1) if m else None
    if workspace == "tree_ch_raster":
        m = re.match(r"^(?:tree_health_)?ch_raster_(.+)_\d{4}$", l)
        return m.group(1) if m else None
    if workspace == "canopy_height_vector":
        m = re.match(r"^ch_vector_(.+)_\d{4}_\d{4}$", l)
        return m.group(1) if m else None
    if workspace == "tree_ccd_vector":
        m = re.match(r"^ccd_vector_(.+)_\d{4}_\d{4}$", l)
        return m.group(1) if m else None
    if workspace == "tree_overall_raster":
        prefix = "overall_change_raster_"
        return l[len(prefix) :] if l.startswith(prefix) else None
    if workspace == "tree_overall_vector":
        prefix = "overall_change_vector_"
        return l[len(prefix) :] if l.startswith(prefix) else None
    if workspace == "soil_health_raster":
        m = re.match(r"^(.+)_soil_health_raster_.+$", l)
        return m.group(1) if m else None
    if workspace == "soil_health_vector":
        suf = "_soil_health_vector"
        return l[: -len(suf)] if l.endswith(suf) else None
    if workspace == "ndvi_timeseries":
        m = re.match(r"^ndvi_timeseries_(.+)_(crop|shrub|tree)$", l)
        return m.group(1) if m else None
    if workspace == "facilities_proximity":
        if l.startswith("facilities_"):
            rest = l[len("facilities_") :]
            for suf in (
                "_facility_points",
                "_tehsil_facility_collection",
                "_village_nearest_facility_collection",
            ):
                if rest.endswith(suf):
                    rest = rest[: -len(suf)]
            return rest
        return None
    if workspace == "swb":
        for pref in ("surface_waterbodies_", "waterbodies_zoi_"):
            if l.startswith(pref):
                return re.sub(r"_local$", "", l[len(pref) :])
        return None
    if workspace == "stream_order":
        m = re.match(r"^stream_order_(.+)_(raster|vector)$", l)
        return m.group(1) if m else None
    if workspace == "mws_layers":
        for pref in ("deltag_fortnight_", "deltag_well_depth_"):
            if l.startswith(pref):
                return l[len(pref) :]
        return l if "_" in l else None
    if workspace == "crop_intensity":
        m = re.match(r"^(.+)_intensity(?:_zoi)?$", l)
        return m.group(1) if m else None
    if workspace == "restoration":
        m = re.match(r"^restoration_(.+)_(raster|vector)$", l)
        return m.group(1) if m else None
    if workspace == "dem":
        m = re.match(r"^(.+)_dem_(raster|vector)$", l)
        return m.group(1) if m else None
    if workspace == "catchment_area_singleflow":
        m = re.match(r"^catchment_area_(.+)_raster$", l)
        return m.group(1) if m else None
    if workspace == "drought":
        return l[: -len("_drought")] if l.endswith("_drought") else None
    if workspace == "drought_causality":
        suf = "_drought_causality"
        return l[: -len(suf)] if l.endswith(suf) else None
    if workspace == "plantation":
        m = re.match(r"^(.+)_site_suitability(?:_raster)?$", l)
        return m.group(1) if m else None
    if workspace == "aquifer":
        prefix = "aquifer_vector_"
        return l[len(prefix) :] if l.startswith(prefix) else None
    if workspace == "slope_percentage":
        suf = "_slope_percentage_raster"
        return l[: -len(suf)] if l.endswith(suf) else None
    if workspace == "distance_nearest_upstream_DL":
        m = re.match(r"^distance_to_drainage_line_(.+)_raster$", l)
        return m.group(1) if m else None
    if workspace == "natural_depression":
        m = re.match(r"^natural_depression_(.+)_raster$", l)
        return m.group(1) if m else None
    if workspace == "antyodaya_2020":
        prefix = "antyodaya20_"
        return l[len(prefix) :] if l.startswith(prefix) else None
    for ws_name, ws_prefix in (
        ("pm25", "pm25_"),
        ("rwi", "rwi_"),
        ("viirs_nightlights", "viirs_"),
        ("vcf_forest", "vcf_"),
        ("secc_consumption", "secc_cons_"),
        ("economic_census", "ec13_"),
        ("abp_block_scorecard", "abp_scorecard_"),
        ("abp_block_trajectory", "abp_trajectory_"),
        ("abp_district_profile", "abp_district_"),
    ):
        if workspace == ws_name:
            return l[len(ws_prefix) :] if l.startswith(ws_prefix) else None
    if workspace == "mws_centroid":
        suf = "_mws_centroid"
        return l[: -len(suf)] if l.endswith(suf) else None
    if workspace == "clart":
        return l[: -len("_clart")] if l.endswith("_clart") else None
    if workspace == "lcw":
        suf = "_lcw_conflict"
        return l[: -len(suf)] if l.endswith(suf) else None
    if workspace == "factory_csr":
        suf = "_factory_csr"
        return l[: -len(suf)] if l.endswith(suf) else None
    if workspace == "agroecological":
        suf = "_agroecological"
        return l[: -len(suf)] if l.endswith(suf) else None
    if workspace == "mws_connectivity":
        suf = "_mws_connectivity"
        return l[: -len(suf)] if l.endswith(suf) else None
    if workspace == "drainage_density":
        suf = "_drainage_density"
        return l[: -len(suf)] if l.endswith(suf) else None
    if workspace == "river":
        suf = "_river_vector"
        return l[: -len(suf)] if l.endswith(suf) else None
    if workspace == "canal":
        suf = "_canal_vector"
        return l[: -len(suf)] if l.endswith(suf) else None
    if workspace == "soil_type":
        prefix = "soil_type_"
        return l[len(prefix) :] if l.startswith(prefix) else None
    if workspace == "green_credit":
        suf = "_green_credit"
        return l[: -len(suf)] if l.endswith(suf) else None
    if workspace == "mining":
        return l[: -len("_mining")] if l.endswith("_mining") else None
    if workspace == "livestocks":
        prefix = "livestocks_"
        return l[len(prefix) :] if l.startswith(prefix) else None
    if workspace == "forest_fringes":
        suf = "_forest_fringe"
        return l[: -len(suf)] if l.endswith(suf) else None
    if workspace == "tree_in_grassland":
        suf = "_tree_in_grassland"
        return l[: -len(suf)] if l.endswith(suf) else None
    if workspace == "forest_fire":
        suf = "_forest_fire"
        return l[: -len(suf)] if l.endswith(suf) else None
    if workspace == "crop_grid_layers":
        return l[: -len("_grid")] if l.endswith("_grid") else None
    return None


def classify_store(
    workspace: str,
    store_name: str,
    exact_db: set[str],
    loose_db: set[str],
    active_blocks: set[str],
) -> tuple[str, str | None]:
    """Classify a store as ``active``, ``protected_variant``, ``protected_block_only``,
    ``unparsed``, or ``inactive``.
    """
    db = extract_district_block(workspace, store_name)
    if not db:
        return "unparsed", None
    if db in exact_db:
        return "active", db
    if _loose_key(db) in loose_db:
        return "protected_variant", db
    if "_" not in db and db in active_blocks:
        return "protected_block_only", db
    return "inactive", db


@dataclass
class StoreCandidate:
    workspace: str
    store_kind: str  # "datastores" or "coveragestores"
    store_name: str
    district_block: str

    @property
    def key(self) -> str:
        return f"{self.workspace}/{self.store_kind}/{self.store_name}"


@dataclass
class CleanupPlan:
    workspaces: list[str]
    active_count: int
    candidates: list[StoreCandidate] = field(default_factory=list)
    per_workspace: dict[str, dict[str, int]] = field(default_factory=dict)


class ThrottledGeoServerClient:
    """Sequential GeoServer REST client with strict throttling and backoff."""

    def __init__(
        self,
        base_url: str | None = None,
        username: str | None = None,
        password: str | None = None,
        *,
        timeout: int = 30,
        verify: bool = False,
    ):
        self.base_url = (
            base_url
            or getattr(settings, "PROD_GEOSERVER_URL", "")
            or getattr(settings, "GEOSERVER_URL", "")
        ).rstrip("/")
        self.username = (
            username
            or getattr(settings, "PROD_GEOSERVER_USERNAME", "")
            or getattr(settings, "GEOSERVER_USERNAME", "")
        )
        self.password = (
            password
            or getattr(settings, "PROD_GEOSERVER_PASSWORD", "")
            or getattr(settings, "GEOSERVER_PASSWORD", "")
        )
        if not self.base_url:
            raise ValueError("GeoServer URL is not configured.")
        self.timeout = timeout
        self.verify = verify
        self.session = requests.Session()
        self.session.auth = (self.username, self.password)
        self.session.verify = verify

    def list_stores(self, workspace: str, store_kind: str) -> list[str]:
        """List datastore or coveragestore names in a workspace."""
        ws_q = quote(workspace, safe="")
        url = f"{self.base_url}/rest/workspaces/{ws_q}/{store_kind}.json"
        resp = self.session.get(url, timeout=self.timeout)
        if resp.status_code == 404:
            return []
        resp.raise_for_status()
        payload = resp.json()
        outer_key = "dataStores" if store_kind == "datastores" else "coverageStores"
        inner_key = "dataStore" if store_kind == "datastores" else "coverageStore"
        container = payload.get(outer_key)
        if not container or isinstance(container, str):
            return []
        return [entry["name"] for entry in container.get(inner_key, []) if entry.get("name")]

    def delete_store(
        self,
        workspace: str,
        store_kind: str,
        store_name: str,
        *,
        purge: str | None = None,
    ) -> tuple[int, float, str]:
        """Delete one datastore/coveragestore recursively. Returns (status_code, elapsed_s, detail)."""
        ws_q = quote(workspace, safe="")
        store_q = quote(store_name, safe="")
        url = f"{self.base_url}/rest/workspaces/{ws_q}/{store_kind}/{store_q}"
        params = {"recurse": "true"}
        if purge:
            params["purge"] = purge
        t0 = time.monotonic()
        resp = self.session.delete(url, params=params, timeout=self.timeout)
        elapsed = time.monotonic() - t0
        return resp.status_code, elapsed, resp.text[:200]


def load_checkpoint(path: str | Path | None) -> set[str]:
    done: set[str] = set()
    if not path:
        return done
    p = Path(path)
    if not p.exists():
        return done
    with p.open("r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            try:
                rec = json.loads(line)
            except json.JSONDecodeError:
                continue
            if rec.get("status") in ("deleted", "not_found") and rec.get("key"):
                done.add(rec["key"])
    return done


def append_checkpoint(path: str | Path | None, record: dict) -> None:
    if not path:
        return
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    with p.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(record) + "\n")


def plan_inactive_store_cleanup(
    client: ThrottledGeoServerClient,
    locations: Iterable,
    *,
    workspaces: Iterable[str] | None = None,
    list_delay: float = 0.2,
) -> CleanupPlan:
    """Build a conservative store-level deletion plan without modifying GeoServer."""
    exact_db, loose_db, active_blocks = build_active_lookup(locations)
    selected_ws = list(workspaces) if workspaces else list(ALL_TEHSIL_WORKSPACES)
    invalid = [ws for ws in selected_ws if ws not in ALL_TEHSIL_WORKSPACES]
    if invalid:
        raise ValueError(
            f"Refusing to scan non-tehsil workspace(s): {', '.join(invalid)}"
        )

    plan = CleanupPlan(workspaces=selected_ws, active_count=len(exact_db))
    for ws in selected_ws:
        counts = {
            "active": 0,
            "protected_variant": 0,
            "protected_block_only": 0,
            "unparsed": 0,
            "inactive": 0,
        }
        kinds = []
        if ws in TEHSIL_VECTOR_WORKSPACES:
            kinds.append("datastores")
        if ws in TEHSIL_RASTER_WORKSPACES:
            kinds.append("coveragestores")

        for store_kind in kinds:
            stores = client.list_stores(ws, store_kind)
            for store_name in sorted(stores):
                cls, db = classify_store(ws, store_name, exact_db, loose_db, active_blocks)
                counts[cls] += 1
                if cls == "inactive" and db:
                    plan.candidates.append(
                        StoreCandidate(
                            workspace=ws,
                            store_kind=store_kind,
                            store_name=store_name,
                            district_block=db,
                        )
                    )
            if list_delay > 0:
                time.sleep(list_delay)
        plan.per_workspace[ws] = counts
    return plan


def execute_inactive_store_cleanup(
    client: ThrottledGeoServerClient,
    candidates: Iterable[StoreCandidate],
    *,
    delay: float = 0.4,
    batch_pause_every: int = 100,
    batch_pause_seconds: float = 5.0,
    slow_threshold_seconds: float = 1.5,
    max_consecutive_errors: int = 5,
    max_deletes: int | None = None,
    purge: str | None = None,
    checkpoint_path: str | Path | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
    progress_cb: Callable[[dict], None] | None = None,
) -> dict:
    """Execute sequential, throttled GeoServer store deletions with adaptive backoff."""
    already_done = load_checkpoint(checkpoint_path)
    deleted = 0
    not_found = 0
    skipped_checkpoint = 0
    failed = 0
    consecutive_errors = 0
    aborted_reason = None

    for candidate in candidates:
        if max_deletes is not None and (deleted + not_found + failed) >= max_deletes:
            break
        if candidate.key in already_done:
            skipped_checkpoint += 1
            continue

        attempt = 0
        status_code = 0
        elapsed = 0.0
        detail = ""
        while attempt < 2:
            attempt += 1
            try:
                status_code, elapsed, detail = client.delete_store(
                    candidate.workspace,
                    candidate.store_kind,
                    candidate.store_name,
                    purge=purge,
                )
            except requests.RequestException as exc:
                status_code = 0
                elapsed = 0.0
                detail = str(exc)[:200]

            if status_code in (200, 202, 204, 404):
                break
            # Server busy / transient error: back off before one retry
            if attempt < 2:
                sleep_fn(10.0)

        if status_code in (200, 202, 204):
            deleted += 1
            consecutive_errors = 0
            rec_status = "deleted"
        elif status_code == 404:
            not_found += 1
            consecutive_errors = 0
            rec_status = "not_found"
        else:
            failed += 1
            consecutive_errors += 1
            rec_status = "error"

        record = {
            "key": candidate.key,
            "workspace": candidate.workspace,
            "store_kind": candidate.store_kind,
            "store_name": candidate.store_name,
            "district_block": candidate.district_block,
            "status": rec_status,
            "http_status": status_code,
            "elapsed_s": round(elapsed, 3),
            "detail": detail if rec_status == "error" else "",
        }
        append_checkpoint(checkpoint_path, record)
        if progress_cb:
            progress_cb(record)

        if consecutive_errors >= max_consecutive_errors:
            aborted_reason = (
                f"Aborted after {consecutive_errors} consecutive errors "
                f"(last={status_code}: {detail})"
            )
            logger.error(aborted_reason)
            break

        processed = deleted + not_found + failed
        if batch_pause_every > 0 and processed % batch_pause_every == 0:
            sleep_fn(batch_pause_seconds)
        elif elapsed > slow_threshold_seconds:
            sleep_fn(min(15.0, elapsed * 3.0))
        elif delay > 0:
            sleep_fn(delay)

    return {
        "deleted": deleted,
        "not_found": not_found,
        "skipped_checkpoint": skipped_checkpoint,
        "failed": failed,
        "aborted_reason": aborted_reason,
    }
