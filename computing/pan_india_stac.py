"""Pan-India STAC generation (GeoServer URLs for active, local serving URLs for inactive)
and zero-GeoServer-load URL swapping upon tehsil activation.

Key properties:
- Reads raster/vector metadata directly from local disk on the compute host
  (``LocalFileMetadataReader``), putting zero load on GeoServer / EC2.
- Uses GeoServer WCS/WFS URLs for active tehsils and non-expiring (``exp=0``)
  HMAC-signed local download URLs (``public_api.local_layer_serving``) for
  non-active tehsils.
- When a tehsil is later activated and synced to GeoServer, ``swap_activated_tehsils``
  rewrites only the ``data`` asset ``href``/``type`` in place (0 GeoServer hits)
  and performs one targeted S3 upload per tehsil.
"""

from __future__ import annotations

import logging
import os
import re
from collections import defaultdict
from concurrent.futures import ProcessPoolExecutor, as_completed
from multiprocessing import get_context
from pathlib import Path
from typing import Iterable

from django.conf import settings
from django.db import connections

from computing.models import Layer
from computing.pending_geoserver_sync import _resolve_local_path
from computing.STAC_specs.stac_collection import (
    STACCollectionGenerator,
    STACConfig,
    sanitize_text,
)
from computing.stac_layer_resolution import stac_task_kwargs_for_layer
from public_api.local_layer_serving import build_local_layer_download_url
from utilities.geoserver_sync_gate import fetch_active_tehsil_keys, _key as _tehsil_key

logger = logging.getLogger(__name__)


def _existing_local_file(layer: Layer) -> str | None:
    raw = getattr(layer, "gee_asset_path", None)
    if not raw or str(raw).startswith("projects/"):
        return None
    entry = {
        "state": getattr(layer.state, "state_name", "") if layer.state_id else "",
        "district": getattr(layer.district, "district_name", "") if layer.district_id else "",
        "block": getattr(layer.block, "tehsil_name", "") if layer.block_id else "",
        "workspace": getattr(layer.dataset, "workspace", "") if layer.dataset_id else "",
        "layer_type": getattr(layer.dataset, "layer_type", "") if layer.dataset_id else "",
    }
    resolved = _resolve_local_path(str(raw), entry=entry)
    if resolved and os.path.isfile(resolved):
        return resolved
    for ext in (".gpkg", ".tif", ".tiff", ".geojson"):
        cand = f"{resolved}{ext}"
        if os.path.isfile(cand):
            return cand
    return None


def _build_non_expiring_local_url(layer: Layer) -> str | None:
    """Sign a permanent (exp=0) local download URL for STAC."""
    orig_ttl = getattr(settings, "LOCAL_LAYER_URL_TTL_SECONDS", 0)
    try:
        # Force exp=0 for static STAC catalogs even if API TTL is non-zero
        settings.LOCAL_LAYER_URL_TTL_SECONDS = 0
        return build_local_layer_download_url(layer)
    finally:
        settings.LOCAL_LAYER_URL_TTL_SECONDS = orig_ttl


def pan_india_stac_layers_queryset(
    *,
    state=None,
    district=None,
    block=None,
    layer_type=None,
    only_unsynced_stac=True,
    only_local=True,
):
    """Query locally generated layers across India (both active and non-active tehsils)."""
    queryset = Layer.objects.select_related("dataset", "state", "district", "block")
    if only_local:
        queryset = queryset.filter(misc__is_generated_locally=True)
    if only_unsynced_stac:
        queryset = queryset.filter(is_stac_specs_generated=False)
    if layer_type:
        from computing.bulk_layer_generation import get_layer_sync_filter

        dataset_names, layer_name_prefix = get_layer_sync_filter(layer_type)
        queryset = queryset.filter(dataset__name__in=dataset_names)
        if layer_name_prefix:
            queryset = queryset.filter(layer_name__startswith=layer_name_prefix)
    if state:
        queryset = queryset.filter(state__state_name__iexact=state)
    if district:
        queryset = queryset.filter(district__district_name__iexact=district)
    if block:
        queryset = queryset.filter(block__tehsil_name__iexact=block)
    return queryset.order_by(
        "state__state_name",
        "district__district_name",
        "block__tehsil_name",
        "dataset__name",
        "layer_name",
        "id",
    )


def plan_pan_india_stac(
    *,
    mode: str = "auto",
    state=None,
    district=None,
    block=None,
    layer_type=None,
    force: bool = False,
    limit_tehsils: int | None = None,
    active_keys: frozenset | None = None,
    skip_thumbnails: bool = True,
    local_thumbnails: bool = False,
):
    """Plan Pan-India STAC targets per tehsil.

    ``mode``:
    - ``auto``: active tehsils get GeoServer WCS/WFS URLs; non-active tehsils
      get non-expiring local serving URLs (both reading metadata locally!).
    - ``local``: force local serving URLs for all selected tehsils.
    - ``geoserver``: force GeoServer URLs (active tehsils only).
    """
    if mode not in ("auto", "local", "geoserver"):
        raise ValueError(f"Unsupported mode: {mode!r}")
    if limit_tehsils is not None and limit_tehsils <= 0:
        raise ValueError("--limit-tehsils must be positive.")

    if active_keys is None:
        active_keys = fetch_active_tehsil_keys()

    qs = pan_india_stac_layers_queryset(
        state=state,
        district=district,
        block=block,
        layer_type=layer_type,
        only_unsynced_stac=not force,
        only_local=True,
    )

    grouped = defaultdict(dict)
    skipped = []
    layers_found = 0

    for layer in qs:
        layers_found += 1
        task_kwargs = stac_task_kwargs_for_layer(layer)
        if task_kwargs is None:
            skipped.append({"layer_id": layer.id, "reason": "no STAC mapping"})
            continue

        t_state = task_kwargs["state"]
        t_dist = task_kwargs["district"]
        t_block = task_kwargs["block"]
        is_active = _tehsil_key(t_state, t_dist, t_block) in active_keys

        if mode == "geoserver" and not is_active:
            continue

        use_local_url = (mode == "local") or (mode == "auto" and not is_active)
        local_path = _existing_local_file(layer)
        if use_local_url and not local_path:
            skipped.append({"layer_id": layer.id, "reason": "local file missing"})
            continue

        local_url = _build_non_expiring_local_url(layer) if use_local_url else None
        if use_local_url and not local_url:
            skipped.append(
                {
                    "layer_id": layer.id,
                    "reason": "local layer serving URL not configured",
                }
            )
            continue

        tehsil_key = (t_state, t_dist, t_block, "local" if use_local_url else "geoserver")
        dedup_key = (
            task_kwargs["layer_type"],
            task_kwargs["layer_name"],
            task_kwargs["start_year"],
            task_kwargs["end_year"],
        )
        existing = grouped[tehsil_key].get(dedup_key)
        if existing is None:
            grouped[tehsil_key][dedup_key] = {
                "layer_type": task_kwargs["layer_type"],
                "layer_name": task_kwargs["layer_name"],
                "start_year": task_kwargs["start_year"],
                "end_year": task_kwargs["end_year"],
                "layer_ids": [layer.id],
                "local_path": local_path,
                "local_download_url": local_url,
                "skip_thumbnail": bool(skip_thumbnails or use_local_url or local_thumbnails),
                "local_thumbnail": bool(local_thumbnails and local_path),
                "preserve_existing_thumbnail": True,
                "local_only": bool(use_local_url),
            }
        else:
            existing["layer_ids"].append(layer.id)

    sorted_keys = sorted(grouped.keys())
    if limit_tehsils is not None:
        sorted_keys = sorted_keys[:limit_tehsils]

    tehsil_plans = [
        {
            "state": st,
            "district": dist,
            "block": blk,
            "asset_source": src,
            "targets": list(grouped[(st, dist, blk, src)].values()),
        }
        for (st, dist, blk, src) in sorted_keys
    ]
    return {
        "mode": mode,
        "layers_found": layers_found,
        "tehsils_found": len(grouped),
        "tehsil_plans": tehsil_plans,
        "skipped": skipped,
    }


def _worker_build_tehsil(payload):
    """ProcessPool worker: build items + block collection.json in O(N) for one tehsil."""
    tp, overwrite, upload_to_s3, mark_db, config = payload
    gen = STACCollectionGenerator(config=config)
    res = gen.sync_tehsil_layers(
        state=tp["state"],
        district=tp["district"],
        block=tp["block"],
        targets=tp["targets"],
        upload_to_s3=bool(upload_to_s3),
        overwrite=overwrite,
        overwrite_metadata=False,
        batch_write=True,
        update_parents=False,
        mark_db=mark_db,
    )
    return {**res, "asset_source": tp["asset_source"]}


def sync_pan_india_stac(
    *,
    mode: str = "auto",
    state=None,
    district=None,
    block=None,
    layer_type=None,
    force: bool = False,
    upload_to_s3: bool = False,
    overwrite: bool = False,
    overwrite_metadata: bool = False,
    dry_run: bool = True,
    limit_tehsils: int | None = None,
    skip_thumbnails: bool = True,
    local_thumbnails: bool = False,
    workers: int = 1,
    output_dir: str | None = None,
    active_keys: frozenset | None = None,
    generator: STACCollectionGenerator | None = None,
):
    """Build Pan-India STAC items in O(N) per tehsil, optionally parallelized across local workers."""
    if workers < 1:
        raise ValueError("--workers must be >= 1.")

    plan = plan_pan_india_stac(
        mode=mode,
        state=state,
        district=district,
        block=block,
        layer_type=layer_type,
        force=force,
        limit_tehsils=limit_tehsils,
        active_keys=active_keys,
        skip_thumbnails=skip_thumbnails,
        local_thumbnails=local_thumbnails,
    )
    tehsil_plans = plan["tehsil_plans"]
    config = generator.config if generator is not None else STACConfig.for_local_pan_india(output_dir=output_dir)
    summary = {
        **plan,
        "output_dir": config.local_data_dir,
        "catalog_dir": config.stac_files_dir,
        "thumbnail_dir": config.thumbnail_dir,
        "upload_to_s3": bool(upload_to_s3),
        "workers": int(workers),
        "local_thumbnails": bool(local_thumbnails),
        "tehsils_selected": len(tehsil_plans),
        "tehsils_processed": 0,
        "targets_built": 0,
        "targets_failed": 0,
        "s3_sync_failures": 0,
        "tehsil_results": [],
    }
    if dry_run or not tehsil_plans:
        return summary

    generator = generator or STACCollectionGenerator(config=config)
    if overwrite_metadata:
        generator.metadata.refresh_metadata()

    # Only flip prod DB is_stac_specs_generated=True when actually syncing to S3.
    mark_db = bool(upload_to_s3)
    touched_blocks = []

    if workers > 1 and len(tehsil_plans) > 1:
        # Ensure metadata CSVs are cached on disk once before forking workers
        generator.metadata._read_or_fetch_csv(
            generator.config.layer_map_csv,
            "https://raw.githubusercontent.com/core-stack-org/layers_metadata/main/layer_mapping.csv",
            overwrite_metadata=False,
        )
        connections.close_all()
        worker_payloads = [
            (tp, overwrite, False, False, generator.config)
            for tp in tehsil_plans
        ]
        ctx = get_context("fork")
        with ProcessPoolExecutor(max_workers=workers, mp_context=ctx) as ex:
            futs = [ex.submit(_worker_build_tehsil, p) for p in worker_payloads]
            for fut in as_completed(futs):
                res = fut.result()
                summary["tehsils_processed"] += 1
                summary["targets_built"] += len(res["built"])
                summary["targets_failed"] += len(res["failed"])
                summary["tehsil_results"].append(res)
                if res["built"] and res.get("bbox"):
                    touched_blocks.append(
                        (
                            res["state_slug"],
                            res["district_slug"],
                            res["block_slug"],
                            res["bbox"],
                        )
                    )
        parent_paths = generator.catalog_mgr.reconcile_parents(touched_blocks)
        if upload_to_s3 and touched_blocks:
            upload_targets = list(parent_paths)
            for st_s, d_s, b_s, _ in touched_blocks:
                upload_targets.append(generator.catalog_mgr._block_dir(st_s, d_s, b_s))
            if local_thumbnails and os.path.isdir(generator.config.thumbnail_dir):
                upload_targets.append(generator.config.thumbnail_dir)
            synced = bool(generator._sync_s3(paths=sorted(set(upload_targets))))
            if not synced:
                summary["s3_sync_failures"] += 1
            elif mark_db:
                from computing.STAC_specs.stac_collection import _mark_layer_stac_generated

                for res in summary["tehsil_results"]:
                    for entry in res["built"]:
                        for lid in entry.get("layer_ids") or []:
                            if lid:
                                _mark_layer_stac_generated(lid)
    else:
        for tp in tehsil_plans:
            res = generator.sync_tehsil_layers(
                state=tp["state"],
                district=tp["district"],
                block=tp["block"],
                targets=tp["targets"],
                upload_to_s3=bool(upload_to_s3),
                overwrite=overwrite,
                overwrite_metadata=False,
                batch_write=True,
                update_parents=False,
                mark_db=mark_db,
            )
            summary["tehsils_processed"] += 1
            summary["targets_built"] += len(res["built"])
            summary["targets_failed"] += len(res["failed"])
            if upload_to_s3 and res["built"] and res["s3_synced"] is False:
                summary["s3_sync_failures"] += 1
            summary["tehsil_results"].append({**res, "asset_source": tp["asset_source"]})
            if res["built"] and res.get("bbox"):
                touched_blocks.append(
                    (
                        res["state_slug"],
                        res["district_slug"],
                        res["block_slug"],
                        res["bbox"],
                    )
                )
        parent_paths = generator.catalog_mgr.reconcile_parents(touched_blocks)
        if upload_to_s3 and parent_paths:
            if not generator._sync_s3(paths=sorted(set(parent_paths))):
                summary["s3_sync_failures"] += 1

    return summary


def swap_activated_tehsils_stac(
    locations: Iterable,
    *,
    upload_to_s3: bool = False,
    keep_local_alternate: bool = True,
    dry_run: bool = True,
    output_dir: str | None = None,
    generator: STACCollectionGenerator | None = None,
):
    """Swap local-serving STAC URLs to GeoServer URLs for newly activated tehsils."""
    generator = generator or STACCollectionGenerator(
        config=STACConfig.for_local_pan_india(output_dir=output_dir)
    )
    results = []
    total_swapped = 0
    total_already = 0
    total_skipped = 0
    s3_failures = 0

    for loc in locations:
        res = generator.swap_tehsil_urls_to_geoserver(
            loc.state,
            loc.district,
            loc.block,
            upload_to_s3=bool(upload_to_s3),
            keep_local_alternate=keep_local_alternate,
            dry_run=dry_run,
        )
        total_swapped += len(res["swapped"])
        total_already += res["already_geoserver"]
        total_skipped += len(res["skipped"])
        if upload_to_s3 and not dry_run and res["swapped"] and res["s3_synced"] is False:
            s3_failures += 1
        if res["swapped"] or res["skipped"]:
            results.append(res)

    return {
        "tehsils_checked": len(list(locations)) if not isinstance(locations, list) else len(locations),
        "tehsils_with_swaps": sum(1 for r in results if r["swapped"]),
        "items_swapped": total_swapped,
        "items_already_geoserver": total_already,
        "items_skipped": total_skipped,
        "s3_failures": s3_failures,
        "results": results,
    }
