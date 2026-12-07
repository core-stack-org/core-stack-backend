"""Repair and reconcile the S3-hosted STAC catalog without touching GeoServer.

Operations (all read/write S3 directly; zero GeoServer requests):
1. Repair corrupted block ``collection.json`` files (e.g. ``JSONDecodeError: Extra data``)
   by rebuilding them from the intact item ``.json`` files already under the block prefix.
2. Re-link active blocks/districts/states that exist on S3 but were dropped from their
   parent ``collection.json`` / ``tehsil_wise/catalog.json`` by non-atomic writes.
3. Optionally prune non-active block/district/state child links from parent collections
   and ``tehsil_wise/catalog.json`` (non-destructive to item objects unless explicitly
   deleted elsewhere) so the STAC browser displays only complete active locations.
4. Save a local backup of every modified S3 JSON before uploading.
"""

from __future__ import annotations

import json
import logging
import os
import re
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterable

import boto3
from botocore.exceptions import ClientError
from django.conf import settings

from computing.STAC_specs import constants
from utilities.gee_utils import valid_gee_text

logger = logging.getLogger(__name__)

STAC_PREFIX = "CorestackCatalogs_merged_collection/tehsil_wise"


def _norm(value: str) -> str:
    return valid_gee_text(str(value or "")).lower().strip()


def _merge_bboxes(bboxes: list[list[float]]) -> list[float]:
    valid = [
        b
        for b in bboxes
        if isinstance(b, (list, tuple))
        and len(b) >= 4
        and all(isinstance(x, (int, float)) for x in b[:4])
    ]
    if not valid:
        return [68.0, 6.0, 98.0, 38.0]
    return [
        min(b[0] for b in valid),
        min(b[1] for b in valid),
        max(b[2] for b in valid),
        max(b[3] for b in valid),
    ]


def _default_provider() -> dict:
    return {
        "name": "CoRE Stack",
        "roles": ["producer", "processor", "host", "licensor"],
        "url": "https://core-stack.org/",
    }


def _default_extent(bbox: list[float]) -> dict:
    return {
        "spatial": {"bbox": [bbox]},
        "temporal": {
            "interval": [
                [
                    constants.DEFAULT_START_DATE.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    constants.DEFAULT_END_DATE.strftime("%Y-%m-%dT%H:%M:%SZ"),
                ]
            ]
        },
    }


def _make_s3_client():
    return boto3.client(
        "s3",
        aws_access_key_id=getattr(settings, "S3_ACCESS_KEY", None),
        aws_secret_access_key=getattr(settings, "S3_SECRET_KEY", None),
        region_name="ap-south-1",
    )


def _get_s3_text(s3, bucket: str, key: str) -> str | None:
    try:
        return s3.get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8")
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in ("NoSuchKey", "404"):
            return None
        raise


def _parse_json_lenient(text: str | None) -> tuple[dict | None, bool]:
    """Return (parsed_dict, was_corrupt). Attempts raw_decode if trailing garbage exists."""
    if text is None:
        return None, False
    try:
        return json.loads(text), False
    except json.JSONDecodeError:
        try:
            obj, _ = json.JSONDecoder().raw_decode(text.lstrip())
            return (obj if isinstance(obj, dict) else None), True
        except json.JSONDecodeError:
            return None, True


def _put_s3_json(
    s3,
    bucket: str,
    key: str,
    payload: dict,
    *,
    original_text: str | None = None,
    backup_dir: Path | None = None,
    dry_run: bool = True,
) -> None:
    if dry_run:
        return
    if backup_dir is not None and original_text is not None:
        backup_path = backup_dir / key
        backup_path.parent.mkdir(parents=True, exist_ok=True)
        backup_path.write_text(original_text, encoding="utf-8")
    body = json.dumps(payload, indent=2).encode("utf-8")
    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=body,
        ContentType="application/json",
    )


def rebuild_block_collection_payload(
    state: str,
    district: str,
    block: str,
    item_entries: list[tuple[str, list[float] | None]],
    existing_meta: dict | None = None,
) -> dict:
    """Build a valid self-contained STAC block Collection JSON from its item entries."""
    bboxes = [bbox for _, bbox in item_entries if bbox]
    if not bboxes and existing_meta:
        existing_bboxes = (
            (existing_meta.get("extent") or {}).get("spatial") or {}
        ).get("bbox") or []
        bboxes = list(existing_bboxes)
    merged_bbox = _merge_bboxes(bboxes)

    links = [
        {
            "rel": "root",
            "href": "../../../../catalog.json",
            "type": "application/json",
            "title": constants.ROOT_CATALOG_TITLE,
        },
        {
            "rel": "parent",
            "href": "../collection.json",
            "type": "application/json",
            "title": district,
        },
    ]
    for rel_href, _ in sorted(item_entries, key=lambda x: x[0]):
        links.append(
            {
                "rel": "item",
                "href": rel_href,
                "type": "application/json",
            }
        )

    base = dict(existing_meta) if isinstance(existing_meta, dict) else {}
    return {
        "type": "Collection",
        "id": block,
        "stac_version": base.get("stac_version", "1.1.0"),
        "description": base.get(
            "description",
            f"STAC collection for {block} block data in {district}, {state}",
        ),
        "links": links,
        "title": base.get("title", block),
        "extent": _default_extent(merged_bbox),
        "license": base.get("license", "CC-BY-4.0"),
        "keywords": base.get(
            "keywords",
            ["social-ecological", "sustainability", "CoRE stack", block, district, state],
        ),
        "providers": base.get("providers", [_default_provider()]),
    }


def _reconcile_parent_collection(
    existing: dict | None,
    *,
    coll_id: str,
    title: str,
    description: str,
    parent_href: str,
    parent_title: str,
    root_href: str,
    child_entries: list[tuple[str, str, list[float] | None]],
    keywords: list[str],
    prune_inactive: bool,
    extra_links: list[dict] | None = None,
) -> tuple[dict, int, int]:
    """Return (updated_collection_dict, added_children, pruned_children)."""
    base = dict(existing) if isinstance(existing, dict) else {}
    existing_links = list(base.get("links") or [])

    existing_children: dict[str, dict] = {}
    non_child_links: list[dict] = []
    for link in existing_links:
        rel = link.get("rel")
        if rel == "child":
            href = link.get("href", "")
            existing_children[href] = link
        elif rel not in ("root", "parent", "self"):
            non_child_links.append(link)

    desired_by_href: dict[str, dict] = {}
    bboxes: list[list[float]] = []
    for child_id, child_href, bbox in child_entries:
        desired_by_href[child_href] = {
            "rel": "child",
            "href": child_href,
            "type": "application/json",
            "title": child_id,
        }
        if bbox:
            bboxes.append(bbox)

    added = sum(1 for h in desired_by_href if h not in existing_children)
    if prune_inactive:
        pruned = sum(1 for h in existing_children if h not in desired_by_href)
        final_children = [desired_by_href[h] for h in sorted(desired_by_href)]
    else:
        pruned = 0
        merged_children = dict(existing_children)
        merged_children.update(desired_by_href)
        final_children = [merged_children[h] for h in sorted(merged_children)]

    if not bboxes:
        existing_bboxes = (
            (base.get("extent") or {}).get("spatial") or {}
        ).get("bbox") or []
        bboxes = list(existing_bboxes)

    links = [
        {
            "rel": "root",
            "href": root_href,
            "type": "application/json",
            "title": constants.ROOT_CATALOG_TITLE,
        },
        {
            "rel": "parent",
            "href": parent_href,
            "type": "application/json",
            "title": parent_title,
        },
        *non_child_links,
        *final_children,
    ]
    if extra_links:
        existing_targets = {(l.get("rel"), l.get("href")) for l in links}
        for el in extra_links:
            if (el.get("rel"), el.get("href")) not in existing_targets:
                links.append(el)

    payload = {
        "type": "Collection",
        "id": coll_id,
        "stac_version": base.get("stac_version", "1.1.0"),
        "description": base.get("description", description),
        "links": links,
        "title": base.get("title", title),
        "extent": _default_extent(_merge_bboxes(bboxes)),
        "license": base.get("license", "CC-BY-4.0"),
        "keywords": base.get("keywords", keywords),
        "providers": base.get("providers", [_default_provider()]),
    }
    return payload, added, pruned


def _reconcile_tehsil_catalog(
    existing: dict | None,
    state_ids: list[str],
    *,
    prune_inactive: bool,
) -> tuple[dict, int, int]:
    base = dict(existing) if isinstance(existing, dict) else {}
    existing_children = {
        l.get("href", ""): l
        for l in (base.get("links") or [])
        if l.get("rel") == "child"
    }
    desired = {
        f"./{st}/collection.json": {
            "rel": "child",
            "href": f"./{st}/collection.json",
            "type": "application/json",
            "title": st,
        }
        for st in sorted(set(state_ids))
    }
    added = sum(1 for h in desired if h not in existing_children)
    if prune_inactive:
        pruned = sum(1 for h in existing_children if h not in desired)
        final_children = [desired[h] for h in sorted(desired)]
    else:
        pruned = 0
        merged = dict(existing_children)
        merged.update(desired)
        final_children = [merged[h] for h in sorted(merged)]

    payload = {
        "type": "Catalog",
        "id": "tehsil_wise",
        "stac_version": base.get("stac_version", "1.1.0"),
        "description": base.get("description", constants.TEHSIL_CATALOG_DESCRIPTION),
        "links": [
            {
                "rel": "root",
                "href": "../catalog.json",
                "type": "application/json",
                "title": constants.ROOT_CATALOG_TITLE,
            },
            {
                "rel": "parent",
                "href": "../catalog.json",
                "type": "application/json",
                "title": constants.ROOT_CATALOG_TITLE,
            },
            *final_children,
        ],
        "title": base.get("title", constants.TEHSIL_CATALOG_TITLE),
    }
    return payload, added, pruned


@dataclass
class RepairSummary:
    active_checked: int = 0
    active_present_on_s3: int = 0
    active_missing_on_s3: list[str] = field(default_factory=list)
    corrupt_repaired: list[dict] = field(default_factory=list)
    districts_updated: int = 0
    states_updated: int = 0
    blocks_relinked: int = 0
    blocks_pruned: int = 0
    districts_relinked: int = 0
    districts_pruned: int = 0
    states_relinked: int = 0
    states_pruned: int = 0
    tehsil_catalog_updated: bool = False


def repair_s3_stac_catalog(
    locations: Iterable,
    *,
    bucket: str = constants.S3_STAC_BUCKET_NAME,
    prefix: str = STAC_PREFIX,
    prune_inactive: bool = False,
    dry_run: bool = True,
    backup_dir: str | Path | None = None,
    s3_client=None,
) -> RepairSummary:
    """Repair corrupt active block JSONs, re-link missing active blocks, and optionally prune inactive links."""
    s3 = s3_client or _make_s3_client()
    bdir = Path(backup_dir) if backup_dir else None
    summary = RepairSummary()

    # Group normalized active locations: state -> district -> [block]
    active_tree: dict[str, dict[str, list[str]]] = defaultdict(lambda: defaultdict(list))
    for loc in locations:
        st, d, b = _norm(loc.state), _norm(loc.district), _norm(loc.block)
        if st and d and b:
            if b not in active_tree[st][d]:
                active_tree[st][d].append(b)
            summary.active_checked += 1

    # 1. Inspect every active block collection.json on S3; repair if corrupt
    block_bboxes: dict[tuple[str, str, str], list[float] | None] = {}
    present_blocks: dict[str, dict[str, list[str]]] = defaultdict(lambda: defaultdict(list))
    paginator = s3.get_paginator("list_objects_v2")

    for st in sorted(active_tree):
        for d in sorted(active_tree[st]):
            for b in sorted(active_tree[st][d]):
                block_prefix = f"{prefix}/{st}/{d}/{b}/"
                coll_key = block_prefix + "collection.json"
                raw_text = _get_s3_text(s3, bucket, coll_key)
                if raw_text is None:
                    # Check if item files exist even without collection.json
                    probe = s3.list_objects_v2(Bucket=bucket, Prefix=block_prefix, MaxKeys=2)
                    if probe.get("KeyCount", 0) == 0:
                        summary.active_missing_on_s3.append(f"{st}/{d}/{b}")
                        continue
                    parsed, was_corrupt = None, True
                else:
                    parsed, was_corrupt = _parse_json_lenient(raw_text)

                summary.active_present_on_s3 += 1
                present_blocks[st][d].append(b)

                if was_corrupt or parsed is None:
                    # Rebuild cleanly from all valid item JSONs under block_prefix
                    item_entries: list[tuple[str, list[float] | None]] = []
                    for page in paginator.paginate(Bucket=bucket, Prefix=block_prefix):
                        for obj in page.get("Contents", []):
                            k = obj["Key"]
                            if k == coll_key or not k.endswith(".json"):
                                continue
                            rel = "./" + k[len(block_prefix) :]
                            item_txt = _get_s3_text(s3, bucket, k)
                            item_obj, item_bad = _parse_json_lenient(item_txt)
                            if item_obj is None or item_bad:
                                logger.warning("Skipping unreadable STAC item %s", k)
                                continue
                            item_entries.append((rel, item_obj.get("bbox")))

                    rebuilt = rebuild_block_collection_payload(
                        st, d, b, item_entries, existing_meta=parsed
                    )
                    _put_s3_json(
                        s3,
                        bucket,
                        coll_key,
                        rebuilt,
                        original_text=raw_text,
                        backup_dir=bdir,
                        dry_run=dry_run,
                    )
                    summary.corrupt_repaired.append(
                        {"location": f"{st}/{d}/{b}", "items_recovered": len(item_entries)}
                    )
                    block_bboxes[(st, d, b)] = rebuilt["extent"]["spatial"]["bbox"][0]
                else:
                    bboxes = (
                        (parsed.get("extent") or {}).get("spatial") or {}
                    ).get("bbox") or []
                    block_bboxes[(st, d, b)] = bboxes[0] if bboxes else None

    # 2. Reconcile district and state collection.json files
    district_bboxes: dict[tuple[str, str], list[float] | None] = {}
    for st in sorted(present_blocks):
        state_districts = sorted(present_blocks[st])
        for d in state_districts:
            d_key = f"{prefix}/{st}/{d}/collection.json"
            d_raw = _get_s3_text(s3, bucket, d_key)
            d_parsed, d_corrupt = _parse_json_lenient(d_raw)
            child_entries = [
                (b, f"./{b}/collection.json", block_bboxes.get((st, d, b)))
                for b in sorted(present_blocks[st][d])
            ]
            d_payload, added, pruned = _reconcile_parent_collection(
                d_parsed,
                coll_id=d,
                title=d,
                description=f"STAC collection for data of {d} district",
                parent_href="../collection.json",
                parent_title=st,
                root_href="../../../catalog.json",
                child_entries=child_entries,
                keywords=["social-ecological", "sustainability", "CoRE stack", d, st],
                prune_inactive=prune_inactive,
            )
            district_bboxes[(st, d)] = d_payload["extent"]["spatial"]["bbox"][0]
            if d_raw is None or d_corrupt or added > 0 or pruned > 0:
                _put_s3_json(
                    s3,
                    bucket,
                    d_key,
                    d_payload,
                    original_text=d_raw,
                    backup_dir=bdir,
                    dry_run=dry_run,
                )
                summary.districts_updated += 1
                summary.blocks_relinked += added
                summary.blocks_pruned += pruned

        st_key = f"{prefix}/{st}/collection.json"
        st_raw = _get_s3_text(s3, bucket, st_key)
        st_parsed, st_corrupt = _parse_json_lenient(st_raw)
        st_children = [
            (d, f"./{d}/collection.json", district_bboxes.get((st, d)))
            for d in state_districts
        ]
        st_payload, d_added, d_pruned = _reconcile_parent_collection(
            st_parsed,
            coll_id=st,
            title=st,
            description=f"STAC Collection for data of {st} state.",
            parent_href="../catalog.json",
            parent_title=constants.TEHSIL_CATALOG_TITLE,
            root_href="../../catalog.json",
            child_entries=st_children,
            keywords=["social-ecological", "sustainability", "CoRE stack", st],
            prune_inactive=prune_inactive,
        )
        if st_raw is None or st_corrupt or d_added > 0 or d_pruned > 0:
            _put_s3_json(
                s3,
                bucket,
                st_key,
                st_payload,
                original_text=st_raw,
                backup_dir=bdir,
                dry_run=dry_run,
            )
            summary.states_updated += 1
            summary.districts_relinked += d_added
            summary.districts_pruned += d_pruned

    # 3. Reconcile tehsil_wise/catalog.json
    tw_key = f"{prefix}/catalog.json"
    tw_raw = _get_s3_text(s3, bucket, tw_key)
    tw_parsed, tw_corrupt = _parse_json_lenient(tw_raw)
    tw_payload, st_added, st_pruned = _reconcile_tehsil_catalog(
        tw_parsed,
        sorted(present_blocks.keys()),
        prune_inactive=prune_inactive,
    )
    if tw_raw is None or tw_corrupt or st_added > 0 or st_pruned > 0:
        _put_s3_json(
            s3,
            bucket,
            tw_key,
            tw_payload,
            original_text=tw_raw,
            backup_dir=bdir,
            dry_run=dry_run,
        )
        summary.tehsil_catalog_updated = True
        summary.states_relinked = st_added
        summary.states_pruned = st_pruned

    return summary
