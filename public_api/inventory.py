"""Fast, mtime-cached tehsil inventory and dataset coverage helpers for public API v2."""

from collections import OrderedDict
import json
import os
import re
import threading
import xml.etree.ElementTree as ET
import zipfile

from django.db.models import Q

from computing.config_loader import DATA_DIR
from computing.models import Layer, LayerType
from geoadmin.models import DistrictSOI, StateSOI, TehsilSOI
from utilities.gee_utils import valid_gee_text
from utilities.openmeteo_format import (
    DATASET_COVERAGE_FIELD_HINTS,
    TEHSIL_LIST_FIELD_HINTS,
)
from waterrejuvenation.utils import resolve_waterbody_merged_path

from .dataset_filters import (
    COVERAGE_DATASET_KEYS,
    EXTRA_COVERAGE_DATASET_KEYS,
    canonical_tehsil_data_token,
    parse_coverage_dataset_filter,
)
from .local_layer_serving import local_layer_serving_configured
from .views import (
    _extract_mws_uids_from_tehsil_json,
    _format_unknown_soi_error,
    _get_soi_by_name,
    _resolve_stats_excel_file,
    excel_file_exists,
)

_MAX_META_CACHE_ENTRIES = 6000
_WORKBOOK_META_CACHE: OrderedDict = OrderedDict()
_KYL_COUNT_CACHE: OrderedDict = OrderedDict()
_CACHE_LOCK = threading.Lock()

_DIMENSION_RE = re.compile(
    r'<dimension\s+ref="([A-Z]+)(\d+)(?::([A-Z]+)(\d+))?"', re.IGNORECASE
)
_XML_MAIN_NS = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"
_XML_REL_NS = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"

_MWS_COUNT_FALLBACK_SHEETS = (
    "mws",
    "hydrological_annual",
    "terrain",
    "dem",
    "aquifer_vector",
)
_ZERO_DEFAULT_SHEETS = ("forest_fire", "mining")
_EXCLUDE_LAYER_KEYWORDS = ("run_off", "evapotranspiration", "precipitation")
_EXCLUDE_DATASET_NAMES = ("LULC_level_1", "LULC_level_2")
_SERVABLE_LAYER_TYPES = {LayerType.VECTOR, LayerType.POINT, LayerType.RASTER}


class UnknownLocationError(Exception):
    """Raised when a requested state or district does not match SOI records."""


def clear_inventory_caches():
    """Clear in-memory workbook/KYL metadata caches (primarily for tests)."""
    with _CACHE_LOCK:
        _WORKBOOK_META_CACHE.clear()
        _KYL_COUNT_CACHE.clear()


def _cache_get(cache, key):
    with _CACHE_LOCK:
        value = cache.get(key)
        if value is not None:
            cache.move_to_end(key)
        return value


def _cache_set(cache, key, value):
    with _CACHE_LOCK:
        cache[key] = value
        cache.move_to_end(key)
        while len(cache) > _MAX_META_CACHE_ENTRIES:
            cache.popitem(last=False)


def _file_cache_key(path):
    try:
        st = os.stat(path)
        return (path, st.st_mtime_ns, st.st_size)
    except OSError:
        return None


def _inspect_xlsx_metadata(xlsx_path):
    """
    Read sheet names and row counts directly from an ``.xlsx`` ZIP archive
    without parsing cell values.

    Returns ``(frozenset_of_available_canonical_sheets, mws_count_or_None)``.
    """
    cache_key = _file_cache_key(xlsx_path)
    if cache_key is not None:
        cached = _cache_get(_WORKBOOK_META_CACHE, cache_key)
        if cached is not None:
            return cached

    available_sheets = set()
    sheet_row_counts = {}

    try:
        with zipfile.ZipFile(xlsx_path, "r") as zf:
            wb_root = ET.fromstring(zf.read("xl/workbook.xml"))
            rel_map = {}
            if "xl/_rels/workbook.xml.rels" in zf.namelist():
                rels_root = ET.fromstring(zf.read("xl/_rels/workbook.xml.rels"))
                for rel in rels_root:
                    rid = rel.attrib.get("Id")
                    target = rel.attrib.get("Target")
                    if rid and target:
                        rel_map[rid] = target

            sheets = wb_root.findall(f".//{{{_XML_MAIN_NS}}}sheet")
            for idx, sheet_el in enumerate(sheets, start=1):
                raw_name = sheet_el.attrib.get("name")
                if not raw_name:
                    continue
                canon = canonical_tehsil_data_token(raw_name)
                rid = sheet_el.attrib.get(f"{{{_XML_REL_NS}}}id")
                target = rel_map.get(rid, f"worksheets/sheet{idx}.xml").lstrip("/")
                if not target.startswith("xl/"):
                    target = f"xl/{target}"

                end_row = None
                try:
                    with zf.open(target) as sf:
                        head = sf.read(2048).decode("utf-8", "ignore")
                        match = _DIMENSION_RE.search(head)
                        if match:
                            end_row = int(match.group(4) or match.group(2))
                        else:
                            # Fallback if <dimension> is absent in this sheet XML
                            row_count = head.count("<row ") + head.count("<row>")
                            if row_count < 2:
                                rest = sf.read(16384).decode("utf-8", "ignore")
                                row_count += rest.count("<row ") + rest.count("<row>")
                            end_row = row_count
                except KeyError:
                    continue

                if end_row is not None and end_row >= 2:
                    available_sheets.add(canon)
                    sheet_row_counts[canon] = end_row - 1
    except (OSError, zipfile.BadZipFile, ET.ParseError, ValueError):
        return frozenset(), None

    mws_count = None
    for sheet_key in _MWS_COUNT_FALLBACK_SHEETS:
        if sheet_key in sheet_row_counts:
            mws_count = sheet_row_counts[sheet_key]
            break

    if mws_count and mws_count > 0:
        for zero_sheet in _ZERO_DEFAULT_SHEETS:
            available_sheets.add(zero_sheet)

    result = (frozenset(available_sheets), mws_count)
    if cache_key is not None:
        _cache_set(_WORKBOOK_META_CACHE, cache_key, result)
    return result


def _inspect_json_workbook_metadata(json_path):
    """Fallback metadata inspection when only a pre-synced tehsil ``.json`` exists."""
    cache_key = _file_cache_key(json_path)
    if cache_key is not None:
        cached = _cache_get(_WORKBOOK_META_CACHE, cache_key)
        if cached is not None:
            return cached

    available_sheets = set()
    mws_count = None
    try:
        with open(json_path, "r", encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, dict):
            for key, rows in data.items():
                if isinstance(rows, list) and len(rows) > 0:
                    available_sheets.add(canonical_tehsil_data_token(key))
                elif isinstance(rows, dict) and rows:
                    available_sheets.add(canonical_tehsil_data_token(key))
            uids = _extract_mws_uids_from_tehsil_json(data)
            if uids:
                mws_count = len(uids)
                for zero_sheet in _ZERO_DEFAULT_SHEETS:
                    available_sheets.add(zero_sheet)
    except (OSError, json.JSONDecodeError, ValueError):
        return frozenset(), None

    result = (frozenset(available_sheets), mws_count)
    if cache_key is not None:
        _cache_set(_WORKBOOK_META_CACHE, cache_key, result)
    return result


def inspect_tehsil_workbook(state_slug, district_slug, tehsil_slug):
    """
    Return ``(available_canonical_sheets_frozenset, mws_count_or_None)``
    for a tehsil using fast ZIP header inspection (or JSON fallback).
    """
    file_path, exists = excel_file_exists(state_slug, district_slug, tehsil_slug)
    if not exists or not file_path:
        return frozenset(), None

    if os.path.exists(file_path):
        return _inspect_xlsx_metadata(file_path)

    json_path = file_path.replace(".xlsx", ".json")
    if os.path.exists(json_path):
        return _inspect_json_workbook_metadata(json_path)

    return frozenset(), None


def _count_kyl_mws(kyl_path):
    """Count micro-watershed rows in ``*_KYL_filter_data.json`` (cached by mtime)."""
    cache_key = _file_cache_key(kyl_path)
    if cache_key is not None:
        cached = _cache_get(_KYL_COUNT_CACHE, cache_key)
        if cached is not None:
            return cached

    count = None
    try:
        with open(kyl_path, "rb") as f:
            raw = f.read()
        occ = raw.count(b'"mws_id"')
        if occ > 0:
            count = occ
        else:
            parsed = json.loads(raw.decode("utf-8"))
            if isinstance(parsed, list):
                count = len(parsed)
    except (OSError, ValueError):
        count = None

    if cache_key is not None and count is not None:
        _cache_set(_KYL_COUNT_CACHE, cache_key, count)
    return count


class _LayerSummary:
    __slots__ = (
        "layer_names",
        "has_fortnight_hydrology",
        "has_mws_layer",
        "has_village_layer",
        "has_swb_layer",
    )

    def __init__(self):
        self.layer_names = set()
        self.has_fortnight_hydrology = False
        self.has_mws_layer = False
        self.has_village_layer = False
        self.has_swb_layer = False


_EMPTY_LAYER_SUMMARY = _LayerSummary()


def _fetch_layer_index(state_obj=None, district_obj=None, block_ids=None):
    """
    Fetch per-tehsil layer availability summaries in a single SQL query.
    Returns ``dict[tehsil_id, _LayerSummary]``.
    """
    qs = Layer.objects.all()
    if state_obj is not None:
        qs = qs.filter(state=state_obj)
    if district_obj is not None:
        qs = qs.filter(district=district_obj)
    if block_ids is not None:
        ids = [bid for bid in block_ids if bid is not None]
        if not ids:
            return {}
        qs = qs.filter(block_id__in=ids)

    local_enabled = local_layer_serving_configured()
    if local_enabled:
        qs = qs.filter(
            Q(is_sync_to_geoserver=True)
            | Q(is_sync_to_geoserver=False, misc__is_generated_locally=True)
        )
    else:
        qs = qs.filter(is_sync_to_geoserver=True)

    qs = qs.exclude(
        Q(dataset__name__in=_EXCLUDE_DATASET_NAMES)
        | Q(dataset__workspace__in=_EXCLUDE_DATASET_NAMES)
    )

    rows = qs.values_list(
        "block_id",
        "dataset__name",
        "dataset__layer_type",
        "layer_name",
        "layer_version",
        "algorithm_version",
    )

    index = {}
    for block_id, dataset_name, layer_type, layer_name, layer_ver, algo_ver in rows:
        summary = index.get(block_id)
        if summary is None:
            summary = _LayerSummary()
            index[block_id] = summary

        lname = str(layer_name or "")
        lname_lower = lname.lower()
        dname = str(dataset_name or "")

        if dname == "Hydrology" and lname_lower.startswith("deltag_fortnight_"):
            if not (str(layer_ver or "") == "1.0" and str(algo_ver or "") == "1.0"):
                summary.has_fortnight_hydrology = True
        elif dname == "MWS":
            summary.has_mws_layer = True
        elif dname == "Admin Boundary":
            summary.has_village_layer = True
        elif dname == "Surface Water Bodies":
            summary.has_swb_layer = True

        if layer_type in _SERVABLE_LAYER_TYPES and lname_lower:
            excluded = any(
                kw in lname_lower and "mws_connectivity" not in lname_lower
                for kw in _EXCLUDE_LAYER_KEYWORDS
            )
            if not excluded:
                summary.layer_names.add(lname_lower)

    return index


def _compute_tehsil_flags(
    state_obj,
    district_obj,
    tehsil_obj,
    layer_summary,
    selected_keys,
    *,
    need_workbook=True,
    need_mws_count=True,
):
    state_slug = valid_gee_text(state_obj.state_name.lower())
    district_slug = valid_gee_text(district_obj.district_name.lower())
    tehsil_slug = valid_gee_text(tehsil_obj.tehsil_name.lower())

    selected_set = set(selected_keys)
    sheet_keys_selected = selected_set - set(EXTRA_COVERAGE_DATASET_KEYS)

    sheets = frozenset()
    mws_count = None
    if need_workbook and (sheet_keys_selected or need_mws_count):
        sheets, mws_count = inspect_tehsil_workbook(
            state_slug, district_slug, tehsil_slug
        )

    kyl_path = None
    kyl_exists = False
    if "kyl_indicators" in selected_set or (
        need_mws_count and mws_count is None
    ):
        kyl_path, kyl_exists = _resolve_stats_excel_file(
            state_slug,
            district_slug,
            tehsil_slug,
            f"{district_slug}_{tehsil_slug}_KYL_filter_data.json",
        )
        if need_mws_count and mws_count is None and kyl_exists and kyl_path:
            mws_count = _count_kyl_mws(kyl_path)

    extra_flags = {}
    if "kyl_indicators" in selected_set:
        extra_flags["kyl_indicators"] = bool(kyl_exists)
    if "waterbodies" in selected_set:
        wb_exists = layer_summary.has_swb_layer or os.path.exists(
            resolve_waterbody_merged_path(
                state_slug.upper(), district_slug, tehsil_slug
            )
        )
        extra_flags["waterbodies"] = bool(wb_exists)
    if "fortnight_hydrology" in selected_set:
        hydro_local = os.path.join(
            str(DATA_DIR),
            state_slug,
            district_slug,
            tehsil_slug,
            "hydrology",
            f"deltaG_fortnight_{district_slug}_{tehsil_slug}.gpkg",
        )
        extra_flags["fortnight_hydrology"] = bool(
            layer_summary.has_fortnight_hydrology or os.path.exists(hydro_local)
        )
    if "mws_geometries" in selected_set:
        mws_local = os.path.join(
            str(DATA_DIR),
            "base_layers",
            "tehsil_mws",
            state_slug,
            district_slug,
            tehsil_slug,
            f"filtered_mws_{district_slug}_{tehsil_slug}_uid.geojson",
        )
        extra_flags["mws_geometries"] = bool(
            layer_summary.has_mws_layer or os.path.exists(mws_local)
        )
    if "village_geometries" in selected_set:
        vill_local = os.path.join(
            str(DATA_DIR),
            "base_layers",
            "admin-boundary",
            "output",
            state_slug,
            district_slug,
            tehsil_slug,
            f"{district_slug}_{tehsil_slug}.geojson",
        )
        extra_flags["village_geometries"] = bool(
            layer_summary.has_village_layer or os.path.exists(vill_local)
        )
    if "generated_layers" in selected_set:
        extra_flags["generated_layers"] = len(layer_summary.layer_names) > 0

    datasets = {}
    for key in selected_keys:
        if key in extra_flags:
            datasets[key] = extra_flags[key]
        else:
            datasets[key] = key in sheets

    return {
        "tehsil_id": tehsil_obj.id,
        "tehsil": tehsil_obj.tehsil_name,
        "district_id": district_obj.id,
        "district": district_obj.district_name,
        "app_enabled": bool(
            state_obj.active_status
            and district_obj.active_status
            and tehsil_obj.active_status
        ),
        "mws_count": mws_count,
        "layer_count": len(layer_summary.layer_names),
        "datasets": datasets,
    }


def _resolve_state_and_district(state_name, district_name=None):
    try:
        state_obj = _get_soi_by_name(StateSOI, "state_name", state_name)
    except StateSOI.DoesNotExist:
        raise UnknownLocationError(
            _format_unknown_soi_error("state", state_name, StateSOI, "state_name")
        )

    district_obj = None
    if district_name:
        try:
            district_obj = _get_soi_by_name(
                DistrictSOI, "district_name", district_name, state=state_obj
            )
        except DistrictSOI.DoesNotExist:
            raise UnknownLocationError(
                _format_unknown_soi_error(
                    "district",
                    district_name,
                    DistrictSOI,
                    "district_name",
                    parent_context=f"in state '{state_obj.state_name}'",
                    state=state_obj,
                )
            )
    return state_obj, district_obj


def list_tehsils_inventory(state_name, district_name=None, requested_datasets=None):
    """
    List every SOI tehsil in ``state_name`` (optionally narrowed to ``district_name``)
    along with its ID, micro-watershed count, servable layer count, app-enabled flag,
    and per-dataset availability booleans.
    """
    selected_keys = (
        tuple(requested_datasets) if requested_datasets else COVERAGE_DATASET_KEYS
    )
    state_obj, district_obj = _resolve_state_and_district(state_name, district_name)

    tehsils_qs = (
        TehsilSOI.objects.filter(district__state=state_obj)
        .select_related("district")
        .order_by("district__district_name", "tehsil_name")
    )
    if district_obj is not None:
        tehsils_qs = tehsils_qs.filter(district=district_obj)

    tehsils = list(tehsils_qs)
    layer_index = _fetch_layer_index(state_obj=state_obj, district_obj=district_obj)

    entries = [
        _compute_tehsil_flags(
            state_obj,
            tehsil_obj.district,
            tehsil_obj,
            layer_index.get(tehsil_obj.id, _EMPTY_LAYER_SUMMARY),
            selected_keys,
        )
        for tehsil_obj in tehsils
    ]

    return {
        "state": state_obj.state_name,
        "state_id": state_obj.id,
        "district_filter": district_obj.district_name if district_obj else None,
        "tehsil_count": len(entries),
        "tehsils": entries,
        "tehsil_field_hints": dict(TEHSIL_LIST_FIELD_HINTS),
    }


def get_dataset_coverage_summary(dataset_token, state_name=None, district_name=None):
    """
    Report cheap dataset availability without pulling dataset payloads.

    - When ``state_name`` is provided, returns per-tehsil availability inside that state
      (optionally narrowed by ``district_name``).
    - When ``state_name`` is omitted, returns per-state Pan-India summary counts.
    """
    parsed = parse_coverage_dataset_filter([dataset_token], required=True)
    if len(parsed) != 1:
        raise ValueError("Pass a single 'dataset' value to get_dataset_coverage.")
    dataset_key = parsed[0]

    if district_name and not state_name:
        raise ValueError("'state' is required when filtering by 'district'.")

    if state_name:
        inv = list_tehsils_inventory(
            state_name,
            district_name=district_name,
            requested_datasets=[dataset_key],
        )
        tehsil_rows = []
        available_count = 0
        for entry in inv["tehsils"]:
            avail = bool(entry["datasets"].get(dataset_key, False))
            if avail:
                available_count += 1
            tehsil_rows.append(
                {
                    "tehsil_id": entry["tehsil_id"],
                    "tehsil": entry["tehsil"],
                    "district_id": entry["district_id"],
                    "district": entry["district"],
                    "available": avail,
                    "mws_count": entry["mws_count"],
                }
            )
        total = len(tehsil_rows)
        return {
            "dataset": dataset_key,
            "state": inv["state"],
            "state_id": inv["state_id"],
            "district_filter": inv["district_filter"],
            "total_tehsils": total,
            "available_tehsils": available_count,
            "missing_tehsils": total - available_count,
            "coverage_pct": round((available_count / total) * 100.0, 2)
            if total
            else 0.0,
            "tehsils": tehsil_rows,
            "coverage_field_hints": dict(DATASET_COVERAGE_FIELD_HINTS),
        }

    # Pan-India per-state summary
    need_workbook = dataset_key not in set(EXTRA_COVERAGE_DATASET_KEYS)
    tehsils = list(
        TehsilSOI.objects.select_related("district", "district__state").order_by(
            "district__state__state_name", "district__district_name", "tehsil_name"
        )
    )
    layer_index = (
        _fetch_layer_index()
        if dataset_key
        in {
            "waterbodies",
            "fortnight_hydrology",
            "mws_geometries",
            "village_geometries",
            "generated_layers",
        }
        else {}
    )

    state_buckets = OrderedDict()
    total_all = 0
    avail_all = 0
    for tehsil_obj in tehsils:
        district_obj = tehsil_obj.district
        state_obj = district_obj.state
        bucket = state_buckets.get(state_obj.id)
        if bucket is None:
            bucket = {
                "state_id": state_obj.id,
                "state": state_obj.state_name,
                "total_tehsils": 0,
                "available_tehsils": 0,
            }
            state_buckets[state_obj.id] = bucket

        entry = _compute_tehsil_flags(
            state_obj,
            district_obj,
            tehsil_obj,
            layer_index.get(tehsil_obj.id, _EMPTY_LAYER_SUMMARY),
            (dataset_key,),
            need_workbook=need_workbook,
            need_mws_count=False,
        )
        bucket["total_tehsils"] += 1
        total_all += 1
        if entry["datasets"].get(dataset_key, False):
            bucket["available_tehsils"] += 1
            avail_all += 1

    states_summary = []
    for bucket in state_buckets.values():
        st_total = bucket["total_tehsils"]
        st_avail = bucket["available_tehsils"]
        states_summary.append(
            {
                "state_id": bucket["state_id"],
                "state": bucket["state"],
                "total_tehsils": st_total,
                "available_tehsils": st_avail,
                "missing_tehsils": st_total - st_avail,
                "coverage_pct": round((st_avail / st_total) * 100.0, 2)
                if st_total
                else 0.0,
            }
        )

    return {
        "dataset": dataset_key,
        "state": None,
        "total_tehsils": total_all,
        "available_tehsils": avail_all,
        "missing_tehsils": total_all - avail_all,
        "coverage_pct": round((avail_all / total_all) * 100.0, 2)
        if total_all
        else 0.0,
        "states": states_summary,
        "coverage_field_hints": dict(DATASET_COVERAGE_FIELD_HINTS),
    }
