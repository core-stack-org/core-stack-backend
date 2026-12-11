"""Server-side tehsil-level and state-level aggregation for public API v2."""

from collections import OrderedDict
import math
import os
import threading

from geoadmin.models import TehsilSOI
from utilities.gee_utils import valid_gee_text
from utilities.openmeteo_format import (
    STATE_SUMMARY_FIELD_HINTS,
    tehsil_field_metadata_for_sheet,
    tehsil_field_metadata_for_sheets,
    tehsil_structure_from_dict,
)
from utilities.renderers import round_floats

from .dataset_filters import (
    canonical_tehsil_data_token,
    parse_fields_filter,
    parse_tehsil_data_filter,
    parse_years_filter,
)
from .inventory import _resolve_state_and_district
from .views import excel_file_exists, get_tehsil_json

_MAX_SUMMARY_CACHE_ENTRIES = 12000
_TEHSIL_SUMMARY_CACHE: OrderedDict = OrderedDict()
_SUMMARY_CACHE_LOCK = threading.Lock()

_SKIP_ID_FIELDS = {
    "uid",
    "mws_id",
    "vill_id",
    "village_id",
    "watershed_code",
    "basin_code",
    "sub_basin_code",
    "time",
}
_SUM_UNITS = {"ha", "sqkm", "km2", "m2", "count"}
_SUM_FIELDS = {"fire_count_per_year", "mining_count"}
_CATEGORICAL_UNITS = {"iso8601", "category", "class", "label"}
_CATEGORICAL_FIELDS = {
    "terrain_description",
    "terrain_cluster_id",
    "class_name",
    "division",
    "proposal",
    "sector_moefcc",
    "village",
    "monsoon_onset",
}
_ZERO_DEFAULT_SHEETS = {"forest_fire", "mining"}

_OVERLAP_NOTE = (
    "Values are aggregated per tehsil from its overlapping micro-watersheds "
    "(see aggregation_methods). Because boundary micro-watersheds overlap adjacent "
    "tehsils, do not sum tehsil totals directly across multiple tehsils without "
    "de-duplicating MWS UIDs."
)


def clear_summary_cache():
    """Clear in-memory tehsil summary cache (primarily for tests)."""
    with _SUMMARY_CACHE_LOCK:
        _TEHSIL_SUMMARY_CACHE.clear()


def _summary_cache_get(key):
    with _SUMMARY_CACHE_LOCK:
        val = _TEHSIL_SUMMARY_CACHE.get(key)
        if val is not None:
            _TEHSIL_SUMMARY_CACHE.move_to_end(key)
        return val


def _summary_cache_set(key, value):
    with _SUMMARY_CACHE_LOCK:
        _TEHSIL_SUMMARY_CACHE[key] = value
        _TEHSIL_SUMMARY_CACHE.move_to_end(key)
        while len(_TEHSIL_SUMMARY_CACHE) > _MAX_SUMMARY_CACHE_ENTRIES:
            _TEHSIL_SUMMARY_CACHE.popitem(last=False)


def _to_finite_float(val):
    if val is None or isinstance(val, bool):
        return None
    try:
        num = float(val)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(num):
        return None
    return num


def _row_uid(row):
    if not isinstance(row, dict):
        return None
    sources = (
        [row.get("metadata"), row] if isinstance(row.get("metadata"), dict) else [row]
    )
    for src in sources:
        for key in ("uid", "UID", "mws_id", "MWS_ID"):
            val = src.get(key)
            if val is not None:
                text = str(val).strip()
                if text:
                    return text
    return None


def _row_area(row, uid_to_area=None):
    if isinstance(row, dict):
        sources = (
            [row.get("metadata"), row]
            if isinstance(row.get("metadata"), dict)
            else [row]
        )
        for src in sources:
            for key in ("area", "area_in_ha", "mws_area", "mws_area_ha"):
                num = _to_finite_float(src.get(key))
                if num is not None and num > 0:
                    return num
    if uid_to_area:
        uid = _row_uid(row)
        if uid and uid in uid_to_area:
            return uid_to_area[uid]
    return None


def extract_mws_area_map(raw_json_data):
    """
    Build ``{uid_str: area_ha_float}`` from the tehsil's raw ``mws`` sheet
    (with fallback to ``terrain`` / ``croppingintensity_annual`` if needed).
    """
    if not isinstance(raw_json_data, dict):
        return {}
    lower_map = {canonical_tehsil_data_token(k): v for k, v in raw_json_data.items()}
    area_map = {}
    for sheet_key in ("mws", "terrain", "croppingintensity_annual", "lulc_vector"):
        rows = lower_map.get(sheet_key)
        if not isinstance(rows, list) or not rows:
            continue
        for row in rows:
            if not isinstance(row, dict):
                continue
            uid = _row_uid(row)
            if not uid or uid in area_map:
                continue
            for col in ("area_in_ha", "area", "Area_in_ha", "AREA", "mws_area"):
                num = _to_finite_float(row.get(col))
                if num is not None and num > 0:
                    area_map[uid] = num
                    break
        if area_map:
            break
    return area_map


def _choose_agg_method(field_name, unit, sample_values, has_area_weights):
    fname = str(field_name or "").strip().lower()
    uname = str(unit or "").strip().lower()

    non_null = [v for v in sample_values if v is not None]
    if not non_null:
        return "area_weighted_mean" if has_area_weights else "mean"

    # Non-scalar collections cannot be meaningfully averaged
    if any(isinstance(v, (list, dict)) for v in non_null):
        return None

    # Check if categorical / non-numeric
    numeric_samples = [_to_finite_float(v) for v in non_null]
    has_numeric = any(v is not None for v in numeric_samples)
    if (
        not has_numeric
        or uname in _CATEGORICAL_UNITS
        or fname in _CATEGORICAL_FIELDS
    ):
        return "area_weighted_mode" if has_area_weights else "mode"

    if fname.startswith("min_") or fname.endswith("_min"):
        return "min"
    if fname.startswith("max_") or fname.endswith("_max") or "_max_" in fname:
        return "max"
    if (
        uname in _SUM_UNITS
        or fname in _SUM_FIELDS
        or fname.endswith("_count")
        or fname.endswith("_works")
    ):
        return "sum"
    return "area_weighted_mean" if has_area_weights else "mean"


def _aggregate_series_values(values_with_weights, method):
    """Aggregate ``[(value, weight_or_None), ...]`` using ``method``."""
    if method in ("area_weighted_mode", "mode"):
        buckets = {}
        for val, weight in values_with_weights:
            if val is None:
                continue
            text = str(val).strip()
            if not text:
                continue
            w = weight if (method == "area_weighted_mode" and weight and weight > 0) else 1.0
            buckets[text] = buckets.get(text, 0.0) + w
        if not buckets:
            return None
        return max(sorted(buckets.keys()), key=lambda k: buckets[k])

    nums_and_weights = []
    for val, weight in values_with_weights:
        num = _to_finite_float(val)
        if num is not None:
            nums_and_weights.append((num, weight))

    if not nums_and_weights:
        return None

    if method == "sum":
        return round(sum(n for n, _ in nums_and_weights), 2)
    if method == "min":
        return round(min(n for n, _ in nums_and_weights), 2)
    if method == "max":
        return round(max(n for n, _ in nums_and_weights), 2)
    if method == "area_weighted_mean":
        weighted = [(n, w) for n, w in nums_and_weights if w is not None and w > 0]
        if weighted:
            total_w = sum(w for _, w in weighted)
            if total_w > 0:
                return round(sum(n * w for n, w in weighted) / total_w, 2)
    # Fallback arithmetic mean
    return round(
        sum(n for n, _ in nums_and_weights) / len(nums_and_weights),
        2,
    )


def aggregate_sheet_rows_to_tehsil(rows, sheet_units=None, uid_to_area=None):
    """
    Collapse watershed rows for a single structured sheet into one tehsil-level
    summary object plus its ``aggregation_methods`` map.

    Returns ``(summary_dict, kept_units_dict, agg_methods_dict)``.
    """
    sheet_units = sheet_units if isinstance(sheet_units, dict) else {}
    if not isinstance(rows, list) or not rows:
        return (
            {"mws_count": 0, "total_mws_area_ha": None},
            {},
            {},
        )

    weights = [_row_area(row, uid_to_area) for row in rows]
    positive_weights = [w for w in weights if w is not None and w > 0]
    has_area_weights = len(positive_weights) > 0
    total_area_ha = round(sum(positive_weights), 2) if positive_weights else None

    is_annual = any(
        isinstance(row, dict) and isinstance(row.get("annual"), dict) for row in rows
    )

    agg_methods = {}
    kept_units = {}

    if is_annual:
        # Build ordered union of time axis labels
        time_labels = []
        seen_time = set()
        for row in rows:
            if not isinstance(row, dict):
                continue
            t_arr = (row.get("annual") or {}).get("time") or []
            for t in t_arr:
                ts = str(t)
                if ts not in seen_time:
                    seen_time.add(ts)
                    time_labels.append(ts)

        # Collect all annual metric keys across rows (preserving order)
        annual_keys = []
        seen_ak = set()
        for row in rows:
            if not isinstance(row, dict):
                continue
            for key in (row.get("annual") or {}).keys():
                if str(key).lower() != "time" and key not in seen_ak:
                    seen_ak.add(key)
                    annual_keys.append(key)

        # Pre-index each row's time -> idx for O(1) alignment
        row_time_maps = []
        for row in rows:
            t_arr = (
                (row.get("annual") or {}).get("time") or []
                if isinstance(row, dict)
                else []
            )
            row_time_maps.append({str(t): idx for idx, t in enumerate(t_arr)})

        summary_annual = {"time": time_labels}
        if "time" in sheet_units:
            kept_units["time"] = sheet_units["time"]

        for key in annual_keys:
            if str(key).lower() in _SKIP_ID_FIELDS:
                continue
            samples = []
            for row in rows:
                if not isinstance(row, dict):
                    continue
                arr = (row.get("annual") or {}).get(key)
                if isinstance(arr, list):
                    for v in arr:
                        if v is not None:
                            samples.append(v)
                            if len(samples) >= 20:
                                break
                if len(samples) >= 20:
                    break
            method = _choose_agg_method(
                key, sheet_units.get(key), samples, has_area_weights
            )
            if method is None:
                continue
            series_out = []
            for t_label in time_labels:
                pairs = []
                for row, weight, t_map in zip(rows, weights, row_time_maps):
                    if not isinstance(row, dict):
                        continue
                    idx = t_map.get(t_label)
                    if idx is None:
                        continue
                    arr = (row.get("annual") or {}).get(key)
                    if isinstance(arr, list) and idx < len(arr):
                        pairs.append((arr[idx], weight))
                series_out.append(_aggregate_series_values(pairs, method))
            summary_annual[key] = series_out
            agg_methods[key] = method
            if key in sheet_units:
                kept_units[key] = sheet_units[key]

        # Also aggregate non-ID metadata fields (e.g. area, sum_area, total_swb_area)
        meta_keys = []
        seen_mk = set()
        for row in rows:
            if not isinstance(row, dict) or not isinstance(row.get("metadata"), dict):
                continue
            for key in row["metadata"].keys():
                if str(key).lower() not in _SKIP_ID_FIELDS and key not in seen_mk:
                    seen_mk.add(key)
                    meta_keys.append(key)

        summary_meta = {}
        for key in meta_keys:
            pairs = [
                (row["metadata"].get(key), weight)
                for row, weight in zip(rows, weights)
                if isinstance(row, dict) and isinstance(row.get("metadata"), dict)
            ]
            samples = [v for v, _ in pairs if v is not None][:20]
            method = _choose_agg_method(
                key, sheet_units.get(key), samples, has_area_weights
            )
            if method is None:
                continue
            summary_meta[key] = _aggregate_series_values(pairs, method)
            agg_methods[key] = method
            if key in sheet_units:
                kept_units[key] = sheet_units[key]

        summary_obj = {
            "mws_count": len(rows),
            "total_mws_area_ha": total_area_ha,
            "annual": summary_annual,
        }
        if summary_meta:
            summary_obj["metadata"] = summary_meta
        return round_floats(summary_obj, precision=2), kept_units, agg_methods

    # Flat (non-annual) sheet
    flat_keys = []
    seen_fk = set()
    for row in rows:
        if not isinstance(row, dict):
            continue
        for key in row.keys():
            if str(key).lower() not in _SKIP_ID_FIELDS and key not in seen_fk:
                seen_fk.add(key)
                flat_keys.append(key)

    values_out = {}
    for key in flat_keys:
        pairs = [
            (row.get(key), weight)
            for row, weight in zip(rows, weights)
            if isinstance(row, dict)
        ]
        samples = [v for v, _ in pairs if v is not None][:20]
        method = _choose_agg_method(
            key, sheet_units.get(key), samples, has_area_weights
        )
        if method is None:
            continue
        values_out[key] = _aggregate_series_values(pairs, method)
        agg_methods[key] = method
        if key in sheet_units:
            kept_units[key] = sheet_units[key]

    summary_obj = {
        "mws_count": len(rows),
        "total_mws_area_ha": total_area_ha,
        "values": values_out,
    }
    return round_floats(summary_obj, precision=2), kept_units, agg_methods


def summarize_tehsil_payload(payload, uid_to_area=None):
    """
    Convert a structured ``get_tehsil_data`` v2 payload (one row per watershed)
    into a tehsil-level aggregated payload (one summary object per sheet).
    """
    if not isinstance(payload, dict):
        return payload

    tehsil_data = payload.get("tehsil_data") or {}
    tehsil_units = payload.get("tehsil_units") or {}
    summary_data = {}
    summary_units = {}
    aggregation_methods = {}

    for sheet, rows in tehsil_data.items():
        if not isinstance(rows, list):
            summary_data[sheet] = rows
            if sheet in tehsil_units:
                summary_units[sheet] = tehsil_units[sheet]
            continue
        s_obj, s_units, s_methods = aggregate_sheet_rows_to_tehsil(
            rows,
            sheet_units=tehsil_units.get(sheet),
            uid_to_area=uid_to_area,
        )
        summary_data[sheet] = s_obj
        summary_units[sheet] = s_units
        aggregation_methods[sheet] = s_methods

    out = {
        "summary_level": "tehsil",
        "tehsil_data": summary_data,
        "tehsil_units": summary_units,
        "aggregation_methods": aggregation_methods,
        "notes": [_OVERLAP_NOTE],
    }
    field_metadata = tehsil_field_metadata_for_sheets(summary_units)
    if field_metadata:
        out["tehsil_field_metadata"] = field_metadata
    if "missing_datasets" in payload:
        out["missing_datasets"] = payload["missing_datasets"]
    return out


def _get_cached_tehsil_sheet_summary(state_slug, district_slug, tehsil_slug, dataset_key):
    """
    Return ``(summary_obj, units_dict, agg_methods_dict)`` for one tehsil and one
    canonical dataset key, cached in memory by ``(file_path, mtime_ns, size, dataset_key)``.
    Returns ``None`` if the tehsil or dataset does not exist.
    """
    file_path, exists = excel_file_exists(state_slug, district_slug, tehsil_slug)
    if not exists or not file_path:
        return None

    json_path = file_path.replace(".xlsx", ".json")
    stat_target = json_path if os.path.exists(json_path) else file_path
    cache_key = None
    try:
        st = os.stat(stat_target)
        cache_key = (stat_target, st.st_mtime_ns, st.st_size, dataset_key)
    except OSError:
        cache_key = None

    if cache_key is not None:
        cached = _summary_cache_get(cache_key)
        if cached is not None:
            return cached

    raw_json = get_tehsil_json(state_slug, district_slug, tehsil_slug, regenerate=False)
    if not isinstance(raw_json, dict) or not raw_json:
        return None

    uid_to_area = extract_mws_area_map(raw_json)
    matched_raw = {
        k: v
        for k, v in raw_json.items()
        if canonical_tehsil_data_token(k) == dataset_key
    }

    # Support zero-default sheets (forest_fire, mining) when MWS exists
    if not matched_raw and dataset_key in _ZERO_DEFAULT_SHEETS and uid_to_area:
        if dataset_key == "forest_fire":
            matched_raw["forest_fire"] = [
                {
                    "uid": uid,
                    "fire_count_per_year": 0,
                    "fire_frp_max_in_mw": 0,
                    "fire_frp_mean_in_mw": 0,
                }
                for uid in uid_to_area.keys()
            ]
        elif dataset_key == "mining":
            matched_raw["mining"] = [
                {"uid": uid, "mining_count": 0} for uid in uid_to_area.keys()
            ]

    if not matched_raw:
        return None

    # Normalize existing forest_fire/mining null or -9999 sentinels
    if dataset_key == "forest_fire":
        for k, rows in list(matched_raw.items()):
            if isinstance(rows, list):
                cleaned = []
                for row in rows:
                    if not isinstance(row, dict):
                        continue
                    r = dict(row)
                    for col in ("fire_count_per_year", "fire_frp_max_in_mw", "fire_frp_mean_in_mw"):
                        val = r.get(col)
                        if val is None or val == -9999 or val == -9999.0:
                            r[col] = 0
                    cleaned.append(r)
                matched_raw[k] = cleaned

    structured = tehsil_structure_from_dict(matched_raw)
    rows = (structured.get("tehsil_data") or {}).get(dataset_key)
    units = (structured.get("tehsil_units") or {}).get(dataset_key) or {}
    if not isinstance(rows, list) or not rows:
        return None

    result = aggregate_sheet_rows_to_tehsil(
        rows, sheet_units=units, uid_to_area=uid_to_area
    )
    if cache_key is not None:
        _summary_cache_set(cache_key, result)
    return result


def _apply_summary_fields_and_years(summary_obj, units, agg_methods, requested_fields, year_filter):
    """Filter a single tehsil summary object by optional ``fields`` and ``years``."""
    out = dict(summary_obj)
    out_units = dict(units)
    out_methods = dict(agg_methods)

    if requested_fields:
        keep_lower = {f.lower() for f in requested_fields}
        if isinstance(out.get("annual"), dict):
            out["annual"] = {
                k: v
                for k, v in out["annual"].items()
                if str(k).lower() == "time" or str(k).lower() in keep_lower
            }
        if isinstance(out.get("metadata"), dict):
            new_meta = {
                k: v for k, v in out["metadata"].items() if str(k).lower() in keep_lower
            }
            if new_meta:
                out["metadata"] = new_meta
            else:
                out.pop("metadata", None)
        if isinstance(out.get("values"), dict):
            out["values"] = {
                k: v for k, v in out["values"].items() if str(k).lower() in keep_lower
            }
        out_units = {
            k: v
            for k, v in out_units.items()
            if str(k).lower() == "time" or str(k).lower() in keep_lower
        }
        out_methods = {
            k: v for k, v in out_methods.items() if str(k).lower() in keep_lower
        }

    if year_filter and isinstance(out.get("annual"), dict):
        annual = out["annual"]
        time_arr = annual.get("time")
        if isinstance(time_arr, list) and time_arr:
            orig_len = len(time_arr)
            if year_filter == "latest":
                keep_idx = [orig_len - 1]
            else:
                keep_idx = [
                    i
                    for i, tval in enumerate(time_arr)
                    if str(tval).strip() in year_filter
                    or str(tval).strip()[:4] in year_filter
                ]
            out["annual"] = {
                k: ([v[i] for i in keep_idx] if isinstance(v, list) and len(v) == orig_len else v)
                for k, v in annual.items()
            }

    return out, out_units, out_methods


def build_state_summary(
    state_name,
    dataset_token,
    *,
    district_name=None,
    fields_raw=None,
    years_raw=None,
):
    """
    Build a compact state-level summary returning one area-weighted aggregated row
    per tehsil for a single ``dataset`` (with optional ``district``, ``fields``, and ``years``).
    """
    parsed_sheets = parse_tehsil_data_filter([dataset_token])
    if not parsed_sheets or len(parsed_sheets) != 1:
        raise ValueError(
            "Pass a single tehsil dataset name for 'dataset' (not 'all')."
        )
    dataset_key = next(iter(parsed_sheets))

    requested_fields = parse_fields_filter(fields_raw)
    year_filter = parse_years_filter(years_raw)

    state_obj, district_obj = _resolve_state_and_district(state_name, district_name)
    state_slug = valid_gee_text(state_obj.state_name.lower())

    tehsils_qs = (
        TehsilSOI.objects.filter(district__state=state_obj)
        .select_related("district")
        .order_by("district__district_name", "tehsil_name")
    )
    if district_obj is not None:
        tehsils_qs = tehsils_qs.filter(district=district_obj)

    tehsils = list(tehsils_qs)
    raw_entries = []
    missing_tehsils = []
    all_available_fields = set()

    for tehsil_obj in tehsils:
        district_slug = valid_gee_text(tehsil_obj.district.district_name.lower())
        tehsil_slug = valid_gee_text(tehsil_obj.tehsil_name.lower())
        summary_tuple = _get_cached_tehsil_sheet_summary(
            state_slug, district_slug, tehsil_slug, dataset_key
        )
        if summary_tuple is None:
            missing_tehsils.append(
                {
                    "tehsil_id": tehsil_obj.id,
                    "tehsil": tehsil_obj.tehsil_name,
                    "district_id": tehsil_obj.district.id,
                    "district": tehsil_obj.district.district_name,
                }
            )
            continue

        s_obj, s_units, s_methods = summary_tuple
        for k in s_methods.keys():
            all_available_fields.add(str(k).lower())
        raw_entries.append((tehsil_obj, s_obj, s_units, s_methods))

    if requested_fields and raw_entries:
        valid_all = all_available_fields | {"time"}
        unknown = [f for f in requested_fields if f.lower() not in valid_all]
        if unknown:
            raise ValueError(
                "Unknown field(s): "
                + ", ".join(unknown)
                + ". Valid fields: "
                + ", ".join(sorted(all_available_fields))
                + "."
            )

    merged_units = {}
    merged_methods = {}
    tehsil_rows = []
    time_axes = []
    all_annual_have_time = True
    has_any_annual = False

    for tehsil_obj, s_obj, s_units, s_methods in raw_entries:
        filtered_obj, f_units, f_methods = _apply_summary_fields_and_years(
            s_obj, s_units, s_methods, requested_fields, year_filter
        )
        merged_units.update(f_units)
        merged_methods.update(f_methods)

        row_item = {
            "tehsil_id": tehsil_obj.id,
            "tehsil": tehsil_obj.tehsil_name,
            "district_id": tehsil_obj.district.id,
            "district": tehsil_obj.district.district_name,
            **filtered_obj,
        }
        if isinstance(row_item.get("annual"), dict):
            has_any_annual = True
            t_arr = row_item["annual"].get("time")
            if isinstance(t_arr, list) and t_arr:
                time_axes.append(tuple(t_arr))
            else:
                all_annual_have_time = False
        tehsil_rows.append(row_item)

    shared_time = None
    if has_any_annual and all_annual_have_time and len(set(time_axes)) == 1:
        shared_time = list(time_axes[0])
        for row_item in tehsil_rows:
            if isinstance(row_item.get("annual"), dict):
                row_item["annual"] = {
                    k: v for k, v in row_item["annual"].items() if k != "time"
                }

    out = {
        "state": state_obj.state_name,
        "state_id": state_obj.id,
        "district_filter": district_obj.district_name if district_obj else None,
        "dataset": dataset_key,
        "tehsil_count": len(tehsils),
        "tehsils_with_data": len(tehsil_rows),
        "tehsils_missing_data": len(missing_tehsils),
        "units": merged_units,
        "aggregation_methods": merged_methods,
        "tehsils": tehsil_rows,
        "missing_tehsils": missing_tehsils,
        "notes": [_OVERLAP_NOTE],
        "summary_field_hints": dict(STATE_SUMMARY_FIELD_HINTS),
    }
    if shared_time is not None:
        out["time"] = shared_time
    field_metadata = tehsil_field_metadata_for_sheet(dataset_key, merged_units.keys())
    if field_metadata:
        out["field_metadata"] = field_metadata
    return out
