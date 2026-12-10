"""Query filters for public APIs (active locations and tehsil datasets)."""

import re

from stats_generator.sheet_names import TEHSIL_SHEET_SPECS
from utilities.openmeteo_format import tehsil_field_metadata_for_sheets

MWS_FORTNIGHT_METRIC_FIELDS = ("et", "runoff", "precipitation")
MWS_IDENTIFIER_KEYS = ("mws_id", "uid")


def _canonical_sheet_name(key):
    """Match ``utilities.openmeteo_format._normalize_key_name`` for tehsil sheets."""
    k = str(key).strip().lower().replace(" ", "_")
    k = k.replace("block", "tehsil")
    k = k.replace("afforestation", "tree_cover_increase")
    k = k.replace("deforestation", "tree_cover_decrease")
    if k == "deltag" or k.startswith("deltag_"):
        k = k.replace("deltag", "delta_g", 1)
    return k


# Canonical tehsil Excel / JSON sheet keys people can pass to ``data=``.
# Derived from ``stats_generator.sheet_names.TEHSIL_SHEET_SPECS`` so the
# pipeline and API filter share one source of truth and cannot drift.
# ``all`` returns every sheet present for that tehsil (default when omitted).
TEHSIL_DATA_TYPE_DOCS = [
    ("all", "Every dataset available for this tehsil (default if ``data`` is omitted)"),
    *[(api_key, description) for _, api_key, description in TEHSIL_SHEET_SPECS],
]

# Extra aliases after ``_normalize_key_name`` (Excel sheet names or legacy aliases).
TEHSIL_DATA_ALIASES = {
    "change_detection_afforestation": "change_detection_tree_cover_increase",
    "change_detection_deforestation": "change_detection_tree_cover_decrease",
    "drought": "croppingdrought_kharif",
    "ndvi_shrub": "ndvi",
}

TEHSIL_DATA_TYPE_VALUES = ["all"] + [item[0] for item in TEHSIL_DATA_TYPE_DOCS if item[0] != "all"]

# Additional non-sheet public API datasets tracked in list_tehsils / get_dataset_coverage.
EXTRA_COVERAGE_DATASET_SPECS = (
    ("kyl_indicators", "Know Your Landscape (KYL) single-row MWS indicator table"),
    ("waterbodies", "Remote-sensed surface waterbodies and ZOI data"),
    ("fortnight_hydrology", "Fortnightly MWS hydrology time series (ET, runoff, precipitation)"),
    ("mws_geometries", "Micro-watershed boundary polygons"),
    ("village_geometries", "Village / panchayat boundary polygons"),
    ("generated_layers", "Published GeoServer or servable local geospatial layers"),
)

EXTRA_COVERAGE_DATASET_KEYS = tuple(key for key, _ in EXTRA_COVERAGE_DATASET_SPECS)

# Canonical ordered list of all dataset flags returned by list_tehsils / accepted by get_dataset_coverage.
COVERAGE_DATASET_KEYS = tuple(
    [item[0] for item in TEHSIL_DATA_TYPE_DOCS if item[0] != "all"]
    + list(EXTRA_COVERAGE_DATASET_KEYS)
)

COVERAGE_DATASET_ALIASES = {
    **TEHSIL_DATA_ALIASES,
    "kyl": "kyl_indicators",
    "mws_kyl_indicators": "kyl_indicators",
    "mws_data": "fortnight_hydrology",
    "hydrology_fortnight": "fortnight_hydrology",
    "waterbody": "waterbodies",
    "layers": "generated_layers",
}


def canonical_coverage_dataset_token(token):
    normalized = _canonical_sheet_name(token)
    if normalized in COVERAGE_DATASET_ALIASES:
        return COVERAGE_DATASET_ALIASES[normalized]
    return normalized


def parse_coverage_dataset_filter(raw_values, *, required=False):
    """
    Parse one or more coverage dataset keys (comma-separated or repeated).
    Returns None when omitted and ``required=False``; raises ValueError on unknown keys.
    """
    tokens = []
    for raw in raw_values or []:
        if raw is None:
            continue
        for part in str(raw).split(","):
            part = part.strip()
            if part:
                tokens.append(part)
    if not tokens:
        if required:
            raise ValueError(
                "'dataset' parameter is required. Valid values: "
                + ", ".join(COVERAGE_DATASET_KEYS)
            )
        return None
    allowed = set(COVERAGE_DATASET_KEYS)
    canonical = []
    unknown = []
    seen = set()
    for token in tokens:
        canon = canonical_coverage_dataset_token(token)
        if canon not in allowed:
            unknown.append(token)
        elif canon not in seen:
            seen.add(canon)
            canonical.append(canon)
    if unknown:
        raise ValueError(
            "Unknown dataset value(s): "
            + ", ".join(sorted(set(unknown)))
            + ". Valid values: "
            + ", ".join(COVERAGE_DATASET_KEYS)
        )
    return canonical


def tehsil_data_type_help_markdown():
    lines = [
        "Pass ``data=all`` (or omit ``data``) for every sheet. Pass one or more sheet names to filter.",
        "Multiple values: ``data=croppingdrought_kharif,stream_order`` or ``data=croppingdrought_kharif&data=stream_order``.",
        "",
        "| ``data`` value | What you get |",
        "| --- | --- |",
    ]
    for value, meaning in TEHSIL_DATA_TYPE_DOCS:
        lines.append(f"| ``{value}`` | {meaning} |")
    lines.append("")
    lines.append(
        "Aliases such as ``drought`` (→ ``croppingdrought_kharif``), ``ndvi_shrub`` (→ ``ndvi``), "
        "``Canopy_height``, ``change_detection_afforestation``, and ``surfaceWaterBodies_annual`` "
        "are accepted and mapped to the canonical sheet names above."
    )
    return "\n".join(lines)


def _place_key(value):
    if value is None:
        return ""
    text = str(value).strip().lower()
    text = re.sub(r"[&\-()]", " ", text)
    text = re.sub(r"[_\s]+", " ", text)
    return text.strip()


def _place_matches(label, query):
    if not query:
        return True
    return _place_key(label) == _place_key(query)


def filter_active_locations(locations, state=None, district=None, block=None):
    """Narrow the state → district → block tree. All filters are optional."""
    if not isinstance(locations, list):
        locations = [locations] if locations else []

    filtered_states = []
    for state_item in locations:
        if not isinstance(state_item, dict):
            continue
        if not _place_matches(state_item.get("label"), state):
            continue
        districts = state_item.get("district") or []
        filtered_districts = []
        for dist in districts:
            if not isinstance(dist, dict):
                continue
            if not _place_matches(dist.get("label"), district):
                continue
            blocks = dist.get("blocks") or []
            if block:
                blocks = [
                    item
                    for item in blocks
                    if isinstance(item, dict) and _place_matches(item.get("label"), block)
                ]
                if not blocks:
                    continue
            filtered_districts.append({**dist, "blocks": blocks})
        if district or block:
            if not filtered_districts:
                continue
            filtered_states.append({**state_item, "district": filtered_districts})
        else:
            filtered_states.append({**state_item, "district": districts})
    return filtered_states


def canonical_tehsil_data_token(token):
    normalized = _canonical_sheet_name(token)
    if normalized == "all":
        return "all"
    return TEHSIL_DATA_ALIASES.get(normalized, normalized)


def allowed_tehsil_data_tokens():
    allowed = {"all"}
    allowed.update(TEHSIL_DATA_TYPE_VALUES)
    allowed.update(TEHSIL_DATA_ALIASES.keys())
    allowed.update(TEHSIL_DATA_ALIASES.values())
    return allowed


def parse_tehsil_data_filter(raw_values):
    """
    Return None for ``all`` / omitted (keep every sheet).
    Return a set of canonical tokens otherwise.
    Raise ValueError for unknown names.
    """
    tokens = []
    for raw in raw_values or []:
        if raw is None:
            continue
        for part in str(raw).split(","):
            part = part.strip()
            if part:
                tokens.append(part)
    if not tokens:
        return None
    canonical = [canonical_tehsil_data_token(token) for token in tokens]
    if any(item == "all" for item in canonical):
        return None
    allowed = allowed_tehsil_data_tokens()
    unknown = [
        token
        for token, canon in zip(tokens, canonical)
        if canon not in allowed
    ]
    if unknown:
        raise ValueError(
            "Unknown data filter value(s): "
            + ", ".join(sorted(set(unknown)))
            + ". Use data=all or one of: "
            + ", ".join(TEHSIL_DATA_TYPE_VALUES)
        )
    return set(canonical)


def filter_tehsil_payload(payload, requested_tokens):
    """Keep only requested sheet keys in ``tehsil_data`` / ``tehsil_units``."""
    if not requested_tokens:
        return payload
    if not isinstance(payload, dict):
        return payload
    tehsil_data = payload.get("tehsil_data") or {}
    tehsil_units = payload.get("tehsil_units") or {}
    wanted = {canonical_tehsil_data_token(token) for token in requested_tokens}
    filtered_data = {}
    filtered_units = {}
    for key, rows in tehsil_data.items():
        if canonical_tehsil_data_token(key) in wanted:
            filtered_data[key] = rows
            if key in tehsil_units:
                filtered_units[key] = tehsil_units[key]
    out = {
        **payload,
        "tehsil_data": filtered_data,
        "tehsil_units": filtered_units,
    }
    if "tehsil_field_metadata" in out:
        filtered_meta = tehsil_field_metadata_for_sheets(filtered_units)
        if filtered_meta:
            out["tehsil_field_metadata"] = filtered_meta
        else:
            out.pop("tehsil_field_metadata", None)
    return out


def parse_fields_filter(raw_values):
    """Parse ``fields=a,b`` / ``fields=a&fields=b`` into a deduplicated list, or None."""
    fields = []
    seen = set()
    for raw in raw_values or []:
        if raw is None:
            continue
        for part in str(raw).split(","):
            token = part.strip()
            if token and token.lower() not in seen:
                seen.add(token.lower())
                fields.append(token)
    return fields or None


def validate_mws_fortnight_fields(requested_fields):
    """Validate ``fields=`` tokens for v2 ``get_mws_data`` (fortnight time series)."""
    if not requested_fields:
        return None
    valid_metrics = set(MWS_FORTNIGHT_METRIC_FIELDS)
    valid_all = valid_metrics | {"time", "mws_id"}
    unknown = [f for f in requested_fields if f.lower() not in valid_all]
    if unknown:
        raise ValueError(
            "Unknown field(s): "
            + ", ".join(unknown)
            + ". Valid fields: "
            + ", ".join(MWS_FORTNIGHT_METRIC_FIELDS)
            + "."
        )
    return [f.lower() for f in requested_fields]


def filter_mws_fortnight_payload(payload, requested_fields):
    """Keep ``metadata.mws_id``, ``fortnight.time``, and only requested metric series."""
    if not requested_fields or not isinstance(payload, dict):
        return payload
    normalized = validate_mws_fortnight_fields(requested_fields)
    fortnight = payload.get("fortnight") or {}
    fortnight_units = payload.get("fortnight_units") or {}

    selected_metrics = [
        key for key in MWS_FORTNIGHT_METRIC_FIELDS if key in normalized and key in fortnight
    ]
    filtered_fortnight = {}
    if "time" in fortnight:
        filtered_fortnight["time"] = fortnight["time"]
    for metric in selected_metrics:
        filtered_fortnight[metric] = fortnight[metric]

    filtered_units = {}
    for always_key in ("time", "time_step"):
        if always_key in fortnight_units:
            filtered_units[always_key] = fortnight_units[always_key]
    for metric in selected_metrics:
        if metric in fortnight_units:
            filtered_units[metric] = fortnight_units[metric]

    return {
        **payload,
        "fortnight": filtered_fortnight,
        "fortnight_units": filtered_units,
    }


def filter_mws_v1_timeseries_payload(payload, requested_fields):
    """Filter v1 ``get_mws_data`` time_series rows, always keeping ``mws_id`` and ``date``."""
    if not requested_fields or not isinstance(payload, dict):
        return payload
    rows = payload.get("time_series")
    if not isinstance(rows, list) or not rows:
        return payload
    available_keys = []
    seen = set()
    for row in rows:
        if isinstance(row, dict):
            for k in row.keys():
                if k.lower() not in seen:
                    seen.add(k.lower())
                    available_keys.append(k)
    lower_to_key = {k.lower(): k for k in available_keys}
    valid_all = set(lower_to_key.keys()) | {"mws_id"}
    unknown = [f for f in requested_fields if f.lower() not in valid_all]
    if unknown:
        valid_display = sorted(k for k in available_keys if k.lower() != "date")
        raise ValueError(
            "Unknown field(s): "
            + ", ".join(unknown)
            + ". Valid fields: "
            + ", ".join(valid_display)
            + "."
        )
    keep_keys = set()
    if "date" in lower_to_key:
        keep_keys.add(lower_to_key["date"])
    for f in requested_fields:
        if f.lower() in lower_to_key:
            keep_keys.add(lower_to_key[f.lower()])
    filtered_rows = [
        {k: v for k, v in row.items() if k in keep_keys}
        if isinstance(row, dict)
        else row
        for row in rows
    ]
    return {**payload, "time_series": filtered_rows}


def _filter_indicator_rows(rows, requested_fields):
    """Validate and filter a list of indicator dicts, preserving identifier keys."""
    available_keys = []
    seen = set()
    for row in rows:
        if isinstance(row, dict):
            for k in row.keys():
                if k.lower() not in seen:
                    seen.add(k.lower())
                    available_keys.append(k)
    lower_to_key = {k.lower(): k for k in available_keys}
    id_keys_present = [
        k for k in available_keys if k.lower() in MWS_IDENTIFIER_KEYS
    ]
    # Allow passing either mws_id or uid when an identifier column is present.
    extra_valid = set(MWS_IDENTIFIER_KEYS) if id_keys_present else set()
    unknown = [
        f
        for f in requested_fields
        if f.lower() not in lower_to_key and f.lower() not in extra_valid
    ]
    if unknown:
        raise ValueError(
            "Unknown field(s): "
            + ", ".join(unknown)
            + ". Valid fields: "
            + ", ".join(sorted(available_keys))
            + "."
        )
    keep_keys = set(id_keys_present)
    for f in requested_fields:
        if f.lower() in lower_to_key:
            keep_keys.add(lower_to_key[f.lower()])
    filtered_rows = [
        {k: v for k, v in row.items() if k in keep_keys}
        if isinstance(row, dict)
        else row
        for row in rows
    ]
    return filtered_rows, keep_keys


def filter_kyl_indicator_payload(payload, requested_fields):
    """Keep identifier key(s) + requested fields in v2 ``get_mws_kyl_indicators``."""
    if not requested_fields or not isinstance(payload, dict):
        return payload
    indicators = payload.get("indicators")
    indicator_units = payload.get("indicator_units") or {}
    if isinstance(indicators, dict):
        filtered_rows, keep_keys = _filter_indicator_rows(
            [indicators], requested_fields
        )
        filtered_indicators = filtered_rows[0]
    elif isinstance(indicators, list) and indicators:
        filtered_indicators, keep_keys = _filter_indicator_rows(
            indicators, requested_fields
        )
    else:
        return payload

    filtered_units = {
        k: v for k, v in indicator_units.items() if k in keep_keys
    }
    out = {
        **payload,
        "indicators": filtered_indicators,
        "indicator_units": filtered_units,
    }
    if "indicator_legends" in payload and isinstance(
        payload["indicator_legends"], dict
    ):
        out["indicator_legends"] = {
            k: v for k, v in payload["indicator_legends"].items() if k in keep_keys
        }
    return out


def filter_kyl_v1_rows(rows, requested_fields):
    """Keep identifier key(s) + requested fields in v1 ``get_mws_kyl_indicators``."""
    if not requested_fields or not isinstance(rows, list) or not rows:
        return rows
    filtered_rows, _ = _filter_indicator_rows(rows, requested_fields)
    return filtered_rows


_TEHSIL_ROW_ID_KEYS = ("uid", "mws_id", "vill_id", "village_id")
_YEAR_SINGLE_RE = re.compile(r"^\d{4}$")
_YEAR_RANGE_RE = re.compile(r"^(\d{4})-(\d{4})$")


def parse_years_filter(raw_values):
    """
    Parse ``years=`` query param for ``get_tehsil_data``.

    Accepts:
    - omitted -> ``None``
    - ``latest`` -> ``"latest"``
    - comma-separated 4-digit years and/or inclusive ranges
      (e.g. ``2022,2023,2024`` or ``2020-2024``) -> ``set[str]``
    """
    tokens = []
    for raw in raw_values or []:
        if raw is None:
            continue
        for part in str(raw).split(","):
            token = part.strip().lower()
            if token:
                tokens.append(token)
    if not tokens:
        return None
    if any(t == "latest" for t in tokens):
        if len(tokens) > 1:
            raise ValueError(
                "Use either years=latest or explicit years/ranges (e.g. years=2020-2024), not both."
            )
        return "latest"

    years = set()
    for token in tokens:
        if _YEAR_SINGLE_RE.match(token):
            yr = int(token)
            if not (1900 <= yr <= 2100):
                raise ValueError(f"Year out of range: '{token}'. Expected 1900-2100.")
            years.add(str(yr))
            continue
        m = _YEAR_RANGE_RE.match(token)
        if m:
            start, end = int(m.group(1)), int(m.group(2))
            if not (1900 <= start <= 2100 and 1900 <= end <= 2100) or start > end:
                raise ValueError(
                    f"Invalid year range: '{token}'. Expected YYYY-YYYY with start <= end."
                )
            for yr in range(start, end + 1):
                years.add(str(yr))
            continue
        raise ValueError(
            f"Invalid years filter value '{token}'. "
            "Use 4-digit years, inclusive ranges (e.g. 2020-2024), or 'latest'."
        )
    return years


def parse_mws_id_filter(raw_values):
    """Parse optional comma-separated ``mws_id=`` filter values."""
    ids = []
    seen = set()
    for raw in raw_values or []:
        if raw is None:
            continue
        for part in str(raw).split(","):
            token = part.strip()
            if not token:
                continue
            if not all(c.isdigit() or c == "_" for c in token):
                raise ValueError("MWS id can only contain numbers and underscores")
            if token not in seen:
                seen.add(token)
                ids.append(token)
    return ids or None


def _row_mws_uid(row):
    if not isinstance(row, dict):
        return None
    sources = [row.get("metadata"), row] if isinstance(row.get("metadata"), dict) else [row]
    for src in sources:
        for key in ("uid", "UID", "mws_id", "MWS_ID"):
            val = src.get(key)
            if val is not None:
                text = str(val).strip()
                if text:
                    return text
    return None


def filter_tehsil_mws_ids(payload, mws_ids):
    """Keep only rows matching the requested ``mws_ids`` across each sheet."""
    if not mws_ids or not isinstance(payload, dict):
        return payload
    wanted = {str(item).strip() for item in mws_ids}
    tehsil_data = payload.get("tehsil_data") or {}
    filtered_data = {}
    for sheet, rows in tehsil_data.items():
        if isinstance(rows, list):
            filtered_data[sheet] = [
                row for row in rows if _row_mws_uid(row) in wanted
            ]
        else:
            filtered_data[sheet] = rows
    return {**payload, "tehsil_data": filtered_data}


def filter_tehsil_years(payload, year_filter):
    """Slice ``annual.time`` and aligned annual arrays to the requested years."""
    if not year_filter or not isinstance(payload, dict):
        return payload
    tehsil_data = payload.get("tehsil_data") or {}
    filtered_data = {}
    for sheet, rows in tehsil_data.items():
        if not isinstance(rows, list):
            filtered_data[sheet] = rows
            continue
        out_rows = []
        for row in rows:
            if not isinstance(row, dict) or not isinstance(row.get("annual"), dict):
                out_rows.append(row)
                continue
            annual = row["annual"]
            time_arr = annual.get("time")
            if not isinstance(time_arr, list) or not time_arr:
                out_rows.append(row)
                continue
            orig_len = len(time_arr)
            if year_filter == "latest":
                keep_indices = [orig_len - 1]
            else:
                keep_indices = [
                    idx
                    for idx, tval in enumerate(time_arr)
                    if str(tval).strip() in year_filter
                    or str(tval).strip()[:4] in year_filter
                ]
            new_annual = {}
            for key, val in annual.items():
                if isinstance(val, list) and len(val) == orig_len:
                    new_annual[key] = [val[idx] for idx in keep_indices]
                else:
                    new_annual[key] = val
            out_rows.append({**row, "annual": new_annual})
        filtered_data[sheet] = out_rows
    return {**payload, "tehsil_data": filtered_data}


def _collect_tehsil_available_fields(tehsil_data):
    available = set()
    for rows in (tehsil_data or {}).values():
        if not isinstance(rows, list):
            continue
        for row in rows:
            if not isinstance(row, dict):
                continue
            if isinstance(row.get("annual"), dict) or isinstance(row.get("metadata"), dict):
                for key in (row.get("annual") or {}).keys():
                    if str(key).lower() != "time":
                        available.add(str(key).lower())
                for key in (row.get("metadata") or {}).keys():
                    available.add(str(key).lower())
            else:
                for key in row.keys():
                    available.add(str(key).lower())
    return available


def filter_tehsil_fields(payload, requested_fields):
    """
    Keep only requested fields/series in ``get_tehsil_data`` v2 payload.

    Always preserves identifier keys (``uid`` / ``mws_id`` / ``vill_id``) and
    ``annual.time``, and trims ``tehsil_units`` / per-row unit dicts to match.
    """
    if not requested_fields or not isinstance(payload, dict):
        return payload
    tehsil_data = payload.get("tehsil_data") or {}
    tehsil_units = payload.get("tehsil_units") or {}

    available_fields = _collect_tehsil_available_fields(tehsil_data)
    requested_lower = [f.lower() for f in requested_fields]
    valid_all = available_fields | {"time"} | set(_TEHSIL_ROW_ID_KEYS)
    unknown = [f for f in requested_fields if f.lower() not in valid_all]
    if unknown:
        raise ValueError(
            "Unknown field(s): "
            + ", ".join(unknown)
            + ". Valid fields: "
            + ", ".join(sorted(available_fields))
            + "."
        )

    keep_lower = set(requested_lower) | set(_TEHSIL_ROW_ID_KEYS)
    filtered_data = {}
    filtered_units = {}

    for sheet, rows in tehsil_data.items():
        if not isinstance(rows, list):
            filtered_data[sheet] = rows
            if sheet in tehsil_units:
                filtered_units[sheet] = tehsil_units[sheet]
            continue

        out_rows = []
        kept_sheet_keys = set()
        for row in rows:
            if not isinstance(row, dict):
                out_rows.append(row)
                continue
            if isinstance(row.get("annual"), dict) or isinstance(row.get("metadata"), dict):
                new_row = {}
                if isinstance(row.get("metadata"), dict):
                    new_meta = {
                        k: v
                        for k, v in row["metadata"].items()
                        if str(k).lower() in keep_lower
                    }
                    new_row["metadata"] = new_meta
                    kept_sheet_keys.update(new_meta.keys())
                if isinstance(row.get("metadata_units"), dict):
                    new_row["metadata_units"] = {
                        k: v
                        for k, v in row["metadata_units"].items()
                        if k in new_row.get("metadata", {})
                    }
                if isinstance(row.get("annual"), dict):
                    new_annual = {
                        k: v
                        for k, v in row["annual"].items()
                        if str(k).lower() == "time" or str(k).lower() in keep_lower
                    }
                    new_row["annual"] = new_annual
                    kept_sheet_keys.update(new_annual.keys())
                if isinstance(row.get("annual_units"), dict):
                    new_row["annual_units"] = {
                        k: v
                        for k, v in row["annual_units"].items()
                        if k in new_row.get("annual", {})
                    }
                out_rows.append(new_row)
            else:
                new_row = {
                    k: v for k, v in row.items() if str(k).lower() in keep_lower
                }
                kept_sheet_keys.update(new_row.keys())
                out_rows.append(new_row)

        filtered_data[sheet] = out_rows
        if sheet in tehsil_units and isinstance(tehsil_units[sheet], dict):
            kept_lower_sheet = {str(k).lower() for k in kept_sheet_keys}
            filtered_units[sheet] = {
                k: v
                for k, v in tehsil_units[sheet].items()
                if str(k).lower() in kept_lower_sheet
                or str(k).split(".", 1)[0].lower() in kept_lower_sheet
            }

    out = {
        **payload,
        "tehsil_data": filtered_data,
        "tehsil_units": filtered_units,
    }
    if "tehsil_field_metadata" in out:
        filtered_meta = tehsil_field_metadata_for_sheets(filtered_units)
        if filtered_meta:
            out["tehsil_field_metadata"] = filtered_meta
        else:
            out.pop("tehsil_field_metadata", None)
    return out


def compact_tehsil_payload(payload):
    """
    Deduplicate repeated per-row metadata in ``get_tehsil_data`` v2 responses:

    - Removes ``annual_units`` and ``metadata_units`` from individual rows
      (already present once in top-level ``tehsil_units[sheet]``).
    - When every annual row in a sheet shares the same ``annual.time`` list,
      hoists it once into top-level ``tehsil_time[sheet]`` and removes ``time``
      from individual rows.
    """
    if not isinstance(payload, dict):
        return payload
    tehsil_data = payload.get("tehsil_data") or {}
    compact_data = {}
    tehsil_time = {}

    for sheet, rows in tehsil_data.items():
        if not isinstance(rows, list):
            compact_data[sheet] = rows
            continue

        annual_times = []
        all_have_time = True
        has_any_annual = False
        for row in rows:
            if isinstance(row, dict) and isinstance(row.get("annual"), dict):
                has_any_annual = True
                tval = row["annual"].get("time")
                if isinstance(tval, list) and tval:
                    annual_times.append(tuple(tval))
                else:
                    all_have_time = False

        hoist_time = (
            has_any_annual and all_have_time and len(set(annual_times)) == 1
        )
        if hoist_time:
            tehsil_time[sheet] = list(annual_times[0])

        out_rows = []
        for row in rows:
            if not isinstance(row, dict):
                out_rows.append(row)
                continue
            if "annual" in row or "metadata" in row:
                new_row = {
                    k: v
                    for k, v in row.items()
                    if k not in ("annual_units", "metadata_units")
                }
                if hoist_time and isinstance(new_row.get("annual"), dict):
                    new_row["annual"] = {
                        k: v for k, v in new_row["annual"].items() if k != "time"
                    }
                out_rows.append(new_row)
            else:
                out_rows.append(row)
        compact_data[sheet] = out_rows

    out = {**payload, "tehsil_data": compact_data}
    if tehsil_time:
        out["tehsil_time"] = tehsil_time
    return out


def parse_pagination_params(limit_raw=None, offset_raw=None):
    """
    Parse optional ``limit`` and ``offset`` query parameters.

    Returns ``(limit, offset)`` where ``limit`` is an int >= 1 (or None) and
    ``offset`` is an int >= 0 (or None when neither param is provided).
    """
    has_limit = limit_raw is not None and str(limit_raw).strip() != ""
    has_offset = offset_raw is not None and str(offset_raw).strip() != ""
    if not has_limit and not has_offset:
        return None, None

    limit = None
    if has_limit:
        try:
            limit = int(str(limit_raw).strip())
        except (TypeError, ValueError):
            raise ValueError("'limit' must be a positive integer.")
        if limit < 1:
            raise ValueError("'limit' must be a positive integer (>= 1).")

    offset = 0
    if has_offset:
        try:
            offset = int(str(offset_raw).strip())
        except (TypeError, ValueError):
            raise ValueError("'offset' must be a non-negative integer.")
        if offset < 0:
            raise ValueError("'offset' must be a non-negative integer (>= 0).")

    return limit, offset


def paginate_tehsil_payload(payload, limit=None, offset=None):
    """
    Slice every list sheet in ``tehsil_data`` in lockstep using ``offset`` and
    ``limit``, preserving every requested dataset key and attaching explicit
    ``pagination`` metadata.
    """
    if (limit is None and offset is None) or not isinstance(payload, dict):
        return payload

    start = offset or 0
    end = (start + limit) if limit is not None else None
    tehsil_data = payload.get("tehsil_data") or {}
    paged_data = {}
    per_dataset = {}
    max_total = 0
    max_returned = 0
    any_has_more = False

    for sheet, rows in tehsil_data.items():
        if isinstance(rows, list):
            total = len(rows)
            sliced = rows[start:end]
            returned = len(sliced)
            has_more = (start + returned) < total
            paged_data[sheet] = sliced
            per_dataset[sheet] = {
                "total_count": total,
                "returned_count": returned,
                "has_more": has_more,
            }
            if total > max_total:
                max_total = total
            if returned > max_returned:
                max_returned = returned
            if has_more:
                any_has_more = True
        else:
            paged_data[sheet] = rows

    pagination = {
        "offset": start,
        "limit": limit,
        "total_count": max_total,
        "returned_count": max_returned,
        "has_more": any_has_more,
        "next_offset": (start + limit) if (limit is not None and any_has_more) else None,
        "per_dataset": per_dataset,
    }
    return {**payload, "tehsil_data": paged_data, "pagination": pagination}
