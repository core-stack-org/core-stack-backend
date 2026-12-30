"""
What GET /aois/<uid>/data/ and /timeseries/ answer.

The worker leaves each dataset's rows in data/<dataset>.json when its step ends
(aoi/steps/rows.py). Here they are shaped and filtered by the code behind
get_tehsil_data and get_mws_data, so the AOI's answers read like theirs:
same dataset names, field names, units and parameters, with aoi_data and
aoi_units where those have tehsil_data and tehsil_units. There are no
watersheds in it: every row is the AOI's (or a feature's inside it).
"""

import json

from public_api.dataset_filters import (
    canonical_tehsil_data_token,
    compact_tehsil_payload,
    filter_tehsil_fields,
    filter_tehsil_years,
)
from utilities.openmeteo_format import tehsil_structure_from_dict

from aoi import registry
from aoi.models import AoiStep
from aoi.steps.rows import BUILDERS, rows_path

TIMESERIES = "fortnight_hydrology"
SERIES_UNITS = {"precipitation": "mm", "et": "mm", "runoff": "mm", "delta_g": "mm", "g": "mm"}
# As get_tehsil_data: no mine is a zero, not missing data.
ZERO_ROWS = {"mining": {"mining_count": 0}}


class NotGenerated(LookupError):
    """None of the datasets asked for has data; details says why."""

    def __init__(self, message, details):
        super().__init__(message)
        self.details = details


def names() -> list[str]:
    """The datasets /data/ can answer for, in this registry."""
    return [d for d in registry.aoi_layers() if d in BUILDERS and d != TIMESERIES]


def parse_datasets(raw_values) -> list[str] | None:
    """data=a,b or data=a&data=b, with get_tehsil_data's aliases; None for all."""
    tokens = [t.strip() for raw in raw_values or [] for t in str(raw).split(",") if t.strip()]
    wanted = list(dict.fromkeys(canonical_tehsil_data_token(t) for t in tokens))
    if not wanted or "all" in wanted:
        return None
    known = names()
    unknown = [d for d in wanted if d not in known]
    if unknown:
        hint = ""
        if TIMESERIES in unknown:
            hint += f" {TIMESERIES} is at /timeseries/."
        files = [d for d in unknown if d in registry.aoi_layers() and d != TIMESERIES]
        if files:
            hint += f" {', '.join(files)}: files only, at /layers/."
        raise ValueError(f"Unknown data filter value(s): {', '.join(unknown)}.{hint} "
                         f"Use data=all or one of: {', '.join(known)}")
    return wanted


def latest_steps(aoi) -> dict:
    """dataset -> its step in the newest run that has it."""
    steps = (AoiStep.objects.filter(run__aoi=aoi).order_by("run__created_at", "run_id")
             .only("dataset", "state", "message", "run_id"))
    return {step.dataset: step for step in steps}


def load(aoi, steps, datasets) -> dict:
    """{rows, units, pending, missing, messages} of the datasets, by their latest steps."""
    found = {"rows": {}, "units": {}, "pending": [], "missing": [], "messages": {}}
    for dataset in datasets:
        step = steps.get(dataset)
        if step is None:
            found["missing"].append(dataset)
            found["messages"][dataset] = "Not computed for this AOI: ask for it with POST /refresh/"
            continue
        if step.message:
            found["messages"][dataset] = step.message
        if step.state in (AoiStep.State.PENDING, AoiStep.State.RUNNING):
            found["pending"].append(dataset)
        elif step.state == AoiStep.State.SKIPPED:  # computed, and nothing of it in the AOI
            zero = ZERO_ROWS.get(dataset)
            found["rows"][dataset] = [{"UID": aoi.uid, **zero}] if zero else []
        else:
            path = rows_path(aoi.folder, dataset)
            if step.state == AoiStep.State.SUCCESS and path.is_file():
                saved = json.loads(path.read_text())
                found["rows"][dataset] = saved["rows"]
                found["units"][dataset] = saved.get("units") or {}
            else:
                found["missing"].append(dataset)
    return found


def _renamed(payload: dict) -> dict:
    return {k.replace("tehsil_", "aoi_", 1): v for k, v in payload.items()}


def data_payload(aoi, datasets=None, fields=None, years=None, compact=False) -> dict:
    """The answer of /data/. Raises ValueError for an unknown field, and
    NotGenerated when nothing asked for has data and nothing is on its way."""
    steps = latest_steps(aoi)
    found = load(aoi, steps, datasets if datasets is not None else [d for d in names() if d in steps])
    if not found["rows"] and not found["pending"]:
        what = f": {', '.join(found['missing'])}" if found["missing"] else ""
        raise NotGenerated(f"Dataset not generated for this AOI{what}.", {
            "code": "DATA_NOT_GENERATED",
            "missing_datasets": found["missing"],
            "available_datasets": sorted(load(aoi, steps, names())["rows"]),
            "dataset_messages": found["messages"],
        })
    payload = tehsil_structure_from_dict(found["rows"])
    for dataset, units in found["units"].items():
        payload["tehsil_units"].setdefault(dataset, {}).update(units)
        for row in payload["tehsil_data"].get(dataset, []):
            if "annual_units" in row:
                row["annual_units"].update({k: v for k, v in units.items() if k.split(".")[0] in row["annual"]})
    if fields:
        payload = filter_tehsil_fields(payload, fields)
    if years:
        payload = filter_tehsil_years(payload, years)
    if compact:
        payload = compact_tehsil_payload(payload)
    payload = {"aoi_uid": aoi.uid, **_renamed(payload)}
    for key, value in (("missing_datasets", found["missing"]), ("pending_datasets", found["pending"]),
                       ("dataset_messages", found["messages"])):
        if value:
            payload[key] = value
    return payload


def timeseries_payload(aoi, fields=None) -> dict:
    """The answer of /timeseries/: get_mws_data's shape, with delta_g and g."""
    if fields:
        fields = [f.lower() for f in fields]
        unknown = [f for f in fields if f not in SERIES_UNITS and f != "time"]
        if unknown:
            raise ValueError(f"Unknown field(s): {', '.join(unknown)}. Valid fields: {', '.join(SERIES_UNITS)}.")
    found = load(aoi, latest_steps(aoi), [TIMESERIES])
    rows = found["rows"].get(TIMESERIES) or []
    if not rows and not found["pending"]:
        raise NotGenerated("No fortnightly hydrology for this AOI.", {
            "code": "DATA_NOT_GENERATED", "missing_datasets": [TIMESERIES], "dataset_messages": found["messages"]})
    kept = [f for f in SERIES_UNITS if not fields or f in fields]
    payload = {
        "metadata": {"aoi_uid": aoi.uid},
        "fortnight": {"time": [r["date"] for r in rows], **{f: [r[f] for r in rows] for f in kept}},
        "fortnight_units": {"time": "iso8601", "time_step": "14_days", **{f: SERIES_UNITS[f] for f in kept}},
    }
    if found["pending"]:
        payload["pending_datasets"] = found["pending"]
    if found["messages"]:
        payload["dataset_messages"] = found["messages"]
    return payload
