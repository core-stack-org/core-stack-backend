"""Records of what made each runoff year, hydrology base layer and tehsil hydrology layer.

Runoff, the pan-India hydrology base layers and the tehsil hydrology layers are made in separate
steps. Each step writes a small JSON record next to its output, last and only when it succeeded,
and the next step reads it before using that output:

* runoff year (base_layers/hydrology/runoff/<Y>_<Y+1>/runoff_record.json): the runoff method
  version, the LULC, slope and soil rasters and the rainfall it used, including the lead-in (the
  rain of the 5 days before the year, for the antecedent moisture of July 1-5). Hydrology refuses
  runoff without a record (made before records existed, i.e. the LULC v3-era runoff, or a run
  that did not finish), runoff whose record does not match the current inputs, and runoff made
  before the lead-in (no runoff on July 1-5; it has to be made again).
* base layer (hydrology_<period>_<Y>_<Y+1>_record.json): the hydrology algorithm version and the
  runoff records it was built from. An out-of-date base layer is rebuilt; the tehsil API refuses
  base layers without a current record.
* tehsil layer (<layer name>_record.json): the algorithm version and the base layer records it
  was cut from. An up-to-date tehsil layer is not rebuilt unless overwrite is asked.

A record travels with its output when the folder is copied (e.g. to production).
"""

import datetime as dt
import hashlib
import json
import logging
import os
from pathlib import Path

from computing.config_loader import (
    LULC_BASE_DIR,
    LULC_VERSION,
    PROJECT_ROOT,
    RUNOFF_SLOPE_RASTER_PATH,
    SOIL_RASTER_PATH,
)

# Bump when the runoff method changes; hydrology refuses runoff made by another version.
# local-runoff-2.0 (Nov 2026): slope gradient from SRTM (was the landform raster), Mishra et al.
# (2005) eq. 7 denominator P - Ia + M + S (was P + Ia + M + S), soil without a group -> D,
# IndiaSAT LULC v4 with plantation -> trees.
# local-runoff-3.0 (Nov 2026): standard SCS-CN Q = (P - Ia)^2 / (P - Ia + S) with the AMC I-III
# switching only; the Mishra-Singh M term is dropped (it counted the antecedent rain twice).
RUNOFF_METHOD_VERSION = "local-runoff-3.0"
RUNOFF_RECORD_NAME = "runoff_record.json"
# The rain of the days before the run that set the antecedent moisture of its first 5 days
# (December 2026; a fix, not a new method: the method version stays). A record without it is of
# a run made before, with no runoff on July 1-5.
LEAD_IN_KEY = "lead_in"
LULC_MANIFEST_NAME = "temporal_correction_manifest.json"
# Every request and task that found its work already done, one line each (kept with the other
# pipeline logs in <repo>/logs, which outlives the containers).
ALREADY_DONE_LOG = PROJECT_ROOT / "logs" / "already_done.log"
ALREADY_DONE = "already_done"


class StaleInputError(ValueError):
    """An input was made by an older or a different run; the message says what to rerun."""


def _already_done_logger():
    logger = logging.getLogger("core_stack.already_done")
    if not getattr(logger, "_already_done_ready", False):
        formatter = logging.Formatter("%(asctime)s %(levelname)s %(message)s", "%Y-%m-%d %H:%M:%S")
        try:
            ALREADY_DONE_LOG.parent.mkdir(parents=True, exist_ok=True)
            file_handler = logging.FileHandler(ALREADY_DONE_LOG)
            file_handler.setFormatter(formatter)
            logger.addHandler(file_handler)
        except OSError:  # a read-only checkout: the console line below still goes out
            pass
        console = logging.StreamHandler()
        console.setFormatter(formatter)
        logger.addHandler(console)
        logger.setLevel(logging.INFO)
        logger.propagate = False
        logger._already_done_ready = True
    return logger


def broker_visibility_timeout():
    """Seconds Redis waits before handing an unacknowledged task out again (None outside Django)."""
    try:
        from django.conf import settings

        return getattr(settings, "CELERY_BROKER_TRANSPORT_OPTIONS", {}).get("visibility_timeout")
    except Exception:
        return None


def log_already_done(*, what, key, record_path, created=None, source, task_id=None,
                     redelivered=None):
    """Say, in logs/already_done.log and on the console, that `what` for `key` was found already
    done and was not run again. source is "api" (the request was answered without queueing) or
    "celery" (a queued task stopped at once); for a task, also whether the broker had delivered it
    before, which is the sign of a visibility timeout shorter than the task."""
    message = (
        f"ALREADY DONE | {what} {key} | source={source}"
        + (f" task={task_id} redelivered={bool(redelivered)}" if source == "celery" else "")
        + f" | record={record_path} made {created} | not run again; pass overwrite=true to make it again"
    )
    if source == "celery":
        message += (
            f" | broker visibility_timeout={broker_visibility_timeout()} s: a task handed out again"
            " while it ran (redelivered=True, or one request seen twice) took longer than that"
        )
    _already_done_logger().warning(message)
    return message


def year_key(year):
    return f"{year}_{year + 1}"


def lulc_path_for_year(year, lulc_dir=None, lulc_version=None):
    lulc_dir = Path(lulc_dir) if lulc_dir else LULC_BASE_DIR
    return lulc_dir / f"lulc_{lulc_version or LULC_VERSION}_{year}_{year + 1}.tif"


def file_identity(path):
    """Name and size: survives copying to another machine, changes when the file is remade."""
    path = Path(path)
    return {"file": path.name, "size": path.stat().st_size}


def lulc_identity(path, year, lulc_version=None):
    """LULC version, name and size, plus status (final/provisional) and write time when the
    temporal-correction manifest next to the file lists it."""
    path = Path(path)
    identity = {"version": lulc_version or LULC_VERSION, **file_identity(path)}
    try:
        manifest = json.loads((path.parent / LULC_MANIFEST_NAME).read_text())
    except (OSError, ValueError):
        manifest = {}
    entry = manifest.get("years", {}).get(str(year), {})
    if entry.get("file") == path.name:
        identity["status"] = entry.get("status")
        identity["written"] = entry.get("written")
    return identity


def record_path_for(output_path):
    """The record next to an output file: <stem>_record.json."""
    output_path = Path(output_path)
    return output_path.with_name(f"{output_path.stem}_record.json")


def runoff_record_path(year_dir):
    return Path(year_dir) / RUNOFF_RECORD_NAME


def read_record(path):
    try:
        record = json.loads(Path(path).read_text())
    except (OSError, ValueError):
        return None
    return record if isinstance(record, dict) else None


def write_record(path, record):
    """Write atomically, so a reader never sees half a record."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f"{path.name}.{os.getpid()}.tmp")
    temporary.write_text(json.dumps(record, indent=2, sort_keys=True) + "\n")
    temporary.replace(path)
    return path


def remove_record(path):
    Path(path).unlink(missing_ok=True)


def digest(record):
    """Short fingerprint of a record; changes whenever the record does (e.g. a rerun)."""
    text = json.dumps(record, sort_keys=True)
    return hashlib.sha1(text.encode()).hexdigest()[:16]


def _now():
    return dt.datetime.now().isoformat(timespec="seconds")


# ---------------------------------------------------------------------------------------- runoff


def runoff_record(*, year, start_date, end_date, lulc_path, slope_path, soil_path, rainfall,
                  lead_in=None, lulc_version=None):
    """lead_in: rainfall_archive.lead_in_identity of the rain before start_date the run used, or
    None when it had none (its first days then have no runoff)."""
    return {
        "kind": "runoff",
        "method_version": RUNOFF_METHOD_VERSION,
        "year": year_key(year),
        "start_date": start_date,
        "end_date": end_date,
        "lulc": lulc_identity(lulc_path, year, lulc_version),
        "slope": file_identity(slope_path),
        "soil": file_identity(soil_path),
        "rainfall": rainfall,
        LEAD_IN_KEY: lead_in,
        "created": _now(),
    }


def _lead_in_problems(record, year_dir, year, start_date):
    """Why the runoff's first days do not match the rain before the run, as a list (empty when
    they do). Missing: made before the lead-in. None: made without one, fine unless the previous
    year's archive has those days now. Given: its days, and its archive's rain when that archive
    is on this machine."""
    from computing.hydrology_gpu import rainfall_archive  # numpy/xarray, only when checking

    days = rainfall_archive.ANTECEDENT_DAYS
    if LEAD_IN_KEY not in record:
        return [f"it has no runoff on its first {days} days (made before the lead-in rain, "
                "December 2026)"]
    lead_in = record[LEAD_IN_KEY]
    if lead_in is None:
        # Made without the rain before it: right when the run starts after July 1 or the
        # previous year's archive does not have those days (still).
        if start_date != f"{year}-07-01":
            return []
        archive = rainfall_archive.previous_year_archive(year_dir, year)
        available, _ = rainfall_archive.lead_in_available(
            archive, rainfall_archive.lead_in_dates(start_date)
        )
        if available:
            return [f"it was made without the rain before {start_date} (no runoff on its "
                    f"first {days} days), which {archive} has now"]
        return []

    problems = []
    dates = rainfall_archive.lead_in_dates(start_date)
    wanted = [day.date().isoformat() for day in dates]
    if lead_in.get("dates") != wanted:
        problems.append(f"its lead-in is {lead_in.get('dates')}, not {wanted}")
    archive = Path(year_dir).parent / str(lead_in.get("archive") or "")
    if lead_in.get("archive") and archive.exists():
        try:
            checksum = rainfall_archive.lead_in_checksum(archive, dates)
        except Exception as error:  # damaged, or without those days now
            checksum = f"unreadable ({error})"
        if checksum != lead_in.get("checksum"):
            problems.append(
                f"the lead-in rain in {archive} has changed since (checksum "
                f"{lead_in.get('checksum')}, now {checksum})"
            )
    return problems


def _describe(identity):
    if not identity:
        return "nothing recorded"
    return ", ".join(f"{key}={value}" for key, value in sorted(identity.items()))


def check_runoff_record(year_dir, year, *, lulc_path=None, slope_path=RUNOFF_SLOPE_RASTER_PATH,
                        soil_path=SOIL_RASTER_PATH, lulc_version=None, start_date=None,
                        end_date=None):
    """The runoff record of year_dir, if that runoff was made by the current method from the
    current inputs over the whole hydrological year (or over start_date to end_date when given),
    with the rain before it for its first days; StaleInputError otherwise.

    Input files that are not on this machine are not compared (only the method, the LULC version
    and the dates are)."""
    lulc_version = lulc_version or LULC_VERSION
    key = year_key(year)
    lulc_path = Path(lulc_path) if lulc_path else lulc_path_for_year(year, lulc_version=lulc_version)
    rerun = (f"Rerun runoff for {key} (runoff_gpu with pan_india=true, start_year={year}, "
             f"end_year={year + 1}).")
    record = read_record(runoff_record_path(year_dir))
    if record is None:
        raise StaleInputError(
            f"Runoff {key} in {year_dir} has no {RUNOFF_RECORD_NAME}: it was made before runoff "
            f"records existed (the LULC v3-era runoff) or its run did not finish. {rerun}"
        )

    problems = []
    if record.get("method_version") != RUNOFF_METHOD_VERSION:
        problems.append(
            f"runoff method {record.get('method_version')!r}, current {RUNOFF_METHOD_VERSION!r}"
        )
    wanted = (start_date or f"{year}-07-01", end_date or f"{year + 1}-07-01")
    if (record.get("start_date"), record.get("end_date")) != wanted:
        problems.append(
            f"it covers {record.get('start_date')} to {record.get('end_date')}, not "
            f"{wanted[0]} to {wanted[1]}"
            + ("" if start_date or end_date else " (the whole hydrological year)")
        )
    recorded_lulc = record.get("lulc") or {}
    if recorded_lulc.get("version") != lulc_version:
        problems.append(f"LULC {recorded_lulc.get('version')!r}, current {lulc_version!r}")

    current = {}
    if lulc_path.is_file():
        current["lulc"] = lulc_identity(lulc_path, year, lulc_version)
    if slope_path and Path(slope_path).is_file():
        current["slope"] = file_identity(slope_path)
    if soil_path and Path(soil_path).is_file():
        current["soil"] = file_identity(soil_path)
    for name, identity in current.items():
        recorded = record.get(name) or {}
        if recorded != identity:
            problems.append(f"{name} was {_describe(recorded)}, now {_describe(identity)}")

    problems += _lead_in_problems(record, year_dir, year, wanted[0])
    if problems:
        raise StaleInputError(
            f"Runoff {key} in {year_dir} does not match the current inputs: "
            f"{'; '.join(problems)}. {rerun}"
        )
    return record


# ----------------------------------------------------------------------------------- base layers


def base_layer_record(*, algorithm_version, runoff_records):
    return {
        "kind": "hydrology_base_layer",
        "algorithm_version": algorithm_version,
        "runoff": {record["year"]: digest(record) for record in runoff_records},
        "created": _now(),
    }


def base_layer_problem(output_path, *, algorithm_version, runoff_records=None):
    """None when the base layer at output_path is up to date, otherwise why it is not.

    Without runoff_records only the record's algorithm version is checked (for callers that
    don't have the runoff, like the tehsil API)."""
    output_path = Path(output_path)
    if not output_path.is_file():
        return "missing"
    record = read_record(record_path_for(output_path))
    if record is None:
        return "made before hydrology records existed (no record)"
    if record.get("algorithm_version") != algorithm_version:
        return f"made by {record.get('algorithm_version')!r}, current {algorithm_version!r}"
    if runoff_records is not None:
        expected = {item["year"]: digest(item) for item in runoff_records}
        if record.get("runoff") != expected:
            return "built from runoff that has since been rerun"
    return None


# ---------------------------------------------------------------------------------- tehsil layers


def tehsil_record(*, algorithm_version, base_layer_paths):
    layers = {}
    for path in base_layer_paths:
        base_record = read_record(record_path_for(path))
        layers[Path(path).stem] = digest(base_record) if base_record else None
    return {
        "kind": "hydrology_tehsil_layer",
        "algorithm_version": algorithm_version,
        "base_layers": layers,
        "created": _now(),
    }


def tehsil_layer_is_current(output_path, *, algorithm_version, base_layer_paths):
    """True when the tehsil layer exists and was cut, by this algorithm version, from exactly the
    base layers that are there now."""
    output_path = Path(output_path)
    if not output_path.is_file():
        return False
    record = read_record(record_path_for(output_path))
    if record is None or record.get("algorithm_version") != algorithm_version:
        return False
    expected = tehsil_record(algorithm_version=algorithm_version,
                             base_layer_paths=base_layer_paths)["base_layers"]
    return record.get("base_layers") == expected and None not in expected.values()
