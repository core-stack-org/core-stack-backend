import os
import shutil
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

from celery.utils.log import get_task_logger
from django.conf import settings

from nrm_app.celery import app

from computing.config_loader import (
    DATA_DIR,
    LULC_BASE_DIR,
    LULC_VERSION,
    MICROWATERSHED_PATH,
    PROJECT_ROOT,
    RUNOFF_SLOPE_RASTER_PATH,
    SOIL_RASTER_PATH,
    SOI_TEHSIL_PATH,
    TERRAIN_RASTER_PATH,
)
from computing.hydrology_gpu import rainfall_archive
from computing.mws import hydrology_records
from utilities.gee_utils import valid_gee_text

# computing.hydrology_gpu.runoff (and its downloads/algorithms submodules)
# require cupy/CUDA, so only import them on GPU-enabled machines.
if settings.GPU_AVAILABLE:
    from computing.hydrology_gpu import runoff as hydro_runoff
    from computing.hydrology_gpu.downloads import dem
else:
    hydro_runoff = None
    dem = None


DATA_ROOT = DATA_DIR
HYDROLOGY_OUTPUT_ROOT = DATA_ROOT / "hydrology_gpu"
PAN_INDIA_RUNOFF_OUTPUT_ROOT = DATA_ROOT / "base_layers" / "hydrology" / "runoff"
PAN_INDIA_RUNOFF_COMMONS_ROOT = PAN_INDIA_RUNOFF_OUTPUT_ROOT / "commons"
PAN_INDIA_RUNOFF_WATERSHED_ROOT = PAN_INDIA_RUNOFF_COMMONS_ROOT / "tehsil_watersheds"
PAN_INDIA_RUNOFF_TIMESERIES_DIR_NAME = "runoff_timeseries"
# Reference grid of the runoff (not a slope).
DEFAULT_LOCAL_DEM_PATH = TERRAIN_RASTER_PATH
# Slope gradient (m/m) for the curve-number slope adjustment.
DEFAULT_LOCAL_SLOPE_PATH = RUNOFF_SLOPE_RASTER_PATH
DEFAULT_LOCAL_SOIL_PATH = SOIL_RASTER_PATH
# LULC versions with an IndiaSAT -> Dynamic World mapping (hydrology_gpu.lulc_mapping).
SUPPORTED_LULC_VERSIONS = ("v3", "v4")
GSMAP_COLLECTION = "JAXA/GPM_L3/GSMaP/v6/operational"
PAN_INDIA_DEFAULT_TILE_SIZE = 11264
STATE_DEFAULT_TILE_SIZE = 4096
logger = get_task_logger(__name__)


def _is_blank(value):
    return value is None or str(value).strip().lower() in {"", "none", "null"}


def _parse_bool(value):
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    return str(value).strip().lower() in {"1", "true", "yes", "y"}


def _parse_date(value, field_name):
    if _is_blank(value):
        raise ValueError(f"{field_name} is required")
    try:
        return datetime.strptime(str(value), "%Y-%m-%d").date()
    except ValueError as exc:
        raise ValueError(f"{field_name} must be in YYYY-MM-DD format") from exc


def _slug(value, fallback):
    return valid_gee_text(str(value).strip().lower()) or fallback


def _hydrological_year(day):
    """The year Y of the hydrological year (Y-07-01 to Y+1-06-30) that contains day."""
    return day.year if day.month >= 7 else day.year - 1


def _resolve_dates(start_date, end_date, start_year=None, end_year=None):
    if not _is_blank(start_date) and not _is_blank(end_date):
        start = _parse_date(start_date, "start_date")
        end = _parse_date(end_date, "end_date")
        if end <= start:
            raise ValueError("end_date must be after start_date")
        # The LULC (and the output folder) is per hydrological year, July to June.
        year = _hydrological_year(start)
        if end > start.replace(year=year + 1, month=7, day=1):
            raise ValueError(
                f"start_date {start} and end_date {end} span more than one hydrological year "
                f"(July to June); run each year separately, end_date at most {year + 1}-07-01"
            )
        return start.isoformat(), end.isoformat(), year, year + 1

    if _is_blank(start_year) or _is_blank(end_year):
        raise ValueError("Provide start_date and end_date, or start_year and end_year")

    start_year = int(start_year)
    end_year = int(end_year)
    if end_year <= start_year:
        raise ValueError("end_year must be greater than start_year")

    return f"{start_year}-07-01", f"{end_year}-07-01", start_year, end_year


def _resolve_lulc_path(lulc_start_year, lulc_end_year):
    expected_name = f"lulc_{LULC_VERSION}_{lulc_start_year}_{lulc_end_year}.tif"
    lulc_path = LULC_BASE_DIR / expected_name
    if not lulc_path.exists():
        raise FileNotFoundError(f"LULC raster not found for requested annual period: {lulc_path}")
    return lulc_path


def _validate_scope(pan_india, state, district, tehsil):
    if pan_india:
        if any(not _is_blank(value) for value in (state, district, tehsil)):
            raise ValueError("pan_india=true cannot be combined with state, district, or tehsil")
        return "pan_india", None, None, None

    if _is_blank(state):
        raise ValueError("state is required unless pan_india=true")
    if not _is_blank(tehsil) and _is_blank(district):
        raise ValueError("district is required when tehsil is provided")

    state = str(state).strip()
    district = None if _is_blank(district) else str(district).strip()
    tehsil = None if _is_blank(tehsil) else str(tehsil).strip()

    if tehsil:
        return "tehsil", state, district, tehsil
    if district:
        return "district", state, district, None
    return "state", state, None, None


def _scope_slug(scope, state, district, tehsil):
    parts = [scope]
    for value, fallback in ((state, "state"), (district, "district"), (tehsil, "tehsil")):
        if not _is_blank(value):
            parts.append(_slug(value, fallback))
    return "/".join(parts)


def _ensure_default_inputs_exist():
    if LULC_VERSION not in SUPPORTED_LULC_VERSIONS:
        raise ValueError(
            f"runoff_gpu supports LULC_VERSION {', '.join(SUPPORTED_LULC_VERSIONS)}, "
            f"not {LULC_VERSION!r}"
        )
    for label, path in (
        ("Default local DEM/terrain raster (reference grid)", DEFAULT_LOCAL_DEM_PATH),
        ("Runoff slope raster (gradient, m/m)", DEFAULT_LOCAL_SLOPE_PATH),
        ("Default local soil raster", DEFAULT_LOCAL_SOIL_PATH),
    ):
        if not path.exists():
            raise FileNotFoundError(f"{label} not found: {path}")


def ensure_runoff_tehsil_watersheds(force=False):
    manifest_path = PAN_INDIA_RUNOFF_WATERSHED_ROOT / "tehsil_watershed_manifest.csv"
    if (
        manifest_path.exists()
        and any(PAN_INDIA_RUNOFF_WATERSHED_ROOT.glob("*/*/*.gpkg"))
        and not force
    ):
        return PAN_INDIA_RUNOFF_WATERSHED_ROOT

    resolved_inputs = []
    for label, path in (
        ("Canonical microwatershed file", MICROWATERSHED_PATH),
        ("SOI tehsil boundary file", SOI_TEHSIL_PATH),
    ):
        if not path.exists():
            raise FileNotFoundError(
                f"{label} not found: {path}. "
                "It is required to generate runoff helper tehsil watersheds."
            )
        resolved_inputs.append(path)

    microwatershed_path, tehsil_path = resolved_inputs

    from computing.terrain_descriptor.store_watersheds_for_tehsils import (
        generate_tehsil_watershed_copies,
    )

    PAN_INDIA_RUNOFF_WATERSHED_ROOT.mkdir(parents=True, exist_ok=True)
    generate_tehsil_watershed_copies(
        microwatershed_path=str(microwatershed_path),
        tehsil_path=str(tehsil_path),
        output_dir=str(PAN_INDIA_RUNOFF_WATERSHED_ROOT),
        output_format="gpkg",
        overwrite=force,
        include_empty=False,
        fix_invalid_mws=False,
        clip_to_tehsil=False,
    )
    if not manifest_path.exists():
        raise FileNotFoundError(
            "Runoff helper tehsil watershed generation did not create "
            f"the manifest: {manifest_path}"
        )
    return PAN_INDIA_RUNOFF_WATERSHED_ROOT


def _boundary_source_marker_path(boundary_path):
    return Path(boundary_path).with_suffix(f"{Path(boundary_path).suffix}.source_root")


def _boundary_uses_watershed_root(boundary_path, watershed_root):
    marker_path = _boundary_source_marker_path(boundary_path)
    if not marker_path.exists():
        return False
    return marker_path.read_text().strip() == str(Path(watershed_root).resolve())


def _write_boundary_source_marker(boundary_path, watershed_root):
    marker_path = _boundary_source_marker_path(boundary_path)
    marker_path.parent.mkdir(parents=True, exist_ok=True)
    marker_path.write_text(str(Path(watershed_root).resolve()))


def _build_runner_args(
    *,
    state,
    district,
    tehsil,
    pan_india,
    start_date,
    end_date,
    local_lulc_path,
    annual_key,
):
    scope, state, district, tehsil = _validate_scope(pan_india, state, district, tehsil)
    slug_path = _scope_slug(scope, state, district, tehsil)
    if scope == "pan_india":
        output_root = PAN_INDIA_RUNOFF_OUTPUT_ROOT / annual_key
        boundary_output = PAN_INDIA_RUNOFF_COMMONS_ROOT / "pan_india.geojson"
        timeseries_output = (
            output_root
            / PAN_INDIA_RUNOFF_TIMESERIES_DIR_NAME
            / "pan_india_timeseries.geojson"
        )
    else:
        output_root = HYDROLOGY_OUTPUT_ROOT / slug_path / annual_key
        boundary_output = output_root / "boundaries" / f"{slug_path.replace('/', '_')}.geojson"
        timeseries_output = None

    return SimpleNamespace(
        pre_req=True,
        boundary=None,
        t=True,
        start=start_date,
        end=end_date,
        rainfall_folder=str(output_root / "rainfall"),
        runoffs_folder=str(output_root / "runoffs"),
        demfile_path=str(output_root / "dem.tif"),
        pan_india=pan_india,
        state=state,
        district=district,
        tehsil=tehsil,
        watershed_root=str(PAN_INDIA_RUNOFF_WATERSHED_ROOT),
        watershed_boundary_output=str(boundary_output),
        timeseries_vector=str(timeseries_output) if timeseries_output else None,
        reuse_watershed_boundary=True,
        local_dem=str(DEFAULT_LOCAL_DEM_PATH),
        local_slope=str(DEFAULT_LOCAL_SLOPE_PATH),
        local_lulc=str(local_lulc_path),
        lulc_source=f"indiasat{LULC_VERSION}",
        local_soil=str(DEFAULT_LOCAL_SOIL_PATH),
        tile_size=None,
        reuse_rainfall=False,
    )


def _boundary_bounds(boundary_path):
    """(west, south, east, north) of the run's boundary in degrees."""
    import geopandas as gpd

    gdf = gpd.read_file(boundary_path)
    if gdf.crs is not None and gdf.crs.to_epsg() != 4326:
        gdf = gdf.to_crs("EPSG:4326")
    return tuple(float(value) for value in gdf.total_bounds)


def runoff_already_done(
    *,
    state=None,
    district=None,
    tehsil=None,
    pan_india=False,
    start_date=None,
    end_date=None,
    start_year=None,
    end_year=None,
):
    """The result to return when this runoff was already made for these dates by the current
    method from the current inputs (its record says so), or None when it has to be made.

    Needs no GPU, so the API can answer before queueing anything."""
    pan_india = _parse_bool(pan_india)
    start_date, end_date, year, next_year = _resolve_dates(
        start_date=start_date, end_date=end_date, start_year=start_year, end_year=end_year,
    )
    annual_key = f"{year}_{next_year}"
    args = _build_runner_args(
        state=state, district=district, tehsil=tehsil, pan_india=pan_india,
        start_date=start_date, end_date=end_date,
        local_lulc_path=hydrology_records.lulc_path_for_year(year), annual_key=annual_key,
    )
    output_root = Path(args.rainfall_folder).parent
    try:
        record = hydrology_records.check_runoff_record(
            output_root, year, lulc_path=args.local_lulc, slope_path=args.local_slope,
            soil_path=args.local_soil, start_date=start_date, end_date=end_date,
        )
    except hydrology_records.StaleInputError as reason:
        logger.info("Runoff %s has to be made: %s", annual_key, reason)
        return None
    return {
        "status": hydrology_records.ALREADY_DONE,
        "message": (
            f"Runoff {annual_key} ({start_date} to {end_date}) is already done; not run again. "
            "Pass overwrite=true to make it again."
        ),
        "annual_key": annual_key,
        "start_date": start_date,
        "end_date": end_date,
        "record": str(hydrology_records.runoff_record_path(output_root)),
        "created": record.get("created"),
    }


def _resolve_lead_in(*, output_root, year, start_date, bounds, pan_india):
    """The rain of the 5 days before the run, for the antecedent moisture of its first 5 days:
    (cfg.LEAD_IN_RAINFALL value, identity for the runoff record), or (None, None).

    A run from July 1 takes June 26-30 from the previous year's archive
    (<runoff root>/<Y-1>_<Y>/rainfall). Pan-India runs need it; a smaller area without it gets
    no runoff on July 1-5 (said in the log and recorded as lead_in None). A run starting later in
    the year has none (its archive starts on its first day)."""
    if start_date != f"{year}-07-01":
        logger.info("Runoff from %s (not July 1): no lead-in rain; its first 5 days get no runoff",
                    start_date)
        return None, None
    dates = rainfall_archive.lead_in_dates(start_date)
    archive = rainfall_archive.previous_year_archive(output_root, year)
    available, note = rainfall_archive.lead_in_available(archive, dates, bounds)
    if not available:
        if pan_india:
            raise FileNotFoundError(
                f"Pan-India runoff {year}_{year + 1} needs the rain of {dates[0].date()} to "
                f"{dates[-1].date()} for July 1-5: {note}. Make runoff for {year - 1}_{year} "
                f"first, or download those days with "
                f"computing.mws.runoff_gpu.download_lead_in_rainfall({year})."
            )
        logger.warning("No lead-in rain for runoff from %s (%s): July 1-5 get no runoff",
                       start_date, note)
        return None, None
    logger.info("Lead-in rain: %s", note)
    lead_in_cfg = {"zarr_path": str(archive), "dates": [day.date().isoformat() for day in dates]}
    identity = rainfall_archive.lead_in_identity(archive, dates, Path(output_root).parent)
    return lead_in_cfg, identity


@contextmanager
def _working_directory(path):
    previous = os.getcwd()
    os.chdir(path)
    try:
        yield
    finally:
        os.chdir(previous)


def run_runoff_gpu_local(
    *,
    state=None,
    district=None,
    tehsil=None,
    pan_india=False,
    start_date=None,
    end_date=None,
    start_year=None,
    end_year=None,
    overwrite=False,
):
    if not settings.GPU_AVAILABLE:
        raise RuntimeError(
            "runoff_gpu requires a CUDA GPU with cupy installed; set "
            "GPU_AVAILABLE=True in nrm_app/.env on a GPU-enabled machine."
        )

    _ensure_default_inputs_exist()
    pan_india = _parse_bool(pan_india)
    start_date, end_date, lulc_start_year, lulc_end_year = _resolve_dates(
        start_date=start_date,
        end_date=end_date,
        start_year=start_year,
        end_year=end_year,
    )
    local_lulc_path = _resolve_lulc_path(lulc_start_year, lulc_end_year)
    annual_key = f"{lulc_start_year}_{lulc_end_year}"
    args = _build_runner_args(
        state=state,
        district=district,
        tehsil=tehsil,
        pan_india=pan_india,
        start_date=start_date,
        end_date=end_date,
        local_lulc_path=local_lulc_path,
        annual_key=annual_key,
    )

    output_root = Path(args.rainfall_folder).parent
    record_path = hydrology_records.runoff_record_path(output_root)

    # Runoff already made for these dates by this method from these inputs is kept unless
    # overwrite is asked (the API and the task check this first, and log it).
    if not _parse_bool(overwrite):
        done = runoff_already_done(
            state=state, district=district, tehsil=tehsil, pan_india=pan_india,
            start_date=start_date, end_date=end_date,
        )
        if done:
            return done

    with _working_directory(PROJECT_ROOT):
        hydro_runoff.validate_local_raster(args.local_lulc, "--local-lulc")
        hydro_runoff.validate_local_raster(args.local_soil, "--local-soil")
        hydro_runoff.validate_local_raster(args.local_slope, "--local-slope")
        watershed_root = ensure_runoff_tehsil_watersheds()
        if args.pan_india and not _boundary_uses_watershed_root(
            args.watershed_boundary_output,
            watershed_root,
        ):
            args.reuse_watershed_boundary = False
        hydro_runoff.resolve_boundary(args)
        if args.pan_india:
            _write_boundary_source_marker(
                args.watershed_boundary_output,
                watershed_root,
            )
        bounds = _boundary_bounds(args.boundary)
        # The rain before July 1 for July 1-5 (pan-India refuses to start without it), found
        # before anything of this year is touched.
        args.lead_in_rainfall, lead_in = _resolve_lead_in(
            output_root=output_root, year=lulc_start_year, start_date=start_date,
            bounds=bounds, pan_india=args.pan_india,
        )
        # This run rewrites the year's outputs: drop the old record first, so a run that stops
        # half way leaves no record and hydrology refuses the mixed outputs.
        hydrology_records.remove_record(record_path)
        if args.tile_size is None:
            if args.pan_india:
                args.tile_size = PAN_INDIA_DEFAULT_TILE_SIZE
            elif args.state and not args.district:
                args.tile_size = STATE_DEFAULT_TILE_SIZE
            else:
                args.tile_size = 0
        hydro_runoff.modify_cfg(args)
        hydro_runoff.cfg.DEMFILE_PATH = args.local_dem if args.pan_india else args.demfile_path
        hydro_runoff.cfg.SLOPE_PATH = args.local_slope

        # Reuse the rainfall archive when it has every day of the run over the whole area;
        # otherwise start it again and download it from GEE.
        archive = rainfall_archive.archive_path(hydro_runoff.cfg.RAINFALL_FOLDER)
        args.reuse_rainfall, rainfall_note = rainfall_archive.archive_covers(
            archive, start_date, end_date, bounds
        )
        hydro_runoff.logger.info("Rainfall: %s", rainfall_note)
        if not args.reuse_rainfall:
            hydro_runoff.shutil.rmtree(hydro_runoff.cfg.RAINFALL_FOLDER, ignore_errors=True)
        if args.pan_india:
            hydro_runoff.logger.info(
                "Using existing pan-India DEM/slope raster directly: %s",
                hydro_runoff.cfg.DEMFILE_PATH,
            )
        else:
            with hydro_runoff.timed_stage(f"local DEM/slope clip from {args.local_dem}"):
                dem.clip_local_raster(
                    args.local_dem,
                    hydro_runoff.cfg.BOUNDARY_GEOJSON_PATH,
                    hydro_runoff.cfg.DEMFILE_PATH,
                    hydro_runoff.logger,
                )

        with hydro_runoff.timed_stage(f"loading DEM reference grid from {hydro_runoff.cfg.DEMFILE_PATH}"):
            hydro_runoff.utils.tif_handler = hydro_runoff.GeoTIFFHandler(
                hydro_runoff.cfg.DEMFILE_PATH,
                hydro_runoff.logger,
            )

        with hydro_runoff.timed_stage("remaining prerequisite downloads"):
            hydro_runoff.prereq(args)

        hydro_runoff.shutil.rmtree(hydro_runoff.cfg.RUNOFFS_FOLDER, ignore_errors=True)
        with hydro_runoff.timed_stage("runoff/timeseries processing"):
            if args.tile_size:
                hydro_runoff.tiled_timeseries.TiledTimeSeries(args.tile_size).run()
            else:
                hydro_runoff.timeseries.TimeSeries().run()

    # Last, and only after the run succeeded: what made this runoff (hydrology checks it).
    record = hydrology_records.runoff_record(
        year=lulc_start_year,
        start_date=start_date,
        end_date=end_date,
        lulc_path=local_lulc_path,
        slope_path=args.local_slope,
        soil_path=args.local_soil,
        rainfall={
            "collection": GSMAP_COLLECTION,
            "archive": str(archive),
            "reused_archive": bool(args.reuse_rainfall),
        },
        lead_in=lead_in,
    )
    hydrology_records.write_record(record_path, record)

    return {
        "status": "written",
        "scope": "pan_india" if args.pan_india else ("tehsil" if args.tehsil else ("district" if args.district else "state")),
        "state": args.state,
        "district": args.district,
        "tehsil": args.tehsil,
        "start_date": start_date,
        "end_date": end_date,
        "annual_key": annual_key,
        "lulc_path": str(local_lulc_path),
        "slope_path": args.local_slope,
        "rainfall_folder": args.rainfall_folder,
        "reused_rainfall_archive": bool(args.reuse_rainfall),
        "lead_in": lead_in,
        "record": str(record_path),
        "runoffs_folder": args.runoffs_folder,
        "boundary": args.boundary,
        "microwatersheds": args.microwatersheds,
        "timeseries_vector": str(hydro_runoff.cfg.TIMESERIES_VECTOR),
        "tile_size": args.tile_size,
    }


@app.task(bind=True)
def generate_runoff_gpu(
    self,
    state=None,
    district=None,
    tehsil=None,
    pan_india=False,
    start_date=None,
    end_date=None,
    start_year=None,
    end_year=None,
    overwrite=False,
):
    logger.info(
        "Starting runoff_gpu task_id=%s state=%s district=%s tehsil=%s pan_india=%s "
        "start_date=%s end_date=%s start_year=%s end_year=%s overwrite=%s",
        self.request.id,
        state,
        district,
        tehsil,
        pan_india,
        start_date,
        end_date,
        start_year,
        end_year,
        overwrite,
    )
    # Work already done stops here, with a line in logs/already_done.log. A repeated delivery
    # of this task by the broker then costs nothing, and the line says it happened.
    if not _parse_bool(overwrite):
        done = runoff_already_done(
            state=state, district=district, tehsil=tehsil, pan_india=pan_india,
            start_date=start_date, end_date=end_date, start_year=start_year, end_year=end_year,
        )
        if done:
            hydrology_records.log_already_done(
                what="runoff_gpu", key=done["annual_key"], record_path=done["record"],
                created=done["created"], source="celery", task_id=self.request.id,
                redelivered=(self.request.delivery_info or {}).get("redelivered"),
            )
            return done
    return run_runoff_gpu_local(
        state=state,
        district=district,
        tehsil=tehsil,
        pan_india=pan_india,
        start_date=start_date,
        end_date=end_date,
        start_year=start_year,
        end_year=end_year,
        overwrite=overwrite,
    )


# ------------------------------------------------ the lead-in rain of the first year (2017)


def _existing_pan_india_run(year):
    """Set hydrology_gpu up as the pan-India runoff run of `year` is set up, without running it:
    the same watersheds (commons/pan_india.geojson, used as it is, never made again), boundary,
    reference grid, tiles and rainfall folder. Downloads nothing. Returns the runner args."""
    _ensure_default_inputs_exist()
    start_date, end_date = f"{year}-07-01", f"{year + 1}-07-01"
    args = _build_runner_args(
        state=None, district=None, tehsil=None, pan_india=True,
        start_date=start_date, end_date=end_date,
        local_lulc_path=_resolve_lulc_path(year, year + 1),
        annual_key=hydrology_records.year_key(year),
    )
    watersheds = Path(args.watershed_boundary_output)
    if not watersheds.exists():
        raise FileNotFoundError(
            f"The pan-India watersheds the runoff was made with ({watersheds}) are not there"
        )
    args.reuse_watershed_boundary = True
    hydro_runoff.resolve_boundary(args)
    args.tile_size = PAN_INDIA_DEFAULT_TILE_SIZE
    hydro_runoff.modify_cfg(args)
    hydro_runoff.cfg.DEMFILE_PATH = args.local_dem
    hydro_runoff.cfg.SLOPE_PATH = args.local_slope
    with hydro_runoff.timed_stage(f"loading DEM reference grid from {args.local_dem}"):
        hydro_runoff.utils.tif_handler = hydro_runoff.GeoTIFFHandler(
            hydro_runoff.cfg.DEMFILE_PATH,
            hydro_runoff.logger,
        )
    return args


def _require_gpu(what):
    if not settings.GPU_AVAILABLE:
        raise RuntimeError(
            f"{what} requires a CUDA GPU with cupy installed; set GPU_AVAILABLE=True in "
            "nrm_app/.env on a GPU-enabled machine."
        )


def download_lead_in_rainfall(year):
    """Download from Earth Engine (GSMaP) the rain of the 5 days before July 1 of `year` into
    the previous year's rainfall archive, <runoff root>/<year-1>_<year>/rainfall, over the
    pan-India boundary of the runs (so on the grid of their archives): the lead-in of `year`
    when there is no runoff of the year before (2017, the first year).

    Uses Earth Engine: run only when asked. Refuses to touch an archive already there."""
    _require_gpu("download_lead_in_rainfall")
    year = int(year)
    start_date = f"{year}-07-01"
    dates = rainfall_archive.lead_in_dates(start_date)
    folder = PAN_INDIA_RUNOFF_OUTPUT_ROOT / hydrology_records.year_key(year - 1) / rainfall_archive.RAINFALL_FOLDER_NAME
    archive = rainfall_archive.archive_path(folder)
    available, note = rainfall_archive.lead_in_available(archive, dates)
    if available:
        return {"status": hydrology_records.ALREADY_DONE, "archive": str(archive), "note": note}
    if archive.exists():
        raise FileExistsError(
            f"{archive} is there but without {dates[0].date()} to {dates[-1].date()} ({note}); "
            "not overwriting it"
        )

    started = datetime.now()
    with _working_directory(PROJECT_ROOT):
        args = _existing_pan_india_run(year)
        hydro_runoff.cfg.RAINFALL_FOLDER = str(folder)
        hydro_runoff.cfg.ARG_START_DATE = dates[0].date().isoformat()
        hydro_runoff.cfg.ARG_END_DATE = start_date
        with hydro_runoff.timed_stage(f"GSMaP rainfall {dates[0].date()} to {dates[-1].date()} into {archive}"):
            hydro_runoff.rainfall.Download_to_database().main()

    available, note = rainfall_archive.lead_in_available(archive, dates, _boundary_bounds(args.boundary))
    if not available:
        raise RuntimeError(f"The lead-in download did not give the days needed: {note}")
    year_archive = rainfall_archive.archive_path(args.rainfall_folder)
    same_grid = None
    if year_archive.exists():
        import xarray as xr
        import numpy as np

        with xr.open_zarr(archive, consolidated=True) as new, \
                xr.open_zarr(year_archive, consolidated=True) as old:
            same_grid = bool(np.array_equal(new.x.values, old.x.values)
                             and np.array_equal(new.y.values, old.y.values))
        if not same_grid:
            logger.warning("The lead-in archive %s is not on the grid of %s (the runoff still "
                           "uses it, through its own pixel map)", archive, year_archive)
    result = {"status": "written", "archive": str(archive), "note": note,
              "same_grid_as_year_archive": same_grid, "took": str(datetime.now() - started)}
    logger.info("Lead-in rainfall download: %s", result)
    return result
