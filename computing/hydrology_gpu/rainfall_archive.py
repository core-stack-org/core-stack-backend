"""Can a run reuse the rainfall archive already on disk instead of downloading it again?

The runoff keeps the daily GSMaP rainfall of a run in <rainfall folder>/rainfall_archive.zarr,
written by downloads.rainfall.Download_to_database: first a skeleton of zeros for every day, then
each day's rainfall. A download that stops half way therefore leaves days of zeros, not missing
chunks. Since November 2026 a finished download marks the archive (COMPLETE_ATTR); older archives
are accepted when every day has rain somewhere in the archive, which a whole day of zeros over
the pan-India area never has. (A small area can have a truly dry day; its unmarked archive is then
downloaded again, which is safe.)

The runoff of a day uses the rain of the 5 days before it (P5, the antecedent moisture). For
the first 5 days of a run (July 1-5 of a whole year) those days are in the previous year's
archive: the lead-in (lead_in_dates, previous_year_archive, lead_in_available,
lead_in_identity).

No CuPy here, so it can be checked (and tested) on machines without a GPU.
"""

import hashlib
import os
from pathlib import Path

import numpy as np
import pandas as pd
import xarray as xr
import zarr

ARCHIVE_NAME = "rainfall_archive.zarr"
COMPLETE_ATTR = "download_complete"
# Folder of the archive inside a runoff year folder (<runoff root>/<Y>_<Y+1>/rainfall).
RAINFALL_FOLDER_NAME = "rainfall"
# Days of rain before a day that set its antecedent moisture class (P5).
ANTECEDENT_DAYS = 5


def archive_path(rainfall_folder):
    return Path(rainfall_folder) / ARCHIVE_NAME


def mark_complete(zarr_path):
    """Called by the download when every day has been written."""
    zarr.open_group(str(zarr_path), mode="r+").attrs[COMPLETE_ATTR] = True
    zarr.consolidate_metadata(str(zarr_path))


def archive_covers(zarr_path, start_date, end_date, bounds):
    """(True, summary) when the archive has every day in [start_date, end_date) downloaded and
    covers bounds = (west, south, east, north) in degrees; otherwise (False, why not)."""
    zarr_path = Path(zarr_path)
    if not zarr_path.exists():
        return False, f"no rainfall archive at {zarr_path}"
    try:
        marked = bool(zarr.open_group(str(zarr_path), mode="r").attrs.get(COMPLETE_ATTR, False))
        with xr.open_zarr(zarr_path, consolidated=True) as ds:
            days = pd.DatetimeIndex(ds.time.values)
            x = np.asarray(ds.x.values, dtype=float)
            y = np.asarray(ds.y.values, dtype=float)
            daily_max = None if marked else ds.precipitation.max(dim=("y", "x")).values
    except Exception as error:  # a damaged archive
        return False, f"rainfall archive {zarr_path} cannot be read: {error}"

    expected = pd.date_range(start=start_date, end=end_date, freq="D", inclusive="left")
    if len(days) != len(expected) or not (days == expected).all():
        have = f"{days[0].date()} to {days[-1].date()} ({len(days)} days)" if len(days) else "no days"
        return False, (
            f"rainfall archive {zarr_path} has {have}, the run needs "
            f"{expected[0].date()} to {expected[-1].date()} ({len(expected)} days)"
        )
    if daily_max is not None:
        empty = int((~(np.nan_to_num(daily_max, nan=0.0) > 0)).sum())
        if empty:
            return False, (
                f"rainfall archive {zarr_path} is not marked complete and {empty} of {len(days)} "
                "days have no rain anywhere in it (an interrupted download leaves days of zeros)"
            )

    uncovered = _coverage_problem(zarr_path, x, y, bounds)
    if uncovered:
        return False, uncovered
    how = "marked complete" if marked else "rain on every day"
    return True, f"rainfall archive {zarr_path}: {len(days)} days, {how}, covers the area"


def _coverage_problem(zarr_path, x, y, bounds):
    """None when the archive's grid (pixel centres x, y) covers bounds, otherwise why not."""
    half_x = abs(float(np.median(np.diff(x)))) / 2 if len(x) > 1 else 0.0
    half_y = abs(float(np.median(np.diff(y)))) / 2 if len(y) > 1 else 0.0
    west, south, east, north = (float(value) for value in bounds)
    if (x.min() - half_x > west or x.max() + half_x < east
            or y.min() - half_y > south or y.max() + half_y < north):
        return (
            f"rainfall archive {zarr_path} covers x {x.min() - half_x:.3f}..{x.max() + half_x:.3f}, "
            f"y {y.min() - half_y:.3f}..{y.max() + half_y:.3f}; the area needs "
            f"x {west:.3f}..{east:.3f}, y {south:.3f}..{north:.3f}"
        )
    return None


# ------------------------------------------------------------------------------------- lead-in


def lead_in_dates(start_date, days=ANTECEDENT_DAYS):
    """The `days` days before start_date (for a run from July 1: June 26-30), whose rain is the
    antecedent rain of the run's first days."""
    start = pd.Timestamp(start_date).normalize()
    return pd.date_range(end=start - pd.Timedelta(days=1), periods=days, freq="D")


def previous_year_archive(year_dir, year):
    """The archive of the hydrological year before `year`, next to the year folder year_dir
    (<runoff root>/<Y>_<Y+1>): <runoff root>/<Y-1>_<Y>/rainfall/rainfall_archive.zarr."""
    return Path(year_dir).parent / f"{year - 1}_{year}" / RAINFALL_FOLDER_NAME / ARCHIVE_NAME


def lead_in_available(zarr_path, dates, bounds=None):
    """(True, summary) when the archive has the rain of every one of `dates` (marked complete,
    or rain somewhere on each of those days, as for archive_covers) and, when bounds are given,
    covers them; otherwise (False, why not)."""
    zarr_path = Path(zarr_path)
    dates = pd.DatetimeIndex(dates)
    if not zarr_path.exists():
        return False, f"no rainfall archive at {zarr_path}"
    try:
        marked = bool(zarr.open_group(str(zarr_path), mode="r").attrs.get(COMPLETE_ATTR, False))
        with xr.open_zarr(zarr_path, consolidated=True) as ds:
            missing = dates.difference(pd.DatetimeIndex(ds.time.values))
            x = np.asarray(ds.x.values, dtype=float)
            y = np.asarray(ds.y.values, dtype=float)
            daily_max = None
            if not marked and not len(missing):
                daily_max = ds.precipitation.sel(time=dates).max(dim=("y", "x")).values
    except Exception as error:  # a damaged archive
        return False, f"rainfall archive {zarr_path} cannot be read: {error}"

    if len(missing):
        return False, (
            f"rainfall archive {zarr_path} does not have "
            f"{', '.join(str(day.date()) for day in missing)}"
        )
    if daily_max is not None:
        empty = int((~(np.nan_to_num(daily_max, nan=0.0) > 0)).sum())
        if empty:
            return False, (
                f"rainfall archive {zarr_path} is not marked complete and {empty} of "
                f"{len(dates)} lead-in days have no rain anywhere in it"
            )
    if bounds is not None:
        uncovered = _coverage_problem(zarr_path, x, y, bounds)
        if uncovered:
            return False, uncovered
    return True, (
        f"rainfall archive {zarr_path} has {dates[0].date()} to {dates[-1].date()}"
        + (", covers the area" if bounds is not None else "")
    )


def lead_in_checksum(zarr_path, dates):
    """Fingerprint of the rain of `dates` in the archive and of its grid: changes when the
    archive is downloaded again with other values or on another grid."""
    with xr.open_zarr(Path(zarr_path), consolidated=True) as ds:
        rain = np.ascontiguousarray(
            ds.precipitation.sel(time=pd.DatetimeIndex(dates)).values, dtype=np.float32
        )
        x = np.ascontiguousarray(ds.x.values, dtype=np.float64)
        y = np.ascontiguousarray(ds.y.values, dtype=np.float64)
    digest = hashlib.sha1()
    digest.update(repr(rain.shape).encode())
    for values in (rain, x, y):
        digest.update(values.tobytes())
    return digest.hexdigest()[:16]


def lead_in_identity(zarr_path, dates, relative_to):
    """What a run took as its lead-in, for its runoff record: the archive (relative to
    relative_to, the runoff root, so the record survives copying), the days and a checksum."""
    return {
        "archive": Path(os.path.relpath(Path(zarr_path), Path(relative_to))).as_posix(),
        "dates": [day.date().isoformat() for day in pd.DatetimeIndex(dates)],
        "checksum": lead_in_checksum(zarr_path, dates),
    }
