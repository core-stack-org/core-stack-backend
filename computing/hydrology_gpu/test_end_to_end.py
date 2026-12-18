"""End to end on a tiny area: the REAL pipeline, from files to one daily series per watershed, against the oracle.

What runs: `TimeSeries` (untiled) and `TiledTimeSeries` (cut into tiles), each through its own `run()`: the real code
that reads the rain archive, soil, land cover and slope rasters, builds the retentions, computes runoff day by day,
averages rain and runoff over every watershed, and writes a GeoJSON with a `timeseries` property per watershed.

What it is compared with: `reference.py`, which computes the same series from the same inputs with no files and no
tiles. So agreement means the pieces fit together: reading, grids, the 5-day window, the retentions, runoff, the
per-watershed averages, tiling and combining the tiles. The pieces are tested one by one in the other files.

The area is made up: a grid of at most 8 x 8 pixels, a few watersheds drawn along pixel edges, and a rain archive on a
grid twice as coarse (so every rain pixel covers a 2 x 2 block of the grid, as a real rain pixel covers many). Land cover
is given in Dynamic World classes, so the IndiaSAT translation (test_lulc_mapping.py) is not involved. All rasters
declare a nodata value (see "Findings" in TESTS.README).

On a Mac this runs on the NumPy stand-in for cupy (conftest.py). On a GPU machine the same test runs on real cupy,
which is the point of running this folder there once. Each example writes about ten small files, so it runs few examples.
"""
import json
import logging
import tempfile
from datetime import timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import rasterio
import rioxarray  # noqa: F401  (registers the .rio accessor used to write the archive's coordinate system)
import xarray as xr
from hypothesis import assume, given, settings, strategies as st
from hypothesis.extra.numpy import arrays
from rasterio.transform import from_origin
from shapely.geometry import box, mapping
from shapely.ops import unary_union

from computing.hydrology_gpu import config as cfg, reference, utils as hydro_utils
from computing.hydrology_gpu.algorithms.tiled_timeseries import TiledTimeSeries
from computing.hydrology_gpu.algorithms.timeseries import TimeSeries
from computing.hydrology_gpu.strategies import ORIGIN_X, ORIGIN_Y
from computing.hydrology_gpu.utils import GeoTIFFHandler

GRID_PIXEL = 0.05              # degrees: the reference grid's pixel
RAIN_PIXEL = 0.10              # degrees: the rain archive's pixel, twice as coarse
NODATA = -9999
FIRST_DAY = pd.Timestamp("2024-07-01")
SLOW = settings(max_examples=8, deadline=None)      # each example writes files and runs two pipelines


# ----------------------------------------------------------------------------------------------------
# A made-up area
# ----------------------------------------------------------------------------------------------------

@st.composite
def small_areas(draw):
    """The inputs of one run: watershed ids, soil group, land cover class, slope, and the rain on the coarse grid.

    Returns a dict. Shapes: the grid is height x width (each 4, 6 or 8), the rain is days x height/2 x width/2, with 6 to
    8 days (6 gives exactly one day of runoff, since the first five days only build the 5-day history).
    """
    height = draw(st.sampled_from([4, 6, 8]))
    width = draw(st.sampled_from([4, 6, 8]))
    days = draw(st.integers(6, 8))
    labels = draw(arrays(dtype=np.int32, shape=(height, width), elements=st.integers(0, 3)))
    assume(labels.any())
    return {
        "labels": labels,
        "soil": draw(arrays(dtype=np.int16, shape=(height, width), elements=st.integers(0, 4))),
        "lulc": draw(arrays(dtype=np.int16, shape=(height, width), elements=st.integers(0, 7))),
        "slope": draw(arrays(dtype=np.float32, shape=(height, width), elements=st.floats(0.0, 0.5, width=32))),
        "rain": draw(arrays(dtype=np.float32, shape=(days, height // 2, width // 2),
                            elements=st.floats(0.0, 120.0, width=32))),
    }


def write_raster(path: Path, data: np.ndarray) -> None:
    with rasterio.open(
        path, "w", driver="GTiff", height=data.shape[0], width=data.shape[1], count=1, dtype=str(data.dtype),
        crs="EPSG:4326", transform=from_origin(ORIGIN_X, ORIGIN_Y, GRID_PIXEL, GRID_PIXEL), nodata=NODATA,
        tiled=True, blockxsize=16, blockysize=16,
    ) as dst:
        dst.write(data, 1)


def write_rain_archive(path: Path, rain: np.ndarray) -> None:
    """The archive the rainfall loader reads: daily totals, dims (time, y, x), pixel CENTRES as coordinates."""
    n_days, rows, cols = rain.shape
    archive = xr.Dataset(
        {"precipitation": (("time", "y", "x"), rain)},
        coords={
            "time": pd.date_range(FIRST_DAY, periods=n_days, freq="D"),
            "y": ORIGIN_Y - (np.arange(rows) + 0.5) * RAIN_PIXEL,
            "x": ORIGIN_X + (np.arange(cols) + 0.5) * RAIN_PIXEL,
        },
    )
    archive.rio.write_crs("EPSG:4326", inplace=True)
    archive.to_zarr(path, mode="w", zarr_format=2)


def write_watersheds(path: Path, labels: np.ndarray) -> None:
    """A GeoJSON of the watersheds: one feature per id, drawn along the pixel edges of this grid, with its `id`."""
    features = []
    for watershed_id in sorted(int(w) for w in np.unique(labels) if w > 0):
        rows, cols = np.nonzero(labels == watershed_id)
        pixels = [
            box(ORIGIN_X + c * GRID_PIXEL, ORIGIN_Y - (r + 1) * GRID_PIXEL, ORIGIN_X + (c + 1) * GRID_PIXEL, ORIGIN_Y - r * GRID_PIXEL)
            for r, c in zip(rows, cols)
        ]
        features.append({"type": "Feature", "properties": {"id": watershed_id}, "geometry": mapping(unary_union(pixels))})
    path.write_text(json.dumps({"type": "FeatureCollection", "features": features}))


# ----------------------------------------------------------------------------------------------------
# Running the real pipeline, and what it should give
# ----------------------------------------------------------------------------------------------------

def run_pipeline(area: dict, folder: Path, tile_size: int | None) -> dict[int, dict[str, dict[str, float]]]:
    """Write the area's files, point the pipeline's settings at them, run it, and read back each watershed's series.

    `tile_size` None runs the untiled `TimeSeries`; a number runs `TiledTimeSeries` with that tile size.
    Returns {watershed id: {timestamp: {"Rainfall": ..., "Runoff": ...}}}.
    """
    paths = {name: folder / f"{name}.tif" for name in ("soil", "lulc", "slope", "terrain")}
    for name, path in paths.items():
        # The terrain raster is the reference grid. It holds a constant 123 (metres, say), which is nothing like a slope
        # fraction, so a pipeline that read the terrain as the slope would disagree with the oracle.
        write_raster(path, np.full_like(area["slope"], 123.0) if name == "terrain" else area[name])
    (folder / "rain").mkdir()
    write_rain_archive(folder / "rain" / "rainfall_archive.zarr", area["rain"])
    handler = GeoTIFFHandler(str(paths["terrain"]), logging.getLogger("hydrology-test"))     # the terrain raster is the grid
    watersheds, output = folder / "watersheds.geojson", folder / "series.geojson"
    write_watersheds(watersheds, area["labels"])

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(hydro_utils, "tif_handler", handler)
        for name, value in {
            "SOIL_PATH": str(paths["soil"]), "LULC_PATH": str(paths["lulc"]), "DEMFILE_PATH": str(paths["terrain"]),
            "SLOPE_PATH": str(paths["slope"]), "LULC_SOURCE": "dynamicworld", "MICROWATERSHEDS_PATH": str(watersheds), "BOUNDARY_GEOJSON_PATH": str(watersheds),
            "RAINFALL_FOLDER": str(folder / "rain"), "RUNOFFS_FOLDER": str(folder / "runoffs"), "TIMESERIES_VECTOR": output,
        }.items():
            patch.setattr(cfg, name, value, raising=False)
        (TimeSeries() if tile_size is None else TiledTimeSeries(tile_size)).run()

    features = json.loads(output.read_text())["features"]
    return {int(f["properties"]["id"]): f["properties"]["timeseries"] for f in features}


def expected_series(area: dict) -> dict[int, dict[str, dict[str, float]]]:
    """What the pipeline should give, from the oracle: per watershed and day, the mean rain and (from day 6) mean runoff."""
    labels = area["labels"]
    rain = np.repeat(np.repeat(area["rain"], 2, axis=1), 2, axis=2).astype(float)       # coarse rain onto the grid
    runoff = reference.runoff_series(rain, *reference.retentions(area["soil"], area["lulc"], area["slope"]))
    series: dict[int, dict[str, dict[str, float]]] = {int(w): {} for w in np.unique(labels) if w > 0}
    for day in range(rain.shape[0]):
        stamp = (FIRST_DAY + timedelta(days=day)).isoformat()
        for watershed_id, mean in reference.watershed_means(rain[day], labels).items():
            series[watershed_id][stamp] = {"Rainfall": mean}
        if day >= reference.ANTECEDENT_DAYS:
            for watershed_id, mean in reference.watershed_means(runoff[day - reference.ANTECEDENT_DAYS], labels).items():
                series[watershed_id][stamp]["Runoff"] = mean
    return series


def assert_same_series(got: dict, want: dict) -> None:
    """Same watersheds, same days, same series names; values equal within float32 tolerance."""
    assert set(got) == set(want)
    for watershed_id in want:
        assert set(got[watershed_id]) == set(want[watershed_id]), watershed_id
        for stamp, values in want[watershed_id].items():
            assert set(got[watershed_id][stamp]) == set(values), (watershed_id, stamp)
            for name, value in values.items():
                assert got[watershed_id][stamp][name] == pytest.approx(value, rel=1e-3, abs=1e-3), (watershed_id, stamp, name)


# ----------------------------------------------------------------------------------------------------
# The tests
# ----------------------------------------------------------------------------------------------------

def a_wet_week() -> dict:
    """A fixed 6 x 6 area, two watersheds side by side, and 8 days of heavy rain, so that there IS runoff to compare.

    The left watershed (id 1) is built-up land on clay soil, the right (id 2) is trees on sandy soil: very different
    curve numbers, so very different runoff from the same rain.
    """
    labels = np.zeros((6, 6), dtype=np.int32)
    labels[:, :3], labels[:, 3:] = 1, 2
    lulc = np.zeros((6, 6), dtype=np.int16)
    lulc[:, :3], lulc[:, 3:] = 6, 1                      # Dynamic World: built (6), trees (1)
    soil = np.zeros((6, 6), dtype=np.int16)
    soil[:, :3], soil[:, 3:] = 4, 1                      # hydrologic soil group D, A
    rain = np.full((8, 3, 3), 80.0, dtype=np.float32)
    return {"labels": labels, "soil": soil, "lulc": lulc, "slope": np.full((6, 6), 0.05, dtype=np.float32), "rain": rain}


@pytest.mark.parametrize("tile_size", [None, 2, 4, 6])
def test_a_wet_week_gives_real_runoff_and_matches_the_oracle(tile_size):
    """Not vacuous: there is runoff (so agreement with the oracle is not just zero equals zero), built-up clay land runs
    off far more than wooded sandy land, and the first five days have rainfall but no runoff."""
    area = a_wet_week()
    with tempfile.TemporaryDirectory() as folder:
        got = run_pipeline(area, Path(folder), tile_size=tile_size)
    assert_same_series(got, expected_series(area))

    days = sorted(got[1])
    assert all("Runoff" not in got[1][day] for day in days[:5])
    assert all("Runoff" in got[1][day] for day in days[5:])
    built, trees = got[1][days[5]]["Runoff"], got[2][days[5]]["Runoff"]
    assert built > 60 and trees < 20          # the oracle gives about 71 mm and 2.8 mm for the first day with runoff


@SLOW
@given(area=small_areas())
def test_the_untiled_pipeline_matches_the_oracle(area):
    with tempfile.TemporaryDirectory() as folder:
        got = run_pipeline(area, Path(folder), tile_size=None)
    assert_same_series(got, expected_series(area))


@SLOW
@given(area=small_areas(), tile_size=st.integers(2, 8))
def test_the_tiled_pipeline_matches_the_oracle(area, tile_size):
    with tempfile.TemporaryDirectory() as folder:
        got = run_pipeline(area, Path(folder), tile_size=tile_size)
    assert_same_series(got, expected_series(area))


@SLOW
@given(area=small_areas(), tile_size=st.integers(2, 8))
def test_tiled_and_untiled_runs_agree_with_each_other(area, tile_size):
    """The point of tiling is that it changes nothing: both runs give the same series, whatever the tile size."""
    with tempfile.TemporaryDirectory() as folder:
        untiled = run_pipeline(area, Path(folder), tile_size=None)
    with tempfile.TemporaryDirectory() as folder:
        tiled = run_pipeline(area, Path(folder), tile_size=tile_size)
    assert_same_series(tiled, untiled)
