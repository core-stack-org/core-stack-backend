"""A temporary data folder for the plumbing: the grid mask, the files each stage writes, the inputs a season needs, status.json, and fake
stages so that run_pipeline can run without data.

    with plumbing_world() as w:
        w.put_mask()                                   # modis_india_mask.tif: a 40 x 40 grid placed 10 pixels before tile h25v07's corner
        w.put_season_outputs("classify", 2023)         # empty files where classify's labels, summary and published copy go
        w.put_inputs(2023)                             # every input a season needs (empty files; about 0.7 s): the season is then 'ready'
        w.put_status({...})                            # status.json
        with fake_stages(w) as calls:                  # the stage modules replaced by recorders that write their output files
            pipeline.run_pipeline(seasons=[2023], data_dir=w.data_dir, tile="h25v07")
        calls == [("rain", [2023]), ("cropland", [2023]), ...]

The readiness checks list folders and remember what they saw (status._listdir is cached): call w.refresh() after putting files, or use
w.states(...), which does it.
"""
import contextlib
import datetime as dt
import json
import tempfile
from dataclasses import dataclass
from pathlib import Path
from unittest import mock

import numpy as np
from rasterio.transform import Affine

from computing.drought.local import classify, config, cropland, moisture, mws, onset, pipeline, rainfall, status, vegetation, weeks
from computing.drought.local.config import Paths
from computing.drought.local.grid import GRID_X0, GRID_Y0, TILE_PX
from computing.drought.local.store import write_stack

PIXEL = 463.3127165
TILE, MARGIN, SIZE = "h25v07", 10, 40
LULC_YEARS = range(config.SOWN_NORMAL_YEARS[0], config.SOWN_NORMAL_YEARS[1] + 1)


def grid_transform():
    """The affine transform of the world's grid: SIZE x SIZE pixels whose corner is MARGIN pixels before the corner of tile h25v07."""
    col0, row0 = 25 * TILE_PX - MARGIN, 7 * TILE_PX - MARGIN
    return Affine(PIXEL, 0, GRID_X0 + col0 * PIXEL, 0, -PIXEL, GRID_Y0 - row0 * PIXEL)


def make_grid(inside=None):
    """A grid.Grid of the world (no file needed)."""
    from computing.drought.local.grid import Grid
    mask = np.ones((SIZE, SIZE), dtype=bool) if inside is None else np.asarray(inside, dtype=bool)
    return Grid(grid_transform(), "EPSG:4326", SIZE, SIZE, mask)


def touch(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.touch()
    return path


@dataclass
class PlumbingWorld:
    data_dir: Path

    @property
    def paths(self):
        return Paths.build(self.data_dir, self.data_dir / "lulc")

    def tile_paths(self, tile=TILE):
        return Paths.build(self.data_dir, self.data_dir / "lulc", tile)

    # ---- the grid ---------------------------------------------------------------------------------------------------------
    def put_mask(self, inside=None):
        """The 500 m grid mask: SIZE x SIZE pixels whose corner is MARGIN pixels before the corner of tile h25v07, so that the tile's window is
        (MARGIN, MARGIN, SIZE - MARGIN, SIZE - MARGIN). `inside`: a boolean array, default all True."""
        transform = grid_transform()
        mask = np.ones((SIZE, SIZE), dtype=np.uint8) if inside is None else np.asarray(inside, dtype=np.uint8)
        write_stack(self.paths.modis_mask, mask, transform, "EPSG:4326", ["mask"], None)
        return transform

    # ---- files ------------------------------------------------------------------------------------------------------------
    def put_season_outputs(self, stage, season, paths=None):
        return [touch(p) for p in pipeline.season_outputs(paths or self.paths, stage, season)]

    def shared_files(self, paths=None, season=2023):
        """The files several seasons share, which a re-run must keep: weekly rain, onset inputs, the cropland normal, the yearly window maxima,
        the copy of the watersheds."""
        paths = paths or self.paths
        return [rainfall.weekly_file(paths, season), onset.regions_file(paths), onset.lag_file(paths, season - 1), cropland.normal_file(paths),
                vegetation.window_max_file(paths, season), mws.watersheds_file(paths), mws.pixels_file(paths)]

    def put_shared_files(self, paths=None, season=2023):
        return [touch(p) for p in self.shared_files(paths, season)]

    def put_inputs(self, season, skip=()):
        """Every input a season needs, as empty files: CHIRPS days 1981 .. the season's week 43, MOD09A1 composites 2000 .. season, MOD16A2GF of
        the season, LULC 2017-2024 and the season, the onset regions file. `skip`: input names to leave out ('chirps', 'mod09a1', 'mod16a2gf', 'lulc', 'boundaries')."""
        p = self.paths
        if "chirps" not in skip:
            for year in range(config.RAIN_RECORD_START, season):
                for k in range((dt.date(year, 12, 31) - dt.date(year, 1, 1)).days + 1):
                    touch(p.chirps_day(dt.date(year, 1, 1) + dt.timedelta(days=k)))
            first, last = weeks.week_start(season, config.ONSET_FIRST_WEEK), weeks.week_end(season, config.SEASON_LAST_WEEK)
            for k in range((last - first).days + 1):
                touch(p.chirps_day(first + dt.timedelta(days=k)))
        if "mod09a1" not in skip:
            for year in weeks.vci_history_years(season):
                for start in weeks.season_composites(year):
                    for layer in config.MOD09A1_LAYERS:
                        touch(p.modis_layer("mod09a1", start, layer))
        if "mod16a2gf" not in skip:
            for start in weeks.season_composites(season):
                for layer in config.MOD16A2GF_LAYERS:
                    touch(p.modis_layer("mod16a2gf", start, layer))
        if "lulc" not in skip:
            for year in sorted(set(LULC_YEARS) | {season}):
                touch(p.lulc_file(year))
        if "boundaries" not in skip:
            touch(onset.regions_file(p))

    def put_share(self, season, current=True, paths=None):
        """The season's cropland share file, tagged with the LULC it was made from: the current LULC files (so cropland_outdated is False), or other
        ones (current=False). Needs the season's and the normal years' LULC files (put_inputs)."""
        paths = paths or self.paths
        tags = ({"lulc": cropland.lulc_stamp(paths, season), "normal_lulc": cropland.normal_stamp(paths)} if current
                else {"lulc": "replaced.tif@1", "normal_lulc": "replaced.tif@1"})
        write_stack(cropland.share_file(paths, season), np.zeros((1, 2, 2), dtype="int16"), grid_transform(), "EPSG:4326", ["share"], None, tags=tags)

    def put_lulc_manifest(self, years):
        """temporal_correction_manifest.json beside the LULC files: years = {2023: 'provisional', ...}."""
        folder = self.data_dir / "lulc"
        folder.mkdir(parents=True, exist_ok=True)
        (folder / "temporal_correction_manifest.json").write_text(json.dumps({"years": {str(y): {"status": s} for y, s in years.items()}}))

    def put_status(self, content):
        path = self.paths.status_file
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(content))

    def refresh(self):
        status._listdir.cache_clear()

    def states(self, seasons, paths=None):
        self.refresh()
        return status.season_states(paths or self.paths, seasons)


@contextlib.contextmanager
def short_record(season=2023):
    """For tests that are not about the rainfall record: the world's CHIRPS record and the one the readiness check asks for are only the year before the
    season (instead of 1981 on), which makes a world about twenty times quicker to put up and to check. The record's own rule is tested without this."""
    with mock.patch.object(config, "RAIN_RECORD_START", season - 1), mock.patch.object(status, "rain_normal_years", lambda s: (s - 1, s - 1)):
        yield


@contextlib.contextmanager
def plumbing_world():
    with tempfile.TemporaryDirectory() as folder:
        yield PlumbingWorld(Path(folder))


class Calls(list):
    """The calls of fake_stages: (stage, seasons) pairs; .args holds the other arguments of each call."""
    def __init__(self):
        super().__init__()
        self.args = []


@contextlib.contextmanager
def fake_stages(world, runnable=None, summaries=None, written=True):
    """Replace the stage modules' run() and status.stage_can_run so that pipeline.run_pipeline runs without data. Each fake records
    (stage, seasons) in the list that is yielded, in the order called, writes the output files classify and mws are checked for, and returns what
    the real one does (rain: {season: summary}; the others: the seasons written). runnable: {stage: set of seasons that can run}, default all.
    The list that is yielded also has .args: [(stage, the arguments after paths and seasons)], rain (workers,), cropland, vegetation, mai and classify
    (region window, workers), mws (grid, region window). written=False: every fake returns nothing written ({} for rain, [] for the others), as the real
    ones do when all their files are current (classify and mws still leave their files in place)."""
    calls = Calls()

    def can_run(paths, stage, season):
        return True if runnable is None else season in runnable.get(stage, set())

    def make(stage):
        def fake(paths, seasons, *args):
            calls.append((stage, list(seasons)))
            calls.args.append((stage, args))
            if stage == "classify":
                for s in seasons:
                    world.put_season_outputs("classify", s, paths)
            if stage == "mws":
                for s in seasons:
                    world.put_season_outputs("mws", s, paths)
            if stage == "rain":
                return {s: dict((summaries or {}).get(s, {})) for s in seasons} if written else {}
            return list(seasons) if written else []
        return fake

    with contextlib.ExitStack() as stack:
        stack.enter_context(mock.patch.object(pipeline, "stage_can_run", can_run))
        for stage, module in (("rain", rainfall), ("cropland", cropland), ("vegetation", vegetation), ("mai", moisture),
                              ("classify", classify), ("mws", mws)):
            stack.enter_context(mock.patch.object(module, "run", make(stage)))
        yield calls
