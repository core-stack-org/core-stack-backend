"""Where every file lives (primer 2.11; config.Paths).

Paths(data_dir, lulc_dir, region): data_dir/base_layers/periodic holds the inputs (rainfall_chirps/daily/<year>/chirps_<yyyy_mm_dd>.tif; <product>/<year>/
<PREFIX>_<yyyy_mm_dd>_<layer>.tif for MOD09A1 and MOD16A2GF; modis_india_mask.tif); data_dir/base_layers/drought is the output folder (status.json, .lock,
<version>/ shared by all regions: rain, mws watersheds; tiles/<tile>/<version>/ for a tile run). Land cover: <lulc_dir>/lulc_<version>_<year>_<year+1>.tif with
temporal_correction_manifest.json beside it (a year is 'final' or 'provisional'). region_key is 'india' or the tile.
Start from: S.SEASONS, S.TILES; world.plumbing_world().paths and .tile_paths().
"""
import datetime as dt
import json
from pathlib import Path

import pytest
from hypothesis import given, strategies as st

from computing.drought.local import pipeline
from computing.drought.local.config import METHOD_VERSION, Paths
from computing.drought.local.properties.pipeline import oracle
from computing.config_loader import DATA_DIR, LULC_BASE_DIR, LULC_VERSION
from computing.drought.local.properties.pipeline import strategies as S
from computing.drought.local.properties.pipeline.world import plumbing_world


def at(w):
    return w.data_dir / "base_layers"


@given(day=st.dates(min_value=dt.date(1981, 1, 1), max_value=dt.date(2030, 12, 31)), other=st.dates(min_value=dt.date(1981, 1, 1), max_value=dt.date(2030, 12, 31)),
       product=st.sampled_from(["mod09a1", "mod16a2gf"]), layer=st.sampled_from(["b01", "state", "ET", "PET"]))
def test_PA1_file_layout(day, other, product, layer):
    """PA1. paths.chirps_day(day) = <periodic>/rainfall_chirps/daily/<year>/chirps_<yyyy>_<mm>_<dd>.tif; two days give two paths; the year folder is the day's year.
    Also covered here (by the exact comparison or a pinned example):
    - PA2: paths.modis_layer(product, start, layer) = <periodic>/<product>/<year>/<MOD09A1|MOD16A2GF>_<yyyy>_<mm>_<dd>_<layer>.tif; an unknown product is a KeyError.
    - PA3: paths.lulc_file(y) = <lulc_dir>/lulc_<LULC_VERSION>_<y>_<y+1>.tif.
    """
    paths = Paths.build("/data", "/land")
    base = Path("/data/base_layers/periodic")
    assert paths.chirps_day(day) == base / "rainfall_chirps" / "daily" / f"{day.year}" / f"chirps_{day.year:04d}_{day.month:02d}_{day.day:02d}.tif"
    assert (paths.chirps_day(day) == paths.chirps_day(other)) == (day == other)
    prefix = {"mod09a1": "MOD09A1", "mod16a2gf": "MOD16A2GF"}[product]
    assert paths.modis_layer(product, day, layer) == base / product / f"{day.year}" / f"{prefix}_{day.year:04d}_{day.month:02d}_{day.day:02d}_{layer}.tif"
    with pytest.raises(KeyError):
        paths.modis_layer("mod13", day, layer)
    assert paths.lulc_file(day.year) == Path("/land") / f"lulc_{LULC_VERSION}_{day.year}_{day.year + 1}.tif"


@given(tile=S.TILES)
def test_PA4_tile_paths(tile):
    """PA4. tile_paths(tile).root = <base>/tiles/<tile>; version_dir = root/<METHOD_VERSION>; shared_dir = <base>/<METHOD_VERSION> for every region; region_key is
    'india' with no tile and the tile name with one; status_file and lock_file are in <base> whatever the region (one lock for all).
    Also covered here (by the exact comparison or a pinned example):
    - PA6: Paths.build(data_dir, lulc_dir=None): lulc_dir is data_dir / the configured LULC folder relative to DATA_DIR when it lies under DATA_DIR, otherwise the configured folder as it is. Observation of the fallback.
    """
    with plumbing_world() as w:
        base = w.data_dir / "base_layers" / "drought"
        india, tiled = w.paths, w.tile_paths(tile)
        assert india.base == tiled.base == base
        assert india.root == base and tiled.root == base / "tiles" / tile
        assert india.version_dir == base / METHOD_VERSION and tiled.version_dir == base / "tiles" / tile / METHOD_VERSION
        assert india.shared_dir == tiled.shared_dir == base / METHOD_VERSION
        assert india.region_key == "india" and tiled.region_key == tile
        assert india.status_file == tiled.status_file == base / "status.json" and india.lock_file == tiled.lock_file == base / ".lock"


def test_PA6_lulc_folder_default(tmp_path):
    try:
        under = DATA_DIR / LULC_BASE_DIR.relative_to(DATA_DIR)
    except ValueError:
        under = None
    assert Paths.build(DATA_DIR).lulc_dir == LULC_BASE_DIR
    assert Paths.build(tmp_path).lulc_dir == (tmp_path / LULC_BASE_DIR.relative_to(DATA_DIR) if under else LULC_BASE_DIR)
    assert Paths.build(tmp_path, tmp_path / "land").lulc_dir == tmp_path / "land"


def put_manifest(w, content):
    (w.data_dir / "lulc").mkdir(exist_ok=True)
    (w.data_dir / "lulc" / "temporal_correction_manifest.json").write_text(content)


@pytest.mark.parametrize("content", [None, "", "not json", "{", "{}", '{"years": {}}', '{"years": {"2023": {}}}'])
def test_PA5_lulc_manifest_unreadable(content):
    """PA5. paths.lulc_status(y): 'final' / 'provisional' from temporal_correction_manifest.json {'years': {'2023': {'status': ...}}}; None for a year not listed, a
    missing file, or invalid JSON (no error)."""
    with plumbing_world() as w:
        if content is not None:
            put_manifest(w, content)
        assert w.paths.lulc_status(2023) is None


@pytest.mark.parametrize("content", ["[1]", '{"years": []}'])
def test_PA5_pinned_wrong_shape(content):
    """A manifest of the wrong shape (a list, or years as a list) is not caught: lulc_status raises AttributeError. Only the temporal-correction API writes
    the file; pinned so that a change is noticed."""
    with plumbing_world() as w:
        put_manifest(w, content)
        with pytest.raises(AttributeError):
            w.paths.lulc_status(2023)


@given(years=st.dictionaries(st.integers(2017, 2026).map(str), st.sampled_from(["final", "provisional"]), max_size=5), year=st.integers(2017, 2026))
def test_PA5_lulc_manifest(years, year):
    with plumbing_world() as w:
        put_manifest(w, json.dumps({"years": {y: {"status": s} for y, s in years.items()}}))
        assert w.paths.lulc_status(year) == years.get(str(year))


def test_PA7_outputs_apart_from_inputs():
    """PA7. No output path (status, lock, versioned folders) is under periodic/ (the inputs), so clearing outputs can never delete an input."""
    with plumbing_world() as w:
        for paths in (w.paths, w.tile_paths("h25v07")):
            outputs = [paths.base, paths.root, paths.version_dir, paths.shared_dir, paths.status_file, paths.lock_file]
            outputs += [p for stage in oracle.STAGES for season in (2017, 2023) for p in pipeline.season_outputs(paths, stage, season)]
            assert all(paths.periodic not in p.parents and p != paths.periodic for p in outputs)
            assert all(paths.base == p or paths.base in p.parents for p in outputs)


