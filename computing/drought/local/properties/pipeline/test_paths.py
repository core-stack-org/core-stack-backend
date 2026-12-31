"""Where every file lives (primer 2.11; config.Paths).

Paths(data_dir, lulc_dir, region): data_dir/base_layers/periodic holds the inputs (rainfall_chirps/daily/<year>/chirps_<yyyy_mm_dd>.tif; <product>/<year>/
<PREFIX>_<yyyy_mm_dd>_<layer>.tif for MOD09A1 and MOD16A2GF; modis_india_mask.tif); data_dir/base_layers/drought is the output folder (status.json, .lock,
<version>/ shared by all regions: rain, mws watersheds; tiles/<tile>/<version>/ for a tile run). Land cover: <lulc_dir>/lulc_<version>_<year>_<year+1>.tif with
temporal_correction_manifest.json beside it (a year is 'final' or 'provisional'). region_key is 'india' or the tile.
Start from: S.SEASONS, S.TILES; world.plumbing_world().paths and .tile_paths().
"""
import datetime as dt

import pytest
from hypothesis import given, strategies as st

from computing.drought.local import config
from computing.drought.local.properties.pipeline import strategies as S
from computing.drought.local.properties.pipeline.world import plumbing_world
from computing.drought.local.properties.scaffold import to_write


@to_write
@given(day=st.dates(min_value=dt.date(1981, 1, 1), max_value=dt.date(2030, 12, 31)))
def test_PA1_file_layout(day):
    """PA1. paths.chirps_day(day) = <periodic>/rainfall_chirps/daily/<year>/chirps_<yyyy>_<mm>_<dd>.tif; two days give two paths; the year folder is the day's year.
    Also covered here (by the exact comparison or a pinned example):
    - PA2: paths.modis_layer(product, start, layer) = <periodic>/<product>/<year>/<MOD09A1|MOD16A2GF>_<yyyy>_<mm>_<dd>_<layer>.tif; an unknown product is a KeyError.
    - PA3: paths.lulc_file(y) = <lulc_dir>/lulc_<LULC_VERSION>_<y>_<y+1>.tif.
    """


@to_write
@given(tile=S.TILES)
def test_PA4_tile_paths(tile):
    """PA4. tile_paths(tile).root = <base>/tiles/<tile>; version_dir = root/<METHOD_VERSION>; shared_dir = <base>/<METHOD_VERSION> for every region; region_key is
    'india' with no tile and the tile name with one; status_file and lock_file are in <base> whatever the region (one lock for all).
    Also covered here (by the exact comparison or a pinned example):
    - PA6: Paths.build(data_dir, lulc_dir=None): lulc_dir is data_dir / the configured LULC folder relative to DATA_DIR when it lies under DATA_DIR, otherwise the configured folder as it is. Observation of the fallback.
    """


@to_write
def test_PA5_lulc_manifest():
    """PA5. paths.lulc_status(y): 'final' / 'provisional' from temporal_correction_manifest.json {'years': {'2023': {'status': ...}}}; None for a year not listed, a
    missing file, or invalid JSON (no error)."""


@to_write
def test_PA7_outputs_apart_from_inputs():
    """PA7. No output path (status, lock, versioned folders) is under periodic/ (the inputs), so clearing outputs can never delete an input."""


