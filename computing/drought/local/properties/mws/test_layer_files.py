"""The whole season layer on a tiny world: rows, columns, freshness, regions (primer 2.9; mws.season_layer, write_layer, is_current, run).

Use world.py: mws_world(season) -> w; w.put_watersheds(layout); w.put_inputs(rain=..., cropland_=..., indicators=...); w.run_season();
w.read_layer() -> {uid: properties}; w.watersheds() for the pixels. Each test writes small files: use settings(max_examples=10, deadline=None).
"""
import numpy as np
import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

from computing.drought.local import mws
from computing.drought.local.properties.mws import oracle, strategies as S
from computing.drought.local.properties.mws.world import column, mws_world, rect
from computing.drought.local.properties.scaffold import to_write

SLOW = settings(max_examples=10, deadline=None, suppress_health_check=list(HealthCheck))


@to_write
@SLOW
@given(layout=S.layouts())
def test_LF1_rows_and_columns(layout):
    """LF1. read_layer has exactly the uids of the layout (none missing, none twice), in the file's order, each with uid, area_in_ha, bacode, sbcode,
    wsconc as in watersheds.gpkg and the same geometry.
    Also covered here (by the exact comparison or a pinned example):
    - The names are mws.COLUMNS (with <y> and <k> filled) + the 10 WINDOW_COLUMNS x 20 dates + the 2 causality columns; nothing else; mws.geoserver_column is True for the season columns and monthly_rainfall_deviation_<date> and false for the rest; causality_column for the 2.
    - run_season twice on the same world: identical values for every column (written_at and the file time differ).
    """


@to_write
def test_LF3_tags_and_currency():
    """LF3. mws.is_current True after run_season; False after any input file is rewritten (inputs_written_at changes), after the watersheds are
    rebuilt (built_at), when the layout tag differs from mws.LAYOUT, and when the file is missing.
    Also covered here (by the exact comparison or a pinned example):
    - Tags: method_version, manual, season, layout (mws.LAYOUT), region ('india' or the tile), rain_normal_years '1981-<season-1>', classes '0 none, 1 mild, 2 moderate, 3 severe', inputs_written_at (the inputs' written_at tags + the watersheds' built_at).
    """


@to_write
def test_LF5_inputs_ready():
    """LF5. mws.inputs_ready needs the season's rain/cropland/vegetation/moisture files, the weekly rain of every year from 1981 to the year before,
    and moisture.is_current (window ET and PET present); leave one out: not ready."""


@to_write
def test_LF7_tile_run():
    """LF7. With a region on Paths: layer rows are the MWS whose pixels are all in the tile; an MWS cut by the tile edge has no row and no partial values
    (the same as PX11, seen in the layer).
    Also covered here (by the exact comparison or a pinned example):
    - mws.Watersheds with a region window and paths.region set: an MWS with pixels both in and out of the region is dropped; one wholly inside is kept with its pixels' row/col relative to the region; position is -1 for the dropped. (Needs Paths with a region: Paths.build(..., region='h25v07'); world.py would need a small extension.)
    """


@to_write
def test_LF8_build_watersheds():
    """LF8. mws.build_watersheds (needs the hydrology tehsil files and geopandas): two files with the same uid: the first copy is kept; a
    self-intersecting polygon is repaired (buffer(0)); an empty geometry after repair is dropped; a file not in EPSG:4326 raises ValueError.
    Needs a small hydrology folder in the world: ask whether to extend world.py."""
