"""status.json and what each stage records in it (primer 2.11; store.read_status, update_status; pipeline.run_rain, run_cropland, run_region_stage,
run_classify, run_mws).

status.json (drought/status.json) is {"method_version", "updated_at", "shared": {"rain": {"seasons": {...}}}, "regions": {"india" | tile:
{"seasons": {...done...}, "cropland": {"normal": ..., "seasons": ...}, "vegetation": {...}, "mai": {...}, "mws": {...}}}}. read_status gives {} for a
missing or unreadable file; update_status(paths, change) applies change(status) and writes the file through a temporary file and a rename.
Each run_* records the seasons it finished (keys are the season as a string) and, for new rain, drops the regions' classify and mws records for
those seasons so they are made again. Use world.py (put_status, fake_stages); run the run_* functions with fake_stages or call update_status directly.
Start from: S.status_dicts(), S.SEASONS.
"""
import json

import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

from computing.drought.local import pipeline
from computing.drought.local.properties.pipeline import oracle, strategies as S
from computing.drought.local.properties.pipeline.world import fake_stages, plumbing_world
from computing.drought.local.properties.scaffold import to_write
from computing.drought.local.store import read_status, update_status

SLOW = settings(max_examples=20, deadline=None, suppress_health_check=list(HealthCheck))


@to_write
@pytest.mark.parametrize("content", [None, "", "not json", "[1, 2", "{"])
def test_SF1_unreadable_reads_empty(content):
    """SF1. read_status(paths) == {} when the file is absent, empty, or not valid JSON. (A JSON value that is not an object, such as [1], is returned as
    it is: pin or ask.)"""


@to_write
@SLOW
@given(content=S.status_dicts())
def test_SF2_update_keeps_and_adds(content):
    """SF2. put_status(content); update_status(paths, lambda s: s.setdefault('x', 1)): the file holds the old content plus x, 'method_version' (kept if
    present, 'v1' otherwise) and a new 'updated_at'; no <name>.<pid>.tmp is left in the folder.
    Also covered here (by the exact comparison or a pinned example):
    - SF3: update_status with a change that sets the whole content, then read_status: equal (apart from updated_at); the file is sorted-key JSON.
    - SF10: Two update_status calls one after the other, each adding a key: both keys are in the file.
    - SF12: updated_at parses as an ISO datetime without fractions; a later update gives a value >= the earlier one.
    """


@to_write
@SLOW
@given(seasons=st.lists(S.SEASONS, min_size=1, max_size=3, unique=True))
def test_SF4_new_rain_reclassifies(seasons):
    """SF4. run_rain with a status where regions 'india' and 'h25v07' have the season in 'seasons' and in 'mws': after the run those seasons are gone from
    both regions' 'seasons' and 'mws.seasons'; other seasons stay; the rain stage records each season as a string key with finished_at.
    Also covered here (by the exact comparison or a pinned example):
    - SF9: run_rain removes shared.rain.baselines (from the earlier fixed 1991-2020 normals) and keeps the other keys.
    """


@to_write
def test_SF5_finished_at_kept():
    """SF5. For cropland, vegetation, mai: `if season in written or str(season) not in done`: a runnable season not written this run keeps the finished_at
    it had; one written is stamped again; one never recorded is stamped. The cropland normal is recorded once (setdefault) with years 2017-2024."""


@to_write
def test_SF6_files_decide_record():
    """SF6. With fake_stages that do not write the summary file (classify) or layer file (mws): the season is not recorded; with them: classify records
    state 'done', method_version, finished_at and the published path; mws records finished_at and the layer path."""


@to_write
def test_SF7_unrunnable_not_recorded():
    """SF7. fake_stages(runnable={'rain': {2023}}): seasons not runnable are skipped with an info message ('inputs incomplete for ...') and not recorded; with
    none runnable the stage module is not called at all."""


@to_write
def test_SF8_regions_apart():
    """SF8. A tile run records under regions['h25v07'] and the all-India run under regions['india']; shared rain under 'shared' whichever region runs it."""


