"""Which inputs a season needs, and whether it is done, outdated, ready or waiting (primer 2.11; status.season_states, season_gaps, baseline_gaps,
stage_can_run, missing_chirps_days, missing_composites).

A season needs: CHIRPS days from 1981 to the year before (the normal) and weeks 19-43 of the season; MOD09A1 composites (b01, b02, b06, state) of the season
weeks for every year 2000 .. season (the VCI history); MOD16A2GF (ET, PET) of the season; LULC of 2017-2024 and of the season; the onset regions file (or the
boundary files it is made from). A composite missing at NASA (manifest.json 'missing_at_source') is not counted missing. A stage can run when the
season lacks none of THAT stage's inputs (status.STAGE_INPUTS). season_states(paths, seasons) -> [(season, state, detail)]:
    done      finished with this method version and its cropland made from the current land cover      (detail: finished <time>; MWS layer done / not made yet)
    outdated  finished but with another method version, or from other land cover                        (detail says which)
    waiting   a needed input is missing                                                                  (detail names each gap, and the stages done)
    ready     all inputs present
Use world.py: put_inputs(season, skip=(...)), put_status(...), states(...) (clears the directory cache first). A full world takes about 0.7 s: use few examples.
Start from: oracle.INPUTS, oracle.STAGE_NEEDS, oracle.INPUT_WORDS, oracle.season_state.
"""
import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

from computing.drought.local import status
from computing.drought.local.properties.pipeline import oracle, strategies as S
from computing.drought.local.properties.pipeline.world import plumbing_world
from computing.drought.local.properties.scaffold import to_write

SLOW = settings(max_examples=8, deadline=None, suppress_health_check=list(HealthCheck))
SEASON = 2023


# A written example, to set the pattern: a season lacking one input waits for it and says so, and only the stages that need that input cannot run.
@pytest.mark.parametrize("missing", oracle.INPUTS)
def test_SS1_missing_input_waits(missing):
    """SS1. A world with every input except `missing`: state 'waiting', the detail mentions that input (CHIRPS, MOD09A1, MOD16A2GF, the LULC file, the onset
    regions), and stage_can_run is False exactly for the stages whose inputs (oracle.STAGE_NEEDS) include it."""
    with plumbing_world() as w:
        w.put_inputs(SEASON, skip=(missing,))
        ((season, state, detail),) = w.states([SEASON])
        assert state == oracle.WAITING and oracle.INPUT_WORDS[missing] in detail
        blocked = {stage for stage in oracle.STAGES if not status.stage_can_run(w.paths, stage, SEASON)}
        assert blocked == {stage for stage, needs in oracle.STAGE_NEEDS.items() if missing in needs}


@to_write
def test_SS2_ready_and_stages_done():
    """SS2. put_inputs only: 'ready', detail 'all inputs present'. After put_status with rain done: detail adds '; stages done: rain'; with cropland too:
    'rain, cropland'. (stages_done reads shared rain and the region's cropland, vegetation, mai, mws.)
    Also covered here (by the exact comparison or a pinned example):
    - SS7: With temporal_correction_manifest.json marking the season 'provisional': '; LULC provisional' at the end of the detail (done and ready); 'final' adds nothing.
    - SS13: A done season: '...; MWS layer done' when the region's 'mws' record has the season, '...; MWS layer not made yet' otherwise.
    """


@to_write
@SLOW
@given(seasons=st.lists(st.integers(2017, 2023), min_size=1, max_size=4, unique=True))
def test_SS3_one_state_per_season(seasons):
    """SS3. season_states(paths, seasons) has one row per season, in the order given (not sorted); with no seasons it covers FIRST_SEASON (2017) to the
    current year.
    Also covered here (by the exact comparison or a pinned example):
    - SS14: An empty data folder: every season 'waiting' (every folder missing reads as empty). Observation: status._listdir is cached, so files put after a first listing are not seen until status._listdir.cache_clear() (run_pipeline clears it at the start, so a long-lived worker sees new downloads); world.states() clears it.
    """


@to_write
def test_SS4_done_needs_version():
    """SS4. Region record {'state': 'done', 'method_version': 'v0'} while METHOD_VERSION is 'v1': 'outdated', detail 'made with v0, now v1'; with 'v1':
    'done', detail starts 'finished <time>'. oracle.season_state is the table."""


@to_write
def test_SS5_other_land_cover_outdated():
    """SS5. Done record, but the share file's 'lulc' tag differs from the current stamp (LULC replaced after it was made): 'outdated', detail
    'made from other LULC files; the next run makes its cropland, classes and MWS layer again'. A missing LULC file is not 'outdated': the season waits."""


@to_write
def test_SS6_other_version_counts_nothing():
    """SS6. status.json with method_version 'v0' and a season 'done': that season is 'ready' or 'waiting' like one never run (status read as {}).
    Also covered here (by the exact comparison or a pinned example):
    - SF11: status.season_states with method_version 'v0' in the file and a season 'done' in it: the season is not done (the status is read as empty).
    """


@to_write
def test_SS8_missing_composites():
    """SS8. No MOD16A2GF composite at all for the season: 'MOD16A2GF <year>: not published yet (NASA releases a year in Jan-Feb of the next)'; some missing:
    'N composites missing'; all present: no gap.
    Also covered here (by the exact comparison or a pinned example):
    - SS9: missing_composites with manifest.json 'missing_at_source' {<start iso date>: ...}: that start is not in the list; one not downloaded and not in the manifest is. A composite counts as present only when ALL its layers (b01, b02, b06, state / ET, PET) are there.
    """


@to_write
def test_SS10_chirps_gaps():
    """SS10. Remove 3 days of 1990 and 2 days of week 30 of the season: two messages, 'CHIRPS 1981-2022 record: 3 days missing' and 'CHIRPS: 2 days missing
    up to <28 Oct>'; singular 'day' for one. (missing_chirps_days counts days whose file name is not in the folder listing.)"""


@to_write
def test_SS11_vci_history_gaps():
    """SS11. Remove 2 composites of 2005 and 1 of 2010: 'MOD09A1: 2 composites in 2005, 1 composite in 2010 missing'; a season before 2000 does not exist."""


@to_write
@settings(max_examples=30, deadline=None, suppress_health_check=list(HealthCheck))
@given(missing=st.sets(st.sampled_from(oracle.INPUTS)))
def test_SS12_stage_can_run(missing):
    """SS12. Patch status.baseline_gaps and status.season_gaps to return a gap for each input in `missing`: stage_can_run(stage) == not (missing &
    oracle.STAGE_NEEDS[stage]) for all six stages."""


