"""What a re-run deletes (primer 2.11; pipeline.season_outputs, clear_outputs).

pipeline.season_outputs(paths, stage, season): the files a stage writes for one season ALONE (rain 1, cropland 1, vegetation 1, mai 1,
classify 3: labels, summary and the published copy, mws 1). pipeline.clear_outputs(paths, stages, seasons) deletes those files for the stages and
seasons and returns the ones it deleted; files that several seasons share are kept (weekly rain and onset inputs, the 2017-2024 normal, the yearly
window maxima, the copy of the watersheds), so the stage makes the season's files again and the later stages follow.
Use world.py: put_season_outputs(stage, season), put_shared_files(), shared_files(), tile_paths().
Start from: S.STAGES, S.SEASONS; oracle.STAGES, oracle.FILES_PER_STAGE.
"""
from pathlib import Path

import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

from computing.drought.local import pipeline
from computing.drought.local.properties.pipeline import oracle, strategies as S
from computing.drought.local.properties.pipeline.world import plumbing_world
from computing.drought.local.properties.scaffold import to_write

SLOW = settings(max_examples=20, deadline=None, suppress_health_check=list(HealthCheck))
SEASONS_IN_WORLD = [2022, 2023]


# A written example, to set the pattern: it deletes the chosen stages' files for the chosen seasons and nothing else.
@SLOW
@given(stages=st.lists(st.sampled_from(oracle.STAGES), unique=True), seasons=st.lists(st.sampled_from(SEASONS_IN_WORLD), unique=True))
def test_OC1_clear_chosen_files(stages, seasons):
    """OC1. With every stage's files for 2022 and 2023 and the shared files in place: exactly the files of (stages x seasons) are deleted and returned;
    every other file, including the shared ones, is still there."""
    with plumbing_world() as w:
        files = {(stage, season): w.put_season_outputs(stage, season) for stage in oracle.STAGES for season in SEASONS_IN_WORLD}
        shared = w.put_shared_files()
        removed = pipeline.clear_outputs(w.paths, stages, seasons)
        gone = {str(f) for (stage, season), fs in files.items() if stage in stages and season in seasons for f in fs}
        assert set(removed) == gone and len(removed) == len(gone)
        assert all(not f.exists() for f in map(Path, gone))
        assert all(f.is_file() for (stage, season), fs in files.items() for f in fs if str(f) not in gone)
        assert all(f.is_file() for f in shared)


@to_write
@pytest.mark.parametrize("stage", oracle.STAGES)
def test_OC2_files_per_stage(stage):
    """OC2. len(season_outputs(paths, stage, season)) == oracle.FILES_PER_STAGE[stage] (classify 3, the others 1); all paths different; different
    seasons give different paths; an unknown stage is a KeyError."""


@to_write
def test_OC3_shared_files_kept():
    """OC3. Clear every stage for every season: world.shared_files() (weekly rain, onset regions and lags, the cropland normal, the window maxima, the
    watersheds copy and pixels) all still exist; none of them is a season_outputs path."""


@to_write
@SLOW
@given(stages=st.lists(st.sampled_from(oracle.STAGES), unique=True), seasons=st.lists(st.sampled_from(SEASONS_IN_WORLD), unique=True))
def test_OC4_missing_files_skipped(stages, seasons):
    """OC4. Start with only some of the files: only those present are returned (and no error for the others); a second clear_outputs returns [].
    Also covered here (by the exact comparison or a pinned example):
    - OC7: clear_outputs(paths, [], seasons) and clear_outputs(paths, stages, []) return [] and delete nothing.
    """


@to_write
@SLOW
@given(stages=st.lists(st.sampled_from(oracle.STAGES), unique=True))
def test_OC5_other_region_untouched(stages):
    """OC5. Files of a tile run (Paths with region 'h25v07', under drought/tiles/h25v07/) are not removed when clearing for the all-India paths, and the
    reverse. (Rain files are shared by every region, under shared_dir.)"""


