"""Checks that the scaffolding itself works, so a failing property test points at the code and not at the helpers.
These run (they are not marked to_write)."""
import math

import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

from computing.drought.local import pipeline, status
from computing.drought.local.grid import blocks, load_grid, tile_window
from computing.drought.local.properties.pipeline import oracle, strategies as S
from computing.drought.local.properties.pipeline.world import MARGIN, SIZE, TILE, fake_stages, plumbing_world

SLOW = settings(max_examples=25, deadline=None, suppress_health_check=list(HealthCheck), database=None)


# ---- strategies ---------------------------------------------------------------------------------------------------------

@SLOW
@given(names=S.stage_names(with_unknown=True))
def test_stage_names_with_unknown(names):
    assert oracle.stage_list(names) is None


@SLOW
@given(names=S.stage_names())
def test_stage_names_valid(names):
    assert oracle.stage_list(names) is not None


@SLOW
@given(masks=S.masks())
def test_masks_are_2d_booleans(masks):
    assert masks.ndim == 2 and masks.dtype == bool


@SLOW
@given(content=S.status_dicts())
def test_status_dicts_shape(content):
    assert "shared" in content and all("seasons" in region for region in content["regions"].values())


# ---- the oracle ----------------------------------------------------------------------------------------------------------

def test_oracle_sinusoidal():
    for lon, lat in ((78.0, 20.0), (68.1, 8.2), (97.4, 35.5)):
        x, y = oracle.sinusoidal_xy(lon, lat)
        back = oracle.lonlat(x, y)
        assert back == pytest.approx((lon, lat), abs=1e-9)
    assert oracle.sinusoidal_xy(78.0, 0.0)[0] > oracle.sinusoidal_xy(78.0, 40.0)[0]


def test_oracle_stage_list():
    assert oracle.stage_list(["mws", " Classify", "rain", "rain", ""]) == ["rain", "classify", "mws"]
    assert oracle.stage_list(["rain", "foo"]) is None and oracle.stage_list([]) == []


def test_the_oracle_states_of_a_season():
    assert oracle.season_state({"state": "done"}, True, False, []) == oracle.DONE
    assert oracle.season_state({"state": "done"}, False, False, []) == oracle.OUTDATED
    assert oracle.season_state({"state": "done"}, True, True, []) == oracle.OUTDATED
    assert oracle.season_state({}, True, False, ["x"]) == oracle.WAITING and oracle.season_state({}, True, False, []) == oracle.READY


# ---- the world ------------------------------------------------------------------------------------------------------------

def test_mask_tile_and_blocks():
    with plumbing_world() as w:
        w.put_mask()
        grid = load_grid(w.paths)
        window = tile_window(grid, TILE)
        assert (window.col_off, window.row_off, window.width, window.height) == (MARGIN, MARGIN, SIZE - MARGIN, SIZE - MARGIN)
        assert [(b.row_off, b.col_off) for b in blocks(grid, size=20)] == oracle.block_origins((0, 0, SIZE, SIZE), 20)


def test_world_ready_or_waiting():
    with plumbing_world() as w:
        w.put_inputs(2023)
        assert [(s, st) for s, st, _ in w.states([2023])] == [(2023, "ready")]
        assert all(status.stage_can_run(w.paths, stage, 2023) for stage in status.STAGE_INPUTS)
    with plumbing_world() as w:
        w.put_inputs(2023, skip=("chirps",))
        ((season, state, detail),) = w.states([2023])
        assert state == "waiting" and "CHIRPS" in detail
        assert not status.stage_can_run(w.paths, "rain", 2023) and status.stage_can_run(w.paths, "cropland", 2023)


def test_world_output_files():
    with plumbing_world() as w:
        files = [f for stage in oracle.STAGES for f in w.put_season_outputs(stage, 2023)]
        shared = w.put_shared_files()
        assert len(files) == sum(oracle.FILES_PER_STAGE.values()) and not (set(files) & set(shared))
        assert all(f.is_file() for f in files + shared)


def test_fake_stages_run():
    with plumbing_world() as w:
        w.put_mask()
        w.put_inputs(2023)
        with fake_stages(w) as calls:
            summary = pipeline.run_pipeline(seasons=[2023], data_dir=w.data_dir, lulc_dir=w.data_dir / "lulc")
        assert [stage for stage, _ in calls] == oracle.STAGES and all(seasons == [2023] for _, seasons in calls)
        assert summary["seasons"] == [2023] and summary["region"] == "india" and summary["removed"] == []
        record = w.paths.status_file.read_text()
        assert '"2023"' in record and '"state": "done"' in record
