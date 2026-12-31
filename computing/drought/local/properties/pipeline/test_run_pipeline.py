"""run_pipeline with the stages replaced by recorders (primer 2.11; pipeline.run_pipeline, run_rain, run_cropland, run_region_stage, run_classify, run_mws).

world.fake_stages(world, runnable=None, summaries=None) replaces each stage module's run() (and status.stage_can_run) by a function that records
(stage, seasons), writes the files classify and mws are checked for, and returns what the real one does, so the whole runner can be exercised with a tiny mask
file and no data: put_mask(), then pipeline.run_pipeline(seasons=[...], data_dir=w.data_dir, lulc_dir=w.data_dir / 'lulc', tile=...).
Start from: S.SEASON_LISTS, S.stage_names(); oracle.STAGES.
"""
import json
from unittest import mock

import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

from rasterio.windows import Window

from computing.drought.local import classify, mws, pipeline, store
from computing.drought.local.properties.pipeline import oracle, strategies as S
from computing.drought.local.properties.pipeline.world import fake_stages, plumbing_world

SLOW = settings(max_examples=15, deadline=None, suppress_health_check=list(HealthCheck))


def run(w, **kwargs):
    return pipeline.run_pipeline(data_dir=w.data_dir, lulc_dir=w.data_dir / "lulc", **kwargs)


def status_of(w):
    return json.loads(w.paths.status_file.read_text())


@SLOW
@given(seasons=S.SEASON_LISTS)
def test_RP1_stages_in_order(seasons):
    """RP1. fake_stages calls == [('rain', S), ('cropland', S), ('vegetation', S), ('mai', S), ('classify', S), ('mws', S)] with S the sorted unique seasons."""
    with plumbing_world() as w:
        w.put_mask()
        with fake_stages(w) as calls:
            run(w, seasons=seasons)
        assert calls == [(stage, sorted(set(seasons))) for stage in oracle.STAGES]


@SLOW
@given(data=st.data())
def test_RP3_unrunnable_seasons_left_out(data):
    """RP3. fake_stages(runnable={'rain': {2022}, 'cropland': {2022, 2023}, ...}): rain is called with [2022] only, cropland with both; a stage whose runnable set
    is empty has no call; the other stages are unaffected."""
    seasons = [2021, 2022, 2023]
    runnable = {stage: set(data.draw(st.lists(st.sampled_from(seasons), unique=True))) for stage in oracle.STAGES}
    with plumbing_world() as w:
        w.put_mask()
        with fake_stages(w, runnable=runnable) as calls:
            run(w, seasons=seasons)
        assert calls == [(stage, [s for s in seasons if s in runnable[stage]]) for stage in oracle.STAGES if runnable[stage]]
        status = status_of(w) if w.paths.status_file.exists() else {}
    assert set(status.get("shared", {}).get("rain", {}).get("seasons", {})) == {str(s) for s in runnable["rain"]}
    india = status.get("regions", {}).get("india", {})
    for stage in ("cropland", "vegetation", "mai", "mws"):
        assert set(india.get(stage, {}).get("seasons", {})) == {str(s) for s in runnable[stage]}
    assert set(india.get("seasons", {})) == {str(s) for s in runnable["classify"]}


@SLOW
@given(seasons=S.SEASON_LISTS)
def test_RP4_status_after_a_run(seasons):
    """RP4. After a run: status.json has shared.rain.seasons and regions.india.{cropland, vegetation, mai, mws}.seasons and regions.india.seasons (classify, state 'done')
    for each season run; summary['states'] has one entry per season (see ST9, SF4-SF8)."""
    wanted = {str(s) for s in seasons}
    with plumbing_world() as w:
        w.put_mask()
        with fake_stages(w):
            summary = run(w, seasons=seasons)
        status = status_of(w)
        published = {s: str(classify.published_file(w.paths, s)) for s in seasons}
        layers = {s: str(mws.layer_file(w.paths, s)) for s in seasons}
    assert set(status["shared"]["rain"]["seasons"]) == wanted and status["method_version"] == "v1"
    india = status["regions"]["india"]
    for stage in ("cropland", "vegetation", "mai"):
        assert set(india[stage]["seasons"]) == wanted and all("finished_at" in v for v in india[stage]["seasons"].values())
    assert india["cropland"]["normal"]["years"] == "2017-2024"
    assert set(india["seasons"]) == wanted and set(india["mws"]["seasons"]) == wanted
    for season in seasons:
        done = india["seasons"][str(season)]
        assert done["state"] == "done" and done["method_version"] == "v1" and done["published"] == published[season]
        assert india["mws"]["seasons"][str(season)]["layer"] == layers[season]
    assert [entry["season"] for entry in summary["states"]] == sorted(set(seasons))


@SLOW
@given(stages=st.lists(st.sampled_from(oracle.STAGES), min_size=1, unique=True), data=st.data(), seasons=st.lists(st.sampled_from([2022, 2023]), min_size=1, unique=True))
def test_RP5_rerun_clears_then_remakes(stages, data, seasons):
    """RP5. Put classify and mws files for 2023; run_pipeline(stages='classify,mws', rerun_stages='classify'): summary['removed'] lists the 3 classify files; the
    fake classify recreates them; the mws file is not removed (not in rerun) but mws runs again."""
    rerun = data.draw(st.lists(st.sampled_from(stages), unique=True))
    with plumbing_world() as w:
        w.put_mask()
        files = {(stage, season): w.put_season_outputs(stage, season) for stage in oracle.STAGES for season in (2022, 2023)}
        with fake_stages(w) as calls:
            summary = run(w, seasons=seasons, stages=",".join(stages), rerun_stages=",".join(rerun))
        cleared = {f for (stage, season), fs in files.items() if stage in rerun and season in seasons for f in fs}
        assert sorted(summary["removed"]) == sorted(str(f) for f in cleared) and summary["rerun_stages"] == [s for s in oracle.STAGES if s in rerun]
        assert calls == [(stage, sorted(seasons)) for stage in oracle.STAGES if stage in stages]
        for (stage, season), fs in files.items():
            for f in fs:
                if f in cleared:
                    assert f.exists() == (stage in ("classify", "mws"))       # only these two fakes write their files again
                else:
                    assert f.is_file()


@SLOW
@given(tile=st.booleans(), seasons=S.SEASON_LISTS)
def test_RP6_tile_run(tile, seasons):
    """RP6. run_pipeline(tile='h25v07'): summary['region'] == 'h25v07'; the stages get the window (10, 10, 30, 30) of the world's grid (fake records its region
    argument), the all-India run gets the whole grid; the status record is under regions['h25v07']."""
    key = "h25v07" if tile else "india"
    window = Window(10, 10, 30, 30) if tile else Window(0, 0, 40, 40)
    with plumbing_world() as w:
        w.put_mask()
        with fake_stages(w) as calls:
            summary = run(w, seasons=seasons, tile="h25v07" if tile else None, workers=3)
        status = status_of(w)
    assert summary["region"] == key and set(status["regions"]) == {key}
    args = dict(calls.args)
    assert args["rain"] == (3,)
    for stage in ("cropland", "vegetation", "mai", "classify"):
        assert args[stage] == (window, 3)
    grid, region = args["mws"]
    assert region == window and grid.width == grid.height == 40
    assert set(status["shared"]["rain"]["seasons"]) == {str(s) for s in seasons}


def test_RP7_refused_while_locked():
    """RP7. With run_lock held: run_pipeline raises RunInProgress, no stage is called, and status.json is not created or changed."""
    with plumbing_world() as w:
        w.put_mask()
        with store.run_lock(w.paths), fake_stages(w) as calls:
            with pytest.raises(store.RunInProgress):
                run(w, seasons=[2023])
            assert store.run_in_progress(w.paths) and calls == [] and not w.paths.status_file.exists()
            w.put_status({"method_version": "v1", "regions": {"india": {}}})
            before = w.paths.status_file.read_bytes()
            with pytest.raises(store.RunInProgress):
                run(w, seasons=[2023], rerun_stages="rain")
            assert calls == [] and w.paths.status_file.read_bytes() == before
        assert not store.run_in_progress(w.paths)


def test_RP8_missing_mask_stops_run():
    """RP8. No modis_india_mask.tif: FileNotFoundError from load_grid (before the lock); no stage called; no files created in drought/ except what not_writable
    needs (nothing)."""
    with plumbing_world() as w:
        with fake_stages(w) as calls:
            with pytest.raises(FileNotFoundError, match="modis_india_mask.tif"):
                run(w, seasons=[2023], stages="rain", rerun_stages="rain")
        assert calls == [] and not w.paths.base.exists()


def test_RP9_failed_stage_frees_lock():
    """RP9. The classify fake raises: the exception propagates, the lock is free afterwards (run_in_progress False), rain/cropland/vegetation/mai are recorded in
    status.json, classify and mws are not."""
    with plumbing_world() as w:
        w.put_mask()
        with fake_stages(w) as calls, mock.patch.object(classify, "run", side_effect=RuntimeError("boom")):
            with pytest.raises(RuntimeError, match="boom"):
                run(w, seasons=[2022, 2023])
        assert not store.run_in_progress(w.paths) and [stage for stage, _ in calls] == ["rain", "cropland", "vegetation", "mai"]
        status = status_of(w)
        with fake_stages(w) as again:                     # the next run can take the lock
            run(w, seasons=[2022, 2023])
        assert [stage for stage, _ in again] == oracle.STAGES
    assert set(status["shared"]["rain"]["seasons"]) == {"2022", "2023"}
    assert set(status["regions"]["india"]) == {"cropland", "vegetation", "mai"}


@SLOW
@given(seasons=S.SEASON_LISTS)
def test_RP10_nothing_new_keeps_times(seasons):
    """RP10. A second run with the fakes returning [] (nothing written because everything is current): finished_at values in status.json are unchanged for seasons
    already recorded; the summary is the same. (The real stages skip current files themselves: mws.is_current, share_current, season_is_current.)"""
    def stamp(node, value):
        """Every finished_at of the status set to value."""
        if isinstance(node, dict):
            return {k: value if k == "finished_at" else stamp(v, value) for k, v in node.items()}
        return node

    def stamps(node):
        found = []
        if isinstance(node, dict):
            for k, v in node.items():
                found += [v] if k == "finished_at" else stamps(v)
        return found

    old = "2000-01-01T00:00:00"
    with plumbing_world() as w:
        w.put_mask()
        with fake_stages(w):
            first = run(w, seasons=seasons)
        w.paths.status_file.write_text(json.dumps(stamp(status_of(w), old)))
        with fake_stages(w, written=False) as calls:
            second = run(w, seasons=seasons)
        quiet = stamps(status_of(w))
        with fake_stages(w, written=True):                # the same run when the stages did write: the times move
            run(w, seasons=seasons)
        busy = stamps(status_of(w))
    assert [stage for stage, _ in calls] == oracle.STAGES
    assert {k: v for k, v in second.items() if k != "states"} == {k: v for k, v in first.items() if k != "states"}
    assert [(e["season"], e["state"]) for e in second["states"]] == [(e["season"], e["state"]) for e in first["states"]]   # the detail holds the finished time
    assert quiet and all(t == old for t in quiet)
    assert sum(t == old for t in busy) == 1 and len(busy) > 1             # only the cropland normal keeps its time, as it is made once

