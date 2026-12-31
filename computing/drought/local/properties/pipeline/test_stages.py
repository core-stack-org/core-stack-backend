"""The stages and the arguments of a run (primer 2.11; pipeline.stage_list, STAGES, run_pipeline).

pipeline.STAGES = rain, cropland, vegetation, mai, classify, mws, in run order. pipeline.stage_list(value) takes a list or a comma-separated
string, in any case with spaces, and returns the valid stages in RUN ORDER without duplicates; unknown names raise ValueError naming them.
run_pipeline(seasons, stages, rerun_stages, tile, workers, data_dir, lulc_dir): rerun_stages must be among the stages run; seasons default 2017
to this year; the stages default to all; it returns a summary (seasons, stages, rerun_stages, removed, region, states).
Start from: S.stage_names(with_unknown=...), S.SEASON_LISTS, S.TILES / S.BAD_TILES; oracle.stage_list.
"""
import datetime as dt
import os
from unittest import mock

import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

from computing.drought.local import pipeline, status
from computing.drought.local.properties.pipeline import oracle, strategies as S
from computing.drought.local.properties.pipeline.world import fake_stages, plumbing_world

SLOW = settings(max_examples=15, deadline=None, suppress_health_check=list(HealthCheck))


# A written example, to set the pattern: whatever order, case, spaces and repeats, the valid stages come back once each in run order.
@given(names=S.stage_names())
def test_ST1_stages_in_run_order(names):
    """ST1. stage_list(names) equals oracle.stage_list(names) for a list and for the same names joined by commas; blanks are dropped; the result is
    a sublist of pipeline.STAGES."""
    assert pipeline.stage_list(names) == oracle.stage_list(names)
    assert pipeline.stage_list(",".join(names)) == oracle.stage_list(names)


@given(names=S.stage_names(with_unknown=True))
def test_ST2_unknown_stage_refused(names):
    """ST2. ValueError whose message lists the unknown names (sorted, lower case) and the available stages in run order; nothing is returned for a partly
    valid list, whether the names come as a list or as one comma-separated string. (The oracle returns None for the same lists.)
    Also covered here (by the exact comparison or a pinned example):
    - ST3: stage_list([]), stage_list(''), stage_list(' , ') are []; (run_pipeline reads an empty value as 'all' because it tests `if stages`).
    """
    unknown = sorted({n.strip().lower() for n in names if n.strip()} - set(oracle.STAGES))
    assert unknown and oracle.stage_list(names) is None
    for value in (names, ",".join(names)):
        with pytest.raises(ValueError) as error:
            pipeline.stage_list(value)
        message = str(error.value)
        assert all(name in message for name in unknown + oracle.STAGES)
        assert [message.index(name) for name in unknown] == sorted(message.index(name) for name in unknown)
    assert pipeline.stage_list([]) == pipeline.stage_list("") == pipeline.stage_list(" , ") == []


def test_ST4_order_follows_inputs():
    """ST4. STAGES == [rain, cropland, vegetation, mai, classify, mws]; classify comes after the four stages whose outputs it reads (status.STAGE_INPUTS
    of classify = the inputs of all four) and mws after classify; STAGE_INPUTS has exactly the keys of STAGES."""
    assert pipeline.STAGES == oracle.STAGES == ["rain", "cropland", "vegetation", "mai", "classify", "mws"]
    assert set(status.STAGE_INPUTS) == set(pipeline.STAGES)
    earlier = pipeline.STAGES[:4]
    assert status.STAGE_INPUTS["classify"] == set().union(*(status.STAGE_INPUTS[s] for s in earlier))
    assert status.STAGE_INPUTS["mws"] == status.STAGE_INPUTS["classify"]
    assert all(pipeline.STAGES.index(s) < pipeline.STAGES.index("classify") < pipeline.STAGES.index("mws") for s in earlier)


def test_ST5_rerun_within_stages():
    """ST5. run_pipeline(stages='rain', rerun_stages='mws') raises ValueError naming mws, before anything is deleted or locked (files of mws for the
    seasons still exist afterwards, and there is no lock file and no status file)."""
    with plumbing_world() as w:
        files = [f for season in (2022, 2023) for f in w.put_season_outputs("mws", season)]
        for rerun in ("mws", "mws,rain", "classify, mws"):
            with pytest.raises(ValueError, match="mws"):
                pipeline.run_pipeline(seasons=[2022, 2023], stages="rain", rerun_stages=rerun, data_dir=w.data_dir, lulc_dir=w.data_dir / "lulc")
        assert all(f.is_file() for f in files)
        assert not w.paths.lock_file.exists() and not w.paths.status_file.exists()


@SLOW
@given(seasons=S.SEASON_LISTS, as_text=st.booleans(), workers=st.one_of(st.none(), st.integers(1, 5)))
def test_ST6_default_seasons_and_summary(seasons, as_text, workers):
    """ST6. run_pipeline(seasons=...) reports sorted(set(int(s))) (strings of digits accepted); with fake_stages every stage is called with that list.
    Also covered here (by the exact comparison or a pinned example):
    - ST7: summary['seasons'] == range(FIRST_SEASON, today.year + 1); summary['stages'] == STAGES; rerun_stages [] and removed [].
    - ST9: summary['states'] is [{'season', 'state', 'detail'}] for the seasons in order; workers default min(16, cpu_count) and are what the stages get (fake stage records its extra argument).
    """
    given_seasons = [str(s) for s in seasons] if as_text else seasons
    with plumbing_world() as w:
        w.put_mask()
        with fake_stages(w) as calls:
            summary = pipeline.run_pipeline(seasons=given_seasons, workers=workers, data_dir=w.data_dir, lulc_dir=w.data_dir / "lulc")
        want = sorted(set(seasons))
        assert summary["seasons"] == want and all(calls_seasons == want for _, calls_seasons in calls) and len(calls) == 6
        assert summary["stages"] == oracle.STAGES and summary["rerun_stages"] == [] and summary["removed"] == [] and summary["region"] == "india"
        assert [e["season"] for e in summary["states"]] == want and all(set(e) == {"season", "state", "detail"} for e in summary["states"])
        assert {e["state"] for e in summary["states"]} <= {"done", "outdated", "ready", "waiting"}
        w.refresh()
        assert [(e["season"], e["state"], e["detail"]) for e in summary["states"]] == [tuple(t) for t in status.season_states(w.paths, want)]
    expected_workers = workers or min(16, os.cpu_count() or 1)
    assert dict(calls.args)["rain"] == (expected_workers,) and dict(calls.args)["cropland"][1] == expected_workers


def test_ST7_default_seasons():
    with plumbing_world() as w:
        w.put_mask()
        with fake_stages(w) as calls:
            summary = pipeline.run_pipeline(data_dir=w.data_dir, lulc_dir=w.data_dir / "lulc")
    first, last = 2017, dt.date.today().year
    assert summary["seasons"] == list(range(first, last + 1)) and all(s == summary["seasons"] for _, s in calls)




@pytest.mark.parametrize("cpus, want", [(64, 16), (16, 16), (8, 8), (1, 1), (None, 1)])
def test_ST9_default_workers(cpus, want):
    """With no workers given the stages get min(16, cpu count), and 1 when the count is unknown."""
    with plumbing_world() as w:
        w.put_mask()
        with fake_stages(w) as calls, mock.patch.object(os, "cpu_count", return_value=cpus):
            pipeline.run_pipeline(seasons=[2023], data_dir=w.data_dir, lulc_dir=w.data_dir / "lulc")
    assert dict(calls.args)["rain"] == (want,)
