"""status.json and what each stage records in it (primer 2.11; store.read_status, update_status; pipeline.run_rain, run_cropland, run_region_stage,
run_classify, run_mws).

status.json (drought/status.json) is {"method_version", "updated_at", "shared": {"rain": {"seasons": {...}}}, "regions": {"india" | tile:
{"seasons": {...done...}, "cropland": {"normal": ..., "seasons": ...}, "vegetation": {...}, "mai": {...}, "mws": {...}}}}. read_status gives {} for a
missing or unreadable file; update_status(paths, change) applies change(status) and writes the file through a temporary file and a rename.
Each run_* records the seasons it finished (keys are the season as a string) and, for new rain, drops the regions' classify and mws records for
those seasons so they are made again. Use world.py (put_status, fake_stages); run the run_* functions with fake_stages or call update_status directly.
Start from: S.status_dicts(), S.SEASONS.
"""
import datetime as dt
import json
import logging
from unittest import mock

import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

from rasterio.windows import Window

from computing.drought.local import classify, cropland, moisture, mws, pipeline, rainfall, vegetation
from computing.drought.local.properties.pipeline import strategies as S
from computing.drought.local.properties.pipeline.world import fake_stages, make_grid, plumbing_world
from computing.drought.local.store import read_status, update_status

SLOW = settings(max_examples=20, deadline=None, suppress_health_check=list(HealthCheck))


@pytest.mark.parametrize("content", [None, "", "not json", "[1, 2", "{"])
def test_SF1_unreadable_reads_empty(content):
    """SF1. read_status(paths) == {} when the file is absent, empty, or not valid JSON. (A JSON value that is not an object, such as [1], is returned as
    it is: pin or ask.)"""
    with plumbing_world() as w:
        if content is not None:
            w.paths.status_file.parent.mkdir(parents=True)
            w.paths.status_file.write_text(content)
        assert read_status(w.paths) == {}


def test_SF1_pinned_not_an_object():
    """A status.json that holds a JSON list is returned as it is, and update_status then fails with AttributeError (list has no setdefault). Nothing but the
    pipeline writes the file, so this cannot happen in normal use; pinned so that a change is noticed."""
    with plumbing_world() as w:
        w.paths.status_file.parent.mkdir(parents=True)
        w.paths.status_file.write_text("[1]")
        assert read_status(w.paths) == [1]
        with pytest.raises(AttributeError):
            update_status(w.paths, lambda s: None)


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
    with plumbing_world() as w:
        w.put_status(content)
        update_status(w.paths, lambda s: s.setdefault("x", 1))
        first = read_status(w.paths)
        update_status(w.paths, lambda s: s.setdefault("y", 2))
        second = read_status(w.paths)
        assert sorted(p.name for p in w.paths.base.iterdir()) == ["status.json"]
        text = w.paths.status_file.read_text()
    assert {k: v for k, v in first.items() if k not in ("x", "updated_at")} == {**content, "method_version": content["method_version"]}
    assert first["x"] == 1 and second["x"] == 1 and second["y"] == 2 and "y" not in first
    assert {k: v for k, v in second.items() if k not in ("y", "updated_at")} == {k: v for k, v in first.items() if k != "updated_at"}
    stamps = [dt.datetime.fromisoformat(s["updated_at"]) for s in (first, second)]
    assert all(t.microsecond == 0 for t in stamps) and stamps[0] <= stamps[1]
    assert text == json.dumps(second, indent=2, sort_keys=True)


@given(content=S.status_dicts())
def test_SF3_replace_whole_content(content):
    with plumbing_world() as w:
        update_status(w.paths, lambda s: (s.clear(), s.update(content)))
        got = read_status(w.paths)
        assert {k: v for k, v in got.items() if k != "updated_at"} == content and "updated_at" in got


def test_SF2_default_method_version():
    with plumbing_world() as w:
        update_status(w.paths, lambda s: None)
        assert read_status(w.paths)["method_version"] == "v1"
        w.put_status({"method_version": "v0"})
        update_status(w.paths, lambda s: None)
        assert read_status(w.paths)["method_version"] == "v0"


OLD = "2000-01-01T00:00:00"
WINDOW = Window(10, 10, 30, 30)


def recorded(*seasons, **extra):
    """A region's classify and mws records for the seasons."""
    done = {str(s): {"state": "done", "finished_at": OLD} for s in seasons}
    return {"seasons": dict(done), "mws": {"seasons": {str(s): {"finished_at": OLD} for s in seasons}}, **extra}


@SLOW
@given(seasons=st.lists(S.SEASONS, min_size=1, max_size=3, unique=True), new=st.booleans())
def test_SF4_new_rain_reclassifies(seasons, new):
    """SF4. run_rain with a status where regions 'india' and 'h25v07' have the season in 'seasons' and in 'mws': after the run those seasons are gone from
    both regions' 'seasons' and 'mws.seasons'; other seasons stay; the rain stage records each season as a string key with finished_at.
    Also covered here (by the exact comparison or a pinned example):
    - SF9: run_rain removes shared.rain.baselines (from the earlier fixed 1991-2020 normals) and keeps the other keys.
    new=False: the rain stage returned no new summary (everything current): the regions' records stay, and a season recorded before keeps its time.
    """
    other = 2030
    before = {"method_version": "v1", "shared": {"rain": {"baselines": {"1991-2020": 1}, "note": "kept", "seasons": {str(seasons[0]): {"finished_at": OLD}}}},
              "regions": {"india": recorded(*seasons, other, cropland={"seasons": {"2023": {"finished_at": OLD}}}), "h25v07": recorded(*seasons, other)}}
    with plumbing_world() as w:
        w.put_status(before)
        with fake_stages(w, summaries={s: {"mean_mm": 1.5} for s in seasons}, written=new):
            pipeline.run_rain(w.paths, seasons, 2)
        after = read_status(w.paths)
    rain = after["shared"]["rain"]
    assert "baselines" not in rain and rain["note"] == "kept" and set(rain["seasons"]) == {str(s) for s in seasons}
    for s in seasons:
        entry = rain["seasons"][str(s)]
        if new:
            assert entry == {"finished_at": entry["finished_at"], "mean_mm": 1.5} and entry["finished_at"] != OLD
        else:
            assert entry["finished_at"] == (OLD if s == seasons[0] else entry["finished_at"]) and "mean_mm" not in entry
    for key in ("india", "h25v07"):
        region = after["regions"][key]
        gone = {str(s) for s in seasons} if new else set()
        assert set(region["seasons"]) == {str(s) for s in seasons} - gone | {"2030"}
        assert set(region["mws"]["seasons"]) == {str(s) for s in seasons} - gone | {"2030"}
    assert after["regions"]["india"]["cropland"] == {"seasons": {"2023": {"finished_at": OLD}}}


STAGE_CALLS = {"cropland": lambda w, seasons: pipeline.run_cropland(w.paths, seasons, 2, WINDOW),
               "vegetation": lambda w, seasons: pipeline.run_region_stage("vegetation", vegetation, w.paths, seasons, 2, WINDOW),
               "mai": lambda w, seasons: pipeline.run_region_stage("mai", moisture, w.paths, seasons, 2, WINDOW)}
STAGE_MODULES = {"cropland": cropland, "vegetation": vegetation, "mai": moisture}


@SLOW
@given(stage=st.sampled_from(sorted(STAGE_CALLS)), data=st.data(), normal=st.booleans())
def test_SF5_finished_at_kept(stage, data, normal):
    """SF5. For cropland, vegetation, mai: `if season in written or str(season) not in done`: a runnable season not written this run keeps the finished_at
    it had; one written is stamped again; one never recorded is stamped. The cropland normal is recorded once (setdefault) with years 2017-2024."""
    seasons = [2021, 2022, 2023, 2024]
    pick = lambda: set(data.draw(st.lists(st.sampled_from(seasons), unique=True)))
    done, written = pick(), pick()
    kept = {"seasons": {str(s): {"finished_at": OLD} for s in done}}
    if stage == "cropland" and normal:
        kept["normal"] = {"finished_at": OLD, "years": "1999-2000"}
    with plumbing_world() as w:
        w.put_status({"method_version": "v1", "regions": {"india": {stage: kept}}})
        with fake_stages(w), mock.patch.object(STAGE_MODULES[stage], "run", return_value=sorted(written)):
            STAGE_CALLS[stage](w, seasons)
        record = read_status(w.paths)["regions"]["india"][stage]
    for s in seasons:
        stamped = record["seasons"][str(s)]["finished_at"]
        assert (stamped == OLD) == (s in done and s not in written)
    if stage == "cropland":
        assert record["normal"] == ({"finished_at": OLD, "years": "1999-2000"} if normal else {"finished_at": record["normal"]["finished_at"], "years": "2017-2024"})
        assert normal or record["normal"]["finished_at"] != OLD


@SLOW
@given(data=st.data())
def test_SF6_files_decide_record(data):
    """SF6. With fake_stages that do not write the summary file (classify) or layer file (mws): the season is not recorded; with them: classify records
    state 'done', method_version, finished_at and the published path; mws records finished_at and the layer path.
    A season with its file is recorded when the stage wrote it this run or when it was not recorded before (a lost status.json is rebuilt from the files);
    one recorded before and not written this run keeps its time."""
    seasons = [2021, 2022, 2023, 2024]
    pick = lambda: set(data.draw(st.lists(st.sampled_from(seasons), unique=True)))
    files, written, done = pick(), pick(), pick()
    before = {"method_version": "v1", "regions": {"india": {"seasons": {str(s): {"state": "done", "finished_at": OLD} for s in done},
                                                            "mws": {"seasons": {str(s): {"finished_at": OLD} for s in done}}}}}
    with plumbing_world() as w:
        w.put_status(before)
        for s in files:
            w.put_season_outputs("classify", s)
            w.put_season_outputs("mws", s)
        with fake_stages(w), mock.patch.object(classify, "run", return_value=sorted(written)), mock.patch.object(mws, "run", return_value=sorted(written)):
            pipeline.run_classify(w.paths, seasons, 2, WINDOW)
            pipeline.run_mws(w.paths, seasons, make_grid(), WINDOW)
        india = read_status(w.paths)["regions"]["india"]
        published = {s: str(classify.published_file(w.paths, s)) for s in seasons}
        layers = {s: str(mws.layer_file(w.paths, s)) for s in seasons}
    for s in seasons:
        if s in files and (s in written or s not in done):
            entry, layer = india["seasons"][str(s)], india["mws"]["seasons"][str(s)]
            assert entry["state"] == "done" and entry["method_version"] == "v1" and entry["published"] == published[s] and entry["finished_at"] != OLD
            assert layer["layer"] == layers[s] and layer["finished_at"] != OLD
        elif s in done:
            assert india["seasons"][str(s)]["finished_at"] == OLD and india["mws"]["seasons"][str(s)]["finished_at"] == OLD
        else:
            assert str(s) not in india["seasons"] and str(s) not in india["mws"]["seasons"]


RUNNERS = {"rain": (rainfall, lambda w, seasons: pipeline.run_rain(w.paths, seasons, 2), "inputs incomplete for"),
           "cropland": (cropland, lambda w, seasons: pipeline.run_cropland(w.paths, seasons, 2, WINDOW), "LULC missing for"),
           "vegetation": (vegetation, lambda w, seasons: pipeline.run_region_stage("vegetation", vegetation, w.paths, seasons, 2, WINDOW), "inputs incomplete for"),
           "mai": (moisture, lambda w, seasons: pipeline.run_region_stage("mai", moisture, w.paths, seasons, 2, WINDOW), "inputs incomplete for"),
           "classify": (classify, lambda w, seasons: pipeline.run_classify(w.paths, seasons, 2, WINDOW), None),
           "mws": (mws, lambda w, seasons: pipeline.run_mws(w.paths, seasons, make_grid(), WINDOW), None)}


@SLOW
@given(stage=st.sampled_from(sorted(RUNNERS)), can=st.lists(st.sampled_from([2022, 2023]), unique=True))
def test_SF7_unrunnable_not_recorded(stage, can, caplog):
    """SF7. fake_stages(runnable={'rain': {2023}}): seasons not runnable are skipped with an info message ('inputs incomplete for ...') and not recorded; with
    none runnable the stage module is not called at all.
    (Cropland says 'LULC missing for'; classify and mws skip without a message.)"""
    module, call, message = RUNNERS[stage]
    caplog.clear()
    caplog.set_level(logging.INFO)
    with plumbing_world() as w:
        with fake_stages(w, runnable={stage: set(can)}) as calls:
            call(w, [2022, 2023])
        skipped = [s for s in (2022, 2023) if s not in can]
        assert calls == ([(stage, sorted(can))] if can else [])
        status = read_status(w.paths)
    done = json.dumps(status)
    assert all(f'"{s}"' not in done for s in skipped) and all((f'"{s}"' in done) for s in can)
    text = caplog.text
    if message and skipped:
        assert f"{message} {', '.join(map(str, skipped))}" in text
    elif message:
        assert message not in text


@SLOW
@given(order=st.sampled_from([("india", "h25v07"), ("h25v07", "india"), ("h25v07",), ("india",)]), seasons=S.SEASON_LISTS)
def test_SF8_regions_apart(order, seasons):
    """SF8. A tile run records under regions['h25v07'] and the all-India run under regions['india']; shared rain under 'shared' whichever region runs it."""
    wanted = {str(s) for s in seasons}
    with plumbing_world() as w:
        for n, key in enumerate(order):
            paths = w.tile_paths() if key == "h25v07" else w.paths
            with fake_stages(w, written=(n == 0)):          # the rain of the second run is current: new rain would reset the first region's records (SF4)
                pipeline.run_rain(paths, seasons, 2)
                pipeline.run_cropland(paths, seasons, 2, WINDOW)
                pipeline.run_region_stage("vegetation", vegetation, paths, seasons, 2, WINDOW)
                pipeline.run_region_stage("mai", moisture, paths, seasons, 2, WINDOW)
                pipeline.run_classify(paths, seasons, 2, WINDOW)
                pipeline.run_mws(paths, seasons, make_grid(), WINDOW)
        status = read_status(w.paths)
    assert set(status["regions"]) == set(order) and set(status["shared"]) == {"rain"} and set(status["shared"]["rain"]["seasons"]) == wanted
    for key in order:
        region = status["regions"][key]
        assert set(region) == {"cropland", "vegetation", "mai", "seasons", "mws"}
        assert set(region["seasons"]) == set(region["mws"]["seasons"]) == set(region["cropland"]["seasons"]) == wanted


