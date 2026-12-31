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
import datetime as dt
import json
import os
from unittest import mock

import pytest
from hypothesis import HealthCheck, example, given, settings, strategies as st

from computing.drought.local import cropland, onset, status, weeks
from computing.drought.local.properties.pipeline import oracle
from computing.drought.local.properties.pipeline.world import plumbing_world, short_record, touch

SLOW = settings(max_examples=6, deadline=None, suppress_health_check=list(HealthCheck))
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


DONE_AT = "2024-05-01T00:00:00"
STAGE_ORDER = ["rain", "cropland", "vegetation", "mai", "mws"]          # the order stages_done lists them


def status_with(stages=(), done_record=None):
    """A status.json in which the given stages have recorded SEASON, and (if done_record) classify has too."""
    key = str(SEASON)
    status = {"method_version": "v1", "regions": {"india": {}}}
    if "rain" in stages:
        status["shared"] = {"rain": {"seasons": {key: {"finished_at": DONE_AT}}}}
    for stage in stages:
        if stage != "rain":
            status["regions"]["india"][stage] = {"seasons": {key: {"finished_at": DONE_AT}}}
    if done_record:
        status["regions"]["india"]["seasons"] = {key: done_record}
    return status


@SLOW
@given(stages=st.lists(st.sampled_from(STAGE_ORDER), unique=True), lulc=st.sampled_from([None, "final", "provisional"]))
def test_SS2_ready_and_stages_done(stages, lulc):
    """SS2. put_inputs only: 'ready', detail 'all inputs present'. After put_status with rain done: detail adds '; stages done: rain'; with cropland too:
    'rain, cropland'. (stages_done reads shared rain and the region's cropland, vegetation, mai, mws.)
    Also covered here (by the exact comparison or a pinned example):
    - SS7: With temporal_correction_manifest.json marking the season 'provisional': '; LULC provisional' at the end of the detail (done and ready); 'final' adds nothing.
    - SS13: A done season: '...; MWS layer done' when the region's 'mws' record has the season, '...; MWS layer not made yet' otherwise.
    """
    with short_record(), plumbing_world() as w:
        w.put_inputs(SEASON)
        if lulc:
            w.put_lulc_manifest({SEASON: lulc})
        assert w.states([SEASON]) == [(SEASON, oracle.READY, "all inputs present" + ("; LULC provisional" if lulc == "provisional" else ""))]
        w.put_status(status_with(stages))
        ((_, state, detail),) = w.states([SEASON])
    shown = [s for s in STAGE_ORDER if s in stages]
    assert state == oracle.READY
    assert detail == "all inputs present" + (f"; stages done: {', '.join(shown)}" if shown else "") + ("; LULC provisional" if lulc == "provisional" else "")


@SLOW
@given(mws_made=st.booleans(), lulc=st.sampled_from([None, "final", "provisional"]))
def test_SS13_done_detail(mws_made, lulc):
    with short_record(), plumbing_world() as w:
        w.put_inputs(SEASON)
        w.put_share(SEASON)
        if lulc:
            w.put_lulc_manifest({SEASON: lulc})
        w.put_status(status_with(["mws"] if mws_made else [], {"state": "done", "method_version": "v1", "finished_at": DONE_AT}))
        ((_, state, detail),) = w.states([SEASON])
    assert state == oracle.DONE
    assert detail == f"finished {DONE_AT}; MWS layer {'done' if mws_made else 'not made yet'}" + ("; LULC provisional" if lulc == "provisional" else "")


@SLOW
@given(seasons=st.lists(st.integers(2017, 2023), min_size=1, max_size=4, unique=True))
def test_SS3_one_state_per_season(seasons):
    """SS3. season_states(paths, seasons) has one row per season, in the order given (not sorted); with no seasons it covers FIRST_SEASON (2017) to the
    current year.
    Also covered here (by the exact comparison or a pinned example):
    - SS14: An empty data folder: every season 'waiting' (every folder missing reads as empty). Observation: status._listdir is cached, so files put after a first listing are not seen until status._listdir.cache_clear() (run_pipeline clears it at the start, so a long-lived worker sees new downloads).
    """
    with plumbing_world() as w:
        rows = w.states(seasons)
    assert [row[0] for row in rows] == seasons and all(state == oracle.WAITING for _, state, _ in rows)
    assert all(oracle.INPUT_WORDS[i] in detail for _, _, detail in rows for i in ("chirps", "mod09a1", "mod16a2gf", "lulc"))


def test_SS3_default_seasons():
    with short_record(), plumbing_world() as w:
        for seasons in (None, []):
            w.refresh()
            rows = status.season_states(w.paths, seasons)
            assert [row[0] for row in rows] == list(range(2017, dt.date.today().year + 1))


def test_SS14_listings_are_remembered():
    with plumbing_world() as w:
        assert w.states([SEASON])[0][1] == oracle.WAITING
        w.put_inputs(SEASON)
        assert status.season_states(w.paths, [SEASON])[0][1] == oracle.WAITING        # the folders were listed before the files came
        assert w.states([SEASON])[0][1] == oracle.READY                             # after the cache is cleared they are seen


@SLOW
@given(done=st.booleans(), matches=st.booleans(), outdated=st.booleans(), gaps=st.booleans())
def test_SS4_done_needs_version(done, matches, outdated, gaps):
    """SS4. Region record {'state': 'done', 'method_version': 'v0'} while METHOD_VERSION is 'v1': 'outdated', detail 'made with v0, now v1'; with 'v1':
    'done', detail starts 'finished <time>'. oracle.season_state is the table.
    Here every combination of: a done record or none, its version current or not, the cropland share made from other land cover or not, and an input
    missing or not; the state is oracle.season_state(...), and the detail says which reason."""
    record = {"state": "done", "method_version": "v1" if matches else "v0", "finished_at": DONE_AT}
    with short_record(), plumbing_world() as w:
        w.put_inputs(SEASON, skip=("mod16a2gf",) if gaps else ())
        w.put_share(SEASON, current=not outdated)
        w.put_status(status_with([], record if done else None))
        ((_, state, detail),) = w.states([SEASON])
    assert state == oracle.season_state(done, matches, outdated, gaps)
    if state == oracle.DONE:
        assert detail.startswith(f"finished {DONE_AT}")
    elif state == oracle.OUTDATED:
        assert detail == ("made from other LULC files; the next run makes its cropland, classes and MWS layer again" if outdated else "made with v0, now v1")
    elif state == oracle.WAITING:
        assert oracle.INPUT_WORDS["mod16a2gf"] in detail


def test_SS5_other_land_cover_outdated():
    """SS5. Done record, but the share file's 'lulc' tag differs from the current stamp (LULC replaced after it was made): 'outdated', detail
    'made from other LULC files; the next run makes its cropland, classes and MWS layer again'. A missing LULC file is not 'outdated': the season waits.
    Observed (pinned): a LULC file that is replaced (same name, new modification time) after the share was made outdates the season; a done season whose share
    file is missing also reads 'outdated' with that detail; a done season whose LULC file is missing reads 'done', not 'waiting' (the check is skipped when a LULC
    file cannot be read); a season with no done record and no LULC file waits."""
    record = {"state": "done", "method_version": "v1", "finished_at": DONE_AT}
    again = "made from other LULC files; the next run makes its cropland, classes and MWS layer again"
    with short_record(), plumbing_world() as w:
        w.put_inputs(SEASON)
        w.put_share(SEASON)
        w.put_status(status_with([], record))
        assert w.states([SEASON])[0][1] == oracle.DONE
        lulc = w.paths.lulc_file(SEASON)
        lulc.unlink()
        lulc.touch()
        os.utime(lulc, ns=(1, 1))                                             # the LULC file is replaced
        assert w.states([SEASON]) == [(SEASON, oracle.OUTDATED, again)]
        w.put_share(SEASON)                                                   # the cropland is made again from it
        assert w.states([SEASON])[0][1] == oracle.DONE
        cropland.share_file(w.paths, SEASON).unlink()
        assert w.states([SEASON]) == [(SEASON, oracle.OUTDATED, again)]
    with short_record(), plumbing_world() as w:
        w.put_inputs(SEASON, skip=("lulc",))
        w.put_status(status_with([], record))
        assert w.states([SEASON])[0][1] == oracle.DONE
        w.put_status(status_with([]))
        ((_, state, detail),) = w.states([SEASON])
        assert state == oracle.WAITING and oracle.INPUT_WORDS["lulc"] in detail


@SLOW
@given(missing=st.sampled_from([None, "chirps", "mod09a1", "mod16a2gf", "lulc", "boundaries"]), version=st.sampled_from(["v0", "v2"]))
def test_SS6_other_version_counts_nothing(missing, version):
    """SS6. status.json with method_version 'v0' and a season 'done': that season is 'ready' or 'waiting' like one never run (status read as {}).
    Also covered here (by the exact comparison or a pinned example):
    - SF11: status.season_states with method_version 'v0' in the file and a season 'done' in it: the season is not done (the status is read as empty).
    """
    record = {"state": "done", "method_version": "v1", "finished_at": DONE_AT}
    with short_record(), plumbing_world() as w:
        w.put_inputs(SEASON, skip=(missing,) if missing else ())
        w.put_share(SEASON) if missing != "lulc" else None
        stages = status_with(["rain", "cropland"], record)
        w.put_status({**stages, "method_version": version})
        got = w.states([SEASON])
        w.put_status({})
        never = w.states([SEASON])
    assert got == never and got[0][1] == (oracle.WAITING if missing else oracle.READY)
    assert "stages done" not in got[0][2]


def put_composites(w, product, year, present, layers=None):
    """Touch the files of the year's season composites at the starts in `present` (all layers, or only `layers`)."""
    for start in weeks.season_composites(year):
        if start in present:
            for layer in layers or status.MODIS_LAYERS[product]:
                touch(w.paths.modis_layer(product, start, layer))


@SLOW
@given(data=st.data())
def test_SS8_missing_composites(data):
    """SS8. No MOD16A2GF composite at all for the season: 'MOD16A2GF <year>: not published yet (NASA releases a year in Jan-Feb of the next)'; some missing:
    'N composites missing'; all present: no gap.
    Also covered here (by the exact comparison or a pinned example):
    - SS9: missing_composites with manifest.json 'missing_at_source' {<start iso date>: ...}: that start is not in the list; one not downloaded and not in the manifest is. A composite counts as present only when ALL its layers (b01, b02, b06, state / ET, PET) are there.
    """
    starts = weeks.season_composites(SEASON)
    pick = lambda: set(data.draw(st.lists(st.sampled_from(starts), unique=True)))
    whole, partial, at_source = pick(), pick() - set(), pick()
    partial -= whole
    with short_record(), plumbing_world() as w:
        put_composites(w, "mod16a2gf", SEASON, whole)
        put_composites(w, "mod16a2gf", SEASON, partial, layers=["ET"])               # one layer of two: not there
        if at_source:
            touch(w.paths.modis("mod16a2gf") / "manifest.json").write_text(json.dumps({"missing_at_source": {s.isoformat(): "x" for s in at_source}}))
        w.refresh()
        missing = status.missing_composites(w.paths, "mod16a2gf", SEASON)
        gaps = [text for name, text in status.season_gaps(w.paths, SEASON) if name == "mod16a2gf"]
    want = [s for s in starts if s not in whole and s not in at_source]
    assert missing == want
    if len(want) == len(starts):
        assert gaps == [f"MOD16A2GF {SEASON}: not published yet (NASA releases a year in Jan-Feb of the next)"]
    elif want:
        assert gaps == [f"MOD16A2GF {SEASON}: {len(want)} composite{'s' if len(want) != 1 else ''} missing"]
    else:
        assert gaps == []


@settings(max_examples=4, deadline=None, suppress_health_check=list(HealthCheck))
@example(old={5}, recent={1}, which=3)
@given(old=st.sets(st.integers(0, 364), max_size=3), recent=st.sets(st.integers(0, 6), max_size=3), which=st.integers(0, 24))
def test_SS10_chirps_gaps(old, recent, which):
    """SS10. Remove 3 days of 1990 and 2 days of week 30 of the season: two messages, 'CHIRPS 1981-2022 record: 3 days missing' and 'CHIRPS: 2 days missing
    up to <28 Oct>'; singular 'day' for one. (missing_chirps_days counts days whose file name is not in the folder listing.)"""
    first_day = weeks.week_start(SEASON, 19 + which)
    with plumbing_world() as w:
        w.put_inputs(SEASON)
        gone_old = [dt.date(1990, 1, 1) + dt.timedelta(days=i) for i in sorted(old)]
        gone_new = [first_day + dt.timedelta(days=i) for i in sorted(recent)]
        for day in gone_old + gone_new:
            w.paths.chirps_day(day).unlink()
        w.refresh()
        texts = [text for name, text in status.season_gaps(w.paths, SEASON) if name == "chirps"]
    plural = lambda n: f"{n} day{'s' if n != 1 else ''}"
    want = ([f"CHIRPS 1981-2022 record: {plural(len(old))} missing"] if old else []) + ([f"CHIRPS: {plural(len(recent))} missing up to {weeks.week_end(SEASON, 43)}"] if recent else [])
    assert texts == want


@SLOW
@example(short={2005: 1, 2010: 2})
@given(short=st.dictionaries(st.integers(2000, 2023), st.integers(1, 3), max_size=3))
def test_SS11_vci_history_gaps(short):
    """SS11. Remove 2 composites of 2005 and 1 of 2010: 'MOD09A1: 2 composites in 2005, 1 composite in 2010 missing'; a season before 2000 does not exist."""
    with short_record(), plumbing_world() as w:
        w.put_inputs(SEASON)
        for year, n in short.items():
            for start in weeks.season_composites(year)[:n]:
                for layer in status.MODIS_LAYERS["mod09a1"][: 1 + n % 4]:             # a composite lacking any one layer is missing
                    w.paths.modis_layer("mod09a1", start, layer).unlink()
        w.refresh()
        texts = [text for name, text in status.season_gaps(w.paths, SEASON) if name == "mod09a1"]
    plural = lambda n: f"{n} composite{'s' if n != 1 else ''}"
    parts = ", ".join(f"{plural(n)} in {y}" for y, n in sorted(short.items()))
    assert texts == ([f"MOD09A1: {parts} missing"] if short else [])
    assert list(weeks.vci_history_years(1999)) == []


@settings(max_examples=30, deadline=None, suppress_health_check=list(HealthCheck))
@given(missing=st.sets(st.sampled_from(oracle.INPUTS)))
def test_SS12_stage_can_run(missing):
    """SS12. Patch status.baseline_gaps and status.season_gaps to return a gap for each input in `missing`: stage_can_run(stage) == not (missing &
    oracle.STAGE_NEEDS[stage]) for all six stages."""
    baseline = [(i, "x") for i in sorted(missing & {"lulc", "boundaries"})]
    season = [(i, "x") for i in sorted(missing - {"lulc", "boundaries"})]
    with mock.patch.object(status, "baseline_gaps", return_value=baseline), mock.patch.object(status, "season_gaps", return_value=season):
        for stage in oracle.STAGES:
            assert status.stage_can_run(None, stage, SEASON) == (not (missing & oracle.STAGE_NEEDS[stage]))




@given(present=st.sets(st.integers(2015, 2026)))
def test_SS1_normal_years_lulc(present):
    """The land cover every season shares is the LULC file of each year 2017-2024 (the area-sown normal): baseline_gaps names the files of those years that are
    missing, in order, and no others (a file of 2016 or 2025 changes nothing)."""
    with plumbing_world() as w:
        for year in present:
            touch(w.paths.lulc_file(year))
        touch(onset.regions_file(w.paths))
        gaps = status.baseline_gaps(w.paths)
        missing = [y for y in range(2017, 2025) if y not in present]
        assert gaps == ([("lulc", "area-sown normal: " + ", ".join(w.paths.lulc_file(y).name for y in missing) + " not found")] if missing else [])


def test_SS10_record_edges():
    """The rain record is whole years: 1 January 1981 and 31 December of the year before the season count (the world has no file for 1 January of the
    season's year, which is in neither the record nor the weeks 19-43, and nothing is missing for it)."""
    with plumbing_world() as w:
        w.put_inputs(SEASON)
        for day, counted in ((dt.date(1981, 1, 1), 1), (dt.date(2022, 12, 31), 1), (dt.date(1981, 1, 2), 1)):
            w.paths.chirps_day(day).unlink()
            w.refresh()
            texts = [text for name, text in status.season_gaps(w.paths, SEASON) if name == "chirps"]
            assert texts == [f"CHIRPS 1981-2022 record: {counted} day missing"]
            touch(w.paths.chirps_day(day))
