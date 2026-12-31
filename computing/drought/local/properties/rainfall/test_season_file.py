"""The season file the stage writes (primer 2.4, 2.11; rainfall.season_rain, season_dry_spells).

seasons/<year>.tif has 7 onset/dry-spell bands then, for each of the 22 window starts (weeks 19..40) four bands, int16 with -32768 missing:
    onset_week, onset_day_of_year, onset_source, onset_earliest_day, onset_region, dry_spell_weeks, longest_dry_spell_weeks,
    trigger_w19, deviation_pct_w19, spi_x100_w19, dry_spell_w19, trigger_w20, ...
Cells that are not land (normals all missing, or onset region 0) are -32768 in every band, onset_week 0 is written before that. The trigger comes from the UNROUNDED dry spell,
deviation and SPI (rules.rain_trigger); the stored deviation is whole percent and the SPI is x100. Tags: season, rain_normal_years, onset_rule, onset_settings, kerala_onset, onset_source,
onset_region, deviation, spi. Returns the summary (normal_years, kerala_onset, onset_rain_share, onset_fallback_cells).
Use world.py: rain_world, put_past_years, put_weekly, put_regions, fake_onset; call rf.season_rain(paths, year, normals, history) directly. Start from: oracle.stored_percent, oracle.stored_spi.
"""
import math

import numpy as np
import rasterio
from hypothesis import HealthCheck, assume, given, settings, strategies as st
from hypothesis.extra.numpy import arrays
from scipy import optimize

from computing.drought.local import onset, rainfall as rf
from computing.drought.local.properties import reference
from computing.drought.local.properties.rainfall import oracle
from computing.drought.local.properties.rainfall.world import COLS, ROWS, fake_onset, rain_world
from computing.drought.local.store import band_names, read_bands, read_tags

SLOW = settings(max_examples=8, deadline=None, suppress_health_check=list(HealthCheck), database=None)
SEASON = 1985
SEVEN = ["onset_week", "onset_day_of_year", "onset_source", "onset_earliest_day", "onset_region", "dry_spell_weeks", "longest_dry_spell_weeks"]


def oracle_dry(rain, normal):
    return False if math.isnan(rain) or math.isnan(normal) else reference.is_dry_week(rain, normal)


def make_season_file(world, weekly=5.0, normal=5.0, history_rain=5.0, week=22, **onset_args):
    world.put_marker()
    world.put_regions()
    world.put_weekly(SEASON, weekly)
    normals = np.full((52, ROWS, COLS), normal, np.float32)
    history = np.full((4, 25, ROWS, COLS), history_rain, np.float32)
    with fake_onset(world, week=week, **onset_args):
        return rf.season_rain(world.paths, SEASON, normals, history)


# A written example, to set the pattern: the file's bands are the seven onset/dry-spell ones, then four per window, in the order the later stages read them.
def test_SN1_bands_and_their_order():
    """SN1. band_names(season_file) == the 7 names, then for w in 19..40: trigger_wWW, deviation_pct_wWW, spi_x100_wWW, dry_spell_wWW; 7 + 4 x 22 = 95 bands; the tags hold season, the
    normal years '1981-<season - 1>', the onset rule and the Kerala date."""
    with rain_world() as w:
        make_season_file(w)
        path = rf.season_file(w.paths, SEASON)
        names = SEVEN + [f"{kind}_w{start:02d}" for start in range(19, 41) for kind in ("trigger", "deviation_pct", "spi_x100", "dry_spell")]
        assert band_names(path) == names and len(names) == 95
        tags = read_tags(path)
        assert tags["season"] == str(SEASON) and tags["rain_normal_years"] == f"1981-{SEASON - 1}"
        assert tags["onset_rule"] == onset.RULE and tags["kerala_onset"] == "1985-05-25"


@SLOW
@given(data=st.data(), onset_week=st.lists(st.integers(15, 45), min_size=ROWS * COLS, max_size=ROWS * COLS))
def test_SN2_stored_values_match_oracle(data, onset_week):
    """SN2. season_rain on random weekly rain, normals and history (whole millimetres, the onset week drawn per cell, from before week 19 to after week 43), every cell
    against an independent restatement built from the reference: dry weeks (below half the normal), the dry-spell weeks and the longest spell counted from the onset
    week inside weeks 19-43 (dry weeks before the onset ignored), and for each window start 19..40: dry_spell_wWW (all four weeks dry; week 43's window is 40-43),
    deviation_pct_wWW == stored_percent((total - normal) / normal x 100) and spi_x100_wWW == stored_spi of the fit of the history, each within one whole number
    (the code works in float32), missing where the normal is 0 or there is no fit, and trigger_wWW == the rain trigger of the UNROUNDED dry spell, deviation and SPI
    (cells within 0.001 of a limit are left to SN3). This also gives that the dry-spell bands count only weeks 19-43 from the onset week on."""
    whole = st.integers(0, 40).map(np.float32)
    weekly = data.draw(arrays(np.float32, (52, ROWS, COLS), elements=whole))
    normals = data.draw(arrays(np.float32, (52, ROWS, COLS), elements=whole))
    history = data.draw(arrays(np.float32, (4, 25, ROWS, COLS), elements=st.integers(0, 80).map(np.float32)))
    week = np.array(onset_week).reshape(ROWS, COLS)
    with rain_world() as w:
        w.put_marker()
        w.put_regions()
        w.put_weekly(SEASON, weekly)
        with fake_onset(w, week=week):
            rf.season_rain(w.paths, SEASON, normals, history)
        path = rf.season_file(w.paths, SEASON)
        names, bands = band_names(path), read_bands(path)
    stored = lambda name: bands[names.index(name)]
    for r in range(ROWS):
        for c in range(COLS):
            rain, normal = weekly[:, r, c].astype(float), normals[:, r, c].astype(float)
            dry = [oracle_dry(rain[k], normal[k]) for k in range(52)]
            if np.isnan(normal).all():
                continue
            after = [dry[k] and k + 1 >= week[r, c] for k in range(18, 43)]
            assert stored("dry_spell_weeks")[r, c] == reference.dry_spell_total(after)
            assert stored("longest_dry_spell_weeks")[r, c] == reference.longest_dry_spell(after)
            for start in range(19, 41):
                total, normal_total = rain[start - 1:start + 3].sum(), normal[start - 1:start + 3].sum()
                deviation = (total - normal_total) / normal_total * 100 if normal_total > 0 else math.nan
                alpha, beta, zero = oracle.gamma_fit(list(history[:, start - 19:start - 15, r, c].sum(axis=1).astype(float)))
                index = oracle.spi(total, alpha, beta, zero) if not math.isnan(alpha) else math.nan
                spell = all(dry[start - 1:start + 3])
                tag = f"w{start:02d} ({r},{c})"
                assert stored(f"dry_spell_w{start:02d}")[r, c] == spell, tag
                for name, want in ((f"deviation_pct_w{start:02d}", oracle.stored_percent(deviation)), (f"spi_x100_w{start:02d}", oracle.stored_spi(index))):
                    got = stored(name)[r, c]
                    assert (want == -32768 and np.isnan(got)) or abs(got - want) <= 1, (name, tag, got, want)
                near = abs(deviation + 60) < 1e-3 or abs(index + 1.5) < 1e-3
                if not near:
                    assert stored(f"trigger_w{start:02d}")[r, c] == reference.rain_trigger(spell, deviation, index), tag


def test_SN3_trigger_at_the_limits():
    """SN3. The trigger of window 19 in cells built to sit on each side of each of its three limits, against the numbers the rule uses (window normal 50 mm from 12.5 mm a
    week, so deviation = 2 x total - 100; the rain of a window is put in one week so that no spell of four dry weeks arises unless meant; the history is chosen so that
    the SPI is not low unless meant):
    - a dry spell only (four weeks at 45% of the weekly normal: deviation -55, SPI fine): trigger 1, dry_spell_w19 1;
    - scanty rain only (19.8 mm in one week, deviation -60.4): trigger 1; 20.2 mm (-59.6): trigger 0; and none of the three: trigger 0;
    - an SPI below -1.5 only (the total found by search so that the oracle SPI is -1.5004, and -1.4996): trigger 1 and 0.
    - the dry-spell bands start counting at the onset week itself: onset in week 25 with weeks 25-28 dry (and the rest wet) gives 4 dry-spell weeks and a longest spell of 4;
      the same four dry weeks one week earlier (24-27) give 0.
    Question for the maintainers (primer 2.8, found by this test): the trigger is decided on the unrounded numbers, the file keeps rounded ones: -60.4 and -59.6 are both
    stored as -60 and -1.5004 and -1.4996 both as -150, so two cells with the same stored deviation (or SPI) can have different triggers, and the stored deviation alone cannot
    rebuild the trigger at the limit. This test pins both the trigger and the stored numbers, so a change either way fails here."""
    weekly_normal = 12.5
    history = [8.0, 9.0, 12.0, 14.0]          # the window total of each of 4 past years, the same in every cell
    alpha, beta, zero = oracle.gamma_fit(history)
    at = lambda target: optimize.brentq(lambda t: oracle.spi(t, alpha, beta, zero) - target, 1e-3, 500.0)
    cases = [("dry spell only", [0.45 * weekly_normal] * 4, 1, 1, -55),
             ("scanty only, -60.4", [19.8, 0, 0, 0], 1, 0, -60),
             ("scanty only, -59.6", [20.2, 0, 0, 0], 0, 0, -60),
             ("none", [weekly_normal] * 4, 0, 0, 0),
             ("SPI -1.5004", None, 1, 0, None), ("SPI -1.4996", None, 0, 0, None)]
    for label, rain, trigger, spell, stored_deviation in cases:
        if rain is None:
            rain = [at(-1.5004 if "5004" in label else -1.4996), 0.0, 0.0, 0.0]
            normal_week = 2.0
        else:
            normal_week = weekly_normal
        with rain_world() as w:
            w.put_marker()
            w.put_regions()
            season_weekly = np.full((52, ROWS, COLS), normal_week, np.float32)
            season_weekly[18:22] = np.array(rain, np.float32).reshape(4, 1, 1)
            w.put_weekly(SEASON, season_weekly)
            normals = np.full((52, ROWS, COLS), normal_week, np.float32)
            past = np.zeros((4, 25, ROWS, COLS), np.float32)
            past[:, :4] = np.array(history, np.float32).reshape(4, 1, 1, 1) / 4
            with fake_onset(w, week=19):
                rf.season_rain(w.paths, SEASON, normals, past)
            path = rf.season_file(w.paths, SEASON)
            got = {n: read_bands(path, [n])[0][0, 0] for n in ("trigger_w19", "dry_spell_w19", "deviation_pct_w19", "spi_x100_w19")}
        assert (got["trigger_w19"], got["dry_spell_w19"]) == (trigger, spell), label
        if stored_deviation is not None:
            assert got["deviation_pct_w19"] == stored_deviation, label
        if "SPI" in label:
            assert got["spi_x100_w19"] == -150, label
    for first_dry, want in ((25, 4), (24, 0)):                    # the onset is in week 25: a run starting on it counts, one that ends the week before does not
        with rain_world() as w:
            w.put_marker()
            w.put_regions()
            weekly = np.full((52, ROWS, COLS), 10.0, np.float32)
            weekly[first_dry - 1:first_dry + 3] = 0.0
            w.put_weekly(SEASON, weekly)
            with fake_onset(w, week=25):
                rf.season_rain(w.paths, SEASON, np.full((52, ROWS, COLS), 10.0, np.float32), np.zeros((4, 25, ROWS, COLS), np.float32))
            path = rf.season_file(w.paths, SEASON)
            assert read_bands(path, ["dry_spell_weeks"])[0][0, 0] == want and read_bands(path, ["longest_dry_spell_weeks"])[0][0, 0] == want


@SLOW
@given(data=st.data(), weeks=st.lists(st.integers(19, 30), min_size=ROWS * COLS, max_size=ROWS * COLS),
       off=st.lists(st.tuples(st.integers(0, ROWS - 1), st.integers(0, COLS - 1)), min_size=2, max_size=2, unique=True))
def test_SN7_onset_bands_off_land(data, weeks, off):
    """SN7. The five onset bands carry what the onset gave, cell by cell: onset_week (int16), onset_day_of_year and onset_earliest_day (to_int16 of the onset's day and
    earliest), onset_source and onset_region. Two cells are off land, one with onset region 0 and one with every normal missing: every one of the 95 bands there is
    -32768 (the code writes onset_week 0 off land first and then overwrites the whole cell with the nodata), and no other cell has -32768 in an onset band. The file is on
    the CHIRPS grid (chirps_grid), int16, nodata -32768, and read_bands gives NaN at the missing values."""
    week = np.array(weeks).reshape(ROWS, COLS)
    day = data.draw(arrays(np.int64, (ROWS, COLS), elements=st.integers(120, 243)))
    earliest = data.draw(arrays(np.int64, (ROWS, COLS), elements=st.integers(100, 240)))
    source = data.draw(arrays(np.int64, (ROWS, COLS), elements=st.integers(1, 3)))
    region = data.draw(arrays(np.uint8, (ROWS, COLS), elements=st.integers(1, 7)))
    no_region, no_normal = off
    region[no_region] = 0
    normals = np.full((52, ROWS, COLS), 5.0, np.float32)
    normals[:, no_normal[0], no_normal[1]] = np.nan
    with rain_world() as w:
        w.put_marker()
        w.put_regions()
        w.put_weekly(SEASON, 5.0)
        with fake_onset(w, week=week, day=day, earliest=earliest, source=source, region=region):
            rf.season_rain(w.paths, SEASON, normals, np.full((4, 25, ROWS, COLS), 5.0, np.float32))
        path = rf.season_file(w.paths, SEASON)
        names, bands = band_names(path), read_bands(path)
        with rasterio.open(path) as src:
            assert (src.transform, src.crs, (src.height, src.width)) == (*rf.chirps_grid(w.paths),) and src.dtypes[0] == "int16" and src.nodata == -32768
    land = np.ones((ROWS, COLS), dtype=bool)
    land[no_region], land[no_normal] = False, False
    for name, want in (("onset_week", week), ("onset_day_of_year", day), ("onset_source", source), ("onset_earliest_day", earliest), ("onset_region", region)):
        band = bands[names.index(name)]
        assert np.array_equal(band[land], want[land].astype(float)), name
    assert np.isnan(bands[:, ~land]).all()
    assert not np.isnan(bands[:5][:, land]).any()


@given(source=arrays(np.int64, (ROWS, COLS), elements=st.integers(1, 3)), india=arrays(np.bool_, (ROWS, COLS)), region=arrays(np.uint8, (ROWS, COLS), elements=st.integers(0, 7)))
def test_SN9_summary_shares(source, india, region):
    """SN9. The summary counts the cells that are land (onset region above 0) and inside India: onset_rain_share is the share of them whose onset came from the rain rule
    (source 1), to 4 decimals, and onset_fallback_cells the number with source 3 (the fallback day); cells outside India or off land do not count, and the summary
    names the Kerala date and the normal years."""
    land = region > 0
    counted = land & india
    assume(counted.any())
    with rain_world() as w:
        w.put_marker()
        w.put_regions()
        w.put_weekly(SEASON, 5.0)
        with fake_onset(w, source=source, india=india, region=region):
            summary = rf.season_rain(w.paths, SEASON, np.full((52, ROWS, COLS), 5.0, np.float32), np.full((4, 25, ROWS, COLS), 5.0, np.float32))
    assert summary["onset_rain_share"] == round(int((source[counted] == 1).sum()) / int(counted.sum()), 4)
    assert summary["onset_fallback_cells"] == int((source[counted] == 3).sum())
    assert summary["normal_years"] == f"1981-{SEASON - 1}" and summary["kerala_onset"] == "1985-05-25"
