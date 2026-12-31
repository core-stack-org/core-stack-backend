"""The labels and the summary of a pixel for a season (primer 2.8; classify.classify_arrays; the summary bands are classify.SUMMARY_NAMES).

classify.classify_arrays(onset, triggers, vci, mai, sown, crop, fallback, dry_total, dry_longest) -> (labels, summary), uint8:
    labels  (25, rows, cols): weeks 19-43; from the onset week on, the weekly class (rules.weekly_labels of the windows); 255 (no data) before
            the onset week, on non-cropland pixels, and where there is no onset (outside CHIRPS land)
    summary weeks_none/mild/moderate/severe (255 on non-cropland), season_weeks (weeks from the onset week to 43), dry_spell_weeks,
            longest_dry_spell_weeks (NaN -> 0), onset_week, cropland (0/1), windows_cloud_fallback (windows from the onset week with the flag 1;
            255 on non-cropland); every band 255 where there is no onset
Shapes: onset, sown, crop, dry_total, dry_longest (rows, cols); triggers, vci, mai, fallback (22, rows, cols).
Start from: S.season_cases(), S.pixel(case, j); oracle.season (one pixel, labels and summary dict).
"""
import tempfile
from pathlib import Path
from unittest import mock

import numpy as np
import rasterio
from hypothesis import given, settings, strategies as st
from rasterio.transform import Affine, from_origin
from rasterio.windows import Window, transform as window_transform

from computing.drought.local import classify, cropland, moisture, rainfall, rules, vegetation
from computing.drought.local.config import RAIN_RECORD_START, Paths
from computing.drought.local.grid import EARTH_RADIUS
from computing.drought.local.store import band_names, to_int16, write_stack
from computing.drought.local.properties.rules import oracle, strategies as S

SEASON = 2020
NAN = float("nan")
PIXEL = 463.3127165                                    # metres, the 500 m MODIS pixel
SIZE = 24                                              # pixels on a side, near 78E 20N
SINUSOIDAL = "+proj=sinu +R=6371007.181 +units=m +no_defs"
X0, Y0 = EARTH_RADIUS * np.radians(78.0) * np.cos(np.radians(20.0)), EARTH_RADIUS * np.radians(20.0)
CELLS = (2, 2)                                         # CHIRPS cells (0.05 degrees): lon 78.05-78.15, lat 19.92-20.02: the pixels west of 78.05 and south of 19.92 lie outside
CHIRPS_TRANSFORM = from_origin(78.05, 20.02, 0.05, 0.05)


def cell_of_pixel(c, r):
    """(row, column) of the CHIRPS cell holding the centre of pixel (c, r), by longitude and latitude; negative or too large: outside."""
    lat = (Y0 - (r + 0.5) * PIXEL) / EARTH_RADIUS
    lon = np.degrees((X0 + (c + 0.5) * PIXEL) / (EARTH_RADIUS * np.cos(lat)))
    return int(np.floor((np.degrees(lat) - 20.02) / -0.05)), int(np.floor((lon - 78.05) / 0.05))


def raw(path):
    """All bands as stored (uint8, 255 where there is no data), not turned into NaN."""
    with rasterio.open(path) as src:
        return src.read()


class World:
    """One season of every raster classify.classify_season reads, drawn at random: onset, triggers and dry spells per CHIRPS cell; VCI, MAI,
    fallback flags, area sown, cropland and the mask per pixel (values near the limits, and missing)."""
    STAMP = "2023-01-01T00:00:00"
    transform = Affine(PIXEL, 0, X0, 0, -PIXEL, Y0)

    def __init__(self, folder, rng, region):
        self.region = region
        self.paths = Paths.build(folder, folder / "lulc")
        windows = classify.WINDOW_STARTS
        pick = lambda options, shape: rng.choice(options, size=shape)
        self.onset = pick([19.0, 22.0, 30.0, 40.0, 41.0, 43.0, 44.0, NAN], CELLS)
        self.trigger = pick([0.0, 1.0, 1.0, NAN], (len(windows),) + CELLS)
        self.dry_total, self.dry_longest = pick([0.0, 4.0, 9.0, NAN], CELLS), pick([0.0, 4.0, 7.0, NAN], CELLS)
        shape = (len(windows), SIZE, SIZE)
        self.vci, self.mai = pick([0.0, 39.0, 40.0, 59.0, 60.0, 80.0, 100.0, NAN], shape), pick([0.0, 50.0, 51.0, 75.0, 76.0, 100.0, NAN], shape)
        self.fallback = pick([0.0, 1.0, NAN], shape)
        self.sown = pick([0.0, 75.0, 76.0, 84.0, 85.0, 100.0, NAN], (SIZE, SIZE))
        self.crop = rng.random((SIZE, SIZE)) < 0.7
        self.mask = rng.random((SIZE, SIZE)) < 0.9
        self.write()

    def write(self):
        paths, windows = self.paths, classify.WINDOW_STARTS
        tags = {"written_at": self.STAMP}
        # the stage's rasters hold the region only (their origin is the region's corner), the mask and the rain are for the whole grid
        part = (..., slice(self.region.row_off, self.region.row_off + self.region.height),
                slice(self.region.col_off, self.region.col_off + self.region.width))
        transform = window_transform(self.region, self.transform)
        vci, mai, fallback, sown, crop = (a[part] for a in (self.vci, self.mai, self.fallback, self.sown, self.crop))
        write_stack(paths.modis_mask, self.mask.astype(np.uint8), self.transform, SINUSOIDAL, ["mask"], None)
        day = paths.chirps_day(__import__("datetime").date(RAIN_RECORD_START, 1, 1))
        day.parent.mkdir(parents=True, exist_ok=True)
        with rasterio.open(day, "w", driver="GTiff", height=CELLS[0], width=CELLS[1], count=1, dtype="float32", crs="EPSG:4326",
                           transform=CHIRPS_TRANSFORM) as dst:
            dst.write(np.zeros((1,) + CELLS, dtype=np.float32))
        rain = np.concatenate([to_int16(a)[None] for a in (self.onset, self.dry_total, self.dry_longest)] + [to_int16(self.trigger)])
        names = ["onset_week", "dry_spell_weeks", "longest_dry_spell_weeks"] + [f"trigger_w{w:02d}" for w in windows]
        write_stack(rainfall.season_file(paths, SEASON), rain, CHIRPS_TRANSFORM, "EPSG:4326", names, -32768, tags)
        write_stack(vegetation.vci_file(paths, SEASON), np.concatenate([to_int16(vci), to_int16(fallback)]), transform, SINUSOIDAL,
                    [f"vci_w{w:02d}" for w in windows] + [f"cloud_fallback_w{w:02d}" for w in windows], -32768, tags)
        write_stack(moisture.mai_file(paths, SEASON), to_int16(mai), transform, SINUSOIDAL, [f"mai_w{w:02d}" for w in windows], -32768, tags)
        normal = np.stack([crop, crop]).astype(np.uint16)
        write_stack(cropland.normal_file(paths), normal, transform, SINUSOIDAL, ["kharif_share_x10000", "cropland"], cropland.UINT16_NODATA, tags)
        sown = np.where(np.isnan(sown), cropland.UINT16_NODATA, sown).astype(np.uint16)[None]
        write_stack(cropland.share_file(paths, SEASON), sown, transform, SINUSOIDAL, ["area_sown_pct"], cropland.UINT16_NODATA, tags)

    def rewrite(self, path, stamp):
        """The same raster again, with another written_at tag (the stamp is only a text; two writes in a second would look alike)."""
        with rasterio.open(path, "r+") as src:
            src.update_tags(written_at=stamp)

    def expected(self):
        """(labels (25, SIZE, SIZE), summary (10, SIZE, SIZE)) of the whole block, pixel by pixel, from oracle.season."""
        labels = np.full((25, SIZE, SIZE), 255, np.uint8)
        summary = np.full((10, SIZE, SIZE), 255, np.uint8)
        for r in range(SIZE):
            for c in range(SIZE):
                if not self.mask[r, c]:
                    continue
                row, col = cell_of_pixel(c, r)
                land = 0 <= row < CELLS[0] and 0 <= col < CELLS[1]                       # a pixel outside the CHIRPS grid has no rain
                cell = lambda a: float(a[..., row, col]) if land else NAN
                one_labels, one_summary = oracle.season(
                    onset=cell(self.onset), triggers=[float(self.trigger[i, row, col]) if land else NAN for i in range(22)],
                    vci=self.vci[:, r, c].tolist(), mai=self.mai[:, r, c].tolist(), sown=float(self.sown[r, c]), crop=bool(self.crop[r, c]),
                    fallback=self.fallback[:, r, c].tolist(), dry_total=cell(self.dry_total), dry_longest=cell(self.dry_longest))
                labels[:, r, c] = one_labels
                summary[:, r, c] = [one_summary[name] for name in classify.SUMMARY_NAMES]
        return labels, summary


@given(case=S.season_cases())
def test_CS1_season_matches_oracle(case):
    """CS1. Per pixel: labels equal oracle.season(...)[0]. (test_scaffold.py already compares the oracle with the code on random seasons, as a check
    of the oracle; here write the properties of the labels themselves: the next ones.) A cropland pixel with an onset: weeks before the onset week 255,
    weeks from it 0-3.
    Also covered here (by the exact comparison or a pinned example):
    - CS2: For cropland pixels with an onset: weeks_none + weeks_mild + weeks_moderate + weeks_severe == season_weeks, and season_weeks = the weeks from max(onset, 19) to 43 (25 at most, 0 if the onset is after week 43).
    - CS5: dry_spell_weeks and longest_dry_spell_weeks equal dry_total and dry_longest (NaN becomes 0); they are not recomputed here.
    - CS6: windows_cloud_fallback = windows from the onset week with fallback == 1 (NaN and 0 do not count); 255 on non-cropland.
    - CS8: dtype uint8; labels in {0, 1, 2, 3, 255}; shuffling the pixels shuffles labels and summary; the shapes are (25, r, c) and (10, r, c).
    - CS9: For a cropland pixel with an onset: labels[weeks from the onset week] == rules.weekly_labels(classify.window_classes(...)) at those weeks, so a week's class is the worst of the 4 windows that contain it (WK1), not recomputed differently
    """
    args = [case[k] for k in ("onset", "triggers", "vci", "mai", "sown", "crop", "fallback", "dry_total", "dry_longest")]
    labels, summary = classify.classify_arrays(*args)
    pixels = case["onset"].shape[1]
    names = classify.SUMMARY_NAMES
    assert labels.shape == (25, 1, pixels) and summary.shape == (10, 1, pixels) and len(names) == 10
    assert labels.dtype == summary.dtype == np.uint8 and set(np.unique(labels).tolist()) <= {0, 1, 2, 3, 255}
    classes = classify.window_classes(case["onset"], case["triggers"], case["vci"], case["mai"], case["sown"])
    weekly = rules.weekly_labels(classes)
    for j in range(pixels):
        want_labels, want_summary = oracle.season(**S.pixel(case, j))
        assert labels[:, 0, j].tolist() == want_labels
        assert summary[:, 0, j].tolist() == [want_summary[name] for name in names]
        onset, crop = case["onset"][0, j], bool(case["crop"][0, j])
        s = dict(zip(names, summary[:, 0, j].tolist()))
        if onset == onset:                                                                        # an onset: land
            weeks = [w for w in classify.SEASON_WEEKS if w >= onset]
            assert s["season_weeks"] == len(weeks) and s["onset_week"] == onset and s["cropland"] == int(crop)     # CS2, CS7
            assert s["dry_spell_weeks"] == int(np.nan_to_num(case["dry_total"][0, j]))                                # CS5
            assert s["longest_dry_spell_weeks"] == int(np.nan_to_num(case["dry_longest"][0, j]))
            if crop:
                assert s["weeks_none"] + s["weeks_mild"] + s["weeks_moderate"] + s["weeks_severe"] == len(weeks)
                for week in classify.SEASON_WEEKS:
                    index = classify.SEASON_WEEKS.index(week)
                    assert labels[index, 0, j] == (weekly[index, 0, j] if week >= onset else 255)                    # CS9
                assert s["windows_cloud_fallback"] == sum(1 for i, w in enumerate(classify.WINDOW_STARTS)
                                                          if w >= onset and case["fallback"][i, 0, j] == 1)          # CS6
    order = slice(None, None, -1)                                                                 # CS8: each pixel on its own
    flipped = classify.classify_arrays(*[a[..., order] for a in args])
    assert flipped[0].tolist() == labels[..., order].tolist() and flipped[1].tolist() == summary[..., order].tolist()


@given(case=S.season_cases())
def test_CS3_masks_give_255(case):
    """CS3. crop False with an onset: labels all 255; weeks_* and windows_cloud_fallback 255; season_weeks, dry_spell_weeks,
    longest_dry_spell_weeks, onset_week still given; cropland 0.
    Also covered here (by the exact comparison or a pinned example):
    - CS4: onset NaN: labels all 255 and all ten summary bands 255 (outside CHIRPS land), cropland or not.
    - CS7: onset_week = the onset (no onset: 255); cropland = 1 or 0 (255 where no onset).
    """
    names = classify.SUMMARY_NAMES
    for crop in (False, True):
        crops = np.full_like(case["crop"], crop)
        labels, summary = classify.classify_arrays(case["onset"], case["triggers"], case["vci"], case["mai"], case["sown"], crops,
                                                   case["fallback"], case["dry_total"], case["dry_longest"])
        for j in range(case["onset"].shape[1]):
            onset = case["onset"][0, j]
            s = dict(zip(names, summary[:, 0, j].tolist()))
            if onset != onset:                                                    # no onset: outside land, everything is no data
                assert (labels[:, 0, j] == 255).all() and set(s.values()) == {255}
            elif not crop:                                                        # not cropland: no drought weeks, no fallback count
                assert (labels[:, 0, j] == 255).all()
                assert [s[k] for k in ("weeks_none", "weeks_mild", "weeks_moderate", "weeks_severe", "windows_cloud_fallback")] == [255] * 5
                assert s["cropland"] == 0 and s["onset_week"] == onset
                assert s["season_weeks"] == len([w for w in classify.SEASON_WEEKS if w >= onset])
                assert s["dry_spell_weeks"] == int(np.nan_to_num(case["dry_total"][0, j]))
            else:
                assert s["cropland"] == 1 and s["onset_week"] == onset and 255 not in (s["weeks_none"], s["windows_cloud_fallback"])


@given(case=S.season_cases(), onset=st.sampled_from([41.0, 42.0, 43.0, 44.0]))
def test_CS10_late_onset_counts_nothing(case, onset):
    """CS10. Observation: windows start in weeks 19-40, so with the onset in week 41, 42 or 43 no window counts: the pixel gets 3, 2 or 1 season
    weeks, all labelled none (0), however dry (checked in a trial: onset 41 with a trigger and severe indicators everywhere gives labels
    [..., 255, 0, 0, 0], weeks_none 3, season_weeks 3). Onset 44: no weeks (all 255). Pin as an example, or ask whether a late onset should
    be classed from the last window instead."""
    shape = case["onset"].shape
    labels, summary = classify.classify_arrays(
        np.full(shape, onset), np.ones_like(case["triggers"]), np.zeros_like(case["vci"]), np.zeros_like(case["mai"]),
        np.zeros(shape), np.ones(shape, bool), case["fallback"], case["dry_total"], case["dry_longest"])
    weeks = int(44 - onset)                                  # 3, 2, 1 or 0 weeks of the season are left
    s = dict(zip(classify.SUMMARY_NAMES, summary[:, 0, 0].tolist()))
    assert s["season_weeks"] == weeks and s["weeks_none"] == weeks                       # all of them "none", however dry
    assert s["weeks_mild"] == s["weeks_moderate"] == s["weeks_severe"] == 0
    assert labels[:, 0, 0].tolist() == [255] * (25 - weeks) + [0] * weeks
    assert s["windows_cloud_fallback"] == 0                  # no window starts in or after the onset week


@settings(max_examples=6)
@given(seed=st.integers(0, 2**32 - 1))
def test_CS11_classify_season_on_a_world(seed):
    """CS11. classify.classify_season on a tiny world (grid, rain season file, VCI, MAI, cropland files): the label and summary rasters have
    the region's shape, the published copy agrees with the labels, and classify.is_current follows the inputs' written_at tags.
    The world (class World above) has a 24 x 24 block of the 500 m grid and 2 x 2 CHIRPS cells that cover only its north-eastern part, so some pixels lie
    outside the rain grid; the region is a window inside the block, whose rasters are cut to the region as the stage writes them. Every pixel is
    compared with oracle.season."""
    rng = np.random.default_rng(seed)
    with tempfile.TemporaryDirectory() as folder:
        region = Window(2, 1, 20, 22)
        world = World(Path(folder), rng, region)
        paths = world.paths
        classify.classify_season(paths, SEASON, region)
        first = (raw(classify.labels_file(paths, SEASON)).tolist(), raw(classify.summary_file(paths, SEASON)).tolist())
        with mock.patch.object(classify, "STRIP_ROWS", 7):                                          # the same in strips of 7 rows (4 strips)
            classify.classify_season(paths, SEASON, region)
        assert (raw(classify.labels_file(paths, SEASON)).tolist(), raw(classify.summary_file(paths, SEASON)).tolist()) == first
        labels, summary = raw(classify.labels_file(paths, SEASON)), raw(classify.summary_file(paths, SEASON))
        assert labels.shape == (25, region.height, region.width) and summary.shape == (10, region.height, region.width)
        assert band_names(classify.labels_file(paths, SEASON)) == [f"week_{w:02d}" for w in classify.SEASON_WEEKS]
        assert band_names(classify.summary_file(paths, SEASON)) == classify.SUMMARY_NAMES
        want_labels, want_summary = world.expected()
        rows, cols = slice(region.row_off, region.row_off + region.height), slice(region.col_off, region.col_off + region.width)
        assert labels.tolist() == want_labels[:, rows, cols].tolist()                          # every pixel, as the oracle says
        assert summary.tolist() == want_summary[:, rows, cols].tolist()
        with rasterio.open(classify.labels_file(paths, SEASON)) as src:                         # the grid of the region
            tags = src.tags()
            assert tags["season"] == str(SEASON) and tags["weeks"] == "19-43" and tags["region"] == paths.region_key
            assert tags["classes"] == "0 none, 1 mild, 2 moderate, 3 severe" and tags["inputs_written_at"] == ";".join([world.STAMP] * 5)
            assert src.transform == window_transform(region, world.transform) and src.nodata == 255 and src.dtypes[0] == "uint8"
        published = classify.published_file(paths, SEASON)                                       # the published copy: the summary, as is
        with rasterio.open(published) as src:
            assert src.crs.to_string() == "EPSG:4326" and src.count == 10 and list(src.descriptions) == classify.SUMMARY_NAMES
            assert src.dtypes[0] == "uint8" and src.nodata == 255
            copy = src.read()
        for band in range(10):
            assert set(np.unique(copy[band]).tolist()) <= set(np.unique(summary[band]).tolist()) | {255}
        assert classify.is_current(paths, SEASON)                                                # follows the inputs' written_at tags
        world.rewrite(moisture.mai_file(paths, SEASON), stamp="2000-01-02T00:00:00")
        assert not classify.is_current(paths, SEASON)
        world.rewrite(moisture.mai_file(paths, SEASON), stamp=world.STAMP)
        assert classify.is_current(paths, SEASON)
        published.unlink()
        assert not classify.is_current(paths, SEASON)
