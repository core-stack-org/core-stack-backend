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
import numpy as np
import pytest
from hypothesis import given, strategies as st

from computing.drought.local import classify
from computing.drought.local.properties.rules import oracle, strategies as S
from computing.drought.local.properties.scaffold import to_write


@to_write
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
    - CS9: For a cropland pixel with an onset: labels[weeks from the onset week] == rules.weekly_labels(classify.window_classes(...)) at those weeks, so a week's class is the worst of the 4 windows that contain it (WK1), not recomputed differently here.
    """


@to_write
@given(case=S.season_cases())
def test_CS3_masks_give_255(case):
    """CS3. crop False with an onset: labels all 255; weeks_* and windows_cloud_fallback 255; season_weeks, dry_spell_weeks,
    longest_dry_spell_weeks, onset_week still given; cropland 0.
    Also covered here (by the exact comparison or a pinned example):
    - CS4: onset NaN: labels all 255 and all ten summary bands 255 (outside CHIRPS land), cropland or not.
    - CS7: onset_week = the onset (no onset: 255); cropland = 1 or 0 (255 where no onset).
    """


@to_write
@given(case=S.season_cases())
def test_CS10_late_onset_counts_nothing(case):
    """CS10. Observation: windows start in weeks 19-40, so with the onset in week 41, 42 or 43 no window counts: the pixel gets 3, 2 or 1 season
    weeks, all labelled none (0), however dry (checked in a trial: onset 41 with a trigger and severe indicators everywhere gives labels
    [..., 255, 0, 0, 0], weeks_none 3, season_weeks 3). Onset 44: no weeks (all 255). Pin as an example, or ask whether a late onset should
    be classed from the last window instead."""


@to_write
def test_CS11_classify_season_on_a_world():
    """CS11. classify.classify_season on a tiny world (grid, rain season file, VCI, MAI, cropland files): the label and summary rasters have
    the region's shape, the published copy agrees with the labels, and classify.is_current follows the inputs' written_at tags. Needs a world
    like mws/world.py with the pixel and CHIRPS grids: ask whether to extend it."""
