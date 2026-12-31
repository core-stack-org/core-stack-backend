"""Restatements of the 2020 rule, written from the primer (section 2.8), not from rules.py or classify.py.

The one-pixel impact limits, rain trigger, window class and weekly labels are already in reference.py and are re-exported here.
Added: the limits as a table, and the windows and the season of one pixel (classify.window_classes, classify.classify_arrays).
"""
import math

from computing.drought.local.properties.reference import (  # noqa: F401
    mai_impact, rain_trigger, sown_impact, vci_impact, weekly_labels, window_class)

WINDOW_STARTS = list(range(19, 41))          # 22 windows
SEASON_WEEKS = list(range(19, 44))           # 25 weeks
NODATA = 255

# (severe test, moderate test) of each indicator, written as the primer states them (section 2.8): which side of a limit is in.
LIMITS = {
    "vci": (lambda v: v < 40, lambda v: v < 60),
    "mai": (lambda v: v <= 50, lambda v: v <= 75),
    "sown": (lambda v: v <= 75, lambda v: v < 85),
}
IMPACT = {"vci": vci_impact, "mai": mai_impact, "sown": sown_impact}


def impact(name, value):
    """0 normal, 1 moderate, 2 severe; a missing value is normal."""
    return 0 if math.isnan(value) else IMPACT[name](value)


def window_classes(onset, triggers, vci, mai, sown):
    """The class of each of the 22 windows of one pixel. onset: week or NaN; triggers, vci, mai: 22 values; sown: one value.
    A window counts only from the onset week on, and only a trigger value of exactly 1 is a trigger."""
    out = []
    for i, week in enumerate(WINDOW_STARTS):
        counted = not math.isnan(onset) and week >= onset
        fired = counted and triggers[i] == 1
        out.append(window_class(fired, (impact("vci", vci[i]), impact("mai", mai[i]), impact("sown", sown))))
    return out


def season(onset, triggers, vci, mai, sown, crop, fallback, dry_total, dry_longest):
    """The labels of weeks 19-43 (list of 25, 255 where there is no label) and the summary (dict by classify.SUMMARY_NAMES) of one pixel."""
    land = not math.isnan(onset)
    classes = window_classes(onset, triggers, vci, mai, sown)
    labels_all = weekly_labels(classes)
    in_season = [land and week >= onset for week in SEASON_WEEKS]
    labels = [labels_all[i] if (in_season[i] and crop) else NODATA for i in range(25)]
    summary = {}
    for name, cls in zip(("weeks_none", "weeks_mild", "weeks_moderate", "weeks_severe"), range(4)):
        summary[name] = sum(1 for lab, ins in zip(labels, in_season) if ins and lab == cls)
    summary["season_weeks"] = sum(in_season)
    summary["dry_spell_weeks"] = 0 if math.isnan(dry_total) else int(dry_total)
    summary["longest_dry_spell_weeks"] = 0 if math.isnan(dry_longest) else int(dry_longest)
    summary["onset_week"] = int(onset) if land else 0
    summary["cropland"] = int(crop)
    summary["windows_cloud_fallback"] = sum(1 for week, f in zip(WINDOW_STARTS, fallback) if land and week >= onset and f == 1)
    if not land:
        return [NODATA] * 25, {k: NODATA for k in summary}
    if not crop:
        for k in ("weeks_none", "weeks_mild", "weeks_moderate", "weeks_severe", "windows_cloud_fallback"):
            summary[k] = NODATA
    return labels, summary
