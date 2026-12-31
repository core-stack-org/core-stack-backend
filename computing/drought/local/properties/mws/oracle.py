"""Restatements for the micro-watershed (MWS) properties, written from the primer (section 2.9), not from mws.py.

Pixels are found by a point-in-polygon test of the pixel centre (ray casting, with the points on an edge set apart, because the
code and the test could rightly disagree on them). The aggregation is plain Python over lists. Dry weeks, dry spells, SPI and the
rain trigger reuse the one-pixel restatements of reference.py, applied to the MWS's own values.
"""
import datetime as dt
import math
from fractions import Fraction

from computing.drought.local.properties import reference
from computing.drought.local.properties.reference import group_mean, group_ratio, weighted_median  # noqa: F401

SIZE = 24
EDGE = 1e-9
SEASON_FIRST_WEEK, SEASON_LAST_WEEK = 19, 43


# ---- which pixels belong to an MWS ------------------------------------------------------------------------------------

def position(corners, x, y):
    """'inside', 'outside' or 'edge' for the point (x, y) against the closed ring `corners` (pixel units)."""
    inside = False
    for (x1, y1), (x2, y2) in zip(corners, corners[1:]):
        dx, dy = x2 - x1, y2 - y1
        length2 = dx * dx + dy * dy
        t = 0.0 if length2 == 0 else max(0.0, min(1.0, ((x - x1) * dx + (y - y1) * dy) / length2))
        if math.hypot(x - (x1 + t * dx), y - (y1 + t * dy)) < EDGE:
            return "edge"
        if (y1 > y) != (y2 > y) and x < x1 + (y - y1) * dx / (y2 - y1):
            inside = not inside
    return "inside" if inside else "outside"


def centre_pixels(corners, size=SIZE):
    """(inside, edge): the (column, row) pixels whose centre (c + .5, r + .5) lies inside the polygon, and those on its edge."""
    inside, edge = set(), set()
    for r in range(size):
        for c in range(size):
            where = position(corners, c + 0.5, r + 0.5)
            if where == "inside":
                inside.add((c, r))
            elif where == "edge":
                edge.add((c, r))
    return inside, edge


def touched_pixels(corners, size=SIZE):
    """The pixels whose square touches the polygon (for an MWS with no pixel centre inside it)."""
    from shapely.geometry import Polygon, box
    polygon = Polygon(corners)
    return {(c, r) for r in range(size) for c in range(size) if polygon.intersects(box(c, r, c + 1, r + 1))}


# ---- weighted means over cells -----------------------------------------------------------------------------------------

def cell_mean(counts, values):
    """The mean of the cells' values, each cell weighted by the number of the MWS's pixels it holds; cells without a value are
    skipped; NaN if nothing is left. counts, values: one entry per cell."""
    pairs = [(n, v) for n, v in zip(counts, values) if n > 0 and not math.isnan(v)]
    total = sum(n for n, _ in pairs)
    return sum(n * v for n, v in pairs) / total if total else math.nan


def week_of_day(season, day_of_year):
    return reference.week_of(dt.date(season, 1, 1) + dt.timedelta(days=int(day_of_year) - 1))


def onset_day_of(counts, onset_days):
    """The MWS's onset day: the weighted median of the onset days of the cells that hold some of its pixels (weights: the pixels), NaN
    where none of those has an onset. (A cell with no pixel of the MWS is left out, whatever its day.)"""
    cells = [(day, n) for day, n in zip(onset_days, counts) if n > 0]
    return weighted_median([0] * len(cells), [d for d, _ in cells], [n for _, n in cells], 1)[0]


def mws_rain(season, counts, weekly, normal, spi, onset_days):
    """What the layer should hold for the rain of one MWS. counts: pixels per cell; weekly, normal: 52 lists (one value per cell);
    spi: one list per window; onset_days: one day of the year per cell (NaN = none).

    Returns dict: onset_day, onset_week, weekly (the MWS's mean rain per week), normal, dry (the 52 weeks, from the means), dry_spell_weeks,
    longest_dry_spell, deviation (per window, from the window totals of the means), spi (per window, the mean of the cells' SPI),
    dry_spell (per window), trigger (per window)."""
    mean_weekly = [cell_mean(counts, week) for week in weekly]
    mean_normal = [cell_mean(counts, week) for week in normal]
    dry = [reference.is_dry_week(r, n) for r, n in zip(mean_weekly, mean_normal)]
    day = onset_day_of(counts, onset_days)
    onset_week = math.nan if math.isnan(day) else week_of_day(season, day)
    if math.isnan(onset_week):
        after = []
    else:
        after = dry[int(onset_week) - 1:SEASON_LAST_WEEK]                  # dry weeks counted from the onset week to week 43
    out = {"onset_day": day, "onset_week": onset_week, "weekly": mean_weekly, "normal": mean_normal, "dry": dry,
           "dry_spell_weeks": reference.dry_spell_total(after), "longest_dry_spell": reference.longest_dry_spell(after),
           "deviation": [], "spi": [], "dry_spell": [], "trigger": []}
    for i, start in enumerate(range(SEASON_FIRST_WEEK, SEASON_FIRST_WEEK + len(spi))):
        total, usual = sum(mean_weekly[start - 1:start + 3]), sum(mean_normal[start - 1:start + 3])
        deviation = (total - usual) / usual * 100 if usual > 0 else math.nan
        index = cell_mean(counts, spi[i])
        spell = all(dry[start - 1:start + 3])
        out["deviation"].append(deviation)
        out["spi"].append(index)
        out["dry_spell"].append(spell)
        out["trigger"].append(reference.rain_trigger(spell, deviation, index))
    return out


# ---- indicators over the cropland pixels ---------------------------------------------------------------------------------

def vci_of_mws(vci_values, crop):
    """Mean VCI over the cropland pixels of the MWS (pixels without a value skipped); NaN with none."""
    values = [v for v, c in zip(vci_values, crop) if c and not math.isnan(v)]
    return sum(values) / len(values) if values else math.nan


def mai_of_mws(et_values, pet_values, crop):
    """100 x the sum of ET / the sum of PET over the cropland pixels that have both; NaN if the PET sum is not above 0.
    Also returns the mean ET and mean PET over those pixels."""
    pairs = [(e, p) for e, p, c in zip(et_values, pet_values, crop) if c and not math.isnan(e) and not math.isnan(p)]
    et, pet = sum(e for e, _ in pairs), sum(p for _, p in pairs)
    mai = 100 * et / pet if pet > 0 else math.nan
    mean_et = et / len(pairs) if pairs else math.nan
    mean_pet = pet / len(pairs) if pairs else math.nan
    return mai, mean_et, mean_pet


def sown_of_mws(kharif, valid, normal):
    """The MWS's kharif share this season as a percent of its average share: (sum kharif / sum valid) / (sum normal x valid / sum valid)
    x 100, over the pixels with valid cells, a normal and a kharif count; NaN if the average is not above 0. Exact (Fraction)."""
    rows = [(Fraction(int(k)), Fraction(int(v)), Fraction(n).limit_denominator(10 ** 9))
            for k, v, n in zip(kharif, valid, normal) if v > 0 and not math.isnan(n) and not math.isnan(k)]
    total_valid = sum(v for _, v, _ in rows)
    if not total_valid:
        return math.nan, math.nan
    season = sum(k for k, _, _ in rows) / total_valid
    usual = sum(n * v for _, v, n in rows) / total_valid
    return (season, season / usual * 100) if usual > 0 else (season, math.nan)


# ---- causality ------------------------------------------------------------------------------------------------------------
CLASS_TEXT = {1: "mild", 2: "moderate", 3: "severe"}
IMPACT_TEXT = {0: "normal", 1: "moderate", 2: "severe"}
TRIGGER_TEXT = ("dry spell", "scanty rain", "SPI")


def combination(window_class, dry_spell, scanty, spi_low, vci, mai, sown):
    """The text of one window's combination, e.g. 'moderate: scanty rain + SPI; VCI moderate, MAI severe, area sown normal'."""
    fired = [name for name, on in zip(TRIGGER_TEXT, (dry_spell, scanty, spi_low)) if on]
    return (f"{CLASS_TEXT[window_class]}: {' + '.join(fired)}; VCI {IMPACT_TEXT[vci]}, MAI {IMPACT_TEXT[mai]}, "
            f"area sown {IMPACT_TEXT[sown]}")


def top_three(entries):
    """entries: [(text, window class, windows)]. The three most frequent, most frequent first; on a tie the worse class, then the text."""
    ranked = sorted(entries, key=lambda e: (-e[2], -e[1], e[0]))
    return {text: n for text, _, n in ranked[:3]}


def is_drought_year(weeks_moderate, weeks_severe):
    return weeks_moderate + weeks_severe > 5


# ---- the classes of one MWS, from its own numbers -------------------------------------------------------------------------------

def window_classes(onset_week, triggers, vci, mai, sown):
    """The class of each of the 22 windows (start weeks 19..40) of one MWS: 0 for a window that starts before the onset week or
    where there is no onset, else the 2020 rule on the trigger and the three impacts (a missing indicator counts as normal).
    triggers, vci, mai: one value per window; sown: one value."""
    classes = []
    for i, (trigger, v, m) in enumerate(zip(triggers, vci, mai)):
        if math.isnan(onset_week) or SEASON_FIRST_WEEK + i < onset_week:
            classes.append(0)
        else:
            classes.append(reference.window_class(trigger, (reference.vci_impact(v), reference.mai_impact(m), reference.sown_impact(sown))))
    return classes


def season_labels(classes, onset_week, crop):
    """The label of each week 19..43 as the layer holds it: the worst class of the windows containing the week, and 255 (no data)
    for a week before the onset week, and for an MWS with no onset or no cropland."""
    weekly = reference.weekly_labels(classes)
    return [label if crop and not math.isnan(onset_week) and SEASON_FIRST_WEEK + k >= onset_week else 255 for k, label in enumerate(weekly)]
