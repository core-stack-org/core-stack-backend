"""The ORACLE for the drought property tests: a plain-Python statement of what each piece should compute.

Every function here is a slow, one-pixel-at-a-time, loop-based reading of the rule as the code's own docstrings and the
method note describe it in words ("a dry week has less than 50% of normal rainfall", "severe: at least 2 indicators
severe and the third at least moderate", "week w takes the worst class of the windows that contain it"). None of it is
copied from the vectorised code under test, and none of it imports that code, so a test that compares the two can
actually disagree. The thresholds are written out again here, on purpose, for the same reason: a test that imported
them from `rules.py` would agree with the code by construction and could never catch a wrong number.

Where the code's docstring leaves a choice open, the choice the code makes is marked DECISION with the reason, so that
a reader can see which parts of the oracle are the method and which are a reading of it.

Classes everywhere: 0 none/normal, 1 mild (windows and weeks) or moderate (impacts), 2 moderate (windows) or severe
(impacts), 3 severe (windows). See `window_class` for the two scales.
"""
import datetime as dt
import math

import numpy as np
from scipy import stats

# ----------------------------------------------------------------------------------------------------
# Thresholds, from the Manual for Drought Management (updated to December 2020), as the code's comments quote them
# ----------------------------------------------------------------------------------------------------
VCI_SEVERE_BELOW, VCI_MODERATE_BELOW = 40.0, 60.0        # table 3.4: below 40 severe; 40 up to (not incl.) 60 moderate
MAI_SEVERE_UP_TO, MAI_MODERATE_UP_TO = 50.0, 75.0        # table 3.7: 50 or less severe; above 50 to 75 moderate
SOWN_SEVERE_UP_TO, SOWN_MODERATE_BELOW = 75.0, 85.0      # 3.2.3.1: 75 or less severe; below 85 moderate
DRY_WEEK_SHARE = 0.5                                     # 3.2.1 B: a dry week has less than 50% of its normal rain
DRY_SPELL_WEEKS = 4
SCANTY_DEVIATION = -60.0                                 # table 3.1: -60% or worse
SPI_TRIGGER = -1.5
WINDOW_WEEKS = 4
FIRST_WEEK, LAST_WEEK = 19, 43                           # a season's weeks (7 May to 28 October)
LAST_WINDOW_START = LAST_WEEK - WINDOW_WEEKS + 1         # 40: the last window that ends by week 43


# ----------------------------------------------------------------------------------------------------
# The calendar: IMD standard meteorological weeks
# ----------------------------------------------------------------------------------------------------

def is_leap(year):
    return year % 4 == 0 and (year % 100 != 0 or year % 400 == 0)


def week_table(year):
    """[(first day, last day)] of weeks 1..52, found by walking through the year.

    52 weeks; week 1 starts on 1 January; every week has 7 days except week 9 (26 Feb - 4 Mar), which takes 29 February in
    a leap year, and week 52, which takes whatever is left of the year (8 days)."""
    weeks, day = [], dt.date(year, 1, 1)
    for number in range(1, 52):
        length = 8 if (number == 9 and is_leap(year)) else 7
        weeks.append((day, day + dt.timedelta(days=length - 1)))
        day += dt.timedelta(days=length)
    weeks.append((day, dt.date(year, 12, 31)))
    return weeks


def week_of(day):
    for number, (first, last) in enumerate(week_table(day.year), start=1):
        if first <= day <= last:
            return number
    raise AssertionError(day)


def composites(year):
    """[(first day, last day)] of the year's MODIS 8-day composites: they start on day 1, 9, 17, ... and the 46th stops at
    31 December."""
    out = []
    for k in range(46):
        first = dt.date(year, 1, 1) + dt.timedelta(days=8 * k)
        out.append((first, min(first + dt.timedelta(days=7), dt.date(year, 12, 31))))
    return out


def composite_share_in_window(window_first, window_last):
    """{composite first day: (days of it inside the window) / (its length)}, for composites with any day inside, found by
    looking at every day of the window and asking which composite it belongs to."""
    inside, length = {}, {}
    day = window_first
    while day <= window_last:
        for first, last in composites(day.year):
            if first <= day <= last:
                inside[first] = inside.get(first, 0) + 1
                length[first] = (last - first).days + 1
        day += dt.timedelta(days=1)
    return {first: inside[first] / length[first] for first in inside}


# ----------------------------------------------------------------------------------------------------
# Indicator classes and the decision rule
# ----------------------------------------------------------------------------------------------------

def vci_impact(vci):
    if vci is None or math.isnan(vci):
        return 0                                      # DECISION (rule A): a missing value counts as normal
    if vci < VCI_SEVERE_BELOW:
        return 2
    return 1 if vci < VCI_MODERATE_BELOW else 0


def mai_impact(mai):
    if mai is None or math.isnan(mai):
        return 0
    if mai <= MAI_SEVERE_UP_TO:
        return 2
    return 1 if mai <= MAI_MODERATE_UP_TO else 0


def sown_impact(sown):
    if sown is None or math.isnan(sown):
        return 0
    if sown <= SOWN_SEVERE_UP_TO:
        return 2
    return 1 if sown < SOWN_MODERATE_BELOW else 0


def rain_trigger(dry_spell, deviation, spi):
    """Any one of: a dry spell in the window, scanty rainfall (-60% or worse), SPI below -1.5. A missing deviation or SPI
    does not fire its condition."""
    scanty = (not math.isnan(deviation)) and deviation <= SCANTY_DEVIATION
    dry_index = (not math.isnan(spi)) and spi < SPI_TRIGGER
    return bool(dry_spell) or scanty or dry_index


def window_class(trigger, impacts):
    """impacts: the three impact classes (VCI, MAI, area sown), each 0 normal, 1 moderate, 2 severe.

    No trigger: 0 (none). Otherwise: 3 severe when at least two impacts are severe and the third at least moderate;
    2 moderate when at least two are moderate or worse; else 1 mild."""
    if not trigger:
        return 0
    severe = sum(1 for i in impacts if i == 2)
    at_least_moderate = sum(1 for i in impacts if i >= 1)
    if severe >= 2 and at_least_moderate == 3:
        return 3
    if at_least_moderate >= 2:
        return 2
    return 1


def weekly_labels(window_classes):
    """The class of each week of the season from the classes of its windows.

    window_classes[i] belongs to the window that starts in the season's i-th week and covers weeks i .. i+3. A week takes
    the worst class among the windows that contain it. n windows give n + 3 weeks."""
    n = len(window_classes)
    labels = []
    for week in range(n + WINDOW_WEEKS - 1):
        containing = [window_classes[i] for i in range(n) if i <= week <= i + WINDOW_WEEKS - 1]
        labels.append(max(containing))
    return labels


def runs(flags):
    """Lengths of the maximal runs of True in a sequence."""
    lengths, current = [], 0
    for flag in flags:
        if flag:
            current += 1
        else:
            if current:
                lengths.append(current)
            current = 0
    if current:
        lengths.append(current)
    return lengths


def dry_spell_total(dry):
    """Weeks that lie inside a run of 4 or more dry weeks."""
    return sum(length for length in runs(dry) if length >= DRY_SPELL_WEEKS)


def longest_dry_spell(dry):
    """Length of the longest run of dry weeks if that is a dry spell (4 or more), else 0."""
    lengths = runs(dry)
    best = max(lengths) if lengths else 0
    return best if best >= DRY_SPELL_WEEKS else 0


def is_dry_week(rain, normal):
    return (not math.isnan(rain)) and (not math.isnan(normal)) and rain < normal * DRY_WEEK_SHARE


# ----------------------------------------------------------------------------------------------------
# SPI: a gamma fit to the past window totals, with a point mass at zero
# ----------------------------------------------------------------------------------------------------

def gamma_fit(totals):
    """(alpha, beta, share of zero totals) by Thom's approximation, as in the standard SPI; (nan, nan, share) when there
    are fewer than 3 rainy totals or the fit does not exist (all rainy totals equal)."""
    totals = [float(t) for t in totals]
    zero_share = sum(1 for t in totals if t <= 0) / len(totals)
    rainy = [t for t in totals if t > 0]
    if len(rainy) < 3 or any(math.isnan(t) for t in totals):
        return math.nan, math.nan, zero_share
    mean = sum(rainy) / len(rainy)
    a = math.log(mean) - sum(math.log(t) for t in rainy) / len(rainy)
    if not a > 0:
        return math.nan, math.nan, zero_share
    alpha = (1 + math.sqrt(1 + 4 * a / 3)) / (4 * a)
    return alpha, mean / alpha, zero_share


def spi(total, alpha, beta, zero_share):
    """Standard normal quantile of P(rain <= total), where P puts mass `zero_share` at zero and a gamma(alpha, beta)
    distribution on the rest. The probability is kept 1e-6 away from 0 and 1."""
    if math.isnan(alpha) or math.isnan(total):
        return math.nan
    if total > 0:
        cdf = zero_share + (1 - zero_share) * stats.gamma.cdf(total, a=alpha, scale=beta)
    else:
        cdf = zero_share
    return float(stats.norm.ppf(min(max(cdf, 1e-6), 1 - 1e-6)))


# ----------------------------------------------------------------------------------------------------
# Vegetation (VCI) and moisture (MAI)
# ----------------------------------------------------------------------------------------------------

def normalized_difference(a, b, nodata=-28672):
    if a == nodata or b == nodata or a + b == 0:
        return math.nan
    return (a - b) / (a + b)


def is_clear(state):
    """MODIS StateQA: clear when the cloud state (bits 0-1) is 0 (clear) or 3 (not set), there is no cloud shadow (bit 2)
    and no internal cloud flag (bit 10); 65535 is no data."""
    if state == 65535:
        return False
    cloud_state = state & 0b11
    shadow = (state >> 2) & 1
    internal = (state >> 10) & 1
    return cloud_state in (0, 3) and shadow == 0 and internal == 0


def window_max(values, clear):
    """(value, fallback): the highest clear value; if no image is clear, the highest of all images and fallback True; NaN
    values are ignored; no values at all gives (nan, False)."""
    pairs = [(v, c) for v, c in zip(values, clear) if not math.isnan(v)]
    clear_values = [v for v, c in pairs if c]
    if clear_values:
        return max(clear_values), False
    if pairs:
        return max(v for v, _ in pairs), True
    return math.nan, False


def vci(value, history):
    """(value - lowest) / (highest - lowest) x 100 over the history (NaN ignored), kept within 0..100; NaN when the history
    is empty, has no spread, or the value is missing."""
    seen = [h for h in history if not math.isnan(h)]
    if not seen or math.isnan(value):
        return math.nan
    low, high = min(seen), max(seen)
    if not high > low:
        return math.nan
    return min(max((value - low) / (high - low) * 100, 0.0), 100.0)


def mai(et_values, pet_values, weights, scale=0.1, valid_max=32700):
    """100 x (sum w*ET*scale) / (sum w*PET*scale) over the composites, or NaN when any composite is missing (None), coded
    (above valid_max), negative, or the PET sum is not positive."""
    et_sum = pet_sum = 0.0
    for e, p, w in zip(et_values, pet_values, weights):
        if e is None or p is None or e > valid_max or p > valid_max or e < 0 or p < 0:
            return math.nan
        et_sum += w * e * scale
        pet_sum += w * p * scale
    if not pet_sum > 0:
        return math.nan
    return et_sum / pet_sum * 100


# ----------------------------------------------------------------------------------------------------
# Monsoon onset
# ----------------------------------------------------------------------------------------------------

def kerala_date(station_rain, days, wet_mm=15.0, min_stations=6, first=(5, 22)):
    """Day of year of the Kerala onset date: the 2nd of the first 2 days in a row, with that 2nd day on or after `first`
    (22 May), on which at least `min_stations` of the stations get `wet_mm` or more. NaN rain counts as dry."""
    def passes(i):
        return sum(1 for r in station_rain[i] if (not math.isnan(r)) and r >= wet_mm) >= min_stations

    start = dt.date(days[0].year, *first)
    for i in range(1, len(days)):
        if days[i] >= start and passes(i) and passes(i - 1):
            return days[i].timetuple().tm_yday
    raise ValueError("no Kerala date")


def onset_pair(area_rain, first_doy, threshold, earliest):
    """(day of year, source) for one cell. The onset is the 2nd of the first 2 days in a row, from the earliest day
    (rounded up) on, whose area rain reaches the threshold; source 1. A cell with no rain test (threshold NaN) gets the
    earliest day, source 2; a cell with no such pair gets the earliest day, source 3.

    area_rain[i] is the rain of day-of-year first_doy + i. The earliest day is kept within the days read, at least the
    second of them (a pair needs a day before it)."""
    n = len(area_rain)
    start = min(max(math.ceil(earliest) - first_doy, 1), n - 1)
    if math.isnan(threshold):
        return start + first_doy, 2
    for i in range(start, n):
        if area_rain[i] >= threshold and area_rain[i - 1] >= threshold:
            return i + first_doy, 1
    return start + first_doy, 3


# ----------------------------------------------------------------------------------------------------
# Land cover: the kharif cropland share and the cropland mask
# ----------------------------------------------------------------------------------------------------
KHARIF = (8, 10, 11)                                    # single kharif, double and triple cropping
PLANTATION, TREES = 13, 6


def lulc_class(value):
    """The class a raw land-cover value counts as: 1-12 as they are, plantation (13) as trees (6), anything else 0."""
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return 0
    value = int(round(value))
    if value == PLANTATION:
        return TREES
    return value if 1 <= value <= 12 else 0


# ----------------------------------------------------------------------------------------------------
# Grouping pixels into micro-watersheds
# ----------------------------------------------------------------------------------------------------

def group_mean(groups, values, n):
    out = []
    for g in range(n):
        members = [v for gg, v in zip(groups, values) if gg == g and not math.isnan(v)]
        out.append(sum(members) / len(members) if members else math.nan)
    return out


def group_ratio(groups, num, den, n):
    out = []
    for g in range(n):
        pairs = [(a, b) for gg, a, b in zip(groups, num, den) if gg == g and not math.isnan(a) and not math.isnan(b)]
        total_den = sum(b for _, b in pairs)
        out.append(sum(a for a, _ in pairs) / total_den if total_den > 0 else math.nan)
    return out


def weighted_median(groups, values, weights, n):
    """Per group: the lowest value such that at least half of the group's weight lies at or below it (NaN values skipped)."""
    out = []
    for g in range(n):
        members = sorted((v, w) for gg, v, w in zip(groups, values, weights) if gg == g and not math.isnan(v))
        if not members:
            out.append(math.nan)
            continue
        half, running = sum(w for _, w in members) / 2, 0.0
        for v, w in members:
            running += w
            if running >= half:
                out.append(v)
                break
    return out
