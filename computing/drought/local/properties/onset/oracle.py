"""Plain-Python restatements of the onset formulas, written from the primer (section 2.3), not from onset.py.

Use these as the expected value in a test. For the Kerala date and the two-day rain test, the independent versions are
already in `reference.py` (`reference.kerala_date`, `reference.onset_pair`).
"""
import math

import numpy as np

# The region table of the primer (section 2.3), written out again on purpose: a test that compares the code's table with
# this one catches a changed number. (code: name, rain threshold mm a day or None, front speed degrees a day, margin days)
PRIMER_REGIONS = {
    1: ("Central India", 2.5, 0.75, 3),
    2: ("East India", 5.0, 1.0, 0),
    3: ("Northwest India", 1.0, 0.75, 3),
    4: ("South Peninsula", 0.5, 0.5, 5),
    5: ("Northeast", 0.5, 2.0, 5),
    6: ("Jammu & Kashmir", 1.0, 0.75, 3),
    7: ("Ladakh", None, 0.75, 0),
}
# The example states the primer lists for each region (section 2.3), upper case as the code writes them. The primer gives
# examples only, not every state, so the rest of onset.STATE_REGION has no independent statement to compare with.
PRIMER_STATE_EXAMPLES = {
    "MADHYA PRADESH": 1, "GUJARAT": 1, "MAHARASHTRA": 1, "ODISHA": 1,
    "BIHAR": 2, "JHARKHAND": 2, "WEST BENGAL": 2,
    "RAJASTHAN": 3, "PUNJAB": 3, "UTTAR PRADESH": 3, "DELHI": 3,
    "KERALA": 4, "KARNATAKA": 4, "TAMIL NADU": 4, "TELANGANA": 4,
    "ASSAM": 5, "MEGHALAYA": 5, "SIKKIM": 5,
    "JAMMU AND KASHMIR": 6,
    "LADAKH": 7,
}
KERALA_LATITUDE = 10.0          # primer: the front is taken to start from 10 degrees north
AREA_BOX = 21                   # cells a side
LAST_DAY_READ = (8, 31)


def latitude_limit(kerala, lat, speed):
    """Kerala date + max(0, latitude - 10) / speed."""
    return kerala + max(0.0, lat - KERALA_LATITUDE) / speed


def usual_lag_floor(kerala, usual_lag, margin):
    """The Kerala date plus the usual lag less the margin, but never before the Kerala date."""
    return max(kerala + usual_lag - margin, kerala)


def earliest_day(limit, floor):
    """The later of the limit and the floor, rounded up to a whole day."""
    return math.ceil(max(limit, floor))


def median_lag(lags):
    """Median of the lags of the past years, missing (NaN) years skipped; 0 when there is none."""
    present = sorted(x for x in lags if not math.isnan(x))
    if not present:
        return 0.0
    mid = len(present) // 2
    return float(present[mid]) if len(present) % 2 else (present[mid - 1] + present[mid]) / 2


def area_rain_cell(day, india, row, col):
    """Mean rain of the India cells in the 21 x 21 box centred on (row, col) of one day's (rows, cols) rain; NaN rain
    counts as 0; NaN when the box holds no India cell. Cells beyond the edge of the grid are not in the box."""
    half = AREA_BOX // 2
    r0, r1 = max(row - half, 0), min(row + half + 1, day.shape[0])
    c0, c1 = max(col - half, 0), min(col + half + 1, day.shape[1])
    members = [(r, c) for r in range(r0, r1) for c in range(c0, c1) if india[r, c]]
    if not members:
        return math.nan
    return float(sum(0.0 if math.isnan(day[r, c]) else day[r, c] for r, c in members) / len(members))
