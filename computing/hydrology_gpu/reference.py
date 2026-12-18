"""Plain-NumPy reference for the hydrology runoff pipeline: the oracle the real code is tested against.

It states, with no GPU, no Earth Engine and no files, what the pipeline is supposed to compute. It follows the
hydrology primer (hardening/hydrology/primer, chapter "Hydrology") and is written from those formulas, with explicit
branches, NOT copied from algorithms/runoff.py: a copy could only repeat that file's mistakes. The engineering
contract, hardening/hydrology/hydrology.md, does not exist yet; until it does, the primer is the contract.

The reference describes what the code does TODAY, including choices the primer flags as open questions. Those are
marked "DECISION" below, so that changing one is a visible, deliberate edit:

  D1  runoff is the standard SCS-CN formula Q = (P - Ia)^2 / (P - Ia + S); the 5-day rain only switches S between
      the dry, normal and wet retention. (Until upstream's "local-runoff-3.0" the code used the Mishra-Singh form
      with an M term and a P + Ia denominator; the first version of this reference encoded that.)
  D2  soil group 0 (no data) and the dual groups 11-14 count as D (4); any other code outside 1-4 is clipped into
      1-4 (so a negative code becomes A, a side effect that nothing relies on)
  D3  the first 5 days of a run have no runoff, because there is no 5-day history yet. The code can be given
      "lead-in" rain from before the run (cfg.LEAD_IN_RAINFALL); this reference does not model that.
  D4  a pixel with no watershed (id 0) or a missing value is left out of a watershed's average

Everything is float64 and per pixel unless a name says otherwise.
"""
import numpy as np
from numpy.typing import ArrayLike

# What these functions return: an array, or the single NumPy number you get when every input is a single number.
Number = np.ndarray | np.floating

ANTECEDENT_DAYS = 5
DRY_LIMIT_MM = 35.0          # P5 up to here: dry ground, retention S1
NORMAL_LIMIT_MM = 52.5       # P5 above DRY_LIMIT_MM and up to here: normal, S2; above: wet, S3
MIN_CN, MAX_CN = 30.0, 100.0

# Normal (AMC II) curve number, by hydrologic soil group (rows 1-4 = A-D; row 0 is not reached: see D2) and Dynamic World class
# (columns 0-7: water, trees, grass, flooded vegetation, crops, shrub and scrub, built, bare).
CN2_TABLE = np.array(
    [
        [0, 0, 0, 0, 0, 0, 0, 0],
        [0, 30, 39, 0, 64, 39, 82, 49],   # A
        [0, 55, 61, 0, 75, 61, 88, 69],   # B
        [0, 70, 74, 0, 82, 74, 91, 79],   # C
        [0, 77, 80, 0, 85, 80, 93, 84],   # D
    ],
    dtype=float,
)


def normal_curve_number(soil: ArrayLike, lulc: ArrayLike) -> np.ndarray:
    """Look up CN2 from the soil group and the Dynamic World class (DECISION D2: no-data soil and the dual groups
    count as D, other out-of-range codes are clipped).

    Meant for rasters, so the answer is an array (given two single numbers it would be a single NumPy number).
    """
    soil = np.asarray(soil).astype(int)
    soil = np.clip(np.where(soil == 0, 4, soil), 1, 4)
    lulc = np.clip(np.asarray(lulc).astype(int), 0, 7)
    return CN2_TABLE[soil, lulc]


def slope_adjusted_curve_number(cn2: ArrayLike, slope: ArrayLike) -> Number:
    """CN2a: CN2 corrected for slope `s` (a fraction: rise over run, so 5% is 0.05).

    cn3  = cn2 * exp(0.00673 * (100 - cn2))
    cn2a = (cn3 - cn2) / 3 * (1 - 2 * exp(-13.86 * s)) + cn2
    """
    cn2 = np.asarray(cn2, dtype=float)
    cn3 = cn2 * np.exp(0.00673 * (100.0 - cn2))
    return (cn3 - cn2) / 3.0 * (1.0 - 2.0 * np.exp(-13.86 * np.asarray(slope, dtype=float))) + cn2


def dry_curve_number(cn2a: ArrayLike) -> Number:
    """CN1, the curve number for dry ground."""
    c = np.asarray(cn2a, dtype=float)
    return 4.2 * c / (10.0 - 0.058 * c)


def wet_curve_number(cn2a: ArrayLike) -> Number:
    """CN3, the curve number for wet ground."""
    c = np.asarray(cn2a, dtype=float)
    return 23.0 * c / (10.0 + 0.13 * c)


def retention(cn: ArrayLike) -> Number:
    """S = 25400 / CN - 254, in mm: the most water the ground can still take in.

    A curve number of 10 or less (water, flooded vegetation) is treated as 100, giving S = 0. Any other
    curve number is clipped into 30-100 first.
    """
    cn = np.asarray(cn, dtype=float)
    cn = np.where(cn <= 10.0, MAX_CN, cn)
    cn = np.clip(cn, MIN_CN, MAX_CN)
    return 25400.0 / cn - 254.0


def retentions(soil: ArrayLike, lulc: ArrayLike, slope: ArrayLike) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """(S1, S2, S3): retention for dry, normal and wet ground, from soil group, land cover and slope."""
    cn2a = slope_adjusted_curve_number(normal_curve_number(soil, lulc), slope)
    return (
        np.asarray(retention(dry_curve_number(cn2a))),
        np.asarray(retention(cn2a)),
        np.asarray(retention(wet_curve_number(cn2a))),
    )


def runoff_depth(
    p: ArrayLike, p5: ArrayLike, s_dry: ArrayLike, s_normal: ArrayLike, s_wet: ArrayLike
) -> Number:
    """Q, the runoff in mm for one day, per pixel.

    P is today's rain, P5 the rain of the five days before. P5 picks the retention S (dry up to 35 mm, normal
    above 35 and up to 52.5, wet above 52.5); a negative P5 gives no runoff. Then, with Ia = 0.2 S:

        Q = (P - Ia)^2 / (P - Ia + S)     if P >= Ia, else 0        (DECISION D1: the standard SCS-CN formula)

    A denominator of exactly 0 gives Q = 0. A missing value (NaN) in any input gives NaN.
    """
    p, p5, s_dry, s_normal, s_wet = np.broadcast_arrays(
        *(np.asarray(a, dtype=float) for a in (p, p5, s_dry, s_normal, s_wet))
    )
    s = np.where(p5 <= DRY_LIMIT_MM, s_dry, np.where(p5 <= NORMAL_LIMIT_MM, s_normal, s_wet))
    ia = 0.2 * s
    den = p - ia + s
    with np.errstate(divide="ignore", invalid="ignore"):
        q = np.where(den != 0.0, (p - ia) ** 2 / den, 0.0)
    q = np.where((p >= ia) & (p5 >= 0.0), q, 0.0)
    missing = np.isnan(p) | np.isnan(p5) | np.isnan(s_dry) | np.isnan(s_normal) | np.isnan(s_wet)
    return np.where(missing, np.nan, q)


def antecedent_rain(daily: np.ndarray) -> np.ndarray:
    """P5 for each day that has one: the sum of the five days before it.

    `daily` has shape (n_days, rows, cols). Returns shape (n_days - 5, rows, cols); entry k belongs to day
    k + 5 and is the sum of days k .. k + 4 (DECISION D3: days 0-4 have no history, so no entry).
    A run shorter than 6 days gives an empty result.
    """
    n_days = daily.shape[0]
    return np.array([daily[k : k + ANTECEDENT_DAYS].sum(axis=0) for k in range(n_days - ANTECEDENT_DAYS)]).reshape(
        (max(n_days - ANTECEDENT_DAYS, 0),) + daily.shape[1:]
    )


def runoff_series(daily: np.ndarray, s_dry: ArrayLike, s_normal: ArrayLike, s_wet: ArrayLike) -> np.ndarray:
    """Runoff for every day that has a 5-day history. Shape (n_days - 5, rows, cols); entry k is day k + 5."""
    p5 = antecedent_rain(daily)
    return np.array([runoff_depth(daily[k + ANTECEDENT_DAYS], p5[k], s_dry, s_normal, s_wet) for k in range(len(p5))]).reshape(
        p5.shape
    )


def watershed_sums_counts(raster: np.ndarray, ids: np.ndarray) -> dict[int, tuple[float, int]]:
    """For each watershed id above 0: (sum, count) of the finite pixels of `raster` that carry that id.

    `ids` has the same shape as `raster`; 0 means "no watershed" (DECISION D4: those pixels, and missing
    values, are left out). A watershed with no finite pixel is absent from the result.
    """
    result = {}
    for watershed_id in np.unique(ids):
        if watershed_id <= 0:
            continue
        values = np.asarray(raster, dtype=float)[ids == watershed_id]
        values = values[np.isfinite(values)]
        if values.size:
            result[int(watershed_id)] = (float(values.sum()), int(values.size))
    return result


def watershed_means(raster: np.ndarray, ids: np.ndarray) -> dict[int, float]:
    """For each watershed id above 0: the mean of its finite pixels (see `watershed_sums_counts`)."""
    return {wid: total / count for wid, (total, count) in watershed_sums_counts(raster, ids).items()}
