"""Exact restatements of the dry-week, deviation and scanty rules, written from the primer (section 2.4).

The thresholds are written out again here on purpose: a test that imported them from rules.py would agree with the code by
construction. Inputs are turned into exact fractions, so "exactly 50% of normal" and "exactly -60%" are decided exactly;
the code works in floating point, which can put a value that is exactly on a line on the other side of it.
"""
import math
from fractions import Fraction

DRY_WEEK_SHARE = Fraction(1, 2)          # a week is dry when rain < 50% of normal
SCANTY_SHARE = Fraction(2, 5)            # scanty: deviation <= -60%, i.e. rain <= 40% of normal
NORMAL_RF_FROM = -19                     # "Normal rf": deviation >= -19 %
SCANTY_DEVIATION = -60                   # "Scanty rf": deviation <= -60 %


def _missing(*values):
    return any(v is None or (isinstance(v, float) and math.isnan(v)) for v in values)


def is_dry_week(rain, normal):
    """True when rain < 50% of normal. Missing rain or normal: not dry. A normal of 0 can never be beaten: not dry."""
    if _missing(rain, normal):
        return False
    return Fraction(rain) < DRY_WEEK_SHARE * Fraction(normal)


def deviation(total, normal):
    """(total - normal) / normal * 100 as an exact fraction; None where the normal is missing or not above 0."""
    if _missing(total, normal) or not Fraction(normal) > 0:
        return None
    return (Fraction(total) - Fraction(normal)) / Fraction(normal) * 100


def is_scanty(total, normal):
    """True when the deviation is -60% or worse, that is rain <= 40% of normal. No deviation: not scanty."""
    dev = deviation(total, normal)
    return dev is not None and dev <= SCANTY_DEVIATION


def deviation_class(total, normal):
    """The class text of the micro-watershed layer: 'Scanty rf' (<= -60), 'Normal rf' (>= -19), else 'Deficit rf'; None
    where there is no deviation."""
    dev = deviation(total, normal)
    if dev is None:
        return None
    if dev <= SCANTY_DEVIATION:
        return "Scanty rf"
    if dev >= NORMAL_RF_FROM:
        return "Normal rf"
    return "Deficit rf"
