"""Scaffolding for the properties of the rainfall deviation, the scanty class, dry weeks and dry spells
(primer section 2.4; rules.py, rainfall.py, mws.py).

Layout, one test file per idea; every property has an id, used in its docstring, so they can be ticked off:

    strategies.py          Hypothesis generators shared by the test files
    oracle.py              restatements of the formulas, EXACT (they use fractions, so the 40% and 50% boundaries are
                           decided without floating-point rounding)
    test_scaffold.py       checks that the scaffolding itself works (these run)
    test_deviation.py      DV1-DV9   window totals and the rainfall deviation
    test_scanty.py         SC1-SC8   the scanty class and its part in the rain trigger (SC1 is written)
    test_dry_weeks.py      DW1-DW8   a week is dry when its rain is below 50% of its normal
    test_dry_spells.py     DS1-DS11  dry spells in a window, and over the season

Tests marked `to_write` are skipped: they hold the property in words and the generators to start from. Remove the marker
when the body is written.
"""
