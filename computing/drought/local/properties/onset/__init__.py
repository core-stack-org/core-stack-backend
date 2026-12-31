"""Scaffolding for the properties of the onset computations (computing/drought/local/onset.py, primer section 2.3).

Layout (one test file per step of the rule; every property has an id, used in its docstring, so they can be ticked off):

    strategies.py                 Hypothesis generators shared by the test files
    oracle.py                     plain-Python restatements of the formulas (independent of onset.py)
    world.py                      a tiny synthetic India on disk, to run lag/season code that reads files
    test_scaffold.py              checks that the scaffolding itself works (these run)
    test_kerala_date.py           K1-K3, K6, K8   step 1 (K4, K5, K7 folded into K1 and K6)
    test_latitude_limit.py        L1   step 2 (the rest follow from L1's exact formula)
    test_floor_and_earliest.py    E1   steps 3 and 4, through season_onset's `earliest` (uses world.py)
    test_first_pair.py            P1, P3, P4, P8   step 5, the two-day rain test and the fallbacks
    test_area_rain.py             A1, A6   step 5, the 21 x 21 area rain
    test_settings_and_inputs.py   S1-S3, S6, S7   region table, state map, row latitude, days read
    test_usual_lag.py             U1, U5   the median lag over past years (needs files: uses world.py)
    test_season_onset.py          O1, O3, O5, O7   the whole step end to end (needs files: uses world.py)

Tests marked `to_write` (from properties/scaffold.py) are skipped: they hold the property in words and the generators to start from. Remove the marker
when the body is written.
"""
