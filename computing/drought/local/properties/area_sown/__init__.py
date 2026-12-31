"""Scaffolding for the properties of area sown (primer section 2.7; cropland.py).

Layout, one test file per idea; every property has an id, used in its docstring, so they can be ticked off:

    strategies.py            Hypothesis generators shared by the test files
    oracle.py                restatements of the formulas, EXACT (fractions), independent of cropland.py
    world.py                 a tiny land-cover file on the MODIS grid and a cropland folder in a temporary directory
    test_scaffold.py         checks that the scaffolding itself works (these run)
    test_area_sown.py        AS1, AS2, AS4   area_sown_pct: kharif cells, valid cells and the normal give area sown (AS1, AS2 are
                             written; AS11, the 75 and 85 limits of rules.sown_class, is IM1 in the rules folder)
    test_land_cover.py       LC1, LC2   lulc_classes (which raw values count as which class), KV1  kharif_and_valid
    test_counting.py         CB1, CB6   count_block: each 10 m cell is counted in the 500 m pixel holding its centre (uses world.py)
    test_normal.py           NM1, NM3, NM6   the normal: normal_from_mean_shares, and the average over 2017-2024 (NM6 needs a run)
    test_stored_and_fresh.py SU1   what is stored (_uint16), FR1, FR3  when a file counts as up to date

Tests marked `to_write` are skipped: they hold the property in words and the generators to start from. Remove the marker
when the body is written. The micro-watershed version of area sown (a ratio of sums over a group of pixels) belongs with
the micro-watershed scaffold, not here.
"""
