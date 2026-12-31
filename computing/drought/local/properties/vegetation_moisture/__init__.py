"""Scaffolding for the properties of the two satellite indicators: VCI (vegetation.py, primer 2.5) and MAI (moisture.py,
primer 2.6).

Layout, one test file per idea; every property has an id, used in its docstring, so they can be ticked off:

    strategies.py                   Hypothesis generators shared by the test files
    oracle.py                       restatements of the formulas (independent of vegetation.py and moisture.py)
    world.py                        MODIS-like composite files in a temporary folder, for the code that reads files
    test_scaffold.py                checks that the scaffolding itself works (these run)
    test_index_and_cloud_mask.py    CM1, CM5, ND1   the cloud mask (CM1 is written) and NDVI/NDWI
    test_window_max.py              WM1   the highest clear value of a window
    test_vci.py                     VC1, VC2, SV1   VCI of a value against its history, and the season's lower-of-two
    test_window_sums_and_mai.py     MS1, MS4   window ET and PET sums, and MAI
    test_block_files.py             BW1, BM1   the file-reading blocks (use world.py)
    test_stage_runs.py              MR1, VR1   moisture.run and vegetation.run on a tiny world (extend world.py)
    test_stored_values.py           SR1, SR2   what changes because the layers are stored as whole numbers

Tests marked `to_write` are skipped: they hold the property in words and the generators to start from. Remove the marker
when the body is written.
"""
