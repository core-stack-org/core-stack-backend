"""Scaffolding for the properties of the micro-watershed (MWS) layer (primer section 2.9; mws.py).

The layer takes the other stages' rasters, aggregates them over each MWS, then applies the 2020 rules to the MWS the way they
are applied to a pixel. Three ideas organise the properties:

    1. which pixels belong to an MWS                                         test_pixels.py
    2. the rain: dry weeks and dry spells come from the MWS's MEAN rain (the pixel-weighted mean of its CHIRPS cells), the SPI is
       the mean of the SPI of the cells, the onset is the pixels' weighted median       test_rain.py
    3. the rest: every other number of the layer is the right calculation over the MWS's pixels
         test_aggregation.py      group_mean, group_ratio, weighted_median and cell_mean, the building blocks
         test_indicators.py       VCI, ET, PET, MAI and area sown of an MWS, and the cropland pixels they use
         test_classes_columns.py  the classes of an MWS, the weekly labels, and the columns written (names, units, empty cells)
         test_causality.py        the causality columns: combinations, top three, tie-breaks, drought years
         test_layer_files.py      the whole season layer on a tiny world, freshness, which MWS are kept

Layout, one test file per idea; every property has an id, used in its docstring, so they can be ticked off:

    strategies.py            Hypothesis generators shared by the test files
    oracle.py                restatements of the formulas (independent of mws.py)
    world.py                 a tiny MODIS-grid, CHIRPS grid and a few watersheds in a temporary folder, with every input
                             one season needs, so that mws.season_layer runs on it (see the module's docstring)
    test_scaffold.py         checks that the scaffolding itself works (these run)

Tests marked `to_write` are skipped: they hold the property in words and the generators to start from. Remove the marker
when the body is written.
"""
