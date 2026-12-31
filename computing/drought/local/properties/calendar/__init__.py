"""Scaffolding for the calendar properties: weeks, windows over weeks, MODIS composites, reference years (primer 2.1; weeks.py, config.py).

Everything else in the pipeline hangs on these dates: the rain is summed by week, a window is four weeks, the satellite data come in
8-day composites that have to be matched to a window, and each indicator is compared with a record of a given span of years.
The windows-to-weeks RULE (a week takes the worst class of the windows that contain it) is in rules/test_weekly_labels.py (WK1-WK10);
this folder holds the calendar side of it: which windows contain which weeks (WN12).

Layout, one test file per idea; every property has an id, used in its docstring, so they can be ticked off (the ids keep the numbering of the first list, so there are gaps: a property that only restated
another is merged into it and listed there under 'Also covered here'; every property is written):

    strategies.py           Hypothesis generators shared by the test files
    oracle.py               restatements of the calendar found by walking through the days (independent of weeks.py)
    test_scaffold.py        checks that the scaffolding itself works (these run)
    test_week_dates.py      WE1, WE8, WE9      the 52 standard weeks of a year: the table, the edges of the year, weeks outside 1-52 (all written)
    test_windows_weeks.py   WN2, WN3, WN5, WN8, WN12   a 4-week window over the weeks; the season's 22 windows; which windows contain a week
    test_composites.py      CP1, CP2, CP3, CP6, CP7, CP9, CP10, CP12, CP13   MODIS 8-day composites, their share in a window, which ones count for VCI and MAI
    test_reference_years.py YR1-YR3    the years each product is compared with

The first-draft suite (properties/test_calendar.py) has a first version of many of these.
"""
