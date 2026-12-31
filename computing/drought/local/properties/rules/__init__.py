"""Scaffolding for the properties of the 2020 rule: from numbers to a class (primer section 2.8; rules.py, classify.py).

The rule is the severity rule of the Manual for Drought Management (updated to December 2020). It turns, for each window, the rain
trigger and the three impact indicators (VCI, MAI, area sown) into a class, and the windows' classes into a class for each week.
The same functions classify a pixel (classify.classify_arrays) and a micro-watershed (mws.mws_classes).

Layout, one test file per idea; every property has an id, used in its docstring, so they can be ticked off (the ids keep the numbering of the first list, so there are gaps: a property that only restated
another is merged into it and listed there under 'Also covered here'):

    strategies.py              Hypothesis generators shared by the test files
    oracle.py                  restatements of the rule (independent of rules.py and classify.py)
    test_scaffold.py           checks that the scaffolding itself works (these run)
    test_impact_classes.py     IM1, IM2, IM5, IM9    VCI, MAI and area sown to normal / moderate / severe: the limits (IM1 is written)
    test_rain_trigger.py       RT1-RT7    the rain trigger: a dry spell, scanty rain or a low SPI
    test_window_class.py       WC1, WC4, WC8, WC9    trigger + three impact classes to none / mild / moderate / severe (WC1 is written)
    test_weekly_labels.py      WK1, WK4, WK10, SN1-SN2   each week takes the worst class of the windows that contain it; the weeks of each class
    test_classify_windows.py   CW1, CW2, CW4    the windows of a season: only from the onset week on, only a trigger of exactly 1
    test_classify_season.py    CS1, CS3, CS10, CS11   labels and summary of a pixel: cropland, land, onset, the late-onset case

The effect of storing VCI, MAI and area sown as whole percents on their class (a value within half a percent of a limit) is in
vegetation_moisture/ (SR2-SR4) and area_sown/ (SU4), where the storing happens.

Tests marked `to_write` are skipped: they hold the property in words and the generators to start from. Remove the marker
when the body is written. The dry weeks and dry spells that feed the trigger are in the dryness/ folder; the VCI, MAI and area
sown values in vegetation_moisture/ and area_sown/; the rule on micro-watershed values also has CC1-CC3 in mws/.
"""
