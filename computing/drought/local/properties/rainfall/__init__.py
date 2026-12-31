"""Scaffolding for the rainfall stage's properties that the `dryness/` folder does not cover (primer 2.4 and 2.11; rainfall.py).

`dryness/` already has the window totals and the deviation (DV), the scanty class (SC), dry weeks (DW) and dry spells (DS). This folder has what is
left of rainfall.py: reading CHIRPS days into weekly totals and files, the gamma fit and the SPI, the normals and the history of past years, the season
file the stage writes, and when a season is current and the stage skips it.

Layout, one test file per idea; every property has an id, used in its docstring, so they can be ticked off:

    strategies.py            Hypothesis generators shared by the test files
    oracle.py                restatements (independent of rainfall.py): weekly totals, gamma fit, SPI, the stored forms
    world.py                 a tiny CHIRPS grid in a temporary folder (3 x 4 cells), daily and weekly files, onset regions, and a fake onset
    test_scaffold.py         checks that the scaffolding itself works (these run)
    test_weekly_totals.py    WT1, WT3, WT8   compute_weekly: CHIRPS days summed into the 52 standard weeks (WT1 is written)
    test_weekly_files.py     WF1, WF2, WF6   ensure_weekly / read_weekly: the weekly file and when it is made again (WF1 is written)
    test_gamma_fit.py        GF1, GF4        gamma_fit (Thom's approximation): what is fitted and when there is no fit (GF1, GF4 are written)
    test_spi.py              SP1, SP7        spi against the fit, and a missing input (SP1, SP7 are written)
    test_normals_history.py  NH1, NH2, NH5, NH6   the years a season is compared with, the normals and the history (NH1 is written)
    test_season_file.py      SN1, SN2, SN3, SN7, SN9   season_rain: the bands, the stored numbers, the trigger, the cells outside land (SN1 is written)
    test_current_and_run.py  CR1, CR2, CR4, CR7, CR8   season_is_current and run: what is skipped, what is made (CR1 is written)
    test_chirps_grid.py      CG1, CG3        chirps_grid and cell_lonlat

Tests marked `to_write` are skipped: they hold the property in words and the generators to start from. Remove the marker when the body is written.
The onset (onset.py) has its own folder (onset/): here the onset is replaced by a fixed one (world.fake_onset) so the rain stage can be run on its own.
"""
