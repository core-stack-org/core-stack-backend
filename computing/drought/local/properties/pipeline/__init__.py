"""Scaffolding for the pipeline and plumbing properties (primer 2.11/2.12; pipeline.py, status.py, store.py, grid.py, config.py).

The plumbing is everything that is not a calculation: which stages run in what order, what a re-run deletes, the status file and the
lock that serialise runs, when a season counts as done or waiting, how the 500 m grid maps to longitude/latitude and to the CHIRPS grid, how
rasters are written and read back, and where every file lives. The maintainers' unittests (test_pipeline.py and the others in
computing/drought/local) have it as examples; here it is as properties.

Layout, one test file per idea; every property has an id, used in its docstring, so they can be ticked off (the ids keep the numbering of the first
list, so there are gaps: a property that only restated another is merged into it and listed there under 'Also covered here'):

    strategies.py            Hypothesis generators shared by the test files
    oracle.py                restatements (independent of pipeline.py, status.py, store.py, grid.py)
    world.py                 a temporary data folder: grid mask, files of each stage, inputs, status.json, and fake stages for run_pipeline
    test_scaffold.py         checks that the scaffolding itself works (these run)
    test_stages.py           ST1-ST6    stage_list, the run order, the arguments run_pipeline accepts (ST1 is written)
    test_outputs.py          OC1-OC5    season_outputs and clear_outputs: what a re-run deletes (OC1 is written)
    test_status_file.py      SF1-SF8    status.json and what each stage records in it
    test_run_lock.py         RL1-RL8    one run at a time, and folders another user owns (RL1 is written)
    test_season_states.py    SS1-SS12   which inputs a season needs and whether it is done, outdated, ready or waiting (SS1 is written)
    test_grid.py             GG1-GG10   the 500 m grid: pixel <-> lon/lat, the CHIRPS cell of a point, tiles and blocks (GG1 is written)
    test_store_files.py      SW1-SW8    writing and reading the rasters, 16-bit storage (SW1 is written)
    test_paths.py            PA1-PA7    where every file lives
    test_run_pipeline.py     RP1-RP10   run_pipeline with fake stages: order, skipping, recording, refusing

Tests marked `to_write` are skipped: they hold the property in words and the generators to start from. Remove the marker
when the body is written. The download of the inputs (download.py, utilities/scripts/download_drought_inputs.py) has no scaffold: it needs the
network and NASA/CHIRPS services; its properties (a file is written whole or not at all, a gap at the source is remembered) can be added later.
"""
