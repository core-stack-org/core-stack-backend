"""What is stored (primer 2.7, 2.8), and when a file counts as up to date.

cropland._uint16(values, scale) -> uint16: scaled, rounded (half to even), clipped to 0..65534; NaN becomes 65535 (no data). The share
file holds kharif_cells, valid_cells and area_sown_pct (whole percent); the normal file holds the kharif share x 10000. Pixels outside
the India mask are 65535 in every band.
cropland.share_current(paths, year, stamp_of_normal): the share file exists, its "lulc" tag is the year's current land-cover stamp
(file name + modification time) and its "normal_lulc" tag is the normal's stamp. normal_current(paths): the same for the normal file
against all normal years. Use world.py (put_lulc, put_share).
Start from: S.SOWN_VALUES, oracle.stored_uint16.
"""
import os

import numpy as np
import pytest
from hypothesis import given, settings, strategies as st

from computing.drought.local import cropland
from computing.drought.local.properties.area_sown import oracle, strategies as S
from computing.drought.local.properties.area_sown.world import cropland_world
from computing.drought.local.properties.scaffold import to_write


@given(value=S.SOWN_VALUES, scale=st.sampled_from([1.0, 10000.0]))
def test_SU1_stored_values_match_the_oracle(value, scale):
    """SU1. cropland._uint16([value], scale) equals oracle.stored_uint16(value, scale); NaN -> 65535; a real value is never 65535.
    SOWN_VALUES holds the cases that matter: halves round to the even whole percent (0.5 -> 0, 1.5 -> 2, 2.5 -> 2, 74.5 -> 74,
    75.5 -> 76, 84.5 -> 84: why a value within half a percent of 75 or 85 can change class once stored), 65534.4, 65535 and 1e9
    are stored as 65534 and not wrapped, negatives as 0. A tiny positive area sown is stored as 0, so a stored 0 does not prove
    there was no kharif; only 'no kharif -> stored 0' holds."""
    got = int(cropland._uint16([value], scale)[0])
    assert got == oracle.stored_uint16(value, scale)
    assert (got == 65535) == bool(np.isnan(value))
    halves = {0.5: 0, 1.5: 2, 2.5: 2, 74.5: 74, 75.5: 76, 84.5: 84, 65534.4: 65534, 1e6: 65534, -3.0: 0}
    for exact, stored in halves.items():
        assert int(cropland._uint16([exact])[0]) == stored, exact
    assert int(cropland._uint16([0.002])[0]) == 0                  # a tiny positive area sown is stored as 0


@to_write
def test_FR1_a_share_is_current_only_with_both_tags():
    """FR1. With cropland_world(): put_lulc(year), put_share(year, normal_lulc=stamp): share_current True. Change the normal stamp
    (a changed normal makes every season written against the old one not current, even if its own land cover did not change):
    False. Replace the land-cover file (touch it): False. No share file: False. Check, and ask if it is a finding: a corrupt share
    file makes share_current raise (it calls read_tags without the guard that _tag has), where normal_current returns False."""


@to_write
def test_FR3_the_normal_follows_every_normal_year():
    """FR3. normal_stamp is the stamps of all of 2017-2024 joined by ';'. Replacing the land-cover file of any one of those years
    makes the normal not current; replacing the file of 2025 does not. lulc_stamp is '<file name>@<modification time in ns>': the same
    twice in a row (reading does not change it), different after the file is rewritten (os.utime or put_lulc). A missing normal
    file, one without the tag, or a corrupt one gives False and never an error, so the stage rewrites it."""
