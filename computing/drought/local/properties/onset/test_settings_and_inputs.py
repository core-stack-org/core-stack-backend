"""The inputs the rule reads: the region table, the state-to-region map and the days read. (The stations are checked in
test_scaffold.py and the row latitude through E1.)"""
import datetime as dt

import numpy as np
import pytest
from hypothesis import given, strategies as st
from rasterio.transform import from_origin

from computing.drought.local import onset
from computing.drought.local.properties.onset import oracle, strategies as S
from computing.drought.local.properties.scaffold import to_write
from computing.drought.local.properties.onset.world import TRANSFORM


@to_write
def test_S1_the_region_table_is_the_one_in_the_primer():
    """S1. onset.REGIONS == oracle.PRIMER_REGIONS, entry by entry (threshold None for Ladakh only)."""


@to_write
@given(codes=S.REGION_GRIDS)
def test_S2_settings_follow_the_table_unknown_is_neutral(codes):
    """S2. A known code gets its (threshold, speed, margin); code 0 or any unknown gets (NaN, 1.0, 0.0)."""


@to_write
def test_S3_every_state_has_a_region_and_all_are_used():
    """S3. set(STATE_REGION.values()) == set(REGIONS)."""


@to_write
@given(year=S.YEARS)
def test_S7_days_read_run_from_week_19_to_31_august(year):
    """S7. onset_days(year)[0] = start of week 19 (7 May), [-1] = 31 August, one day apart, 117 or 118 days."""
