"""Step 5 (primer 2.3), the area rain: `onset.area_rain(daily, india)` -> (days, rows, cols).

The mean daily rain of the India cells in the 21 x 21-cell box around each cell. NaN where the box has no India cell.
Start from: S.rain_fields() gives (daily, india); oracle.area_rain_cell is the one-cell restatement.
"""
import numpy as np
import pytest
from hypothesis import given, strategies as st

from computing.drought.local import onset
from computing.drought.local.properties.onset import oracle, strategies as S
from computing.drought.local.properties.scaffold import to_write


@to_write
@given(field=S.rain_fields())
def test_A1_matches_the_oracle_cell_by_cell(field):
    """A1. Same as oracle.area_rain_cell, NaN where the oracle says NaN (use a small tolerance: it is float32). The generator
    gives dense, sparse (down to one India cell) and empty masks, so this also covers rain outside India being ignored, NaN
    counting as 0, a constant field giving its value, and the share threshold in area_rain."""


@to_write
@given(field=S.rain_fields())
def test_A6_a_cell_with_no_india_cell_in_its_box_is_missing(field):
    """A6. All-False india mask gives all NaN."""
