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
from hypothesis import given, strategies as st

from computing.drought.local import cropland
from computing.drought.local.properties.area_sown import oracle, strategies as S
from computing.drought.local.properties.area_sown.world import cropland_world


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


def test_FR1_a_share_is_current_only_with_both_tags():
    """FR1. With cropland_world(): put_lulc(year), put_share(year, normal_lulc=stamp): share_current True. Change the normal stamp
    (a changed normal makes every season written against the old one not current, even if its own land cover did not change):
    False. Replace the land-cover file (touch it): False. No share file: False. Not tested, a finding: a share file that cannot be read (truncated by hand, a damaged
    disk) makes share_current raise RasterioIOError, so the whole stage stops, where normal_current returns False through _tag and
    the file would be rewritten. Files are written through a temporary name and os.replace, so a run cut short does not cause it."""
    with cropland_world() as w:
        w.put_lulc(2020, 8)
        stamp = "normal-a"
        w.put_share(2020, normal_lulc=stamp)
        assert cropland.share_current(w.paths, 2020, stamp) is True
        assert cropland.share_current(w.paths, 2020, "normal-b") is False                  # the normal was made again since
        w.put_share(2020, normal_lulc=stamp, lulc="lulc_2020.tif@1")
        assert cropland.share_current(w.paths, 2020, stamp) is False                       # made from another land cover
        w.put_share(2020, normal_lulc=stamp)
        assert cropland.share_current(w.paths, 2020, stamp) is True
        later = os.stat(w.lulc_path(2020)).st_mtime_ns + 5_000_000_000
        os.utime(w.lulc_path(2020), ns=(later, later))                                     # the land-cover file is replaced
        assert cropland.share_current(w.paths, 2020, stamp) is False
        assert cropland.share_current(w.paths, 2021, stamp) is False                       # no share file for 2021


@pytest.mark.parametrize("year", [2016, 2017, 2020, 2024, 2025])
def test_FR3_the_normal_follows_every_normal_year(year):
    """FR3. normal_stamp is the stamps of all of 2017-2024 joined by ';'. Replacing the land-cover file of any one of those years
    makes the normal not current; replacing the file of 2025 does not. lulc_stamp is '<file name>@<modification time in ns>': the same
    twice in a row (reading does not change it), different after the file is rewritten (os.utime or put_lulc). A missing normal
    file, one without the tag, or a corrupt one gives False and never an error, so the stage rewrites it."""
    years = cropland.normal_years()
    assert years == list(range(2017, 2025))
    with cropland_world() as w:
        for y in range(2016, 2026):
            w.put_lulc(y, 8)
        stamp = cropland.normal_stamp(w.paths)
        assert stamp == ";".join(cropland.lulc_stamp(w.paths, y) for y in years) and stamp == cropland.normal_stamp(w.paths)
        assert cropland.lulc_stamp(w.paths, 2020).startswith(w.paths.lulc_file(2020).name + "@")
        assert not cropland.normal_current(w.paths)                                        # no normal file yet
        w.put_normal(stamp)
        assert cropland.normal_current(w.paths)
        later = os.stat(w.lulc_path(year)).st_mtime_ns + 5_000_000_000
        os.utime(w.lulc_path(year), ns=(later, later))
        assert cropland.normal_current(w.paths) == (year not in years)
        assert cropland.normal_stamp(w.paths) != stamp if year in years else cropland.normal_stamp(w.paths) == stamp
        w.put_normal(cropland.normal_stamp(w.paths))
        assert cropland.normal_current(w.paths)
        cropland.normal_file(w.paths).write_bytes(b"not a raster")                          # unreadable
        assert not cropland.normal_current(w.paths)
        cropland.normal_file(w.paths).unlink()
        w.put_normal("")                                                                    # no stamp that matches
        assert not cropland.normal_current(w.paths)
