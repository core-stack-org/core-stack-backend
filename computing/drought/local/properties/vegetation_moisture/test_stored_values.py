"""What changes because the layers are stored as whole numbers.

The vegetation and moisture stages write VCI and MAI as 16-bit whole percents (store.to_int16, rounded), NDVI and NDWI x 10000,
and window ET and PET in 0.1 mm. classify and mws read the STORED values (store.read_bands), so the thresholds of the rule
(VCI < 40 / < 60; MAI <= 50 / <= 75) are applied to rounded numbers. Checked in a trial (rules.vci_class / rules.mai_class):

    exact  stored   VCI class (exact -> stored)     MAI class (exact -> stored)
    59.6   60       moderate -> normal              moderate -> moderate
    39.6   40       severe   -> moderate            severe   -> severe
    50.4   50       moderate -> moderate            moderate -> SEVERE
    75.4   75       normal   -> normal              normal   -> MODERATE

(classes: 0 normal, 1 moderate, 2 severe.) So within half a percent of a threshold, the class can come out one step different
from the unrounded value, in either direction. A question for the maintainers, not a pinned example: the primer (2.8) states
the thresholds as exact, while the code applies them to rounded numbers. Is rounding before classifying intended? SR2 checks the
bounded claim that does hold.
Start from: store.to_int16, rules.vci_class, rules.mai_class, oracle.stored_whole_number.
"""
import numpy as np
from hypothesis import example, given, strategies as st

from computing.drought.local import rules
from computing.drought.local.properties.vegetation_moisture import oracle
from computing.drought.local.store import INT16_NODATA, to_int16


@given(value=st.floats(-50, 150), scale=st.sampled_from([1.0, 10.0, 10000.0]))
@example(value=float("nan"), scale=1.0)
@example(value=0.5, scale=1.0)
@example(value=2.5, scale=1.0)
def test_SR1_to_int16_matches_the_oracle(value, scale):
    """SR1. to_int16(value, scale) equals oracle.stored_whole_number(value, scale): rounded half to even, within -32767..32767
    (a value beyond is clipped, not wrapped); NaN -> -32768; a real value is never -32768. Stored times 10000 comes back within
    half of one ten-thousandth for NDVI and NDWI, and window ET and PET stored in 0.1 mm within 0.05 mm unless they are above
    3276.7 mm (the int16 limit), which a 28-day window does not reach."""
    got = to_int16([value], scale)
    assert got.dtype == np.int16
    assert int(got[0]) == oracle.stored_whole_number(value, scale)
    assert (int(got[0]) == INT16_NODATA) == bool(np.isnan(value))
    if abs(value * scale) <= 32767:
        assert abs(int(got[0]) / scale - value) <= 0.5 / scale + 1e-9


@given(vci=st.floats(0, 100), mai=st.floats(0, 150))
def test_SR2_stored_classes_differ_only_near_limits(vci, mai):
    """SR2. rules.vci_class(to_int16(vci)) == rules.vci_class(vci), unless vci is within 0.5 of 40 or 60; and
    rules.mai_class(to_int16(mai)) == rules.mai_class(mai), unless mai is within 0.5 of 50 or 75. (The four trial values in the
    module docstring are outside this claim by design: they are the question for the maintainers.)"""
    stored_vci, stored_mai = to_int16([vci])[0], to_int16([mai])[0]
    if min(abs(vci - 40), abs(vci - 60)) > 0.5:
        assert rules.vci_class(stored_vci) == rules.vci_class(vci)
    if min(abs(mai - 50), abs(mai - 75)) > 0.5:
        assert rules.mai_class(stored_mai) == rules.mai_class(mai)
