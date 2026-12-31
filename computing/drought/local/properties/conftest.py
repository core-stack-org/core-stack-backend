"""Hypothesis settings for the drought property tests.

The drought code is plain NumPy on small arrays, so examples are fast; the per-example deadline is switched off only
because a loaded laptop or CI runner can make the first call of a NumPy/SciPy function slow, which is noise, not a finding.
"""
from hypothesis import HealthCheck, settings

settings.register_profile("drought", deadline=None, suppress_health_check=[HealthCheck.too_slow])
settings.load_profile("drought")
