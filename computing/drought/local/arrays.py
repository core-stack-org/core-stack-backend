"""Numeric type names shared by the drought modules."""

from typing import Any

import numpy as np
import numpy.typing as nptypes

# A Python number or a NumPy scalar: only np.float64 is a `float` subclass, so `float` alone rejects np.float32, np.int64 and the like.
Scalar = float | np.integer[Any] | np.floating[Any]
# What the formula functions take: one number, or an array of them (broadcast together).
ScalarOrArray = Scalar | nptypes.NDArray[Any]
