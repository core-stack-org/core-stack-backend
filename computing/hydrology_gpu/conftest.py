"""Lets the hydrology_gpu tests run on machines without an NVIDIA GPU (every Mac, and most CI runners).

pytest loads this file before it imports any test module in this folder. If cupy is missing, or installed
but with no GPU to run on, it puts a NumPy-backed stand-in in `sys.modules["cupy"]`. From then on
`import cupy as cp`, here and inside the modules under test, gets NumPy. On a machine with a working GPU
nothing is replaced, and the same tests run against the real cupy.

What the stand-in does and does not cover:
  * It covers array maths with the same name and meaning in both libraries: `cp.where`, `cp.exp`, `cp.clip`,
    `cp.full`, `cp.bincount`, ...
  * It gives results cupy's `.get()` (copy to the host): arrays come back as a NumPy subclass with a `.get()` method,
    integers and floats as an `int`/`float` subclass with one. So `per_watershed_avg`, `per_watershed_sum_count` and the
    rainfall loaders, which all call `.get()`, run here. `cp.get_default_memory_pool()` is a stand-in with
    `free_all_blocks()`. `cp.asnumpy` is `numpy.asarray`.
  * `cp.RawKernel` (the `transfer_flow` CUDA kernel in algorithms/runoff.py, built when that module is
    imported) is replaced by a placeholder that raises if it is CALLED. Importing works; running it does not.
  * It does NOT model the GPU's memory, streams or float rounding: everything is NumPy on the host. Tests should
    turn results into plain NumPy with `as_numpy` below, which works with either backend. The other direction
    matters on a GPU: the real code calls cupy functions that reject NumPy arrays, so tests wrap inputs they build
    with NumPy or Hypothesis in `to_device` below before passing them to it.
  * With a working GPU the Hypothesis profile "gpu" (no per-example deadline) is loaded, for the kernel-compile time.

Two more things make the real modules importable without a GPU or Earth Engine:
  * `cucim` (CUDA-only, imported by downloads/rainfall.py) is replaced by a mock if it is missing, on any machine.
  * `ee.Initialize` is replaced by a no-op, because importing downloads/__init__.py calls it. Without this the
    import would try to reach Earth Engine on a machine that has credentials.

The replacements last for the whole pytest session, so any test elsewhere that imports cupy, cucim or ee after
this folder has been collected gets them too.
"""
import sys
import types
from unittest.mock import MagicMock

import numpy
import pytest


class _RawKernelNeedsAGpu:
    """Placeholder for `cp.RawKernel`: can be built (so the module imports) but not called."""

    def __init__(self, *args, **kwargs):
        pass

    def __call__(self, *args, **kwargs):
        raise RuntimeError("cp.RawKernel needs a CUDA GPU; this is the NumPy stand-in for cupy")


class _HostArray(numpy.ndarray):
    """A NumPy array that also has cupy's `.get()`, which copies a device array to the host (here: to plain NumPy)."""

    def get(self):
        return self.view(numpy.ndarray)


class _HostInt(int):
    def get(self):
        return int(self)


class _HostFloat(float):
    def get(self):
        return float(self)


class _MemoryPool:
    def free_all_blocks(self):
        pass


def _like_cupy(result):
    """Give a NumPy result the `.get()` that the same cupy call's result would have."""
    if isinstance(result, numpy.ndarray):
        return result if isinstance(result, _HostArray) else result.view(_HostArray)
    if isinstance(result, bool):
        return result
    if isinstance(result, (int, numpy.integer)):
        return _HostInt(result)
    if isinstance(result, (float, numpy.floating)):
        return _HostFloat(result)
    if isinstance(result, tuple):
        return tuple(_like_cupy(item) for item in result)
    return result


class _NumpyAsCupy(types.ModuleType):
    """A module that answers every attribute from NumPy, except the cupy-only names listed here."""

    RawKernel = _RawKernelNeedsAGpu

    @staticmethod
    def asnumpy(array, *args, **kwargs):
        """cupy's copy to the host; NumPy has no such name. Here it is the same as `numpy.asarray`."""
        return numpy.asarray(array, *args, **kwargs)

    @staticmethod
    def get_default_memory_pool():
        return _MemoryPool()

    def __getattr__(self, name):
        if name.startswith("__"):          # keep it from looking like a package (__path__, __spec__, ...)
            raise AttributeError(name)
        attribute = getattr(numpy, name)
        if callable(attribute) and not isinstance(attribute, type):     # classes and dtypes (cp.float32) stay as they are
            return lambda *args, **kwargs: _like_cupy(attribute(*args, **kwargs))
        return attribute


def _cupy_can_run():
    try:
        import cupy

        return cupy.cuda.runtime.getDeviceCount() > 0
    except Exception:  # ImportError on a Mac; a CUDA runtime error when there is no driver or device
        return False


USING_REAL_CUPY = _cupy_can_run()
if not USING_REAL_CUPY:
    sys.modules["cupy"] = _NumpyAsCupy("cupy")

# Not inside the `if` above: a GPU machine can have cupy without cucim, and rainfall.py needs the name to import.
try:
    import cucim  # noqa: F401
except ImportError:
    for _name in ("cucim", "cucim.skimage", "cucim.skimage.transform"):
        sys.modules[_name] = MagicMock()

# On a GPU the first call to each cupy function compiles a kernel, which takes seconds and would trip Hypothesis's
# default 200 ms per-example deadline. Tests that set their own `settings(...)` are not affected.
if USING_REAL_CUPY:
    try:
        from hypothesis import settings

        settings.register_profile("gpu", deadline=None)
        settings.load_profile("gpu")
    except ImportError:
        pass

try:
    import ee

    ee.Initialize = lambda *args, **kwargs: None
except ImportError:
    pass


@pytest.fixture(autouse=True)
def _let_upstream_tests_use_stub_loggers(request):
    """Switch typeguard off for test_runoff_method.py only.

    That file is the maintainers' own (they run it on a GPU with `manage.py test`). It hands `GeoTIFFHandler` a small
    stand-in object where the annotation says `logging.Logger`; that is fine at run time, but typeguard (switched on
    for this folder by pytest.ini) rejects it. Every other test file here keeps its type checks.
    """
    if request.module.__name__.rpartition(".")[2] != "test_runoff_method":
        yield
        return
    try:
        from typeguard import suppress_type_checks
    except ImportError:
        yield
        return
    with suppress_type_checks():
        yield


def as_numpy(array):
    """A NumPy copy of `array`, whether it is a cupy array (on a GPU) or already NumPy (the stand-in)."""
    return array.get() if hasattr(array, "get") else numpy.asarray(array)


def to_device(array):
    """`array` as the backend's own array: a cupy array on a GPU, the same NumPy array on the stand-in.

    Use it on every array a test builds with NumPy or Hypothesis before passing it to the real code, which calls
    cupy functions that reject NumPy arrays. It is the counterpart of `as_numpy`.
    """
    import cupy

    return cupy.asarray(array)
