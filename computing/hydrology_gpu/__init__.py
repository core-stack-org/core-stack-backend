"""Local GPU runoff pipeline package."""

import importlib.util
import os


def _gpu_available():
    if importlib.util.find_spec("cupy") is None:
        return False
    import cupy

    try:
        return cupy.cuda.runtime.getDeviceCount() > 0
    except cupy.cuda.runtime.CUDARuntimeError:
        return False


def load_tests(loader, tests, pattern):
    # The tests here need CuPy, which only the conda environment provides,
    # and a GPU, which CI runners don't have. Without both, skip this package
    # instead of failing.
    if not _gpu_available():
        return tests
    this_dir = os.path.dirname(__file__)
    project_root = os.path.dirname(os.path.dirname(this_dir))
    tests.addTests(loader.discover(this_dir, pattern or "test*.py", project_root))
    return tests
