"""MODIS-like composite files on a tiny grid, in a temporary folder, for the code that reads files
(`vegetation.block_window_max`, `vegetation.season_vci`, `moisture.block_mai`).

    with modis_world() as w:
        w.put_flux(start, et=40, pet=80)                   # MOD16A2GF ET and PET of the composite starting on `start`
        w.put_reflectance(start, red=800, nir=3000, swir=1500, state=0)    # MOD09A1 bands b01, b02, b06 and the state
        block = moisture.block_mai(w.paths, season, WINDOW)

Every value can be a number (the same in every pixel) or a (ROWS, COLS) array. A composite you do not put is a missing
file, which is how a gap at NASA looks to the code. Composite starts come from `weeks.mai_weights` / `weeks.vci_composites`.
"""
import contextlib
import tempfile
from dataclasses import dataclass
from pathlib import Path

import numpy as np
from rasterio.transform import from_origin
from rasterio.windows import Window

from computing.drought.local import vegetation
from computing.drought.local.config import Paths
from computing.drought.local.store import write_stack

TRANSFORM = from_origin(70.0, 30.0, 0.005, 0.005)
ROWS, COLS = 5, 5
CRS = "EPSG:4326"
WINDOW = Window(0, 0, COLS, ROWS)
REGION = Window(1, 1, 3, 2)               # a part of the grid that does not start at row 0, column 0 (for the run functions)


def _array(value, dtype, shape=(ROWS, COLS)):
    return np.broadcast_to(np.asarray(value, dtype=dtype), shape).copy()


@dataclass
class ModisWorld:
    paths: Paths

    def put_flux(self, start, et, pet, dtype=np.int16):
        """ET and PET raw values (0.1 mm per 8 days) of the MOD16A2GF composite that starts on `start`; None leaves that file out."""
        for suffix, value in (("ET", et), ("PET", pet)):
            if value is None:
                continue
            write_stack(self.paths.modis_layer("mod16a2gf", start, suffix), _array(value, dtype), TRANSFORM, CRS, ["band"], None)

    def put_reflectance(self, start, red, nir, swir, state=0):
        """Bands b01 (red), b02 (near infrared), b06 (shortwave infrared) and the StateQA flags of a MOD09A1 composite; None
        leaves that file out (a band missing at NASA)."""
        for suffix, value, dtype in (("b01", red, np.int16), ("b02", nir, np.int16), ("b06", swir, np.int16), ("state", state, np.uint16)):
            if value is None:
                continue
            write_stack(self.paths.modis_layer("mod09a1", start, suffix), _array(value, dtype), TRANSFORM, CRS, ["band"], None)

    def put_mask(self, inside=True):
        """The India mask of the 500 m grid (needed by season_vci, which loads the grid)."""
        write_stack(self.paths.modis_mask, _array(inside, np.uint8), TRANSFORM, CRS, ["mask"], None)

    def put_window_max(self, year, ndvi=0, ndwi=0, fallback=0, shape=(ROWS, COLS)):
        """vegetation/window_max/<year>.tif with every window's NDVI and NDWI (x 10000, whole numbers) and cloud-fallback flag.
        Each value is a number or an array of `shape` (the grid, or the region of a run) for every window, or a
        {window start week: value} dict."""
        def pick(value, week):
            return value[week] if isinstance(value, dict) else value
        names, bands = [], []
        for w in vegetation.WINDOW_STARTS:
            for name, value in ((f"ndvi_x10000_w{w:02d}", ndvi), (f"ndwi_x10000_w{w:02d}", ndwi), (f"cloud_fallback_w{w:02d}", fallback)):
                names.append(name)
                bands.append(_array(pick(value, w), np.int16, shape))
        write_stack(vegetation.window_max_file(self.paths, year), np.stack(bands), TRANSFORM, CRS, names, -32768)


@contextlib.contextmanager
def modis_world():
    with tempfile.TemporaryDirectory() as folder:
        folder = Path(folder)
        yield ModisWorld(Paths.build(data_dir=folder, lulc_dir=folder / "lulc"))
