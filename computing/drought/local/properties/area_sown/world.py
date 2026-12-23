"""A tiny land-cover file on a 3 x 3 block of the MODIS grid, and a cropland folder, in a temporary directory.

    with cropland_world() as w:
        w.put_lulc(2020, classes)                 # classes: (CELLS, CELLS) raw values, written as the land-cover file of 2020
        counts = cropland.count_block(w.lulc_path(2020), TRANSFORM, WINDOW)      # (13, 3, 3)
        w.put_share(2020, normal_lulc="...")      # a share file with the tags freshness looks at

The land-cover cells are 0.0003 degrees (about 33 m), more than the real 10 m so that a test stays small; the 3 x 3 block is
463 m pixels near 78E, 20N, and the land-cover raster reaches a little beyond it on every side, so some cells fall outside
the block (and are not counted). oracle.pixel_counts is the cell-by-cell restatement to compare with.
"""
import contextlib
import tempfile
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import rasterio
from rasterio.transform import Affine, from_origin
from rasterio.windows import Window

from computing.drought.local import cropland
from computing.drought.local.config import Paths
from computing.drought.local.store import write_stack

PIXEL = 463.3127165                       # the 500 m MODIS pixel, metres
EARTH_RADIUS = 6371007.181
LON0, LAT_TOP = 78.0, 20.0                # north-west corner of the block
X0 = EARTH_RADIUS * np.radians(LON0) * np.cos(np.radians(LAT_TOP))
Y0 = EARTH_RADIUS * np.radians(LAT_TOP)
TRANSFORM = Affine(PIXEL, 0, X0, 0, -PIXEL, Y0)
WINDOW = Window(0, 0, 3, 3)
CELL = 0.0003                             # degrees
CELLS = 60                                # cells on a side of the land-cover raster
LULC_TRANSFORM = from_origin(LON0 - 0.001, LAT_TOP + 0.001, CELL, CELL)


@dataclass
class CroplandWorld:
    paths: Paths

    def lulc_path(self, year):
        return self.paths.lulc_file(year)

    def put_lulc(self, year, classes, dtype=np.uint8):
        """Write the land-cover file of `year` from a (CELLS, CELLS) array of raw values."""
        classes = np.broadcast_to(np.asarray(classes), (CELLS, CELLS)).astype(dtype)
        path = self.lulc_path(year)
        path.parent.mkdir(parents=True, exist_ok=True)
        with rasterio.open(path, "w", driver="GTiff", height=CELLS, width=CELLS, count=1, dtype=classes.dtype,
                           crs="EPSG:4326", transform=LULC_TRANSFORM) as dst:
            dst.write(classes, 1)
        return path

    def put_share(self, year, normal_lulc, lulc=None, sown=100):
        """Write cropland/share_<year>.tif with the tags that cropland.share_current checks (lulc: default the year's
        current stamp)."""
        tags = {"lulc": lulc if lulc is not None else cropland.lulc_stamp(self.paths, year), "normal_lulc": normal_lulc}
        data = np.full((3, 3, 3), 1, dtype=np.uint16)
        data[2] = sown
        write_stack(cropland.share_file(self.paths, year), data, TRANSFORM, "EPSG:4326",
                    ["kharif_cells", "valid_cells", "area_sown_pct"], cropland.UINT16_NODATA, tags)


@contextlib.contextmanager
def cropland_world():
    with tempfile.TemporaryDirectory() as folder:
        folder = Path(folder)
        yield CroplandWorld(Paths.build(data_dir=folder, lulc_dir=folder / "lulc"))
