"""A tiny world for the micro-watershed layer: a 24 x 24 block of the 500 m MODIS grid (near 78E, 20N), the 4 x 4 CHIRPS cells
(0.05 degrees) that cover it, a few watersheds drawn on the grid, and every raster one season of mws.season_layer reads.

    with mws_world(season=2020) as w:
        w.put_watersheds({"a": rect(0.25, 0.25, 6.75, 6.75), "b": rect(8.25, 0.25, 12.75, 6.75)})
        w.put_inputs()                         # every raster for the season, uniform values unless you override them
        ws = w.watersheds()                    # mws.Watersheds on the pixels the watersheds got (via mws.build_pixels)
        w.run_season()                         # mws.season_layer; the layer is then read back with w.read_layer()

Watersheds are given by corners in PIXEL units (column, row) of the block, so that where the polygon edges lie is known against the
pixel centres (which are at .5): use corners at quarter pixels (x.25, x.75) and no centre is ever on an edge. They are written
to watersheds.gpkg in lon/lat (EPSG:4326) from the corners, and build_pixels projects them back to the sinusoidal grid, so the
polygon the code sees is the polygon drawn.

The rasters are labelled EPSG:4326 although the MODIS-grid ones are in metres: the code under test never reads their CRS.
Rain values are whole numbers, normal and weekly rain are given on the CHIRPS grid, everything MODIS on the pixel grid.
"""
import contextlib
import tempfile
from dataclasses import dataclass
from pathlib import Path

import datetime as dt

import fiona
import numpy as np
import rasterio
from rasterio.transform import Affine, from_origin
from rasterio.windows import Window

from computing.drought.local import cropland, mws, moisture, rainfall, vegetation
from computing.drought.local.config import RAIN_RECORD_START, Paths
from computing.drought.local.grid import EARTH_RADIUS, Grid
from computing.drought.local.store import write_stack, to_int16

PIXEL = 463.3127165
LON0, LAT0 = 78.0, 20.0
SIZE = 24                                                     # pixels on a side
X0 = EARTH_RADIUS * np.radians(LON0) * np.cos(np.radians(LAT0))
Y0 = EARTH_RADIUS * np.radians(LAT0)
MODIS_TRANSFORM = Affine(PIXEL, 0, X0, 0, -PIXEL, Y0)
CHIRPS_SHAPE = (4, 4)
CHIRPS_TRANSFORM = from_origin(77.95, 20.05, 0.05, 0.05)
REGION = Window(0, 0, SIZE, SIZE)
WINDOWS = rainfall.WINDOW_STARTS                              # weeks 19..40
NAN = float("nan")


def rect(c0, r0, c1, r1):
    """Corners (column, row in pixels of the block) of a rectangle, closed."""
    return [(c0, r0), (c1, r0), (c1, r1), (c0, r1), (c0, r0)]


def lonlat_of_corner(c, r):
    x, y = X0 + c * PIXEL, Y0 - r * PIXEL
    lat = y / EARTH_RADIUS
    return float(np.degrees(x / (EARTH_RADIUS * np.cos(lat)))), float(np.degrees(lat))


def centre_xy(c, r):
    """Sinusoidal x, y (metres) of the centre of the pixel in column c and row r."""
    return X0 + (c + 0.5) * PIXEL, Y0 - (r + 0.5) * PIXEL


def cell_of_pixel(c, r, west=77.95, north=20.05):
    """(row, column) of the 4 x 4 CHIRPS cell holding the centre of pixel (c, r), by the same longitude / latitude rule the code uses; the grid
    of 0.05 degree cells has its top left corner at (west, north)."""
    x, y = centre_xy(c, r)
    lat = y / EARTH_RADIUS
    lon = np.degrees(x / (EARTH_RADIUS * np.cos(lat)))
    return int(np.floor((np.degrees(lat) - north) / -0.05)), int(np.floor((lon - west) / 0.05))


def _full(value, shape, dtype):
    return np.broadcast_to(np.asarray(value, dtype=dtype), shape).copy()


@dataclass
class MwsWorld:
    paths: Paths
    season: int
    grid: Grid

    # ---- the watersheds -------------------------------------------------------------------------------------------------
    def put_watersheds(self, polygons):
        """polygons: {uid: corners in pixel units}. Writes watersheds.gpkg (lon/lat) and builds pixels.npz."""
        path = mws.watersheds_file(self.paths)
        path.parent.mkdir(parents=True, exist_ok=True)
        schema = {"geometry": "Polygon", "properties": mws.ATTRIBUTES}
        with fiona.open(path, "w", driver="GPKG", layer=mws.WATERSHED_LAYER, crs="EPSG:4326", schema=schema) as dst:
            for uid, corners in polygons.items():
                ring = [lonlat_of_corner(c, r) for c, r in corners]
                dst.write({"geometry": {"type": "Polygon", "coordinates": [ring]},
                           "properties": {"uid": uid, "area_in_ha": 1.0, "bacode": "b", "sbcode": "s", "wsconc": "w"}})
        mws.build_pixels(self.paths, self.grid)

    def watersheds(self):
        return mws.Watersheds(self.paths, self.grid, REGION)

    # ---- the inputs of one season ---------------------------------------------------------------------------------------
    def put_rain(self, weekly=0.0, onset_day=170, spi=0.0):
        """Weekly rain (52, 4, 4) mm, onset day of year (4, 4) and each window's SPI (windows, 4, 4), on the CHIRPS grid.
        The SPI is stored x 100 and the onset in whole days, as the rainfall stage stores them."""
        weekly = _full(weekly, (52,) + CHIRPS_SHAPE, np.float32)
        write_stack(rainfall.weekly_file(self.paths, self.season), weekly, CHIRPS_TRANSFORM, "EPSG:4326",
                    [f"week_{w:02d}" for w in range(1, 53)], NAN)
        onset_day = _full(onset_day, CHIRPS_SHAPE, np.float64)
        spi = _full(spi, (len(WINDOWS),) + CHIRPS_SHAPE, np.float64)
        bands = [to_int16(onset_day)] + [to_int16(spi[i], 100) for i in range(len(WINDOWS))]
        names = ["onset_day_of_year"] + [f"spi_x100_w{w:02d}" for w in WINDOWS]
        write_stack(rainfall.season_file(self.paths, self.season), np.stack(bands), CHIRPS_TRANSFORM, "EPSG:4326",
                    names, -32768)

    def put_history(self, weekly_of_year):
        """The weekly rain file of every year from the start of the record to the year before the season: weekly_of_year(year) is a number
        or a (52, 4, 4) array. They make the normal that mws.run works out."""
        for year in range(RAIN_RECORD_START, self.season):
            weekly = _full(weekly_of_year(year), (52,) + CHIRPS_SHAPE, np.float32)
            write_stack(rainfall.weekly_file(self.paths, year), weekly, CHIRPS_TRANSFORM, "EPSG:4326",
                        [f"week_{w:02d}" for w in range(1, 53)], NAN)

    def put_chirps_day(self):
        """One daily CHIRPS file (1 January of the start of the record): rainfall.chirps_grid reads the grid from it."""
        path = self.paths.chirps_day(dt.date(RAIN_RECORD_START, 1, 1))
        path.parent.mkdir(parents=True, exist_ok=True)
        with rasterio.open(path, "w", driver="GTiff", height=CHIRPS_SHAPE[0], width=CHIRPS_SHAPE[1], count=1, dtype="float32",
                           crs="EPSG:4326", transform=CHIRPS_TRANSFORM) as dst:
            dst.write(np.zeros((1,) + CHIRPS_SHAPE, dtype=np.float32))

    def put_manifest(self):
        """The hydrology manifest mws.run compares the watersheds' age with: call it BEFORE put_watersheds."""
        path = mws.manifest_file(self.paths)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("uid\n")

    def run(self, seasons=None, region=None):
        """mws.run as the stage calls it: returns the seasons it wrote."""
        return mws.run(self.paths, [self.season] if seasons is None else seasons, self.grid, REGION if region is None else region)

    def put_cropland(self, crop=True, kharif=10, valid=20, normal_share=0.5, sown_pct=100):
        """cropland.normal_file (kharif_share_x10000, cropland, ...) and this season's share file, on the pixel grid."""
        shape = (SIZE, SIZE)
        normal = np.stack([_full(np.round(np.asarray(normal_share) * 10000), shape, np.float64),
                           _full(crop, shape, np.float64), _full(6, shape, np.float64), _full(0, shape, np.float64)]).astype(np.uint16)
        write_stack(cropland.normal_file(self.paths), normal, MODIS_TRANSFORM, "EPSG:4326",
                    ["kharif_share_x10000", "cropland", "top_other_class", "top_other_share_x10000"], cropland.UINT16_NODATA)
        share = np.stack([_full(kharif, shape, np.float64), _full(valid, shape, np.float64),
                          _full(sown_pct, shape, np.float64)]).astype(np.uint16)
        write_stack(cropland.share_file(self.paths, self.season), share, MODIS_TRANSFORM, "EPSG:4326",
                    ["kharif_cells", "valid_cells", "area_sown_pct"], cropland.UINT16_NODATA)

    def put_indicators(self, vci=60, et=300, pet=600):
        """VCI (whole percent) per window and window ET and PET (0.1 mm) on the pixel grid; MAI = ET / PET x 100."""
        shape = (len(WINDOWS), SIZE, SIZE)
        vci = _full(vci, shape, np.float64)
        et, pet = _full(et, shape, np.float64), _full(pet, shape, np.float64)
        write_stack(vegetation.vci_file(self.paths, self.season), to_int16(vci), MODIS_TRANSFORM, "EPSG:4326",
                    [f"vci_w{w:02d}" for w in WINDOWS], -32768)
        with np.errstate(divide="ignore", invalid="ignore"):
            mai = np.where(pet > 0, et / pet * 100, np.nan)
        write_stack(moisture.mai_file(self.paths, self.season),
                    np.concatenate([to_int16(mai), to_int16(et), to_int16(pet)]), MODIS_TRANSFORM, "EPSG:4326",
                    moisture.MAI_NAMES + moisture.ET_NAMES + moisture.PET_NAMES, -32768)

    def put_inputs(self, rain=None, cropland_=None, indicators=None):
        self.put_rain(**(rain or {}))
        self.put_cropland(**(cropland_ or {}))
        self.put_indicators(**(indicators or {}))

    # ---- the layer ------------------------------------------------------------------------------------------------------
    def normals(self, value=20.0):
        """Weekly normals (52, 4, 4) on the CHIRPS grid (a number or an array), as the stage passes them in."""
        return _full(value, (52,) + CHIRPS_SHAPE, np.float32)

    def run_season(self, normals=None):
        ws = self.watersheds()
        weights = ws.cell_weights(self.grid, CHIRPS_TRANSFORM, CHIRPS_SHAPE)
        mws.season_layer(self.paths, self.season, ws, weights, self.normals() if normals is None else normals)
        return ws

    def read_layer(self):
        """{uid: properties} of the season layer."""
        with fiona.open(mws.layer_file(self.paths, self.season)) as src:
            return {f["properties"]["uid"]: dict(f["properties"]) for f in src}


@contextlib.contextmanager
def mws_world(season=2020, region=None):
    with tempfile.TemporaryDirectory() as folder:
        folder = Path(folder)
        paths = Paths.build(data_dir=folder, lulc_dir=folder / "lulc", region=region)
        grid = Grid(MODIS_TRANSFORM, "EPSG:4326", SIZE, SIZE, np.ones((SIZE, SIZE), dtype=bool))
        yield MwsWorld(paths, season, grid)


def column(season, name, week):
    """The layer's column <name>_<Y-M-D> of the window starting in `week`."""
    return f"{name}_{mws.window_date(season, week)}"


def cell_counts(pixels, west=77.95, north=20.05):
    """Pixels of an MWS, as (column, row) pairs, to the number of them in each of the 16 CHIRPS cells (row-major); pixels outside the
    4 x 4 grid (whose top left corner is (west, north)) are not counted."""
    counts = [0] * (CHIRPS_SHAPE[0] * CHIRPS_SHAPE[1])
    for c, r in pixels:
        row, col = cell_of_pixel(c, r, west, north)
        if 0 <= row < CHIRPS_SHAPE[0] and 0 <= col < CHIRPS_SHAPE[1]:
            counts[row * CHIRPS_SHAPE[1] + col] += 1
    return counts
