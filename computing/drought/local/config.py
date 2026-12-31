"""Paths and method settings for the local pan-India drought layer.

The method is the CoRE v3 writeup (section 3.2.2.1) with the thresholds and
severity rule of the Manual for Drought Management, updated to December 2020.
"""

import datetime as dt
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

from computing.config_loader import DATA_DIR, LULC_BASE_DIR, LULC_VERSION

METHOD_VERSION = "v1"
MANUAL_EDITION = "Manual for Drought Management, updated to December 2020"

# LULC: lulc_<LULC_VERSION>_<Y>_<Y+1>.tif in the LULC folder of config.yaml, as every local
# pipeline reads it. For v4 these are the temporally corrected layers that the
# pan-india/lulc_temporal_correction_* APIs write there, with this manifest beside them: it marks
# the newest year provisional until the next year's raw layer is added.
LULC_MANIFEST = "temporal_correction_manifest.json"

FIRST_SEASON = 2017
RAIN_RECORD_START = 1981  # CHIRPS's first year
SOWN_NORMAL_YEARS = (2017, 2024)
VCI_HISTORY_START = 2000

# Standard meteorological weeks.
ONSET_FIRST_WEEK = 19  # 7-13 May, "the second week of May" (writeup 3.2.2.3)
SEASON_LAST_WEEK = 43  # 22-28 October, the last full week before the 31 October deadline
WINDOW_WEEKS = 4

# Layers each stage reads, as named by utilities/scripts/download_drought_inputs.py.
MOD09A1_LAYERS = ("b01", "b02", "b06", "state")
MOD16A2GF_LAYERS = ("ET", "PET")
MODIS_FILE_PREFIX = {"mod09a1": "MOD09A1", "mod16a2gf": "MOD16A2GF"}

# The closed sets of names the stages, the readiness checks and the downloads agree on.
Stage = Literal["rain", "cropland", "vegetation", "mai", "classify", "mws"]  # in run order (pipeline.STAGES)
Product = Literal["mod09a1", "mod16a2gf"]  # the MODIS products
InputName = Literal["chirps", "boundaries", "lulc", "mod09a1", "mod16a2gf"]  # the downloaded inputs a stage can wait for


def rain_normal_years(season: int) -> tuple[int, int]:
    """Season Y's rainfall is compared with 1981 to Y-1, as in GEE; the season's own year is left out,
    so a finished season never changes when later years are added."""
    return RAIN_RECORD_START, season - 1


@dataclass(frozen=True)
class Paths:
    data_dir: Path
    lulc_dir: Path
    region: str | None = None  # a MODIS tile such as "h25v07" for test runs

    @classmethod
    def build(cls, data_dir: str | Path | None = None, lulc_dir: str | Path | None = None,
              region: str | None = None) -> "Paths":
        data_dir = Path(data_dir or DATA_DIR)
        if lulc_dir is None:
            try:
                lulc_dir = data_dir / LULC_BASE_DIR.relative_to(DATA_DIR)
            except ValueError:
                lulc_dir = LULC_BASE_DIR
        return cls(data_dir, Path(lulc_dir), region)

    @property
    def periodic(self) -> Path:
        return self.data_dir / "base_layers" / "periodic"

    @property
    def chirps(self) -> Path:
        return self.periodic / "rainfall_chirps"

    @property
    def modis_mask(self) -> Path:
        return self.periodic / "modis_india_mask.tif"

    @property
    def india_outline(self) -> Path:
        """Mainland India without islands; the download script's default boundary."""
        return self.data_dir / "base_layers" / "PanIndia_Boundaries" / "india_state_outer_no_islands.geojson"

    @property
    def soi_tehsils(self) -> Path:
        return self.data_dir / "base_layers" / "admin-boundary" / "input" / "soi_tehsil.geojson"

    @property
    def tehsil_watersheds(self) -> Path:
        """The MWS of the pan-India hydrology layers, one file per tehsil, with a manifest."""
        return self.data_dir / "base_layers" / "hydrology" / "runoff" / "commons" / "tehsil_watersheds"

    def modis(self, product: Product) -> Path:
        return self.periodic / product

    @property
    def base(self) -> Path:
        return self.data_dir / "base_layers" / "drought"

    @property
    def root(self) -> Path:
        """Outputs of this run's region: all of India, or drought/tiles/<tile>/ for a test run."""
        return self.base / "tiles" / self.region if self.region else self.base

    @property
    def version_dir(self) -> Path:
        return self.root / METHOD_VERSION

    @property
    def shared_dir(self) -> Path:
        """Pan-India products every region uses, such as the rainfall stage on the CHIRPS grid."""
        return self.base / METHOD_VERSION

    @property
    def region_key(self) -> str:
        return self.region or "india"

    @property
    def status_file(self) -> Path:
        return self.base / "status.json"

    @property
    def lock_file(self) -> Path:
        return self.base / ".lock"

    def lulc_manifest(self) -> dict[str, Any]:
        try:
            return json.loads((self.lulc_dir / LULC_MANIFEST).read_text())
        except (OSError, ValueError):
            return {}

    def lulc_file(self, year: int) -> Path:
        return self.lulc_dir / f"lulc_{LULC_VERSION}_{year}_{year + 1}.tif"

    def lulc_status(self, year: int) -> str | None:
        """"final" or "provisional" from the manifest; None when it does not list the year."""
        return self.lulc_manifest().get("years", {}).get(str(year), {}).get("status")

    def chirps_day(self, day: dt.date) -> Path:
        return self.chirps / "daily" / str(day.year) / f"chirps_{day:%Y_%m_%d}.tif"

    def modis_layer(self, product: Product, start: dt.date, suffix: str) -> Path:
        prefix = MODIS_FILE_PREFIX[product]
        return self.modis(product) / str(start.year) / f"{prefix}_{start:%Y_%m_%d}_{suffix}.tif"
