"""Tests for the runoff method on the GPU: LULC class mapping (v4 plantation), curve-number soil
groups, the standard SCS-CN runoff equation with AMC switching, and the slope input.

Needs CuPy and a GPU (the heavy worker). Run in the container:
    docker compose exec celery-heavy python manage.py test computing.hydrology_gpu.test_runoff_method
"""

import tempfile
from pathlib import Path
from unittest import TestCase, mock

import cupy as cp
import numpy as np
import rasterio
from rasterio.transform import from_origin

from computing.hydrology_gpu import config as cfg
from computing.hydrology_gpu import lulc_mapping as lm
from computing.hydrology_gpu.algorithms.runoff import LegacyCodes, Runoff
from computing.hydrology_gpu.utils import GeoTIFFHandler
from utilities.constants import LulcClass

# IndiaSAT class -> Dynamic World class in kharif, as the v3 code mapped it (v4 must not change these).
V3_KHARIF = {
    LulcClass.BACKGROUND: lm.DW_SHRUB_AND_SCRUB, LulcClass.BUILT_UP: lm.DW_BUILT,
    LulcClass.KHARIF_WATER: lm.DW_WATER, LulcClass.KHARIF_RABI_WATER: lm.DW_WATER,
    LulcClass.KHARIF_RABI_ZAID_WATER: lm.DW_WATER, LulcClass.CROPS: lm.DW_SHRUB_AND_SCRUB,
    LulcClass.TREES: lm.DW_TREES, LulcClass.BARREN_LAND: lm.DW_BARE,
    LulcClass.SINGLE_KHARIF: lm.DW_CROPS, LulcClass.SINGLE_NON_KHARIF: lm.DW_SHRUB_AND_SCRUB,
    LulcClass.DOUBLE_CROPPING: lm.DW_CROPS, LulcClass.TRIPLE_ANNUAL_PERENNIAL: lm.DW_CROPS,
    LulcClass.SHRUBS_SCRUBS: lm.DW_SHRUB_AND_SCRUB,
}


class LulcMappingTests(TestCase):
    def mapped(self, source, classes, month=8):
        raw = cp.asarray(np.array(classes, dtype=np.uint8))
        return cp.asnumpy(lm.map_lulc_to_dynamic_world(raw, source, f"2023{month:02d}01")).tolist()

    def test_plantation_maps_to_trees_in_every_season(self):
        for month in (8, 12, 4):
            self.assertEqual(self.mapped("indiasatv4", [LulcClass.PLANTATION], month), [lm.DW_TREES])

    def test_v4_maps_the_v3_classes_as_before(self):
        classes = list(V3_KHARIF)
        self.assertEqual(self.mapped("indiasatv4", classes), [V3_KHARIF[c] for c in classes])
        self.assertEqual(self.mapped("indiasatv3", classes), [V3_KHARIF[c] for c in classes])

    def test_source_follows_the_lulc_version(self):
        self.assertEqual(lm.lulc_source_for_version("v4"), "indiasatv4")
        self.assertEqual(lm.lulc_source_for_version("V3"), "indiasatv3")
        with self.assertRaises(ValueError):
            lm.lulc_source_for_version("v2")


class CurveNumberSoilTests(TestCase):
    def cn2(self, soil, dw_class):
        soil = cp.asarray(np.array(soil, dtype=np.uint8))
        lulc = cp.full(soil.shape, dw_class, dtype=cp.uint8)
        return cp.asnumpy(LegacyCodes.compute_cn2(soil, lulc)).tolist()

    def test_soil_groups_and_no_soil_group(self):
        # soil 0 (no group) and dual groups 11-14 are treated as D.
        self.assertEqual(self.cn2([1, 2, 3, 4, 0, 11, 12, 13, 14], lm.DW_CROPS),
                         [64, 75, 82, 85, 85, 85, 85, 85, 85])

    def test_water_stays_zero_whatever_the_soil(self):
        self.assertEqual(self.cn2([0, 3, 13], lm.DW_WATER), [0, 0, 0])


def runoff(P, P5, S1, S2, S3):
    arrays = [cp.asarray(np.array([v], dtype=np.float64)) for v in (P, P5, S1, S2, S3)]
    return float(cp.asnumpy(LegacyCodes.calculate_runoff_cupy(*arrays))[0])


def scs_cn(P, S):
    Ia = 0.2 * S
    return (P - Ia) ** 2 / (P - Ia + S)


class RunoffEquationTests(TestCase):
    def test_standard_scs_cn(self):
        # Cropland on C at slope 0.037: CN2s 81.3 -> S2 = 58.42 mm; 50 mm after 40 mm (AMC II).
        S = 25400 / 81.30 - 254
        self.assertAlmostEqual(runoff(50, 40, 999, S, 1), scs_cn(50, S), places=6)
        self.assertAlmostEqual(scs_cn(50, S), 15.18, places=2)

    def test_the_previous_5_day_rain_picks_the_amc_retention(self):
        S1, S2, S3 = 100.0, 50.0, 20.0
        for P5, S in ((0, S1), (35, S1), (35.1, S2), (52.5, S2), (52.6, S3), (90, S3)):
            with self.subTest(P5=P5):
                self.assertAlmostEqual(runoff(60, P5, S1, S2, S3), scs_cn(60, S), places=6)

    def test_antecedent_rain_counts_only_through_the_amc_class(self):
        # No Mishra-Singh M: within one AMC class, more antecedent rain gives the same runoff.
        S = 58.0
        self.assertEqual(runoff(50, 36, 999, S, 1), runoff(50, 52, 999, S, 1))

    def test_no_runoff_below_the_initial_abstraction(self):
        self.assertEqual(runoff(10, 40, 999, 100, 1), 0.0)

    def test_rain_on_water_runs_off(self):
        # Water: CN 0 -> 100 -> S = 0 (kept as it is until the professor's input).
        S = float(cp.asnumpy(LegacyCodes.compute_sr(cp.asarray([0.0])))[0])
        self.assertEqual(S, 0.0)
        self.assertAlmostEqual(runoff(30, 40, S, S, S), 30.0, places=6)


class AntecedentRainTests(TestCase):
    def test_storm_after_a_dry_spell_runs_off(self):
        # In float32, 0.3 + 0.1 - 0.3 - 0.1 is below zero.
        rain = [0, 0, 0, 0, 0, 0.3, 0.1, 0, 0, 0, 0, 0, 100]
        algo = object.__new__(Runoff)
        algo.logger = mock.Mock()
        algo.tif_handler = mock.Mock()
        algo.tif_handler.load_with_padding_inner.side_effect = lambda crs, data, bounds: data
        algo.load_sr_inputs = lambda: (None, None, None)
        algo.sr_for = lambda *args: [cp.full((1, 1), s, dtype=cp.float64) for s in (100.0, 50.0, 20.0)]
        algo.rainfall_iter = mock.Mock()
        algo.rainfall_iter.main.return_value = [
            {"crs": None, "bounds": None, "timestamp": str(day), "data": np.full((1, 1), mm, dtype=np.float32)}
            for day, mm in enumerate(rain)
        ]
        *_, (_, R, _) = algo.main()
        self.assertAlmostEqual(float(cp.asnumpy(R)[0, 0]), scs_cn(100, 100.0), places=4)


class SlopeInputTests(TestCase):
    """load_sr_inputs reads slope from SLOPE_PATH onto the reference grid, NaN -> 0."""

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        root = Path(self._tmp.name)
        transform = from_origin(70.0, 20.0, 0.01, 0.01)

        def write(name, data, dtype, nodata=None):
            path = root / name
            with rasterio.open(path, "w", driver="GTiff", height=2, width=2, count=1, dtype=dtype,
                               crs="EPSG:4326", transform=transform, nodata=nodata) as dst:
                dst.write(np.asarray(data, dtype=dtype), 1)
            return str(path)

        self.saved = {k: getattr(cfg, k) for k in ("SLOPE_PATH", "SOIL_PATH", "LULC_PATH", "LULC_SOURCE")}
        # The reference grid holds landform classes (5 = plains), not slope: it must not be read as slope.
        self.grid = write("terrain.tif", [[5, 5], [11, 5]], "uint8")
        cfg.SLOPE_PATH = write("slope.tif", [[0.03, np.nan], [0.5, 0.0]], "float32", nodata=-9999.0)
        cfg.SOIL_PATH = write("soil.tif", [[3, 3], [13, 0]], "uint8")
        cfg.LULC_PATH = write("lulc.tif", [[13, 6], [8, 2]], "uint8", nodata=0)
        cfg.LULC_SOURCE = "indiasatv4"

    def tearDown(self):
        for key, value in self.saved.items():
            setattr(cfg, key, value)
        self._tmp.cleanup()

    def test_slope_comes_from_the_slope_raster_with_nan_as_flat(self):
        algo = Runoff.__new__(Runoff)
        algo.tif_handler = GeoTIFFHandler(self.grid, _Logger())
        _, _, slope = algo.load_sr_inputs()
        np.testing.assert_allclose(cp.asnumpy(slope), [[0.03, 0.0], [0.5, 0.0]], rtol=1e-6)


class _Logger:
    def info(self, *args, **kwargs):
        pass
