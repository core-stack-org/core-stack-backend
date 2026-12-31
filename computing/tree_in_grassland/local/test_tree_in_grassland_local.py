"""Unit and integration tests for the local pan-India Tree in Grassland pipeline."""

from __future__ import annotations

import ast
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

import geopandas as gpd
import numpy as np
import rasterio
from rasterio.transform import from_origin
from scipy.ndimage import binary_dilation, convolve
from shapely.geometry import Point, box

from computing.tree_in_grassland.local.context import (
    BARREN_CLASS,
    BUILT_CLASS,
    DOUBLE_CROPPING_CLASS,
    KHARIF_RABI_WATER_CLASS,
    KHARIF_RABI_ZAID_WATER_CLASS,
    KHARIF_WATER_CLASS,
    METRIC_COLUMNS,
    OUTPUT_COLUMNS,
    PLANTATION_CLASS,
    SHRUB_CLASS,
    TREE_CLASS,
    VALIDATION_BAND_NAMES,
    _exact_pixel_coverage,
    build_circular_kernel,
    compute_padded_tree_context,
    compute_pixel_area_grid,
    compute_tree_context,
    mode_three,
    pixel_spacing_meters,
    resolve_analysis_windows,
)
from computing.tree_in_grassland.local.pan_india import (
    WORKER_GDAL_CACHEMAX_BYTES,
    _save_checkpoint,
    default_checkpoint_path,
    default_output_path,
    generate_pan_india_tree_in_grassland,
    plan_pan_india_run,
    read_pan_india_metadata,
    resolve_indexed_vector_path,
)

REPO_ROOT = Path(__file__).resolve().parents[3]


def _write_lulc_tif(
    path: Path,
    array: np.ndarray,
    *,
    origin_lon: float = 77.0,
    origin_lat: float = 20.0,
    pixel_deg: float = 0.0001,
    crs: str = "EPSG:4326",
    nodata: int = 0,
) -> Path:
    transform = from_origin(origin_lon, origin_lat, pixel_deg, pixel_deg)
    profile = {
        "driver": "GTiff",
        "dtype": "uint8",
        "count": 1,
        "height": array.shape[0],
        "width": array.shape[1],
        "crs": crs,
        "transform": transform,
        "nodata": nodata,
    }
    with rasterio.open(path, "w", **profile) as dst:
        dst.write(array.astype(np.uint8), 1)
    return path


def _pixel_box(
    origin_lon: float,
    origin_lat: float,
    pixel_deg: float,
    row0: float,
    col0: float,
    row1: float,
    col1: float,
):
    west = origin_lon + col0 * pixel_deg
    east = origin_lon + col1 * pixel_deg
    north = origin_lat - row0 * pixel_deg
    south = origin_lat - row1 * pixel_deg
    return box(west, south, east, north)


class ContextMathTests(unittest.TestCase):
    def test_resolve_analysis_windows(self):
        # Overlapping 4-year range (2018..2021)
        s, e, u = resolve_analysis_windows(2018, 2021)
        self.assertEqual(s, [2018, 2019, 2020])
        self.assertEqual(e, [2019, 2020, 2021])
        self.assertEqual(u, [2018, 2019, 2020, 2021])

        # Non-overlapping 8-year range (2017..2024) loads only 6 years
        s, e, u = resolve_analysis_windows(2017, 2024)
        self.assertEqual(s, [2017, 2018, 2019])
        self.assertEqual(e, [2022, 2023, 2024])
        self.assertEqual(u, [2017, 2018, 2019, 2022, 2023, 2024])

        # Too short (< 3 years)
        with self.assertRaises(ValueError):
            resolve_analysis_windows(2020, 2021)

    def test_geographic_ellipsoidal_pixel_spacing_and_kernel(self):
        from pyproj import Geod

        geod = Geod(ellps="WGS84")
        crs = rasterio.crs.CRS.from_epsg(4326)
        deg = 0.0001
        transform = from_origin(77.0, 20.0, deg, deg)

        for lat in (8.0, 24.12, 37.0):
            my, mx = pixel_spacing_meters(transform, crs, center_lat=lat)
            _, _, geod_y = geod.inv(77.0, lat - deg / 2, 77.0, lat + deg / 2)
            _, _, geod_x = geod.inv(77.0 - deg / 2, lat, 77.0 + deg / 2, lat)
            self.assertAlmostEqual(my / geod_y, 1.0, places=6, msg=f"my lat={lat}")
            self.assertAlmostEqual(mx / geod_x, 1.0, places=6, msg=f"mx lat={lat}")

        my_south, mx_south = pixel_spacing_meters(transform, crs, center_lat=8.0)
        my_north, mx_north = pixel_spacing_meters(transform, crs, center_lat=35.0)
        self.assertGreater(my_north, my_south)
        self.assertGreater(mx_south, mx_north)

        k_south = build_circular_kernel(my_south, mx_south, radius_m=100.0)
        k_north = build_circular_kernel(my_north, mx_north, radius_m=100.0)
        self.assertGreater(k_north.shape[1], k_south.shape[1])

    def test_pixel_area_is_exact_on_the_wgs84_ellipsoid(self):
        """Pixel areas match two independent WGS84 references (EPSG:6933, GeographicLib)."""
        from pyproj import Geod

        geod = Geod(ellps="WGS84")
        crs = rasterio.crs.CRS.from_epsg(4326)
        native = 8.983152841195193e-05
        for lat in (8.0, 24.12, 35.5):
            tf = from_origin(87.0, lat + native / 2, native, native)
            local_m2 = compute_pixel_area_grid(tf, 1, 1, crs)[0, 0]
            cell = box(87.0, lat - native / 2, 87.0 + native, lat + native / 2)
            ref_6933 = gpd.GeoSeries([cell], crs=4326).to_crs(6933).area.iat[0]
            lons = np.linspace(87.0, 87.0 + native, 32)
            ring_lon = [*lons, *lons[::-1]]
            ring_lat = [lat + native / 2] * 32 + [lat - native / 2] * 32
            ref_geod = abs(geod.polygon_area_perimeter(ring_lon, ring_lat)[0])
            for name, ref in (("EPSG:6933", ref_6933), ("GeographicLib", ref_geod)):
                self.assertAlmostEqual(
                    local_m2 / ref, 1.0, places=7, msg=f"{name} lat={lat}"
                )

        # Row areas of a long column telescope exactly to the band area (no drift).
        tf = from_origin(87.0, 24.5, native, native)
        rows = compute_pixel_area_grid(tf, 2048, 1, crs)[:, 0]
        band = box(87.0, 24.5 - 2048 * native, 87.0 + native, 24.5)
        band_m2 = gpd.GeoSeries([band], crs=4326).to_crs(6933).area.iat[0]
        self.assertAlmostEqual(rows.sum() / band_m2, 1.0, places=7)

    def test_mode_three_majority_and_smallest_value_tie_break(self):
        a = np.array([[0, 1, 2, 1, 6, 12]], dtype=np.uint8)
        b = np.array([[1, 1, 2, 2, 8, 6]], dtype=np.uint8)
        c = np.array([[2, 2, 0, 1, 12, 8]], dtype=np.uint8)
        expected = np.array([[0, 1, 2, 1, 6, 6]], dtype=np.uint8)
        np.testing.assert_array_equal(mode_three(a, b, c), expected)

    def test_compute_tree_context_matches_bruteforce_reference(self):
        rng = np.random.default_rng(42)
        classes = np.array([0, 1, 6, 7, 8, 12, 12, 12, 12, 13], dtype=np.uint8)
        lulc = rng.choice(classes, size=(64, 64))
        m_y, m_x = 11.1, 9.6
        radius_m = 45.0

        actual = compute_tree_context(lulc, m_y, m_x, radius_m=radius_m, threshold=0.5)

        kernel = build_circular_kernel(m_y, m_x, radius_m=radius_m)
        tree_mask = (lulc == TREE_CLASS) | (lulc == PLANTATION_CLASS)
        shrub_mask = lulc == SHRUB_CLASS
        shrub_sum = convolve(
            shrub_mask.astype(np.int32),
            kernel.astype(np.int32),
            mode="constant",
            cval=0,
        )
        tree_in_shrub = tree_mask & (shrub_sum > 0.5 * int(kernel.sum()))
        shrub_around_tree = shrub_mask & binary_dilation(
            tree_in_shrub, structure=kernel.astype(bool)
        )
        expected = np.zeros_like(lulc, dtype=np.uint8)
        expected[tree_in_shrub] = 1
        expected[shrub_around_tree] = 2

        np.testing.assert_array_equal(actual, expected)
        self.assertTrue(np.any(actual == 1))
        self.assertTrue(np.any(actual == 2))

    def test_strict_greater_than_half_threshold(self):
        lulc = np.full((7, 7), BARREN_CLASS, dtype=np.uint8)
        lulc[3, 3] = TREE_CLASS
        lulc[2, 3] = SHRUB_CLASS
        lulc[4, 3] = SHRUB_CLASS
        ctx_two = compute_tree_context(lulc, 10.0, 10.0, radius_m=10.0, threshold=0.5)
        self.assertEqual(ctx_two[3, 3], 0)

        lulc[3, 2] = SHRUB_CLASS
        ctx_three = compute_tree_context(lulc, 10.0, 10.0, radius_m=10.0, threshold=0.5)
        self.assertEqual(ctx_three[3, 3], 1)
        self.assertEqual(ctx_three[2, 3], 2)
        self.assertEqual(ctx_three[3, 2], 2)

    def test_multi_latitude_row_banding_is_tile_size_invariant(self):
        """Across a steep 10°N..36°N gradient, tiled context equals full-pass bit-for-bit."""
        rng = np.random.default_rng(7)
        h, w = 130, 40
        pixel_deg = 0.2
        radius_m = 45_000.0
        crs = rasterio.crs.CRS.from_epsg(4326)
        full_transform = from_origin(75.0, 36.0, pixel_deg, pixel_deg)
        lulc = rng.choice(
            np.array([1, 6, 7, 12, 12, 12, 13], dtype=np.uint8),
            size=(h, w),
        )

        full_ctx = compute_padded_tree_context(
            padded_lulc=lulc,
            pad_transform=full_transform,
            crs=crs,
            core_slices=(slice(0, h), slice(0, w)),
            radius_m=radius_m,
            threshold=0.5,
        )

        halo = 10
        stitched = np.zeros_like(full_ctx)
        for r0 in range(0, h, 17):
            r1 = min(h, r0 + 17)
            pr0 = r0 - halo
            pr1 = r1 + halo
            pad_arr = np.zeros((pr1 - pr0, w), dtype=np.uint8)
            vr0 = max(0, pr0)
            vr1 = min(h, pr1)
            pad_arr[vr0 - pr0 : vr1 - pr0, :] = lulc[vr0:vr1, :]
            pad_tf = from_origin(75.0, 36.0 - pr0 * pixel_deg, pixel_deg, pixel_deg)
            tile_ctx = compute_padded_tree_context(
                padded_lulc=pad_arr,
                pad_transform=pad_tf,
                crs=crs,
                core_slices=(slice(halo, halo + (r1 - r0)), slice(0, w)),
                radius_m=radius_m,
                threshold=0.5,
            )
            stitched[r0:r1, :] = tile_ctx

        np.testing.assert_array_equal(stitched, full_ctx)


class PanIndiaPipelineTests(unittest.TestCase):
    def _build_synthetic_scene(self, tmp: Path):
        """Create a 6-year synthetic LULC scene with all transition types and 2 MWS."""
        h, w = 64, 64
        origin_lon, origin_lat, pixel_deg = 77.0, 20.0, 0.0001

        start_base = np.full((h, w), BARREN_CLASS, dtype=np.uint8)
        start_base[6:28, 6:58] = SHRUB_CLASS
        start_base[40:54, 10:30] = SHRUB_CLASS

        tree_coords = [
            (16, 10),  # -> barren (7)
            (16, 15),  # -> built (1)
            (16, 20),  # -> kharif water (2)
            (16, 25),  # -> kharif-rabi water (3)
            (16, 30),  # -> kharif-rabi-zaid water (4)
            (16, 35),  # -> crops (10, double cropping)
            (16, 40),  # -> shrubs (12)
            (16, 45),  # -> dense trees (6)
            (16, 50),  # -> dense plantation (13)
            (10, 50),  # persistent tree-in-shrub
            (10, 15),  # -> nodata (0) in end period (must NOT be counted as tree_loss)
        ]
        for r, c in tree_coords:
            start_base[r, c] = TREE_CLASS
        start_base[16, 15] = PLANTATION_CLASS

        end_base = start_base.copy()
        end_base[16, 10] = BARREN_CLASS
        end_base[16, 15] = BUILT_CLASS
        end_base[16, 20] = KHARIF_WATER_CLASS
        end_base[16, 25] = KHARIF_RABI_WATER_CLASS
        end_base[16, 30] = KHARIF_RABI_ZAID_WATER_CLASS
        end_base[16, 35] = DOUBLE_CROPPING_CLASS
        end_base[16, 40] = SHRUB_CLASS
        end_base[13:20, 42:49] = TREE_CLASS
        end_base[13:20, 48:55] = PLANTATION_CLASS
        end_base[7:13, 47:54] = SHRUB_CLASS
        end_base[10, 50] = TREE_CLASS
        end_base[10, 15] = 0  # nodata/snow-masked in end period

        lulc_dir = tmp / "lulc"
        lulc_dir.mkdir(parents=True, exist_ok=True)
        for y in (2017, 2018, 2019):
            _write_lulc_tif(
                lulc_dir / f"lulc_v4_{y}_{y + 1}.tif",
                start_base,
                origin_lon=origin_lon,
                origin_lat=origin_lat,
                pixel_deg=pixel_deg,
            )
        for y in (2022, 2023, 2024):
            _write_lulc_tif(
                lulc_dir / f"lulc_v4_{y}_{y + 1}.tif",
                end_base,
                origin_lon=origin_lon,
                origin_lat=origin_lat,
                pixel_deg=pixel_deg,
            )

        mws1_geom = _pixel_box(origin_lon, origin_lat, pixel_deg, 4, 4, 32, 60)
        mws2_geom = _pixel_box(origin_lon, origin_lat, pixel_deg, 32, 4, 60, 60)
        mws_gdf = gpd.GeoDataFrame(
            {
                "uid": ["mws_1", "mws_2", "mws_1"],  # deliberate duplicate uid
                "area_in_ha": [100.0, np.nan, 100.0],  # deliberate missing area_in_ha
            },
            geometry=[mws1_geom, mws2_geom, mws1_geom],
            crs="EPSG:4326",
        )
        mws_path = tmp / "mws.gpkg"
        mws_gdf.to_file(mws_path, driver="GPKG")

        aez_gdf = gpd.GeoDataFrame(
            {"ae_regcode": [1, 2]},
            geometry=[mws1_geom, mws2_geom],
            crs="EPSG:4326",
        )
        aez_path = tmp / "aez.gpkg"
        aez_gdf.to_file(aez_path, driver="GPKG")

        return lulc_dir, mws_path, aez_path, (origin_lon, origin_lat, pixel_deg)

    def test_all_13_metrics_and_validation_raster(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            lulc_dir, mws_path, _, _ = self._build_synthetic_scene(tmp)

            out_path = tmp / "pan_india.gpkg"
            val_tif = tmp / "validation.tif"
            summary = generate_pan_india_tree_in_grassland(
                start_year=2017,
                end_year=2024,
                output_path=out_path,
                mws_path=mws_path,
                lulc_dir=lulc_dir,
                lulc_version="v4",
                radius_m=30.0,
                tile_size=64,
                workers=1,
                overwrite=True,
                validation_raster_path=val_tif,
            )
            self.assertEqual(summary["feature_count"], 2)
            self.assertLess(summary["scale_m"], 15.0)

            gdf = gpd.read_file(out_path)
            self.assertEqual(list(gdf.columns), [*OUTPUT_COLUMNS, "geometry"])
            self.assertEqual(list(gdf["uid"]), ["mws_1", "mws_2"])
            self.assertTrue(gdf["area_in_ha"].notna().all())
            self.assertGreater(gdf.loc[1, "area_in_ha"], 0.0)

            row1 = gdf.set_index("uid").loc["mws_1"]
            row2 = gdf.set_index("uid").loc["mws_2"]

            one_px_ha = row1["tree_in_tree_in_shrub_to_barren_area_in_ha"]
            self.assertGreater(one_px_ha, 0.0)
            # 11 start tree-in-shrub pixels (9 valid transitions + 1 persistent + 1 end-nodata)
            self.assertAlmostEqual(
                row1["tree_in_shrubs_trees_area_in_ha"], 11.0 * one_px_ha, places=4
            )
            # End-period nodata pixel (10, 15) must NOT be counted as observed tree_loss
            self.assertAlmostEqual(
                row1["tree_loss_in_tree_in_shrub_area_in_ha"], 9.0 * one_px_ha, places=4
            )
            for col in (
                "tree_in_tree_in_shrub_to_barren_area_in_ha",
                "tree_in_tree_in_shrub_to_built_area_in_ha",
                "tree_in_tree_in_shrub_to_kharif_water_area_in_ha",
                "tree_in_tree_in_shrub_to_kharif_rabi_water_area_in_ha",
                "tree_in_tree_in_shrub_to_kharif_rabi_zaid_water_area_in_ha",
                "tree_in_tree_in_shrub_to_crops_area_in_ha",
                "tree_in_tree_in_shrub_to_shrubs_area_in_ha",
            ):
                self.assertAlmostEqual(row1[col], one_px_ha, places=4, msg=col)
            # Both class 6 (trees) and class 13 (plantation) count in to_trees = 2 px:
            self.assertAlmostEqual(
                row1["tree_in_tree_in_shrub_to_trees_area_in_ha"],
                2.0 * one_px_ha,
                places=4,
            )
            dest_sum = sum(row1[c] for c in METRIC_COLUMNS[5:])
            self.assertAlmostEqual(
                dest_sum, row1["tree_loss_in_tree_in_shrub_area_in_ha"], places=6
            )

            # MWS 2: pure isolated shrubland
            self.assertGreater(row2["shrubland_area_in_ha"], 0.0)
            self.assertAlmostEqual(
                row2["isolated_shrub_area_in_ha"],
                row2["shrubland_area_in_ha"],
                places=6,
            )
            self.assertEqual(row2["tree_loss_in_tree_in_shrub_area_in_ha"], 0.0)

            # GPKG uid index & metadata persisted without extra OGR layers
            meta = read_pan_india_metadata(out_path)
            self.assertEqual(meta["start_year"], "2017")
            self.assertEqual(meta["end_year"], "2024")
            conn = sqlite3.connect(out_path)
            try:
                idx_names = {
                    r[0]
                    for r in conn.execute(
                        "SELECT name FROM sqlite_master WHERE type='index'"
                    ).fetchall()
                }
            finally:
                conn.close()
            self.assertIn("idx_tree_in_grassland_uid", idx_names)

            with rasterio.open(val_tif) as vsrc:
                self.assertEqual(vsrc.count, 5)
                self.assertEqual(tuple(vsrc.descriptions), VALIDATION_BAND_NAMES)
                bands = vsrc.read()
                self.assertEqual(int(bands[4].sum()), 9)

    def test_overlapping_mws_and_exact_analytical_boundary_coverage(self):
        """Overlapping MWS do not clobber each other; fractional edges & holes are exact."""
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            lulc_dir, _, _, (origin_lon, origin_lat, pixel_deg) = (
                self._build_synthetic_scene(tmp)
            )

            full_poly = _pixel_box(origin_lon, origin_lat, pixel_deg, 40, 10, 50, 20)
            frac_edge_poly = _pixel_box(
                origin_lon, origin_lat, pixel_deg, 40, 10, 50, 20.37
            )
            hole_poly = full_poly.difference(
                _pixel_box(origin_lon, origin_lat, pixel_deg, 43.2, 13.4, 45.7, 15.9)
            )
            subpixel_poly = _pixel_box(
                origin_lon, origin_lat, pixel_deg, 44.1, 14.2, 44.4, 14.6
            )
            overlap_gdf = gpd.GeoDataFrame(
                {"uid": ["ov_a", "ov_b", "frac_edge", "with_hole", "tiny_subpx"]},
                geometry=[full_poly, full_poly, frac_edge_poly, hole_poly, subpixel_poly],
                crs="EPSG:4326",
            )
            overlap_mws_path = tmp / "overlap_mws.gpkg"
            overlap_gdf.to_file(overlap_mws_path, driver="GPKG")

            out_path = tmp / "overlap_out.gpkg"
            generate_pan_india_tree_in_grassland(
                start_year=2017,
                end_year=2024,
                output_path=out_path,
                mws_path=overlap_mws_path,
                lulc_dir=lulc_dir,
                radius_m=30.0,
                tile_size=16,
                workers=1,
                overwrite=True,
            )

            res = gpd.read_file(out_path).set_index("uid")
            full_area = res.loc["ov_a", "shrubland_area_in_ha"]
            self.assertGreater(full_area, 0.0)
            self.assertAlmostEqual(
                full_area, res.loc["ov_b", "shrubland_area_in_ha"], places=12
            )
            self.assertAlmostEqual(
                res.loc["frac_edge", "shrubland_area_in_ha"] / full_area,
                1.037,
                places=9,
            )
            self.assertAlmostEqual(
                res.loc["with_hole", "shrubland_area_in_ha"] / full_area,
                0.9375,
                places=4,
            )
            self.assertAlmostEqual(
                res.loc["tiny_subpx", "shrubland_area_in_ha"] / full_area,
                0.0012,
                places=6,
            )

            curved = Point(77.015123, 19.984876).buffer(0.00137, quad_segs=64).difference(
                Point(77.015123, 19.984876).buffer(0.00031, quad_segs=32)
            )
            tf = from_origin(77.01, 19.99, pixel_deg, pixel_deg)
            rr_all, cc_all = np.nonzero(np.ones((100, 100), dtype=bool))
            cov = _exact_pixel_coverage(curved, (100, 100), tf, rr_all, cc_all)
            expected_px = curved.area / (pixel_deg * pixel_deg)
            self.assertAlmostEqual(cov.sum() / expected_px, 1.0, places=9)

    def test_tile_halo_seam_invariance_and_multiprocessing_and_daemon_fallback(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            lulc_dir, mws_path, _, _ = self._build_synthetic_scene(tmp)
            out_single = tmp / "single_tile.gpkg"
            out_tiled = tmp / "multi_tile.gpkg"
            out_mp = tmp / "multi_worker.gpkg"
            out_daemon = tmp / "daemon_worker.gpkg"

            for out_p, ts, wk in (
                (out_single, 128, 1),
                (out_tiled, 16, 1),
                (out_mp, 16, 2),
            ):
                generate_pan_india_tree_in_grassland(
                    start_year=2017,
                    end_year=2024,
                    output_path=out_p,
                    mws_path=mws_path,
                    lulc_dir=lulc_dir,
                    radius_m=30.0,
                    tile_size=ts,
                    workers=wk,
                    overwrite=True,
                )

            fake_proc = MagicMock()
            fake_proc.daemon = True
            with (
                patch("multiprocessing.current_process", return_value=fake_proc),
                self.assertLogs("computing.tree_in_grassland.local.pan_india", level="WARNING") as cm,
            ):
                generate_pan_india_tree_in_grassland(
                    start_year=2017,
                    end_year=2024,
                    output_path=out_daemon,
                    mws_path=mws_path,
                    lulc_dir=lulc_dir,
                    radius_m=30.0,
                    tile_size=16,
                    workers=2,
                    overwrite=True,
                )
            self.assertTrue(any("daemonic" in msg for msg in cm.output))

            df_single = gpd.read_file(out_single).set_index("uid")
            df_tiled = gpd.read_file(out_tiled).set_index("uid")
            df_mp = gpd.read_file(out_mp).set_index("uid")
            df_daemon = gpd.read_file(out_daemon).set_index("uid")

            for col in METRIC_COLUMNS:
                np.testing.assert_allclose(
                    df_tiled[col].values,
                    df_single[col].values,
                    rtol=1e-9,
                    atol=1e-10,
                    err_msg=f"Tile seam mismatch in column {col}",
                )
                np.testing.assert_allclose(
                    df_mp[col].values,
                    df_tiled[col].values,
                    rtol=0.0,
                    atol=1e-12,
                    err_msg=f"Multiprocessing mismatch in column {col}",
                )
                np.testing.assert_allclose(
                    df_daemon[col].values,
                    df_tiled[col].values,
                    rtol=0.0,
                    atol=1e-12,
                    err_msg=f"Daemon fallback mismatch in column {col}",
                )

    def test_checkpoint_invalidated_when_input_lulc_file_changes(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            lulc_dir, mws_path, _, (origin_lon, origin_lat, pixel_deg) = (
                self._build_synthetic_scene(tmp)
            )
            ckpt_path = tmp / "stale.ckpt.npz"
            out_baseline = tmp / "baseline.gpkg"

            generate_pan_india_tree_in_grassland(
                start_year=2017,
                end_year=2024,
                output_path=out_baseline,
                mws_path=mws_path,
                lulc_dir=lulc_dir,
                radius_m=30.0,
                tile_size=32,
                workers=1,
                overwrite=True,
            )
            baseline_shrub = (
                gpd.read_file(out_baseline)
                .set_index("uid")
                .loc["mws_2", "shrubland_area_in_ha"]
            )
            self.assertGreater(baseline_shrub, 0.0)

            _save_checkpoint(
                ckpt_path,
                signature={"stale": True},
                done_tiles={0, 1, 2, 3},
                totals=np.full((2, len(METRIC_COLUMNS)), 99999.0, dtype=np.float64),
            )
            time.sleep(0.02)
            _write_lulc_tif(
                lulc_dir / "lulc_v4_2017_2018.tif",
                np.full((64, 64), BARREN_CLASS, dtype=np.uint8),
                origin_lon=origin_lon,
                origin_lat=origin_lat,
                pixel_deg=pixel_deg,
            )

            out_resumed = tmp / "resumed.gpkg"
            with self.assertLogs(
                "computing.tree_in_grassland.local.pan_india", level="WARNING"
            ) as cm:
                generate_pan_india_tree_in_grassland(
                    start_year=2017,
                    end_year=2024,
                    output_path=out_resumed,
                    mws_path=mws_path,
                    lulc_dir=lulc_dir,
                    radius_m=30.0,
                    tile_size=32,
                    workers=1,
                    checkpoint_path=ckpt_path,
                    overwrite=True,
                )
            self.assertTrue(any("mismatch" in m for m in cm.output))
            resumed_shrub = (
                gpd.read_file(out_resumed)
                .set_index("uid")
                .loc["mws_2", "shrubland_area_in_ha"]
            )
            self.assertAlmostEqual(resumed_shrub, baseline_shrub, places=6)
            self.assertFalse(ckpt_path.exists())

    def test_interrupted_run_resumes_from_default_checkpoint(self):
        """A crash mid-run leaves a checkpoint; the next call skips finished tiles."""
        import computing.tree_in_grassland.local.pan_india as pan_india_mod

        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            lulc_dir, mws_path, _, _ = self._build_synthetic_scene(tmp)
            common = dict(
                start_year=2017,
                end_year=2024,
                mws_path=mws_path,
                lulc_dir=lulc_dir,
                radius_m=30.0,
                tile_size=16,
                workers=1,
                overwrite=True,
            )

            baseline_out = tmp / "baseline.gpkg"
            baseline = generate_pan_india_tree_in_grassland(
                output_path=baseline_out, resume=False, **common
            )
            total_tiles = baseline["active_tiles"]
            self.assertGreater(total_tiles, 4)
            self.assertEqual(baseline["resumed_tiles"], 0)

            out = tmp / "resumable.gpkg"
            ckpt = default_checkpoint_path(out)
            self.assertEqual(ckpt, tmp / ".resumable.ckpt.npz")

            real_job = pan_india_mod._process_tile_job
            calls = {"n": 0}

            def crash_after_three(job):
                calls["n"] += 1
                if calls["n"] > 3:
                    raise KeyboardInterrupt("simulated Ctrl+C / SIGTERM")
                return real_job(job)

            with patch.object(pan_india_mod, "_process_tile_job", crash_after_three):
                with self.assertRaises(KeyboardInterrupt):
                    generate_pan_india_tree_in_grassland(output_path=out, **common)
            self.assertTrue(ckpt.exists())
            self.assertFalse(out.exists())

            processed = {"n": 0}

            def counting_job(job):
                processed["n"] += 1
                return real_job(job)

            with patch.object(pan_india_mod, "_process_tile_job", counting_job):
                resumed = generate_pan_india_tree_in_grassland(output_path=out, **common)
            self.assertEqual(resumed["resumed_tiles"], 3)
            self.assertEqual(processed["n"], total_tiles - 3)
            self.assertFalse(ckpt.exists())

            df_base = gpd.read_file(baseline_out).set_index("uid")
            df_res = gpd.read_file(out).set_index("uid")
            for col in METRIC_COLUMNS:
                np.testing.assert_allclose(
                    df_res[col].values,
                    df_base[col].values,
                    rtol=0.0,
                    atol=1e-12,
                    err_msg=f"Resumed run differs in {col}",
                )

            _save_checkpoint(
                ckpt,
                signature={"stale": True},
                done_tiles={0},
                totals=np.zeros((2, len(METRIC_COLUMNS))),
            )
            fresh = generate_pan_india_tree_in_grassland(
                output_path=out, resume=False, **common
            )
            self.assertEqual(fresh["resumed_tiles"], 0)
            self.assertFalse(ckpt.exists())

    def test_aez_default_output_path_never_overwrites_canonical_pan_india_asset(self):
        """AEZ runs default to tree_in_grassland_aez_<code>.gpkg, leaving pan-India intact."""
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            lulc_dir, mws_path, aez_path, _ = self._build_synthetic_scene(tmp)
            configured_geojson = tmp / "base" / "tree_in_grassland.geojson"

            with patch(
                "computing.tree_in_grassland.local.pan_india.PAN_INDIA_TREE_IN_GRASSLAND",
                configured_geojson,
            ):
                canonical = default_output_path()
                self.assertEqual(canonical, tmp / "base" / "tree_in_grassland.gpkg")
                self.assertEqual(default_output_path(aez_nos=[]), canonical)
                self.assertEqual(
                    default_output_path(aez_nos=[4]),
                    tmp / "base" / "tree_in_grassland_aez_4.gpkg",
                )
                self.assertEqual(
                    default_output_path(aez_nos=[12, 4, 4]),
                    tmp / "base" / "tree_in_grassland_aez_4_12.gpkg",
                )

                pan_summary = generate_pan_india_tree_in_grassland(
                    start_year=2017,
                    end_year=2024,
                    output_path=None,
                    mws_path=mws_path,
                    lulc_dir=lulc_dir,
                    radius_m=30.0,
                    tile_size=32,
                    workers=1,
                    overwrite=True,
                )
                self.assertEqual(Path(pan_summary["output_path"]), canonical)
                self.assertEqual(len(gpd.read_file(canonical)), 2)

                aez_summary = generate_pan_india_tree_in_grassland(
                    start_year=2017,
                    end_year=2024,
                    output_path=None,
                    mws_path=mws_path,
                    lulc_dir=lulc_dir,
                    aez_nos=[1],
                    aez_path=aez_path,
                    radius_m=30.0,
                    tile_size=32,
                    workers=1,
                    overwrite=True,
                )
                aez_out = tmp / "base" / "tree_in_grassland_aez_1.gpkg"
                self.assertEqual(Path(aez_summary["output_path"]), aez_out)
                self.assertEqual(list(gpd.read_file(aez_out)["uid"]), ["mws_1"])
                self.assertEqual(
                    list(gpd.read_file(canonical)["uid"]), ["mws_1", "mws_2"]
                )

    def test_plan_pan_india_run_validation_and_aez_scoping(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            lulc_dir, mws_path, aez_path, _ = self._build_synthetic_scene(tmp)
            configured_geojson = tmp / "base" / "tree_in_grassland.geojson"

            with patch(
                "computing.tree_in_grassland.local.pan_india.PAN_INDIA_TREE_IN_GRASSLAND",
                configured_geojson,
            ):
                plan = plan_pan_india_run(
                    start_year="2017",
                    end_year="2024",
                    aez_nos="2, 1, 2",
                    workers=1,
                    lulc_dir=lulc_dir,
                    mws_path=mws_path,
                    aez_path=aez_path,
                )
                self.assertEqual(plan["summary"]["scope"], "aez")
                self.assertEqual(plan["summary"]["aez_nos"], [1, 2])
                self.assertTrue(
                    plan["summary"]["output_path"].endswith("tree_in_grassland_aez_1_2.gpkg")
                )
                self.assertEqual(plan["task_kwargs"]["aez_nos"], [1, 2])

                pan_plan = plan_pan_india_run(
                    start_year=2017,
                    end_year=2024,
                    workers=1,
                    lulc_dir=lulc_dir,
                    mws_path=mws_path,
                    aez_path=aez_path,
                )
                self.assertEqual(pan_plan["summary"]["scope"], "pan_india")
                self.assertTrue(
                    pan_plan["summary"]["output_path"].endswith("tree_in_grassland.gpkg")
                )

                with self.assertRaises(ValueError):
                    plan_pan_india_run(start_year=None, end_year=2024)
                with self.assertRaises(ValueError):
                    plan_pan_india_run(
                        start_year=2017,
                        end_year=2024,
                        workers=0,
                        lulc_dir=lulc_dir,
                        mws_path=mws_path,
                    )

                # overwrite=False fails when target already exists
                existing = default_output_path()
                existing.parent.mkdir(parents=True, exist_ok=True)
                existing.touch()
                with self.assertRaises(ValueError):
                    plan_pan_india_run(
                        start_year=2017,
                        end_year=2024,
                        workers=1,
                        overwrite=False,
                        lulc_dir=lulc_dir,
                        mws_path=mws_path,
                    )

    def test_importing_pan_india_does_not_cap_parent_gdal_cachemax(self):
        """Importing pan_india leaves parent GDAL_CACHEMAX unset; worker init caps child only."""
        clean_env = {k: v for k, v in os.environ.items() if k != "GDAL_CACHEMAX"}
        code = (
            "import json, os, rasterio\n"
            "from rasterio._env import get_gdal_config\n"
            "import computing.tree_in_grassland.local.pan_india as pi\n"
            "env_after_import = os.environ.get('GDAL_CACHEMAX')\n"
            "with rasterio.Env():\n"
            "    parent_cache = int(get_gdal_config('GDAL_CACHEMAX'))\n"
            "pi._init_tile_worker()\n"
            "with rasterio.Env():\n"
            "    worker_cache = int(get_gdal_config('GDAL_CACHEMAX'))\n"
            "print(json.dumps({\n"
            "    'env_after_import': env_after_import,\n"
            "    'parent_cache': parent_cache,\n"
            "    'worker_cache': worker_cache,\n"
            "    'env_after_worker': os.environ.get('GDAL_CACHEMAX'),\n"
            "}))\n"
        )
        proc = subprocess.run(
            [sys.executable, "-c", code],
            cwd=str(REPO_ROOT),
            env=clean_env,
            capture_output=True,
            text=True,
            check=True,
        )
        payload = json.loads(proc.stdout.strip().splitlines()[-1])
        self.assertIsNone(payload["env_after_import"])
        self.assertNotEqual(payload["parent_cache"], WORKER_GDAL_CACHEMAX_BYTES)
        self.assertEqual(payload["worker_cache"], WORKER_GDAL_CACHEMAX_BYTES)
        self.assertEqual(
            payload["env_after_worker"], str(WORKER_GDAL_CACHEMAX_BYTES)
        )

    def test_end_to_end_compatibility_with_existing_tehsil_clipper(self):
        """Pan-India GPKG generated locally clips cleanly via tehsil clipper contract."""
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            lulc_dir, mws_path, _, _ = self._build_synthetic_scene(tmp)

            configured_geojson = tmp / "base" / "tree_in_grassland.geojson"
            pan_india_gpkg = configured_geojson.with_suffix(".gpkg")

            generate_pan_india_tree_in_grassland(
                start_year=2017,
                end_year=2024,
                output_path=pan_india_gpkg,
                mws_path=mws_path,
                lulc_dir=lulc_dir,
                radius_m=30.0,
                tile_size=32,
                workers=1,
                overwrite=True,
            )
            self.assertFalse(configured_geojson.exists())
            self.assertTrue(pan_india_gpkg.exists())

            all_mws = gpd.read_file(mws_path)
            tehsil_roi = all_mws[all_mws["uid"] == "mws_1"].drop_duplicates("uid")
            roi_path = tmp / "tehsil_roi.gpkg"
            tehsil_roi.to_file(roi_path, driver="GPKG")

            resolved = resolve_indexed_vector_path(configured_geojson)
            self.assertEqual(resolved, pan_india_gpkg)
            loaded = gpd.read_file(resolved, mask=tehsil_roi)
            matched = loaded[loaded["uid"].isin(tehsil_roi["uid"])].copy()
            clipped_direct = gpd.clip(matched, tehsil_roi)
            self.assertEqual(list(clipped_direct["uid"]), ["mws_1"])
            for col in OUTPUT_COLUMNS:
                self.assertIn(col, clipped_direct.columns)
            self.assertGreater(
                clipped_direct.loc[0, "tree_loss_in_tree_in_shrub_area_in_ha"], 0.0
            )


class WiringAndRegistrationTests(unittest.TestCase):
    """Static AST verification of Celery task registration, legacy task name, and API wiring."""

    def test_celery_task_registered_in_computing_tasks(self):
        tasks_src = (REPO_ROOT / "computing" / "tasks.py").read_text(encoding="utf-8")
        tree = ast.parse(tasks_src)
        imported = {
            alias.name
            for node in tree.body
            if isinstance(node, ast.ImportFrom)
            and node.module == "computing.tree_in_grassland.local.tasks"
            for alias in node.names
        }
        self.assertIn("generate_pan_india_tree_in_grassland_task", imported)

    def test_legacy_gee_celery_task_name_preserved(self):
        gee_src = (
            REPO_ROOT
            / "computing"
            / "tree_in_grassland"
            / "gee"
            / "tree_in_grassland.py"
        ).read_text(encoding="utf-8")
        tree = ast.parse(gee_src)
        task_func = next(
            node
            for node in tree.body
            if isinstance(node, ast.FunctionDef)
            and node.name == "generate_tree_in_grassland_layer"
        )
        dec = task_func.decorator_list[0]
        name_kw = next(kw for kw in dec.keywords if kw.arg == "name")
        self.assertEqual(
            ast.literal_eval(name_kw.value),
            "computing.tree_in_grassland.tree_in_grassland.generate_tree_in_grassland_layer",
        )

    def test_pan_india_url_and_api_wiring_and_boundary_preflight_rule(self):
        urls_src = (REPO_ROOT / "computing" / "urls.py").read_text(encoding="utf-8")
        self.assertIn('"pan-india/tree_in_grassland/"', urls_src)
        self.assertIn("api.generate_pan_india_tree_in_grassland_api", urls_src)

        api_src = (REPO_ROOT / "computing" / "api.py").read_text(encoding="utf-8")
        api_tree = ast.parse(api_src)
        pan_api_node = next(
            node
            for node in api_tree.body
            if isinstance(node, ast.FunctionDef)
            and node.name == "generate_pan_india_tree_in_grassland_api"
        )
        pan_api_body = ast.get_source_segment(api_src, pan_api_node)
        self.assertIn("plan_pan_india_run(", pan_api_body)
        self.assertNotIn("gee_parity", pan_api_body)

        not_tehsil_scoped = {"et_download", "generate_ltp_stp", "generate_ltp_stp_change"}
        unguarded = []
        for node in api_tree.body:
            if not isinstance(node, ast.FunctionDef) or node.name.startswith("_"):
                continue
            body = ast.get_source_segment(api_src, node)
            local_capable = (
                "_get_compute_mode(" in body
                or 'request.data.get("compute")' in body
                or "_generate_tehsil_hydrology(" in body
                or "_local.apply_async(" in body
                or "_local_task.apply_async(" in body
            )
            decorators = [ast.unparse(d) for d in node.decorator_list]
            guarded = any("require_local_tehsil_boundaries" in d for d in decorators)
            if local_capable and not guarded and node.name not in not_tehsil_scoped:
                unguarded.append(node.name)
        self.assertNotIn("generate_pan_india_tree_in_grassland_api", unguarded)
        self.assertNotIn("generate_tree_in_grassland", unguarded)

    def test_local_tasks_decoupled_from_drought_and_tehsil_clipper_reads_year_metadata(
        self,
    ):
        local_tasks_src = (
            REPO_ROOT / "computing" / "tree_in_grassland" / "local" / "tasks.py"
        ).read_text(encoding="utf-8")
        local_tasks_tree = ast.parse(local_tasks_src)
        imported_modules = {
            node.module
            for node in ast.walk(local_tasks_tree)
            if isinstance(node, ast.ImportFrom) and node.module
        }
        self.assertFalse(
            any("drought" in mod for mod in imported_modules),
            f"Unexpected drought coupling in local/tasks.py: {imported_modules}",
        )

        clipper_src = (
            REPO_ROOT
            / "computing"
            / "tree_in_grassland"
            / "tree_in_grassland_local_compute.py"
        ).read_text(encoding="utf-8")
        self.assertIn("read_pan_india_metadata", clipper_src)
        self.assertIn("_build_layer_misc(tree_in_grassland_path)", clipper_src)

        clipper_tree = ast.parse(clipper_src)
        helper_node = next(
            node
            for node in clipper_tree.body
            if isinstance(node, ast.FunctionDef) and node.name == "_build_layer_misc"
        )
        ns = {"read_pan_india_metadata": read_pan_india_metadata}
        exec(
            compile(
                ast.Module(body=[helper_node], type_ignores=[]),
                filename="<_build_layer_misc>",
                mode="exec",
            ),
            ns,
        )
        build_layer_misc = ns["_build_layer_misc"]

        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            gpkg_path = tmp / "sample.gpkg"
            gdf = gpd.GeoDataFrame(
                {"uid": ["u1"], "area_in_ha": [10.0]},
                geometry=[box(77.0, 20.0, 77.01, 20.01)],
                crs="EPSG:4326",
            )
            gdf.to_file(gpkg_path, driver="GPKG", layer="tree_in_grassland")
            conn = sqlite3.connect(gpkg_path)
            try:
                conn.execute(
                    "UPDATE gpkg_contents SET description = ? WHERE table_name = ?",
                    ('{"start_year": "2017", "end_year": "2024"}', "tree_in_grassland"),
                )
                conn.commit()
            finally:
                conn.close()

            self.assertEqual(
                build_layer_misc(gpkg_path),
                {"is_generated_locally": True, "start_year": 2017, "end_year": 2024},
            )
            geojson_path = tmp / "legacy.geojson"
            gdf.to_file(geojson_path, driver="GeoJSON")
            self.assertEqual(
                build_layer_misc(geojson_path),
                {"is_generated_locally": True},
            )


if __name__ == "__main__":
    unittest.main()
