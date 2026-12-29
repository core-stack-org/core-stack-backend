import tempfile
from datetime import date
from pathlib import Path
from unittest.mock import MagicMock, patch

import geopandas as gpd
import numpy as np
import rasterio
from django.test import SimpleTestCase
from rasterio.transform import from_bounds
from rest_framework.test import APIRequestFactory, force_authenticate
from shapely.geometry import box

from computing import api
from computing.fortnightly_water.common import run_fortnightly_water_pipeline
from computing.fortnightly_water.water import (
    DATASET_NAME,
    FORTNIGHT_EPOCH,
    GEOSERVER_WORKSPACE,
    NODATA,
    _latest_lulc_years,
    _resolve_time_window,
    _resolve_yearly_windows,
    generate_fortnightly_water,
    label,
    slots,
    where_layer,
    year_fortnight_window,
)
from utilities.constants import PAN_INDIA_LULC_V4_DATASET
from computing.fortnightly_water.water_vector_local import (
    band_name_to_column,
    merge_existing_fortnight_columns,
    stamp_band_descriptions,
    vectorise_fortnightly_water,
    vectorize_fortnightly_water_on_polygons,
)
from computing.layer_dependency.layer_generation_in_order import (
    GEE_TASK_REGISTRY,
    LOCAL_TASK_REGISTRY,
)
from computing.local_compute_helper import compute_pixel_area_grid
from utilities.gee_utils import (
    download_raster_from_gcs,
    gcs_raster_exists,
)


def _post(view, data):
    request = APIRequestFactory().post("/", data)
    force_authenticate(request, user=MagicMock(is_authenticated=True))
    return view(request)


class FortnightlyWaterTests(SimpleTestCase):
    def test_continuous_fortnights_from_2017_match_ndvi_timeseries(self):
        all_slots = []
        for yr in range(2017, 2026):
            ws, we, stop = year_fortnight_window(yr)
            self.assertEqual((stop - ws).days, 364)
            yr_slots = slots(ws, we)
            self.assertEqual(len(yr_slots), 26)
            for s, e, _ in yr_slots:
                self.assertEqual((e - s).days, 14)
                self.assertEqual((s - FORTNIGHT_EPOCH).days % 14, 0)
            all_slots.extend(yr_slots)

        self.assertEqual(all_slots[0][0], date(2017, 7, 1))
        for (_, prev_end, _), (next_start, _, _) in zip(all_slots, all_slots[1:]):
            self.assertEqual(prev_end, next_start)

        self.assertEqual(
            year_fortnight_window(2018),
            (date(2018, 6, 30), date(2019, 6, 28), date(2019, 6, 29)),
        )
        self.assertEqual(
            year_fortnight_window(2023),
            (date(2023, 6, 24), date(2024, 6, 21), date(2024, 6, 22)),
        )

    def test_resolve_yearly_windows_from_years_and_dates(self):
        windows = _resolve_yearly_windows(start_year=2023, end_year=2024)
        self.assertEqual(
            windows,
            [
                (2023, "2023-06-24", "2024-06-21", "2024-06-22"),
                (2024, "2024-06-22", "2025-06-20", "2025-06-21"),
            ],
        )
        self.assertEqual(
            _resolve_time_window(start_date="2017-07-01", end_date="2019-06-30"),
            ("2017-07-01", "2019-06-28", 2017, 2018),
        )
        with self.assertRaises(ValueError):
            _resolve_yearly_windows(start_year=2016, end_year=2018)
        with self.assertRaises(ValueError):
            _resolve_yearly_windows(start_date="2024-05-31", end_date="2023-06-01")

    def test_latest_lulc_years_uses_end_year_reference(self):
        existing = {2020, 2021, 2022, 2023, 2024}
        with patch(
            "computing.fortnightly_water.water.is_gee_asset_exists",
            side_effect=lambda path: any(f"_{y}_{y + 1}" in path for y in existing),
        ):
            self.assertEqual(
                _latest_lulc_years(end_year=2023, n=3), [2021, 2022, 2023]
            )
            self.assertEqual(
                _latest_lulc_years(end_year=2025, n=3), [2022, 2023, 2024]
            )
        with self.assertRaises(ValueError):
            _latest_lulc_years(end_year=None, n=3)

    def test_where_layer_uses_pan_india_lulc_v4_assets(self):
        mock_ee = MagicMock()
        existing = {2019, 2020, 2021, 2022, 2023}
        with patch(
            "computing.fortnightly_water.water.is_gee_asset_exists",
            side_effect=lambda path: any(
                path == f"{PAN_INDIA_LULC_V4_DATASET}{y}_{y + 1}" for y in existing
            ),
        ):
            where_layer(mock_ee, "2023-06-24", "2024-06-21", layer="indiasat")

        loaded_images = [
            c.args[0]
            for c in mock_ee.Image.call_args_list
            if c.args and str(c.args[0]).startswith("projects/")
        ]
        self.assertEqual(
            loaded_images,
            [f"{PAN_INDIA_LULC_V4_DATASET}{y}_{y + 1}" for y in sorted(existing)],
        )
        self.assertTrue(all("lulc_v3" not in p for p in loaded_images))

    def test_registered_in_gee_and_local_task_registries(self):
        self.assertIs(
            GEE_TASK_REGISTRY["generate_fortnightly_water"],
            run_fortnightly_water_pipeline,
        )
        self.assertIs(
            GEE_TASK_REGISTRY["fortnightly_water"], run_fortnightly_water_pipeline
        )
        self.assertIs(
            LOCAL_TASK_REGISTRY["generate_fortnightly_water"],
            run_fortnightly_water_pipeline,
        )
        self.assertIs(
            LOCAL_TASK_REGISTRY["fortnightly_water"], run_fortnightly_water_pipeline
        )

    def test_band_name_to_column_mapping(self):
        self.assertEqual(
            band_name_to_column("f_20230624_20230707"), "2023-06-24"
        )
        self.assertEqual(band_name_to_column("2023-06-24"), "2023-06-24")
        self.assertEqual(
            band_name_to_column("water_weeks", year=2023), "water_weeks_2023"
        )

    def test_vectorize_fortnightly_water_on_polygons_computes_wet_area_ha(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            # 10x10 projected grid in EPSG:6933 where each pixel is exactly 100 m x 100 m = 1.0 ha
            transform = from_bounds(0.0, 0.0, 1000.0, 1000.0, 10, 10)
            ws, we, _ = year_fortnight_window(2023)
            band_names = [label(s, e) for s, e, _ in slots(ws, we)]

            data = np.full((26, 10, 10), NODATA, dtype=np.uint8)
            # Polygon 0 covers top-left 2x3 pixels (6 pixels = 6.0 ha):
            # Band 0 -> 4 wet pixels (4.0 ha), 2 dry pixels; Band 1 -> 6 wet pixels (6.0 ha); Band 2 -> all dry (0.0 ha)
            data[0, 0:2, 0:3] = np.array([[1, 1, 0], [1, 1, 0]], dtype=np.uint8)
            data[1, 0:2, 0:3] = 1
            data[2, 0:2, 0:3] = 0

            tif_path = tmp_dir / "fortnightly_water_test_2023_2024.tif"
            with rasterio.open(
                tif_path,
                "w",
                driver="GTiff",
                height=10,
                width=10,
                count=26,
                dtype="uint8",
                crs="EPSG:6933",
                transform=transform,
                nodata=NODATA,
            ) as dst:
                dst.write(data)
            stamp_band_descriptions(tif_path, band_names)

            swb_gdf = gpd.GeoDataFrame(
                {
                    "UID": ["wb_1", "wb_2"],
                    "area_ored": [6.0, 4.0],
                    "geometry": [
                        box(0.0, 800.0, 300.0, 1000.0),  # rows 0..2, cols 0..3
                        box(500.0, 0.0, 700.0, 200.0),  # all NODATA -> 0.0 ha
                    ],
                },
                crs="EPSG:6933",
            )

            pixel_ha = (
                compute_pixel_area_grid(transform, 10, 10, rasterio.crs.CRS.from_epsg(6933))[0, 0]
                * 0.0001
            )
            self.assertAlmostEqual(pixel_ha, 1.0, places=6)

            result = vectorize_fortnightly_water_on_polygons(
                swb_gdf=swb_gdf,
                yearly_rasters=[(tif_path, None, None)],
            )
            first_col = band_name_to_column(band_names[0])
            second_col = band_name_to_column(band_names[1])
            third_col = band_name_to_column(band_names[2])

            self.assertEqual(first_col, "2023-06-24")
            self.assertAlmostEqual(result.loc[0, first_col], 4.0, places=4)
            self.assertAlmostEqual(result.loc[0, second_col], 6.0, places=4)
            self.assertAlmostEqual(result.loc[0, third_col], 0.0, places=4)
            self.assertAlmostEqual(result.loc[1, first_col], 0.0, places=4)

            # Verify incremental carry-forward of older fortnight columns by UID
            existing_path = tmp_dir / "existing.gpkg"
            older_gdf = gpd.GeoDataFrame(
                {
                    "UID": ["wb_2", "wb_1"],
                    "2022-06-25": [1.25, 3.5],
                    "geometry": [
                        box(500.0, 0.0, 700.0, 200.0),
                        box(0.0, 800.0, 300.0, 1000.0),
                    ],
                },
                crs="EPSG:6933",
            )
            older_gdf.to_file(existing_path, driver="GPKG", layer="existing")
            merged = merge_existing_fortnight_columns(result, existing_path)
            self.assertIn("2022-06-25", merged.columns)
            self.assertAlmostEqual(merged.loc[0, "2022-06-25"], 3.5, places=4)
            self.assertAlmostEqual(merged.loc[1, "2022-06-25"], 1.25, places=4)
            date_cols = [c for c in merged.columns if c.startswith("202")]
            self.assertEqual(date_cols, sorted(date_cols))

    def test_validation_rejects_missing_tehsil_and_roi(self):
        with self.assertRaises(ValueError):
            generate_fortnightly_water(
                state="west bengal",
                district=None,
                block=None,
                start_year=2023,
                end_year=2023,
            )

    @patch("computing.fortnightly_water.water.stamp_band_descriptions")
    @patch("computing.fortnightly_water.water.download_raster_from_gcs")
    @patch("computing.fortnightly_water.water.check_task_status")
    @patch(
        "computing.fortnightly_water.water.sync_raster_to_gcs",
        return_value="gcs-roi-2023",
    )
    @patch("computing.fortnightly_water.water.gcs_raster_exists", return_value=False)
    @patch("computing.fortnightly_water.water.lulc_water_mask")
    @patch("computing.fortnightly_water.water.water")
    @patch("computing.fortnightly_water.water.ee_initialize")
    @patch("computing.fortnightly_water.water.ee")
    def test_custom_roi_generates_rasters_with_water_mask_false_by_default(
        self,
        mock_ee,
        mock_ee_init,
        mock_water,
        mock_lulc_mask,
        _mock_gcs_exists,
        mock_sync_gcs,
        mock_check_status,
        mock_download_gcs,
        mock_stamp_bands,
    ):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            mock_water.return_value = MagicMock(name="roi_water_stack")

            result = generate_fortnightly_water(
                bbox=[88.0, 26.0, 88.2, 26.2],
                asset_suffix="test_subbasin",
                output_dir=tmp_dir,
                start_year=2023,
                end_year=2023,
                gee_account_id=7,
            )

            expected_tif = str(
                tmp_dir / "fortnightly_water_test_subbasin_2023_2024.tif"
            )
            self.assertEqual(result, [expected_tif])
            mock_ee_init.assert_called_once_with(7)
            mock_lulc_mask.assert_not_called()
            self.assertIsNone(mock_water.call_args.kwargs["water_mask"])
            mock_sync_gcs.assert_called_once()
            self.assertEqual(
                mock_sync_gcs.call_args.args[2],
                "fortnightly_water_test_subbasin_2023_2024",
            )
            mock_check_status.assert_called_once_with(["gcs-roi-2023"])
            mock_download_gcs.assert_called_once()
            mock_stamp_bands.assert_called_once()

    @patch("computing.fortnightly_water.water.stamp_band_descriptions")
    @patch("computing.fortnightly_water.water.download_raster_from_gcs")
    @patch("computing.fortnightly_water.water.check_task_status")
    @patch(
        "computing.fortnightly_water.water.sync_raster_to_gcs",
        side_effect=["gcs-task-2023", "gcs-task-2024"],
    )
    @patch("computing.fortnightly_water.water.gcs_raster_exists", return_value=False)
    @patch("computing.fortnightly_water.water._resolve_tehsil_gee_region")
    @patch("computing.fortnightly_water.water.lulc_water_mask")
    @patch("computing.fortnightly_water.water.water")
    @patch("computing.fortnightly_water.water.ee_initialize")
    @patch("computing.fortnightly_water.water.ee")
    def test_step1_tehsil_raster_pipeline_succeeds_without_swb_polygons(
        self,
        _mock_ee,
        mock_ee_init,
        mock_water,
        mock_lulc_mask,
        mock_resolve_region,
        _mock_gcs_exists,
        mock_sync_gcs,
        mock_check_status,
        mock_download_gcs,
        mock_stamp_bands,
    ):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            mock_resolve_region.return_value = MagicMock(name="region_geom")
            mock_lulc_mask.return_value = (MagicMock(name="mask"), [2022, 2023, 2024])
            mock_water.return_value = MagicMock(name="water_stack")

            with patch(
                "computing.fortnightly_water.water.LOCAL_FORTNIGHTLY_WATER_OUTPUT",
                tmp_dir,
            ):
                paths = generate_fortnightly_water(
                    state="Jharkhand",
                    district="Dumka",
                    block="Masalia",
                    start_year=2023,
                    end_year=2024,
                    layer="both",
                    use_lulc_water_mask=True,
                    gee_account_id=7,
                )

            expected_raster_names = [
                "fortnightly_water_dumka_masalia_lulc_mask_both_2023_2024",
                "fortnightly_water_dumka_masalia_lulc_mask_both_2024_2025",
            ]
            self.assertEqual(len(paths), 2)
            self.assertTrue(paths[0].endswith(f"{expected_raster_names[0]}.tif"))
            self.assertTrue(paths[1].endswith(f"{expected_raster_names[1]}.tif"))
            mock_ee_init.assert_called_once_with(7)
            mock_lulc_mask.assert_called_once()
            self.assertEqual(mock_lulc_mask.call_args.kwargs["end_year"], 2024)
            self.assertEqual(mock_water.call_count, 2)
            self.assertEqual(
                [c.args[2] for c in mock_sync_gcs.call_args_list],
                expected_raster_names,
            )
            mock_check_status.assert_called_once_with(
                ["gcs-task-2023", "gcs-task-2024"]
            )
            self.assertEqual(mock_download_gcs.call_count, 2)
            self.assertEqual(mock_stamp_bands.call_count, 2)

    @patch(
        "computing.fortnightly_water.water_vector_local.queue_local_vector_for_geoserver",
        return_value={"status_code": 202, "queued": True},
    )
    @patch(
        "computing.fortnightly_water.water_vector_local.save_layer_info_to_db",
        return_value=99,
    )
    @patch("computing.fortnightly_water.water_vector_local._ensure_vector_dataset")
    @patch("computing.fortnightly_water.water_vector_local.write_vector_output")
    @patch(
        "computing.fortnightly_water.water_vector_local.vectorize_fortnightly_water_on_polygons"
    )
    @patch("computing.fortnightly_water.water_vector_local.load_tehsil_swb_polygons")
    def test_step2_vectorise_fortnightly_water_discovers_local_rasters_and_publishes(
        self,
        mock_load_swb,
        mock_vectorize,
        mock_write_vector,
        mock_ensure_ds,
        mock_save_db,
        mock_queue_geoserver,
    ):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            raster_dir = tmp_dir / "jharkhand" / "dumka" / "masalia"
            raster_dir.mkdir(parents=True, exist_ok=True)
            tif_2023 = raster_dir / "fortnightly_water_dumka_masalia_2023_2024.tif"
            tif_2024 = raster_dir / "fortnightly_water_dumka_masalia_2024_2025.tif"
            tif_2023.write_bytes(b"tif23")
            tif_2024.write_bytes(b"tif24")

            fake_swb = gpd.GeoDataFrame(
                {"UID": ["wb_1"], "geometry": [box(87.0, 24.0, 87.01, 24.01)]},
                crs="EPSG:4326",
            )
            fake_swb_path = tmp_dir / "surface_waterbodies_dumka_masalia.gpkg"
            mock_load_swb.return_value = (fake_swb, fake_swb_path)
            mock_vectorize.return_value = fake_swb
            out_gpkg = str(raster_dir / "fortnightly_water_dumka_masalia.gpkg")
            mock_write_vector.return_value = out_gpkg

            with patch(
                "computing.fortnightly_water.water_vector_local.LOCAL_FORTNIGHTLY_WATER_OUTPUT",
                tmp_dir,
            ):
                ok = vectorise_fortnightly_water(
                    state="Jharkhand",
                    district="Dumka",
                    block="Masalia",
                )

            self.assertTrue(ok)
            mock_vectorize.assert_called_once()
            passed_rasters = [
                p for p, _, _ in mock_vectorize.call_args.kwargs["yearly_rasters"]
            ]
            self.assertEqual(passed_rasters, [tif_2023, tif_2024])
            mock_ensure_ds.assert_called_once_with(DATASET_NAME, GEOSERVER_WORKSPACE)
            mock_save_db.assert_called_once()
            self.assertEqual(
                mock_save_db.call_args.kwargs["layer_name"],
                "fortnightly_water_dumka_masalia",
            )
            mock_queue_geoserver.assert_called_once_with(
                path=str(raster_dir / "fortnightly_water_dumka_masalia"),
                layer_name="fortnightly_water_dumka_masalia",
                workspace=GEOSERVER_WORKSPACE,
                file_type="gpkg",
                layer_id=99,
            )

    def test_cached_local_rasters_skip_gee_and_gcs_completely(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            raster_dir = tmp_dir / "west_bengal" / "jalpaiguri" / "mal"
            raster_dir.mkdir(parents=True, exist_ok=True)
            cached_tif = (
                raster_dir / "fortnightly_water_jalpaiguri_mal_2023_2024.tif"
            )
            cached_tif.write_bytes(b"cached")

            with (
                patch(
                    "computing.fortnightly_water.water.LOCAL_FORTNIGHTLY_WATER_OUTPUT",
                    tmp_dir,
                ),
                patch("computing.fortnightly_water.water.ee_initialize") as mock_ee_init,
            ):
                result = generate_fortnightly_water(
                    state="West Bengal",
                    district="Jalpaiguri",
                    block="Mal",
                    start_year=2023,
                    end_year=2023,
                )
                self.assertEqual(result, [str(cached_tif)])
                mock_ee_init.assert_not_called()

    def test_new_gee_utils_gcs_helpers(self):
        fake_bucket = MagicMock()
        exact_blob = MagicMock()
        exact_blob.name = "nrm_raster/test_layer.tif"
        exact_blob.exists.return_value = True
        fake_bucket.blob.return_value = exact_blob

        with patch("utilities.gee_utils.gcs_config", return_value=fake_bucket) as mock_cfg:
            self.assertTrue(gcs_raster_exists("test_layer", gee_account_id=7))
            mock_cfg.assert_called_once_with(7)

            with tempfile.TemporaryDirectory() as tmp:
                dest = Path(tmp) / "downloaded.tif"
                exact_blob.download_to_filename.side_effect = lambda p: Path(p).write_bytes(
                    b"tif-bytes"
                )
                out = download_raster_from_gcs("test_layer", str(dest))
                self.assertEqual(Path(out), dest)
                self.assertEqual(dest.read_bytes(), b"tif-bytes")

    @patch(
        "computing.fortnightly_water.common.vectorise_fortnightly_water",
        return_value=True,
    )
    @patch(
        "computing.fortnightly_water.common.generate_fortnightly_water",
        return_value=["/tmp/fw_2023_2024.tif", "/tmp/fw_2024_2025.tif"],
    )
    def test_common_pipeline_runs_gee_download_then_vectorization(
        self, mock_step1, mock_step2
    ):
        ok = run_fortnightly_water_pipeline(
            state="Jharkhand",
            district="Dumka",
            block="Masalia",
            start_year=2023,
            end_year=2024,
            gee_account_id=7,
        )
        self.assertTrue(ok)
        mock_step1.assert_called_once()
        mock_step2.assert_called_once()
        self.assertEqual(
            mock_step2.call_args.kwargs["raster_paths"],
            ["/tmp/fw_2023_2024.tif", "/tmp/fw_2024_2025.tif"],
        )

        # Custom ROI without swb_vector_path returns downloaded rasters without calling vectorization
        mock_step1.reset_mock()
        mock_step2.reset_mock()
        roi_out = run_fortnightly_water_pipeline(
            bbox=[88.0, 26.0, 88.2, 26.2],
            asset_suffix="custom_roi",
            start_year=2023,
            end_year=2023,
            gee_account_id=7,
        )
        self.assertEqual(
            roi_out, ["/tmp/fw_2023_2024.tif", "/tmp/fw_2024_2025.tif"]
        )
        mock_step1.assert_called_once()
        mock_step2.assert_not_called()

    def test_api_dispatches_common_pipeline_for_local_and_gee_compute(self):
        with patch(
            "computing.api.run_fortnightly_water_pipeline.apply_async"
        ) as mock_async:
            response = _post(
                api.fortnightly_water,
                {
                    "state": "West Bengal",
                    "district": "Jalpaiguri",
                    "block": "Mal",
                    "start_year": "2023",
                    "end_year": "2024",
                    "layer": "both",
                    "compute": "local",
                    "weeks_only": "false",
                    "built_up_rule": "true",
                    "overwrite": "1",
                    "gee_account_id": "7",
                },
            )
            self.assertEqual(response.status_code, 200)
            kwargs = mock_async.call_args.kwargs["kwargs"]
            self.assertEqual(kwargs["state"], "west bengal")
            self.assertEqual(kwargs["district"], "jalpaiguri")
            self.assertEqual(kwargs["block"], "mal")
            self.assertEqual(kwargs["layer"], "both")
            self.assertIs(kwargs["weeks_only"], False)
            self.assertIs(kwargs["built_up_rule"], True)
            self.assertIs(kwargs["use_lulc_water_mask"], False)
            self.assertIs(kwargs["overwrite"], True)

            roi_res = _post(
                api.fortnightly_water,
                {
                    "roi": "projects/ee-test/assets/custom_roi",
                    "asset_suffix": "custom_roi",
                    "start_year": "2023",
                    "end_year": "2023",
                },
            )
            self.assertEqual(roi_res.status_code, 200)
            roi_kwargs = mock_async.call_args.kwargs["kwargs"]
            self.assertEqual(roi_kwargs["roi"], "projects/ee-test/assets/custom_roi")
            self.assertEqual(roi_kwargs["asset_suffix"], "custom_roi")
            self.assertIs(roi_kwargs["use_lulc_water_mask"], False)

    def test_api_rejects_invalid_compute_and_missing_dates(self):
        res_invalid = _post(
            api.fortnightly_water,
            {
                "state": "s",
                "district": "d",
                "block": "b",
                "start_year": "2023",
                "compute": "invalid_mode",
            },
        )
        self.assertEqual(res_invalid.status_code, 400)

        res_no_dates = _post(
            api.fortnightly_water,
            {"state": "s", "district": "d", "block": "b"},
        )
        self.assertEqual(res_no_dates.status_code, 400)
