from unittest.mock import MagicMock, patch

from django.test import SimpleTestCase
from rest_framework.test import APIRequestFactory, force_authenticate

from computing import api
from computing.fortnightly_water.water import (
    DATASET_NAME,
    GEOSERVER_STYLE,
    GEOSERVER_WORKSPACE,
    _latest_lulc_years,
    _resolve_time_window,
    _split_time_windows,
    generate_fortnightly_water,
)
from computing.layer_dependency.layer_generation_in_order import GEE_TASK_REGISTRY


def _post(view, data):
    request = APIRequestFactory().post("/", data)
    force_authenticate(request, user=MagicMock(is_authenticated=True))
    return view(request)


class FortnightlyWaterTests(SimpleTestCase):
    def test_resolve_time_window_from_years_and_dates(self):
        self.assertEqual(
            _resolve_time_window(start_year=2023, end_year=2023),
            ("2023-07-01", "2024-06-30", 2023, 2023),
        )
        self.assertEqual(
            _resolve_time_window(start_date="2023-06-01", end_date="2024-05-31"),
            ("2023-06-01", "2024-05-31", 2022, 2023),
        )
        with self.assertRaises(ValueError):
            _resolve_time_window(start_date="2024-05-31", end_date="2023-06-01")

    def test_split_time_windows_yearly_and_single(self):
        wins, sy, ey = _split_time_windows(start_year=2022, end_year=2024, per_year=True)
        self.assertEqual((sy, ey), (2022, 2024))
        self.assertEqual(
            wins,
            [
                ("2022-07-01", "2023-06-30", 2022, 2022),
                ("2023-07-01", "2024-06-30", 2023, 2023),
                ("2024-07-01", "2025-06-30", 2024, 2024),
            ],
        )

        # Explicit multi-year dates split cleanly and absorb short trailing June remainder
        wins_dates, _, ey_dates = _split_time_windows(
            start_date="2017-06-01", end_date="2026-06-30", per_year=True
        )
        self.assertEqual(ey_dates, 2025)
        self.assertEqual(len(wins_dates), 9)
        self.assertEqual(wins_dates[0][:2], ("2017-06-01", "2018-05-31"))
        self.assertEqual(wins_dates[-1][:2], ("2025-06-01", "2026-06-30"))

        # per_year=False keeps a single combined window
        wins_combined, _, _ = _split_time_windows(
            start_year=2022, end_year=2024, per_year=False
        )
        self.assertEqual(wins_combined, [("2022-07-01", "2025-06-30", 2022, 2024)])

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

    def test_registered_in_gee_task_registry(self):
        self.assertIs(
            GEE_TASK_REGISTRY["generate_fortnightly_water"], generate_fortnightly_water
        )
        self.assertIs(
            GEE_TASK_REGISTRY["fortnightly_water"], generate_fortnightly_water
        )

    @patch("computing.fortnightly_water.water.update_layer_sync_status")
    @patch(
        "computing.fortnightly_water.water.sync_raster_gcs_to_geoserver",
        return_value="File response: 201",
    )
    @patch(
        "computing.fortnightly_water.water.sync_raster_to_gcs",
        return_value="gcs-task-1",
    )
    @patch("computing.fortnightly_water.water.gcs_file_exists", return_value=False)
    @patch("computing.fortnightly_water.water.save_layer_info_to_db", return_value=42)
    @patch("computing.fortnightly_water.water._ensure_dataset")
    @patch("computing.fortnightly_water.water.make_asset_public")
    @patch("computing.fortnightly_water.water.check_task_status")
    @patch(
        "computing.fortnightly_water.water.export_raster_asset_to_gee",
        return_value="gee-task-1",
    )
    @patch(
        "computing.fortnightly_water.water.is_gee_asset_exists",
        side_effect=[False, True],
    )
    @patch(
        "computing.fortnightly_water.water.get_gee_dir_path",
        return_value="projects/ee-test/assets/apps/mws/west_bengal/jalpaiguri/mal/",
    )
    @patch("computing.fortnightly_water.water.lulc_water_mask")
    @patch("computing.fortnightly_water.water.water")
    @patch("computing.fortnightly_water.water.ee_initialize")
    @patch("computing.fortnightly_water.water.ee")
    def test_tehsil_pipeline_exports_and_syncs_with_lulc_mask(
        self,
        mock_ee,
        mock_ee_init,
        mock_water,
        mock_lulc_mask,
        _mock_dir_path,
        _mock_exists,
        mock_export,
        mock_check_status,
        mock_make_public,
        _mock_ensure_ds,
        mock_save_db,
        _mock_gcs_exists,
        mock_sync_gcs,
        mock_sync_geoserver,
        mock_update_sync,
    ):
        fake_mask = MagicMock()
        mock_lulc_mask.return_value = (fake_mask, [2021, 2022, 2023])
        fake_img = MagicMock()
        fake_img.set.return_value = fake_img
        mock_water.return_value = fake_img

        result = generate_fortnightly_water(
            state="West Bengal",
            district="Jalpaiguri",
            block="Mal",
            start_year=2023,
            end_year=2023,
            layer="both",
            gee_account_id=7,
        )

        self.assertTrue(result)
        mock_ee_init.assert_called_once_with(7)
        mock_lulc_mask.assert_called_once()
        self.assertEqual(mock_lulc_mask.call_args.kwargs["end_year"], 2023)
        self.assertIs(mock_water.call_args.kwargs["water_mask"], fake_mask)
        expected_name = (
            "fortnightly_water_jalpaiguri_mal_lulc_mask_both_20230701_20240630"
        )
        expected_asset = (
            f"projects/ee-test/assets/apps/mws/west_bengal/jalpaiguri/mal/{expected_name}"
        )
        mock_export.assert_called_once()
        self.assertEqual(mock_export.call_args.kwargs["asset_id"], expected_asset)
        self.assertEqual(mock_check_status.call_count, 2)
        mock_make_public.assert_called_once_with(expected_asset)
        mock_save_db.assert_called_once()
        self.assertEqual(mock_save_db.call_args.kwargs["dataset_name"], DATASET_NAME)
        self.assertEqual(
            mock_save_db.call_args.kwargs["misc"]["lulc_mask_years"],
            ["2021_2022", "2022_2023", "2023_2024"],
        )
        mock_sync_gcs.assert_called_once()
        mock_sync_geoserver.assert_called_once_with(
            GEOSERVER_WORKSPACE,
            expected_name,
            expected_name,
            style_name=GEOSERVER_STYLE,
        )
        mock_update_sync.assert_called_once_with(layer_id=42, sync_to_geoserver=True)

    @patch("computing.fortnightly_water.water.update_layer_sync_status")
    @patch(
        "computing.fortnightly_water.water.sync_raster_gcs_to_geoserver",
        return_value="File response: 201",
    )
    @patch(
        "computing.fortnightly_water.water.sync_raster_to_gcs",
        side_effect=["gcs-1", "gcs-2"],
    )
    @patch("computing.fortnightly_water.water.gcs_file_exists", return_value=False)
    @patch(
        "computing.fortnightly_water.water.save_layer_info_to_db",
        side_effect=[101, 102],
    )
    @patch("computing.fortnightly_water.water._ensure_dataset")
    @patch("computing.fortnightly_water.water.make_asset_public")
    @patch("computing.fortnightly_water.water.check_task_status")
    @patch(
        "computing.fortnightly_water.water.export_raster_asset_to_gee",
        side_effect=["gee-1", "gee-2"],
    )
    @patch(
        "computing.fortnightly_water.water.is_gee_asset_exists",
        side_effect=[False, False, True, True],
    )
    @patch(
        "computing.fortnightly_water.water.get_gee_dir_path",
        return_value="projects/ee-test/assets/apps/mws/west_bengal/jalpaiguri/mal/",
    )
    @patch("computing.fortnightly_water.water.lulc_water_mask")
    @patch("computing.fortnightly_water.water.water")
    @patch("computing.fortnightly_water.water.ee_initialize")
    @patch("computing.fortnightly_water.water.ee")
    def test_multi_year_pipeline_batches_yearly_exports_in_parallel(
        self,
        mock_ee,
        _mock_ee_init,
        mock_water,
        mock_lulc_mask,
        _mock_dir_path,
        _mock_exists,
        mock_export,
        mock_check_status,
        _mock_make_public,
        _mock_ensure_ds,
        mock_save_db,
        _mock_gcs_exists,
        mock_sync_gcs,
        mock_sync_geoserver,
        mock_update_sync,
    ):
        fake_mask = MagicMock()
        mock_lulc_mask.return_value = (fake_mask, [2021, 2022, 2023])
        fake_img = MagicMock()
        fake_img.set.return_value = fake_img
        mock_water.return_value = fake_img

        result = generate_fortnightly_water(
            state="West Bengal",
            district="Jalpaiguri",
            block="Mal",
            start_year=2022,
            end_year=2023,
            gee_account_id=7,
        )

        self.assertTrue(result)
        # Mask built once anchored at overall end_year=2023
        mock_lulc_mask.assert_called_once()
        self.assertEqual(mock_lulc_mask.call_args.kwargs["end_year"], 2023)
        # 2 yearly exports batched together, waited once for GEE and once for GCS
        self.assertEqual(mock_export.call_count, 2)
        self.assertEqual(
            [c.args[0] for c in mock_check_status.call_args_list],
            [["gee-1", "gee-2"], ["gcs-1", "gcs-2"]],
        )
        self.assertEqual(mock_save_db.call_count, 2)
        self.assertEqual(mock_sync_gcs.call_count, 2)
        self.assertEqual(mock_sync_geoserver.call_count, 2)
        self.assertEqual(mock_update_sync.call_count, 2)

    def test_api_dispatches_task_and_parses_booleans(self):
        with patch(
            "computing.api.generate_fortnightly_water.apply_async"
        ) as mock_async:
            response = _post(
                api.fortnightly_water,
                {
                    "state": "West Bengal",
                    "district": "Jalpaiguri",
                    "block": "Mal",
                    "start_year": "2023",
                    "end_year": "2023",
                    "layer": "both",
                    "weeks_only": "false",
                    "built_up_rule": "true",
                    "per_year": "false",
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
            self.assertIs(kwargs["use_lulc_water_mask"], True)
            self.assertIs(kwargs["per_year"], False)
            self.assertIs(kwargs["overwrite"], True)

    def test_api_rejects_local_compute_and_missing_dates(self):
        res_local = _post(
            api.fortnightly_water,
            {
                "state": "s",
                "district": "d",
                "block": "b",
                "start_year": "2023",
                "compute": "local",
            },
        )
        self.assertEqual(res_local.status_code, 400)

        res_no_dates = _post(
            api.fortnightly_water,
            {"state": "s", "district": "d", "block": "b"},
        )
        self.assertEqual(res_no_dates.status_code, 400)
