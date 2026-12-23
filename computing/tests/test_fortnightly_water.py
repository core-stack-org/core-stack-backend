from datetime import date, timedelta
from unittest.mock import MagicMock, patch

from django.test import SimpleTestCase
from rest_framework.test import APIRequestFactory, force_authenticate

from computing import api
from computing.fortnightly_water.water import (
    DATASET_NAME,
    FORTNIGHT_EPOCH,
    GEOSERVER_STYLE,
    GEOSERVER_WORKSPACE,
    _latest_lulc_years,
    _resolve_time_window,
    _resolve_yearly_windows,
    generate_fortnightly_water,
    slots,
    year_fortnight_window,
)
from computing.layer_dependency.layer_generation_in_order import GEE_TASK_REGISTRY


def _post(view, data):
    request = APIRequestFactory().post("/", data)
    force_authenticate(request, user=MagicMock(is_authenticated=True))
    return view(request)


class FortnightlyWaterTests(SimpleTestCase):
    def test_continuous_fortnights_from_2017_match_ndvi_timeseries(self):
        # 2017..2025 must form an unbroken, gapless chain of 26 x 14-day slots per year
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

        # Spot-check drift boundaries matching ndvi_time_series (+364 days/year)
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
        side_effect=["gcs-task-1", "gcs-task-2"],
    )
    @patch("computing.fortnightly_water.water.gcs_file_exists", return_value=False)
    @patch(
        "computing.fortnightly_water.water.save_layer_info_to_db",
        side_effect=[41, 42],
    )
    @patch("computing.fortnightly_water.water._ensure_dataset")
    @patch("computing.fortnightly_water.water.make_asset_public")
    @patch("computing.fortnightly_water.water.check_task_status")
    @patch(
        "computing.fortnightly_water.water.export_raster_asset_to_gee",
        side_effect=["gee-task-1", "gee-task-2"],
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
    def test_tehsil_pipeline_exports_separate_yearly_rasters(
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
        mock_lulc_mask.return_value = (fake_mask, [2022, 2023, 2024])
        fake_img = MagicMock()
        fake_img.set.return_value = fake_img
        mock_water.return_value = fake_img

        result = generate_fortnightly_water(
            state="West Bengal",
            district="Jalpaiguri",
            block="Mal",
            start_year=2023,
            end_year=2024,
            layer="both",
            gee_account_id=7,
        )

        self.assertTrue(result)
        mock_ee_init.assert_called_once_with(7)
        mock_lulc_mask.assert_called_once()
        self.assertEqual(mock_lulc_mask.call_args.kwargs["end_year"], 2024)
        self.assertEqual(mock_water.call_count, 2)

        expected_names = [
            "fortnightly_water_jalpaiguri_mal_lulc_mask_both_2023_2024",
            "fortnightly_water_jalpaiguri_mal_lulc_mask_both_2024_2025",
        ]
        exported_assets = [
            c.kwargs["asset_id"] for c in mock_export.call_args_list
        ]
        self.assertEqual(
            exported_assets,
            [
                f"projects/ee-test/assets/apps/mws/west_bengal/jalpaiguri/mal/{n}"
                for n in expected_names
            ],
        )
        mock_check_status.assert_any_call(["gee-task-1", "gee-task-2"])
        mock_check_status.assert_any_call(["gcs-task-1", "gcs-task-2"])
        self.assertEqual(mock_make_public.call_count, 2)
        self.assertEqual(mock_save_db.call_count, 2)
        self.assertEqual(mock_save_db.call_args_list[0].kwargs["dataset_name"], DATASET_NAME)
        self.assertEqual(mock_save_db.call_args_list[0].kwargs["misc"]["start_date"], "2023-06-24")
        self.assertEqual(mock_save_db.call_args_list[1].kwargs["misc"]["start_date"], "2024-06-22")
        self.assertEqual(mock_sync_gcs.call_count, 2)
        self.assertEqual(mock_sync_geoserver.call_count, 2)
        mock_sync_geoserver.assert_any_call(
            GEOSERVER_WORKSPACE,
            expected_names[0],
            expected_names[0],
            style_name=GEOSERVER_STYLE,
        )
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
                    "end_year": "2024",
                    "layer": "both",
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
            self.assertIs(kwargs["use_lulc_water_mask"], True)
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
