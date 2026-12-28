from io import BytesIO

import pandas as pd
from django.test import SimpleTestCase

from stats_generator.mws_indicators import _has_sparse_sheet_entries
from stats_generator.utils import (
    create_excel_crop_inten,
    create_excel_for_agroecological,
    create_excel_for_canal,
    create_excel_for_factory_csr,
    create_excel_for_forest_fire,
    create_excel_for_green_credit,
    create_excel_for_lcw,
    create_excel_for_mining,
    create_excel_for_mws_intersect_swb,
    create_excel_for_river,
)


class CreateExcelCropIntensityTest(SimpleTestCase):
    def test_uses_named_croppable_area_with_gee_sum_fallback(self):
        data = {
            "features": [
                {
                    "properties": {
                        "uid": "local",
                        "total_cropable_area_ever_hydroyear_2017_2022": 125.5,
                    }
                },
                {"properties": {"uid": "gee", "sum": 750000}},
                {"properties": {"uid": "missing"}},
            ]
        }
        output = BytesIO()

        with pd.ExcelWriter(output, engine="openpyxl") as writer:
            create_excel_crop_inten(data, None, writer, 2022, 2022)

        output.seek(0)
        result = pd.read_excel(output, sheet_name="croppingIntensity_annual")
        areas_by_uid = result.set_index("UID")["sum_area_in_ha"].to_dict()

        self.assertEqual(
            areas_by_uid,
            {"gee": 75.0, "local": 125.5, "missing": 0.0},
        )


class CreateExcelForestFireAndMiningTest(SimpleTestCase):
    def test_forest_fire_fills_missing_with_zero_never_minus_9999(self):
        data = {
            "features": [
                {
                    "properties": {
                        "uid": "12_1",
                        "fire_count_per_year": None,
                        "fire_frp_max": None,
                        "fire_frp_mean": -9999,
                    }
                },
                {
                    "properties": {
                        "uid": "12_2",
                        "fire_count_per_year": 1.5,
                        "fire_frp_max": 22.345,
                        "fire_frp_mean": 11.1,
                    }
                },
            ]
        }
        output = BytesIO()
        with pd.ExcelWriter(output, engine="openpyxl") as writer:
            create_excel_for_forest_fire(data, writer)
        output.seek(0)
        df = pd.read_excel(output, sheet_name="forest_fire").set_index("UID")
        self.assertEqual(df.loc["12_1", "fire_count_per_year"], 0)
        self.assertEqual(df.loc["12_1", "fire_frp_max_in_MW"], 0)
        self.assertEqual(df.loc["12_1", "fire_frp_mean_in_MW"], 0)
        self.assertEqual(df.loc["12_2", "fire_count_per_year"], 1.5)
        self.assertEqual(df.loc["12_2", "fire_frp_max_in_MW"], 22.34)

    def test_forest_fire_and_mining_handle_empty_features_cleanly(self):
        output = BytesIO()
        with pd.ExcelWriter(output, engine="openpyxl") as writer:
            create_excel_for_forest_fire({"features": []}, writer)
            create_excel_for_mining({"features": []}, writer)
        output.seek(0)
        sheets = pd.read_excel(output, sheet_name=None)
        self.assertIn("forest_fire", sheets)
        self.assertIn("mining", sheets)
        self.assertTrue(sheets["forest_fire"].empty)
        self.assertTrue(sheets["mining"].empty)


class SparseSheetWritersAndIndicatorTests(SimpleTestCase):
    def test_sparse_writers_handle_empty_features_with_expected_headers(self):
        expected = {
            "factory_csr": (
                create_excel_for_factory_csr,
                ["UID", "Company_Name", "ADDRESS", "LOCATION T"],
            ),
            "lcw_conflict": (
                create_excel_for_lcw,
                ["UID", "title_of_conflict", "link_to_conflict"],
            ),
            "green_credit": (
                create_excel_for_green_credit,
                ["UID", "division", "land_info", "kml_url"],
            ),
            "agroecological": (
                create_excel_for_agroecological,
                [
                    "UID",
                    "organization_name",
                    "organization_type",
                    "created_at",
                    "contact_person",
                    "email",
                    "domains",
                ],
            ),
            "canal": (
                create_excel_for_canal,
                ["UID", "project_name", "canal_code", "canal_name"],
            ),
            "river": (
                create_excel_for_river,
                ["UID", "river_name"],
            ),
            "mws_intersect_swb": (
                create_excel_for_mws_intersect_swb,
                ["UID", "SWB_UID", "Waterbodies_name", "Latitude", "Longitude"],
            ),
        }

        output = BytesIO()
        with pd.ExcelWriter(output, engine="openpyxl") as writer:
            for writer_fn, _ in expected.values():
                writer_fn({"features": []}, writer)

        output.seek(0)
        sheets = pd.read_excel(output, sheet_name=None)
        for sheet_name, (_, cols) in expected.items():
            self.assertIn(sheet_name, sheets)
            self.assertTrue(sheets[sheet_name].empty, f"{sheet_name} should have 0 rows")
            self.assertEqual(list(sheets[sheet_name].columns), cols)

    def test_sparse_writers_tolerate_missing_optional_properties(self):
        output = BytesIO()
        with pd.ExcelWriter(output, engine="openpyxl") as writer:
            create_excel_for_factory_csr(
                {
                    "features": [
                        {"properties": {"uid": "2_1", "COMPANY NA": "Acme"}},
                        {"properties": {"uid": "1_1"}},
                    ]
                },
                writer,
            )
            create_excel_for_lcw(
                {"features": [{"properties": {"uid": "1_1", "Title of Conflict": "Dispute"}}]},
                writer,
            )
            create_excel_for_green_credit(
                {
                    "features": [
                        {
                            "properties": {
                                "uid": "1_1",
                                "division": "Goalpara Division",
                                "land_area": "84.00 ha",
                                "kml_url": "https://example.com/a.kml",
                            }
                        }
                    ]
                },
                writer,
            )

        output.seek(0)
        sheets = pd.read_excel(output, sheet_name=None)
        self.assertEqual(sheets["factory_csr"]["UID"].tolist(), ["1_1", "2_1"])
        self.assertEqual(sheets["factory_csr"].iloc[1]["Company_Name"], "Acme")
        self.assertEqual(sheets["lcw_conflict"].iloc[0]["title_of_conflict"], "Dispute")
        self.assertEqual(sheets["green_credit"].iloc[0]["land_info"], "84.00 ha")

    def test_has_sparse_sheet_entries_rejects_placeholder_nan_rows(self):
        self.assertFalse(_has_sparse_sheet_entries(-1, "1_1"))
        self.assertFalse(_has_sparse_sheet_entries(None, "1_1"))
        self.assertFalse(
            _has_sparse_sheet_entries(
                pd.DataFrame(columns=["UID", "Company_Name"]), "1_1"
            )
        )

        placeholder = pd.DataFrame(
            {
                "UID": ["1_1", "1_2"],
                "Company_Name": [None, None],
                "ADDRESS": [None, None],
            }
        )
        self.assertFalse(_has_sparse_sheet_entries(placeholder, "1_1"))
        self.assertFalse(_has_sparse_sheet_entries(placeholder, "1_2"))

        real = pd.DataFrame(
            {
                "UID": ["1_1", "1_2"],
                "Company_Name": [None, "UltraTech"],
                "ADDRESS": [None, "Rawan"],
            }
        )
        self.assertFalse(_has_sparse_sheet_entries(real, "1_1"))
        self.assertTrue(_has_sparse_sheet_entries(real, "1_2"))

    def test_has_sparse_sheet_entries_river_distinguishes_placeholder_from_unnamed_rivers(self):
        all_uids = {"1_1", "1_2", "1_3"}

        # Legacy pre-filled blank river sheet (all UIDs present, all river_name NaN)
        legacy_blank = pd.DataFrame(
            {"UID": ["1_1", "1_2", "1_3"], "river_name": [None, None, None]}
        )
        for uid in all_uids:
            self.assertFalse(
                _has_sparse_sheet_entries(
                    legacy_blank, uid, allow_blank_attributes=True, all_mws_uids=all_uids
                )
            )

        # Real unnamed river intersecting only a subset of MWS
        unnamed_subset = pd.DataFrame({"UID": ["1_2"], "river_name": [None]})
        self.assertFalse(
            _has_sparse_sheet_entries(
                unnamed_subset, "1_1", allow_blank_attributes=True, all_mws_uids=all_uids
            )
        )
        self.assertTrue(
            _has_sparse_sheet_entries(
                unnamed_subset, "1_2", allow_blank_attributes=True, all_mws_uids=all_uids
            )
        )

        # Mixed named and unnamed rivers
        mixed = pd.DataFrame(
            {"UID": ["1_1", "1_2"], "river_name": ["Mahanadi", None]}
        )
        self.assertTrue(
            _has_sparse_sheet_entries(
                mixed, "1_1", allow_blank_attributes=True, all_mws_uids=all_uids
            )
        )
        self.assertTrue(
            _has_sparse_sheet_entries(
                mixed, "1_2", allow_blank_attributes=True, all_mws_uids=all_uids
            )
        )
        self.assertFalse(
            _has_sparse_sheet_entries(
                mixed, "1_3", allow_blank_attributes=True, all_mws_uids=all_uids
            )
        )
