"""End-to-end verification across 52 sparse multi-level API calls for local pipelines.

Tests:
1. Top-two-file line budget (200-400 lines) for all six multilevel pipelines plus legacy imports.
2. 52 real DRF API calls spanning all 26 states in ``cs_admin_standard.gpkg`` and
   every level (country/zoom, bbox, state, district, tehsil, GP, MWS, village/lat-lon/shrid2),
   including previously uncoded (NULL village_id) polygons recovered by spatial+string tiers.
3. Optional detail-reduction parameters (detail_level, years, categories, sector,
   include_industry_breakdown, include_error_metrics) and cache hits.
4. Mocked GeoServer WFS publish, Layer DB registration, and STAC disk-spec discovery.
"""

from __future__ import annotations

import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

REPO_ROOT = Path(__file__).resolve().parents[3]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

os.environ.setdefault("DJANGO_SETTINGS_MODULE", "nrm_app.settings")

import django

django.setup()

import geopandas as gpd
from rest_framework.test import APIRequestFactory, force_authenticate

from computing import api
from computing.pan_india_stac import DISK_LAYER_SPECS
from utilities.pipelines.publish import GeoServerPublishResult

ENDPOINTS = {
    "pm25": api.generate_pm25,
    "rwi": api.generate_rwi,
    "viirs_nightlights": api.generate_viirs_nightlights,
    "vcf_forest": api.generate_vcf_forest,
    "secc_consumption": api.generate_secc_consumption,
    "economic_census": api.generate_economic_census,
}

# 25 sparse tehsils across 25 states + 1 J&K district (26 states total)
SPARSE_25_TEHSILS: list[tuple[str, str, str]] = [
    ("ANDHRA PRADESH", "ANANTHAPUR", "AMADAGUR"),
    ("ASSAM", "BAKSA", "BAGANPARA CIRCLE"),
    ("BIHAR", "BEGUSARAI", "MAJHAUL"),
    ("CHHATTISGARH", "BALOD", "GURUR"),
    ("GOA", "NORTH GOA", "BARDEZ"),
    ("GUJARAT", "AHMADABAD", "AHMADABAD"),
    ("HARYANA", "AMBALA", "BARARA"),
    ("HIMACHAL PRADESH", "BILASPUR", "BHARARI"),
    ("JHARKHAND", "BOKARO", "CHANDRAPURA"),
    ("KARNATAKA", "BAGALKOT", "BAGALKOT"),
    ("KERALA", "ALAPPUZHA", "AMBALAPUZHA"),
    ("MADHYA PRADESH", "AGAR MALWA", "NALKHERA"),
    ("MAHARASHTRA", "AHAMADNAGAR", "Jamkhed"),
    ("MANIPUR", "BISHNUPUR", "BISHNUPUR"),
    ("MIZORAM", "AIZWAL", "AIZAWL"),
    ("ODISHA", "BARAGARH", "ATTABIRA"),
    ("PUNJAB", "AMRITSAR", "AMRITSAR 2"),
    ("RAJASTHAN", "AJMER", "AJMER"),
    ("SIKKIM", "EAST", "Gangtok"),
    ("TAMIL NADU", "ARIYALUR", "ANDIMADAM"),
    ("TELANGANA", "ADILABAD", "ADILABAD"),
    ("TRIPURA", "DHALAI", "AMBASA"),
    ("UTTAR PRADESH", "AGRA", "AGRA"),
    ("UTTARAKHAND", "BAGESHWAR", "KALIGARI"),
    ("WEST BENGAL", "DARJILING", "Karsiyang"),
]

SPARSE_GPS: list[tuple[str, str, str, str, str]] = [
    ("ASSAM", "BAKSA", "BAGANPARA CIRCLE", "107351", "gp"),
    ("BIHAR", "ARARIA", "ARARIA", "93638", "gp"),
    ("KARNATAKA", "BAGALKOT", "BADAMI", "215148", "gp"),
    ("RAJASTHAN", "AJMER", "AJMER", "293954", "gp"),
    ("MAHARASHTRA", "AHAMADNAGAR", "Akole", "167561", "gp"),
    ("JHARKHAND", "BOKARO", "BERMO", "111122", "village"),
]


class MultilevelApiVerificationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from utilities.pipelines.data_paths import resolve_data_path, resolve_multilevel_resource

        cls.factory = APIRequestFactory()
        cls.tmp_dir = tempfile.TemporaryDirectory(prefix="multilevel_api_40plus_")
        cls.tmp_root = Path(cls.tmp_dir.name)
        # Keep test layer outputs in isolated temp DATA_DIR while reading real base resources
        base_res = str(resolve_data_path("data/base_resources").resolve())
        ml_res = str(resolve_multilevel_resource("").resolve())
        cls.storage_map_file = cls.tmp_root / "storage_map.json"
        cls.storage_map_file.write_text(
            json.dumps(
                {
                    "data/base_resources": base_res,
                    "data/base_resources/multilevel": ml_res,
                }
            ),
            encoding="utf-8",
        )
        cls._old_storage_map = os.environ.get("CORESTACK_STORAGE_MAP")
        os.environ["CORESTACK_STORAGE_MAP"] = str(cls.storage_map_file)
        cls._data_dir_patch = patch("utilities.pipelines.data_paths.DATA_DIR", cls.tmp_root)
        cls._data_dir_patch.start()
        cls.call_log: list[dict[str, object]] = []

    @classmethod
    def tearDownClass(cls):
        cls._data_dir_patch.stop()
        if cls._old_storage_map is None:
            os.environ.pop("CORESTACK_STORAGE_MAP", None)
        else:
            os.environ["CORESTACK_STORAGE_MAP"] = cls._old_storage_map
        cls.tmp_dir.cleanup()

    def _call_api(
        self,
        pipeline_key: str,
        body: dict,
        *,
        expected_granularity: str | None = None,
        label: str = "",
    ) -> dict:
        view = ENDPOINTS[pipeline_key]
        payload = {
            **body,
            "sync_to_geoserver": False,
            "register_layers": False,
            "return_result": True,
        }
        request = self.factory.post(f"/api/v1/generate_{pipeline_key}/", payload, format="json")
        force_authenticate(request, user=SimpleNamespace(is_authenticated=True, is_staff=True))
        response = view(request)
        self.assertEqual(
            response.status_code,
            200,
            f"API failed for {label or pipeline_key}: HTTP {response.status_code} {response.data}",
        )
        result = response.data["result"]
        self.assertIn(result["status"], {"success", "cached"})
        if expected_granularity:
            self.assertEqual(
                result["output_granularity"],
                expected_granularity,
                f"Wrong granularity for {label}: {result}",
            )
        self.assertGreaterEqual(result["rows"], 1, f"Empty output for {label}")
        self.assertGreaterEqual(result["matched_rows"], 1, f"Zero matched rows for {label}")

        # Verify output bundle files
        gpkg_path = Path(result["gpkg_path"])
        meta_path = Path(result["run_metadata_path"])
        readme_path = Path(result["readme_path"])
        links_path = Path(result["links_path"])
        for artifact in (gpkg_path, meta_path, readme_path, links_path):
            self.assertTrue(artifact.is_file() and artifact.stat().st_size > 0, f"Missing artifact {artifact}")

        gdf = gpd.read_file(gpkg_path)
        self.assertEqual(len(gdf), result["rows"])
        self.assertEqual(str(gdf.crs), "EPSG:4326")
        self.assertTrue(gdf.geometry.notna().all())
        for col in ("match_method", "match_confidence", "matched_villages", "total_villages"):
            self.assertIn(col, gdf.columns, f"Missing diagnostic column {col} for {label}")
        self.assertFalse(
            any("shrug" in str(c).lower() for c in gdf.columns),
            f"Unexpected shrug-prefixed column in {label}: {list(gdf.columns)}",
        )

        meta = json.loads(meta_path.read_text(encoding="utf-8"))
        out_block = next(iter(meta["outputs"].values()))
        for col_entry in out_block["columns"]:
            self.assertTrue(str(col_entry.get("description") or "").strip(), f"Blank description: {col_entry}")
            self.assertTrue(str(col_entry.get("unit") or "").strip(), f"Blank unit: {col_entry}")

        self.call_log.append(
            {
                "label": label,
                "pipeline": pipeline_key,
                "level": result["requested_level"],
                "granularity": result["output_granularity"],
                "rows": result["rows"],
                "matched": result["matched_rows"],
                "coverage": result["join_coverage"],
                "cols": result["column_count"],
                "elapsed_s": result["elapsed_seconds"],
            }
        )
        return result

    def test_01_top_two_files_line_budget_and_legacy_imports(self):
        for pkg in ENDPOINTS:
            pkg_dir = REPO_ROOT / "computing" / "misc" / pkg
            n_ind = len((pkg_dir / "indicators.py").read_text(encoding="utf-8").splitlines())
            n_pip = len((pkg_dir / "pipeline.py").read_text(encoding="utf-8").splitlines())
            total = n_ind + n_pip
            self.assertGreaterEqual(total, 200, f"{pkg} too small: {total}")
            self.assertLessEqual(total, 400, f"{pkg} exceeds 400-line budget: {total}")

        # Legacy local pipelines remain untouched and importable
        from computing.misc import antyodaya, facilities, livestocks

        self.assertTrue(callable(antyodaya.run_antyodaya_request))
        self.assertTrue(callable(livestocks.run_livestocks_request))
        self.assertTrue(callable(facilities.run_facilities_request))

    def test_02_fifty_two_sparse_multilevel_api_calls(self):
        pipeline_cycle = list(ENDPOINTS.keys())

        # 1) 25 sparse tehsils across 25 states
        for idx, (st, dt, th) in enumerate(SPARSE_25_TEHSILS):
            pkey = pipeline_cycle[idx % len(pipeline_cycle)]
            # Upstream SECC 2012 consumption excludes Kerala; test Kerala with VCF and verify SECC empty-state handling separately
            if st == "KERALA" and pkey == "secc_consumption":
                pkey = "vcf_forest"
            body = (
                {"state": st, "district": dt, "block": th}
                if idx % 2 == 0
                else {
                    "scope": {"level": "tehsil", "state_name": st, "district_name": dt, "tehsil_name": th},
                    "options": {"detail_level": "full"},
                }
            )
            self._call_api(pkey, body, expected_granularity="village", label=f"tehsil:{st}/{th}")

        # 2) 26th state (Jammu & Kashmir district -> villages, where TEHSIL is NULL in admin GPKG)
        self._call_api(
            "pm25",
            {"level": "district", "state": "JAMMU AND KASHMIR", "district": "BANDIPURA", "granularity": "village"},
            expected_granularity="village",
            label="jk:BANDIPURA",
        )

        # 3) 6 contextual zoom + bbox live platform calls
        zoom_cases = [
            ("pm25", {"level": "country", "zoom": 5, "detail_level": "compact"}, "state", "zoom5:country"),
            ("rwi", {"bbox": [85.0, 22.5, 87.5, 24.8], "zoom": 8}, "district", "zoom8:jharkhand_bbox"),
            ("viirs_nightlights", {"bbox": [75.0, 26.0, 76.2, 27.0], "zoom": 10, "detail_level": "compact"}, "tehsil", "zoom10:rajasthan_bbox"),
            ("vcf_forest", {"bbox": [76.2, 9.2, 76.6, 9.6], "zoom": 11, "detail_level": "compact"}, "gp", "zoom11:kerala_gp_bbox"),
            (
                "pm25",
                {
                    "bbox": [87.0, 24.0, 87.6, 24.45],
                    "zoom": 12,
                    "prefer_unit": "mws",
                    "mws_path": "data/base_resources/samples/masalia_mws_sample.geojson",
                    "detail_level": "compact",
                },
                "mws",
                "zoom12:mws_bbox",
            ),
            ("secc_consumption", {"bbox": [77.95, 27.10, 78.10, 27.25], "zoom": 14}, "village", "zoom14:agra_village_bbox"),
        ]
        for pkey, body, exp_gran, lbl in zoom_cases:
            self._call_api(pkey, body, expected_granularity=exp_gran, label=lbl)

        # 4) 4 State & District level calls (unit vs children)
        self._call_api("vcf_forest", {"level": "state", "state": "SIKKIM", "detail_level": "compact"}, expected_granularity="state", label="state_unit:SIKKIM")
        self._call_api("economic_census", {"level": "state", "state": "GOA", "granularity": "children"}, expected_granularity="district", label="state_children:GOA")
        self._call_api("rwi", {"level": "district", "state": "KERALA", "district": "ALAPPUZHA"}, expected_granularity="district", label="district_unit:ALAPPUZHA")
        self._call_api("viirs_nightlights", {"level": "district", "state": "JHARKHAND", "district": "BOKARO", "granularity": "children", "detail_level": "compact"}, expected_granularity="tehsil", label="district_children:BOKARO")

        # 5) 6 sparse Gram Panchayat calls across 6 states
        for idx, (st, dt, th, gp_id, gran) in enumerate(SPARSE_GPS):
            pkey = pipeline_cycle[idx % len(pipeline_cycle)]
            self._call_api(
                pkey,
                {"level": "gp", "state": st, "district": dt, "tehsil_name": th, "gp_id": gp_id, "granularity": gran},
                expected_granularity=gran,
                label=f"gp:{st}:{gp_id}",
            )

        # 6) 5 Microwatershed calls (2 real MWS files + 3 sparse custom GeoJSON watersheds)
        self._call_api(
            "pm25",
            {"level": "mws", "mws_path": "data/base_resources/samples/masalia_mws_sample.geojson", "detail_level": "compact"},
            expected_granularity="mws",
            label="mws:masalia_file",
        )
        self._call_api(
            "vcf_forest",
            {"level": "mws", "mws_path": "data/base_resources/samples/mws_layers_sample.geojson", "detail_level": "compact"},
            expected_granularity="mws",
            label="mws:sample_file",
        )
        custom_mws = [
            ("rwi", "mws_raj_ajmer", [[74.55, 26.35], [74.70, 26.35], [74.70, 26.50], [74.55, 26.50], [74.55, 26.35]]),
            ("viirs_nightlights", "mws_ker_alappuzha", [[76.30, 9.35], [76.45, 9.35], [76.45, 9.48], [76.30, 9.48], [76.30, 9.35]]),
            ("economic_census", "mws_assam_baksa", [[91.40, 26.55], [91.55, 26.55], [91.55, 26.70], [91.40, 26.70], [91.40, 26.55]]),
        ]
        for pkey, uid, ring in custom_mws:
            self._call_api(
                pkey,
                {"level": "mws", "mws_id": uid, "geometry": {"type": "Polygon", "coordinates": [ring]}},
                expected_granularity="mws",
                label=f"mws:{uid}",
            )

        # 7) 5 sparse village / lat-lon / DIGIPIN / recovered previously-NULL village_id shrid2 calls
        from utilities.location_codes import encode_digipin

        jh_digipin = encode_digipin(24.30, 87.15, 10)
        recovered_cases = [
            ("pm25", {"shrid2": "11-02-032-00173-023349"}, "village_recovered:HP_spatial_containment"),
            ("rwi", {"shrid2": "11-09-173-00881-158366"}, "village_recovered:UP_spatial_plus_name"),
            ("vcf_forest", {"shrid2": "11-21-385-03025-405905"}, "village_recovered:OD_spatial_containment"),
            ("viirs_nightlights", {"shrid2": "11-22-406-03289-437597"}, "village_recovered:CG_spatial_plus_name"),
            ("secc_consumption", {"lat": 24.30, "lon": 87.15}, "village_latlon:JH_point"),
            ("rwi", {"digipin": jh_digipin, "include_location_codes": True, "detail_level": "compact"}, "village_digipin:JH_code"),
        ]
        for pkey, body, lbl in recovered_cases:
            res_v = self._call_api(pkey, body, expected_granularity="village", label=lbl)
            if lbl == "village_digipin:JH_code":
                gdf_dp = gpd.read_file(res_v["gpkg_path"])
                self.assertIn("olc_code", gdf_dp.columns)
                self.assertIn("digipin_code", gdf_dp.columns)
                self.assertIn("digipin_display", gdf_dp.columns)

        self.assertGreaterEqual(len(self.call_log), 52)
        print(f"\n[40+ API SUITE] Verified {len(self.call_log)} sparse multi-level API calls across 26 states:")
        for entry in self.call_log[:10]:
            print(" ", entry)
        print(f"  ... ({len(self.call_log) - 10} more calls passed)")

    def test_03_optional_reduction_parameters_and_cache(self):
        base = {"state": "JHARKHAND", "district": "BOKARO", "block": "CHANDRAPURA"}

        # PM2.5 full vs compact vs years slice
        pm_full = self._call_api("pm25", {**base, "detail_level": "full"}, label="opt:pm25_full")
        pm_slice = self._call_api("pm25", {**base, "detail_level": "full", "years": "2018-2020", "stats": ["mean"]}, label="opt:pm25_slice")
        pm_compact = self._call_api("pm25", {**base, "detail_level": "compact"}, label="opt:pm25_compact")
        self.assertGreater(pm_full["column_count"], pm_slice["column_count"])
        self.assertGreater(pm_slice["column_count"], pm_compact["column_count"])

        # Cache hit immediately following matching compact run
        pm_cached = self._call_api("pm25", {**base, "detail_level": "compact", "use_pregenerated": True}, label="opt:pm25_cache")
        self.assertEqual(pm_cached["status"], "cached")
        self.assertTrue(pm_cached.get("cache_hit"))

        # Graceful empty-data state handling (SECC 2012 excludes Kerala)
        req_ke = self.factory.post(
            "/api/v1/generate_secc_consumption/",
            {"state": "KERALA", "district": "ALAPPUZHA", "block": "AMBALAPUZHA", "sync_to_geoserver": False, "register_layers": False, "return_result": True},
            format="json",
        )
        force_authenticate(req_ke, user=SimpleNamespace(is_authenticated=True, is_staff=True))
        resp_ke = api.generate_secc_consumption(req_ke)
        self.assertEqual(resp_ke.status_code, 200)
        self.assertEqual(resp_ke.data["result"]["matched_rows"], 0)
        self.assertGreaterEqual(resp_ke.data["result"]["rows"], 10)

        # VIIRS category filter (median only vs full)
        v_full = self._call_api("viirs_nightlights", {**base, "detail_level": "full"}, label="opt:viirs_full")
        v_med = self._call_api("viirs_nightlights", {**base, "detail_level": "full", "categories": ["median"], "years": "2021-2023"}, label="opt:viirs_med")
        self.assertGreater(v_full["column_count"], v_med["column_count"])

        # EC13 industry breakdown toggle
        ec_full = self._call_api("economic_census", {**base, "detail_level": "full", "include_industry_breakdown": True}, label="opt:ec13_full")
        ec_core = self._call_api("economic_census", {**base, "detail_level": "full", "include_industry_breakdown": False}, label="opt:ec13_core")
        self.assertGreater(ec_full["column_count"], ec_core["column_count"])

        # RWI error toggle & SECC sector filter
        rwi_full = self._call_api("rwi", {**base, "detail_level": "full", "include_error_metrics": True}, label="opt:rwi_full")
        rwi_noerr = self._call_api("rwi", {**base, "detail_level": "full", "include_error_metrics": False}, label="opt:rwi_noerr")
        self.assertGreater(rwi_full["column_count"], rwi_noerr["column_count"])

        sc_both = self._call_api("secc_consumption", {**base, "detail_level": "full", "sector": "both"}, label="opt:secc_both")
        sc_rural = self._call_api("secc_consumption", {**base, "detail_level": "full", "sector": "rural"}, label="opt:secc_rural")
        self.assertGreater(sc_both["column_count"], sc_rural["column_count"])

    def test_04_mocked_publish_registration_and_stac_specs(self):
        fake_gs = GeoServerPublishResult(
            layer_name="pm25_bokaro_chandrapura",
            workspace="pm25",
            store_name="pm25_bokaro_chandrapura",
            gpkg_path="/tmp/fake.gpkg",
            source_layer="pm25_bokaro_chandrapura",
            published_feature_type="pm25_bokaro_chandrapura",
            upload_response={"status_code": 201},
            publish_response={"status_code": 201},
            wfs_url="http://localhost/geoserver/pm25/ows",
            wms_url="http://localhost/geoserver/pm25/wms",
            wfs_verified=True,
            source_feature_count=27,
            wfs_feature_count=27,
            wfs_properties=["pm25_latest_mean"],
            property_count=1,
        )
        with (
            patch("utilities.pipelines.tabular_runner.should_skip_sync", return_value=False),
            patch("utilities.pipelines.tabular_runner.publish_gpkg_layer", return_value=fake_gs) as mock_pub,
            patch("computing.utils.save_layer_info_to_db", return_value=999) as mock_db,
            patch("computing.utils.update_layer_sync_status", return_value=True) as mock_sync,
        ):
            req = self.factory.post(
                "/api/v1/generate_pm25/",
                {
                    "state": "JHARKHAND",
                    "district": "BOKARO",
                    "block": "CHANDRAPURA",
                    "detail_level": "compact",
                    "sync_to_geoserver": True,
                    "register_layers": True,
                    "return_result": True,
                },
                format="json",
            )
            force_authenticate(req, user=SimpleNamespace(is_authenticated=True, is_staff=True))
            resp = api.generate_pm25(req)
            self.assertEqual(resp.status_code, 200)
            res = resp.data["result"]
            self.assertTrue(res["geoserver"]["ok"])
            self.assertEqual(res["layer_id"], 999)
            mock_pub.assert_called_once()
            mock_db.assert_called_once()
            mock_sync.assert_called_once()

        # Verify all 6 multilevel specs exist in pan_india_stac.DISK_LAYER_SPECS with clean names
        stac_by_dir = {spec["rel_dir"]: spec for spec in DISK_LAYER_SPECS}
        expected_specs = {
            "pm25": ("pm25", "pm25_bokaro_chandrapura.gpkg"),
            "rwi": ("rwi", "rwi_bokaro_chandrapura.gpkg"),
            "viirs_nightlights": ("viirs_nightlights", "viirs_bokaro_chandrapura.gpkg"),
            "vcf_forest": ("vcf_forest", "vcf_bokaro_chandrapura.gpkg"),
            "secc_consumption": ("secc_consumption", "secc_cons_bokaro_chandrapura.gpkg"),
            "economic_census13": ("economic_census", "ec13_bokaro_chandrapura.gpkg"),
        }
        for rel_dir, (expected_name, fname) in expected_specs.items():
            self.assertIn(rel_dir, stac_by_dir)
            self.assertEqual(stac_by_dir[rel_dir]["stac_layer_name"], expected_name)
            self.assertEqual(stac_by_dir[rel_dir]["group"], expected_name)
            self.assertIsNotNone(stac_by_dir[rel_dir]["pattern"].match(fname))


if __name__ == "__main__":
    unittest.main(verbosity=2)
