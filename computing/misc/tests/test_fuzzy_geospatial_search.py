"""End-to-end tests for Pan-India Indic fuzzy geospatial search and SHRUG pipeline wiring."""

from __future__ import annotations

import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

REPO_ROOT = Path(__file__).resolve().parents[3]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

os.environ.setdefault("DJANGO_SETTINGS_MODULE", "nrm_app.settings")

import django

django.setup()

import geopandas as gpd
from rest_framework.test import APIRequestFactory, force_authenticate

from computing import api
from utilities import corestack_cli
from utilities.fuzzy_search import (
    clear_gazetteer_caches,
    normalize_name_bundle,
    parse_universal_query,
    resolve_admin_hierarchy_fuzzy,
    resolve_gazetteer_path,
    score_string_similarity,
    search_anything,
)

SHRUG_ENDPOINTS = {
    "pm25": api.generate_pm25,
    "rwi": api.generate_rwi,
    "viirs_nightlights": api.generate_viirs_nightlights,
    "vcf_forest": api.generate_vcf_forest,
    "secc_consumption": api.generate_secc_consumption,
    "economic_census": api.generate_economic_census,
}


@unittest.skipUnless(
    resolve_gazetteer_path() is not None,
    "Built Pan-India SQLite gazetteer required (cs_pan_india_fuzzy_gazetteer.sqlite)",
)
class FuzzyGeospatialSearchAndShrugTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from utilities.pipelines.data_paths import resolve_data_path

        cls.factory = APIRequestFactory()
        cls.tmp_dir = tempfile.TemporaryDirectory(prefix="fuzzy_shrug_")
        cls.tmp_root = Path(cls.tmp_dir.name)
        base_res = str(resolve_data_path("data/base_resources").resolve())
        shrug_res = str(resolve_data_path("data/base_resources/shrug").resolve())
        forge_res = str(resolve_data_path("data/forge3d").resolve())
        cls.storage_map_file = cls.tmp_root / "storage_map.json"
        cls.storage_map_file.write_text(
            json.dumps(
                {
                    "data/base_resources": base_res,
                    "data/base_resources/shrug": shrug_res,
                    "data/forge3d": forge_res,
                }
            ),
            encoding="utf-8",
        )
        cls._old_storage_map = os.environ.get("CORESTACK_STORAGE_MAP")
        os.environ["CORESTACK_STORAGE_MAP"] = str(cls.storage_map_file)
        cls._data_dir_patch = patch("utilities.pipelines.data_paths.DATA_DIR", cls.tmp_root)
        cls._data_dir_patch.start()
        clear_gazetteer_caches()

    @classmethod
    def tearDownClass(cls):
        cls._data_dir_patch.stop()
        if cls._old_storage_map is None:
            os.environ.pop("CORESTACK_STORAGE_MAP", None)
        else:
            os.environ["CORESTACK_STORAGE_MAP"] = cls._old_storage_map
        clear_gazetteer_caches()
        cls.tmp_dir.cleanup()

    def _call_shrug_api(self, pipeline_key: str, body: dict) -> tuple[dict, dict]:
        view = SHRUG_ENDPOINTS[pipeline_key]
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
            f"{pipeline_key} failed for {body}: HTTP {response.status_code} {response.data}",
        )
        result = response.data["result"]
        self.assertIn(result["status"], {"success", "cached"})
        self.assertGreaterEqual(result["rows"], 1)
        self.assertGreaterEqual(result["matched_rows"], 1)

        gpkg_path = Path(result["gpkg_path"])
        meta_path = Path(result["run_metadata_path"])
        self.assertTrue(gpkg_path.is_file(), f"Missing GPKG: {gpkg_path}")
        self.assertTrue(meta_path.is_file(), f"Missing metadata: {meta_path}")
        gdf = gpd.read_file(gpkg_path)
        self.assertEqual(len(gdf), result["rows"])

        meta = json.loads(meta_path.read_text(encoding="utf-8"))
        return result, meta

    def test_01_indic_phonetic_typo_and_alias_resolution(self):
        cases = [
            ("Anantapur", "district", "ananthapur"),
            ("Kurseong", "tehsil", "karsiyang"),
            ("Bandipora", "district", "bandipura"),
            ("Ahmednagar", "district", "ahamadnagar"),
            ("Orissa", "state", "odisha"),
        ]
        for query, expected_type, expected_substr in cases:
            res = search_anything(query, types=expected_type, limit=5)
            self.assertGreaterEqual(len(res["results"]), 1, f"No results for {query!r}")
            top = res["results"][0]
            self.assertEqual(top["entity_type"], expected_type)
            self.assertIn(expected_substr, top["name"].lower(), f"Unexpected top hit for {query!r}: {top}")

        # Verify hierarchy resolver handles Indic spelling + state rename jointly
        r_orissa = resolve_admin_hierarchy_fuzzy(state="Orissa", district="Baleshwar", source="cs_admin")
        self.assertTrue(r_orissa["resolved"])
        self.assertEqual(r_orissa["state"].lower(), "odisha")

        r_kurseong = resolve_admin_hierarchy_fuzzy(tehsil="Kurseong", source="soi")
        self.assertTrue(r_kurseong["resolved"])
        self.assertEqual(r_kurseong["soi_tehsil"].lower(), "karsiyang")

        r_ahmed = resolve_admin_hierarchy_fuzzy(
            state="Maharashtra", district="Ahmednagar", tehsil="Jamkhed", source="cs_admin"
        )
        self.assertTrue(r_ahmed["resolved"])
        self.assertEqual(r_ahmed["district"].lower(), "ahamadnagar")
        self.assertEqual(r_ahmed["tehsil"].lower(), "jamkhed")

    def test_02_ordinal_guard_prevents_cross_matching(self):
        sim = score_string_similarity(
            normalize_name_bundle("Amritsar 1"),
            normalize_name_bundle("Amritsar 2"),
        )
        self.assertTrue(sim.ordinal_conflict)
        self.assertFalse(sim.auto_eligible)

        res1 = search_anything("Amritsar 1", types="tehsil", limit=5)
        res2 = search_anything("Amritsar 2", types="tehsil", limit=5)
        self.assertGreaterEqual(len(res1["results"]), 1)
        self.assertGreaterEqual(len(res2["results"]), 1)
        self.assertIn("amritsar 1", res1["results"][0]["name"].lower())
        self.assertIn("amritsar 2", res2["results"][0]["name"].lower())
        self.assertNotEqual(res1["results"][0]["entity_id"], res2["results"][0]["entity_id"])

        # Fuzzy resolver must not cross-match Amritsar 1 when Amritsar 2 is requested against a filtered list
        r1 = resolve_admin_hierarchy_fuzzy(state="Punjab", district="Amritsar", tehsil="Amritsar 1", source="cs_admin")
        r2 = resolve_admin_hierarchy_fuzzy(state="Punjab", district="Amritsar", tehsil="Amritsar 2", source="cs_admin")
        self.assertTrue(r1["resolved"] and r2["resolved"])
        self.assertNotEqual(r1["tehsil"], r2["tehsil"])

    def test_03_location_codes_ids_coordinates_and_radial_queries(self):
        # 1. Full OLC + short Plus Code with fuzzy locality
        res_olc_full = search_anything("7JWVJ6F7+46", limit=5)
        self.assertEqual(res_olc_full["parsed_query"]["query_kind"], "location_code")
        self.assertGreaterEqual(len(res_olc_full["results"]), 1)

        res_olc_short = search_anything("439J+26, Mandlgarh", limit=5)
        self.assertEqual(res_olc_short["parsed_query"]["query_kind"], "location_code")
        self.assertEqual(res_olc_short["parsed_query"]["location_code"]["canonical_code"], "7JQQ439J+26")
        self.assertGreaterEqual(len(res_olc_short["results"]), 1)

        # 2. India Post DIGIPIN L1-L10
        digipin_levels = [
            ("DIGIPIN:3", 1, True),
            ("DIGIPIN:39", 2, True),
            ("DIGIPIN:39J", 3, True),
            ("DIGIPIN:39J4", 4, True),
            ("DIGIPIN:39J49", 5, True),
            ("DIGIPIN:39J49L", 6, True),
            ("DIGIPIN:39J49LL", 7, True),
            ("DIGIPIN:39J49LL8", 8, True),
            ("DIGIPIN:39J49LL8T", 9, False),
            ("39J-49L-L8T4", 10, False),
        ]
        for code_q, expected_res, expected_coarse in digipin_levels:
            pq = parse_universal_query(code_q)
            self.assertEqual(pq.query_kind, "location_code", f"Failed parsing {code_q!r}")
            self.assertEqual(pq.location_code["scheme"], "digipin")
            self.assertEqual(pq.location_code["resolution"], expected_res)
            self.assertIs(pq.location_code["is_coarse"], expected_coarse)

        res_dp10 = search_anything("39J-49L-L8T4", limit=5)
        self.assertGreaterEqual(len(res_dp10["results"]), 1)
        self.assertIsNotNone(res_dp10["results"][0]["location_codes"]["digipin_raw"])

        # 3. CS-* entity handle
        res_cs = search_anything("CS-MWS:12_312558@7MP964CX+WJ", limit=5)
        self.assertEqual(res_cs["parsed_query"]["query_kind"], "location_code")
        self.assertEqual(res_cs["results"][0]["entity_type"], "mws")
        self.assertEqual(res_cs["results"][0]["entity_id"], "12_312558")

        # 4. lat,lon and swapped India lon,lat detection
        res_ll = search_anything("28.622788, 77.213033", limit=5)
        self.assertEqual(res_ll["parsed_query"]["query_kind"], "coordinates")
        self.assertFalse(res_ll["parsed_query"]["swapped_lon_lat"])
        self.assertGreaterEqual(len(res_ll["results"]), 1)

        res_swap = search_anything("77.213033, 28.622788", limit=5)
        self.assertEqual(res_swap["parsed_query"]["query_kind"], "coordinates")
        self.assertTrue(res_swap["parsed_query"]["swapped_lon_lat"])
        self.assertAlmostEqual(res_swap["parsed_query"]["lat"], 28.622788, places=4)
        self.assertAlmostEqual(res_swap["parsed_query"]["lon"], 77.213033, places=4)
        self.assertGreaterEqual(len(res_swap["results"]), 1)

        # 5. mws_id, shrid2, 6-digit pincode
        res_mws = search_anything("12_312558", limit=5)
        self.assertEqual(res_mws["results"][0]["entity_type"], "mws")
        self.assertEqual(res_mws["results"][0]["entity_id"], "12_312558")

        res_shrid = search_anything("11-01-001-00001-000001", limit=5)
        self.assertEqual(res_shrid["results"][0]["entity_type"], "village")

        res_pin = search_anything("110001", limit=5)
        self.assertEqual(res_pin["results"][0]["entity_type"], "pincode")
        self.assertEqual(res_pin["results"][0]["entity_id"], "110001")

        # 6. Inline 'near ...' and 'within 10 km of ...' radial queries
        res_near = search_anything("villages near 33L-2PM-2J5F", limit=5)
        self.assertEqual(res_near["parsed_query"]["query_kind"], "spatial_phrase")
        self.assertGreaterEqual(len(res_near["results"]), 1)
        self.assertTrue(all(r["entity_type"] == "village" for r in res_near["results"]))

        res_within = search_anything("within 10 km of Mandalgarh", limit=5)
        self.assertEqual(res_within["parsed_query"]["query_kind"], "spatial_phrase")
        self.assertEqual(res_within["parsed_query"]["radius_km"], 10.0)
        self.assertGreaterEqual(len(res_within["results"]), 1)

    def test_04_corestack_cli_search_offline(self):
        with tempfile.TemporaryDirectory() as tmp:
            out_file = Path(tmp) / "cli_search.json"
            rc = corestack_cli.main(
                ["search", "--offline", "within 10 km of 33L-2PM-2J5F", "--limit", "5", "--out", str(out_file)]
            )
            self.assertEqual(rc, 0)
            payload = json.loads(out_file.read_text(encoding="utf-8"))
            self.assertEqual(payload["parsed_query"]["query_kind"], "spatial_phrase")
            self.assertGreaterEqual(len(payload["results"]), 1)

            out_alias = Path(tmp) / "cli_alias.json"
            rc2 = corestack_cli.main(["search", "--offline", "Kurseong", "--types", "tehsil", "--out", str(out_alias)])
            self.assertEqual(rc2, 0)
            payload2 = json.loads(out_alias.read_text(encoding="utf-8"))
            self.assertIn("karsiyang", payload2["results"][0]["name"].lower())

    def test_05_real_shrug_pipelines_fuzzy_omitted_state_and_radial_scopes(self):
        # 1. Misspelled/alias district & tehsil across pm25, rwi, viirs_nightlights
        r_pm25, m_pm25 = self._call_shrug_api(
            "pm25",
            {"state": "Andhra Pradesh", "district": "Anantapur", "block": "Amadagur", "detail_level": "compact"},
        )
        self.assertEqual(r_pm25["district_name"].upper(), "ANANTHAPUR")
        self.assertTrue(r_pm25["scope_resolution"])
        self.assertEqual(m_pm25["contextual_resolution"]["scope_resolution"], r_pm25["scope_resolution"])
        self.assertEqual(m_pm25["result"]["scope_resolution"], r_pm25["scope_resolution"])

        r_rwi, m_rwi = self._call_shrug_api(
            "rwi",
            {"state": "Maharashtra", "district": "Ahmednagar", "block": "Jamkhed", "detail_level": "compact"},
        )
        self.assertEqual(r_rwi["district_name"].upper(), "AHAMADNAGAR")
        self.assertTrue(r_rwi["scope_resolution"])
        self.assertEqual(m_rwi["contextual_resolution"]["scope_resolution"], r_rwi["scope_resolution"])

        r_viirs, m_viirs = self._call_shrug_api(
            "viirs_nightlights",
            {"state": "West Bengal", "district": "Darjeeling", "block": "Kurseong", "detail_level": "compact"},
        )
        self.assertEqual(r_viirs["tehsil"].lower(), "karsiyang")
        self.assertTrue(r_viirs["scope_resolution"])
        self.assertEqual(m_viirs["contextual_resolution"]["scope_resolution"], r_viirs["scope_resolution"])

        # 2. Omitted state_name (district-level Bandipora + universal q='Kurseong')
        r_vcf, m_vcf = self._call_shrug_api(
            "vcf_forest",
            {"district": "Bandipora", "granularity": "village", "detail_level": "compact"},
        )
        self.assertEqual(r_vcf["state_name"].upper(), "JAMMU AND KASHMIR")
        self.assertEqual(r_vcf["district_name"].upper(), "BANDIPURA")
        self.assertTrue(r_vcf["scope_resolution"])
        self.assertEqual(m_vcf["contextual_resolution"]["scope_resolution"], r_vcf["scope_resolution"])

        r_secc, m_secc = self._call_shrug_api(
            "secc_consumption",
            {"q": "Kurseong", "detail_level": "compact"},
        )
        self.assertIn("resolved", r_secc["scope_resolution"])
        self.assertEqual(r_secc["scope_resolution"]["resolved"]["tehsil_name"].lower(), "karsiyang")
        self.assertEqual(m_secc["contextual_resolution"]["scope_resolution"], r_secc["scope_resolution"])

        # 3. Radial geospatial DIGIPIN query near rural Mandalgarh (Bhilwara, Rajasthan)
        r_ec, m_ec = self._call_shrug_api(
            "economic_census",
            {"near": "33L-2PM-2J5F", "radius_km": 10, "detail_level": "compact"},
        )
        self.assertEqual(r_ec["scope_resolution"]["method"], "radial_near")
        self.assertEqual(r_ec["scope_resolution"]["radius_km"], 10.0)
        self.assertIn("Mandalgarh", r_ec["scope_resolution"]["anchor"])
        self.assertEqual(m_ec["contextual_resolution"]["scope_resolution"], r_ec["scope_resolution"])
        self.assertEqual(m_ec["result"]["scope_resolution"], r_ec["scope_resolution"])


if __name__ == "__main__":
    unittest.main()
