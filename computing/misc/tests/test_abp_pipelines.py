#!/usr/bin/env python3
"""End-to-end verification suite for CoRE Stack's 3 ABP multilevel pipelines.

Covers:
1. Base resource integrity & 3-tier crosswalk (513 blocks, 660/660 districts).
2. Antyodaya-style MiniBatchKMeans quality metrics (entropy, silhouette, polarity).
3. Sparse Aspirational Block execution (Maredumilli #4895 + West Bengal + PVTG).
4. Non-aspirational block zero-leakage guard (NOT_ASPIRATIONAL_BLOCK).
5. Multilevel state/country rollups, zoom, and only_aspirational filter.
6. Pan-India 765-district profile across country, state, tehsil, and point scopes.
7. Runtime options (detail_level, theme, quarters, include_kpi_deltas, cache hits).
8. Django API v1 endpoints + Public API v2 data_catalog & place_dossier integration.
"""

from __future__ import annotations

import os
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

os.environ.setdefault("DJANGO_SETTINGS_MODULE", "nrm_app.settings")

import django

django.setup()

import geopandas as gpd
import pandas as pd
from rest_framework.test import APIRequestFactory, force_authenticate
from types import SimpleNamespace

from computing import api as computing_api
from computing.misc.abp_block_scorecard import run_abp_block_scorecard_request
from computing.misc.abp_block_trajectory import run_abp_block_trajectory_request
from computing.misc.abp_district_profile import run_abp_district_profile_request
from computing.pan_india_stac import DISK_LAYER_SPECS
from public_api.place_dossier import (
    _extract_multilevel_indicators_for_dossier,
    _multilevel_catalog_entries,
)
from utilities.pipelines.data_paths import resolve_data_path


class AbpBaseResourceAndClusterTests(unittest.TestCase):
    """Verify prepared ABP SQLite databases, crosswalk audit, and clustering invariants."""

    def test_crosswalk_and_sqlite_counts(self):
        xwalk = resolve_data_path("data/base_resources/abp/cs_admin_abp_crosswalk.sqlite")
        sc_db = resolve_data_path("data/base_resources/abp/abp_block_scorecard.sqlite")
        tr_db = resolve_data_path("data/base_resources/abp/abp_block_trajectory.sqlite")
        dp_db = resolve_data_path("data/base_resources/abp/abp_district_profile.sqlite")
        for p in (xwalk, sc_db, tr_db, dp_db):
            self.assertTrue(p.is_file(), f"Missing ABP base resource: {p}")

        with sqlite3.connect(f"file:{xwalk.as_posix()}?mode=ro", uri=True) as conn:
            total_blks = conn.execute("SELECT COUNT(*) FROM abp_block_catalog").fetchone()[0]
            matched_blks = conn.execute("SELECT COUNT(*) FROM abp_block_catalog WHERE in_cs_admin = 1").fetchone()[0]
            matched_dists = conn.execute("SELECT COUNT(*) FROM admin_district_crosswalk").fetchone()[0]
        self.assertEqual(total_blks, 513)
        self.assertGreaterEqual(matched_blks, 490)
        self.assertEqual(matched_dists, 660)

        with sqlite3.connect(f"file:{sc_db.as_posix()}?mode=ro", uri=True) as conn:
            sc_rows = conn.execute("SELECT COUNT(*) FROM block_wide").fetchone()[0]
            wb_rows = conn.execute("SELECT COUNT(*) FROM block_wide WHERE state_name_abp = 'West Bengal'").fetchone()[0]
        self.assertEqual(sc_rows, 513)
        self.assertEqual(wb_rows, 29)

        with sqlite3.connect(f"file:{tr_db.as_posix()}?mode=ro", uri=True) as conn:
            tr_rows = conn.execute("SELECT COUNT(*) FROM block_wide").fetchone()[0]
            panel_rows = conn.execute("SELECT COUNT(*) FROM quarterly_kpi_panel").fetchone()[0]
        self.assertEqual(tr_rows, 513)
        self.assertGreater(panel_rows, 6500)

        with sqlite3.connect(f"file:{dp_db.as_posix()}?mode=ro", uri=True) as conn:
            dp_rows = conn.execute("SELECT COUNT(*) FROM district_wide").fetchone()[0]
            ad_rows = conn.execute("SELECT COUNT(*) FROM district_wide WHERE is_aspirational_district = 1").fetchone()[0]
            # Verify dropout polarity fix: HIGH school_retention_equity must have LOWER secondary dropout than LOW
            hi_drop = conn.execute(
                "SELECT AVG(udise_dropout_secondary_girls_pct) FROM district_wide WHERE school_retention_equity_cat_cluster = 'HIGH'"
            ).fetchone()[0]
            lo_drop = conn.execute(
                "SELECT AVG(udise_dropout_secondary_girls_pct) FROM district_wide WHERE school_retention_equity_cat_cluster = 'LOW'"
            ).fetchone()[0]
        self.assertEqual(dp_rows, 765)
        self.assertGreaterEqual(ad_rows, 111)
        self.assertLess(hi_drop, lo_drop, "UDISE+ dropout polarity must be inverted so HIGH retention = lower dropout!")

    def test_cluster_quality_metrics(self):
        cat_csv = resolve_data_path("data/abp/output/abp_category_quality_metrics.csv")
        self.assertTrue(cat_csv.is_file())
        df = pd.read_csv(cat_csv)
        self.assertGreaterEqual(len(df), 25)
        self.assertTrue((df["shannon_entropy_bits"] > 1.1).all(), "All category clusters must have healthy entropy > 1.1 bits")
        self.assertTrue((df["silhouette"] > 0.45).all(), "All category 1D MiniBatchKMeans silhouettes must exceed 0.45")


class AbpMultilevelRuntimeTests(unittest.TestCase):
    """Test all 3 ABP pipelines across aspirational, non-aspirational, and pan-India scopes."""

    def test_maredumilli_block_4895_scorecard_and_trajectory(self):
        # Exact example block from user request: Maredumilli (block_lgd_code=4895, AP, PVTG!)
        res_sc = run_abp_block_scorecard_request(
            {
                "lat": 17.599071,
                "lon": 81.714515,
                "detail_level": "full",
                "include_location_codes": True,
                "sync_to_geoserver": False,
                "register_layers": False,
            }
        )
        self.assertEqual(res_sc["status"], "success")
        self.assertEqual(res_sc["matched_rows"], 1)
        gdf = gpd.read_file(res_sc["gpkg_path"])
        self.assertEqual(str(gdf.iloc[0]["abp_primary_block_lgd"]), "4895")
        self.assertEqual(gdf.iloc[0]["abp_status"], "ASPIRATIONAL_BLOCK")
        self.assertEqual(gdf.iloc[0]["abp_block_type"], "PVTG")
        self.assertIn(gdf.iloc[0]["abp_overall_cat_cluster"], {"LOW", "MEDIUM", "HIGH"})
        self.assertIn("olc_code", gdf.columns)
        self.assertIn("digipin_code", gdf.columns)

        res_tr = run_abp_block_trajectory_request(
            {
                "lat": 17.599071,
                "lon": 81.714515,
                "detail_level": "full",
                "include_kpi_deltas": True,
                "sync_to_geoserver": False,
                "register_layers": False,
            }
        )
        self.assertEqual(res_tr["status"], "success")
        self.assertEqual(res_tr["matched_rows"], 1)
        gdf_tr = gpd.read_file(res_tr["gpkg_path"])
        self.assertAlmostEqual(float(gdf_tr.iloc[0]["cs_latest"]), 70.546, places=2)
        self.assertGreater(float(gdf_tr.iloc[0]["cs_total_gain"]), 15.0)

    def test_non_aspirational_block_zero_leakage(self):
        # Ajmer (Rajasthan) is NOT an Aspirational Block — must return 0 matched rows and NOT_ASPIRATIONAL_BLOCK!
        res = run_abp_block_scorecard_request(
            {
                "state": "RAJASTHAN",
                "district": "AJMER",
                "block": "AJMER",
                "detail_level": "compact",
                "sync_to_geoserver": False,
                "register_layers": False,
            }
        )
        self.assertEqual(res["status"], "success")
        self.assertEqual(res["matched_rows"], 0)
        gdf = gpd.read_file(res["gpkg_path"])
        self.assertTrue((gdf["abp_status"] == "NOT_ASPIRATIONAL_BLOCK").all())
        self.assertTrue(gdf["abp_overall_cat_value"].isna().all())

    def test_state_and_country_rollups_with_only_aspirational_and_theme_filter(self):
        # Jharkhand districts -> only aspirational districts with health_nutrition theme filter
        res = run_abp_block_scorecard_request(
            {
                "level": "state",
                "state": "JHARKHAND",
                "granularity": "district",
                "theme": "health_nutrition",
                "only_aspirational": True,
                "sync_to_geoserver": False,
                "register_layers": False,
            }
        )
        self.assertEqual(res["status"], "success")
        self.assertGreater(res["rows"], 10)
        self.assertEqual(res["rows"], res["matched_rows"])
        gdf = gpd.read_file(res["gpkg_path"])
        self.assertIn("theme_health_nutrition_cat_cluster", gdf.columns)
        self.assertNotIn("theme_education_cat_cluster", gdf.columns)
        # Verify country-level zoom=5 rollup for trajectory (all 26 CoRE Stack states)
        res_ind = run_abp_block_trajectory_request(
            {
                "level": "country",
                "zoom": 5,
                "quarters": "2025-26",
                "sync_to_geoserver": False,
                "register_layers": False,
            }
        )
        self.assertEqual(res_ind["status"], "success")
        self.assertEqual(res_ind["output_granularity"], "state")
        self.assertGreaterEqual(res_ind["matched_rows"], 24)  # Goa has no ABP blocks

    def test_pan_india_district_profile_100_percent_coverage(self):
        # Country level -> all 26 states matched!
        res_c = run_abp_district_profile_request(
            {
                "level": "country",
                "zoom": 5,
                "detail_level": "compact",
                "sync_to_geoserver": False,
                "register_layers": False,
            }
        )
        self.assertEqual(res_c["status"], "success")
        self.assertEqual(res_c["rows"], 26)
        self.assertEqual(res_c["matched_rows"], 26)

        # State -> districts for Odisha (30/30 districts matched)
        res_o = run_abp_district_profile_request(
            {
                "level": "state",
                "state": "ODISHA",
                "granularity": "district",
                "detail_level": "clusters_only",
                "sync_to_geoserver": False,
                "register_layers": False,
            }
        )
        self.assertEqual(res_o["status"], "success")
        self.assertEqual(res_o["rows"], res_o["matched_rows"])

        # Cache hit verification
        res_o_cached = run_abp_district_profile_request(
            {
                "level": "state",
                "state": "ODISHA",
                "granularity": "district",
                "detail_level": "clusters_only",
                "use_pregenerated": True,
                "sync_to_geoserver": False,
                "register_layers": False,
            }
        )
        self.assertTrue(res_o_cached.get("cache_hit"))

    def test_django_api_and_place_dossier_and_stac_specs(self):
        factory = APIRequestFactory()
        fake_user = SimpleNamespace(is_authenticated=True, username="abp_tester", is_staff=True)
        for fn, path_str, body in (
            (
                computing_api.generate_abp_block_scorecard,
                "/api/v1/generate_abp_block_scorecard/",
                {"lat": 17.599071, "lon": 81.714515, "detail_level": "compact", "return_result": True, "sync_to_geoserver": False, "register_layers": False},
            ),
            (
                computing_api.generate_abp_block_trajectory,
                "/api/v1/generate_abp_block_trajectory/",
                {"lat": 17.599071, "lon": 81.714515, "detail_level": "compact", "return_result": True, "sync_to_geoserver": False, "register_layers": False},
            ),
            (
                computing_api.generate_abp_district_profile,
                "/api/v1/generate_abp_district_profile/",
                {"level": "state", "state": "KERALA", "granularity": "district", "detail_level": "compact", "return_result": True, "sync_to_geoserver": False, "register_layers": False},
            ),
        ):
            req = factory.post(path_str, body, format="json")
            force_authenticate(req, user=fake_user)
            resp = fn(req)
            self.assertEqual(resp.status_code, 200, f"{path_str} failed: {resp.data}")
            self.assertEqual(resp.data["result"]["status"], "success")

        # Place dossier inside Maredumilli (Aspirational Block 4895): must include all 3 ABP datasets!
        dossier_abp = _extract_multilevel_indicators_for_dossier(lat=17.599071, lon=81.714515)
        self.assertIsNotNone(dossier_abp)
        for key in ("abp_block_scorecard", "abp_block_trajectory", "abp_district_profile"):
            self.assertIn(key, dossier_abp["datasets"], f"Missing {key} in Aspirational Block place_dossier!")

        # Place dossier in non-aspirational Alappuzha (Kerala): omits sparse ABP blocks, keeps pan-India district profile!
        dossier_non = _extract_multilevel_indicators_for_dossier(lat=9.4981, lon=76.3388)
        self.assertIsNotNone(dossier_non)
        self.assertIn("abp_district_profile", dossier_non["datasets"])
        self.assertNotIn("abp_block_scorecard", dossier_non["datasets"])
        self.assertNotIn("abp_block_trajectory", dossier_non["datasets"])

        # Data catalog entries
        cat_keys = {e["key"] for e in _multilevel_catalog_entries()}
        for key in ("abp_block_scorecard", "abp_block_trajectory", "abp_district_profile"):
            self.assertIn(key, cat_keys)

        # STAC disk layer specs
        stac_names = {s["stac_layer_name"] for s in DISK_LAYER_SPECS}
        for key in ("abp_block_scorecard", "abp_block_trajectory", "abp_district_profile"):
            self.assertIn(key, stac_names)


if __name__ == "__main__":
    unittest.main(verbosity=2)
