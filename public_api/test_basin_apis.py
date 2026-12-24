"""Unit & endpoint tests for GeoPackage-backed basin/sub-basin v2 public APIs."""

import json
from pathlib import Path
import sqlite3
import tempfile
from unittest.mock import patch

from django.test import TestCase, override_settings
from rest_framework.test import APIRequestFactory

from geoadmin.models import DistrictSOI, StateSOI, TehsilSOI
from public_api.api import describe_basin_v2, list_basins_v2
from public_api.basin_index import (
    AmbiguousBasinError,
    build_basin_gpkg,
    clear_basin_index_cache,
    describe_basin_inventory,
    list_basins_inventory,
    resolve_basin_and_subbasin,
    resolve_basin_gpkg_path,
)
from public_api.inventory import UnknownLocationError, clear_inventory_caches


def _write_geojson(path: Path, features: list[dict]):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump({"type": "FeatureCollection", "features": features}, f)


def _feat(uid, bacode, sbcode, area_in_ha, wsconc=None):
    return {
        "type": "Feature",
        "properties": {
            "uid": uid,
            "bacode": bacode,
            "sbcode": sbcode,
            "area_in_ha": area_in_ha,
            "wsconc": wsconc or f"B{bacode}{sbcode}01",
        },
        "geometry": None,
    }


class BasinIndexAndAPITests(TestCase):
    def setUp(self):
        clear_basin_index_cache()
        clear_inventory_caches()
        self.tmpdir = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmpdir.cleanup)
        self.mws_dir = Path(self.tmpdir.name) / "tehsil_mws"
        self.gpkg_path = Path(self.tmpdir.name) / "pan_india_basins.gpkg"

        # Create SOI hierarchy
        self.cg = StateSOI.objects.create(state_name="Chhattisgarh", active_status=True)
        self.bastar = DistrictSOI.objects.create(
            state=self.cg, district_name="Bastar", active_status=True
        )
        self.jagdalpur = TehsilSOI.objects.create(
            district=self.bastar, tehsil_name="Jagdalpur", active_status=True
        )
        self.bakawand = TehsilSOI.objects.create(
            district=self.bastar, tehsil_name="Bakawand", active_status=False
        )

        self.up = StateSOI.objects.create(state_name="Uttar Pradesh", active_status=True)
        self.agra_d = DistrictSOI.objects.create(
            state=self.up, district_name="Agra", active_status=True
        )
        self.agra_t = TehsilSOI.objects.create(
            district=self.agra_d, tehsil_name="Agra", active_status=True
        )

        self.uk = StateSOI.objects.create(state_name="Uttarakhand", active_status=True)
        self.dehradun_d = DistrictSOI.objects.create(
            state=self.uk, district_name="Dehradun", active_status=True
        )
        self.vikasnagar = TehsilSOI.objects.create(
            district=self.dehradun_d, tehsil_name="Vikasnagar", active_status=True
        )

        self.gj = StateSOI.objects.create(state_name="Gujarat", active_status=True)
        self.anand_d = DistrictSOI.objects.create(
            state=self.gj, district_name="Anand", active_status=True
        )
        self.anand_t = TehsilSOI.objects.create(
            district=self.anand_d, tehsil_name="Anand", active_status=True
        )

        self.od = StateSOI.objects.create(state_name="Odisha", active_status=True)
        self.cuttack_d = DistrictSOI.objects.create(
            state=self.od, district_name="Cuttack", active_status=True
        )
        self.cuttack_t = TehsilSOI.objects.create(
            district=self.cuttack_d, tehsil_name="Cuttack", active_status=True
        )

        # Write fixture tehsil_mws GeoJSONs:
        # 1) Jagdalpur: 2 MWS in Godavari/Indravati (03/IND) + 1 MWS in Mahanadi/Middle (08/MAM)
        #    Note: mws "3_100" overlaps both Jagdalpur and Bakawand (tests deduplication!)
        _write_geojson(
            self.mws_dir / "chhattisgarh" / "bastar" / "jagdalpur" / "filtered_mws_bastar_jagdalpur_uid.geojson",
            [
                _feat("3_100", "03", "IND", 500.0),
                _feat("3_101", "03", "IND", 300.0),
                _feat("8_200", "08", "MAM", 200.0),
            ],
        )
        # 2) Bakawand: shares "3_100" + has "3_102" (03/IND) + "3_201" (03/GDL)
        _write_geojson(
            self.mws_dir / "chhattisgarh" / "bastar" / "bakawand" / "filtered_mws_bastar_bakawand_uid.geojson",
            [
                _feat("3_100", "03", "IND", 500.0),
                _feat("3_102", "03", "IND", 400.0),
                _feat("3_201", "03", "GDL", 600.0),
            ],
        )
        # 3) Agra: Ganga / Yamuna Middle + Yamuna Lower (tests ambiguous "Yamuna")
        _write_geojson(
            self.mws_dir / "uttar_pradesh" / "agra" / "agra" / "filtered_mws_agra_agra_uid.geojson",
            [
                _feat("2A_10", "2A", "YAM", 250.0),
                _feat("2A_11", "2A", "YAL", 350.0),
            ],
        )
        # 4) Vikasnagar: Ganga / Yamuna Upper
        _write_geojson(
            self.mws_dir / "uttarakhand" / "dehradun" / "vikasnagar" / "filtered_mws_dehradun_vikasnagar_uid.geojson",
            [
                _feat("2A_01", "2A", "YAU", 450.0),
            ],
        )
        # 5) Anand: Mahi / Mahi Lower (for ambiguous "Maha" vs Mahanadi)
        _write_geojson(
            self.mws_dir / "gujarat" / "anand" / "anand" / "filtered_mws_anand_anand_uid.geojson",
            [
                _feat("10_01", "10", "MHL", 150.0),
            ],
        )
        # 6) Cuttack: Mahanadi / Mahanadi Lower
        _write_geojson(
            self.mws_dir / "odisha" / "cuttack" / "cuttack" / "filtered_mws_cuttack_cuttack_uid.geojson",
            [
                _feat("8_01", "08", "MAL", 700.0),
            ],
        )

        self.build_stats = build_basin_gpkg(
            tehsil_mws_dir=self.mws_dir,
            output_path=self.gpkg_path,
        )

    def test_build_gpkg_valid_header_and_deduplicated_counts(self):
        self.assertEqual(self.build_stats["unmapped_codes"], [])
        self.assertEqual(self.build_stats["basin_count"], 4)  # 03, 08, 10, 2A
        self.assertEqual(self.build_stats["tehsil_files_indexed"], 6)

        conn = sqlite3.connect(str(self.gpkg_path))
        try:
            app_id = conn.execute("PRAGMA application_id").fetchone()[0]
            self.assertEqual(app_id, 0x47504B47)  # "GPKG"

            # Godavari has 4 unique MWS (3_100 counted ONCE across Jagdalpur & Bakawand)
            row = conn.execute(
                "SELECT basin_name, tehsil_count, unique_mws_count, total_area_ha "
                "FROM basins WHERE bacode = '03'"
            ).fetchone()
            self.assertEqual(row[0], "Godavari")
            self.assertEqual(row[1], 2)
            self.assertEqual(row[2], 4)
            self.assertAlmostEqual(row[3], 1800.0)  # 500 + 300 + 400 + 600
        finally:
            conn.close()

    def test_tiered_fuzzy_matching_rules(self):
        # 1. Exact name
        b, sb, info = resolve_basin_and_subbasin("Godavari", "Indravati", gpkg_path=self.gpkg_path)
        self.assertEqual((b["basin_code"], sb["sub_basin_code"]), ("03", "IND"))
        self.assertEqual(info["basin"]["match_type"], "exact")
        self.assertEqual(info["sub_basin"]["match_type"], "exact")

        # 2. Code match (including single-digit "3" -> "03")
        b, sb, info = resolve_basin_and_subbasin("3", "ind", gpkg_path=self.gpkg_path)
        self.assertEqual((b["basin_code"], sb["sub_basin_code"]), ("03", "IND"))
        self.assertEqual(info["basin"]["match_type"], "code")
        self.assertEqual(info["sub_basin"]["match_type"], "code")

        # 3. Alias + noise words stripped
        b, sb, info = resolve_basin_and_subbasin("Ganges River Basin", "Lower Yamuna", gpkg_path=self.gpkg_path)
        self.assertEqual((b["basin_code"], sb["sub_basin_code"]), ("2A", "YAL"))
        self.assertEqual(info["basin"]["match_type"], "alias")
        self.assertEqual(info["sub_basin"]["match_type"], "alias")

        # 4. High-confidence unambiguous typo
        b, sb, info = resolve_basin_and_subbasin("Godavri", "Indravti", gpkg_path=self.gpkg_path)
        self.assertEqual((b["basin_code"], sb["sub_basin_code"]), ("03", "IND"))
        self.assertEqual(info["basin"]["match_type"], "fuzzy")
        self.assertEqual(info["sub_basin"]["match_type"], "fuzzy")
        self.assertGreaterEqual(info["basin"]["score"], 0.84)

        # 5. Sub-basin alone resolves parent basin automatically
        b, sb, info = resolve_basin_and_subbasin(None, "Indravti", gpkg_path=self.gpkg_path)
        self.assertEqual(b["basin_code"], "03")
        self.assertEqual(sb["sub_basin_code"], "IND")
        self.assertEqual(info["basin"]["match_type"], "inferred_from_sub_basin")

        # 6. Ambiguous sub-basin ("Yamuna" matches Upper, Middle, Lower)
        with self.assertRaises(AmbiguousBasinError) as ctx:
            resolve_basin_and_subbasin(None, "Yamuna", gpkg_path=self.gpkg_path)
        self.assertEqual(len(ctx.exception.candidates), 3)
        self.assertIn("Yamuna", str(ctx.exception))

        # 7. Ambiguous basin ("Maha" vs Mahanadi & Mahi)
        with self.assertRaises(AmbiguousBasinError) as ctx:
            resolve_basin_and_subbasin("Maha", None, gpkg_path=self.gpkg_path)
        cand_codes = {c["code"] for c in ctx.exception.candidates}
        self.assertEqual(cand_codes, {"08", "10"})

        # 8. Sub-basin belonging to another basin gives a clear error
        with self.assertRaises(UnknownLocationError) as ctx:
            resolve_basin_and_subbasin("Ganga", "Indravati", gpkg_path=self.gpkg_path)
        self.assertIn("Godavari", str(ctx.exception))
        self.assertIn("Ganga", str(ctx.exception))

        # 9. Completely unknown query
        with self.assertRaises(UnknownLocationError):
            resolve_basin_and_subbasin("Atlantis", None, gpkg_path=self.gpkg_path)

    def test_list_basins_inventory(self):
        full = list_basins_inventory(gpkg_path=self.gpkg_path)
        self.assertEqual(full["basin_count"], 4)
        self.assertIn("basin_field_hints", full)
        self.assertTrue(all("sub_basins" in b for b in full["basins"]))

        top_only = list_basins_inventory(include_sub_basins=False, gpkg_path=self.gpkg_path)
        self.assertEqual(top_only["basin_count"], 4)
        self.assertTrue(all("sub_basins" not in b for b in top_only["basins"]))

    def test_resolve_gpkg_path_supports_data_basins_fallback(self):
        alt_dir = Path(self.tmpdir.name) / "alt_data"
        alt_gpkg = alt_dir / "basins" / "pan_india_basins.gpkg"
        alt_gpkg.parent.mkdir(parents=True, exist_ok=True)
        alt_gpkg.write_bytes(b"placeholder")
        with override_settings(DATA_DIR=str(alt_dir), PAN_INDIA_BASINS_GPKG_PATH=""):
            resolved = resolve_basin_gpkg_path()
            self.assertEqual(resolved, str(alt_gpkg))

    def test_describe_basin_partial_overlap_compact_mode_and_mws_pagination(self):
        # Compact profile mode: include_tehsils=False omits tehsils array
        compact = describe_basin_inventory(
            basin_query="Godavri",
            include_tehsils=False,
            gpkg_path=self.gpkg_path,
        )
        self.assertEqual(compact["basin_code"], "03")
        self.assertEqual(compact["basin_name"], "Godavari")
        self.assertEqual(compact["tehsil_count"], 2)
        self.assertEqual(compact["unique_mws_count"], 4)
        self.assertNotIn("tehsils", compact)
        self.assertEqual(compact["match_info"]["basin"]["match_type"], "fuzzy")

        # Partial overlap: Jagdalpur has 2 of 3 MWS in Godavari/Indravati (66.67%)
        res = describe_basin_inventory(
            sub_basin_query="Indravati",
            include_mws=True,
            limit=2,
            offset=0,
            gpkg_path=self.gpkg_path,
        )
        self.assertEqual(res["basin_code"], "03")
        self.assertEqual(res["sub_basin_code"], "IND")
        self.assertEqual(res["tehsil_count"], 2)
        self.assertEqual(res["unique_mws_count"], 3)  # 3_100, 3_101, 3_102
        self.assertAlmostEqual(res["total_area_ha"], 1200.0)

        by_tehsil = {t["tehsil"]: t for t in res["tehsils"]}
        self.assertEqual(by_tehsil["Jagdalpur"]["mws_count_in_basin"], 2)
        self.assertEqual(by_tehsil["Jagdalpur"]["total_tehsil_mws_count"], 3)
        self.assertAlmostEqual(by_tehsil["Jagdalpur"]["mws_share_pct"], 66.67)
        self.assertEqual(by_tehsil["Jagdalpur"]["tehsil_id"], self.jagdalpur.id)
        self.assertTrue(by_tehsil["Jagdalpur"]["app_enabled"])
        self.assertFalse(by_tehsil["Bakawand"]["app_enabled"])

        # Pagination: page 1 returns 2 of 3 deduplicated MWS; "3_100" lists both tehsils
        self.assertEqual(len(res["mws"]), 2)
        self.assertTrue(res["mws_pagination"]["has_more"])
        self.assertEqual(res["mws_pagination"]["next_offset"], 2)
        mws_3_100 = next(m for m in res["mws"] if m["mws_id"] == "3_100")
        self.assertEqual(len(mws_3_100["tehsil_paths"]), 2)

        # Page 2 returns remaining 1 MWS
        page2 = describe_basin_inventory(
            sub_basin_query="Indravati",
            include_mws=True,
            limit=2,
            offset=2,
            gpkg_path=self.gpkg_path,
        )
        self.assertEqual(len(page2["mws"]), 1)
        self.assertFalse(page2["mws_pagination"]["has_more"])
        self.assertIsNone(page2["mws_pagination"]["next_offset"])

    def test_state_filter_scopes_tehsils_and_mws(self):
        res = describe_basin_inventory(
            basin_query="Ganga",
            state_name="Uttarakhand",
            include_mws=True,
            gpkg_path=self.gpkg_path,
        )
        self.assertEqual(res["state_filter"], "Uttarakhand")
        self.assertEqual(res["tehsil_count"], 1)
        self.assertEqual(res["tehsils"][0]["tehsil"], "Vikasnagar")
        self.assertEqual(res["unique_mws_count"], 1)
        self.assertEqual(res["mws"][0]["mws_id"], "2A_01")

    @patch("utilities.auth_check_decorator.validate_api_key", return_value=(True, None))
    def test_http_endpoints_and_error_codes(self, _mock_auth):
        rf = APIRequestFactory()

        with override_settings(PAN_INDIA_BASINS_GPKG_PATH=str(self.gpkg_path)):
            # list_basins 200 (pure catalog)
            req = rf.get("/api/v2/list_basins/", {"include_sub_basins": "false"}, HTTP_X_API_KEY="k")
            resp = list_basins_v2(req)
            self.assertEqual(resp.status_code, 200)
            self.assertEqual(resp.data["status"], "success")
            self.assertEqual(resp.data["data"]["basin_count"], 4)
            self.assertNotIn("sub_basins", resp.data["data"]["basins"][0])

            # describe_basin 400 when neither basin nor sub_basin passed
            req = rf.get("/api/v2/describe_basin/", HTTP_X_API_KEY="k")
            resp = describe_basin_v2(req)
            self.assertEqual(resp.status_code, 400)

            # describe_basin 400 on path traversal
            req = rf.get("/api/v2/describe_basin/", {"basin": "../etc"}, HTTP_X_API_KEY="k")
            resp = describe_basin_v2(req)
            self.assertEqual(resp.status_code, 400)

            # describe_basin 404 AMBIGUOUS_LOCATION on basin "Maha"
            req = rf.get("/api/v2/describe_basin/", {"basin": "Maha"}, HTTP_X_API_KEY="k")
            resp = describe_basin_v2(req)
            self.assertEqual(resp.status_code, 404)
            self.assertEqual(resp.data["code"], "AMBIGUOUS_LOCATION")
            self.assertIn("candidates", resp.data["details"])

            # describe_basin 200 compact mode (include_tehsils=false)
            req = rf.get(
                "/api/v2/describe_basin/",
                {"basin": "Godavri", "include_tehsils": "false"},
                HTTP_X_API_KEY="k",
            )
            resp = describe_basin_v2(req)
            self.assertEqual(resp.status_code, 200)
            self.assertEqual(resp.data["data"]["basin_name"], "Godavari")
            self.assertNotIn("tehsils", resp.data["data"])

            # describe_basin 200 with fuzzy sub_basin & dataset flag
            req = rf.get(
                "/api/v2/describe_basin/",
                {"sub_basin": "Indravti", "dataset": "croppingintensity_annual", "include_mws": "true"},
                HTTP_X_API_KEY="k",
            )
            resp = describe_basin_v2(req)
            self.assertEqual(resp.status_code, 200)
            data = resp.data["data"]
            self.assertEqual(data["basin_name"], "Godavari")
            self.assertEqual(data["sub_basin_name"], "Indravati")
            self.assertEqual(data["unique_mws_count"], 3)
            self.assertIn("datasets", data["tehsils"][0])
            self.assertIn("croppingintensity_annual", data["tehsils"][0]["datasets"])
            self.assertIn("mws", data)

            # describe_basin 404 AMBIGUOUS_LOCATION on "Yamuna"
            req = rf.get("/api/v2/describe_basin/", {"sub_basin": "Yamuna"}, HTTP_X_API_KEY="k")
            resp = describe_basin_v2(req)
            self.assertEqual(resp.status_code, 404)
            self.assertEqual(resp.data["code"], "AMBIGUOUS_LOCATION")

        # Missing GPKG -> 503 BASIN_INDEX_UNAVAILABLE
        missing_path = str(Path(self.tmpdir.name) / "missing.gpkg")
        with override_settings(PAN_INDIA_BASINS_GPKG_PATH=missing_path):
            req = rf.get("/api/v2/list_basins/", HTTP_X_API_KEY="k")
            resp = list_basins_v2(req)
            self.assertEqual(resp.status_code, 503)
            self.assertEqual(resp.data["code"], "BASIN_INDEX_UNAVAILABLE")

    def test_openapi_schemas_registered(self):
        from public_api.swagger_schemas import (
            describe_basin_schema_v2,
            list_basins_schema_v2,
        )

        self.assertEqual(list_basins_schema_v2["operation_id"], "list_basins_v2")
        self.assertEqual(list_basins_schema_v2["tags"], ["Dataset APIs v2"])
        self.assertEqual(describe_basin_schema_v2["operation_id"], "describe_basin_v2")
        self.assertEqual(describe_basin_schema_v2["tags"], ["Dataset APIs v2"])
