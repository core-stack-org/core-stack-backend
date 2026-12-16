"""Unit & endpoint tests for POST /api/v2/batch_lookup_by_latlon/."""

import json
from pathlib import Path
import tempfile
from unittest.mock import patch

from django.test import SimpleTestCase, override_settings
from rest_framework.test import APIRequestFactory
from shapely.geometry import box, mapping

from public_api.api import batch_lookup_by_latlon_v2
from public_api.batch_lookup import (
    MAX_BATCH_POINTS,
    clear_batch_lookup_caches,
    execute_batch_latlon_lookup,
)


def _write_fc(path: Path, features: list[dict]):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump({"type": "FeatureCollection", "features": features}, f)


def _poly_feat(minx, miny, maxx, maxy, props):
    return {
        "type": "Feature",
        "properties": props,
        "geometry": mapping(box(minx, miny, maxx, maxy)),
    }


class BatchLookupByLatLonTests(SimpleTestCase):
    def setUp(self):
        clear_batch_lookup_caches()
        self.tmpdir = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmpdir.cleanup)
        self.root = Path(self.tmpdir.name)
        self.soi_path = self.root / "soi_tehsil.geojson"
        self.mws_dir = self.root / "tehsil_mws"

        # Two adjacent tehsils:
        # Tehsil A (Mandalgarh): lon [75.0, 75.2], lat [25.0, 25.2]
        # Tehsil B (Kotda):      lon [75.2, 75.4], lat [25.0, 25.2]
        _write_fc(
            self.soi_path,
            [
                _poly_feat(
                    75.0,
                    25.0,
                    75.2,
                    25.2,
                    {"STATE": "Rajasthan", "District": "Bhilwara", "TEHSIL": "Mandalgarh"},
                ),
                _poly_feat(
                    75.2,
                    25.0,
                    75.4,
                    25.2,
                    {"STATE": "Rajasthan", "District": "Udaipur", "TEHSIL": "Kotda"},
                ),
            ],
        )

        # Local tehsil_mws for Mandalgarh (2 MWS polygons) & Kotda (1 MWS polygon)
        _write_fc(
            self.mws_dir / "rajasthan" / "bhilwara" / "mandalgarh" / "filtered_mws_bhilwara_mandalgarh_uid.geojson",
            [
                _poly_feat(
                    75.0,
                    25.0,
                    75.1,
                    25.2,
                    {"uid": "12_1001", "bacode": "2A", "sbcode": "BAN", "wsconc": "B2ABAN01", "area_in_ha": 500.0},
                ),
                _poly_feat(
                    75.1,
                    25.0,
                    75.2,
                    25.2,
                    {"uid": "12_1002", "bacode": "2A", "sbcode": "CHU", "wsconc": "B2ACHU02", "area_in_ha": 420.0},
                ),
            ],
        )
        _write_fc(
            self.mws_dir / "rajasthan" / "udaipur" / "kotda" / "filtered_mws_udaipur_kotda_uid.geojson",
            [
                _poly_feat(
                    75.2,
                    25.0,
                    75.4,
                    25.2,
                    {"uid": "11_2001", "bacode": "11", "sbcode": "SAU", "wsconc": "B11SAU01", "area_in_ha": 610.0},
                ),
            ],
        )

        # Build 40 synthetic waterbody polygons in Mandalgarh (exercises STRtree pruning branch > 30)
        self.mandalgarh_wbs = {
            "type": "FeatureCollection",
            "features": [
                _poly_feat(
                    75.01 + (i % 8) * 0.02,
                    25.01 + (i // 8) * 0.03,
                    75.015 + (i % 8) * 0.02,
                    25.015 + (i // 8) * 0.03,
                    {"UID": f"WB_{i:02d}", "MWS_UID": "12_1001", "area_ored": 2.5 + i},
                )
                for i in range(40)
            ],
        }

    def test_batch_resolves_admin_mws_basin_waterbodies_and_caches_tehsils(self):
        wb_calls = []

        def _fake_wb_fetch(state, district, block, layer="waterbody", max_features=10000):
            wb_calls.append((state, district, block))
            if block == "Mandalgarh":
                return self.mandalgarh_wbs
            from waterrejuvenation.utils import WaterbodyLayerNotFoundError
            raise WaterbodyLayerNotFoundError(layers=[f"wb:{block}"])

        points = [
            # Inside WB_00 (75.01..75.015, 25.01..25.015) -> distance_m == 0.0
            {"id": "inside_wb", "latitude": 25.012345, "longitude": 75.012345},
            # Second point in Mandalgarh (MWS 12_1002)
            {"id": "m2", "latitude": 25.15, "longitude": 75.15},
            # Point in Kotda (waterbodies missing -> partial status)
            {"id": "kotda_1", "latitude": 25.1, "longitude": 75.3},
            # Out of SOI boundary -> per-point error
            {"id": "ocean", "latitude": 0.0, "longitude": 0.0},
            # Malformed coordinate -> per-point error without failing batch
            {"id": "bad", "latitude": "abc", "longitude": 75.1},
        ]

        with patch("public_api.batch_lookup.PRECOMPUTED_TEHSIL_WATERSHED_DIR", self.mws_dir), patch(
            "waterrejuvenation.utils.get_waterbody_geometries_data",
            side_effect=_fake_wb_fetch,
        ):
            res = execute_batch_latlon_lookup(
                {
                    "points": points,
                    "include": ["admin", "mws", "basin", "waterbodies"],
                    "waterbody_limit": 3,
                },
                soi_path=str(self.soi_path),
            )
            # Only 1 waterbody fetch per distinct tehsil (NOT 1 per point!)
            self.assertEqual(len(wb_calls), 2)

            # Second call hits LRU cache for Mandalgarh waterbodies!
            execute_batch_latlon_lookup(
                {
                    "points": [{"id": "cached", "latitude": 25.012345, "longitude": 75.012345}],
                    "include": ["admin", "mws", "waterbodies"],
                    "waterbody_limit": 2,
                },
                soi_path=str(self.soi_path),
            )
            self.assertEqual(len(wb_calls), 2)

        self.assertEqual(res["total_points"], 5)
        self.assertEqual(res["resolved_count"], 3)
        self.assertEqual(res["error_count"], 2)
        self.assertEqual(res["tehsils_touched"], 2)
        self.assertIn("waterbody_units", res)

        by_id = {r["id"]: r for r in res["results"]}
        # Order preserved
        self.assertEqual([r["id"] for r in res["results"]], ["inside_wb", "m2", "kotda_1", "ocean", "bad"])

        # Point 1: full resolution + inside WB_00 (distance 0) + 6-decimal coords
        p1 = by_id["inside_wb"]
        self.assertEqual(p1["status"], "ok")
        self.assertEqual(p1["latitude"], 25.012345)
        self.assertEqual(p1["longitude"], 75.012345)
        self.assertEqual(p1["admin"]["Tehsil"], "Mandalgarh")
        self.assertEqual(p1["mws_id"], "12_1001")
        self.assertEqual(p1["basin"]["basin_name"], "Ganga")
        self.assertEqual(p1["basin"]["sub_basin_name"], "Banas")
        self.assertEqual(len(p1["waterbodies"]), 3)
        self.assertEqual(p1["waterbodies"][0]["UID"], "WB_00")
        self.assertEqual(p1["waterbodies"][0]["distance_m"], 0.0)
        # Sorted by ascending geodesic distance
        dists = [w["distance_m"] for w in p1["waterbodies"]]
        self.assertEqual(dists, sorted(dists))

        # Point 2: MWS 12_1002 -> Ganga / Chambal Upper
        p2 = by_id["m2"]
        self.assertEqual(p2["status"], "ok")
        self.assertEqual(p2["mws_id"], "12_1002")
        self.assertEqual(p2["basin"]["sub_basin_name"], "Chambal Upper")

        # Point 3: Kotda -> admin + mws + basin OK, waterbodies missing -> partial
        p3 = by_id["kotda_1"]
        self.assertEqual(p3["status"], "partial")
        self.assertEqual(p3["mws_id"], "11_2001")
        self.assertEqual(p3["basin"]["basin_name"], "Sabarmati")
        self.assertIsNone(p3["waterbodies"])
        self.assertEqual(p3["errors"]["waterbodies"]["code"], "DATA_NOT_GENERATED")

        # Point 4 & 5: per-point errors
        self.assertEqual(by_id["ocean"]["status"], "error")
        self.assertEqual(by_id["ocean"]["code"], "UNKNOWN_LOCATION")
        self.assertEqual(by_id["bad"]["status"], "error")
        self.assertEqual(by_id["bad"]["code"], "INVALID_COORDINATES")

    def test_wfs_multipoint_fallback_batches_admin_lookup(self):
        wfs_fc = {
            "type": "FeatureCollection",
            "features": [
                _poly_feat(
                    75.0,
                    25.0,
                    75.2,
                    25.2,
                    {"STATE": "Rajasthan", "District": "Bhilwara", "TEHSIL": "Mandalgarh"},
                )
            ],
        }
        with patch("public_api.batch_lookup._resolve_local_soi_path", return_value=None), patch(
            "public_api.batch_lookup.wfs_get_features", return_value=wfs_fc
        ) as mock_wfs:
            res = execute_batch_latlon_lookup(
                {
                    "points": [
                        {"lat": 25.05, "lon": 75.05},
                        {"lat": 25.10, "lon": 75.10},
                        {"lat": 25.15, "lon": 75.15},
                    ],
                    "include": ["admin"],
                }
            )
            # 3 points -> 1 single batched MULTIPOINT WFS call!
            self.assertEqual(mock_wfs.call_count, 1)
            self.assertIn("MULTIPOINT", mock_wfs.call_args.kwargs["cql_filter"])
            self.assertEqual(res["resolved_count"], 3)
            self.assertTrue(all(r["admin"]["Tehsil"] == "Mandalgarh" for r in res["results"]))

    @patch("utilities.auth_check_decorator.validate_api_key", return_value=(True, None))
    def test_http_post_endpoint_validation_and_precision(self, _mock_auth):
        rf = APIRequestFactory()

        # GET -> 405
        req = rf.get("/api/v2/batch_lookup_by_latlon/", HTTP_X_API_KEY="k")
        resp = batch_lookup_by_latlon_v2(req)
        self.assertEqual(resp.status_code, 405)

        # Empty points -> 400
        req = rf.post(
            "/api/v2/batch_lookup_by_latlon/",
            data=json.dumps({"points": []}),
            content_type="application/json",
            HTTP_X_API_KEY="k",
        )
        resp = batch_lookup_by_latlon_v2(req)
        self.assertEqual(resp.status_code, 400)

        # > MAX_BATCH_POINTS -> 400
        too_many = [{"latitude": 25.1, "longitude": 75.1}] * (MAX_BATCH_POINTS + 1)
        req = rf.post(
            "/api/v2/batch_lookup_by_latlon/",
            data=json.dumps({"points": too_many}),
            content_type="application/json",
            HTTP_X_API_KEY="k",
        )
        resp = batch_lookup_by_latlon_v2(req)
        self.assertEqual(resp.status_code, 400)

        # Invalid include -> 400
        req = rf.post(
            "/api/v2/batch_lookup_by_latlon/",
            data=json.dumps({"points": [{"latitude": 25.1, "longitude": 75.1}], "include": ["bogus"]}),
            content_type="application/json",
            HTTP_X_API_KEY="k",
        )
        resp = batch_lookup_by_latlon_v2(req)
        self.assertEqual(resp.status_code, 400)

        # Valid POST preserves 6-decimal coordinates after JSON rendering!
        with override_settings(SOI_TEHSIL_BATCH_PATH=str(self.soi_path)), patch(
            "public_api.batch_lookup.PRECOMPUTED_TEHSIL_WATERSHED_DIR", self.mws_dir
        ):
            req = rf.post(
                "/api/v2/batch_lookup_by_latlon/",
                data=json.dumps(
                    {
                        "points": [
                            {"id": "p1", "latitude": 25.123456, "longitude": 75.054321},
                        ],
                        "include": ["admin", "mws", "basin"],
                    }
                ),
                content_type="application/json",
                HTTP_X_API_KEY="k",
            )
            resp = batch_lookup_by_latlon_v2(req)
            self.assertEqual(resp.status_code, 200)
            resp.render()
            rendered = json.loads(resp.content.decode("utf-8"))
            self.assertEqual(rendered["status"], "success")
            row = rendered["data"]["results"][0]
            self.assertEqual(row["latitude"], 25.123456)
            self.assertEqual(row["longitude"], 75.054321)
            self.assertEqual(row["mws_id"], "12_1001")
            self.assertEqual(row["basin"]["sub_basin_code"], "BAN")
