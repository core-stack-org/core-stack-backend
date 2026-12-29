"""Unit & endpoint tests for per-entity GET + POST batch lat/lon v2 routes."""

import json
from pathlib import Path
import tempfile
from unittest.mock import patch

from django.test import SimpleTestCase, override_settings
from rest_framework.test import APIRequestFactory
from shapely.geometry import box, mapping

from public_api.api import (
    get_admin_details_by_lat_lon_v2,
    get_mws_by_lat_lon_v2,
    get_village_by_lat_lon_v2,
)
from public_api.batch_lookup import (
    MAX_BATCH_POINTS,
    batch_lookup_admin_by_latlon,
    batch_lookup_mws_by_latlon,
    batch_lookup_village_by_latlon,
    batch_lookup_waterbodies_by_latlon,
    clear_batch_lookup_caches,
)
from public_api.views import canonicalize_soi_state_name, get_mws_id_by_lat_lon
from waterrejuvenation.api import get_waterbodies_by_latlon_v2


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


class PerEntityBatchLookupTests(SimpleTestCase):
    def setUp(self):
        clear_batch_lookup_caches()
        self.tmpdir = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmpdir.cleanup)
        self.root = Path(self.tmpdir.name)
        self.soi_path = self.root / "soi_tehsil.geojson"
        self.mws_dir = self.root / "tehsil_mws"

        # Two adjacent tehsils + one Chhattisgarh tehsil with raw SOI typo ("CHHATISGARH")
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
                _poly_feat(
                    81.5,
                    21.0,
                    81.8,
                    21.3,
                    {"STATE": "CHHATISGARH", "District": "RAIPUR", "TEHSIL": "RAIPUR"},
                ),
            ],
        )

        # Local tehsil_mws for Mandalgarh & Kotda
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

        # Synthetic village polygons for Mandalgarh
        self.mandalgarh_villages = {
            "type": "FeatureCollection",
            "features": [
                _poly_feat(
                    75.0,
                    25.0,
                    75.1,
                    25.2,
                    {"vill_ID": "97412", "vill_name": "Kachhola"},
                ),
                _poly_feat(
                    75.1,
                    25.0,
                    75.2,
                    25.2,
                    {"vill_ID": "97413", "vill_name": "Bijoliya"},
                ),
            ],
        }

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

    def test_canonicalize_soi_state_typos(self):
        self.assertEqual(canonicalize_soi_state_name("CHHATISGARH"), "Chhattisgarh")
        self.assertEqual(canonicalize_soi_state_name("chhatisgarh"), "Chhattisgarh")
        self.assertEqual(canonicalize_soi_state_name("ORISSA"), "Odisha")
        self.assertEqual(canonicalize_soi_state_name("Rajasthan"), "Rajasthan")

        res = batch_lookup_admin_by_latlon(
            {"points": [{"id": "cg", "latitude": 21.15, "longitude": 81.65}]},
            soi_path=str(self.soi_path),
        )
        self.assertEqual(res["results"][0]["status"], "ok")
        self.assertEqual(res["results"][0]["admin_details"]["State"], "Chhattisgarh")

    def test_batch_admin_and_wfs_multipoint_fallback(self):
        wfs_fc = {
            "type": "FeatureCollection",
            "features": [
                _poly_feat(
                    75.0,
                    25.0,
                    75.2,
                    25.2,
                    {"STATE": "CHHATISGARH", "District": "Bhilwara", "TEHSIL": "Mandalgarh"},
                )
            ],
        }
        with patch("public_api.batch_lookup._resolve_local_soi_path", return_value=None), patch(
            "public_api.batch_lookup.wfs_get_features", return_value=wfs_fc
        ) as mock_wfs:
            res = batch_lookup_admin_by_latlon(
                {
                    "points": [
                        {"lat": 25.05, "lon": 75.05},
                        {"lat": 25.10, "lon": 75.10},
                        {"lat": 0.0, "lon": 0.0},
                    ]
                }
            )
            self.assertEqual(mock_wfs.call_count, 1)
            self.assertIn("MULTIPOINT", mock_wfs.call_args.kwargs["cql_filter"])
            self.assertEqual(res["resolved_count"], 2)
            self.assertEqual(res["error_count"], 1)
            self.assertEqual(res["results"][0]["admin_details"]["State"], "Chhattisgarh")
            self.assertEqual(res["results"][2]["code"], "UNKNOWN_LOCATION")

    def test_batch_mws_prioritizes_local_pan_india_fgb_over_geoserver(self):
        # When local tehsil_mws is absent, Pan-India FGB is queried FIRST (0 GeoServer calls)
        missing_mws_dir = self.root / "no_tehsil_mws"
        fake_fgb_hits = {
            0: {"mws_id": "3_55555", "bacode": "03", "sbcode": "GDU", "watershed_code": "B03GDU01"}
        }
        with patch("public_api.batch_lookup.PRECOMPUTED_TEHSIL_WATERSHED_DIR", missing_mws_dir), patch(
            "public_api.batch_lookup._lookup_mws_bucket_from_pan_india_fgb",
            return_value=fake_fgb_hits,
        ) as mock_fgb, patch(
            "public_api.batch_lookup._get_remote_tehsil_mws_tree"
        ) as mock_remote:
            res = batch_lookup_mws_by_latlon(
                {
                    "points": [
                        {"id": "aurangabad_mh", "latitude": 25.05, "longitude": 75.05},
                        {"id": "bad", "latitude": "abc", "longitude": 75.1},
                    ]
                },
                soi_path=str(self.soi_path),
            )
            self.assertEqual(mock_fgb.call_count, 1)
            self.assertEqual(mock_remote.call_count, 0)
            self.assertEqual(res["resolved_count"], 1)
            self.assertEqual(res["error_count"], 1)
            row = res["results"][0]
            self.assertEqual(row["status"], "ok")
            self.assertEqual(row["mws_id"], "3_55555")
            self.assertEqual(row["basin"]["basin_name"], "Godavari")
            self.assertEqual(row["basin"]["sub_basin_code"], "GDU")
            self.assertEqual(res["results"][1]["code"], "INVALID_COORDINATES")

    def test_single_mws_lookup_prioritizes_fgb_over_geoserver(self):
        with patch(
            "public_api.views.get_location_info_by_lat_lon",
            return_value={"State": "Maharashtra", "District": "Aurangabad", "Tehsil": "Aurangabad"},
        ), patch(
            "public_api.views.lookup_mws_uid_from_fgb",
            return_value="3_99999",
        ) as mock_fgb, patch(
            "public_api.views.wfs_get_features"
        ) as mock_wfs:
            out = get_mws_id_by_lat_lon(75.3433, 19.8762)
            self.assertEqual(mock_fgb.call_count, 1)
            self.assertEqual(mock_wfs.call_count, 0)
            self.assertEqual(out["mws_id"], "3_99999")
            self.assertEqual(out["State"], "Maharashtra")

    def test_batch_village_resolves_and_caches_per_tehsil(self):
        village_calls = []

        def _fake_village_fetch(state, district, tehsil):
            village_calls.append((state, district, tehsil))
            if tehsil == "mandalgarh":
                return True, self.mandalgarh_villages
            return False, "Village layer not found"

        with patch("public_api.batch_lookup.get_village_geometries_data", side_effect=_fake_village_fetch):
            res = batch_lookup_village_by_latlon(
                {
                    "points": [
                        {"id": "v1", "latitude": 25.05, "longitude": 75.05},
                        {"id": "v2", "latitude": 25.15, "longitude": 75.15},
                        {"id": "kotda_missing", "latitude": 25.10, "longitude": 75.30},
                        {"id": "ocean", "latitude": 0.0, "longitude": 0.0},
                    ]
                },
                soi_path=str(self.soi_path),
            )
            # Only 1 fetch per distinct tehsil
            self.assertEqual(len(village_calls), 2)

            # Second call hits LRU cache for Mandalgarh
            batch_lookup_village_by_latlon(
                {"points": [{"id": "v3", "latitude": 25.05, "longitude": 75.05}]},
                soi_path=str(self.soi_path),
            )
            self.assertEqual(len(village_calls), 2)

        by_id = {r["id"]: r for r in res["results"]}
        self.assertEqual(res["resolved_count"], 2)
        self.assertEqual(res["error_count"], 2)
        self.assertEqual(by_id["v1"]["village_id"], "97412")
        self.assertEqual(by_id["v1"]["village_name"], "Kachhola")
        self.assertEqual(by_id["v2"]["village_id"], "97413")
        self.assertEqual(by_id["v2"]["village_name"], "Bijoliya")
        self.assertEqual(by_id["kotda_missing"]["status"], "error")
        self.assertEqual(by_id["kotda_missing"]["code"], "LAYER_NOT_PUBLISHED")
        self.assertEqual(by_id["ocean"]["code"], "UNKNOWN_LOCATION")

    def test_batch_waterbodies_resolves_and_caches_per_tehsil(self):
        wb_calls = []

        def _fake_wb_fetch(state, district, block, layer="waterbody", max_features=10000):
            wb_calls.append((state, district, block))
            if block == "Mandalgarh":
                return self.mandalgarh_wbs
            from waterrejuvenation.utils import WaterbodyLayerNotFoundError
            raise WaterbodyLayerNotFoundError(layers=[f"wb:{block}"])

        with patch("waterrejuvenation.utils.get_waterbody_geometries_data", side_effect=_fake_wb_fetch):
            res = batch_lookup_waterbodies_by_latlon(
                {
                    "points": [
                        {"id": "inside_wb", "latitude": 25.012345, "longitude": 75.012345},
                        {"id": "m2", "latitude": 25.15, "longitude": 75.15},
                        {"id": "kotda_1", "latitude": 25.10, "longitude": 75.30},
                    ],
                    "limit": 3,
                },
                soi_path=str(self.soi_path),
            )
            self.assertEqual(len(wb_calls), 2)

            # Second call hits LRU cache for Mandalgarh
            batch_lookup_waterbodies_by_latlon(
                {"points": [{"id": "cached", "latitude": 25.012345, "longitude": 75.012345}], "limit": 2},
                soi_path=str(self.soi_path),
            )
            self.assertEqual(len(wb_calls), 2)

        by_id = {r["id"]: r for r in res["results"]}
        self.assertEqual(res["resolved_count"], 2)
        self.assertEqual(res["error_count"], 1)
        self.assertIn("waterbody_units", res)
        p1 = by_id["inside_wb"]
        self.assertEqual(p1["status"], "ok")
        self.assertEqual(p1["latitude"], 25.012345)
        self.assertEqual(p1["waterbodies"][0]["UID"], "WB_00")
        self.assertEqual(p1["waterbodies"][0]["distance_m"], 0.0)
        dists = [w["distance_m"] for w in p1["waterbodies"]]
        self.assertEqual(dists, sorted(dists))
        self.assertEqual(by_id["kotda_1"]["status"], "error")
        self.assertEqual(by_id["kotda_1"]["code"], "DATA_NOT_GENERATED")

    @patch("utilities.auth_check_decorator.validate_api_key", return_value=(True, None))
    def test_http_endpoints_get_and_post_precision_and_validation(self, _mock_auth):
        rf = APIRequestFactory()

        # Validation: empty points & > MAX_BATCH_POINTS -> 400
        for view_fn, url in (
            (get_admin_details_by_lat_lon_v2, "/api/v2/get_admin_details_by_latlon/"),
            (get_mws_by_lat_lon_v2, "/api/v2/get_mwsid_by_latlon/"),
            (get_village_by_lat_lon_v2, "/api/v2/get_villageid_by_latlon/"),
            (get_waterbodies_by_latlon_v2, "/api/v2/get_waterbodies_by_latlon/"),
        ):
            req = rf.post(url, data=json.dumps({"points": []}), content_type="application/json", HTTP_X_API_KEY="k")
            self.assertEqual(view_fn(req).status_code, 400)

            too_many = [{"latitude": 25.1, "longitude": 75.1}] * (MAX_BATCH_POINTS + 1)
            req = rf.post(url, data=json.dumps({"points": too_many}), content_type="application/json", HTTP_X_API_KEY="k")
            self.assertEqual(view_fn(req).status_code, 400)

        with override_settings(SOI_TEHSIL_BATCH_PATH=str(self.soi_path)), patch(
            "public_api.batch_lookup.PRECOMPUTED_TEHSIL_WATERSHED_DIR", self.mws_dir
        ), patch(
            "public_api.batch_lookup.get_village_geometries_data",
            return_value=(True, self.mandalgarh_villages),
        ), patch(
            "public_api.batch_lookup.get_location_info_by_lat_lon",
            return_value={"State": "Rajasthan", "District": "Bhilwara", "Tehsil": "Mandalgarh"},
        ), patch(
            "waterrejuvenation.utils.get_waterbody_geometries_data",
            return_value=self.mandalgarh_wbs,
        ):
            # 1. Single GET village lookup
            req = rf.get(
                "/api/v2/get_villageid_by_latlon/",
                {"latitude": "25.05", "longitude": "75.05"},
                HTTP_X_API_KEY="k",
            )
            resp = get_village_by_lat_lon_v2(req)
            self.assertEqual(resp.status_code, 200)
            self.assertEqual(resp.data["data"]["village_details"]["village_id"], "97412")
            self.assertEqual(resp.data["data"]["village_details"]["village_name"], "Kachhola")

            # 2. POST admin preserves 6-decimal coordinates
            req = rf.post(
                "/api/v2/get_admin_details_by_latlon/",
                data=json.dumps({"points": [{"id": "p1", "latitude": 25.123456, "longitude": 75.054321}]}),
                content_type="application/json",
                HTTP_X_API_KEY="k",
            )
            resp = get_admin_details_by_lat_lon_v2(req)
            self.assertEqual(resp.status_code, 200)
            resp.render()
            rendered = json.loads(resp.content.decode("utf-8"))
            self.assertEqual(rendered["data"]["results"][0]["latitude"], 25.123456)
            self.assertEqual(rendered["data"]["results"][0]["admin_details"]["Tehsil"], "Mandalgarh")

            # 3. POST MWS preserves 6-decimal coordinates + includes basin
            req = rf.post(
                "/api/v2/get_mwsid_by_latlon/",
                data=json.dumps({"points": [{"id": "p1", "latitude": 25.123456, "longitude": 75.054321}]}),
                content_type="application/json",
                HTTP_X_API_KEY="k",
            )
            resp = get_mws_by_lat_lon_v2(req)
            self.assertEqual(resp.status_code, 200)
            resp.render()
            rendered = json.loads(resp.content.decode("utf-8"))
            self.assertEqual(rendered["data"]["results"][0]["mws_id"], "12_1001")
            self.assertEqual(rendered["data"]["results"][0]["basin"]["sub_basin_code"], "BAN")

            # 4. POST village
            req = rf.post(
                "/api/v2/get_villageid_by_latlon/",
                data=json.dumps({"points": [{"id": "v1", "latitude": 25.054321, "longitude": 75.054321}]}),
                content_type="application/json",
                HTTP_X_API_KEY="k",
            )
            resp = get_village_by_lat_lon_v2(req)
            self.assertEqual(resp.status_code, 200)
            resp.render()
            rendered = json.loads(resp.content.decode("utf-8"))
            self.assertEqual(rendered["data"]["results"][0]["village_id"], "97412")
            self.assertEqual(rendered["data"]["results"][0]["latitude"], 25.054321)

            # 5. POST waterbodies
            req = rf.post(
                "/api/v2/get_waterbodies_by_latlon/",
                data=json.dumps(
                    {
                        "points": [{"id": "w1", "latitude": 25.012345, "longitude": 75.012345}],
                        "limit": 2,
                    }
                ),
                content_type="application/json",
                HTTP_X_API_KEY="k",
            )
            resp = get_waterbodies_by_latlon_v2(req)
            self.assertEqual(resp.status_code, 200)
            resp.render()
            rendered = json.loads(resp.content.decode("utf-8"))
            self.assertEqual(rendered["data"]["results"][0]["waterbodies"][0]["UID"], "WB_00")
            self.assertEqual(rendered["data"]["results"][0]["latitude"], 25.012345)
