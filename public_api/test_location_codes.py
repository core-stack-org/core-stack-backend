"""
Comprehensive backend tests for Open Location Codes (OLC / Plus Codes),
official India Post DIGIPINs, multi-resolution weighted polygon coverage,
Public API v2 location code routes, demand-driven auto-precompute queue,
field model save hooks & serializers, STAC properties, and forbidden-word checks.
"""

import csv
import io
import json
from pathlib import Path
import sqlite3
import subprocess
import tempfile
from unittest.mock import patch

from django.core.management import call_command
from django.test import SimpleTestCase, TestCase, override_settings
from django.utils import timezone
from rest_framework.test import APIRequestFactory
from shapely.geometry import Point, Polygon, box, mapping

from community_engagement.models import Community, Item as CommonsItem
from computing.STAC_specs.stac_collection import _stac_location_codes_properties
from dpr.models import ODK_well
from dpr.serializers import WellSerializer
from geoadmin.models import DistrictSOI, StateSOI, TehsilSOI
from organization.models import Organization
from plans.models import PlanApp
from plans.serializers import PlanAppSerializer, PlanCreateSerializer
from projects.models import AppType, Project
from public_api.api import (
    data_catalog_v2,
    get_admin_details_by_lat_lon_v2,
    get_mws_by_lat_lon_v2,
    get_mws_geometries_v2,
    get_village_by_lat_lon_v2,
    get_village_geometries_api_v2,
    location_codes_v2,
    place_dossier_v2,
    precompute_recommendations_v2,
    resolve_location_code_v2,
)
from public_api.llms_txt import llms_txt_view
from public_api.batch_lookup import clear_batch_lookup_caches
from public_api.location_code_service import (
    clear_location_code_caches,
    encode_entity_location_codes,
    get_precompute_recommendations,
    precompute_tehsil_location_codes,
    record_geography_demand,
    resolve_locality_reference,
    resolve_location_code_full,
)
from public_api.models import GeographyPrecomputeRequest, SpatialEntityCodeIndex
from users.models import User
from utilities.location_codes import (
    build_point_location_codes,
    build_polygon_location_codes,
    cover_polygon_adaptive,
    cover_polygon_fixed,
    decode_digipin,
    decode_olc,
    encode_digipin,
    encode_olc,
    interior_anchor_point,
    shorten_olc,
)
from waterrejuvenation.api import get_waterbodies_by_latlon_v2
from waterrejuvenation.models import WaterbodiesDesiltingLog


def _write_fc(path: Path, features: list[dict]):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        json.dump({"type": "FeatureCollection", "features": features}, fh)


def _poly_feat(minx, miny, maxx, maxy, props):
    return {
        "type": "Feature",
        "properties": props,
        "geometry": mapping(box(minx, miny, maxx, maxy)),
    }


class PolygonCoverageTests(SimpleTestCase):
    def test_concave_l_shape_gets_strictly_interior_polylabel_anchor(self):
        # Concave L-shaped polygon whose geometric centroid (75.05, 25.05) lies OUTSIDE
        l_poly = Polygon(
            [
                (75.0, 25.0),
                (75.1, 25.0),
                (75.1, 25.02),
                (75.02, 25.02),
                (75.02, 25.1),
                (75.0, 25.1),
                (75.0, 25.0),
            ]
        )
        self.assertFalse(l_poly.covers(l_poly.centroid))
        lat, lon, method = interior_anchor_point(l_poly)
        self.assertIn(method, ("polylabel", "representative_point"))
        self.assertTrue(l_poly.covers(Point(lon, lat)))

    def test_fixed_resolution_weights_and_ordering(self):
        poly = box(75.01, 25.01, 75.09, 25.09)
        dp_cover = cover_polygon_fixed(poly, scheme="digipin", resolution=5, max_cells=64)
        self.assertGreater(dp_cover["returned_cells"], 0)
        self.assertAlmostEqual(dp_cover["covered_weight"], 1.0, places=3)
        weights = [c["weight"] for c in dp_cover["cells"]]
        self.assertEqual(weights, sorted(weights, reverse=True))
        self.assertAlmostEqual(dp_cover["cells"][-1]["cumulative_weight"], 1.0, places=3)

        olc_cover = cover_polygon_fixed(poly, scheme="olc", resolution=6, max_cells=64)
        self.assertGreater(olc_cover["returned_cells"], 0)
        self.assertAlmostEqual(olc_cover["covered_weight"], 1.0, places=3)

    def test_adaptive_quadtree_cover_respects_budget_and_preserves_interior_cells(self):
        poly = box(75.00, 25.00, 75.15, 25.15)
        adaptive = cover_polygon_adaptive(
            poly,
            scheme="digipin",
            min_res=4,
            max_res=6,
            max_cells=32,
        )
        self.assertLessEqual(adaptive["returned_cells"], 32)
        self.assertAlmostEqual(adaptive["covered_weight"], 1.0, places=3)
        self.assertTrue(any(c["cell_fill"] == 1.0 for c in adaptive["cells"]))

    def test_stac_location_codes_properties(self):
        poly = mapping(box(75.0, 25.0, 75.1, 25.1))
        props = _stac_location_codes_properties(
            poly, [75.0, 25.0, 75.1, 25.1], "Rajasthan", "Bhilwara", "Mandalgarh", layer_name="lulc"
        )
        self.assertIsNotNone(props)
        self.assertIn("olc", props)
        self.assertIn("digipin", props)
        self.assertIn("enclosing_olc", props)
        self.assertIn("natural_coverage", props)
        self.assertTrue(props["core_stack_code"].startswith("CS-STAC:"))


class LocationCodeApiV2Tests(SimpleTestCase):
    def setUp(self):
        clear_batch_lookup_caches()
        clear_location_code_caches()
        self.tmpdir = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmpdir.cleanup)
        self.root = Path(self.tmpdir.name)
        self.soi_path = self.root / "soi_tehsil.geojson"
        self.mws_dir = self.root / "tehsil_mws"
        self.index_dir = self.root / "location_codes_index"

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
            ],
        )
        _write_fc(
            self.mws_dir
            / "rajasthan"
            / "bhilwara"
            / "mandalgarh"
            / "filtered_mws_bhilwara_mandalgarh_uid.geojson",
            [
                _poly_feat(
                    75.0,
                    25.0,
                    75.1,
                    25.2,
                    {
                        "uid": "12_1001",
                        "bacode": "2A",
                        "sbcode": "BAN",
                        "wsconc": "B2ABAN01",
                        "area_in_ha": 520.0,
                    },
                ),
                _poly_feat(
                    75.1,
                    25.0,
                    75.2,
                    25.2,
                    {
                        "uid": "12_1002",
                        "bacode": "2A",
                        "sbcode": "CHU",
                        "wsconc": "B2ACHU02",
                        "area_in_ha": 430.0,
                    },
                ),
            ],
        )
        self.villages_fc = {
            "type": "FeatureCollection",
            "features": [
                _poly_feat(
                    75.0,
                    25.0,
                    75.1,
                    25.2,
                    {"vill_ID": 101, "vill_name": "Rampura"},
                ),
                _poly_feat(
                    75.1,
                    25.0,
                    75.2,
                    25.2,
                    {"vill_ID": 102, "vill_name": "Kishanpura"},
                ),
            ],
        }
        self.waterbodies_fc = {
            "type": "FeatureCollection",
            "features": [
                _poly_feat(
                    75.04,
                    25.09,
                    75.06,
                    25.11,
                    {"UID": "WB_1", "MWS_UID": "12_1001", "waterbody_name": "Rampura Talab", "area_ored": 4.5},
                ),
            ],
        }
        self.factory = APIRequestFactory()

    def _bypass_auth_patches(self):
        return (
            patch("utilities.auth_check_decorator.validate_api_key", return_value=(True, None)),
            patch("public_api.batch_lookup.PRECOMPUTED_TEHSIL_WATERSHED_DIR", self.mws_dir),
            patch(
                "public_api.batch_lookup.get_village_geometries_data",
                return_value=(True, self.villages_fc),
            ),
            patch(
                "public_api.views.get_village_geometries_data",
                return_value=(True, self.villages_fc),
            ),
            patch(
                "public_api.api.get_village_geometries_data",
                return_value=(True, self.villages_fc),
            ),
            patch(
                "public_api.api.get_mws_geometries_data",
                return_value=(
                    True,
                    json.loads(
                        (
                            self.mws_dir
                            / "rajasthan"
                            / "bhilwara"
                            / "mandalgarh"
                            / "filtered_mws_bhilwara_mandalgarh_uid.geojson"
                        ).read_text(encoding="utf-8")
                    ),
                ),
            ),
            patch(
                "public_api.views.get_mws_geometries_data",
                return_value=(
                    True,
                    json.loads(
                        (
                            self.mws_dir
                            / "rajasthan"
                            / "bhilwara"
                            / "mandalgarh"
                            / "filtered_mws_bhilwara_mandalgarh_uid.geojson"
                        ).read_text(encoding="utf-8")
                    ),
                ),
            ),
            patch(
                "waterrejuvenation.utils.get_waterbody_geometries_data",
                return_value=self.waterbodies_fc,
            ),
        )

    def test_offline_locality_resolution_and_universal_code_resolve(self):
        with override_settings(
            SOI_TEHSIL_BATCH_PATH=str(self.soi_path),
            LOCATION_CODES_INDEX_DIR=str(self.index_dir),
        ):
            ref = resolve_locality_reference("Mandalgarh, Rajasthan", soi_path=str(self.soi_path))
            self.assertIsNotNone(ref)
            self.assertAlmostEqual(ref[0], 25.1, places=3)
            self.assertAlmostEqual(ref[1], 75.1, places=3)

            full_olc = encode_olc(25.1, 75.05, 10)
            short_olc = shorten_olc(full_olc, ref[0], ref[1], max_trim=4)
            dp_10 = encode_digipin(25.1, 75.05, 10)
            dp_coarse = dp_10[:5]  # Coarse cell spanning multiple features

            with patch("public_api.batch_lookup.PRECOMPUTED_TEHSIL_WATERSHED_DIR", self.mws_dir), \
                 patch("public_api.batch_lookup.get_village_geometries_data", return_value=(True, self.villages_fc)), \
                 patch("waterrejuvenation.utils.get_waterbody_geometries_data", return_value=self.waterbodies_fc):
                # 1. Locality short OLC resolves offline
                res_short, err, _, code = resolve_location_code_full(
                    f"{short_olc}, Mandalgarh, Rajasthan",
                    soi_path=str(self.soi_path),
                )
                self.assertEqual(code, 200, err)
                self.assertEqual(res_short["decoded"]["canonical_code"], full_olc)
                self.assertEqual(res_short["admin_details"]["Tehsil"], "Mandalgarh")
                self.assertEqual(res_short["mws"]["mws_id"], "12_1001")
                self.assertEqual(res_short["village"]["village_name"], "Rampura")
                self.assertGreaterEqual(len(res_short["waterbodies"]), 1)
                self.assertIn("mws_data", res_short["core_stack_queries"])

                # 2. Coarse DIGIPIN returns weighted intersecting MWS, Villages & Waterbodies
                res_coarse, err, _, code = resolve_location_code_full(
                    dp_coarse,
                    soi_path=str(self.soi_path),
                )
                self.assertEqual(code, 200, err)
                self.assertTrue(res_coarse["decoded"]["is_coarse"])
                self.assertIsNotNone(res_coarse["intersecting_mws"])
                self.assertGreaterEqual(len(res_coarse["intersecting_mws"]), 1)
                self.assertIsNotNone(res_coarse["intersecting_villages"])
                self.assertIsNotNone(res_coarse["intersecting_waterbodies"])
                self.assertGreaterEqual(len(res_coarse["intersecting_waterbodies"]), 1)
                self.assertIn("location_codes", res_coarse["intersecting_waterbodies"][0])

                # 3. encode_entity_location_codes for waterbody persists to disk/LRU and handles missing layer cleanly
                from public_api.location_code_service import (
                    encode_entity_location_codes,
                    load_cached_tehsil_entity_codes,
                )
                from waterrejuvenation.utils import WaterbodyLayerNotFoundError

                wb_enc, wb_err, _, wb_http = encode_entity_location_codes(
                    entity_type="waterbody",
                    state="Rajasthan",
                    district="Bhilwara",
                    tehsil="Mandalgarh",
                    entity_id="12_1001_1",
                    soi_path=str(self.soi_path),
                )
                self.assertEqual(wb_http, 200, wb_err)
                self.assertTrue(wb_enc["location_codes"]["olc"])
                self.assertTrue(wb_enc["location_codes"]["digipin"])
                cached_wb = load_cached_tehsil_entity_codes(
                    "rajasthan", "bhilwara", "mandalgarh", "waterbody"
                )
                self.assertIsNotNone(cached_wb)
                self.assertIn("12_1001_1", cached_wb)

                with patch(
                    "waterrejuvenation.utils.get_waterbody_geometries_data",
                    side_effect=WaterbodyLayerNotFoundError(["swb:surface_waterbodies_bhilwara_mandalgarh"]),
                ):
                    miss_wb, _merr, miss_code, miss_http = encode_entity_location_codes(
                        entity_type="waterbody",
                        state="Rajasthan",
                        district="Bhilwara",
                        tehsil="Mandalgarh",
                        entity_id="12_1001_1",
                        soi_path=str(self.soi_path),
                    )
                    self.assertIsNone(miss_wb)
                    self.assertEqual(miss_code, "DATA_NOT_GENERATED")
                    self.assertEqual(miss_http, 404)

    def test_v2_endpoints_accept_code_and_return_location_codes(self):
        # Use interior non-boundary coordinates so OLC & DIGIPIN cell centers agree
        full_olc = encode_olc(25.10234, 75.05234, 10)
        dp_10 = encode_digipin(25.10234, 75.05234, 10)

        with override_settings(
            SOI_TEHSIL_BATCH_PATH=str(self.soi_path),
            LOCATION_CODES_INDEX_DIR=str(self.index_dir),
        ):
            patches = self._bypass_auth_patches()
            with patches[0], patches[1], patches[2], patches[3], patches[4], patches[5], patches[6], patches[7], \
                 patch(
                     "public_api.api.get_location_info_by_lat_lon",
                     return_value={"State": "Rajasthan", "District": "Bhilwara", "Tehsil": "Mandalgarh"},
                 ), \
                 patch(
                     "public_api.batch_lookup.get_location_info_by_lat_lon",
                     return_value={"State": "Rajasthan", "District": "Bhilwara", "Tehsil": "Mandalgarh"},
                 ), \
                 patch(
                     "public_api.api.get_mws_id_by_lat_lon",
                     return_value={"uid": "12_1001", "State": "Rajasthan", "District": "Bhilwara", "Tehsil": "Mandalgarh"},
                 ), \
                 patch(
                     "public_api.views.get_location_info_by_lat_lon",
                     return_value={"State": "Rajasthan", "District": "Bhilwara", "Tehsil": "Mandalgarh"},
                 ), \
                 patch(
                     "waterrejuvenation.api.get_nearest_waterbodies_by_latlon",
                     return_value=([{"UID": "WB_1", "latitude": 25.1, "longitude": 75.05, "distance_m": 0.0}], {"distance_m": "m"}),
                 ):
                # GET admin by DIGIPIN
                req = self.factory.get(
                    "/api/v2/get_admin_details_by_latlon/",
                    {"digipin": dp_10},
                    HTTP_X_API_KEY="test-key",
                )
                resp = get_admin_details_by_lat_lon_v2(req)
                self.assertEqual(resp.status_code, 200)
                self.assertEqual(resp.data["data"]["admin_details"]["location_codes"]["olc"], full_olc)

                # GET MWS by OLC (14m OLC cell center maps deterministically to its DIGIPIN)
                olc_center = decode_olc(full_olc)
                expected_dp_at_olc_center = encode_digipin(
                    olc_center.latitude_center, olc_center.longitude_center, 10
                )
                req = self.factory.get(
                    "/api/v2/get_mwsid_by_latlon/",
                    {"code": full_olc},
                    HTTP_X_API_KEY="test-key",
                )
                resp = get_mws_by_lat_lon_v2(req)
                self.assertEqual(resp.status_code, 200)
                self.assertEqual(resp.data["data"]["mws_details"]["location_codes"]["olc"], full_olc)
                self.assertEqual(
                    resp.data["data"]["mws_details"]["location_codes"]["digipin"],
                    expected_dp_at_olc_center,
                )

                # GET Village by DIGIPIN
                req = self.factory.get(
                    "/api/v2/get_villageid_by_latlon/",
                    {"code": dp_10},
                    HTTP_X_API_KEY="test-key",
                )
                resp = get_village_by_lat_lon_v2(req)
                self.assertEqual(resp.status_code, 200)
                self.assertEqual(resp.data["data"]["village_details"]["village_name"], "Rampura")
                self.assertEqual(resp.data["data"]["village_details"]["location_codes"]["olc"], full_olc)

                # GET Waterbodies by OLC
                req = self.factory.get(
                    "/api/v2/get_waterbodies_by_latlon/",
                    {"olc": full_olc},
                    HTTP_X_API_KEY="test-key",
                )
                resp = get_waterbodies_by_latlon_v2(req)
                self.assertEqual(resp.status_code, 200)
                self.assertEqual(resp.data["data"]["query_point"]["location_codes"]["olc"], full_olc)

                # POST batch mixed lat/lon + OLC + DIGIPIN
                req = self.factory.post(
                    "/api/v2/get_mwsid_by_latlon/",
                    {"points": [{"id": "p1", "code": dp_10}, {"id": "p2", "olc": full_olc}]},
                    format="json",
                    HTTP_X_API_KEY="test-key",
                )
                resp = get_mws_by_lat_lon_v2(req)
                self.assertEqual(resp.status_code, 200)
                self.assertEqual(resp.data["data"]["resolved_count"], 2)
                self.assertIn("location_codes", resp.data["data"]["results"][0])

                # GET /api/v2/location_codes/ for named MWS entity
                req = self.factory.get(
                    "/api/v2/location_codes/",
                    {
                        "entity_type": "mws",
                        "state": "Rajasthan",
                        "district": "Bhilwara",
                        "tehsil": "Mandalgarh",
                        "entity_id": "12_1001",
                    },
                    HTTP_X_API_KEY="test-key",
                )
                resp = location_codes_v2(req)
                self.assertEqual(resp.status_code, 200)
                lc = resp.data["data"]["location_codes"]
                self.assertIn("coverage", lc)
                self.assertIn("adaptive_multi_resolution", lc["coverage"])

                # POST /api/v2/location_codes/ with GeoJSON polygon
                req = self.factory.post(
                    "/api/v2/location_codes/",
                    {
                        "items": [
                            {
                                "id": "poly1",
                                "geometry": mapping(box(75.01, 25.01, 75.05, 25.05)),
                                "entity_type": "village",
                                "entity_id": "101",
                            }
                        ]
                    },
                    format="json",
                    HTTP_X_API_KEY="test-key",
                )
                resp = location_codes_v2(req)
                self.assertEqual(resp.status_code, 200)
                self.assertEqual(resp.data["data"]["resolved_count"], 1)

                # GET /api/v2/resolve_location_code/ & POST batch
                req = self.factory.get(
                    "/api/v2/resolve_location_code/",
                    {"code": dp_10},
                    HTTP_X_API_KEY="test-key",
                )
                resp = resolve_location_code_v2(req)
                self.assertEqual(resp.status_code, 200)
                self.assertEqual(resp.data["data"]["mws"]["mws_id"], "12_1001")

                req = self.factory.post(
                    "/api/v2/resolve_location_code/",
                    {"codes": [full_olc, dp_10]},
                    format="json",
                    HTTP_X_API_KEY="test-key",
                )
                resp = resolve_location_code_v2(req)
                self.assertEqual(resp.status_code, 200)
                self.assertEqual(resp.data["data"]["resolved_count"], 2)

                # Geometry ?include_codes=true
                req = self.factory.get(
                    "/api/v2/get_mws_geometries/",
                    {"state": "Rajasthan", "district": "Bhilwara", "tehsil": "Mandalgarh", "include_codes": "true"},
                    HTTP_X_API_KEY="test-key",
                )
                resp = get_mws_geometries_v2(req)
                self.assertEqual(resp.status_code, 200)
                self.assertIn("location_codes", resp.data["data"]["features"][0]["properties"])

                # Demand queue & recommendations endpoint
                record_geography_demand("Rajasthan", "Bhilwara", "Mandalgarh", artifact_type="location_codes")
                req = self.factory.get(
                    "/api/v2/precompute_recommendations/",
                    {"state": "Rajasthan"},
                    HTTP_X_API_KEY="test-key",
                )
                resp = precompute_recommendations_v2(req)
                self.assertEqual(resp.status_code, 200)
                self.assertGreaterEqual(resp.data["data"]["total_recommendations"], 1)

                # Precompute tehsil transitions demand status -> ready
                stats = precompute_tehsil_location_codes(
                    "Rajasthan", "Bhilwara", "Mandalgarh", soi_path=str(self.soi_path)
                )
                self.assertEqual(stats["tehsil_indexed"], 1)
                self.assertEqual(stats["mws_indexed"], 2)
                recs = get_precompute_recommendations(state="Rajasthan", status_filter="ready")
                self.assertGreaterEqual(recs["total_recommendations"], 1)


class LocationCodeModelAndMigrationTests(TestCase):
    @patch("organization.signals.send_email_notification.delay")
    def test_models_auto_populate_codes_serializers_and_backfill(self, _mock_org_mail):
        user = User.objects.create(
            username="lc_tester",
            email="lc_tester@example.com",
            contact_number="9999999999",
        )
        org = Organization.objects.create(name="TestOrg")
        st = StateSOI.objects.create(state_name="Rajasthan", active_status=True)
        dist = DistrictSOI.objects.create(state=st, district_name="Bhilwara", active_status=True)
        teh = TehsilSOI.objects.create(district=dist, tehsil_name="Mandalgarh", active_status=True)
        proj = Project.objects.create(
            name="WatershedProj",
            organization=org,
            app_type=AppType.WATERSHED,
            created_by=user,
            updated_by=user,
        )

        # 1. PlanApp save() auto-computes olc_code & digipin_code + serializer output
        plan = PlanApp.objects.create(
            plan="Plan Alpha",
            project=proj,
            organization=org,
            state_soi=st,
            district_soi=dist,
            tehsil_soi=teh,
            village_name="Rampura",
            gram_panchayat="Rampura GP",
            latitude=25.1000,
            longitude=75.0500,
            created_by=user,
            updated_by=user,
        )
        self.assertEqual(plan.olc_code, encode_olc(25.1, 75.05, 10))
        self.assertEqual(plan.digipin_code, encode_digipin(25.1, 75.05, 10))
        ser_data = PlanAppSerializer(plan).data
        self.assertEqual(ser_data["location_codes"]["olc"], plan.olc_code)

        # PlanCreateSerializer accepts location_code to derive lat/lon
        create_ser = PlanCreateSerializer(
            data={
                "plan": "Plan Beta",
                "state_soi": st.id,
                "district_soi": dist.id,
                "tehsil_soi": teh.id,
                "village_name": "Rampura",
                "gram_panchayat": "Rampura GP",
                "facilitator_name": "Asha",
                "location_code": "4T3 96F4 2L7",
            }
        )
        self.assertTrue(create_ser.is_valid(), create_ser.errors)
        self.assertAlmostEqual(float(create_ser.validated_data["latitude"]), 13.1118, places=3)

        # 2. ODK_well ODKLocationCodeMixin.save() + WellSerializer
        well = ODK_well(
            well_id="W_101",
            uuid="uuid-w-101",
            submission_time=timezone.now(),
            beneficiary_settlement="Rampura",
            block_name="Mandalgarh",
            owner="Public",
            households_benefitted=12,
            caste_uses="All",
            is_functional="Yes",
            need_maintenance="No",
            plan_id=str(plan.id),
            plan_name=plan.plan,
            status_re="active",
            latitude=13.11179621,
            longitude=80.20264269,
        )
        with patch("django.db.models.Model.save"):
            well.save()
        self.assertEqual(well.digipin_code, "4T396F42L7")
        self.assertEqual(well.olc_code, encode_olc(13.11179621, 80.20264269, 10))
        well_data = WellSerializer(
            {
                "well_id": well.well_id,
                "beneficiary_settlement": well.beneficiary_settlement,
                "well_type": "Open",
                "owner": well.owner,
                "beneficiary_name": "Ramesh",
                "beneficiary_father_name": "Suresh",
                "water_availability": "Perennial",
                "households_benefitted": well.households_benefitted,
                "caste_uses": well.caste_uses,
                "well_usage": "Irrigation",
                "need_maintenance": well.need_maintenance,
                "repair_activities": None,
                "latitude": well.latitude,
                "longitude": well.longitude,
            }
        ).data
        self.assertEqual(well_data["location_codes"]["digipin"], "4T396F42L7")

        # 3. WaterbodiesDesiltingLog save()
        wb_log = WaterbodiesDesiltingLog.objects.create(
            waterbody_name="Talab 1",
            lat=13.11179621,
            lon=80.20264269,
        )
        self.assertEqual(wb_log.digipin_code, "4T396F42L7")

        # 4. Commons Connect Item accepts OLC or JSON coordinates
        comm = Community.objects.create(project=proj)
        cc_item = CommonsItem.objects.create(
            title="Check Dam Request",
            item_type="ASSET_DEMAND",
            coordinates="4T3 96F4 2L7",
            state="UNMODERATED",
            user=user,
            community=comm,
        )
        self.assertEqual(cc_item.digipin_code, "4T396F42L7")
        self.assertIsNotNone(cc_item.olc_code)

        # 5. SpatialEntityCodeIndex & GeographyPrecomputeRequest ORM models + backfill command
        SpatialEntityCodeIndex.objects.create(
            entity_type="mws",
            entity_id="12_1001",
            state_slug="rajasthan",
            district_slug="bhilwara",
            tehsil_slug="mandalgarh",
            anchor_lat=25.1,
            anchor_lon=75.05,
            olc_code=plan.olc_code,
            digipin_code=plan.digipin_code,
            core_stack_code=f"CS-MWS:12_1001@{plan.olc_code}",
        )
        GeographyPrecomputeRequest.objects.create(
            state_name="Rajasthan",
            district_name="Bhilwara",
            tehsil_name="Mandalgarh",
            state_slug="rajasthan",
            district_slug="bhilwara",
            tehsil_slug="mandalgarh",
            artifact_type="location_codes",
        )
        PlanApp.objects.filter(pk=plan.pk).update(olc_code=None, digipin_code=None)
        call_command("precompute_location_codes", "--backfill-models")
        plan.refresh_from_db()
        self.assertEqual(plan.olc_code, encode_olc(25.1, 75.05, 10))


class PlaceDossierCatalogAndOfflineGpkgTests(SimpleTestCase):
    def setUp(self):
        clear_batch_lookup_caches()
        clear_location_code_caches()
        self.tmpdir = tempfile.TemporaryDirectory()
        self.root = Path(self.tmpdir.name)
        self.index_dir = self.root / "lc_index"
        self.factory = APIRequestFactory()

        # Synthetic GeoPackage (SQLite + R-tree + GP binary WKB header)
        self.gpkg_path = self.root / "cs_admin_standard.gpkg"
        self._build_synthetic_gpkg(self.gpkg_path)

        # Synthetic MWS folder
        self.mws_dir = self.root / "mws_store"
        mws_path = (
            self.mws_dir
            / "rajasthan"
            / "bhilwara"
            / "mandalgarh"
            / "filtered_mws_bhilwara_mandalgarh_uid.geojson"
        )
        mws_path.parent.mkdir(parents=True, exist_ok=True)
        mws_fc = {
            "type": "FeatureCollection",
            "features": [
                _poly_feat(
                    75.0,
                    25.0,
                    75.1,
                    25.2,
                    {"uid": "12_1001", "watershed_code": "WS_1", "bacode": "04", "sbcode": "04A", "area_in_ha": 520.0},
                )
            ],
        }
        mws_path.write_text(json.dumps(mws_fc), encoding="utf-8")
        self.mws_fc = mws_fc

    def tearDown(self):
        clear_batch_lookup_caches()
        clear_location_code_caches()
        self.tmpdir.cleanup()

    @staticmethod
    def _build_synthetic_gpkg(gpkg_path: Path):
        poly = box(75.0, 25.0, 75.2, 25.2)
        gpkg_blob = b"GP\x00\x01\xe6\x10\x00\x00" + poly.wkb  # GP header (no envelope) + ISO WKB
        conn = sqlite3.connect(str(gpkg_path))
        conn.execute(
            """
            CREATE TABLE cs_admin_standard (
                fid INTEGER PRIMARY KEY,
                state_name TEXT,
                district_name TEXT,
                TEHSIL TEXT,
                village_id INTEGER,
                NAME TEXT,
                geom BLOB
            )
            """
        )
        conn.execute(
            """
            CREATE VIRTUAL TABLE rtree_cs_admin_standard_geom USING rtree(
                id, minx, maxx, miny, maxy
            )
            """
        )
        conn.execute(
            "INSERT INTO cs_admin_standard VALUES (1, 'RAJASTHAN', 'BHILWARA', 'MANDALGARH', 96144, 'MANPURA', ?)",
            (gpkg_blob,),
        )
        conn.execute(
            "INSERT INTO rtree_cs_admin_standard_geom VALUES (1, 75.0, 75.2, 25.0, 25.2)"
        )
        conn.commit()
        conn.close()

    def test_swagger_schema_and_llms_txt_expose_new_endpoints(self):
        from nrm_app.urls import schema_view

        with override_settings(ALLOWED_HOSTS=["*"]):
            req = self.factory.get("/swagger.json", HTTP_HOST="localhost")
            resp = schema_view.without_ui(cache_timeout=0)(req, format=".json")
            resp.render()
            self.assertEqual(resp.status_code, 200)
            doc = json.loads(resp.content)
            paths = doc.get("paths") or {}
            for expected in (
                "/v2/location_codes/",
                "/v2/resolve_location_code/",
                "/v2/precompute_recommendations/",
                "/v2/place_dossier/",
                "/v2/data_catalog/",
            ):
                self.assertIn(expected, paths, f"{expected} missing from OpenAPI schema")
            admin_params = {
                p["name"] for p in paths["/v2/get_admin_details_by_latlon/"]["get"]["parameters"]
            }
            self.assertIn("code", admin_params)

        llms_req = self.factory.get("/llms.txt")
        llms_resp = llms_txt_view(llms_req)
        self.assertEqual(llms_resp.status_code, 200)
        text = llms_resp.content.decode("utf-8")
        self.assertIn("place_dossier", text)
        self.assertIn("data_catalog", text)
        self.assertIn("DIGIPIN", text)
        self.assertIn("X-API-Key", text)
        self.assertIn("CC-BY-SA 4.0", text)

    def test_offline_gpkg_rtree_lookup_and_locality_shortening(self):
        from public_api.location_code_service import _lookup_point_in_cs_admin_gpkg

        with override_settings(
            SOI_TEHSIL_BATCH_PATH=str(self.root / "missing_soi.fgb"),
            CS_ADMIN_STANDARD_GPKG_PATH=str(self.gpkg_path),
            LOCATION_CODES_INDEX_DIR=str(self.index_dir),
        ):
            hit = _lookup_point_in_cs_admin_gpkg(25.10234, 75.05234)
            self.assertIsNotNone(hit)
            self.assertEqual(hit["State"], "Rajasthan")
            self.assertEqual(hit["District"], "Bhilwara")
            self.assertEqual(hit["Tehsil"], "Mandalgarh")
            self.assertEqual(hit["village_name"], "Manpura")

            # Locality centroid index builds from synthetic GPKG and caches to disk
            ref = resolve_locality_reference("Mandalgarh, Rajasthan")
            self.assertIsNotNone(ref)
            self.assertAlmostEqual(ref[0], 25.1, places=3)
            self.assertTrue((self.index_dir / "soi_locality_centroids.json").exists())

            # Full resolve_location_code_full falls back cleanly to GPKG when SOI FGB is absent
            full_olc = encode_olc(25.10234, 75.05234, 10)
            short_olc = shorten_olc(full_olc, ref[0], ref[1], max_trim=4)
            with patch("public_api.batch_lookup.PRECOMPUTED_TEHSIL_WATERSHED_DIR", self.mws_dir), \
                 patch("public_api.batch_lookup.wfs_get_features", return_value=None), \
                 patch("public_api.batch_lookup.get_location_info_by_lat_lon", side_effect=RuntimeError("offline")), \
                 patch("public_api.batch_lookup.get_village_geometries_data", return_value=(False, "offline")), \
                 patch("waterrejuvenation.utils.get_waterbody_geometries_data", side_effect=RuntimeError("offline")):
                res, err, _, code = resolve_location_code_full(f"{short_olc}, Mandalgarh, Rajasthan")
                self.assertEqual(code, 200, err)
                self.assertEqual(res["admin_details"]["Tehsil"], "Mandalgarh")
                self.assertEqual(res["village"]["village_name"], "Manpura")
                self.assertEqual(res["mws"]["mws_id"], "12_1001")

    def test_place_dossier_json_csv_batch_ungenerated_and_data_catalog_and_cli(self):
        from utilities import corestack_cli

        full_olc = encode_olc(25.10234, 75.05234, 10)
        dp_10 = encode_digipin(25.10234, 75.05234, 10)
        sample_tehsil_json = {
            "croppingDrought_kharif": [
                {"uid": "12_1001", "mild_2023": 1.0, "mild_2024": 0.0, "kharif_cropped_area_percent_2024": 98.5},
                {"uid": "12_9999", "mild_2023": 0.0, "mild_2024": 2.0, "kharif_cropped_area_percent_2024": 70.0},
            ],
            "terrain": [
                {"uid": "12_1001", "plain_area_percent": 65.4},
                {"uid": "12_9999", "plain_area_percent": 20.0},
            ],
        }
        sample_kyl_rows = [
            {
                "mws_id": "12_1001",
                "avg_precipitation": 780.5,
                "aquifer_class": 0,
                "cropping_intensity_avg": 1.45,
            }
        ]

        with override_settings(
            SOI_TEHSIL_BATCH_PATH=str(self.root / "missing_soi.fgb"),
            CS_ADMIN_STANDARD_GPKG_PATH=str(self.gpkg_path),
            LOCATION_CODES_INDEX_DIR=str(self.index_dir),
        ):
            with patch("utilities.auth_check_decorator.validate_api_key", return_value=(True, None)), \
                 patch("public_api.batch_lookup.PRECOMPUTED_TEHSIL_WATERSHED_DIR", self.mws_dir), \
                 patch("public_api.batch_lookup.wfs_get_features", return_value=None), \
                 patch("public_api.batch_lookup.get_location_info_by_lat_lon", side_effect=RuntimeError("offline")), \
                 patch("public_api.batch_lookup.get_village_geometries_data", return_value=(False, "offline")), \
                 patch("waterrejuvenation.utils.get_waterbody_geometries_data", side_effect=RuntimeError("offline")), \
                 patch("public_api.place_dossier.excel_file_exists", return_value=("/tmp/mock.xlsx", True)), \
                 patch("public_api.place_dossier.get_tehsil_json", return_value=sample_tehsil_json), \
                 patch("public_api.place_dossier.get_mws_json_from_kyl_indicator", return_value=sample_kyl_rows):
                # 1. GET /api/v2/place_dossier/ by DIGIPIN -> single MWS filtered dossier
                req = self.factory.get(
                    "/api/v2/place_dossier/",
                    {"code": dp_10, "years": "2024"},
                    HTTP_X_API_KEY="test-key",
                )
                resp = place_dossier_v2(req)
                self.assertEqual(resp.status_code, 200)
                data = resp.data["data"]
                self.assertEqual(data["place"]["mws"]["mws_id"], "12_1001")
                self.assertEqual(data["place"]["village"]["village_name"], "Manpura")
                self.assertEqual(data["datasets_status"]["generated"], True)
                self.assertEqual(data["datasets_status"]["aggregation_scope"], "mws")
                self.assertEqual(len(data["datasets"]["tehsil_data"]["terrain"]), 1)
                self.assertEqual(data["datasets"]["tehsil_data"]["terrain"][0]["uid"], "12_1001")
                self.assertIsNotNone(data["kyl_indicators"])
                self.assertEqual(data["governance"]["secondary_datasets_license"], "CC-BY-SA 4.0")
                self.assertIn("explorer.core-stack.org", data["links"]["landscape_explorer_url"])

                # 2. GET /api/v2/place_dossier/?output_format=csv -> valid tidy CSV with units
                req_csv = self.factory.get(
                    "/api/v2/place_dossier/",
                    {"code": full_olc, "output_format": "csv"},
                    HTTP_X_API_KEY="test-key",
                )
                resp_csv = place_dossier_v2(req_csv)
                self.assertEqual(resp_csv.status_code, 200)
                self.assertIn("text/csv", resp_csv["Content-Type"])
                rows = list(csv.DictReader(io.StringIO(resp_csv.content.decode("utf-8"))))
                self.assertGreater(len(rows), 5)
                var_names = {r["variable"] for r in rows}
                self.assertIn("avg_precipitation", var_names)
                self.assertIn("plain_area", var_names)

                # 3. GET /api/v2/resolve_location_code/?include_data=true
                req_inc = self.factory.get(
                    "/api/v2/resolve_location_code/",
                    {"code": dp_10, "include_data": "true"},
                    HTTP_X_API_KEY="test-key",
                )
                resp_inc = resolve_location_code_v2(req_inc)
                self.assertEqual(resp_inc.status_code, 200)
                self.assertIn("dossier", resp_inc.data["data"])
                self.assertEqual(resp_inc.data["data"]["dossier"]["place"]["mws"]["mws_id"], "12_1001")

                # 4. POST batch /api/v2/place_dossier/ (mixed DIGIPIN + admin entity)
                req_post = self.factory.post(
                    "/api/v2/place_dossier/",
                    {
                        "years": "latest",
                        "items": [
                            dp_10,
                            {"id": "teh1", "state": "Rajasthan", "district": "Bhilwara", "tehsil": "Mandalgarh"},
                        ],
                    },
                    format="json",
                    HTTP_X_API_KEY="test-key",
                )
                resp_post = place_dossier_v2(req_post)
                self.assertEqual(resp_post.status_code, 200)
                self.assertEqual(resp_post.data["data"]["resolved_count"], 2)
                self.assertEqual(
                    resp_post.data["data"]["results"][1]["dossier"]["datasets_status"]["aggregation_scope"],
                    "tehsil_summary",
                )

                # 5. GET /api/v2/data_catalog/ (summary, dataset filter, search)
                req_cat = self.factory.get("/api/v2/data_catalog/", HTTP_X_API_KEY="test-key")
                resp_cat = data_catalog_v2(req_cat)
                self.assertEqual(resp_cat.status_code, 200)
                self.assertEqual(resp_cat.data["data"]["detail"], "summary")
                self.assertGreater(resp_cat.data["data"]["total_datasets"], 10)

                req_search = self.factory.get(
                    "/api/v2/data_catalog/",
                    {"search": "aquifer"},
                    HTTP_X_API_KEY="test-key",
                )
                resp_search = data_catalog_v2(req_search)
                self.assertEqual(resp_search.status_code, 200)
                self.assertEqual(resp_search.data["data"]["detail"], "full")
                self.assertGreaterEqual(resp_search.data["data"]["returned_datasets"], 1)

            # 6. Ungenerated tehsil returns 200 with datasets_status.generated=False & queues demand
            with patch("utilities.auth_check_decorator.validate_api_key", return_value=(True, None)), \
                 patch("public_api.batch_lookup.PRECOMPUTED_TEHSIL_WATERSHED_DIR", self.mws_dir), \
                 patch("public_api.batch_lookup.wfs_get_features", return_value=None), \
                 patch("public_api.batch_lookup.get_location_info_by_lat_lon", side_effect=RuntimeError("offline")), \
                 patch("public_api.batch_lookup.get_village_geometries_data", return_value=(False, "offline")), \
                 patch("waterrejuvenation.utils.get_waterbody_geometries_data", side_effect=RuntimeError("offline")), \
                 patch("public_api.place_dossier.excel_file_exists", return_value=(None, False)):
                req_un = self.factory.get(
                    "/api/v2/place_dossier/",
                    {"code": dp_10},
                    HTTP_X_API_KEY="test-key",
                )
                resp_un = place_dossier_v2(req_un)
                self.assertEqual(resp_un.status_code, 200)
                self.assertFalse(resp_un.data["data"]["datasets_status"]["generated"])
                self.assertTrue(resp_un.data["data"]["datasets_status"]["precompute_queued"])
                recs = get_precompute_recommendations(state="Rajasthan", artifact_type="tehsil_excel")
                self.assertGreaterEqual(recs["total_recommendations"], 1)

        # 7. Zero-dependency CLI offline encode/decode & mocked HTTP dossier/catalog
        out_enc = self.root / "enc.json"
        rc = corestack_cli.main(["encode", "--lat", "28.622788", "--lon", "77.213033", "--out", str(out_enc)])
        self.assertEqual(rc, 0)
        enc_data = json.loads(out_enc.read_text(encoding="utf-8"))
        self.assertEqual(enc_data["digipin"], "39J49LL8T4")

        out_dec = self.root / "dec.json"
        rc = corestack_cli.main(["decode", "39J 49LL 8T4", "--out", str(out_dec)])
        self.assertEqual(rc, 0)
        dec_data = json.loads(out_dec.read_text(encoding="utf-8"))
        self.assertEqual(dec_data["canonical_code"], "39J49LL8T4")

        with patch("utilities.corestack_cli._http_get", return_value=(200, "application/json", '{"status":"success","data":{"ok":true}}')):
            out_dos = self.root / "dos.json"
            rc = corestack_cli.main(["--api-key", "k", "dossier", "39J 49LL 8T4", "--out", str(out_dos)])
            self.assertEqual(rc, 0)
            self.assertEqual(json.loads(out_dos.read_text(encoding="utf-8"))["status"], "success")

            out_cat = self.root / "cat.json"
            rc = corestack_cli.main(["--api-key", "k", "catalog", "--search", "drought", "--out", str(out_cat)])
            self.assertEqual(rc, 0)
            self.assertEqual(json.loads(out_cat.read_text(encoding="utf-8"))["status"], "success")


class ForbiddenBrandWordInvariantTests(SimpleTestCase):
    def test_zero_forbidden_word_across_new_and_edited_code_in_both_repos(self):
        forbidden = "goo" + "gle"
        backend_root = Path(__file__).resolve().parent.parent
        frontend_root = backend_root.parent / "landscape-explorer"

        new_files = [
            *list((backend_root / "utilities" / "location_codes").rglob("*.py")),
            backend_root / "utilities" / "corestack_cli.py",
            backend_root / "public_api" / "location_code_service.py",
            backend_root / "public_api" / "place_dossier.py",
            backend_root / "public_api" / "llms_txt.py",
            backend_root / "public_api" / "schema.py",
            backend_root / "public_api" / "tasks.py",
            backend_root / "public_api" / "models.py",
            backend_root / "public_api" / "admin.py",
            backend_root / "public_api" / "migrations" / "0001_initial.py",
            backend_root / "public_api" / "management" / "commands" / "precompute_location_codes.py",
            backend_root / "plans" / "migrations" / "0003_planapp_location_codes.py",
            backend_root / "dpr" / "migrations" / "0003_dpr_location_codes.py",
            backend_root / "waterrejuvenation" / "migrations" / "0002_desilting_location_codes.py",
            backend_root / "community_engagement" / "migrations" / "0004_item_location_codes.py",
            frontend_root / "src" / "utils" / "locationCodes.js",
            frontend_root / "src" / "utils" / "locationCodes.test.js",
            frontend_root / "src" / "components" / "LocationCodeBadge.jsx",
            frontend_root / "src" / "components" / "LocationCodeBadge.test.jsx",
        ]
        for path in new_files:
            if not path.exists() or path.name == "test_engine.py":
                continue
            content = path.read_text(encoding="utf-8").lower()
            self.assertNotIn(forbidden, content, f"Forbidden word found in {path}")

        for repo in (backend_root, frontend_root):
            if not (repo / ".git").exists():
                continue
            diff = subprocess.check_output(
                ["git", "-C", str(repo), "diff", "-U0"]
            ).decode("utf-8", "ignore")
            for line in diff.splitlines():
                if line.startswith("+") and not line.startswith("+++"):
                    self.assertNotIn(
                        forbidden,
                        line.lower(),
                        f"Forbidden word found in added diff line in {repo.name}: {line}",
                    )
