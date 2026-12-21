from datetime import datetime, timezone as dt_timezone
from decimal import Decimal
from unittest.mock import patch

from django.test import TestCase

from dpr.models import ODK_settlement
from geoadmin.models import DistrictSOI, StateSOI, TehsilSOI
from organization.models import Organization
from plans.coordinate_backfill import (
    backfill_plan_coordinates,
    extract_candidate_village_name,
)
from plans.models import PlanApp
from projects.models import AppType, Project
from users.models import User


def _square_feature(vill_name, gp_name, lon_center, lat_center, size=0.02):
    half = size / 2.0
    ring = [
        [lon_center - half, lat_center - half],
        [lon_center + half, lat_center - half],
        [lon_center + half, lat_center + half],
        [lon_center - half, lat_center + half],
        [lon_center - half, lat_center - half],
    ]
    return {
        "type": "Feature",
        "properties": {"vill_name": vill_name, "gp_name": gp_name},
        "geometry": {"type": "Polygon", "coordinates": [ring]},
    }


class CoordinateBackfillTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        with patch("organization.signals.send_email_notification.delay"):
            cls.org = Organization.objects.create(name="Coord Test Org")
        cls.user = User.objects.create_user(
            username="coord_tester",
            email="coord_tester@example.com",
            password="testpassword123",
            organization=cls.org,
        )
        cls.state = StateSOI.objects.create(state_name="Odisha", active_status=True)
        cls.district = DistrictSOI.objects.create(
            state=cls.state, district_name="Dhenkanal", active_status=True
        )
        cls.tehsil = TehsilSOI.objects.create(
            district=cls.district, tehsil_name="Hindol", active_status=True
        )
        cls.project = Project.objects.create(
            name="Coord Project",
            organization=cls.org,
            app_type=AppType.WATERSHED,
            enabled=True,
            created_by=cls.user,
            updated_by=cls.user,
        )

    def test_extract_candidate_village_name(self):
        p = PlanApp(plan="Plan Rampur 2024 (North)", village_name="")
        self.assertEqual(extract_candidate_village_name(p), "Rampur")
        p2 = PlanApp(plan="Plan Ignored", village_name="Sitapur")
        self.assertEqual(extract_candidate_village_name(p2), "Sitapur")

    def test_four_tier_cascade_and_upgrade_to_odk_gps(self):
        # Plan A: has ODK settlement GPS -> Tier 1 (odk_gps)
        plan_gps = PlanApp.objects.create(
            plan="Plan GpsVillage",
            project=self.project,
            organization=self.org,
            state_soi=self.state,
            district_soi=self.district,
            tehsil_soi=self.tehsil,
            village_name="",
            gram_panchayat="Alpha GP",
            created_by=self.user,
        )
        ODK_settlement.objects.create(
            settlement_id="set-gps-1",
            settlement_name="S1",
            submission_time=datetime(2024, 6, 1, tzinfo=dt_timezone.utc),
            submitted_by="u",
            status_re="approved",
            latitude=20.70,
            longitude=85.50,
            block_name="Hindol",
            number_of_households=10,
            largest_caste="Single caste group",
            smallest_caste="SC",
            settlement_status="ok",
            plan_id=str(plan_gps.id),
            plan_name=plan_gps.plan,
            uuid="u-gps-1",
            farmer_family={},
            livestock_census={},
            nrega_job_aware=1,
            nrega_job_applied=1,
            nrega_past_work="yes",
            nrega_raise_demand="no",
            nrega_demand="",
            nrega_issues="",
            nrega_community="yes",
        )
        # Invalid (0,0) GPS point should be ignored by India bounding box
        ODK_settlement.objects.create(
            settlement_id="set-gps-zero",
            settlement_name="S0",
            submission_time=datetime(2024, 6, 2, tzinfo=dt_timezone.utc),
            submitted_by="u",
            status_re="approved",
            latitude=0.0,
            longitude=0.0,
            block_name="Hindol",
            number_of_households=5,
            largest_caste="Single caste group",
            smallest_caste="SC",
            settlement_status="ok",
            plan_id=str(plan_gps.id),
            plan_name=plan_gps.plan,
            uuid="u-gps-0",
            farmer_family={},
            livestock_census={},
            nrega_job_aware=1,
            nrega_job_applied=1,
            nrega_past_work="yes",
            nrega_raise_demand="no",
            nrega_demand="",
            nrega_issues="",
            nrega_community="yes",
        )

        # Plan B: empty plan matching village polygon via "Plan Rampura" (fuzzy -> Rampur) -> Tier 2
        plan_vill = PlanApp.objects.create(
            plan="Plan Rampura",
            project=self.project,
            organization=self.org,
            state_soi=self.state,
            district_soi=self.district,
            tehsil_soi=self.tehsil,
            village_name="",
            gram_panchayat="Rampur GP",
            created_by=self.user,
        )

        # Plan C: empty hamlet matching GP polygon -> Tier 3
        plan_gp = PlanApp.objects.create(
            plan="Plan UnknownHamlet",
            project=self.project,
            organization=self.org,
            state_soi=self.state,
            district_soi=self.district,
            tehsil_soi=self.tehsil,
            village_name="",
            gram_panchayat="Beta GP",
            created_by=self.user,
        )

        # Plan D: empty with unknown village & unknown GP -> Tier 4 (tehsil centroid)
        plan_tehsil = PlanApp.objects.create(
            plan="Plan CompletelyNew",
            project=self.project,
            organization=self.org,
            state_soi=self.state,
            district_soi=self.district,
            tehsil_soi=self.tehsil,
            village_name="",
            gram_panchayat="Unknown GP",
            created_by=self.user,
        )

        # Plan E: manual pin -> must NOT be overwritten
        plan_manual = PlanApp.objects.create(
            plan="Plan ManualPin",
            project=self.project,
            organization=self.org,
            state_soi=self.state,
            district_soi=self.district,
            tehsil_soi=self.tehsil,
            village_name="Rampur",
            gram_panchayat="Rampur GP",
            created_by=self.user,
            latitude=Decimal("20.99000000"),
            longitude=Decimal("85.99000000"),
            coord_source="manual",
        )

        fake_fc = {
            "type": "FeatureCollection",
            "features": [
                _square_feature("Rampur", "Rampur GP", 85.60, 20.60),
                _square_feature("OtherVillage", "Beta GP", 85.80, 20.80),
            ],
        }

        with patch(
            "plans.coordinate_backfill.get_village_geometries_data",
            return_value=(True, fake_fc),
        ) as mock_geom:
            stats = backfill_plan_coordinates()
            # Tehsil layer should only be fetched ONCE for all plans in Hindol
            self.assertEqual(mock_geom.call_count, 1)

        self.assertEqual(stats["updated"], 4)
        self.assertEqual(
            stats["by_source"],
            {
                "odk_gps": 1,
                "village_polygon": 1,
                "gp_centroid": 1,
                "tehsil_centroid": 1,
            },
        )

        plan_gps.refresh_from_db()
        self.assertEqual(plan_gps.coord_source, "odk_gps")
        self.assertAlmostEqual(float(plan_gps.latitude), 20.70, places=4)

        plan_vill.refresh_from_db()
        self.assertEqual(plan_vill.coord_source, "village_polygon")
        self.assertAlmostEqual(float(plan_vill.latitude), 20.60, places=4)

        plan_gp.refresh_from_db()
        self.assertEqual(plan_gp.coord_source, "gp_centroid")
        self.assertAlmostEqual(float(plan_gp.latitude), 20.80, places=4)

        plan_tehsil.refresh_from_db()
        self.assertEqual(plan_tehsil.coord_source, "tehsil_centroid")
        self.assertAlmostEqual(float(plan_tehsil.latitude), 20.70, places=4)

        plan_manual.refresh_from_db()
        self.assertEqual(plan_manual.coord_source, "manual")
        self.assertEqual(plan_manual.latitude, Decimal("20.99000000"))

        # Now real GPS data arrives for plan_vill -> periodic run upgrades it to odk_gps!
        ODK_settlement.objects.create(
            settlement_id="set-vill-new",
            settlement_name="SN",
            submission_time=datetime(2025, 1, 10, tzinfo=dt_timezone.utc),
            submitted_by="u",
            status_re="approved",
            latitude=20.6123,
            longitude=85.6123,
            block_name="Hindol",
            number_of_households=12,
            largest_caste="Single caste group",
            smallest_caste="ST",
            settlement_status="ok",
            plan_id=str(plan_vill.id),
            plan_name=plan_vill.plan,
            uuid="u-vill-new",
            farmer_family={},
            livestock_census={},
            nrega_job_aware=1,
            nrega_job_applied=1,
            nrega_past_work="yes",
            nrega_raise_demand="no",
            nrega_demand="",
            nrega_issues="",
            nrega_community="yes",
        )
        with patch(
            "plans.coordinate_backfill.get_village_geometries_data",
            return_value=(True, fake_fc),
        ):
            upgrade_stats = backfill_plan_coordinates()

        self.assertEqual(upgrade_stats["upgraded_to_odk_gps"], 1)
        plan_vill.refresh_from_db()
        self.assertEqual(plan_vill.coord_source, "odk_gps")
        self.assertAlmostEqual(float(plan_vill.latitude), 20.6123, places=4)
