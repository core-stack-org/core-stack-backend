from datetime import datetime, timezone as dt_timezone
from decimal import Decimal
from unittest.mock import patch

from django.contrib.admin.sites import AdminSite
from django.core.management import call_command
from django.db import IntegrityError, connection, transaction
from django.test import RequestFactory, TestCase
from django.test.utils import CaptureQueriesContext
from rest_framework.test import APIRequestFactory

from dpr.admin import DPRReportAdmin
from dpr.api import dpr_demands_dashboard, dpr_livestock, dpr_settlements
from dpr.demand_summary import (
    backfill_agrohorticulture_submission_time,
    get_demand_type_counts_from_summary,
    get_demands_dashboard,
    refresh_plan_demand_summary,
)
from dpr.models import (
    Agri_maintenance,
    DPR_Report,
    DPRStatusHistory,
    GW_maintenance,
    ODK_agri,
    ODK_agrohorticulture,
    ODK_groundwater,
    ODK_livelihood,
    ODK_settlement,
    PlanDemandSummary,
    SWB_RS_maintenance,
    SWB_maintenance,
)
from dpr.services import (
    get_dpr_report_status,
    get_dpr_report_status_summary,
    get_dpr_status_tracking,
    patch_dpr_report_status,
    update_demand_status,
)
from dpr.tasks import get_or_generate_dpr
from geoadmin.models import DistrictSOI, StateSOI, TehsilSOI
from moderation.views import SubmissionsOfPlan
from organization.models import Organization
from plans.models import PlanApp
from projects.models import AppType, Project
from users.models import User


def _dt(year, month=6, day=15):
    return datetime(year, month, day, 10, 0, tzinfo=dt_timezone.utc)


class DemandsSummaryAndPerfTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        with patch("organization.signals.send_email_notification.delay"):
            cls.org = Organization.objects.create(name="Partner Org A")
            cls.org_b = Organization.objects.create(name="Partner Org B")
        cls.user = User.objects.create_user(
            username="dpr_tester",
            email="dpr_tester@example.com",
            password="testpassword123",
            organization=cls.org,
        )
        cls.state = StateSOI.objects.create(state_name="Odisha", active_status=True)
        cls.district1 = DistrictSOI.objects.create(
            state=cls.state, district_name="Dhenkanal", active_status=True
        )
        cls.district2 = DistrictSOI.objects.create(
            state=cls.state, district_name="Angul", active_status=True
        )
        cls.tehsil1 = TehsilSOI.objects.create(
            district=cls.district1, tehsil_name="Hindol", active_status=True
        )
        cls.tehsil2 = TehsilSOI.objects.create(
            district=cls.district2, tehsil_name="Athmallik", active_status=True
        )
        cls.project = Project.objects.create(
            name="Odisha Watershed",
            organization=cls.org,
            app_type=AppType.WATERSHED,
            enabled=True,
            created_by=cls.user,
            updated_by=cls.user,
        )
        cls.plan1 = PlanApp.objects.create(
            plan="Plan Rampur",
            project=cls.project,
            organization=cls.org,
            state_soi=cls.state,
            district_soi=cls.district1,
            tehsil_soi=cls.tehsil1,
            village_name="Rampur",
            gram_panchayat="Rampur GP",
            created_by=cls.user,
            latitude=Decimal("20.66000000"),
            longitude=Decimal("85.59000000"),
        )
        cls.plan2 = PlanApp.objects.create(
            plan="Plan Sitapur",
            project=cls.project,
            organization=cls.org_b,
            state_soi=cls.state,
            district_soi=cls.district2,
            tehsil_soi=cls.tehsil2,
            village_name="Sitapur",
            gram_panchayat="Sitapur GP",
            created_by=cls.user,
            latitude=Decimal("20.84000000"),
            longitude=Decimal("84.54000000"),
        )
        # Excluded test plan
        cls.test_plan = PlanApp.objects.create(
            plan="Test Demo Plan",
            project=cls.project,
            organization=cls.org,
            state_soi=cls.state,
            district_soi=cls.district1,
            tehsil_soi=cls.tehsil1,
            village_name="Test",
            gram_panchayat="Test GP",
            created_by=cls.user,
        )

    def setUp(self):
        # Plan 1 demands across 2024 & 2025
        self.gw1 = ODK_groundwater.objects.create(
            recharge_structure_id="gw-1",
            uuid="u-gw-1",
            submission_time=_dt(2024),
            beneficiary_settlement="S1",
            block_name="Hindol",
            work_type="Check Dam",
            plan_id=str(self.plan1.id),
            plan_name=self.plan1.plan,
            latitude=20.66,
            longitude=85.59,
            status_re="approved",
            system={},
            gps_point={},
            data_groundwater={"demand_type": "Community", "select_gender": "Female"},
            recharge_structure_demand_status="APPROVED",
        )
        # Rejected by ODK reviewer -> must be excluded
        ODK_groundwater.objects.create(
            recharge_structure_id="gw-rej",
            uuid="u-gw-rej",
            submission_time=_dt(2024),
            beneficiary_settlement="S1",
            block_name="Hindol",
            work_type="Check Dam",
            plan_id=str(self.plan1.id),
            plan_name=self.plan1.plan,
            latitude=20.66,
            longitude=85.59,
            status_re="rejected",
            system={},
            gps_point={},
            data_groundwater={"demand_type": "Community"},
            recharge_structure_demand_status="PENDING",
        )
        GW_maintenance.objects.create(
            uuid="u-gwm-1",
            plan_id=str(self.plan1.id),
            plan_name=self.plan1.plan,
            latitude=20.66,
            longitude=85.59,
            status_re="approved",
            work_id="w1",
            corresponding_work_id="cw1",
            submission_time=_dt(2025),
            data_gw_maintenance={"demand_type": "Private", "select_gender": "Male"},
            recharge_structure_maintenance_status="SUBMITTED",
        )
        ODK_agri.objects.create(
            irrigation_work_id="ag-1",
            uuid="u-ag-1",
            submission_time=_dt(2024),
            beneficiary_settlement="S1",
            block_name="Hindol",
            work_type="Farm Pond",
            plan_id=str(self.plan1.id),
            plan_name=self.plan1.plan,
            latitude=20.66,
            longitude=85.59,
            status_re="approved",
            system={},
            gps_point={},
            data_agri={"demand_type_irrigation": "Individual Demand", "gender": "Female"},
            irrigation_work_demand_status="PENDING",
        )
        Agri_maintenance.objects.create(
            uuid="u-agm-1",
            plan_id=str(self.plan1.id),
            plan_name=self.plan1.plan,
            latitude=20.66,
            longitude=85.59,
            status_re="approved",
            work_id="w2",
            corresponding_work_id="cw2",
            submission_time=_dt(2025),
            data_agri_maintenance={"demand_type": "Community Demand"},
            irrigation_structure_maintenance_status="APPROVED",
        )
        SWB_maintenance.objects.create(
            uuid="u-swb-1",
            plan_id=str(self.plan1.id),
            plan_name=self.plan1.plan,
            latitude=20.66,
            longitude=85.59,
            status_re="approved",
            work_id="w3",
            corresponding_work_id="cw3",
            submission_time=_dt(2024),
            data_swb_maintenance={"demand_type": "Public", "select_gender": "Male"},
            swb_maintenance_status="SUBMITTED",
        )
        SWB_RS_maintenance.objects.create(
            uuid="u-swbrs-1",
            plan_id=str(self.plan1.id),
            plan_name=self.plan1.plan,
            latitude=20.66,
            longitude=85.59,
            status_re="approved",
            work_id="w4",
            corresponding_work_id="cw4",
            submission_time=_dt(2025),
            data_swb_rs_maintenance={"demand_type": "Community", "select_gender": "Female"},
            swb_rs_maintenance_status="APPROVED",
        )
        # Agrohorticulture with NULL submission_time -> extracted from __system.submissionDate
        self.agro = ODK_agrohorticulture.objects.create(
            uuid="u-agro-1",
            plan_id=str(self.plan1.id),
            plan_name=self.plan1.plan,
            latitude=20.66,
            longitude=85.59,
            status_re="approved",
            submission_time=None,
            data_agohorticulture={
                "__system": {"submissionDate": "2025-08-10T09:30:00Z"},
                "demand_type_plantations": "Individual Demand",
                "gender": "Female",
            },
            agrohorticulture_demand_status="APPROVED",
        )
        # Livelihood record with 2 active sub-demands (livestock + plantation) -> both under livelihood
        ODK_livelihood.objects.create(
            uuid="u-liv-1",
            beneficiary_settlement="S1",
            block_name="Hindol",
            beneficiary_contact="0",
            livestock_development="yes",
            submission_time=_dt(2024),
            fisheries="no",
            common_asset="no",
            plan_id=str(self.plan1.id),
            plan_name=self.plan1.plan,
            latitude=20.66,
            longitude=85.59,
            status_re="approved",
            system={},
            gps_point={},
            data_livelihood={
                "Livestock": {
                    "is_demand_livestock": "yes",
                    "livestock_demand": "Individual Demand",
                    "gender_livestock": "Female",
                },
                "plantations": {
                    "select_plantation_demands": "yes",
                    "demand_type_plantations": "Community",
                    "gender": "Male",
                },
            },
            livestock_demand_status="APPROVED",
            plantation_demand_status="PENDING",
        )
        # Plan 2 (Org B, District 2, year 2023)
        ODK_groundwater.objects.create(
            recharge_structure_id="gw-p2",
            uuid="u-gw-p2",
            submission_time=_dt(2023),
            beneficiary_settlement="S2",
            block_name="Athmallik",
            work_type="Percolation Tank",
            plan_id=str(self.plan2.id),
            plan_name=self.plan2.plan,
            latitude=20.84,
            longitude=84.54,
            status_re="approved",
            system={},
            gps_point={},
            data_groundwater={"demand_type": "Community", "select_gender": "Female"},
            recharge_structure_demand_status="SUBMITTED",
        )
        # Test plan demand -> should be excluded from geo rollups
        ODK_groundwater.objects.create(
            recharge_structure_id="gw-test",
            uuid="u-gw-test",
            submission_time=_dt(2024),
            beneficiary_settlement="ST",
            block_name="Hindol",
            work_type="Check Dam",
            plan_id=str(self.test_plan.id),
            plan_name=self.test_plan.plan,
            latitude=20.66,
            longitude=85.59,
            status_re="approved",
            system={},
            gps_point={},
            data_groundwater={"demand_type": "Community"},
            recharge_structure_demand_status="PENDING",
        )

    def test_backfill_agrohorticulture_and_full_dashboard_rollup(self):
        updated = backfill_agrohorticulture_submission_time()
        self.assertEqual(updated, 1)
        self.agro.refresh_from_db()
        self.assertEqual(self.agro.submission_time.year, 2025)

        inserted = refresh_plan_demand_summary()
        self.assertGreater(inserted, 0)

        # State-level view across all years (excludes test_plan -> 9 on plan1 + 1 on plan2 = 10)
        res = get_demands_dashboard({"state_id": self.state.id})
        self.assertEqual(res["scope"]["level"], "state")
        self.assertEqual(res["scope"]["name"], "Odisha")
        self.assertEqual(res["available_years"], [2023, 2024, 2025])
        self.assertEqual(res["overview"]["total_demands"], 10)
        self.assertEqual(res["overview"]["plan_count"], 2)
        self.assertEqual(res["overview"]["demand_type"], {"new": 6, "maintenance": 4})
        self.assertEqual(
            res["overview"]["ownership"],
            {"community": 6, "individual": 4, "unclassified": 0},
        )
        # Approval status semantics: pending=2, submitted=3, approved=5
        self.assertEqual(res["overview"]["approval_status"]["pending"], 2)
        self.assertEqual(res["overview"]["approval_status"]["submitted"], 3)
        self.assertEqual(res["overview"]["approval_status"]["approved"], 5)
        self.assertEqual(res["overview"]["approval_status"]["approval_pct"], 50.0)

        # 5 sectors check — livelihood plantations stay under livelihood (2 items), agrohorti has 1
        sectors = {c["key"]: c for c in res["by_category"]}
        self.assertEqual(sectors["groundwater_recharge"]["total"], 3)
        self.assertEqual(sectors["groundwater_recharge"]["new"], 2)
        self.assertEqual(sectors["groundwater_recharge"]["maintenance"], 1)
        self.assertEqual(sectors["irrigation"]["total"], 2)
        self.assertEqual(sectors["surface_water_maint"]["total"], 2)
        self.assertEqual(sectors["agrohorticulture"]["total"], 1)
        self.assertEqual(sectors["livelihood"]["total"], 2)
        self.assertEqual(sectors["livelihood"]["gender"]["female_pct"], 50.0)

        # Map pins at state scope -> district pins
        self.assertEqual(res["map_pins"]["level"], "district")
        pins = {p["name"]: p for p in res["map_pins"]["items"]}
        self.assertEqual(pins["Dhenkanal"]["total_demands"], 9)
        self.assertEqual(pins["Angul"]["total_demands"], 1)

        # Cumulative multi-year filter (2024 + 2025 -> drops 2023 Angul demand, keeps available_years!)
        res_24_25 = get_demands_dashboard(
            {"state_id": self.state.id, "years": [2024, 2025]}
        )
        self.assertEqual(res_24_25["available_years"], [2023, 2024, 2025])
        self.assertEqual(res_24_25["overview"]["total_demands"], 9)

        # Organization filter
        res_org_b = get_demands_dashboard(
            {"state_id": self.state.id, "organization_id": str(self.org_b.id)}
        )
        self.assertEqual(res_org_b["overview"]["total_demands"], 1)

        # Drill-down to Tehsil -> plan pins
        res_tehsil = get_demands_dashboard({"tehsil_id": self.tehsil1.id})
        self.assertEqual(res_tehsil["map_pins"]["level"], "plan")
        self.assertEqual(len(res_tehsil["map_pins"]["items"]), 1)
        self.assertEqual(res_tehsil["map_pins"]["items"][0]["id"], self.plan1.id)

        # Explicit plan_id lookup works even for test_plan
        res_test_plan = get_demands_dashboard({"plan_id": self.test_plan.id})
        self.assertEqual(res_test_plan["overview"]["total_demands"], 1)
        self.assertEqual(res_test_plan["map_pins"]["level"], None)

    def test_incremental_refresh_on_demand_status_update(self):
        refresh_plan_demand_summary()
        before = get_demands_dashboard({"plan_id": self.plan1.id})
        self.assertEqual(before["overview"]["approval_status"]["approved"], 5)
        self.assertEqual(before["overview"]["approval_status"]["rejected"], 0)

        result, err = update_demand_status(
            self.plan1.id, "groundwater", self.gw1.recharge_structure_id, "REJECTED"
        )
        self.assertIsNone(err)
        self.assertEqual(result["status"], "REJECTED")

        after = get_demands_dashboard({"plan_id": self.plan1.id})
        self.assertEqual(after["overview"]["approval_status"]["approved"], 4)
        self.assertEqual(after["overview"]["approval_status"]["rejected"], 1)

    def test_meta_stats_summary_helper_matches_rollup(self):
        refresh_plan_demand_summary()
        counts = get_demand_type_counts_from_summary([str(self.plan1.id)])
        self.assertEqual(
            counts,
            {
                "community_demands": 5,
                "individual_demands": 4,
                "unclassified_demands": 0,
                "total_classified_demands": 9,
                "total_demands": 9,
            },
        )

    def test_demands_dashboard_endpoint_validation_and_response(self):
        refresh_plan_demand_summary()
        factory = APIRequestFactory()

        with patch(
            "utilities.auth_check_decorator.check_authentication",
            return_value={"valid": True, "user_info": self.user, "auth_method": "JWT"},
        ):
            req = factory.get(
                f"/api/v1/dpr_data/demands-dashboard/?state_id={self.state.id}&years=2024,2025"
            )
            resp = dpr_demands_dashboard(req)
            self.assertEqual(resp.status_code, 200)
            self.assertEqual(resp.data["overview"]["total_demands"], 9)

            bad_req = factory.get("/api/v1/dpr_data/demands-dashboard/?years=notayear")
            bad_resp = dpr_demands_dashboard(bad_req)
            self.assertEqual(bad_resp.status_code, 400)

    def test_status_tracking_uses_single_pass_per_table(self):
        with CaptureQueriesContext(connection) as ctx:
            data = get_dpr_status_tracking(self.plan1.id)
        # Collapsed from 45 queries down to 12 (one per distinct model)
        self.assertLessEqual(len(ctx.captured_queries), 12)
        statuses = {s["key"]: s for s in data["statuses"]}
        sub_map = {ss["key"]: ss["count"] for ss in statuses["SUBMITTED"]["sub_sections"]}
        self.assertEqual(sub_map["DEMANDS_SUBMITTED"], 2)
        self.assertEqual(statuses["APPROVED"]["count"], 5)

    def test_sql_pagination_on_dpr_and_moderation_endpoints(self):
        for i in range(5):
            ODK_settlement.objects.create(
                settlement_id=f"set-{i}",
                settlement_name=f"Settlement {i}",
                submission_time=_dt(2024, 6, i + 1),
                submitted_by="tester",
                status_re="approved",
                latitude=20.66,
                longitude=85.59,
                block_name="Hindol",
                number_of_households=10 + i,
                largest_caste="Single caste group",
                smallest_caste="SC",
                settlement_status="active",
                plan_id=str(self.plan1.id),
                plan_name=self.plan1.plan,
                uuid=f"u-set-{i}",
                farmer_family={"marginal_farmers": "5"},
                livestock_census={"Goats": "10", "Cattle": "4"},
                nrega_job_aware=5,
                nrega_job_applied=3,
                nrega_past_work="yes",
                nrega_raise_demand="yes",
                nrega_demand="bunding",
                nrega_issues="none",
                nrega_community="yes",
                data_settlement={"count_sc": "5"},
            )

        factory = APIRequestFactory()
        with patch(
            "utilities.auth_check_decorator.check_authentication",
            return_value={"valid": True, "user_info": self.user, "auth_method": "JWT"},
        ):
            req = factory.get(
                f"/api/v1/dpr_data/{self.plan1.id}/settlements/?page=1&page_size=2"
            )
            resp = dpr_settlements(req, self.plan1.id)
            self.assertEqual(resp.status_code, 200)
            self.assertEqual(resp.data["count"], 5)
            self.assertEqual(len(resp.data["results"]), 2)

            req_lv = factory.get(
                f"/api/v1/dpr_data/{self.plan1.id}/livestock/?page=2&page_size=2"
            )
            resp_lv = dpr_livestock(req_lv, self.plan1.id)
            self.assertEqual(resp_lv.status_code, 200)
            self.assertEqual(resp_lv.data["count"], 5)
            self.assertEqual(len(resp_lv.data["results"]), 2)

        mod_page = SubmissionsOfPlan.get_settlement(self.plan1.id, page=1)
        self.assertEqual(mod_page["total_objects"], 5)
        self.assertEqual(len(mod_page["data"]), 5)

    def test_dpr_report_status_summary_uses_cumulative_generated(self):
        DPR_Report.objects.create(
            plan_id=self.plan1, plan_name=self.plan1.plan, status="COMPLETED"
        )
        DPR_Report.objects.create(
            plan_id=self.plan2, plan_name=self.plan2.plan, status="APPROVED"
        )
        # Transient GENERATING row must be excluded from summary
        gen_plan = PlanApp.objects.create(
            plan="Plan InProgress",
            project=self.project,
            organization=self.org,
            state_soi=self.state,
            district_soi=self.district1,
            tehsil_soi=self.tehsil1,
            village_name="InProgress",
            gram_panchayat="GP",
            created_by=self.user,
        )
        DPR_Report.objects.create(
            plan_id=gen_plan, plan_name=gen_plan.plan, status="GENERATING"
        )
        # COMPLETED stays COMPLETED on single-plan lookup, with split fields
        single = get_dpr_report_status(self.plan1.id)
        self.assertEqual(single["status"], "COMPLETED")
        self.assertEqual(single["generation_status"], "GENERATED")
        self.assertIsNone(single["review_status"])

        approved_single = get_dpr_report_status(self.plan2.id)
        self.assertEqual(approved_single["status"], "APPROVED")
        self.assertEqual(approved_single["generation_status"], "GENERATED")
        self.assertEqual(approved_single["review_status"], "APPROVED")

        # FAILED row is also excluded from summary
        failed_plan = PlanApp.objects.create(
            plan="Plan Failed",
            project=self.project,
            organization=self.org,
            state_soi=self.state,
            district_soi=self.district1,
            tehsil_soi=self.tehsil1,
            village_name="Failed",
            gram_panchayat="GP",
            created_by=self.user,
        )
        DPR_Report.objects.create(
            plan_id=failed_plan,
            plan_name=failed_plan.plan,
            generation_status="FAILED",
        )

        summary = get_dpr_report_status_summary({"state_id": self.state.id})
        self.assertNotIn("PENDING", summary["breakdown"])
        self.assertEqual(summary["total"], 2)
        self.assertEqual(summary["breakdown"]["GENERATED"], 2)
        self.assertEqual(summary["breakdown"]["COMPLETED"], 1)
        self.assertEqual(summary["breakdown"]["SUBMITTED"], 1)
        self.assertEqual(summary["breakdown"]["APPROVED"], 1)
        self.assertEqual(summary["breakdown"]["REJECTED"], 0)
        self.assertEqual(summary["breakdown"]["REVERTED"], 0)

    def test_regeneration_preserves_review_status_and_handles_failure(self):
        report = DPR_Report.objects.create(
            plan_id=self.plan1,
            plan_name=self.plan1.plan,
            generation_status="GENERATED",
            review_status="APPROVED",
        )
        self.assertEqual(report.status, "APPROVED")

        with (
            patch("dpr.tasks.sync_odk_to_csdb"),
            patch("dpr.tasks.generate_dpr_pdf", return_value=b"%PDF"),
            patch("dpr.tasks.upload_dpr_to_s3", return_value="https://s3/new.pdf"),
        ):
            updated, was_regen = get_or_generate_dpr(
                self.plan1, regenerate=True, language="en"
            )
        self.assertTrue(was_regen)
        updated.refresh_from_db()
        self.assertEqual(updated.generation_status, "GENERATED")
        self.assertEqual(updated.review_status, "APPROVED")
        self.assertEqual(updated.status, "APPROVED")

        # Failure during regeneration marks generation_status=FAILED but preserves APPROVED
        with (
            patch("dpr.tasks.sync_odk_to_csdb"),
            patch("dpr.tasks.generate_dpr_pdf", side_effect=RuntimeError("boom")),
        ):
            with self.assertRaises(RuntimeError):
                get_or_generate_dpr(self.plan1, regenerate=True, language="en")

        updated.refresh_from_db()
        self.assertEqual(updated.generation_status, "FAILED")
        self.assertEqual(updated.review_status, "APPROVED")
        self.assertEqual(updated.status, "APPROVED")

    def test_dpr_status_history_and_one_to_one_and_backfill(self):
        report = DPR_Report.objects.create(
            plan_id=self.plan1,
            plan_name=self.plan1.plan,
            generation_status="GENERATED",
        )

        # OneToOne constraint prevents duplicate reports per plan
        with self.assertRaises(IntegrityError):
            with transaction.atomic():
                DPR_Report.objects.create(
                    plan_id=self.plan1, plan_name=self.plan1.plan
                )

        # API patch records history (None -> SUBMITTED -> APPROVED)
        res1, err1 = patch_dpr_report_status(
            self.plan1.id, {"status": "SUBMITTED"}, self.user
        )
        self.assertIsNone(err1)
        self.assertEqual(res1["review_status"], "SUBMITTED")
        self.assertEqual(res1["status"], "SUBMITTED")

        res2, err2 = patch_dpr_report_status(
            self.plan1.id, {"status": "APPROVED"}, self.user
        )
        self.assertIsNone(err2)
        self.assertEqual(res2["review_status"], "APPROVED")

        # Admin save_model records history when review_status is reverted/changed
        admin_obj = DPRReportAdmin(DPR_Report, AdminSite())
        req = RequestFactory().post("/admin/dpr/dpr_report/")
        req.user = self.user
        report.refresh_from_db()
        report.review_status = "REVERTED"
        admin_obj.save_model(req, report, form=None, change=True)

        history = list(
            DPRStatusHistory.objects.filter(report=report)
            .order_by("id")
            .values_list("old_status", "new_status", "source", "changed_by_id")
        )
        self.assertEqual(
            history,
            [
                (None, "SUBMITTED", "api", self.user.id),
                ("SUBMITTED", "APPROVED", "api", self.user.id),
                ("APPROVED", "REVERTED", "admin", self.user.id),
            ],
        )

        # Backfill command populates generation_status & review_status from legacy rows
        r2 = DPR_Report.objects.create(plan_id=self.plan2, plan_name=self.plan2.plan)
        DPR_Report.objects.filter(pk=r2.pk).update(
            status="APPROVED", generation_status="GENERATED", review_status=None
        )
        call_command("backfill_dpr_report_statuses")
        r2.refresh_from_db()
        self.assertEqual(r2.generation_status, "GENERATED")
        self.assertEqual(r2.review_status, "APPROVED")
        self.assertEqual(r2.status, "APPROVED")
