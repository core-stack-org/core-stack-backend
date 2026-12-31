# plans/tests.py
import csv
import os
import tempfile
from datetime import datetime, timezone
from unittest.mock import patch

from django.db import connection
from django.test import TestCase
from django.test.utils import CaptureQueriesContext
from django.urls import reverse
from rest_framework.test import APITestCase, APIClient
from rest_framework import status

from dpr.models import ODK_settlement
from .models import PlanApp
from geoadmin.models import DistrictSOI, StateSOI, TehsilSOI
from .utils import fetch_db_data
from projects.models import Project, AppType
from organization.models import Organization
from users.models import User, UserProjectGroup
from django.contrib.auth.models import Group, Permission


class PlanModelTest(TestCase):
    def setUp(self):
        # Create organization
        self.organization = Organization.objects.create(name="Test Organization")

        # Create user
        self.user = User.objects.create_user(
            username="testuser",
            email="test@example.com",
            password="password123",
            organization=self.organization,
        )

        # Create project with app_type
        self.project = Project.objects.create(
            name="Test Project",
            organization=self.organization,
            app_type=AppType.WATERSHED,
            enabled=True,
            created_by=self.user,
            updated_by=self.user,
        )

    def test_plan_creation(self):
        plan = PlanApp.objects.create(
            plan="Test Watershed Plan",
            project=self.project,
            organization=self.organization,
            village_name="Test Village",
            gram_panchayat="Test GP",
            created_by=self.user,
        )

        # Check model attributes
        self.assertEqual(plan.plan, "Test Watershed Plan")
        self.assertEqual(plan.project, self.project)
        self.assertEqual(plan.organization, self.organization)
        self.assertEqual(plan.created_by, self.user)


class PlanAPITest(APITestCase):
    def setUp(self):
        self.client = APIClient()

        # Create organization
        self.organization = Organization.objects.create(name="Test Organization")

        # New plans need an active SOI state, district and tehsil
        self.state_soi = StateSOI.objects.create(
            state_name="Test State", active_status=True
        )
        self.district_soi = DistrictSOI.objects.create(
            state=self.state_soi, district_name="Test District", active_status=True
        )
        self.tehsil_soi = TehsilSOI.objects.create(
            district=self.district_soi, tehsil_name="Test Tehsil", active_status=True
        )

        # Create admin user
        self.admin_user = User.objects.create_user(
            username="admin",
            email="admin@example.com",
            password="password123",
            organization=self.organization,
            is_superadmin=True,
        )

        # Create project with app_type
        self.project = Project.objects.create(
            name="Test Project",
            organization=self.organization,
            app_type=AppType.WATERSHED,
            enabled=True,
            created_by=self.admin_user,
            updated_by=self.admin_user,
        )

        # Create edit user
        self.edit_user = User.objects.create_user(
            username="editor",
            email="editor@example.com",
            password="password123",
            organization=self.organization,
        )

        # Create view user
        self.view_user = User.objects.create_user(
            username="viewer",
            email="viewer@example.com",
            password="password123",
            organization=self.organization,
        )

        # Create groups and permissions
        self.admin_group = Group.objects.create(name="Project Admin")
        self.editor_group = Group.objects.create(name="Project Editor")
        self.viewer_group = Group.objects.create(name="Project Viewer")

        # Create permissions
        Permission.objects.get_or_create(
            codename="view_watershed",
            name="Can view watershed planning data",
            content_type_id=1,  # This would typically be correct content type ID
        )

        Permission.objects.get_or_create(
            codename="add_watershed",
            name="Can add watershed planning data",
            content_type_id=1,
        )

        Permission.objects.get_or_create(
            codename="change_watershed",
            name="Can change watershed planning data",
            content_type_id=1,
        )

        Permission.objects.get_or_create(
            codename="delete_watershed",
            name="Can delete watershed planning data",
            content_type_id=1,
        )

        # Assign permissions to groups
        view_perm = Permission.objects.get(codename="view_watershed")
        add_perm = Permission.objects.get(codename="add_watershed")
        change_perm = Permission.objects.get(codename="change_watershed")
        delete_perm = Permission.objects.get(codename="delete_watershed")

        self.admin_group.permissions.add(view_perm, add_perm, change_perm, delete_perm)
        self.editor_group.permissions.add(view_perm, add_perm, change_perm)
        self.viewer_group.permissions.add(view_perm)

        # Assign users to project roles
        UserProjectGroup.objects.create(
            user=self.edit_user, project=self.project, group=self.editor_group
        )

        UserProjectGroup.objects.create(
            user=self.view_user, project=self.project, group=self.viewer_group
        )

        # Create a test plan
        self.plan = PlanApp.objects.create(
            plan="Test Watershed Plan",
            project=self.project,
            organization=self.organization,
            village_name="Test Village",
            gram_panchayat="Test GP",
            created_by=self.admin_user,
        )

        # URLs
        self.plans_list_url = reverse(
            "project-plan-list", kwargs={"project_pk": self.project.pk}
        )
        self.plan_detail_url = reverse(
            "project-plan-detail",
            kwargs={"project_pk": self.project.pk, "pk": self.plan.pk},
        )

    def test_list_plans_as_admin(self):
        self.client.force_authenticate(user=self.admin_user)
        response = self.client.get(self.plans_list_url)

        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(len(response.data), 1)

    def test_list_plans_as_editor(self):
        self.client.force_authenticate(user=self.edit_user)
        response = self.client.get(self.plans_list_url)

        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(len(response.data), 1)

    def test_list_plans_as_viewer(self):
        self.client.force_authenticate(user=self.view_user)
        response = self.client.get(self.plans_list_url)

        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(len(response.data), 1)

    def test_create_plan_as_admin(self):
        self.client.force_authenticate(user=self.admin_user)
        data = {
            "plan": "New Watershed Plan",
            "state_soi": self.state_soi.pk,
            "district_soi": self.district_soi.pk,
            "tehsil_soi": self.tehsil_soi.pk,
            "facilitator_name": "Test Facilitator",
            "village_name": "New Village",
            "gram_panchayat": "New GP",
        }

        response = self.client.post(self.plans_list_url, data)

        self.assertEqual(response.status_code, status.HTTP_201_CREATED)
        self.assertEqual(response.data["plan_data"]["plan"], "New Watershed Plan")

        # Check plan was created in database
        self.assertEqual(PlanApp.objects.count(), 2)

    def test_create_plan_as_editor(self):
        self.client.force_authenticate(user=self.edit_user)
        data = {
            "plan": "Editor Plan",
            "state_soi": self.state_soi.pk,
            "district_soi": self.district_soi.pk,
            "tehsil_soi": self.tehsil_soi.pk,
            "facilitator_name": "Test Facilitator",
            "village_name": "Editor Village",
            "gram_panchayat": "Editor GP",
        }

        response = self.client.post(self.plans_list_url, data)

        # Editor should be able to create plans
        self.assertEqual(response.status_code, status.HTTP_201_CREATED)
        self.assertEqual(response.data["plan_data"]["plan"], "Editor Plan")

    def test_create_plan_as_viewer(self):
        self.client.force_authenticate(user=self.view_user)
        data = {
            "plan": "Viewer Plan",
            "state_soi": self.state_soi.pk,
            "district_soi": self.district_soi.pk,
            "tehsil_soi": self.tehsil_soi.pk,
            "facilitator_name": "Test Facilitator",
            "village_name": "Viewer Village",
            "gram_panchayat": "Viewer GP",
        }

        response = self.client.post(self.plans_list_url, data)

        # Viewer should not be able to create plans
        self.assertEqual(response.status_code, status.HTTP_403_FORBIDDEN)

    def test_update_plan_as_admin(self):
        self.client.force_authenticate(user=self.admin_user)
        data = {
            "plan": "Updated Plan",
            "village_name": "Updated Village",
            "gram_panchayat": "Updated GP",
        }

        response = self.client.put(self.plan_detail_url, data)

        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(response.data["plan_data"]["plan"], "Updated Plan")

        # Verify database was updated
        updated_plan = PlanApp.objects.get(pk=self.plan.pk)
        self.assertEqual(updated_plan.plan, "Updated Plan")

    def test_update_plan_as_editor(self):
        self.client.force_authenticate(user=self.edit_user)
        response = self.client.patch(self.plan_detail_url, {"plan": "Editor Updated"})

        # Editor should be able to update plans
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(response.data["plan_data"]["plan"], "Editor Updated")

    def test_update_plan_as_viewer(self):
        self.client.force_authenticate(user=self.view_user)
        data = {"plan": "Viewer Updated"}

        response = self.client.patch(self.plan_detail_url, data)

        # Viewer should not be able to update plans
        self.assertEqual(response.status_code, status.HTTP_403_FORBIDDEN)

    def test_delete_plan_as_admin(self):
        self.client.force_authenticate(user=self.admin_user)
        response = self.client.delete(self.plan_detail_url)

        self.assertEqual(response.status_code, status.HTTP_204_NO_CONTENT)

        # Verify plan was deleted
        self.assertEqual(PlanApp.objects.count(), 0)

    def test_delete_plan_as_editor(self):
        self.client.force_authenticate(user=self.edit_user)
        response = self.client.delete(self.plan_detail_url)

        # Editor should not be able to delete plans
        self.assertEqual(response.status_code, status.HTTP_403_FORBIDDEN)

        # Verify plan was not deleted
        self.assertEqual(PlanApp.objects.count(), 1)

    def test_delete_plan_as_viewer(self):
        self.client.force_authenticate(user=self.view_user)
        response = self.client.delete(self.plan_detail_url)

        # Viewer should not be able to delete plans
        self.assertEqual(response.status_code, status.HTTP_403_FORBIDDEN)

        # Verify plan was not deleted
        self.assertEqual(PlanApp.objects.count(), 1)


class MyPlansAcrossProjectsTest(APITestCase):
    def setUp(self):
        self.url = reverse("global-plan-my-plans")
        self.org = Organization.objects.create(name="Org")
        self.other_org = Organization.objects.create(name="Other Org")
        self.member = self.make_user("member")

        state = StateSOI.objects.create(state_name="State")
        district = DistrictSOI.objects.create(state=state, district_name="District")
        self.tehsil = TehsilSOI.objects.create(district=district, tehsil_name="Here")
        self.other_tehsil = TehsilSOI.objects.create(
            district=district, tehsil_name="There"
        )

        self.mine = self.make_project("Mine")
        self.mine_too = self.make_project("Mine too")
        not_mine = self.make_project("Not mine")
        other_org = self.make_project("Other org", organization=self.other_org)
        disabled = self.make_project("Disabled", enabled=False)
        plantation = self.make_project("Trees", app_type=AppType.PLANTATION)
        self.join(self.member, self.mine, self.mine_too, disabled, plantation)

        self.make_plan("Mine", self.mine)
        self.make_plan("Demo", self.mine_too)
        self.make_plan("Elsewhere", self.mine, tehsil_soi=self.other_tehsil)
        self.make_plan("Hidden", self.mine, enabled=False)
        self.make_plan("Not mine", not_mine)
        self.make_plan("Other org test", other_org)
        self.make_plan("Disabled project", disabled)
        self.make_plan("Trees", plantation)
        self.make_plan("No project", None)

    def make_user(self, name, group=None, **fields):
        user = User.objects.create_user(
            username=name, password="password123", organization=self.org, **fields
        )
        if group:
            user.groups.add(Group.objects.get_or_create(name=group)[0])
        return user

    def make_project(self, name, **fields):
        return Project.objects.create(
            **{
                "name": name,
                "organization": self.org,
                "app_type": AppType.WATERSHED,
                "created_by": self.member,
                "updated_by": self.member,
                **fields,
            }
        )

    def join(self, user, *projects):
        role = Group.objects.get_or_create(name="Role")[0]
        for project in projects:
            UserProjectGroup.objects.create(user=user, project=project, group=role)

    def make_plan(self, name, project, **fields):
        return PlanApp.objects.create(
            **{
                "plan": name,
                "project": project,
                "organization": project.organization if project else self.org,
                "village_name": "Village",
                "gram_panchayat": "GP",
                "tehsil_soi": self.tehsil,
                **fields,
            }
        )

    def plan_names(self, user, **params):
        self.client.force_authenticate(user=user)
        response = self.client.get(self.url, params)
        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(response.data["count"], len(response.data["plans"]))
        return {plan["plan"] for plan in response.data["plans"]}

    def test_member_gets_plans_of_their_projects_only(self):
        self.assertEqual(self.plan_names(self.member), {"Mine", "Demo", "Elsewhere"})

    def test_tehsil_filter(self):
        self.assertEqual(
            self.plan_names(self.member, tehsil=self.tehsil.pk), {"Mine", "Demo"}
        )

    def test_org_admin_gets_their_organization_only(self):
        admin = self.make_user("orgadmin", "Administrator")
        self.assertEqual(
            self.plan_names(admin, tehsil=self.tehsil.pk), {"Mine", "Demo", "Not mine"}
        )

    def test_reviewer_gets_test_plans_of_their_projects_only(self):
        reviewer = self.make_user("reviewer", "Test Plan Reviewer")
        self.join(reviewer, self.mine, self.mine_too)
        self.assertEqual(self.plan_names(reviewer), {"Demo"})

    def test_superadmin_gets_every_enabled_plan(self):
        admin = self.make_user("super", is_superadmin=True)
        names = self.plan_names(admin)
        self.assertEqual(len(names), 8)
        self.assertIn("No project", names)
        self.assertNotIn("Hidden", names)

    def test_user_without_projects_gets_nothing(self):
        self.assertEqual(self.plan_names(self.make_user("new")), set())

    def test_login_required(self):
        response = self.client.get(self.url)
        self.assertIn(response.status_code, (401, 403))

    def test_invalid_tehsil_is_rejected(self):
        self.client.force_authenticate(user=self.member)
        response = self.client.get(self.url, {"tehsil": "abc"})
        self.assertEqual(response.status_code, status.HTTP_400_BAD_REQUEST)

    def test_full_plan_list_stays_restricted(self):
        self.client.force_authenticate(user=self.member)
        response = self.client.get(reverse("global-plan-list"))
        self.assertEqual(response.status_code, status.HTTP_403_FORBIDDEN)

    def test_query_count_does_not_grow_with_projects(self):
        self.client.force_authenticate(user=self.member)
        with CaptureQueriesContext(connection) as before:
            self.client.get(self.url)
        for number in range(20):
            project = self.make_project(f"Extra {number}")
            self.join(self.member, project)
            self.make_plan(f"Extra {number}", project)
        with self.assertNumQueries(len(before)):
            self.client.get(self.url)


# Minimal valid ODK settlement JSON (same structure as ODK submissions stored in data_settlement)
def _make_settlement_json(plan_id, block_name, settlement_id="SETT001", review_state="hasIssues"):
    return {
        "__id": f"uuid:{settlement_id}",
        "__system": {"reviewState": review_state, "submissionDate": "2024-01-01T00:00:00Z"},
        "block_name": block_name,
        "plan_id": str(plan_id),
        "GPS_point": {
            "point_mapsappearance": {
                "coordinates": [78.5, 20.5]
            }
        },
        "Settlements_id": settlement_id,
        "Settlements_name": "Test Settlement",
        "MNREGA_INFORMATION": {
            "NREGA_aware": 10,
            "NREGA_applied": 5,
            "NREGA_job_card": 3,
            "total_household": 2,
            "NREGA_work_days": 100,
            "q1": "yes",
            "select_one_Y_N": "yes",
            "select_one_demands": "wages",
            "select_multiple_issues": "delayed_payment",
            "select_one_contributions": "labour",
        },
    }


def _create_settlement(plan_id, block_name, settlement_id="SETT001",
                       is_deleted=False, is_moderated=False, review_state="hasIssues",
                       data_override=None):
    data = data_override or _make_settlement_json(plan_id, block_name, settlement_id, review_state)
    return ODK_settlement.objects.create(
        settlement_id=settlement_id,
        settlement_name="Test Settlement",
        submission_time=datetime(2024, 1, 1, tzinfo=timezone.utc),
        submitted_by="test_user",
        status_re=review_state,
        latitude=20.5,
        longitude=78.5,
        block_name=block_name,
        number_of_households=10,
        largest_caste="General",
        smallest_caste="SC",
        settlement_status="active",
        plan_id=str(plan_id),
        plan_name="Test Plan",
        uuid=f"uuid:{settlement_id}",
        farmer_family={},
        livestock_census={},
        nrega_job_aware=10,
        nrega_job_applied=5,
        nrega_past_work="yes",
        nrega_raise_demand="yes",
        nrega_demand="wages",
        nrega_issues="delayed_payment",
        nrega_community="labour",
        data_settlement=data,
        is_deleted=is_deleted,
        is_moderated=is_moderated,
    )


class FetchDbDataTest(TestCase):

    def setUp(self):
        self.tmp_dir = tempfile.mkdtemp()

    def _csv_path(self, name="test.csv"):
        return os.path.join(self.tmp_dir, name)

    def test_returns_true_and_writes_csv_for_valid_settlement(self):
        _create_settlement(plan_id="42", block_name="test block")
        csv_path = self._csv_path()

        result = fetch_db_data(csv_path, "settlement", "test_block", "42")

        self.assertTrue(result)
        self.assertTrue(os.path.exists(csv_path))
        with open(csv_path) as f:
            reader = csv.DictReader(f)
            rows = list(reader)
        self.assertEqual(len(rows), 1)
        self.assertIn("latitude", rows[0])
        self.assertIn("longitude", rows[0])
        self.assertEqual(rows[0]["sett_id"], "SETT001")
        self.assertEqual(rows[0]["sett_name"], "Test Settlement")

    def test_moderated_record_uses_moderated_json(self):
        moderated_data = _make_settlement_json("42", "test block")
        moderated_data["Settlements_name"] = "Moderated Settlement Name"
        _create_settlement(
            plan_id="42",
            block_name="test block",
            settlement_id="SETT002",
            is_moderated=True,
            data_override=moderated_data,
        )
        csv_path = self._csv_path()

        result = fetch_db_data(csv_path, "settlement", "test_block", "42")

        self.assertTrue(result)
        with open(csv_path) as f:
            rows = list(csv.DictReader(f))
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["sett_name"], "Moderated Settlement Name")

    def test_deleted_records_excluded(self):
        _create_settlement(plan_id="42", block_name="test block", is_deleted=True)
        csv_path = self._csv_path()

        result = fetch_db_data(csv_path, "settlement", "test_block", "42")

        self.assertFalse(result)
        self.assertFalse(os.path.exists(csv_path))

    def test_rejected_submissions_excluded_by_transform(self):
        _create_settlement(
            plan_id="42", block_name="test block",
            settlement_id="SETT003", review_state="rejected"
        )
        csv_path = self._csv_path()

        result = fetch_db_data(csv_path, "settlement", "test_block", "42")

        self.assertFalse(result)

    def test_returns_false_for_no_matching_records(self):
        csv_path = self._csv_path()
        result = fetch_db_data(csv_path, "settlement", "nonexistent_block", "99")
        self.assertFalse(result)

    def test_returns_false_for_unknown_resource_type(self):
        csv_path = self._csv_path()
        result = fetch_db_data(csv_path, "unknown_type", "test_block", "42")
        self.assertFalse(result)

    def test_block_name_with_spaces_matches_underscore_block_param(self):
        _create_settlement(plan_id="42", block_name="test block")
        csv_path = self._csv_path()

        # block param uses underscore; DB has spaces — should still match
        result = fetch_db_data(csv_path, "settlement", "test_block", "42")

        self.assertTrue(result)

    def test_block_name_with_parentheses_matches_normalized_block_param(self):
        _create_settlement(plan_id="42", block_name="Keonjhar (Kendujhar)")
        csv_path = self._csv_path()

        result = fetch_db_data(csv_path, "settlement", "keonjhar_kendujhar", "42")

        self.assertTrue(result)

    def test_block_name_with_extra_spaces_matches_normalized_block_param(self):
        _create_settlement(plan_id="42", block_name="Keonjhar  (Kendujhar)")
        csv_path = self._csv_path()

        result = fetch_db_data(csv_path, "settlement", "keonjhar_kendujhar", "42")

        self.assertTrue(result)

    def test_block_name_with_multiple_parenthesized_segments_matches_normalized_block_param(self):
        _create_settlement(plan_id="42", block_name="(Keonjhar) (Kendujhar)")
        csv_path = self._csv_path()

        result = fetch_db_data(csv_path, "settlement", "keonjhar_kendujhar", "42")

        self.assertTrue(result)

    def test_only_matching_plan_id_returned(self):
        _create_settlement(plan_id="42", block_name="test block", settlement_id="S1")
        _create_settlement(plan_id="99", block_name="test block", settlement_id="S2")
        csv_path = self._csv_path()

        result = fetch_db_data(csv_path, "settlement", "test_block", "42")

        self.assertTrue(result)
        with open(csv_path) as f:
            rows = list(csv.DictReader(f))
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["sett_id"], "S1")


class AddResourcesAPITest(APITestCase):

    def setUp(self):
        self.client = APIClient()
        self.url = reverse("add_resources")

    @patch("plans.api.build_layer", return_value=True)
    @patch("plans.api.sync_form_type", return_value=True)
    def test_returns_201_when_db_data_exists(self, mock_sync, mock_build):
        _create_settlement(plan_id="42", block_name="test block")

        response = self.client.post(self.url, {
            "layer_name": "test_layer",
            "resource_type": "settlement",
            "plan_id": "42",
            "plan_name": "test plan",
            "district_name": "test district",
            "block_name": "test block",
        })

        self.assertEqual(response.status_code, status.HTTP_201_CREATED)
        mock_sync.assert_called_once_with("settlement")
        mock_build.assert_called_once()

    @patch("plans.api.sync_form_type", return_value=True)
    def test_returns_404_when_no_db_data(self, mock_sync):
        response = self.client.post(self.url, {
            "layer_name": "test_layer",
            "resource_type": "settlement",
            "plan_id": "99",
            "plan_name": "test plan",
            "district_name": "test district",
            "block_name": "no block",
        })

        self.assertEqual(response.status_code, status.HTTP_404_NOT_FOUND)

    @patch("plans.api.build_layer", return_value=True)
    @patch("plans.api.sync_form_type", return_value=False)
    def test_proceeds_with_db_data_even_when_sync_fails(self, mock_sync, mock_build):
        _create_settlement(plan_id="42", block_name="test block")

        response = self.client.post(self.url, {
            "layer_name": "test_layer",
            "resource_type": "settlement",
            "plan_id": "42",
            "plan_name": "test plan",
            "district_name": "test district",
            "block_name": "test block",
        })

        self.assertEqual(response.status_code, status.HTTP_201_CREATED)
        mock_build.assert_called_once()

    @patch("plans.api.build_layer", return_value=False)
    @patch("plans.api.sync_form_type", return_value=True)
    def test_returns_500_when_build_layer_fails(self, mock_sync, mock_build):
        _create_settlement(plan_id="42", block_name="test block")

        response = self.client.post(self.url, {
            "layer_name": "test_layer",
            "resource_type": "settlement",
            "plan_id": "42",
            "plan_name": "test plan",
            "district_name": "test district",
            "block_name": "test block",
        })

        self.assertEqual(response.status_code, status.HTTP_500_INTERNAL_SERVER_ERROR)
