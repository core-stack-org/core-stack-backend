# projects/tests.py
from django.test import TestCase
from django.urls import reverse
from rest_framework.test import APITestCase, APIClient
from rest_framework import status
from .models import Project, AppType
from organization.models import Organization
from users.models import User


class ProjectModelTest(TestCase):
    def setUp(self):
        self.organization = Organization.objects.create(
            name="Test Organization", description="Test Description"
        )
        self.user = User.objects.create_user(
            username="testuser",
            email="test@example.com",
            password="password123",
            organization=self.organization,
        )

    def test_project_creation(self):
        project = Project.objects.create(
            name="Test Project",
            organization=self.organization,
            description="Test Project Description",
            geojson_path="/path/to/geojson",
            created_by=self.user,
            updated_by=self.user,
        )
        self.assertEqual(project.name, "Test Project")
        self.assertEqual(project.organization, self.organization)
        self.assertEqual(project.description, "Test Project Description")
        self.assertEqual(project.geojson_path, "/path/to/geojson")

    def test_project_app_type(self):
        project = Project.objects.create(
            name="Test Project",
            organization=self.organization,
            app_type=AppType.PLANTATION,
            enabled=True,
            created_by=self.user,
            updated_by=self.user,
        )

        self.assertEqual(project.app_type, AppType.PLANTATION)
        self.assertTrue(project.enabled)


class ProjectAPITest(APITestCase):
    def setUp(self):
        self.client = APIClient()

        # Create organization
        self.organization = Organization.objects.create(name="Test Organization")

        # Create admin user
        self.admin_user = User.objects.create_user(
            username="admin",
            email="admin@example.com",
            password="password123",
            organization=self.organization,
            is_superadmin=True,
        )

        # Create regular user
        self.regular_user = User.objects.create_user(
            username="user",
            email="user@example.com",
            password="password123",
            organization=self.organization,
        )

        # Create a test project with app_type
        self.project = Project.objects.create(
            name="Test Project",
            organization=self.organization,
            description="Test description",
            app_type=AppType.WATERSHED,
            enabled=True,
            created_by=self.admin_user,
            updated_by=self.admin_user,
        )

        # URLs
        self.projects_url = reverse("project-list")
        self.project_detail_url = reverse(
            "project-detail", kwargs={"pk": self.project.pk}
        )

    def test_list_projects_as_admin(self):
        self.client.force_authenticate(user=self.admin_user)
        response = self.client.get(self.projects_url)

        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(len(response.data), 1)

    def test_list_projects_as_regular_user(self):
        self.client.force_authenticate(user=self.regular_user)
        response = self.client.get(self.projects_url)

        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(len(response.data), 1)

    def test_create_project_as_admin(self):
        self.client.force_authenticate(user=self.admin_user)
        data = {
            "name": "New Test Project",
            "description": "New test description",
            "geojson_path": "/path/to/geojson",
            "organization": str(self.organization.pk),
            "app_type": AppType.WATERSHED,
            # Ignored: the server sets created_by to the request user (admin_user)
            "created_by": self.regular_user.pk,
        }

        response = self.client.post(self.projects_url, data, format="json")

        self.assertEqual(response.status_code, status.HTTP_201_CREATED)
        self.assertEqual(response.data["name"], "New Test Project")
        self.assertEqual(response.data["geojson_path"], "/path/to/geojson")
        self.assertEqual(response.data["created_by"], self.admin_user.pk)
        self.assertEqual(response.data["updated_by"], self.admin_user.pk)

    def test_retrieve_project_with_apps(self):
        self.client.force_authenticate(user=self.admin_user)
        response = self.client.get(self.project_detail_url)

        self.assertEqual(response.status_code, status.HTTP_200_OK)
        self.assertEqual(response.data["name"], "Test Project")
