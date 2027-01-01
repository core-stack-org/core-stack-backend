"""
AOI service records. Users and API keys are the backend's own models
(users.User, geoadmin.UserAPIKey), in the AOI service's database.
"""

import secrets

from django.conf import settings
from django.db import models
from django.db.models import Q
from django.utils import timezone


def new_uid() -> str:
    """Public identifier: 16 URL-safe characters, never a database id."""
    return secrets.token_urlsafe(12)


class GoogleIdentity(models.Model):
    """The Google account a user signs in with, keyed by Google's stable `sub`."""

    user = models.OneToOneField(
        settings.AUTH_USER_MODEL, on_delete=models.CASCADE, related_name="google_identity"
    )
    sub = models.CharField(max_length=255, unique=True)
    email = models.EmailField()
    created_at = models.DateTimeField(auto_now_add=True)
    last_sign_in_at = models.DateTimeField(default=timezone.now)

    def __str__(self):
        return self.email


class AoiProject(models.Model):
    uid = models.CharField(max_length=32, unique=True, default=new_uid, editable=False)
    name = models.CharField(max_length=200)
    owner = models.ForeignKey(
        settings.AUTH_USER_MODEL, on_delete=models.PROTECT, related_name="aoi_projects"
    )
    members = models.ManyToManyField(
        settings.AUTH_USER_MODEL, through="AoiProjectMember", related_name="aoi_memberships"
    )
    created_at = models.DateTimeField(auto_now_add=True)
    deleted_at = models.DateTimeField(null=True, blank=True)

    def __str__(self):
        return self.name

    def can_read(self, user) -> bool:
        if not user or not user.is_authenticated:
            return False
        return self.owner_id == user.id or self.memberships.filter(user=user).exists()

    def can_edit(self, user) -> bool:
        if not user or not user.is_authenticated:
            return False
        # Over all(), not filter(): lists prefetch the memberships.
        return self.owner_id == user.id or any(
            m.user_id == user.id and m.role == AoiProjectMember.Role.EDITOR for m in self.memberships.all()
        )


class AoiProjectMember(models.Model):
    class Role(models.TextChoices):
        VIEWER = "viewer"
        EDITOR = "editor"

    project = models.ForeignKey(AoiProject, on_delete=models.CASCADE, related_name="memberships")
    user = models.ForeignKey(settings.AUTH_USER_MODEL, on_delete=models.CASCADE)
    role = models.CharField(max_length=10, choices=Role.choices, default=Role.VIEWER)

    class Meta:
        constraints = [
            models.UniqueConstraint(fields=["project", "user"], name="aoi_member_once")
        ]


class Aoi(models.Model):
    class Visibility(models.TextChoices):
        PRIVATE = "private"
        PUBLIC = "public"

    class Status(models.TextChoices):
        QUEUED = "queued"
        RUNNING = "running"
        COMPLETED = "completed"
        PARTIAL = "partial"
        FAILED = "failed"
        EXPIRED = "expired"
        DELETED = "deleted"

    ACTIVE_STATUSES = (Status.QUEUED, Status.RUNNING)

    uid = models.CharField(max_length=32, unique=True, default=new_uid, editable=False)
    owner = models.ForeignKey(
        settings.AUTH_USER_MODEL, on_delete=models.PROTECT, related_name="aois"
    )
    project = models.ForeignKey(
        AoiProject, on_delete=models.PROTECT, null=True, blank=True, related_name="aois"
    )
    name = models.CharField(max_length=200)
    fingerprint = models.CharField(max_length=64, db_index=True)
    area_sqkm = models.FloatField()
    bbox = models.JSONField()  # [minx, miny, maxx, maxy], EPSG:4326
    n_parts = models.PositiveIntegerField()
    n_vertices = models.PositiveIntegerField()
    visibility = models.CharField(
        max_length=10, choices=Visibility.choices, default=Visibility.PRIVATE
    )
    status = models.CharField(max_length=10, choices=Status.choices, default=Status.QUEUED)
    data_versions = models.JSONField(default=dict, blank=True)
    details = models.JSONField(default=dict, blank=True)  # overlap: admin, MWS, villages
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)
    last_accessed_at = models.DateTimeField(default=timezone.now)
    deleted_at = models.DateTimeField(null=True, blank=True)

    class Meta:
        indexes = [models.Index(fields=["owner", "created_at"])]
        constraints = [
            models.UniqueConstraint(
                fields=["owner", "fingerprint"],
                condition=Q(deleted_at__isnull=True),
                name="aoi_one_live_copy_per_owner",
            )
        ]

    def __str__(self):
        return f"{self.name} ({self.uid})"

    @property
    def folder(self):
        """data/aoi/<project uid or _api>/<aoi uid>/"""
        group = self.project.uid if self.project_id else "_api"
        return settings.AOI_OUTPUT_DIR / group / self.uid

    @property
    def geometry_path(self):
        return self.folder / "aoi.geojson"

    def can_read(self, user) -> bool:
        if self.deleted_at:
            return False
        if self.visibility == self.Visibility.PUBLIC:
            return True
        if not user or not user.is_authenticated:
            return False
        if self.owner_id == user.id:
            return True
        return bool(self.project_id and self.project.can_read(user))

    def can_edit(self, user) -> bool:
        if self.deleted_at or not user or not user.is_authenticated:
            return False
        if self.owner_id == user.id:
            return True
        return bool(self.project_id and self.project.can_edit(user))


class AoiRun(models.Model):
    class State(models.TextChoices):
        QUEUED = "queued"
        RUNNING = "running"
        COMPLETED = "completed"
        PARTIAL = "partial"
        FAILED = "failed"

    uid = models.CharField(max_length=32, unique=True, default=new_uid, editable=False)
    aoi = models.ForeignKey(Aoi, on_delete=models.CASCADE, related_name="runs")
    datasets = models.JSONField()  # dataset ids requested, in run order
    start_year = models.PositiveIntegerField(null=True, blank=True)
    end_year = models.PositiveIntegerField(null=True, blank=True)
    executor = models.CharField(max_length=10)  # airflow | local
    airflow_run_id = models.CharField(max_length=250, blank=True)
    state = models.CharField(max_length=10, choices=State.choices, default=State.QUEUED)
    message = models.TextField(blank=True)
    created_at = models.DateTimeField(auto_now_add=True)
    started_at = models.DateTimeField(null=True, blank=True)
    ended_at = models.DateTimeField(null=True, blank=True)


class AoiStep(models.Model):
    class State(models.TextChoices):
        PENDING = "pending"
        RUNNING = "running"
        SUCCESS = "success"
        FAILED = "failed"
        SKIPPED = "skipped"

    DONE_STATES = (State.SUCCESS, State.FAILED, State.SKIPPED)

    run = models.ForeignKey(AoiRun, on_delete=models.CASCADE, related_name="steps")
    dataset = models.CharField(max_length=100)  # registry id (as in get_tehsil_data), or aoi_overlap / aoi_finalize
    state = models.CharField(max_length=10, choices=State.choices, default=State.PENDING)
    attempts = models.PositiveIntegerField(default=0)
    message = models.TextField(blank=True)
    log_tail = models.TextField(blank=True)
    result = models.JSONField(default=dict, blank=True)  # {asset_id: [...], stac_items: [...]}
    # The aoi-worker process running the step (executor.BOOT_ID). A "running"
    # step from another process died with it, so a retry runs it again.
    runner = models.CharField(max_length=32, blank=True)
    started_at = models.DateTimeField(null=True, blank=True)
    ended_at = models.DateTimeField(null=True, blank=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(fields=["run", "dataset"], name="aoi_step_once_per_run")
        ]
        ordering = ["id"]


class AoiFile(models.Model):
    class Kind(models.TextChoices):
        RASTER = "raster"
        VECTOR = "vector"
        TABLE = "table"
        JSON = "json"
        EXCEL = "excel"

    aoi = models.ForeignKey(Aoi, on_delete=models.CASCADE, related_name="files")
    step = models.ForeignKey(AoiStep, on_delete=models.SET_NULL, null=True, related_name="files")
    dataset = models.CharField(max_length=100)
    name = models.CharField(max_length=200)  # e.g. lulc_v4_2023_2024, soil_health_N
    year = models.PositiveIntegerField(null=True, blank=True)
    kind = models.CharField(max_length=10, choices=Kind.choices)
    path = models.CharField(max_length=500)  # relative to the AOI folder
    size_bytes = models.BigIntegerField()
    sha256 = models.CharField(max_length=64)
    stac_item_id = models.CharField(max_length=250, blank=True)
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(fields=["aoi", "path"], name="aoi_file_path_once")
        ]
        ordering = ["dataset", "name"]
