"""
The aoi container's endpoints: the portal page, sign-in, API keys, projects
and AOIs. Private AOIs answer 404 to anyone who cannot read them; public AOIs
are readable without signing in.
"""

import logging
import shutil
import zipfile
from datetime import timedelta
from pathlib import Path
from urllib.parse import urlsplit

from django.conf import settings
from django.contrib.auth import get_user_model, login, logout
from django.core.cache import cache
from django.db import IntegrityError, transaction
from django.db.models import Q, prefetch_related_objects
from django.http import FileResponse, Http404, HttpResponse, JsonResponse, StreamingHttpResponse
from django.shortcuts import render
from django.templatetags.static import static
from django.utils import timezone
from django.utils.text import slugify
from django.views.decorators.csrf import ensure_csrf_cookie
from rest_framework import permissions
from rest_framework import status as http
from rest_framework.exceptions import NotAuthenticated, PermissionDenied
from rest_framework.response import Response
from rest_framework.throttling import ScopedRateThrottle
from rest_framework.views import APIView

from aoi import data as aoi_data
from aoi import geometry, orchestration, registry
from aoi.auth import (
    CsrfSessionAuthentication,
    ServiceTokenAuthentication,
    SignInError,
    user_for_dev_login,
    user_for_google_token,
)
from aoi.models import Aoi, AoiFile, AoiProject, AoiProjectMember, AoiRun, AoiStep
from aoi.responses import error, ok
from geoadmin.models import UserAPIKey
from public_api.dataset_filters import parse_fields_filter, parse_years_filter
from utilities.openmeteo_format import echo_query_params, success_envelope

logger = logging.getLogger(__name__)
User = get_user_model()

ACTIVE_RUN_STATES = (AoiRun.State.QUEUED, AoiRun.State.RUNNING)
DATASETS_CACHE_KEY = "aoi:datasets"
DATASETS_CACHE_S = 300
MAX_KEYS_PER_USER = 10
ACCESS_WRITE_INTERVAL = timedelta(hours=1)
SESSION_BACKEND = "django.contrib.auth.backends.ModelBackend"


def _public_url(request, path: str) -> str:
    """An absolute link on the address the user came by. On ws5 https ends at a
    server in front of nginx, so the request itself looks like http: the scheme
    comes from the matching CSRF_TRUSTED_ORIGINS entry."""
    host = request.get_host()
    for origin in settings.CSRF_TRUSTED_ORIGINS:
        if urlsplit(origin).netloc == host:
            return f"{origin}{settings.AOI_SCRIPT_NAME}{path}"
    return request.build_absolute_uri(f"{settings.AOI_SCRIPT_NAME}{path}")


def healthz(request):
    return JsonResponse({"status": "ok"})


@ensure_csrf_cookie
def portal(request):
    config = {
        "api_base": f"{settings.AOI_SCRIPT_NAME}/api/v2",
        "google_client_id": settings.GOOGLE_CLIENT_ID,
        "dev_login": settings.AOI_DEV_LOGIN,
        "basemap": {"url": settings.AOI_BASEMAP_URL, "attribution": settings.AOI_BASEMAP_ATTRIBUTION},
        "limits": {
            "max_upload_mb": settings.AOI_MAX_UPLOAD_MB,
            "min_area_ha": settings.AOI_MIN_AREA_HA,
            "max_area_sqkm": settings.AOI_MAX_AREA_SQKM,
            "max_parts": settings.AOI_MAX_PARTS,
            "max_vertices": settings.AOI_MAX_VERTICES,
            "max_bbox_deg": settings.AOI_MAX_BBOX_DEG,
            "daily_quota": settings.AOI_DAILY_QUOTA,
            "active_quota": settings.AOI_ACTIVE_QUOTA,
            "register_rate": settings.REST_FRAMEWORK["DEFAULT_THROTTLE_RATES"]["aoi_register"].replace("/", " an "),
            "max_keys": MAX_KEYS_PER_USER,
        },
        "guide_url": static("aoi/api-guide.json"),
    }
    return render(request, "aoi/portal.html", {"config": config, **config})


# --- Serializing --------------------------------------------------------------

def _iso(value):
    return value.isoformat() if value else None


def user_dict(user) -> dict:
    return {
        "id": user.id,
        "email": user.email,
        "name": user.get_full_name() or user.email,
    }


def project_dict(project: AoiProject, user) -> dict:
    if project.owner_id == user.id:
        role = "owner"
    else:
        member = project.memberships.filter(user=user).first()
        role = member.role if member else None
    return {
        "uid": project.uid,
        "name": project.name,
        "role": role,
        "created_at": _iso(project.created_at),
    }


def aoi_dict(aoi: Aoi, user, with_geometry=False) -> dict:
    data = {
        "uid": aoi.uid,
        "name": aoi.name,
        "project": aoi.project.uid if aoi.project_id else None,
        "area_sqkm": aoi.area_sqkm,
        "bbox": aoi.bbox,
        "n_parts": aoi.n_parts,
        "n_vertices": aoi.n_vertices,
        "visibility": aoi.visibility,
        "status": aoi.status,
        "created_at": _iso(aoi.created_at),
        "updated_at": _iso(aoi.updated_at),
        "can_edit": aoi.can_edit(user),
    }
    if with_geometry:
        data["details"] = aoi.details
        try:
            data["geometry"] = geometry.read_aoi_feature(aoi.geometry_path)
        except FileNotFoundError:
            data["geometry"] = None
    return data


def step_dict(step: AoiStep) -> dict:
    return {
        "dataset": step.dataset,
        "state": step.state,
        "message": step.message,
        "attempts": step.attempts,
        "started_at": _iso(step.started_at),
        "ended_at": _iso(step.ended_at),
    }


def run_dict(run: AoiRun, with_steps=True) -> dict:
    data = {
        "uid": run.uid,
        "state": run.state,
        "datasets": run.datasets,
        "start_year": run.start_year,
        "end_year": run.end_year,
        "executor": run.executor,
        "message": run.message,
        "created_at": _iso(run.created_at),
        "started_at": _iso(run.started_at),
        "ended_at": _iso(run.ended_at),
    }
    if with_steps:
        steps = list(run.steps.all())
        data["steps"] = [step_dict(s) for s in steps]
        data["progress"] = {
            "done": sum(s.state in AoiStep.DONE_STATES for s in steps),
            "total": len(steps),
        }
    return data


def key_dict(key: UserAPIKey) -> dict:
    return {
        "prefix": key.prefix,
        "name": key.name,
        "created_at": _iso(key.created_at),
        "expires_at": _iso(key.expires_at),
        "last_used_at": _iso(key.last_used_at),
    }


# --- Helpers ------------------------------------------------------------------

class SessionOnly(permissions.BasePermission):
    """Signed in through the portal: API keys cannot manage API keys."""

    message = "Manage API keys from the portal, signed in with Google"

    def has_permission(self, request, view):
        return bool(request.user and request.user.is_authenticated and request.auth is None)


def enforce_csrf(request):
    """CSRF for endpoints that run before a session exists (sign-in)."""
    CsrfSessionAuthentication().enforce_csrf(request)


def readable_projects(user):
    return (
        AoiProject.objects.filter(deleted_at__isnull=True)
        .filter(Q(owner=user) | Q(memberships__user=user))
        .distinct()
        .order_by("-created_at")
    )


def readable_aois(user):
    return (
        Aoi.objects.filter(deleted_at__isnull=True)
        .filter(Q(owner=user) | Q(project__owner=user) | Q(project__memberships__user=user))
        .select_related("project")
        .distinct()
        .order_by("-created_at")
    )


def get_project(uid, user, edit=False) -> AoiProject:
    project = AoiProject.objects.filter(uid=uid, deleted_at__isnull=True).first()
    if not project or not project.can_read(user):
        raise Http404
    if edit and not project.can_edit(user):
        raise PermissionDenied("You can view this project but not change it")
    return project


def get_aoi(request, uid, edit=False) -> Aoi:
    aoi = Aoi.objects.select_related("project").filter(uid=uid, deleted_at__isnull=True).first()
    if not aoi or not aoi.can_read(request.user):
        raise Http404
    if edit:
        if not request.user.is_authenticated:
            raise NotAuthenticated()
        if not aoi.can_edit(request.user):
            raise PermissionDenied("You can view this AOI but not change it")
    now = timezone.now()
    if now - aoi.last_accessed_at > ACCESS_WRITE_INTERVAL:
        Aoi.objects.filter(pk=aoi.pk).update(last_accessed_at=now)
    return aoi


def dataset_catalog() -> dict:
    catalog = cache.get(DATASETS_CACHE_KEY)
    if catalog is not None:
        return catalog
    worker = orchestration.worker_datasets()
    layers = {}
    for layer_id, layer in registry.aoi_layers().items():
        entry = {**layer.as_dict(), "available": None}
        if worker:
            entry.update(worker["layers"].get(layer_id, {"available": False}))
        layers[layer_id] = entry
    catalog = {"layers": layers, "overlap": worker["overlap"] if worker else None}
    if worker:
        cache.set(DATASETS_CACHE_KEY, catalog, DATASETS_CACHE_S)
    return catalog


def parse_run_request(data, default_datasets=None):
    """(datasets, start_year, end_year) from a request body, checked."""
    raw = data.getlist("datasets") if hasattr(data, "getlist") else data.get("datasets")
    if isinstance(raw, str):
        raw = [raw]
    datasets = []
    for item in raw or []:
        datasets.extend(d.strip() for d in str(item).split(",") if d.strip())
    if not datasets:
        datasets = default_datasets
    if not datasets:
        layers = dataset_catalog()["layers"]
        datasets = [k for k, v in layers.items() if v.get("available") is not False]
    registry.run_order(datasets)  # raises RegistryError for unknown ids

    years = []
    for key in ("start_year", "end_year"):
        value = data.get(key)
        if value in (None, ""):
            years.append(None)
            continue
        try:
            year = int(value)
        except (TypeError, ValueError):
            raise registry.RegistryError(f"{key} must be a year") from None
        if not 1990 <= year <= 2100:
            raise registry.RegistryError(f"{key} must be a year")
        years.append(year)
    if years[0] and years[1] and years[0] > years[1]:
        raise registry.RegistryError("start_year is after end_year")
    return list(dict.fromkeys(datasets)), years[0], years[1]


def quota_error(user):
    since = timezone.now() - timedelta(days=1)
    if Aoi.objects.filter(owner=user, created_at__gte=since).count() >= settings.AOI_DAILY_QUOTA:
        return error(f"You can register {settings.AOI_DAILY_QUOTA} AOIs a day", 429)
    return active_quota_error(user)


def active_quota_error(user):
    active = AoiRun.objects.filter(aoi__owner=user, state__in=ACTIVE_RUN_STATES).count()
    if active >= settings.AOI_ACTIVE_QUOTA:
        return error(
            f"You have {active} runs in progress; wait for one to finish", 429
        )
    return None


def lock_user(user):
    """Serializes one user's registrations, so quotas and duplicates hold."""
    User.objects.select_for_update().filter(pk=user.pk).first()


# --- Sign-in ------------------------------------------------------------------

class SignInView(APIView):
    authentication_classes = []
    permission_classes = [permissions.AllowAny]
    throttle_classes = [ScopedRateThrottle]
    throttle_scope = "aoi_sign_in"

    def user_for(self, request):
        raise NotImplementedError

    def post(self, request):
        enforce_csrf(request)
        try:
            user = self.user_for(request)
        except SignInError as exc:
            return error(str(exc), exc.status)
        login(request._request, user, backend=SESSION_BACKEND)
        return ok(user_dict(user))


class GoogleSignInView(SignInView):
    def user_for(self, request):
        credential = request.data.get("credential")
        if not credential:
            raise SignInError("credential is required")
        return user_for_google_token(credential)


class DevSignInView(SignInView):
    def user_for(self, request):
        return user_for_dev_login(str(request.data.get("email", "")))


class SignOutView(APIView):
    permission_classes = [SessionOnly]

    def post(self, request):
        logout(request._request)
        return ok()


class MeView(APIView):
    permission_classes = [permissions.AllowAny]

    def get(self, request):
        if not request.user.is_authenticated:
            return ok({"authenticated": False})
        return ok({
            "authenticated": True,
            "via": "session" if request.auth is None else "api_key",
            "user": user_dict(request.user),
        })


# --- API keys -----------------------------------------------------------------

class KeysView(APIView):
    permission_classes = [SessionOnly]

    def get(self, request):
        keys = UserAPIKey.objects.filter(user=request.user, revoked=False, is_active=True)
        return ok([key_dict(k) for k in keys.order_by("-created_at")])

    def post(self, request):
        name = str(request.data.get("name") or "").strip()[:100]
        if not name:
            return error("Give the key a name")
        days = request.data.get("expires_in_days") or 365
        try:
            days = int(days)
        except (TypeError, ValueError):
            return error("expires_in_days must be a number")
        if not 1 <= days <= 730:
            return error("expires_in_days must be between 1 and 730")
        active = UserAPIKey.objects.filter(user=request.user, revoked=False, is_active=True)
        if active.count() >= MAX_KEYS_PER_USER:
            return error(f"You can hold {MAX_KEYS_PER_USER} keys; revoke one first", 409)
        # Only the hash is stored: the plaintext api_key column stays empty.
        key_obj, key = UserAPIKey.objects.create_key(
            name=name,
            user=request.user,
            expires_at=timezone.now() + timedelta(days=days),
        )
        return ok({**key_dict(key_obj), "key": key}, 201)


class KeyDetailView(APIView):
    permission_classes = [SessionOnly]

    def delete(self, request, prefix):
        updated = UserAPIKey.objects.filter(
            user=request.user, prefix=prefix, revoked=False
        ).update(revoked=True, is_active=False)
        if not updated:
            raise Http404
        return ok()


# --- Projects -----------------------------------------------------------------

class ProjectsView(APIView):
    def get(self, request):
        return ok([project_dict(p, request.user) for p in readable_projects(request.user)])

    def post(self, request):
        name = str(request.data.get("name") or "").strip()[:200]
        if not name:
            return error("Give the project a name")
        project = AoiProject.objects.create(name=name, owner=request.user)
        return ok(project_dict(project, request.user), 201)


class ProjectDetailView(APIView):
    def get(self, request, uid):
        project = get_project(uid, request.user)
        prefetch_related_objects([project], "memberships")
        data = project_dict(project, request.user)
        data["members"] = [
            {**user_dict(m.user), "role": m.role}
            for m in project.memberships.select_related("user").order_by("user__email")
        ]
        data["aois"] = [
            aoi_dict(a, request.user)
            for a in project.aois.filter(deleted_at__isnull=True).order_by("-created_at")
        ]
        return ok(data)

    def patch(self, request, uid):
        project = get_project(uid, request.user, edit=True)
        name = str(request.data.get("name") or "").strip()[:200]
        if not name:
            return error("Give the project a name")
        project.name = name
        project.save(update_fields=["name"])
        return ok(project_dict(project, request.user))

    def delete(self, request, uid):
        project = get_project(uid, request.user)
        if project.owner_id != request.user.id:
            raise PermissionDenied("Only the project's owner can delete it")
        if project.aois.filter(deleted_at__isnull=True).exists():
            return error("Delete the project's AOIs first", 409)
        project.deleted_at = timezone.now()
        project.save(update_fields=["deleted_at"])
        return ok()


class ProjectMembersView(APIView):
    def post(self, request, uid):
        project = get_project(uid, request.user)
        if project.owner_id != request.user.id:
            raise PermissionDenied("Only the project's owner can add members")
        email = str(request.data.get("email") or "").strip().lower()
        role = request.data.get("role") or AoiProjectMember.Role.VIEWER
        if role not in AoiProjectMember.Role.values:
            return error("role must be viewer or editor")
        member = User.objects.filter(email__iexact=email, is_active=True).order_by("id").first()
        if not member:
            return error("No one with that email has signed in yet", 404)
        if member.id == project.owner_id:
            return error("The owner is already in the project")
        AoiProjectMember.objects.update_or_create(
            project=project, user=member, defaults={"role": role}
        )
        return ok({**user_dict(member), "role": role}, 201)


class ProjectMemberView(APIView):
    def delete(self, request, uid, user_id):
        project = get_project(uid, request.user)
        if project.owner_id != request.user.id and user_id != request.user.id:
            raise PermissionDenied("Only the project's owner can remove members")
        deleted, _ = project.memberships.filter(user_id=user_id).delete()
        if not deleted:
            raise Http404
        return ok()


# --- AOIs ---------------------------------------------------------------------

class AoisView(APIView):
    throttle_scope = "aoi_register"

    def get_throttles(self):
        return [ScopedRateThrottle()] if self.request.method == "POST" else []

    def get(self, request):
        """my_aois: the user's own, private and public, and those of their
        projects. public_aois: every other user's public ones, none of my_aois."""
        mine = readable_aois(request.user)
        others = (
            Aoi.objects.filter(deleted_at__isnull=True, visibility=Aoi.Visibility.PUBLIC)
            .exclude(pk__in=mine.order_by().values("pk"))
            .select_related("project")
            .order_by("-created_at")
        )
        project = request.query_params.get("project")
        if project:
            mine, others = mine.filter(project__uid=project), others.filter(project__uid=project)
        return ok({name: [aoi_dict(a, request.user) for a in aois.prefetch_related("project__memberships")]
                   for name, aois in (("my_aois", mine), ("public_aois", others))})

    def post(self, request):
        data = request.data
        user = request.user
        upload = request.FILES.get("file")
        name = str(data.get("name") or "").strip()[:200]
        try:
            if upload:
                series = geometry.geometry_from_upload(upload)
                name = name or Path(upload.name).stem[:200]
            elif data.get("geometry") not in (None, ""):
                series = geometry.geometry_from_geojson(data["geometry"])
            else:
                return error("Send a file, or a GeoJSON geometry")
            checked = geometry.check_aoi(series)
        except geometry.AoiGeometryError as exc:
            return error(str(exc))

        visibility = data.get("visibility") or Aoi.Visibility.PRIVATE
        if visibility not in Aoi.Visibility.values:
            return error("visibility must be private or public")
        project = None
        if data.get("project"):
            project = get_project(data["project"], user, edit=True)
        try:
            datasets, start_year, end_year = parse_run_request(data)
        except registry.RegistryError as exc:
            return error(str(exc))

        with transaction.atomic():
            lock_user(user)
            existing = Aoi.objects.select_related("project").filter(
                owner=user, fingerprint=checked.fingerprint, deleted_at__isnull=True
            ).first()
            if existing:
                return ok({"aoi": aoi_dict(existing, user), "duplicate": True})
            refused = quota_error(user)
            if refused:
                return refused
            try:
                with transaction.atomic():
                    aoi = Aoi.objects.create(
                        owner=user,
                        project=project,
                        name=name or "Untitled AOI",
                        fingerprint=checked.fingerprint,
                        area_sqkm=round(checked.area_sqkm, 4),
                        bbox=checked.bbox,
                        n_parts=checked.n_parts,
                        n_vertices=checked.n_vertices,
                        visibility=visibility,
                    )
            except IntegrityError:
                existing = Aoi.objects.get(
                    owner=user, fingerprint=checked.fingerprint, deleted_at__isnull=True
                )
                return ok({"aoi": aoi_dict(existing, user), "duplicate": True})
            geometry.write_aoi_geojson(checked, aoi.geometry_path, {"aoi_uid": aoi.uid, "name": aoi.name})
            run = orchestration.start_run(aoi, datasets, start_year, end_year)
        return ok(
            {"aoi": aoi_dict(aoi, user), "run": run_dict(run), "repaired": checked.repaired,
             "ignored_features": checked.ignored, "duplicate": False},
            201,
        )


class AoiDetailView(APIView):
    permission_classes = [permissions.AllowAny]

    def get(self, request, uid):
        aoi = get_aoi(request, uid)
        return ok(aoi_dict(aoi, request.user, with_geometry=True))

    def patch(self, request, uid):
        aoi = get_aoi(request, uid, edit=True)
        fields = []
        if "name" in request.data:
            name = str(request.data.get("name") or "").strip()[:200]
            if not name:
                return error("The name cannot be empty")
            aoi.name = name
            fields.append("name")
        if "visibility" in request.data:
            if request.data["visibility"] not in Aoi.Visibility.values:
                return error("visibility must be private or public")
            aoi.visibility = request.data["visibility"]
            fields.append("visibility")
        if fields:
            aoi.save(update_fields=[*fields, "updated_at"])
        return ok(aoi_dict(aoi, request.user))

    def delete(self, request, uid):
        aoi = get_aoi(request, uid, edit=True)
        now = timezone.now()
        with transaction.atomic():
            aoi.deleted_at = now
            aoi.status = Aoi.Status.DELETED
            aoi.save(update_fields=["deleted_at", "status", "updated_at"])
            runs = AoiRun.objects.filter(aoi=aoi, state__in=ACTIVE_RUN_STATES)
            dag_runs = list(
                runs.filter(executor="airflow").exclude(airflow_run_id="")
                .values_list("airflow_run_id", flat=True)
            )
            AoiStep.objects.filter(
                run__in=runs, state__in=[AoiStep.State.PENDING, AoiStep.State.RUNNING]
            ).update(state=AoiStep.State.SKIPPED, message="The AOI was deleted", ended_at=now)
            runs.update(state=AoiRun.State.FAILED, message="The AOI was deleted", ended_at=now)
            folder = aoi.folder
            transaction.on_commit(lambda: move_to_trash(folder, aoi.uid))
            for dag_run_id in dag_runs:
                transaction.on_commit(lambda dag_run_id=dag_run_id: orchestration.stop_airflow_run(dag_run_id))
        return ok()


def move_to_trash(folder: Path, uid: str) -> None:
    """data/aoi_tmp is purged after 7 days (outputs.yaml), so a delete can be undone until then."""
    if not folder.exists():
        return
    trash = settings.AOI_TMP_DIR / "deleted" / f"{uid}-{timezone.now():%Y%m%d%H%M%S}"
    trash.parent.mkdir(parents=True, exist_ok=True)
    try:
        shutil.move(str(folder), str(trash))
    except OSError:
        logger.exception("Could not move %s to %s", folder, trash)


class AoiStatusView(APIView):
    permission_classes = [permissions.AllowAny]

    def get(self, request, uid):
        aoi = get_aoi(request, uid)
        run = aoi.runs.order_by("-created_at").first()
        return ok({"uid": aoi.uid, "status": aoi.status, "run": run_dict(run) if run else None})


def _answer(request, build):
    """An answer in the public API's envelope: 200, or 202 while some of the
    datasets asked for are still being computed (pending_datasets)."""
    try:
        payload = build()
    except ValueError as exc:
        return error(str(exc))
    except aoi_data.NotGenerated as exc:
        return error(str(exc), http.HTTP_404_NOT_FOUND, exc.details)
    status = http.HTTP_202_ACCEPTED if payload.get("pending_datasets") else http.HTTP_200_OK
    return Response(success_envelope(payload, echo_query_params(request)), status=status)


class AoiDataView(APIView):
    """The AOI's values, as get_tehsil_data gives a tehsil's: data=, fields=,
    years= and compact= work the same."""

    permission_classes = [permissions.AllowAny]

    def get(self, request, uid):
        aoi = get_aoi(request, uid)
        query = request.query_params
        return _answer(request, lambda: aoi_data.data_payload(
            aoi,
            datasets=aoi_data.parse_datasets(query.getlist("data")),
            fields=parse_fields_filter(query.getlist("fields")),
            years=parse_years_filter(query.getlist("years")),
            compact=query.get("compact", "").strip().lower() in ("1", "true", "yes"),
        ))


class AoiTimeseriesView(APIView):
    """Fortnightly water balance of the AOI, as get_mws_data gives a watershed's."""

    permission_classes = [permissions.AllowAny]

    def get(self, request, uid):
        aoi = get_aoi(request, uid)
        fields = parse_fields_filter(request.query_params.getlist("fields"))
        return _answer(request, lambda: aoi_data.timeseries_payload(aoi, fields))


class AoiLayersView(APIView):
    permission_classes = [permissions.AllowAny]

    def get(self, request, uid):
        aoi = get_aoi(request, uid)
        base = _public_url(request, f"/api/v2/aois/{aoi.uid}/layers/")
        files = [
            {
                "id": f.id,
                "dataset": f.dataset,
                "name": f.name,
                "year": f.year,
                "kind": f.kind,
                "path": f.path,
                "size_bytes": f.size_bytes,
                "sha256": f.sha256,
                "stac_item_id": f.stac_item_id,
                "download_url": f"{base}{f.id}/download/",
            }
            for f in aoi.files.all()
        ]
        excel = next((f for f in files if f["kind"] == AoiFile.Kind.EXCEL), None)
        return ok({
            "uid": aoi.uid,
            "status": aoi.status,
            "excel_url": excel["download_url"] if excel else None,
            "zip_url": _public_url(request, f"/api/v2/aois/{aoi.uid}/download/"),
            "files": files,
        })


class AoiDownloadView(APIView):
    permission_classes = [permissions.AllowAny]

    def get(self, request, uid, file_id):
        aoi = get_aoi(request, uid)
        aoi_file = AoiFile.objects.filter(aoi=aoi, pk=file_id).first()
        if not aoi_file:
            raise Http404
        folder = aoi.folder.resolve()
        target = (folder / aoi_file.path).resolve()
        if folder not in target.parents or not target.is_file():
            raise Http404
        if settings.AOI_ACCEL_REDIRECT_PREFIX:
            relative = target.relative_to(settings.AOI_OUTPUT_DIR.resolve()).as_posix()
            response = HttpResponse()
            response["X-Accel-Redirect"] = f"{settings.AOI_ACCEL_REDIRECT_PREFIX.rstrip('/')}/{relative}"
            response["Content-Type"] = ""
            response["Content-Disposition"] = f'attachment; filename="{target.name}"'
            return response
        return FileResponse(open(target, "rb"), as_attachment=True, filename=target.name)


class _ZipSink:
    """A write-only stream zipfile writes to, emptied as the response goes out.
    It has no tell(), so zipfile writes sizes after each file's data."""

    def __init__(self):
        self.chunks = []

    def write(self, data):
        self.chunks.append(bytes(data))
        return len(data)

    def flush(self):
        pass

    def take(self) -> bytes:
        data = b"".join(self.chunks)
        self.chunks.clear()
        return data


ARCHIVE_DIRS = ("outputs", "rasters", "vectors", "tables", "stac")
ARCHIVE_ROOT_FILES = ("aoi.geojson", "manifest.json")
# Already compressed: storing them again saves nothing.
STORED_SUFFIXES = {".tif", ".parquet", ".xlsx", ".zip"}


def archive_members(folder: Path) -> list[tuple[Path, str]]:
    members = [(folder / name, name) for name in ARCHIVE_ROOT_FILES]
    for sub in ARCHIVE_DIRS:
        root = folder / sub
        if root.is_dir():
            members += [
                (path, path.relative_to(folder).as_posix())
                for path in sorted(root.rglob("*"))
                if not any(part.startswith(".") for part in path.relative_to(folder).parts)
            ]
    return [(path, name) for path, name in members if path.is_file() and not path.is_symlink()]


def stream_zip(members, root: str, chunk_size=1 << 20):
    sink = _ZipSink()
    with zipfile.ZipFile(sink, "w", allowZip64=True) as archive:
        for path, name in members:
            info = zipfile.ZipInfo.from_file(path, arcname=f"{root}/{name}")
            info.compress_type = (
                zipfile.ZIP_STORED if path.suffix.lower() in STORED_SUFFIXES else zipfile.ZIP_DEFLATED
            )
            with open(path, "rb") as source, archive.open(info, "w") as target:
                while chunk := source.read(chunk_size):
                    target.write(chunk)
                    yield sink.take()
            yield sink.take()
    yield sink.take()


class AoiArchiveView(APIView):
    """Every file of the AOI, its boundary and manifest as one .zip, streamed."""

    permission_classes = [permissions.AllowAny]

    def get(self, request, uid):
        aoi = get_aoi(request, uid)
        folder = aoi.folder.resolve()
        if not folder.is_dir():
            raise Http404
        root = f"{slugify(aoi.name)[:60] or 'aoi'}-{aoi.uid}"
        response = StreamingHttpResponse(
            stream_zip(archive_members(folder), root), content_type="application/zip"
        )
        response["Content-Disposition"] = f'attachment; filename="{root}.zip"'
        return response


class AoiRefreshView(APIView):
    def post(self, request, uid):
        aoi = get_aoi(request, uid, edit=True)
        last = aoi.runs.order_by("-created_at").first()
        try:
            datasets, start_year, end_year = parse_run_request(
                request.data, default_datasets=last.datasets if last else None
            )
        except registry.RegistryError as exc:
            return error(str(exc))
        with transaction.atomic():
            lock_user(aoi.owner)
            if aoi.runs.filter(state__in=ACTIVE_RUN_STATES).exists():
                return error("This AOI already has a run in progress", 409)
            refused = active_quota_error(aoi.owner)
            if refused:
                return refused
            run = orchestration.start_run(aoi, datasets, start_year, end_year)
        return ok(run_dict(run), 202)


# --- Internal ------------------------------------------------------------------

class RunCallbackView(APIView):
    """Airflow's last task: closes a run whose DAG ended before aoi_finalize."""

    authentication_classes = [ServiceTokenAuthentication]

    def post(self, request, run_uid):
        from aoi.executor import fail_unfinished

        run = AoiRun.objects.filter(uid=run_uid).first()
        if not run:
            raise Http404
        if run.state in ACTIVE_RUN_STATES:
            message = str(request.data.get("message") or "Airflow ended the run before its last step")
            fail_unfinished(run, message[:2000])
            run.refresh_from_db()
        return ok({"run_uid": run.uid, "state": run.state})


class DatasetsView(APIView):
    permission_classes = [permissions.AllowAny]

    def get(self, request):
        return ok(dataset_catalog())
