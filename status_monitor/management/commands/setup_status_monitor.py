from django.conf import settings
from django.core.management.base import BaseCommand
from django_celery_beat.models import IntervalSchedule, PeriodicTask

from status_monitor.models import Endpoint

def get_endpoints():
    endpoints = [
        ("Geoserver", "https://geoserver.core-stack.org:8443/geoserver/web/", {}),
        (
            "Active Locations API",
            "https://geoserver.core-stack.org/api/v1/get_active_locations/",
            {"X-API-Key": settings.API_KEY},
        ),
        ("Django Admin", "https://geoserver.core-stack.org/admin/", {}),
        ("Dashboard", "https://dashboard.core-stack.org/", {}),
        ("Landscape Explorer", "https://www.explorer.core-stack.org/", {}),
        ("ODK", "https://odk.core-stack.org/#/login", {}),
    ]
    odk_settlement_form_url = getattr(settings, "ODK_SETTLEMENT_FORM_URL", "").strip()
    if odk_settlement_form_url:
        endpoints.append(("ODK Form - Settlement", odk_settlement_form_url, {}))
    return endpoints


class Command(BaseCommand):
    help = "Seed status monitor endpoints and register periodic Celery Beat tasks"

    def handle(self, *args, **options):
        endpoints = get_endpoints()
        if not getattr(settings, "ODK_SETTLEMENT_FORM_URL", "").strip():
            self.stdout.write(
                self.style.WARNING(
                    "  Skipped: ODK Form - Settlement (ODK_SETTLEMENT_FORM_URL not set)"
                )
            )

        for name, url, headers in endpoints:
            existing_by_name = Endpoint.objects.filter(name=name).first()
            if existing_by_name:
                changed_fields = []
                if existing_by_name.url != url:
                    existing_by_name.url = url
                    changed_fields.append("url")
                if headers and existing_by_name.headers != headers:
                    existing_by_name.headers = headers
                    changed_fields.append("headers")
                if changed_fields:
                    existing_by_name.save(update_fields=changed_fields)
                created = False
            else:
                ep, created = Endpoint.objects.get_or_create(
                    url=url, defaults={"name": name, "headers": headers}
                )
                if not created and headers:
                    ep.headers = headers
                    ep.save(update_fields=["headers"])
            action = "Created" if created else "Updated"
            self.stdout.write(f"  {action}: {name}")

        schedule_5min, _ = IntervalSchedule.objects.get_or_create(
            every=5, period=IntervalSchedule.MINUTES
        )
        task, created = PeriodicTask.objects.update_or_create(
            name="Status Monitor - Check All Endpoints",
            defaults={
                "task": "status_monitor.check_all_endpoints",
                "interval": schedule_5min,
                "enabled": True,
            },
        )
        self.stdout.write(
            self.style.SUCCESS(
                f"{'Created' if created else 'Updated'} periodic task: '{task.name}'"
            )
        )

        schedule_daily, _ = IntervalSchedule.objects.get_or_create(
            every=1, period=IntervalSchedule.DAYS
        )
        purge_task, created = PeriodicTask.objects.update_or_create(
            name="Status Monitor - Purge Old Checks",
            defaults={
                "task": "status_monitor.purge_old_checks",
                "interval": schedule_daily,
                "enabled": True,
            },
        )
        self.stdout.write(
            self.style.SUCCESS(
                f"{'Created' if created else 'Updated'} periodic task: '{purge_task.name}'"
            )
        )
