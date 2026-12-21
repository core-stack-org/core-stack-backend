from django.core.management.base import BaseCommand
from django_celery_beat.models import CrontabSchedule, PeriodicTask


class Command(BaseCommand):
    help = "Create or update the periodic PlanApp coordinate backfill task"

    def handle(self, *args, **options):
        schedule, _ = CrontabSchedule.objects.get_or_create(
            minute="0",
            hour="3",
            day_of_month="*",
            month_of_year="*",
            day_of_week="*",
            timezone="Asia/Kolkata",
        )
        task, created = PeriodicTask.objects.update_or_create(
            name="Daily Plan Coordinates Backfill",
            defaults={
                "task": "plans.fill_plan_coordinates_task",
                "crontab": schedule,
                "enabled": True,
            },
        )

        action = "Created" if created else "Updated"
        self.stdout.write(
            self.style.SUCCESS(
                f"{action} periodic task: '{task.name}' "
                f"(runs daily at 03:00 Asia/Kolkata)"
            )
        )
