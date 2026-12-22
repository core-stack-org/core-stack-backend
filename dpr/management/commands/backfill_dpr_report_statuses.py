"""
Idempotent backfill for DPR_Report.generation_status and DPR_Report.review_status
from legacy DPR_Report.status values.

Usage:
    python manage.py backfill_dpr_report_statuses
"""

from django.core.management.base import BaseCommand
from django.db import transaction
from django.db.models import Count, F

from dpr.models import DPR_REVIEW_STATUS_VALUES, DPR_Report


class Command(BaseCommand):
    help = (
        "Backfill DPR_Report.generation_status and DPR_Report.review_status "
        "from legacy DPR_Report.status values (idempotent)."
    )

    def handle(self, *args, **options):
        with transaction.atomic():
            generating_updated = DPR_Report.objects.filter(
                status="GENERATING", review_status__isnull=True
            ).exclude(generation_status="GENERATING").update(
                generation_status="GENERATING", review_status=None
            )

            failed_updated = DPR_Report.objects.filter(
                status="FAILED", review_status__isnull=True
            ).exclude(generation_status="FAILED").update(
                generation_status="FAILED", review_status=None
            )

            review_updated = DPR_Report.objects.filter(
                status__in=DPR_REVIEW_STATUS_VALUES, review_status__isnull=True
            ).update(generation_status="GENERATED", review_status=F("status"))

            completed_updated = DPR_Report.objects.filter(
                status__in=["COMPLETED", "GENERATED", "PENDING"],
                review_status__isnull=True,
            ).exclude(generation_status="GENERATED", status="COMPLETED").update(
                generation_status="GENERATED", status="COMPLETED"
            )

        summary = list(
            DPR_Report.objects.values("generation_status", "review_status")
            .annotate(count=Count("dpr_report_id"))
            .order_by("generation_status", "review_status")
        )
        self.stdout.write(
            self.style.SUCCESS(
                "Backfilled DPR_Report statuses: "
                f"generating={generating_updated}, failed={failed_updated}, "
                f"reviewed={review_updated}, completed={completed_updated}"
            )
        )
        for row in summary:
            self.stdout.write(
                f"  generation_status={row['generation_status']!r}, "
                f"review_status={row['review_status']!r}: {row['count']}"
            )
