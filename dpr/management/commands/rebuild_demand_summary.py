import time

from django.core.management.base import BaseCommand

from dpr.demand_summary import (
    backfill_agrohorticulture_submission_time,
    refresh_plan_demand_summary,
)


class Command(BaseCommand):
    help = (
        "Backfill odk_agrohorticulture.submission_time and rebuild the "
        "dpr_plan_demand_summary rollup table."
    )

    def add_arguments(self, parser):
        parser.add_argument(
            "--plan-id",
            type=int,
            action="append",
            dest="plan_ids",
            help="Rebuild summary only for specific plan ID(s). Repeatable.",
        )
        parser.add_argument(
            "--skip-timestamp-backfill",
            action="store_true",
            help="Skip backfilling NULL submission_time on odk_agrohorticulture.",
        )

    def handle(self, *args, **options):
        started = time.perf_counter()
        plan_ids = options.get("plan_ids")

        if not options["skip_timestamp_backfill"]:
            updated = backfill_agrohorticulture_submission_time()
            self.stdout.write(
                f"Backfilled submission_time on {updated} odk_agrohorticulture row(s)."
            )

        inserted = refresh_plan_demand_summary(plan_ids=plan_ids)
        elapsed_ms = int((time.perf_counter() - started) * 1000)
        scope = f"plan_ids={plan_ids}" if plan_ids else "all plans"
        self.stdout.write(
            self.style.SUCCESS(
                f"Rebuilt dpr_plan_demand_summary for {scope}: "
                f"{inserted} bucket row(s) in {elapsed_ms} ms."
            )
        )
