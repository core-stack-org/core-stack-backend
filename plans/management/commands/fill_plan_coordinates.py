import time

from django.core.management.base import BaseCommand

from plans.coordinate_backfill import backfill_plan_coordinates


class Command(BaseCommand):
    help = (
        "Fill missing latitude/longitude for PlanApp entries using a 4-tier cascade "
        "(ODK Postgres GPS -> panchayat_boundaries village polygon -> GP centroid -> "
        "tehsil centroid), and upgrade approximate pins to odk_gps when GPS data arrives."
    )

    def add_arguments(self, parser):
        parser.add_argument(
            "--dry-run",
            action="store_true",
            help="Run without writing changes to the database",
        )
        parser.add_argument(
            "--plan-id",
            type=int,
            help="Process only a specific plan ID",
        )
        parser.add_argument(
            "--force",
            action="store_true",
            help="Recompute and overwrite existing coordinates for all matching plans",
        )
        parser.add_argument(
            "--no-upgrade-approx",
            action="store_true",
            help="Skip upgrading existing approximate coordinates to odk_gps",
        )

    def handle(self, *args, **options):
        started = time.perf_counter()
        dry_run = options["dry_run"]
        if dry_run:
            self.stdout.write(self.style.WARNING("DRY RUN MODE"))

        stats = backfill_plan_coordinates(
            plan_id=options.get("plan_id"),
            dry_run=dry_run,
            force=options["force"],
            upgrade_approx=not options["no_upgrade_approx"],
        )
        elapsed_ms = int((time.perf_counter() - started) * 1000)

        self.stdout.write(
            self.style.SUCCESS(
                f"Done in {elapsed_ms} ms | scanned={stats['scanned']}, "
                f"updated={stats['updated']} "
                f"(upgraded_to_odk_gps={stats['upgraded_to_odk_gps']}), "
                f"unresolved={stats['unresolved']} | "
                f"by_source={stats['by_source']}"
            )
        )
