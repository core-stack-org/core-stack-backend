from django.core.management.base import BaseCommand, CommandError

from computing.bulk_layer_generation import (
    get_active_locations,
    get_active_locations_from_api,
)
from computing.STAC_specs.s3_catalog_repair import repair_s3_stac_catalog


class Command(BaseCommand):
    help = (
        "Repair corrupted S3 STAC block collection.json files, re-link unlinked "
        "active tehsils, and optionally prune non-active child links from parent "
        "collections (zero GeoServer requests)."
    )

    def add_arguments(self, parser):
        parser.add_argument(
            "--from-prod-api",
            action="store_true",
            default=True,
            help="Fetch active locations from PROD_BACKEND_URL (default: True).",
        )
        parser.add_argument(
            "--local-db",
            action="store_true",
            help="Use local DB TehsilSOI instead of PROD_BACKEND_URL.",
        )
        parser.add_argument(
            "--prune-inactive",
            action="store_true",
            help=(
                "Remove child links to non-active blocks/districts/states from "
                "parent collection.json / tehsil_wise/catalog.json."
            ),
        )
        parser.add_argument(
            "--backup-dir",
            default="",
            help="Local directory to back up original S3 JSON files before writing.",
        )
        parser.add_argument(
            "--execute",
            action="store_true",
            help="Apply changes to S3 (default is dry-run).",
        )
        parser.add_argument(
            "--yes",
            action="store_true",
            help="Required with --execute to confirm S3 writes.",
        )

    def handle(self, *args, **options):
        execute = bool(options["execute"])
        if execute and not options["yes"]:
            raise CommandError("Pass --yes along with --execute to modify S3.")

        loader = (
            get_active_locations
            if options["local_db"]
            else get_active_locations_from_api
        )
        try:
            locations = loader()
        except ValueError as exc:
            raise CommandError(str(exc)) from exc
        if not locations:
            raise CommandError("No active locations found.")

        mode = "EXECUTE" if execute else "DRY-RUN"
        self.stdout.write(
            f"[repair_s3_stac_catalog:{mode}] Checking {len(locations)} active tehsils "
            f"(prune_inactive={options['prune_inactive']})..."
        )

        summary = repair_s3_stac_catalog(
            locations,
            prune_inactive=options["prune_inactive"],
            dry_run=not execute,
            backup_dir=options["backup_dir"] or None,
        )

        self.stdout.write(
            f"Active checked={summary.active_checked}, "
            f"present_on_s3={summary.active_present_on_s3}, "
            f"missing_on_s3={len(summary.active_missing_on_s3)}"
        )
        for item in summary.corrupt_repaired:
            self.stdout.write(
                f"  repaired corrupt collection.json: {item['location']} "
                f"(items_recovered={item['items_recovered']})"
            )
        self.stdout.write(
            f"Districts updated={summary.districts_updated} "
            f"(blocks relinked={summary.blocks_relinked}, pruned={summary.blocks_pruned})"
        )
        self.stdout.write(
            f"States updated={summary.states_updated} "
            f"(districts relinked={summary.districts_relinked}, pruned={summary.districts_pruned})"
        )
        self.stdout.write(
            f"tehsil_wise/catalog.json updated={summary.tehsil_catalog_updated} "
            f"(states relinked={summary.states_relinked}, pruned={summary.states_pruned})"
        )
