import json
from pathlib import Path

from django.core.management.base import BaseCommand, CommandError

from computing.bulk_layer_generation import (
    get_active_locations,
    get_active_locations_from_api,
)
from computing.geoserver_cleanup import (
    ALL_TEHSIL_WORKSPACES,
    ThrottledGeoServerClient,
    execute_inactive_store_cleanup,
    plan_inactive_store_cleanup,
)


class Command(BaseCommand):
    help = (
        "Safely list or remove GeoServer datastores/coveragestores belonging to "
        "non-active tehsils. Runs dry-run by default; --execute is strictly "
        "sequential, rate-limited, and resumable to protect an 8-core EC2 host."
    )

    def add_arguments(self, parser):
        parser.add_argument(
            "--workspace",
            dest="workspaces",
            action="append",
            help="Tehsil workspace to scan (repeatable). Defaults to all tehsil workspaces.",
        )
        parser.add_argument(
            "--local-db",
            action="store_true",
            help="Load active locations from local DB instead of PROD_BACKEND_URL.",
        )
        parser.add_argument(
            "--manifest-out",
            default="",
            help="Optional JSON path to write the full deletion plan manifest.",
        )
        parser.add_argument(
            "--checkpoint",
            default="",
            help="JSONL checkpoint file path for resumable execution.",
        )
        parser.add_argument(
            "--delay",
            type=float,
            default=0.4,
            help="Seconds to sleep between consecutive DELETE calls (default: 0.4).",
        )
        parser.add_argument(
            "--batch-pause-every",
            type=int,
            default=100,
            help="Pause after every N deletes (default: 100).",
        )
        parser.add_argument(
            "--batch-pause-seconds",
            type=float,
            default=5.0,
            help="Seconds to pause at each batch boundary (default: 5.0).",
        )
        parser.add_argument(
            "--max-deletes",
            type=int,
            default=None,
            help="Stop after deleting at most N stores (for staged rollouts).",
        )
        parser.add_argument(
            "--purge",
            choices=("none", "metadata", "all"),
            default=None,
            help="Optional GeoServer purge parameter on store DELETE.",
        )
        parser.add_argument(
            "--execute",
            action="store_true",
            help="Perform deletions on GeoServer (default is dry-run).",
        )
        parser.add_argument(
            "--yes",
            action="store_true",
            help="Required alongside --execute to confirm deletions.",
        )

    def handle(self, *args, **options):
        execute = bool(options["execute"])
        if execute and not options["yes"]:
            raise CommandError("Pass --yes along with --execute to delete GeoServer stores.")
        if options["delay"] < 0.1:
            raise CommandError("--delay must be >= 0.1s to protect GeoServer CPU.")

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
            raise CommandError("No active locations returned; aborting cleanup.")

        client = ThrottledGeoServerClient()
        try:
            plan = plan_inactive_store_cleanup(
                client,
                locations,
                workspaces=options["workspaces"] or ALL_TEHSIL_WORKSPACES,
            )
        except ValueError as exc:
            raise CommandError(str(exc)) from exc

        mode = "EXECUTE" if execute else "DRY-RUN"
        self.stdout.write(
            f"[cleanup_inactive_geoserver:{mode}] active_tehsils={plan.active_count}, "
            f"workspaces={len(plan.workspaces)}, delete_candidates={len(plan.candidates)}"
        )
        for ws, counts in plan.per_workspace.items():
            if counts["inactive"] or counts["protected_variant"]:
                self.stdout.write(
                    f"  {ws:30s} active={counts['active']:4d} "
                    f"protected_var={counts['protected_variant']:3d} "
                    f"unparsed={counts['unparsed']:4d} "
                    f"INACTIVE_DELETE={counts['inactive']:4d}"
                )

        if options["manifest_out"]:
            manifest_path = Path(options["manifest_out"])
            manifest_path.parent.mkdir(parents=True, exist_ok=True)
            manifest_path.write_text(
                json.dumps(
                    {
                        "active_count": plan.active_count,
                        "per_workspace": plan.per_workspace,
                        "candidates": [
                            {
                                "workspace": c.workspace,
                                "store_kind": c.store_kind,
                                "store_name": c.store_name,
                                "district_block": c.district_block,
                            }
                            for c in plan.candidates
                        ],
                    },
                    indent=2,
                ),
                encoding="utf-8",
            )
            self.stdout.write(f"Wrote manifest to {manifest_path}")

        if not execute:
            return

        def _progress(rec):
            if rec["status"] == "error":
                self.stderr.write(
                    f"  ERROR {rec['key']} status={rec['http_status']} {rec['detail']}"
                )

        result = execute_inactive_store_cleanup(
            client,
            plan.candidates,
            delay=options["delay"],
            batch_pause_every=options["batch_pause_every"],
            batch_pause_seconds=options["batch_pause_seconds"],
            max_deletes=options["max_deletes"],
            purge=options["purge"],
            checkpoint_path=options["checkpoint"] or None,
            progress_cb=_progress,
        )
        self.stdout.write(
            f"Done: deleted={result['deleted']}, not_found={result['not_found']}, "
            f"skipped_checkpoint={result['skipped_checkpoint']}, failed={result['failed']}"
        )
        if result["aborted_reason"]:
            raise CommandError(result["aborted_reason"])
