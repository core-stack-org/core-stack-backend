from django.core.management.base import BaseCommand, CommandError

from computing.bulk_layer_generation import (
    Location,
    get_active_locations,
    get_active_locations_from_api,
)
from computing.pan_india_stac import swap_activated_tehsils_stac, sync_pan_india_stac


class Command(BaseCommand):
    help = (
        "Build Pan-India STAC items using local disk metadata (0 GeoServer load) "
        "with GeoServer URLs for active tehsils and non-expiring local serving URLs "
        "for non-active tehsils; or swap local URLs to GeoServer URLs upon activation."
    )

    def add_arguments(self, parser):
        parser.add_argument(
            "--mode",
            choices=("auto", "local", "geoserver"),
            default="auto",
            help=(
                "auto (default): GeoServer URLs for active tehsils, local URLs for "
                "non-active tehsils; local: force local URLs; geoserver: active only."
            ),
        )
        parser.add_argument(
            "--swap-to-geoserver",
            action="store_true",
            help=(
                "Swap existing local-serving STAC data URLs to GeoServer WCS/WFS URLs "
                "for active tehsils (zero GeoServer requests)."
            ),
        )
        parser.add_argument(
            "--no-local-alternate",
            action="store_true",
            help="When swapping to GeoServer, omit preserving the old local URL as alternate.",
        )
        parser.add_argument("--state")
        parser.add_argument("--district")
        parser.add_argument("--block")
        parser.add_argument("--layer-type")
        parser.add_argument("--force", action="store_true")
        parser.add_argument(
            "--from-disk",
            action="store_true",
            help=(
                "Discover layers directly from <DATA_DIR>/layers/ (and "
                "base_layers/admin-boundary/) instead of querying the local "
                "Django Layer table. Recommended on compute hosts whose main DB "
                "lives on EC2."
            ),
        )
        parser.add_argument("--overwrite", action="store_true")
        parser.add_argument("--overwrite-metadata", action="store_true")
        parser.add_argument(
            "--with-thumbnails",
            action="store_true",
            help="Allow GeoServer WMS thumbnail fetches for active tehsils (skipped by default).",
        )
        parser.add_argument(
            "--local-thumbnails",
            action="store_true",
            help=(
                "Render compact (~10-25 KB) quantized PNG thumbnails locally from "
                ".tif/.gpkg/.geojson files on this compute host (0 GeoServer load)."
            ),
        )
        parser.add_argument(
            "--workers",
            type=int,
            default=1,
            help=(
                "Parallel worker processes on the local compute host (e.g. 12 on "
                "a 24-core machine). Uses O(N) batch writes + single parent reconciliation."
            ),
        )
        parser.add_argument(
            "--output-dir",
            default=None,
            help=(
                "Local root directory for generated STAC catalogs & thumbnails "
                "(default: <DATA_DIR>/STAC_specs/pan_india, writing to catalog/ and thumbnails/)."
            ),
        )
        parser.add_argument(
            "--local-db",
            action="store_true",
            help="Read active locations from local DB instead of PROD_BACKEND_URL.",
        )
        parser.add_argument("--upload-to-s3", action="store_true")
        parser.add_argument("--limit-tehsils", type=int, default=None)
        parser.add_argument("--dry-run", action="store_true")

    def handle(self, *args, **options):
        if options["swap_to_geoserver"]:
            self._handle_swap(options)
            return

        try:
            summary = sync_pan_india_stac(
                mode=options["mode"],
                state=options["state"],
                district=options["district"],
                block=options["block"],
                layer_type=options["layer_type"],
                force=options["force"],
                from_disk=options["from_disk"],
                upload_to_s3=options["upload_to_s3"],
                overwrite=options["overwrite"],
                overwrite_metadata=options["overwrite_metadata"],
                dry_run=options["dry_run"],
                limit_tehsils=options["limit_tehsils"],
                skip_thumbnails=not options["with_thumbnails"],
                local_thumbnails=options["local_thumbnails"],
                workers=options["workers"],
                output_dir=options["output_dir"],
            )
        except ValueError as exc:
            raise CommandError(str(exc)) from exc

        tag = "DRY-RUN" if options["dry_run"] else "RUN"
        self.stdout.write(
            f"[sync_pan_india_stac:{tag}] mode={summary['mode']} "
            f"catalog_dir={summary['catalog_dir']} "
            f"layers={summary['layers_found']} tehsils_found={summary['tehsils_found']} "
            f"selected={summary['tehsils_selected']} skipped={len(summary['skipped'])}"
        )
        if options["dry_run"]:
            for tp in summary["tehsil_plans"][:50]:
                self.stdout.write(
                    f"  {tp['state']}/{tp['district']}/{tp['block']} "
                    f"[{tp['asset_source']}] ({len(tp['targets'])} target(s))"
                )
            return

        self.stdout.write(
            f"Done: processed={summary['tehsils_processed']} "
            f"built={summary['targets_built']} failed={summary['targets_failed']} "
            f"s3_failures={summary['s3_sync_failures']}"
        )

    def _handle_swap(self, options):
        if options["state"] and options["district"] and options["block"]:
            locations = [Location(options["state"], options["district"], options["block"])]
        else:
            loader = (
                get_active_locations
                if options["local_db"]
                else get_active_locations_from_api
            )
            filters = {
                k: options[k] for k in ("state", "district", "block") if options[k]
            }
            locations = loader(**filters, limit=options["limit_tehsils"])

        summary = swap_activated_tehsils_stac(
            list(locations),
            upload_to_s3=options["upload_to_s3"],
            keep_local_alternate=not options["no_local_alternate"],
            dry_run=options["dry_run"],
            output_dir=options["output_dir"],
        )
        tag = "DRY-RUN" if options["dry_run"] else "RUN"
        self.stdout.write(
            f"[swap_stac_to_geoserver:{tag}] tehsils_checked={summary['tehsils_checked']} "
            f"tehsils_with_swaps={summary['tehsils_with_swaps']} "
            f"items_swapped={summary['items_swapped']} "
            f"already_geoserver={summary['items_already_geoserver']} "
            f"skipped={summary['items_skipped']} s3_failures={summary['s3_failures']}"
        )
