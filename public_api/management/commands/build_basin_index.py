"""Build the indexed pan_india_basins.gpkg file from tehsil_mws GeoJSON files."""

from django.core.management.base import BaseCommand

from public_api.basin_index import build_basin_gpkg


class Command(BaseCommand):
    help = (
        "Build the precomputed GeoPackage (pan_india_basins.gpkg) mapping "
        "India-WRIS basins and sub-basins to tehsils and micro-watersheds."
    )

    def add_arguments(self, parser):
        parser.add_argument(
            "--tehsil-mws-dir",
            default=None,
            help="Directory containing <state>/<district>/<tehsil>/*.geojson MWS files.",
        )
        parser.add_argument(
            "--output",
            default=None,
            help="Output .gpkg path (defaults to PAN_INDIA_BASINS_GPKG_PATH).",
        )
        parser.add_argument(
            "--registry",
            default=None,
            help="Path to India-WRIS basin/sub-basin code-to-name JSON registry.",
        )
        parser.add_argument(
            "--with-geometries",
            action="store_true",
            help="Also dissolve and write basin_boundaries & sub_basin_boundaries layers.",
        )

    def handle(self, *args, **options):
        stats = build_basin_gpkg(
            tehsil_mws_dir=options["tehsil_mws_dir"],
            output_path=options["output"],
            registry_path=options["registry"],
            with_geometries=options["with_geometries"],
            stdout=self.stdout,
        )
        self.stdout.write(
            self.style.SUCCESS(
                f"Built basin index GeoPackage at {stats['output_path']} "
                f"({stats['basin_count']} basins, {stats['sub_basin_count']} sub-basins, "
                f"{stats['tehsil_files_indexed']} tehsils, {stats['tehsil_mws_rows']} tehsil-MWS links)."
            )
        )
        if stats["unmapped_codes"]:
            self.stderr.write(
                self.style.WARNING(
                    f"Unmapped (bacode, sbcode) codes fell back to placeholder names: "
                    f"{stats['unmapped_codes']}"
                )
            )
