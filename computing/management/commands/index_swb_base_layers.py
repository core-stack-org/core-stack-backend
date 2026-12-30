import shutil
import subprocess
from pathlib import Path

from django.core.management.base import BaseCommand, CommandError

from computing.config_loader import (
    AQUIFER_VECTOR_PATH,
    DATA_DIR,
    PAN_INDIA_CANAL_PATH,
    PAN_INDIA_FOREST_FIRE,
    PAN_INDIA_FOREST_FRINGE,
    PAN_INDIA_RIVER_PATH,
    PAN_INDIA_TREE_IN_GRASSLAND,
    PAN_INDIA_VILLAGE_PATH,
    PAN_INDIA_WATERBODIES_CENSUS_PATH,
)

# One GeoJSON per assessment year (gwra_<year>.geojson), as
# computing/misc/soge_vector_local_compute.py reads them.
SOGE_DIR = DATA_DIR / "base_layers" / "SOGE"
SOGE_PATTERN = "gwra_*.geojson"

LAYERS = {
    "river": PAN_INDIA_RIVER_PATH,
    "canal": PAN_INDIA_CANAL_PATH,
    "village": PAN_INDIA_VILLAGE_PATH,
    "census": PAN_INDIA_WATERBODIES_CENSUS_PATH,
    # Pan-India layers the AOI service clips: 5.8 GB GeoJSONs that take ~3
    # minutes to scan for any bbox, against well under a second indexed.
    "forest_fire": PAN_INDIA_FOREST_FIRE,
    "forest_fringe": PAN_INDIA_FOREST_FRINGE,
    "tree_in_grassland": PAN_INDIA_TREE_IN_GRASSLAND,
    "aquifer": AQUIFER_VECTOR_PATH,
    "soge": SOGE_DIR,  # a folder: every gwra_<year>.geojson in it
}


class Command(BaseCommand):
    help = (
        "Convert large pan-India GeoJSON base layers (river, canal, village, "
        "waterbodies census, forest fire, forest fringe, tree in grassland, "
        "aquifer, SOGE) to spatially indexed .fgb files next to the originals, "
        "so bbox reads do not scan the whole file. The originals are left untouched."
    )

    def add_arguments(self, parser):
        parser.add_argument(
            "--layers",
            nargs="+",
            choices=sorted(LAYERS),
            default=sorted(LAYERS),
        )
        parser.add_argument("--overwrite", action="store_true")

    def handle(self, *args, **options):
        for name in options["layers"]:
            location = Path(LAYERS[name])
            if location.is_dir():
                sources = sorted(location.glob(SOGE_PATTERN))
                if not sources:
                    raise CommandError(f"{name}: no {SOGE_PATTERN} in {location}")
            else:
                sources = [location]
            for source in sources:
                self._index(name, source, options["overwrite"])

    def _index(self, name, source, overwrite):
        if source.suffix.lower() != ".geojson":
            self.stdout.write(f"{name}: {source.name} is not a GeoJSON, skipping")
            return
        if not source.exists():
            raise CommandError(f"{name}: source not found: {source}")
        target = source.with_suffix(".fgb")
        if target.exists() and not overwrite:
            self.stdout.write(f"{name}: {target} exists, skipping")
            return

        self.stdout.write(f"{name}: {source} -> {target}")
        # The FlatGeobuf driver writes a folder of layers to any name that does
        # not end in .fgb: the temporary file must end in .fgb too. Hidden, so
        # no reader takes it for the finished file meanwhile.
        tmp = target.with_name(f".{target.stem}.tmp.fgb")
        tmp.unlink(missing_ok=True)
        result = subprocess.run(
            [
                "ogr2ogr",
                "-f",
                "FlatGeobuf",
                "-nlt",
                "POINT" if name == "census" else "PROMOTE_TO_MULTI",
                "-lco",
                "SPATIAL_INDEX=YES",
                str(tmp),
                str(source),
            ],
            capture_output=True,
            text=True,
        )
        if result.returncode != 0 or not tmp.is_file():
            if tmp.is_dir():
                shutil.rmtree(tmp)
            tmp.unlink(missing_ok=True)
            raise CommandError(f"{name}: ogr2ogr failed: {result.stderr.strip() or 'no single .fgb file written'}")
        tmp.replace(target)
        self.stdout.write(self.style.SUCCESS(f"{name}: wrote {target}"))
