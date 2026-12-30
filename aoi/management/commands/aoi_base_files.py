"""List the base-layer files the AOI service reads, to copy them to another machine."""

import re
from pathlib import Path

import yaml
from django.conf import settings
from django.core.management.base import BaseCommand, CommandError

BASE_PATH = re.compile(r"base_(layers|resources)/")


def _templates(node):
    """Every base path in the registry, whatever field holds it."""
    if isinstance(node, dict):
        node = list(node.values())
    if isinstance(node, list):
        for value in node:
            yield from _templates(value)
    elif isinstance(node, str) and BASE_PATH.match(node):
        yield node


def base_files(root: Path, registry: dict) -> tuple[list[Path], list[str]]:
    """The files, with the FlatGeobuf copies of GeoJSONs, and the paths with none."""
    files, missing = set(), []
    for template in sorted(set(_templates(registry))):
        found = [p for p in root.glob(re.sub(r"\{\w+\}", "*", template)) if p.is_file()]
        if not found:
            missing.append(template)
        for path in found:
            files.add(path)
            if path.suffix == ".geojson" and path.with_suffix(".fgb").is_file():
                files.add(path.with_suffix(".fgb"))
    return sorted(files), missing


class Command(BaseCommand):
    help = "Print the base files the layer registry names, relative to DATA_DIR (for rsync --files-from)."

    def handle(self, *args, **options):
        root = Path(settings.AOI_BASE_ROOT)
        files, missing = base_files(root, yaml.safe_load(Path(settings.AOI_REGISTRY_PATH).read_text()))
        for path in files:
            self.stdout.write(path.relative_to(root).as_posix())
        size = sum(path.stat().st_size for path in files) / 1e9
        self.stderr.write(f"{len(files)} files, {size:.1f} GB in {root}")
        if missing:
            raise CommandError("No file for: " + ", ".join(missing))
