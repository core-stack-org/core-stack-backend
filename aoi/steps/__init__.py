"""
AOI steps. Each takes a StepContext and returns a StepResult; the executor
records state, files and STAC items. A step only writes inside its AOI folder.
"""

import hashlib
import json
import os
import uuid
from dataclasses import dataclass, field
from pathlib import Path

from shapely.geometry import MultiPolygon, mapping

from aoi import stac
from aoi.models import Aoi, AoiFile, AoiRun, AoiStep


class StepCancelled(Exception):
    """The step's AOI was deleted, or its run ended, while it ran: stop here."""


@dataclass
class StepResult:
    state: str  # AoiStep.State value
    message: str = ""
    summary: dict = field(default_factory=dict)
    files: list = field(default_factory=list)  # AoiFile
    stac_items: list = field(default_factory=list)

    def as_dict(self) -> dict:
        # Plain JSON, so the first answer equals the stored one (no tuples);
        # NaN or infinity raise here, inside the step, as Postgres refuses them.
        return json.loads(json.dumps({
            "summary": self.summary,
            "asset_id": [f.path for f in self.files],
            "stac_items": self.stac_items,
        }, allow_nan=False))


@dataclass
class StepContext:
    aoi: Aoi
    run: AoiRun
    step: AoiStep
    geometry: MultiPolygon  # EPSG:4326

    @property
    def folder(self) -> Path:
        return self.aoi.folder

    def path(self, *parts) -> Path:
        target = self.folder.joinpath(*parts)
        target.parent.mkdir(parents=True, exist_ok=True)
        return target

    def check_cancelled(self) -> None:
        """Called between input files. A step cannot be interrupted from outside
        (it is a thread in aoi-worker), so a deleted AOI stops it here."""
        still_running = AoiStep.objects.filter(
            pk=self.step.pk, state=AoiStep.State.RUNNING, run__aoi__deleted_at__isnull=True
        ).exists()
        if not still_running:
            deleted = Aoi.objects.filter(pk=self.aoi.pk, deleted_at__isnull=False).exists()
            raise StepCancelled("The AOI was deleted" if deleted else "The run ended before this step finished")

    def temp_path(self, final: Path) -> Path:
        """A sibling of `final` to write to, then os.replace into place."""
        return final.with_name(f".{final.stem}.{uuid.uuid4().hex}{final.suffix}")

    def record(self, final: Path, dataset: str, name: str, kind: str, year=None,
               properties=None) -> tuple[AoiFile, dict]:
        rel = final.relative_to(self.folder).as_posix()
        item = stac.build_item(
            self.aoi, mapping(self.geometry), dataset, name, rel, year, properties
        )
        aoi_file, _ = AoiFile.objects.update_or_create(
            aoi=self.aoi,
            path=rel,
            defaults={
                "step": self.step,
                "dataset": dataset,
                "name": name,
                "year": year,
                "kind": kind,
                "size_bytes": final.stat().st_size,
                "sha256": sha256_of(final),
                "stac_item_id": item["id"],
            },
        )
        stac_path = self.path("stac", f"{item['id']}.json")
        write_json(stac_path, item)
        return aoi_file, item


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def write_json(path: Path, data) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{uuid.uuid4().hex}")
    tmp.write_text(json.dumps(data, indent=1, default=str))
    os.replace(tmp, path)
