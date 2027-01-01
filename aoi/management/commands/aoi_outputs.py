"""Write again what an AOI's finished steps feed, without computing any layer:
the values behind /data/ and /timeseries/ (data/<dataset>.json),
outputs/aoi_data.json, the Excel summary and the manifest. For AOIs that
finished before these existed, or after their layout changed.

    ./manage.sh aoi_outputs <aoi uid> [<aoi uid> ...]
    ./manage.sh aoi_outputs --all
"""

from django.core.management.base import BaseCommand, CommandError

from aoi import data, registry
from aoi.geometry import read_aoi_geometry
from aoi.models import Aoi, AoiRun, AoiStep
from aoi.steps import StepContext, rows
from aoi.steps.finalize import step_summaries, write_data, write_excel, write_manifest

FINISHED = (AoiRun.State.COMPLETED, AoiRun.State.PARTIAL, AoiRun.State.FAILED)


class Command(BaseCommand):
    help = "Write AOIs' data, Excel summary and manifest again from their finished steps."

    def add_arguments(self, parser):
        parser.add_argument("uids", nargs="*")
        parser.add_argument("--all", action="store_true", help="every AOI that has a finished run")

    def handle(self, *args, uids, all, **options):
        if bool(uids) == all:
            raise CommandError("Give AOI uids or --all")
        aois = Aoi.objects.filter(deleted_at__isnull=True).select_related("project")
        if uids:
            aois = aois.filter(uid__in=uids)
            missing = set(uids) - set(aois.values_list("uid", flat=True))
            if missing:
                raise CommandError(f"No such AOI: {', '.join(sorted(missing))}")
        failures = 0
        for aoi in aois.order_by("created_at"):
            newest = aoi.runs.order_by("-created_at").first()
            if newest is None or newest.state not in FINISHED:
                self.stdout.write(f"{aoi.uid}: no finished run, or one is going on: skipped")
                continue
            try:
                failures += self.rewrite(aoi, newest)
            except Exception as exc:  # noqa: BLE001
                failures += 1
                self.stderr.write(f"{aoi.uid}: failed: {type(exc).__name__}: {exc}")
        if failures:
            raise CommandError(f"{failures} output(s) failed")

    def rewrite(self, aoi, run) -> int:
        geometry = read_aoi_geometry(aoi.geometry_path)
        layers, failed, made = registry.aoi_layers(), 0, 0
        for dataset, step in data.latest_steps(aoi).items():
            if dataset not in layers or step.state != AoiStep.State.SUCCESS:
                continue
            outputs = (step.result or {}).get("summary", {}).get("outputs", [])
            note = rows.save(StepContext(aoi, step.run, step, geometry), layers[dataset], outputs)
            if note:
                failed += 1
                self.stderr.write(f"{aoi.uid} {dataset}: {note}")
            elif dataset in rows.BUILDERS:
                made += 1
        finalize = run.steps.get(dataset=registry.FINALIZE_STEP)
        steps = list(run.steps.exclude(pk=finalize.pk))
        ctx = StepContext(aoi, run, finalize, geometry)
        write_data(ctx, step_summaries(steps))
        excel, _ = write_excel(ctx, steps)
        write_manifest(ctx, aoi.data_versions)
        self.stdout.write(f"{aoi.uid} ({aoi.name}): {made} datasets with values; {excel.path}, "
                          f"{excel.size_bytes:,} bytes")
        return failed
