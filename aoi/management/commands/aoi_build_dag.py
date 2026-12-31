"""Write the AOI Airflow DAG generated from computing/layer_registry.yaml."""

import os
import tempfile
from pathlib import Path

from django.core.management.base import BaseCommand

from aoi.airflow_dag import render


class Command(BaseCommand):
    help = "Generate the AOI DAG from the layer registry (stdout, or --output PATH)."

    def add_arguments(self, parser):
        parser.add_argument("--output", help="DAG file to write; default stdout")
        parser.add_argument("--max-active-runs", type=int, default=2)
        parser.add_argument("--max-active-tasks", type=int, default=4,
                            help="Concurrent steps; at most aoi-worker's threads")
        parser.add_argument("--role", help="Airflow role that may run the DAG; create it in Airflow first")

    def handle(self, *args, **options):
        source = render(options["max_active_runs"], options["max_active_tasks"], options["role"])
        compile(source, "CoreStack_DAG_AOI_generated.py", "exec")  # never write a broken DAG
        if not options["output"]:
            self.stdout.write(source, ending="")
            return
        target = Path(options["output"])
        # Atomic: Airflow's DAG processor never reads a half-written file.
        fd, tmp = tempfile.mkstemp(dir=target.parent, prefix=f".{target.name}.")
        with os.fdopen(fd, "w") as fh:
            fh.write(source)
        os.chmod(tmp, 0o644)
        os.replace(tmp, target)
        self.stderr.write(f"Wrote {target}")
