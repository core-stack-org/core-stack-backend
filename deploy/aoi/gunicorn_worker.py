"""gunicorn hooks for aoi-worker (one process: see aoi.executor)."""


def post_worker_init(worker):
    from django.conf import settings

    from aoi.executor import local_runner, recover

    # Steps a restart cut short run again; runs move to the configured executor.
    recover()
    if not settings.AIRFLOW_API_BASE:
        local_runner.start()
