"""Celery task wrapper for the local pan-India Tree in Grassland pipeline."""

from __future__ import annotations

import logging
from contextlib import contextmanager

from computing.config_loader import PROJECT_ROOT
from nrm_app.celery import app

from .pan_india import (
    DEFAULT_TILE_SIZE,
    DEFAULT_WORKERS,
    generate_pan_india_tree_in_grassland,
)

LOG_DIR = PROJECT_ROOT / "logs"
LOG_FILE = "tree_in_grassland_pan_india.log"
LOGGER = "computing.tree_in_grassland.local"


@contextmanager
def _log_to_file(filename: str, *logger_names: str):
    """Mirror named loggers' INFO+ output to ``logs/<filename>`` for the task run."""
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    handler = logging.FileHandler(LOG_DIR / filename, encoding="utf-8")
    handler.setLevel(logging.INFO)
    handler.setFormatter(
        logging.Formatter(
            "%(asctime)s - %(levelname)s - %(name)s - %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )
    )
    loggers = [logging.getLogger(name) for name in logger_names]
    prev_levels = [lg.level for lg in loggers]
    for lg in loggers:
        lg.addHandler(handler)
        lg.setLevel(logging.INFO)
    try:
        yield
    finally:
        for lg, prev_level in zip(loggers, prev_levels):
            lg.removeHandler(handler)
            lg.setLevel(prev_level)
        handler.close()


@app.task(
    bind=True,
    name="computing.tree_in_grassland.local.tasks.generate_pan_india_tree_in_grassland_task",
)
def generate_pan_india_tree_in_grassland_task(
    self,
    start_year: int,
    end_year: int,
    output_path: str | None = None,
    mws_path: str | None = None,
    lulc_dir: str | None = None,
    lulc_version: str | None = None,
    aez_nos: list[int] | None = None,
    tile_size: int = DEFAULT_TILE_SIZE,
    workers: int = DEFAULT_WORKERS,
    overwrite: bool = True,
    checkpoint_path: str | None = None,
    resume: bool = True,
    validation_raster_path: str | None = None,
):
    """Run the local pan-India Tree in Grassland generator on the heavy worker."""
    _ = self
    kwargs = {
        "start_year": int(start_year),
        "end_year": int(end_year),
        "output_path": output_path,
        "aez_nos": aez_nos,
        "tile_size": int(tile_size),
        "workers": int(workers),
        "overwrite": bool(overwrite),
        "checkpoint_path": checkpoint_path,
        "resume": bool(resume),
        "validation_raster_path": validation_raster_path,
    }
    if mws_path is not None:
        kwargs["mws_path"] = mws_path
    if lulc_dir is not None:
        kwargs["lulc_dir"] = lulc_dir
    if lulc_version is not None:
        kwargs["lulc_version"] = lulc_version

    with _log_to_file(LOG_FILE, LOGGER):
        return generate_pan_india_tree_in_grassland(**kwargs)
