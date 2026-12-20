"""VIIRS annual night-time lights local pipeline entrypoints.

This module connects ``indicators.py`` to the shared multilevel runner in
``utilities.pipelines.tabular_runner``.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Mapping

from nrm_app.celery import app
from utilities.pipelines import (
    MultilevelPipelineSpec,
    build_cli_main,
    multilevel_api_request_payload,
    run_multilevel_pipeline,
)

from .indicators import (
    derive_viirs_indicators,
    viirs_aggregation_rules,
    viirs_column_metadata,
)

CONFIG_PATH = Path(__file__).with_name("viirs_nightlights_pipeline.yaml")
ALGORITHM = "local-viirs-nightlights-multilevel"
ALGORITHM_VERSION = "1.0"
DEFAULT_SQLITE = "data/base_resources/multilevel/viirs_nightlights.sqlite"
DEFAULT_WORKSPACE = "viirs_nightlights"

VIIRS_SPEC = MultilevelPipelineSpec(
    name="viirs_nightlights",
    algorithm=ALGORITHM,
    algorithm_version=ALGORITHM_VERSION,
    config_path=CONFIG_PATH,
    default_dataset_sqlite=DEFAULT_SQLITE,
    default_workspace=DEFAULT_WORKSPACE,
    weight_column="viirs_num_cells",
    aggregation_rules_fn=viirs_aggregation_rules,
    derive_and_filter_fn=derive_viirs_indicators,
    column_meta_fn=viirs_column_metadata,
)


def run_viirs_nightlights_pipeline(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Run the multilevel VIIRS night-time lights pipeline."""

    return run_multilevel_pipeline(VIIRS_SPEC, payload)


def run_viirs_nightlights_request(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Normalize any API or CLI request mapping and run the VIIRS pipeline."""

    normalized = (
        dict(payload)
        if isinstance(payload.get("scope"), Mapping) and "publish" in payload
        else multilevel_api_request_payload(payload, overwrite=True)
    )
    return run_viirs_nightlights_pipeline(normalized)


@app.task(bind=True)
def generate_viirs_nightlights_layer_task(
    self,
    state: str | None = None,
    district: str | None = None,
    block: str | None = None,
    payload: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Generate VIIRS night-time lights outputs as a Celery task."""

    if payload is None:
        payload = multilevel_api_request_payload(
            {"state": state, "district": district, "block": block},
            overwrite=True,
        )
    return run_viirs_nightlights_request(payload)


main = build_cli_main(
    VIIRS_SPEC,
    "Run the local multilevel VIIRS Night-Time Lights pipeline.",
)

if __name__ == "__main__":
    main()
