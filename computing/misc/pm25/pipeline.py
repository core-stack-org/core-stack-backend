"""Surface PM2.5 air pollution local pipeline entrypoints.

This module connects the PM2.5 indicator functions in ``indicators.py`` to the
shared multilevel runner in ``utilities.pipelines.tabular_runner``.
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
    derive_pm25_indicators,
    pm25_aggregation_rules,
    pm25_column_metadata,
)

CONFIG_PATH = Path(__file__).with_name("pm25_pipeline.yaml")
ALGORITHM = "local-pm25-multilevel"
ALGORITHM_VERSION = "1.0"
DEFAULT_SQLITE = "data/base_resources/multilevel/pm25.sqlite"
DEFAULT_WORKSPACE = "pm25"

PM25_SPEC = MultilevelPipelineSpec(
    name="pm25",
    algorithm=ALGORITHM,
    algorithm_version=ALGORITHM_VERSION,
    config_path=CONFIG_PATH,
    default_dataset_sqlite=DEFAULT_SQLITE,
    default_workspace=DEFAULT_WORKSPACE,
    weight_column="pm25_num_cells",
    aggregation_rules_fn=pm25_aggregation_rules,
    derive_and_filter_fn=derive_pm25_indicators,
    column_meta_fn=pm25_column_metadata,
)


def run_pm25_pipeline(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Run the multilevel PM2.5 pipeline for a normalized payload."""

    return run_multilevel_pipeline(PM25_SPEC, payload)


def run_pm25_request(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Normalize any API or CLI request mapping and run the PM2.5 pipeline."""

    normalized = (
        dict(payload)
        if isinstance(payload.get("scope"), Mapping) and "publish" in payload
        else multilevel_api_request_payload(payload, overwrite=True)
    )
    return run_pm25_pipeline(normalized)


@app.task(bind=True)
def generate_pm25_layer_task(
    self,
    state: str | None = None,
    district: str | None = None,
    block: str | None = None,
    payload: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Generate PM2.5 outputs as a Celery task for tehsil or multilevel scopes."""

    if payload is None:
        payload = multilevel_api_request_payload(
            {"state": state, "district": district, "block": block},
            overwrite=True,
        )
    return run_pm25_request(payload)


main = build_cli_main(PM25_SPEC, "Run the local multilevel PM2.5 pipeline.")

if __name__ == "__main__":
    main()
