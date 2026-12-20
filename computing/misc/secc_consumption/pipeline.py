"""SECC 2012 consumption and poverty local pipeline entrypoints.

This module links ``indicators.py`` to the shared multilevel runner in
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
    derive_secc_indicators,
    secc_aggregation_rules,
    secc_column_metadata,
)

CONFIG_PATH = Path(__file__).with_name("secc_consumption_pipeline.yaml")
ALGORITHM = "local-secc-consumption-multilevel"
ALGORITHM_VERSION = "1.0"
DEFAULT_SQLITE = "data/base_resources/multilevel/secc_consumption.sqlite"
DEFAULT_WORKSPACE = "secc_consumption"

SECC_CONS_SPEC = MultilevelPipelineSpec(
    name="secc_consumption",
    algorithm=ALGORITHM,
    algorithm_version=ALGORITHM_VERSION,
    config_path=CONFIG_PATH,
    default_dataset_sqlite=DEFAULT_SQLITE,
    default_workspace=DEFAULT_WORKSPACE,
    weight_column="shrid_pc11_pca_tot_p",
    aggregation_rules_fn=secc_aggregation_rules,
    derive_and_filter_fn=derive_secc_indicators,
    column_meta_fn=secc_column_metadata,
)


def run_secc_consumption_pipeline(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Run the multilevel SECC consumption and poverty pipeline."""

    return run_multilevel_pipeline(SECC_CONS_SPEC, payload)


def run_secc_consumption_request(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Normalize any API or CLI request mapping and run the SECC pipeline."""

    normalized = (
        dict(payload)
        if isinstance(payload.get("scope"), Mapping) and "publish" in payload
        else multilevel_api_request_payload(payload, overwrite=True)
    )
    return run_secc_consumption_pipeline(normalized)


@app.task(bind=True)
def generate_secc_consumption_layer_task(
    self,
    state: str | None = None,
    district: str | None = None,
    block: str | None = None,
    payload: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Generate SECC consumption and poverty outputs as a Celery task."""

    if payload is None:
        payload = multilevel_api_request_payload(
            {"state": state, "district": district, "block": block},
            overwrite=True,
        )
    return run_secc_consumption_request(payload)


main = build_cli_main(
    SECC_CONS_SPEC,
    "Run the local multilevel SECC consumption and poverty pipeline.",
)

if __name__ == "__main__":
    main()
