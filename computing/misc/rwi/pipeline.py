"""Relative Wealth Index (RWI) and 2021 Population pipeline entrypoints.

This module links ``indicators.py`` to the shared multilevel runner in
``utilities.pipelines.tabular_runner``.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Mapping

from nrm_app.celery import app
from utilities.pipelines import (
    ShrugPipelineSpec,
    build_cli_main,
    multilevel_api_request_payload,
    run_shrug_pipeline,
)

from .indicators import (
    derive_rwi_indicators,
    rwi_aggregation_rules,
    rwi_column_metadata,
)

CONFIG_PATH = Path(__file__).with_name("rwi_pipeline.yaml")
ALGORITHM = "local-shrug-rwi-pop-multilevel"
ALGORITHM_VERSION = "1.0"
DEFAULT_SQLITE = "data/base_resources/shrug/shrug_rwi_pop.sqlite"
DEFAULT_WORKSPACE = "rwi"

RWI_SPEC = ShrugPipelineSpec(
    name="rwi",
    algorithm=ALGORITHM,
    algorithm_version=ALGORITHM_VERSION,
    config_path=CONFIG_PATH,
    default_dataset_sqlite=DEFAULT_SQLITE,
    default_workspace=DEFAULT_WORKSPACE,
    weight_column="rwi_num_cells",
    aggregation_rules_fn=rwi_aggregation_rules,
    derive_and_filter_fn=derive_rwi_indicators,
    column_meta_fn=rwi_column_metadata,
)


def run_rwi_pipeline(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Run the multilevel Relative Wealth Index and 2021 Population pipeline."""

    return run_shrug_pipeline(RWI_SPEC, payload)


def run_rwi_request(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Normalize any API or CLI request mapping and run the pipeline."""

    normalized = (
        dict(payload)
        if isinstance(payload.get("scope"), Mapping) and "publish" in payload
        else multilevel_api_request_payload(payload, overwrite=True)
    )
    return run_rwi_pipeline(normalized)


@app.task(bind=True)
def generate_rwi_layer_task(
    self,
    state: str | None = None,
    district: str | None = None,
    block: str | None = None,
    payload: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Generate Relative Wealth Index and 2021 Population outputs as a Celery task."""

    if payload is None:
        payload = multilevel_api_request_payload(
            {"state": state, "district": district, "block": block},
            overwrite=True,
        )
    return run_rwi_request(payload)


main = build_cli_main(
    RWI_SPEC,
    "Run the local multilevel SHRUG Relative Wealth Index and 2021 Population pipeline.",
)

if __name__ == "__main__":
    main()
