"""Aspirational Blocks Programme (ABP) Block Scorecard pipeline entrypoints."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Mapping

from nrm_app.celery import app
from utilities.pipelines import (
    AbpPipelineSpec,
    build_abp_cli_main,
    multilevel_api_request_payload,
    run_abp_pipeline,
)

from .indicators import (
    SCORECARD_CATEGORY_CLUSTER_BASES,
    derive_abp_block_scorecard_indicators,
    scorecard_aggregation_rules,
    scorecard_column_metadata,
)

CONFIG_PATH = Path(__file__).with_name("abp_block_scorecard_pipeline.yaml")
ALGORITHM = "local-abp-block-scorecard-multilevel"
ALGORITHM_VERSION = "1.0"
DEFAULT_SQLITE = "data/base_resources/abp/abp_block_scorecard.sqlite"
DEFAULT_WORKSPACE = "abp_block_scorecard"

ABP_BLOCK_SCORECARD_SPEC = AbpPipelineSpec(
    name="abp_block_scorecard",
    algorithm=ALGORITHM,
    algorithm_version=ALGORITHM_VERSION,
    config_path=CONFIG_PATH,
    default_dataset_sqlite=DEFAULT_SQLITE,
    default_workspace=DEFAULT_WORKSPACE,
    entity_level="abp_block",
    aggregation_rules_fn=scorecard_aggregation_rules,
    derive_and_filter_fn=derive_abp_block_scorecard_indicators,
    column_meta_fn=scorecard_column_metadata,
    category_cluster_bases=SCORECARD_CATEGORY_CLUSTER_BASES,
)


def run_abp_block_scorecard_pipeline(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Run the multilevel ABP Block Scorecard and Cluster Typology pipeline."""

    return run_abp_pipeline(ABP_BLOCK_SCORECARD_SPEC, payload)


def run_abp_block_scorecard_request(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Normalize any API or CLI request mapping and run the pipeline."""

    normalized = (
        dict(payload)
        if isinstance(payload.get("scope"), Mapping) and "publish" in payload
        else multilevel_api_request_payload(payload, overwrite=True)
    )
    return run_abp_block_scorecard_pipeline(normalized)


@app.task(bind=True)
def generate_abp_block_scorecard_layer_task(
    self,
    state: str | None = None,
    district: str | None = None,
    block: str | None = None,
    payload: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Generate ABP Block Scorecard outputs as a Celery task."""

    if payload is None:
        payload = multilevel_api_request_payload(
            {"state": state, "district": district, "block": block},
            overwrite=True,
        )
    return run_abp_block_scorecard_request(payload)


main = build_abp_cli_main(
    ABP_BLOCK_SCORECARD_SPEC,
    "Run the local multilevel ABP Block Scorecard and Cluster Typology pipeline.",
)

if __name__ == "__main__":
    main()
