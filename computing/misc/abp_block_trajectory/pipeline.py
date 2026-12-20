"""Aspirational Blocks Programme (ABP) Quarterly Trajectory pipeline entrypoints."""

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
    TRAJECTORY_CATEGORY_CLUSTER_BASES,
    derive_abp_block_trajectory_indicators,
    trajectory_aggregation_rules,
    trajectory_column_metadata,
)

CONFIG_PATH = Path(__file__).with_name("abp_block_trajectory_pipeline.yaml")
ALGORITHM = "local-abp-block-trajectory-multilevel"
ALGORITHM_VERSION = "1.0"
DEFAULT_SQLITE = "data/base_resources/abp/abp_block_trajectory.sqlite"
DEFAULT_WORKSPACE = "abp_block_trajectory"

ABP_BLOCK_TRAJECTORY_SPEC = AbpPipelineSpec(
    name="abp_block_trajectory",
    algorithm=ALGORITHM,
    algorithm_version=ALGORITHM_VERSION,
    config_path=CONFIG_PATH,
    default_dataset_sqlite=DEFAULT_SQLITE,
    default_workspace=DEFAULT_WORKSPACE,
    entity_level="abp_block",
    aggregation_rules_fn=trajectory_aggregation_rules,
    derive_and_filter_fn=derive_abp_block_trajectory_indicators,
    column_meta_fn=trajectory_column_metadata,
    category_cluster_bases=TRAJECTORY_CATEGORY_CLUSTER_BASES,
)


def run_abp_block_trajectory_pipeline(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Run the multilevel ABP Quarterly Trajectory and Delta Rankings pipeline."""

    return run_abp_pipeline(ABP_BLOCK_TRAJECTORY_SPEC, payload)


def run_abp_block_trajectory_request(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Normalize any API or CLI request mapping and run the pipeline."""

    normalized = (
        dict(payload)
        if isinstance(payload.get("scope"), Mapping) and "publish" in payload
        else multilevel_api_request_payload(payload, overwrite=True)
    )
    return run_abp_block_trajectory_pipeline(normalized)


@app.task(bind=True)
def generate_abp_block_trajectory_layer_task(
    self,
    state: str | None = None,
    district: str | None = None,
    block: str | None = None,
    payload: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Generate ABP Quarterly Trajectory outputs as a Celery task."""

    if payload is None:
        payload = multilevel_api_request_payload(
            {"state": state, "district": district, "block": block},
            overwrite=True,
        )
    return run_abp_block_trajectory_request(payload)


main = build_abp_cli_main(
    ABP_BLOCK_TRAJECTORY_SPEC,
    "Run the local multilevel ABP Quarterly Trajectory and Delta Rankings pipeline.",
)

if __name__ == "__main__":
    main()
