"""MODIS VCF historical tree canopy cover local pipeline entrypoints.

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
    derive_vcf_indicators,
    vcf_aggregation_rules,
    vcf_column_metadata,
)

CONFIG_PATH = Path(__file__).with_name("vcf_forest_pipeline.yaml")
ALGORITHM = "local-vcf-forest-multilevel"
ALGORITHM_VERSION = "1.0"
DEFAULT_SQLITE = "data/base_resources/multilevel/vcf_forest.sqlite"
DEFAULT_WORKSPACE = "vcf_forest"

VCF_SPEC = MultilevelPipelineSpec(
    name="vcf_forest",
    algorithm=ALGORITHM,
    algorithm_version=ALGORITHM_VERSION,
    config_path=CONFIG_PATH,
    default_dataset_sqlite=DEFAULT_SQLITE,
    default_workspace=DEFAULT_WORKSPACE,
    weight_column="vcf_num_cells",
    aggregation_rules_fn=vcf_aggregation_rules,
    derive_and_filter_fn=derive_vcf_indicators,
    column_meta_fn=vcf_column_metadata,
)


def run_vcf_forest_pipeline(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Run the multilevel MODIS VCF tree canopy cover pipeline."""

    return run_multilevel_pipeline(VCF_SPEC, payload)


def run_vcf_forest_request(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Normalize any API or CLI request mapping and run the VCF pipeline."""

    normalized = (
        dict(payload)
        if isinstance(payload.get("scope"), Mapping) and "publish" in payload
        else multilevel_api_request_payload(payload, overwrite=True)
    )
    return run_vcf_forest_pipeline(normalized)


@app.task(bind=True)
def generate_vcf_forest_layer_task(
    self,
    state: str | None = None,
    district: str | None = None,
    block: str | None = None,
    payload: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Generate MODIS VCF tree cover outputs as a Celery task."""

    if payload is None:
        payload = multilevel_api_request_payload(
            {"state": state, "district": district, "block": block},
            overwrite=True,
        )
    return run_vcf_forest_request(payload)


main = build_cli_main(
    VCF_SPEC,
    "Run the local multilevel MODIS VCF tree canopy cover pipeline.",
)

if __name__ == "__main__":
    main()
