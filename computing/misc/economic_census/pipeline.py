"""2013 Economic Census non-farm livelihoods local pipeline entrypoints.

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
    derive_ec13_indicators,
    ec13_aggregation_rules,
    ec13_column_metadata,
)

CONFIG_PATH = Path(__file__).with_name("economic_census_pipeline.yaml")
ALGORITHM = "local-economic-census-2013-multilevel"
ALGORITHM_VERSION = "1.0"
DEFAULT_SQLITE = "data/base_resources/multilevel/economic_census.sqlite"
DEFAULT_WORKSPACE = "economic_census"

EC13_SPEC = MultilevelPipelineSpec(
    name="economic_census",
    algorithm=ALGORITHM,
    algorithm_version=ALGORITHM_VERSION,
    config_path=CONFIG_PATH,
    default_dataset_sqlite=DEFAULT_SQLITE,
    default_workspace=DEFAULT_WORKSPACE,
    weight_column=None,
    aggregation_rules_fn=ec13_aggregation_rules,
    derive_and_filter_fn=derive_ec13_indicators,
    column_meta_fn=ec13_column_metadata,
)


def run_economic_census_pipeline(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Run the multilevel 2013 Economic Census pipeline."""

    return run_multilevel_pipeline(EC13_SPEC, payload)


def run_economic_census_request(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Normalize any API or CLI request mapping and run the EC13 pipeline."""

    normalized = (
        dict(payload)
        if isinstance(payload.get("scope"), Mapping) and "publish" in payload
        else multilevel_api_request_payload(payload, overwrite=True)
    )
    return run_economic_census_pipeline(normalized)


@app.task(bind=True)
def generate_economic_census_layer_task(
    self,
    state: str | None = None,
    district: str | None = None,
    block: str | None = None,
    payload: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Generate 2013 Economic Census outputs as a Celery task."""

    if payload is None:
        payload = multilevel_api_request_payload(
            {"state": state, "district": district, "block": block},
            overwrite=True,
        )
    return run_economic_census_request(payload)


main = build_cli_main(
    EC13_SPEC,
    "Run the local multilevel 2013 Economic Census pipeline.",
)

if __name__ == "__main__":
    main()
