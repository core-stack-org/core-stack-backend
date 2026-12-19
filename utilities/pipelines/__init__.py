"""Shared helpers for fast local geospatial pipelines.

The modules in this package are intentionally small and dependency-light. They
support runtime pipelines that read only the requested administrative scope,
use SQLite indexes in local GeoPackages, and write standard output bundles for
API, GeoServer, metadata, and GIS handoff use.
"""

from .admin import AdminScope, CSAdminSource
from .data_paths import resolve_data_path, resolve_shrug_resource
from .multilevel import MultilevelScope, resolve_contextual_granularity
from .schema import StandardRequest, api_request_payload, load_config
from .tabular_runner import (
    ShrugPipelineSpec,
    build_cli_main,
    multilevel_api_request_payload,
    run_shrug_pipeline,
)

__all__ = [
    "AdminScope",
    "CSAdminSource",
    "MultilevelScope",
    "ShrugPipelineSpec",
    "StandardRequest",
    "api_request_payload",
    "build_cli_main",
    "load_config",
    "multilevel_api_request_payload",
    "resolve_contextual_granularity",
    "resolve_data_path",
    "resolve_shrug_resource",
    "run_shrug_pipeline",
]
