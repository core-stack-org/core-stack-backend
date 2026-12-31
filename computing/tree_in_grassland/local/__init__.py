"""Local pan-India Tree in Grassland computation package (no GEE dependency)."""

from __future__ import annotations

from .context import (
    METRIC_COLUMNS,
    OUTPUT_COLUMNS,
    RADIUS_M,
    THRESHOLD,
    VALIDATION_BAND_NAMES,
    compute_padded_tree_context,
    compute_tree_context,
    mode_three,
    resolve_analysis_windows,
)

__all__ = [
    "METRIC_COLUMNS",
    "OUTPUT_COLUMNS",
    "RADIUS_M",
    "THRESHOLD",
    "VALIDATION_BAND_NAMES",
    "compute_padded_tree_context",
    "compute_tree_context",
    "default_output_path",
    "generate_pan_india_tree_in_grassland",
    "mode_three",
    "plan_pan_india_run",
    "read_pan_india_metadata",
    "resolve_analysis_windows",
    "resolve_indexed_vector_path",
]

_LAZY_PAN_INDIA_EXPORTS = {
    "default_output_path",
    "generate_pan_india_tree_in_grassland",
    "plan_pan_india_run",
    "read_pan_india_metadata",
    "resolve_indexed_vector_path",
}


def __getattr__(name: str):
    if name in _LAZY_PAN_INDIA_EXPORTS:
        from . import pan_india

        return getattr(pan_india, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
