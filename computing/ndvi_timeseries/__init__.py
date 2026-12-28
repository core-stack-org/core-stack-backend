"""
Two-stage AEZ-wise continuous fortnightly NDVI pipeline (`gee` + `local`).

Uses PEP 562 lazy attribute loading (`__getattr__`) so importing
`computing.ndvi_timeseries.local` on an offline local-compute worker does not
import `ee` from `gee.py`.
"""

from computing.ndvi_timeseries.common import fortnight_dates, local_aez_raster_path

__all__ = [
    "fortnight_dates",
    "local_aez_raster_path",
    "get_padded_ndvi_timeseries",
    "quantize_ndvi_to_int16",
    "initialize_gee_and_drive",
    "export_aez_raster_to_drive",
    "generate_aez_ndvi_rasters_on_gee",
    "check_local_ndvi_inputs",
    "generate_tehsil_ndvi_vectors_local",
    "generate_tehsil_ndvi_vectors_local_task",
]


def __getattr__(name: str):
    if name in {"get_padded_ndvi_timeseries", "quantize_ndvi_to_int16"}:
        from computing.ndvi_timeseries import hls_interpolated_ndvi

        return getattr(hls_interpolated_ndvi, name)
    if name in {
        "initialize_gee_and_drive",
        "export_aez_raster_to_drive",
        "generate_aez_ndvi_rasters_on_gee",
    }:
        from computing.ndvi_timeseries import gee

        return getattr(gee, name)
    if name in {
        "check_local_ndvi_inputs",
        "generate_tehsil_ndvi_vectors_local",
        "generate_tehsil_ndvi_vectors_local_task",
    }:
        from computing.ndvi_timeseries import local

        return getattr(local, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
