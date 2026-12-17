"""
Celery task: per-MWS yearly area (ha) of extreme-rainfall resistance /
resilience classes.

Input: pan-India GeoTIFF of the extreme rainfall class bands (exported from GEE
asset ``projects/corestack-trees/assets/hazards/rainfall_Rt_Re/rain_metrics_merged``),
path RAINFALL_RT_RE_RASTER_DIR. The work is done by the shared hazard runner.
"""

from computing.hazards.hazard_rt_re_vector_local import run_hazard_rt_re_vector_local
from nrm_app.celery import app


@app.task(bind=True)
def rainfall_rt_re_vector_local(
    self,
    state=None,
    district=None,
    block=None,
    start_year=None,
    end_year=None,
    asset_suffix=None,
    roi=None,
    gee_account_id=None,
    push_to_geoserver=True,
    sync_layer_metadata=True,
):
    # gee_account_id is accepted only to match the GEE task signature.
    _ = self, gee_account_id
    return run_hazard_rt_re_vector_local(
        hazard="rainfall",
        state=state,
        district=district,
        block=block,
        start_year=start_year,
        end_year=end_year,
        asset_suffix=asset_suffix,
        roi=roi,
        push_to_geoserver=push_to_geoserver,
        sync_layer_metadata=sync_layer_metadata,
    )
