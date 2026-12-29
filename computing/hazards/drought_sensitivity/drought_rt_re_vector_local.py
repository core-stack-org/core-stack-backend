"""
Celery task: per-MWS yearly area (ha) of drought resistance / resilience
classes.

Input: pan-India GeoTIFF of the drought class bands (exported from GEE asset
``projects/corestack-trees/assets/hazards/drought_Rt_Re/Drought_Metrics_merged``),
path DROUGHT_RT_RE_RASTER_DIR. The work is done by the shared hazard runner.
"""

from computing.hazards.hazard_rt_re_vector_local import run_hazard_rt_re_vector_local
from nrm_app.celery import app


@app.task(bind=True)
def drought_rt_re_vector_local(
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
        hazard="drought",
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
