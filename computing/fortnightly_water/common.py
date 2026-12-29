"""Combined fortnightly water pipeline entrypoint called from `computing/api.py`.

Runs Step 1 (`generate_fortnightly_water`: GEE -> GCS -> local `.tif` download) first, and once
the yearly rasters are downloaded locally, runs Step 2 (`vectorise_fortnightly_water`: aggregate
wet area onto local SWB waterbody polygons, save GPKG/DB metadata, and queue GeoServer sync).
"""

from nrm_app.celery import app

from .water import MODEL, generate_fortnightly_water
from .water_vector_local import vectorise_fortnightly_water


@app.task(bind=True)
def run_fortnightly_water_pipeline(
    self,
    state=None,
    district=None,
    block=None,
    roi=None,
    roi_path=None,
    bbox=None,
    boundary=None,
    asset_suffix=None,
    output_dir=None,
    start_year=None,
    end_year=None,
    start_date=None,
    end_date=None,
    start=None,
    end=None,
    layer="none",
    model=MODEL,
    weeks_only=False,
    built_up_rule=False,
    use_lulc_water_mask=False,
    lulc_mask_years=None,
    swb_vector_path=None,
    all_touched=False,
    app_type="MWS",
    gee_account_id=None,
    sync_to_db=True,
    sync_to_geoserver=True,
    overwrite=False,
    wait_for_export=True,
    **kwargs,
):
    """Run GEE raster generation + local download first, then vectorize onto local SWB polygons."""
    raster_result = generate_fortnightly_water(
        state=state,
        district=district,
        block=block,
        roi=roi,
        roi_path=roi_path,
        bbox=bbox,
        boundary=boundary,
        asset_suffix=asset_suffix,
        output_dir=output_dir,
        start_year=start_year,
        end_year=end_year,
        start_date=start_date,
        end_date=end_date,
        start=start,
        end=end,
        layer=layer,
        model=model,
        weeks_only=weeks_only,
        built_up_rule=built_up_rule,
        use_lulc_water_mask=use_lulc_water_mask,
        lulc_mask_years=lulc_mask_years,
        app_type=app_type,
        gee_account_id=gee_account_id,
        overwrite=overwrite,
        wait_for_export=wait_for_export,
    )

    if not wait_for_export:
        return raster_result

    is_tehsil_run = bool(state and district and block)
    if not is_tehsil_run and swb_vector_path is None:
        return raster_result

    return vectorise_fortnightly_water(
        state=state,
        district=district,
        block=block,
        start_year=start_year,
        end_year=end_year,
        start_date=start_date,
        end_date=end_date,
        start=start,
        end=end,
        layer=layer,
        weeks_only=weeks_only,
        use_lulc_water_mask=use_lulc_water_mask,
        swb_vector_path=swb_vector_path,
        raster_paths=raster_result,
        asset_suffix=asset_suffix,
        output_dir=output_dir,
        all_touched=all_touched,
        sync_to_db=sync_to_db,
        sync_to_geoserver=sync_to_geoserver,
        overwrite=overwrite,
    )
