import logging

from nrm_app.celery import app

from computing.STAC_specs.stac_collection import generate_stac_collection_task
from computing.bulk_layer_generation import run_pipeline
from computing.mws.et_download import et_download
from computing.mws.generate_hydrology_local import (
    generate_hydrology,
    generate_hydrology_base_layer,
)
from computing.mws.runoff_gpu import generate_runoff_gpu
from computing.lulc.v4.temporal_correction.tasks import (  # noqa: F401  (registers the tasks)
    lulc_temporal_correction_incremental,
    lulc_temporal_correction_six_year,
)
# Register local per-MWS hazard resistance/resilience time-series tasks on worker startup.
from computing.hazards.drought_sensitivity.drought_rt_re_vector_local import (  # noqa: F401
    drought_rt_re_vector_local,
)
from computing.hazards.forestfire_sensitivity.forest_fire_rt_re_vector_local import (  # noqa: F401
    forest_fire_rt_re_vector_local,
)
from computing.hazards.rainfall_sensitivity.rainfall_rt_re_vector_local import (  # noqa: F401
    rainfall_rt_re_vector_local,
)
from computing.hazards.high_wind_sensitivity.high_wind_rt_re_vector_local import (  # noqa: F401
    high_wind_rt_re_vector_local,
)
from computing.misc.ndvi_time_series import ndvi_timeseries  # noqa: F401
from computing.ndvi_timeseries.local import (  # noqa: F401
    generate_tehsil_ndvi_vectors_local_task,
)
from computing.zoi_layers.zoi_local import sync_zoi_ndvi_gee


logger = logging.getLogger(__name__)
GEOSERVER_QUEUE = "geoserver"


class GeoServerPublishError(Exception):
    pass


@app.task(
    bind=True,
    name="computing.tasks.publish_local_layer",
    autoretry_for=(GeoServerPublishError,),
    retry_backoff=True,
    retry_backoff_max=300,
    retry_jitter=True,
    max_retries=5,
    acks_late=True,
    reject_on_worker_lost=True,
)
def publish_local_layer(
    self,
    layer_type,
    path,
    layer_name,
    workspace,
    style_name=None,
    file_type="gpkg",
    layer_id=None,
    verify=False,
    gpkg_layers=None,
    store_name=None,
    extra_layer_ids=None,
    skip_stac=False,
):
    from computing.local_compute_helper import (
        push_local_raster_to_geoserver,
        push_local_vector_to_geoserver,
    )
    from computing.utils import update_layer_sync_status
    from utilities.pipelines.publish import publish_gpkg_layers

    if gpkg_layers:
        # gpkg pipelines (facilities, antyodaya, livestock): publish the gpkg
        # tables to one datastore and verify them through WFS.
        publish_gpkg_layers(
            f"{path}.{file_type}",
            workspace=workspace,
            store_name=store_name or layer_name,
            layers=gpkg_layers,
            overwrite=True,
        )
        response = {"status_code": 201}
    elif layer_type == "raster":
        response = push_local_raster_to_geoserver(
            file_path=path,
            layer_name=layer_name,
            workspace=workspace,
            style_name=style_name,
            verify=verify,
        )
    elif layer_type == "vector":
        response = push_local_vector_to_geoserver(
            path=path,
            layer_name=layer_name,
            workspace=workspace,
            file_type=file_type,
        )
    else:
        raise ValueError(f"Unsupported GeoServer layer type: {layer_type}")

    if response.get("status_code") not in (200, 201):
        raise GeoServerPublishError(
            f"Failed to publish {workspace}:{layer_name}: {response}"
        )

    for lid in [layer_id, *(extra_layer_ids or [])]:
        if not lid:
            continue
        update_kwargs = {"layer_id": lid, "sync_to_geoserver": True}
        if skip_stac:
            update_kwargs["skip_stac"] = True
        else:
            update_kwargs["is_stac_specs_generated"] = False
        if update_layer_sync_status(**update_kwargs) is None:
            raise GeoServerPublishError(
                f"Published {workspace}:{layer_name}, but metadata update failed"
            )

    logger.info(
        "Published %s layer %s:%s from task %s",
        layer_type,
        workspace,
        layer_name,
        self.request.id,
    )
    return response


@app.task(
    bind=True,
    name="computing.tasks.publish_gee_layer",
    autoretry_for=(GeoServerPublishError,),
    retry_backoff=True,
    retry_backoff_max=300,
    retry_jitter=True,
    max_retries=5,
    acks_late=True,
    reject_on_worker_lost=True,
)
def publish_gee_layer(
    self,
    layer_type,
    asset_id,
    layer_name,
    workspace,
    state,
    style_name=None,
    layer_id=None,
    gee_account_id=None,
    skip_stac=False,
):
    """
    Push a GEE-generated layer that was kept off GeoServer: a vector is re-read
    from its GEE asset, a raster is taken from the tif already in GCS.
    """
    import ee

    from computing.utils import sync_fc_to_geoserver, update_layer_sync_status
    from utilities.gee_utils import ee_initialize, sync_raster_gcs_to_geoserver

    try:
        if layer_type == "raster":
            response = sync_raster_gcs_to_geoserver(
                workspace, layer_name, layer_name, style_name=style_name
            )
        elif layer_type == "vector":
            ee_initialize(gee_account_id)
            response = sync_fc_to_geoserver(
                ee.FeatureCollection(asset_id),
                state,
                layer_name,
                workspace,
                style_name,
            )
        else:
            raise ValueError(f"Unsupported GeoServer layer type: {layer_type}")
    except ValueError:
        raise
    except Exception as exc:
        raise GeoServerPublishError(
            f"Failed to publish {workspace}:{layer_name}: {exc}"
        ) from exc

    if not response or (isinstance(response, dict) and response.get("skipped")):
        raise GeoServerPublishError(
            f"{workspace}:{layer_name} was not pushed: {response}"
        )
    if response == "No features in FeatureCollection":
        logger.warning("Nothing to publish for %s:%s: %s", workspace, layer_name, response)
        return response

    if layer_id:
        update_kwargs = {"layer_id": layer_id, "sync_to_geoserver": True}
        if skip_stac:
            update_kwargs["skip_stac"] = True
        else:
            update_kwargs["is_stac_specs_generated"] = False
        if update_layer_sync_status(**update_kwargs) is None:
            raise GeoServerPublishError(
                f"Published {workspace}:{layer_name}, but metadata update failed"
            )

    logger.info(
        "Published GEE %s layer %s:%s from task %s",
        layer_type,
        workspace,
        layer_name,
        self.request.id,
    )
    return response


@app.task(name="computing.tasks.sync_unsynced_local_layers")
def sync_unsynced_local_layers(state=None, district=None, block=None, layer_type=None):
    """
    Push locally generated layers that were kept off GeoServer, for tehsils that
    are active now. Safe to run repeatedly; a failure to read prod changes nothing.
    """
    from computing.pending_geoserver_sync import queue_unsynced_layers

    try:
        return queue_unsynced_layers(state, district, block, layer_type)
    except Exception:
        logger.exception("Could not fetch unsynced local layers; nothing synced")
        return {"error": "unsynced layers unavailable"}


@app.task(name="computing.tasks.bulk_generate_layer")
def bulk_generate_layer(
    pipeline,
    location,
    overwrite=True,
    compute="local",
    start_year=None,
    end_year=None,
    gee_account_id=None,
    sync_to_geoserver=False,
    skip_existing=False,
):
    from computing.bulk_layer_generation import layer_exists_locally
    from utilities.geoserver_sync_gate import geoserver_sync_context

    if skip_existing and compute == "local" and layer_exists_locally(pipeline, location):
        logger.info(
            "Skipping bulk pipeline %s for %s/%s/%s: layer already exists",
            pipeline,
            location["state"],
            location["district"],
            location["block"],
        )
        return {"skipped": "exists"}

    logger.info(
        "Running bulk pipeline %s for %s/%s/%s",
        pipeline,
        location["state"],
        location["district"],
        location["block"],
    )
    # Layers are only pushed when requested AND the tehsil is active; the rest
    # stay on local disk and are pushed once the tehsil is activated.
    with geoserver_sync_context(
        sync_to_geoserver,
        location["state"],
        location["district"],
        location["block"],
    ):
        return run_pipeline(
            pipeline,
            location,
            overwrite=overwrite,
            compute=compute,
            start_year=start_year,
            end_year=end_year,
            gee_account_id=gee_account_id,
        )


@app.task(name="computing.tasks.swap_tehsil_stac_to_geoserver")
def swap_tehsil_stac_to_geoserver_task(
    state,
    district,
    block,
    upload_to_s3=None,
    keep_local_alternate=True,
):
    """Swap local-serving STAC data URLs to GeoServer WCS/WFS URLs for a tehsil.

    Queued on ``GEOSERVER_QUEUE`` after ``publish_local_layer`` /
    ``publish_gee_layer`` tasks for an activated tehsil so the swap runs once
    layers are published, with zero GeoServer requests.
    """
    import os
    from django.conf import settings

    from computing.STAC_specs.stac_collection import (
        STACCollectionGenerator,
        STACConfig,
        sanitize_text,
    )

    if upload_to_s3 is None:
        upload_to_s3 = bool(getattr(settings, "STAC_UPLOAD_TO_S3", False))

    pan_india_cfg = STACConfig.for_local_pan_india()
    state_s, district_s, block_s = (
        sanitize_text(x.lower()) for x in (state, district, block)
    )
    pan_india_block_dir = os.path.join(
        pan_india_cfg.stac_files_dir,
        pan_india_cfg.tehsil_dirname,
        state_s,
        district_s,
        block_s,
    )
    cfg = pan_india_cfg if os.path.isdir(pan_india_block_dir) else STACConfig()
    generator = STACCollectionGenerator(config=cfg)
    result = generator.swap_tehsil_urls_to_geoserver(
        state,
        district,
        block,
        upload_to_s3=bool(upload_to_s3),
        keep_local_alternate=bool(keep_local_alternate),
        dry_run=False,
    )
    logger.info(
        "STAC URL swap for %s/%s/%s: swapped=%d already_geoserver=%d skipped=%d s3_synced=%s",
        state,
        district,
        block,
        len(result["swapped"]),
        result["already_geoserver"],
        len(result["skipped"]),
        result["s3_synced"],
    )
    return result


__all__ = ["bulk_generate_layer",
           "sync_unsynced_local_layers",
           "swap_tehsil_stac_to_geoserver_task",
           "generate_stac_collection_task",
           "et_download",
           "generate_hydrology",
           "generate_hydrology_base_layer",
           "generate_runoff_gpu",
           "publish_local_layer",
           "publish_gee_layer",
           "sync_zoi_ndvi_gee"]
