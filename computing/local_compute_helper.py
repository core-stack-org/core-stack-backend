import logging
import re
import tempfile
import typing
from contextlib import ExitStack
from pathlib import Path
from urllib.parse import unquote

import geopandas as gpd
import numpy as np
import pandas as pd
import rasterio
from rasterio.mask import mask
from shapely.geometry import mapping
from utilities.constants import LulcClass
from utilities.gee_utils import valid_gee_text

from computing.utils import convert_to_zip
from utilities.geoserver_sync_gate import should_skip_sync, skip_and_record

logger = logging.getLogger(__name__)

from computing.config_loader import (
    AEZ_VECTOR_PATH,
    LOCAL_ADMIN_BOUNDARY_DIR,
    LULC_BASE_DIR,
    LULC_VERSION,
    PRECOMPUTED_TEHSIL_WATERSHED_DIR,
    PROJECT_ROOT,
    VILLAGE_BOUNDARIES_DIR,
    layer_dir,
)
from computing.base_layer_setup import (
    ensure_tehsil_watershed,
    tehsil_file_candidates,
    tehsil_mws_file_candidates,
)
from utilities.download_gpkg_from_geoserver import generate_gpkg

PRECOMPUTED_PANCHAYAT_DIR = VILLAGE_BOUNDARIES_DIR

PRECOMPUTED_ROI_EXTENSIONS = (".gpkg", ".geojson")
INDEXED_VECTOR_SUFFIXES = (".fgb", ".gpkg")
VALID_COMPUTE_TYPES = {"gee", "local"}
MIN_WATERSHED_AREA_HA = 400.0
LULC_CLASSES = np.arange(1, 14, dtype=np.int16)

TERRAIN_CLUSTER_CENTROIDS = np.array(
    [
        [0.36255426, 0.21039965, 0.12161905, 0.17393119, 0.13149585],
        [0.09171062, 0.84299211, 0.035222, 0.02172654, 0.00834873],
        [0.08497599, 0.01051893, 0.23763531, 0.37992855, 0.28694122],
        [0.22301813, 0.5611825, 0.08511123, 0.07314189, 0.05754624],
    ],
    dtype=np.float64,
)

PLAIN_CLASSES = {5}
VALLEY_CLASSES = {1, 2, 4, 9}
HILL_SLOPES_CLASSES = {8}
RIDGE_CLASSES = {3, 7, 10, 11}
SLOPY_CLASSES = {6}


class TerrainProperties(typing.TypedDict):
    plain_area: float
    valley_area: float
    hill_slopes_area: float
    ridge_area: float
    slopy_area: float
    terrainClusters: int


def dummy_terrain_props() -> TerrainProperties:
    return {
        "plain_area": 0.0,
        "valley_area": 0.0,
        "hill_slopes_area": 0.0,
        "ridge_area": 0.0,
        "slopy_area": 0.0,
        "terrainClusters": -1,
    }


def _slug(value, fallback):
    return valid_gee_text(str(value).strip().lower()) or fallback


def ensure_file_exists(path, label):
    path = Path(path)
    if not path.exists():
        raise FileNotFoundError(f"{label} not found: {path}")


def resolve_indexed_vector_path(path, suffixes=INDEXED_VECTOR_SUFFIXES):
    """Prefer a spatially indexed sibling (.fgb/.gpkg) of a vector file if present."""
    path = Path(path)
    for suffix in suffixes:
        candidate = path.with_suffix(suffix)
        if candidate.exists():
            return candidate
    return path


def validate_geometry(gdf):
    gdf = gdf[gdf.geometry.notna()].copy()
    if gdf.empty:
        return gdf
    invalid = ~gdf.is_valid
    if invalid.any():
        gdf.loc[invalid, "geometry"] = gdf.loc[invalid, "geometry"].buffer(0)
    return gdf[~gdf.geometry.is_empty].copy()


def read_validated_vector_file(path, empty_message):
    gdf = validate_geometry(gpd.read_file(path))
    if gdf.empty:
        raise ValueError(empty_message)
    return gdf


def clip_layer_to_micro_watersheds(watersheds_gdf, source_gdf):
    """
    Generic spatial join for point (or any geometry) datasets against watershed
    polygons. Equivalent to the GEE Join.saveFirst() with spatial intersection.
    It takes uid property from watersheds_gdf to the final gdf 

    """
    if source_gdf.empty:
        return source_gdf

    if watersheds_gdf.crs and source_gdf.crs and watersheds_gdf.crs != source_gdf.crs:
        source_gdf = source_gdf.to_crs(watersheds_gdf.crs)

    target_watersheds = watersheds_gdf[["uid", "geometry"]].copy()

    joined_gdf = gpd.sjoin(
        source_gdf,
        target_watersheds,
        how="inner",
        predicate="intersects",
    )

    joined_gdf = joined_gdf[~joined_gdf.index.duplicated(keep="first")]

    if "index_right" in joined_gdf.columns:
        joined_gdf = joined_gdf.drop(columns=["index_right"])

    return joined_gdf


def clip_vector_to_mws(watersheds_gdf, source_gdf):
    """
    Clips pan-India forest fringe data to the watershed boundaries
    """
    if source_gdf.empty:
        return gpd.GeoDataFrame(
            columns=source_gdf.columns,
            geometry="geometry",
            crs=source_gdf.crs,
        )

    # Match CRS before clipping
    if watersheds_gdf.crs != source_gdf.crs:
        watersheds_gdf = watersheds_gdf.to_crs(source_gdf.crs)

    matched_gdf = source_gdf[source_gdf["uid"].isin(watersheds_gdf["uid"])].copy()

    if matched_gdf.empty:
        return gpd.GeoDataFrame(
            columns=source_gdf.columns, geometry="geometry", crs=source_gdf.crs
        )

    # clip
    result_gdf = gpd.clip(matched_gdf, watersheds_gdf)

    return result_gdf


def resolve_precomputed_vector_file(
    state,
    district,
    block,
    precomputed_roi_dir=PRECOMPUTED_TEHSIL_WATERSHED_DIR,
    extensions=PRECOMPUTED_ROI_EXTENSIONS,
    missing_file_label="Precomputed vector file",
):
    roi_dir = Path(precomputed_roi_dir or PRECOMPUTED_TEHSIL_WATERSHED_DIR)
    expected_paths = tehsil_mws_file_candidates(
        roi_dir, state, district, block, extensions
    )
    for path in expected_paths:
        if path.exists():
            return path

    raise FileNotFoundError(
        f"{missing_file_label} not found. "
        f"state={state}, district={district}, block={block}. "
        f"Expected one of: {[str(path) for path in expected_paths]}"
    )


def resolve_precomputed_panchayat_vector_file(
    state,
    district,
    block,
    precomputed_roi_dir=PRECOMPUTED_PANCHAYAT_DIR,
    extensions=PRECOMPUTED_ROI_EXTENSIONS,
    missing_file_label="Precomputed vector file",
):
    roi_dir = Path(precomputed_roi_dir or PRECOMPUTED_PANCHAYAT_DIR)
    state_slug = _slug(state, "unknown_state")
    district_slug = _slug(district, "unknown_district")
    block_slug = _slug(block, "unknown_tehsil")

    expected_paths = [
        roi_dir / state_slug / district_slug / f"{block_slug}{ext}"
        for ext in extensions
    ]
    for path in expected_paths:
        if path.exists():
            return path

    raise FileNotFoundError(
        f"{missing_file_label} not found. "
        f"state={state}, district={district}, block={block}. "
        f"Expected one of: {[str(path) for path in expected_paths]}"
    )


def load_precomputed_watersheds(
    state,
    district,
    block,
    precomputed_roi_dir=PRECOMPUTED_TEHSIL_WATERSHED_DIR,
):
    try:
        watershed_path = resolve_precomputed_vector_file(
            state=state,
            district=district,
            block=block,
            precomputed_roi_dir=precomputed_roi_dir,
            missing_file_label="Precomputed watershed boundary file",
        )

    except FileNotFoundError:
        print(f"Precomputed watershed not found for {state}/{district}/{block}")
        ensure_tehsil_watershed(
            state=state,
            district=district,
            tehsil=block,
        )
        watershed_path = resolve_precomputed_vector_file(
            state=state,
            district=district,
            block=block,
            precomputed_roi_dir=precomputed_roi_dir,
            missing_file_label="Generated watershed boundary file not found",
        )

    watersheds_gdf = read_validated_vector_file(
        watershed_path,
        f"Precomputed watershed file has no valid geometries: {watershed_path}",
    )
    print(f"Loaded watershed boundaries: {watershed_path}")
    return watersheds_gdf, str(watershed_path)


def load_precomputed_panchayat(
    state,
    district,
    block,
    precomputed_roi_dir=PRECOMPUTED_PANCHAYAT_DIR,
):
    try:
        panchayat_path = resolve_precomputed_panchayat_vector_file(
            state=state,
            district=district,
            block=block,
            precomputed_roi_dir=precomputed_roi_dir,
            missing_file_label="Precomputed panchayat boundary file",
        )

    except FileNotFoundError:
        print(f"Precomputed panchayat not found for {state}/{district}/{block}")
        generate_gpkg(
            state=state,
            district=district,
            block=block,
            workspace="panchayat_boundaries",
        )

        panchayat_path = resolve_precomputed_panchayat_vector_file(
            state=state,
            district=district,
            block=block,
            precomputed_roi_dir=precomputed_roi_dir,
            missing_file_label="Generated panchayat boundary file not found",
        )

    panchayat_gdf = read_validated_vector_file(
        panchayat_path,
        f"Precomputed panchayat file has no valid geometries: {panchayat_path}",
    )

    print(f"Loaded panchayat boundaries: {panchayat_path}")
    return panchayat_gdf, str(panchayat_path)


def load_precomputed_roi(
    state,
    district,
    block,
    precomputed_roi_dir=PRECOMPUTED_TEHSIL_WATERSHED_DIR,
):
    try:
        roi_path = resolve_precomputed_vector_file(
            state=state,
            district=district,
            block=block,
            precomputed_roi_dir=precomputed_roi_dir,
            missing_file_label="Precomputed tehsil watershed file",
        )
    except FileNotFoundError:
        print(
            f"Precomputed ROI not found for {state}/{district}/{block}. Downloading..."
        )
        ensure_tehsil_watershed(
            state=state,
            district=district,
            tehsil=block,
        )
        roi_path = resolve_precomputed_vector_file(
            state=state,
            district=district,
            block=block,
            precomputed_roi_dir=precomputed_roi_dir,
            missing_file_label="Generated tehsil watershed file",
        )

    roi_gdf = read_validated_vector_file(
        roi_path,
        f"Precomputed ROI file has no valid geometries: {roi_path}",
    )
    print(f"Loaded precomputed ROI file: {roi_path}")
    return roi_gdf


def get_roi(
    asset_suffix,
    block,
    district,
    roi,
    state,
    precomputed_roi_dir=PRECOMPUTED_TEHSIL_WATERSHED_DIR,
):
    """
    Resolves the ROI GeoDataFrame and asset suffix for a local pipeline.

    If state, district and block are given, the precomputed tehsil ROI is
    used (asset_suffix is derived as `<district>_<block>`). Otherwise both
    `roi` (vector file path) and `asset_suffix` are required.
    """
    if state and district and block:
        asset_suffix = (
            f"{valid_gee_text(str(district).lower())}_"
            f"{valid_gee_text(str(block).lower())}"
        )
        roi_gdf = load_precomputed_roi(
            state=state,
            district=district,
            block=block,
            precomputed_roi_dir=precomputed_roi_dir,
        )
    else:
        if not roi or not asset_suffix:
            raise ValueError(
                "For non state/district/block runs, both `roi` and `asset_suffix` are required."
            )

        roi_gdf = read_validated_vector_file(
            roi,
            f"ROI file has no valid geometries: {roi}",
        )
    roi_gdf = validate_geometry(roi_gdf)
    return asset_suffix, roi_gdf


def _build_output_dir(
    output_base_dir,
    state=None,
    district=None,
    block=None,
    custom_subdir="custom",
    block_fallback="unknown_tehsil",
):
    output_base_dir = Path(output_base_dir)
    if state and district and block:
        output_dir = layer_dir(
            output_base_dir,
            _slug(state, "unknown_state"),
            _slug(district, "unknown_district"),
            _slug(block, block_fallback),
        )
    else:
        output_dir = output_base_dir / custom_subdir
    output_dir.mkdir(parents=True, exist_ok=True)
    return output_dir


def build_output_vector_path(
    layer_name,
    state,
    district,
    block,
    output_base_dir,
    custom_subdir="custom",
    block_fallback="unknown_block",
):
    output_dir = _build_output_dir(
        output_base_dir=output_base_dir,
        state=state,
        district=district,
        block=block,
        custom_subdir=custom_subdir,
        block_fallback=block_fallback,
    )
    return output_dir / f"{layer_name}.gpkg"


def build_output_raster_path(
    layer_name,
    output_base_dir,
    state=None,
    district=None,
    block=None,
    custom_subdir="custom",
    block_fallback="unknown_tehsil",
):
    output_dir = _build_output_dir(
        output_base_dir=output_base_dir,
        state=state,
        district=district,
        block=block,
        custom_subdir=custom_subdir,
        block_fallback=block_fallback,
    )
    return output_dir / f"{layer_name}.tif"


def write_vector_output(gdf, output_path, layer_name):
    gdf.to_file(output_path, driver="GPKG", layer=layer_name)
    return str(output_path)


def clip_raster_with_roi(roi_gdf, raster_path, output_path, raster_label="Raster"):
    ensure_file_exists(raster_path, raster_label)

    with rasterio.open(raster_path) as src:
        clip_gdf = roi_gdf
        if src.crs and clip_gdf.crs and clip_gdf.crs != src.crs:
            clip_gdf = clip_gdf.to_crs(src.crs)

        clip_gdf = validate_geometry(clip_gdf)
        shapes = [
            mapping(geom)
            for geom in clip_gdf.geometry
            if geom is not None and not geom.is_empty
        ]
        if not shapes:
            raise ValueError("No valid ROI geometry available for raster clipping.")

        clipped_data, clipped_transform = mask(src, shapes=shapes, crop=True)
        clipped_meta = src.meta.copy()
        clipped_meta.update(
            {
                "driver": "GTiff",
                "height": clipped_data.shape[1],
                "width": clipped_data.shape[2],
                "transform": clipped_transform,
                "compress": "lzw",
            }
        )

    with rasterio.open(output_path, "w", **clipped_meta) as dst:
        dst.write(clipped_data)

    return str(output_path)


RASTER_DECLARED_SRS = "EPSG:4326"
VECTOR_DECLARED_SRS = "EPSG:4326"


def _extract_owning_coveragestore(geo, workspace, layer_name):
    """Return the coveragestore name currently owning ``workspace:layer_name``, if any."""
    try:
        layer_data = geo.get_layer(layer_name=layer_name, workspace=workspace)
    except Exception:
        return None
    if not isinstance(layer_data, dict):
        return None
    href = ((layer_data.get("layer") or {}).get("resource") or {}).get("href") or ""
    match = re.search(r"/coveragestores/([^/]+)/coverages/", href)
    return unquote(match.group(1)) if match else None


def _push_raster_to_geoserver_instance(
    geo,
    file_path,
    layer_name,
    workspace,
    style_name,
    verify=False,
):
    geo.ensure_workspace(workspace)

    def _upload():
        return geo.create_coveragestore(
            path=file_path,
            workspace=workspace,
            layer_name=layer_name,
        )

    def _reset_store(check_owning_store=True):
        stores_to_delete = [layer_name]
        owning_store = (
            _extract_owning_coveragestore(geo, workspace, layer_name)
            if check_owning_store
            else None
        )
        if owning_store and owning_store != layer_name:
            logger.warning(
                "Layer %s:%s is currently owned by legacy coveragestore '%s'; deleting it before retry.",
                workspace,
                layer_name,
                owning_store,
            )
            stores_to_delete.insert(0, owning_store)
        for store_name in stores_to_delete:
            try:
                geo.delete_raster_store(workspace=workspace, store=store_name)
            except Exception as delete_exc:
                logger.warning(
                    "Failed to delete coveragestore %s:%s: %s",
                    workspace,
                    store_name,
                    delete_exc,
                )

    try:
        upload_response = _upload()
    except Exception as exc:
        if getattr(exc, "status", None) != 500 and "Status : 500" not in str(exc):
            raise
        logger.warning(
            "GeoServer returned 500 uploading %s:%s; deleting existing coveragestore and retrying once.",
            workspace,
            layer_name,
        )
        _reset_store()
        upload_response = _upload()

    status_code = upload_response.get("status_code")
    layer_exists = None
    if status_code in (200, 201):
        # An orphaned coveragestore (store exists, layer missing) returns HTTP 200
        # on PUT without registering the layer, which then causes publish_style
        # to throw HTTP 500 NPE. Reset the store and re-upload once to self-heal.
        layer_exists = _verify_raster_layer(geo, workspace, layer_name)
        if not layer_exists:
            logger.warning(
                "Raster %s:%s uploaded (HTTP %s) without a registered layer; "
                "deleting orphaned coveragestore and retrying once.",
                workspace,
                layer_name,
                status_code,
            )
            _reset_store(check_owning_store=False)
            upload_response = _upload()
            status_code = upload_response.get("status_code")
            if status_code in (200, 201):
                layer_exists = _verify_raster_layer(geo, workspace, layer_name)

    configure_response = None
    style_response = None
    if status_code in (200, 201) and layer_exists:
        try:
            configure_response = geo.configure_coverage(
                workspace=workspace,
                store=layer_name,
                coverage=layer_name,
                srs=RASTER_DECLARED_SRS,
                projection_policy="REPROJECT_TO_DECLARED",
                enabled=True,
            )
        except Exception as e:
            logger.warning(
                "Failed to force SRS on coverage %s:%s: %s",
                workspace,
                layer_name,
                e,
            )
        if style_name and _style_exists(geo, style_name, workspace):
            style_response = geo.publish_style(
                layer_name=layer_name,
                style_name=style_name,
                workspace=workspace,
            )
        elif style_name:
            # Pointing a layer at a style that is not on the server leaves a
            # dangling reference and GeoServer then 500s on the layer.
            logger.warning(
                "Style '%s' not found for workspace %s; not applying it to %s.",
                style_name,
                workspace,
                layer_name,
            )
    elif status_code in (200, 201) and not layer_exists:
        logger.error(
            "Raster %s:%s uploaded but no layer is registered on GeoServer; cleaning up coveragestore.",
            workspace,
            layer_name,
        )
        _reset_store(check_owning_store=False)
        status_code = 500

    return {
        "status_code": status_code,
        "upload_response": upload_response,
        "configure_response": configure_response,
        "style_response": style_response,
        "layer_exists": layer_exists,
    }


def _style_exists(geo, style_name, workspace):
    """True iff the style exists in the workspace or globally on the server."""
    for ws in (workspace, None):
        try:
            geo.get_style(style_name, workspace=ws)
            return True
        except Exception:
            continue
    return False


def _verify_raster_layer(geo, workspace, layer_name):
    """Return True iff a layer (not just the store) is registered on the server."""
    from utilities.geoserver_utils import GeoserverException

    try:
        geo.get_layer(layer_name=layer_name, workspace=workspace)
        return True
    except GeoserverException:
        return False
    except Exception:
        return False


def _push_vector_to_geoserver_instance(
    geo,
    zip_path,
    layer_name,
    workspace,
    file_type="gpkg",
):
    geo.ensure_workspace(workspace)
    try:
        geo.delete_vector_store(workspace=workspace, store=layer_name)
    except Exception:
        pass

    response = geo.create_shp_datastore(
        path=zip_path,
        store_name=layer_name,
        workspace=workspace,
        file_extension=file_type,
    )
    try:
        geo.configure_featuretype(
            workspace=workspace,
            store=layer_name,
            featuretype=layer_name,
            srs=VECTOR_DECLARED_SRS,
            projection_policy="FORCE_DECLARED",
        )
    except Exception as e:
        logger.warning(
            "Failed to force SRS on featuretype %s:%s: %s",
            workspace,
            layer_name,
            e,
        )
    return response


def _geoserver_targets():
    from django.conf import settings
    from utilities.geoserver_utils import Geoserver

    # PROD_GEOSERVER_* is the only GeoServer we publish to. The default
    # GEOSERVER_URL instance is only a fallback when prod is not configured.
    prod_url = getattr(settings, "PROD_GEOSERVER_URL", "")
    if prod_url:
        yield (
            "prod",
            Geoserver(
                service_url=prod_url,
                username=settings.PROD_GEOSERVER_USERNAME,
                password=settings.PROD_GEOSERVER_PASSWORD,
            ),
        )
    else:
        yield "local", Geoserver()


def _push_to_geoserver_targets(publish, layer_name, layer_type):
    responses = {"local": None, "prod": None}
    statuses = {"local": None, "prod": None}

    for target, geo in _geoserver_targets():
        try:
            response = publish(geo)
            ok = isinstance(response, dict) and response.get("status_code") in (
                200,
                201,
                202,
            )
        except Exception as e:
            response = {"error": str(e)}
            ok = False
            logger.error(
                "Failed to push %s %s to %s GeoServer: %s",
                layer_type,
                layer_name,
                target,
                e,
            )
        else:
            logger.info(
                "Pushed %s %s to %s GeoServer (ok=%s).",
                layer_type,
                layer_name,
                target,
                ok,
            )

        responses[target] = response
        statuses[target] = ok

    overall_ok = all(ok for ok in statuses.values() if ok is not None)
    failure_status = None
    for target in ("local", "prod"):
        response = responses[target]
        if statuses[target] is False and isinstance(response, dict):
            failure_status = response.get("status_code")
            if failure_status is not None:
                break

    return {
        "status_code": 201 if overall_ok else (failure_status or 500),
        "local_ok": statuses["local"],
        "prod_ok": statuses["prod"],
        "local_response": responses["local"],
        "prod_response": responses["prod"],
    }


def push_local_vector_to_geoserver(path, layer_name, workspace, file_type="gpkg"):
    skipped = skip_and_record(
        "vector",
        path,
        layer_name,
        workspace,
        file_type=file_type,
    )
    if skipped:
        return skipped

    zip_path = convert_to_zip(path, file_type)
    return _push_to_geoserver_targets(
        lambda geo: _push_vector_to_geoserver_instance(
            geo,
            zip_path,
            layer_name,
            workspace,
            file_type,
        ),
        layer_name,
        "vector",
    )


def _resolve_local_admin_boundary_file(state, district, block):
    # e.g. pune/mulshi_paud/pune_mulshi-paud.geojson
    candidates = tehsil_file_candidates(
        LOCAL_ADMIN_BOUNDARY_DIR,
        state,
        district,
        block,
        lambda d, t: f"{d}_{t}",
        (".geojson",),
    )
    for path in candidates:
        if path.exists():
            return path
    raise FileNotFoundError(
        f"Admin boundary file not found for {state}/{district}/{block}. "
        f"Expected one of: {[str(p) for p in candidates]}"
    )


def _layer_exists_on_all_targets(workspace, layer_name):
    return all(
        _verify_raster_layer(geo, workspace, layer_name)
        for _, geo in _geoserver_targets()
    )


def _push_boundary_to_geoserver(source_path, workspace, layer_name, overwrite):
    if not overwrite and _layer_exists_on_all_targets(workspace, layer_name):
        logger.info("%s:%s already on GeoServer; skipping.", workspace, layer_name)
        return None

    gdf = read_validated_vector_file(
        source_path, f"Boundary file has no valid geometries: {source_path}"
    )
    gdf = gdf.set_crs("EPSG:4326") if gdf.crs is None else gdf.to_crs("EPSG:4326")

    with tempfile.TemporaryDirectory() as tmp_dir:
        gpkg_base = str(Path(tmp_dir) / layer_name)
        gdf.to_file(gpkg_base + ".gpkg", driver="GPKG", layer=layer_name)
        response = push_local_vector_to_geoserver(
            gpkg_base, layer_name, workspace, "gpkg"
        )
    if response.get("status_code") not in (200, 201, 202):
        raise RuntimeError(
            f"Failed to push {workspace}:{layer_name} to GeoServer: {response}"
        )
    return response


def sync_tehsil_boundaries_to_geoserver(state, district, block, overwrite=False):
    """
    Publishes the locally provisioned admin boundary
    (panchayat_boundaries:{district}_{block}) and MWS boundary
    (mws:mws_{district}_{block}) of a tehsil to GeoServer. Layers already on
    GeoServer are skipped unless overwrite is true.
    """
    if should_skip_sync():
        logger.info(
            "Boundary sync to GeoServer skipped for %s/%s/%s (gate closed)",
            state,
            district,
            block,
        )
        return {"skipped": True, "admin_boundary": None, "mws": None}

    district_slug = _slug(district, "unknown_district")
    block_slug = _slug(block, "unknown_tehsil")

    admin_path = _resolve_local_admin_boundary_file(state, district, block)
    mws_path = resolve_precomputed_vector_file(
        state=state,
        district=district,
        block=block,
        missing_file_label="Precomputed tehsil MWS file",
    )
    return {
        "admin_boundary": _push_boundary_to_geoserver(
            admin_path,
            "panchayat_boundaries",
            f"{district_slug}_{block_slug}",
            overwrite,
        ),
        "mws": _push_boundary_to_geoserver(
            mws_path,
            "mws",
            f"mws_{district_slug}_{block_slug}",
            overwrite,
        ),
    }


class TehsilBoundaryError(Exception):
    """Raised when a tehsil's local boundaries are missing or fail to sync."""

    def __init__(self, stage, message):
        super().__init__(message)
        self.stage = stage  # "boundary_check" or "boundary_sync"


def prepare_local_tehsil_boundaries(state, district, block, overwrite=False):
    """
    First step of every local layer run for a tehsil: checks that the local
    admin boundary and MWS boundary both exist, then publishes them to
    GeoServer (panchayat_boundaries:{district}_{block}, mws:mws_{district}_{block}).
    Raises TehsilBoundaryError naming the failing stage, so callers can stop
    before any layer computation starts.
    """
    location = f"{state}/{district}/{block}"
    missing = []
    for resolve in (
        lambda: _resolve_local_admin_boundary_file(state, district, block),
        lambda: ensure_tehsil_watershed(state, district, block),
    ):
        try:
            resolve()
        except FileNotFoundError as exc:
            missing.append(str(exc))
    if missing:
        raise TehsilBoundaryError(
            "boundary_check",
            f"Local boundaries missing for {location}: " + " | ".join(missing),
        )

    if should_skip_sync():
        # Inactive tehsil (or sync not requested): keep the boundaries local.
        # They are pushed with the tehsil's layers once it is active.
        logger.info("Boundary sync to GeoServer skipped for %s", location)
        return {"skipped": True}

    try:
        result = sync_tehsil_boundaries_to_geoserver(
            state, district, block, overwrite=overwrite
        )
    except Exception as exc:
        raise TehsilBoundaryError(
            "boundary_sync",
            f"Boundary sync to GeoServer failed for {location}: {exc}",
        ) from exc
    logger.info("Local boundaries ready and synced for %s", location)
    return result


def push_local_raster_to_geoserver(
    file_path,
    layer_name,
    workspace,
    style_name=None,
    verify=False,
):
    skipped = skip_and_record(
        "raster",
        file_path,
        layer_name,
        workspace,
        style_name=style_name,
    )
    if skipped:
        return skipped

    return _push_to_geoserver_targets(
        lambda geo: _push_raster_to_geoserver_instance(
            geo,
            file_path,
            layer_name,
            workspace,
            style_name,
            verify,
        ),
        layer_name,
        "raster",
    )


def queue_local_layer_for_geoserver(
    layer_type,
    path,
    layer_name,
    workspace,
    style_name=None,
    file_type="gpkg",
    layer_id=None,
    verify=False,
):
    from computing.tasks import GEOSERVER_QUEUE, publish_local_layer

    skipped = skip_and_record(
        layer_type,
        path,
        layer_name,
        workspace,
        style_name,
        file_type,
        status_code=202,
    )
    if skipped:
        return skipped

    result = publish_local_layer.apply_async(
        kwargs={
            "layer_type": layer_type,
            "path": str(path),
            "layer_name": layer_name,
            "workspace": workspace,
            "style_name": style_name,
            "file_type": file_type,
            "layer_id": layer_id,
            "verify": verify,
        },
        queue=GEOSERVER_QUEUE,
    )
    return {
        "status_code": 202,
        "queued": True,
        "task_id": result.id,
    }


def queue_local_raster_for_geoserver(
    file_path,
    layer_name,
    workspace,
    style_name=None,
    layer_id=None,
    verify=False,
):
    return queue_local_layer_for_geoserver(
        layer_type="raster",
        path=file_path,
        layer_name=layer_name,
        workspace=workspace,
        style_name=style_name,
        layer_id=layer_id,
        verify=verify,
    )


def queue_local_vector_for_geoserver(
    path,
    layer_name,
    workspace,
    file_type="gpkg",
    layer_id=None,
):
    return queue_local_layer_for_geoserver(
        layer_type="vector",
        path=path,
        layer_name=layer_name,
        workspace=workspace,
        file_type=file_type,
        layer_id=layer_id,
    )


def compute_pixel_area_grid(transform, height, width, crs):
    if crs is None:
        raise ValueError("Raster CRS is missing; cannot compute pixel areas.")

    if getattr(crs, "is_geographic", False):
        lon_width_radians = np.deg2rad(abs(transform.a))
        row_indices = np.arange(height, dtype=np.float64)
        lat_top = transform.f + (row_indices * transform.e)
        lat_bottom = lat_top + transform.e
        earth_radius_m = 6378137.0
        row_areas = (
            (earth_radius_m**2)
            * lon_width_radians
            * np.abs(np.sin(np.deg2rad(lat_top)) - np.sin(np.deg2rad(lat_bottom)))
        )
        return np.broadcast_to(row_areas[:, None], (height, width))

    pixel_area = abs(transform.a * transform.e)
    return np.full((height, width), pixel_area, dtype=np.float64)


def compute_categorical_raster_areas_for_watersheds(
    watersheds_gdf,
    raster_path,
    class_definitions,
):
    ensure_file_exists(raster_path, "Categorical raster")

    with rasterio.open(raster_path) as src:
        working_gdf = watersheds_gdf.copy()
        if working_gdf.crs is None:
            raise ValueError(
                "Watershed CRS is missing; cannot align with categorical raster."
            )
        if src.crs and working_gdf.crs != src.crs:
            working_gdf = working_gdf.to_crs(src.crs)

        nodata = src.nodata
        computed_rows = []
        empty_result = {
            class_definition["label"]: 0.0 for class_definition in class_definitions
        }

        total = len(working_gdf)
        for index, row in enumerate(working_gdf.itertuples(index=False), start=1):
            geom = row.geometry
            if geom is None or geom.is_empty:
                computed_rows.append(empty_result.copy())
                continue

            try:
                clipped, clipped_transform = mask(
                    src,
                    [mapping(geom)],
                    crop=True,
                    filled=False,
                )
            except ValueError:
                computed_rows.append(empty_result.copy())
                continue

            data = clipped[0]
            if data.size == 0:
                computed_rows.append(empty_result.copy())
                continue

            raw_values = np.asarray(data, dtype=np.float64)
            finite_mask = np.isfinite(raw_values)
            values = np.where(finite_mask, raw_values, 0)
            values = np.rint(values).astype(np.int16, copy=False)
            valid_mask = (~np.ma.getmaskarray(data)) & finite_mask
            if nodata is not None and not np.isnan(nodata):
                valid_mask &= values != int(round(nodata))

            pixel_area_ha = (
                compute_pixel_area_grid(
                    transform=clipped_transform,
                    height=values.shape[0],
                    width=values.shape[1],
                    crs=src.crs,
                )
                * 0.0001
            )

            row_result = {}
            for class_definition in class_definitions:
                raw_values = class_definition.get(
                    "values", class_definition.get("value")
                )
                if isinstance(raw_values, (list, tuple, set, np.ndarray)):
                    class_values = list(raw_values)
                else:
                    class_values = [raw_values]
                class_mask = valid_mask & np.isin(values, class_values)
                row_result[class_definition["label"]] = float(
                    pixel_area_ha[class_mask].sum()
                )

            computed_rows.append(row_result)

            if index % 200 == 0 or index == total:
                print(
                    f"Computed categorical raster areas for {index}/{total} watersheds"
                )

    result = watersheds_gdf.copy()
    computed_df = pd.DataFrame(computed_rows)
    for column in computed_df.columns:
        result[column] = computed_df[column].values
    return result


def compute_categorical_raster_percentages_for_watersheds(
    watersheds_gdf,
    raster_path,
    class_definitions,
):
    from rasterio.features import geometry_mask

    ensure_file_exists(raster_path, "Categorical raster")

    with rasterio.open(raster_path) as src:
        working_gdf = watersheds_gdf.copy()
        if working_gdf.crs is None:
            raise ValueError(
                "Watershed CRS is missing; cannot align with categorical raster."
            )
        if src.crs and working_gdf.crs != src.crs:
            working_gdf = working_gdf.to_crs(src.crs)

        nodata = src.nodata
        computed_rows = []
        class_labels = [class_definition["label"] for class_definition in class_definitions]
        empty_result = {label: 0.0 for label in class_labels}

        total = len(working_gdf)
        for index, row in enumerate(working_gdf.itertuples(index=False), start=1):
            geom = row.geometry
            if geom is None or geom.is_empty:
                computed_rows.append(empty_result.copy())
                continue

            geom_mapping = mapping(geom)
            try:
                clipped, clipped_transform = mask(
                    src,
                    [geom_mapping],
                    crop=True,
                    filled=False,
                )
            except ValueError:
                computed_rows.append(empty_result.copy())
                continue

            data = clipped[0]
            if data.size == 0:
                computed_rows.append(empty_result.copy())
                continue

            inside_polygon_mask = geometry_mask(
                [geom_mapping],
                out_shape=data.shape,
                transform=clipped_transform,
                invert=True,
            )
            pixel_area = compute_pixel_area_grid(
                transform=clipped_transform,
                height=data.shape[0],
                width=data.shape[1],
                crs=src.crs,
            )
            total_area = float(pixel_area[inside_polygon_mask].sum())
            if total_area <= 0.0:
                computed_rows.append(empty_result.copy())
                continue

            raw_values = np.asarray(data, dtype=np.float64)
            finite_mask = np.isfinite(raw_values)
            values = np.where(finite_mask, raw_values, 0)
            values = np.rint(values).astype(np.int16, copy=False)
            valid_mask = inside_polygon_mask & (~np.ma.getmaskarray(data)) & finite_mask
            if nodata is not None and not np.isnan(nodata):
                valid_mask &= values != int(round(nodata))

            row_result = {}
            for class_definition in class_definitions:
                raw_class_values = class_definition.get(
                    "values", class_definition.get("value")
                )
                if isinstance(raw_class_values, (list, tuple, set, np.ndarray)):
                    class_values = list(raw_class_values)
                else:
                    class_values = [raw_class_values]
                if len(class_values) == 1:
                    class_mask = valid_mask & (values == class_values[0])
                else:
                    class_mask = valid_mask & np.isin(values, class_values)
                class_area = float(pixel_area[class_mask].sum())
                row_result[class_definition["label"]] = (class_area / total_area) * 100.0

            computed_rows.append(row_result)

            if index % 200 == 0 or index == total:
                print(
                    f"Computed categorical raster percentages for {index}/{total} watersheds"
                )

    result = watersheds_gdf.copy()
    computed_df = pd.DataFrame(computed_rows, columns=class_labels)
    for column in computed_df.columns:
        result[column] = computed_df[column].values
    return result


def compute_union_categorical_area_across_rasters_for_watersheds(
    watersheds_gdf,
    raster_paths,
    class_values,
    output_column,
):
    if not raster_paths:
        raise ValueError(
            "At least one raster path is required for union area computation."
        )

    for raster_path in raster_paths:
        ensure_file_exists(raster_path, "Categorical raster")

    if isinstance(class_values, (list, tuple, set, np.ndarray)):
        class_values = list(class_values)
    else:
        class_values = [class_values]

    with ExitStack() as stack:
        sources = [stack.enter_context(rasterio.open(path)) for path in raster_paths]
        aligned_gdfs = []
        for src in sources:
            aligned = watersheds_gdf.copy()
            if aligned.crs is None:
                raise ValueError(
                    "Watershed CRS is missing; cannot align with categorical raster."
                )
            if src.crs and aligned.crs != src.crs:
                aligned = aligned.to_crs(src.crs)
            aligned_gdfs.append(aligned)

        computed_rows = []
        total = len(watersheds_gdf)

        for index in range(total):
            union_mask = None
            union_pixel_area_ha = None

            for src, aligned_gdf in zip(sources, aligned_gdfs):
                geom = aligned_gdf.iloc[index].geometry
                if geom is None or geom.is_empty:
                    continue

                try:
                    clipped, clipped_transform = mask(
                        src,
                        [mapping(geom)],
                        crop=True,
                        filled=False,
                    )
                except ValueError:
                    continue

                data = clipped[0]
                if data.size == 0:
                    continue

                raw_values = np.asarray(data, dtype=np.float64)
                finite_mask = np.isfinite(raw_values)
                values = np.where(finite_mask, raw_values, 0)
                values = np.rint(values).astype(np.int16, copy=False)

                valid_mask = (~np.ma.getmaskarray(data)) & finite_mask
                nodata = src.nodata
                if nodata is not None and not np.isnan(nodata):
                    valid_mask &= values != int(round(nodata))

                class_mask = valid_mask & np.isin(values, class_values)
                if union_mask is None:
                    union_mask = class_mask
                    union_pixel_area_ha = (
                        compute_pixel_area_grid(
                            transform=clipped_transform,
                            height=values.shape[0],
                            width=values.shape[1],
                            crs=src.crs,
                        )
                        * 0.0001
                    )
                else:
                    if union_mask.shape != class_mask.shape:
                        raise ValueError(
                            "Local categorical rasters do not align for union area computation."
                        )
                    union_mask |= class_mask

            if union_mask is None or union_pixel_area_ha is None:
                computed_rows.append({output_column: 0.0})
            else:
                computed_rows.append(
                    {output_column: float(union_pixel_area_ha[union_mask].sum())}
                )

            if (index + 1) % 200 == 0 or (index + 1) == total:
                print(
                    f"Computed union categorical raster areas for {index + 1}/{total} watersheds"
                )

    result = watersheds_gdf.copy()
    computed_df = pd.DataFrame(computed_rows)
    result[output_column] = computed_df[output_column].values
    return result


def get_union_geometry(gdf):
    if hasattr(gdf.geometry, "union_all"):
        return gdf.geometry.union_all()
    return gdf.geometry.unary_union


def resolve_clipped_terrain_raster_path(
    state,
    district,
    block,
    clipped_raster_dir,
):
    layer_stub = f"{_slug(district, 'unknown_district')}_{_slug(block, 'unknown_tehsil')}_terrain_raster"
    raster_path = (
        layer_dir(
            clipped_raster_dir,
            _slug(state, "unknown_state"),
            _slug(district, "unknown_district"),
            _slug(block, "unknown_tehsil"),
        )
        / f"{layer_stub}.tif"
    )
    ensure_file_exists(raster_path, "Clipped terrain raster")
    return str(raster_path)


def _compute_cluster_id(
    slopy_prop,
    plain_prop,
    ridge_prop,
    valley_prop,
    hill_slopes_prop,
):
    feature_vector = np.array(
        [slopy_prop, plain_prop, ridge_prop, valley_prop, hill_slopes_prop],
        dtype=np.float64,
    )
    distances = np.sum((TERRAIN_CLUSTER_CENTROIDS - feature_vector) ** 2, axis=1)
    return int(np.argmin(distances))


def _fraction(values, valid_mask, class_values):
    total = int(valid_mask.sum())
    if total == 0:
        return 0.0
    class_mask = np.isin(values, list(class_values))
    return float((class_mask & valid_mask).sum()) / float(total)


def compute_terrain_properties_for_watersheds(watersheds_gdf, raster_path):
    with rasterio.open(raster_path) as src:
        working_gdf = watersheds_gdf.copy()
        if working_gdf.crs is None:
            raise ValueError("Watershed CRS is missing; cannot align with raster CRS.")
        if src.crs and working_gdf.crs != src.crs:
            working_gdf = working_gdf.to_crs(src.crs)

        nodata = src.nodata
        computed_rows: list[TerrainProperties] = []

        total = len(working_gdf)
        for index, row in enumerate(working_gdf.itertuples(index=False), start=1):
            geom = row.geometry
            if geom is None or geom.is_empty:
                computed_rows.append(dummy_terrain_props())
                continue

            try:
                clipped, _ = mask(src, [mapping(geom)], crop=True, filled=False)
            except ValueError:
                computed_rows.append(dummy_terrain_props())
                continue

            band = clipped[0]
            if band.size == 0:
                computed_rows.append(dummy_terrain_props())
                continue

            raw_values = np.asarray(band, dtype=np.float64)
            finite_mask = np.isfinite(raw_values)
            values = np.rint(np.where(finite_mask, raw_values, 0)).astype(
                np.int16, copy=False
            )
            valid_mask = (~np.ma.getmaskarray(band)) & finite_mask
            if nodata is not None and not np.isnan(nodata):
                valid_mask &= values != int(round(nodata))
            valid_mask &= values > 0

            plain_prop = _fraction(values, valid_mask, PLAIN_CLASSES)
            valley_prop = _fraction(values, valid_mask, VALLEY_CLASSES)
            hill_slopes_prop = _fraction(values, valid_mask, HILL_SLOPES_CLASSES)
            ridge_prop = _fraction(values, valid_mask, RIDGE_CLASSES)
            slopy_prop = _fraction(values, valid_mask, SLOPY_CLASSES)

            if valid_mask.sum() == 0:
                cluster_id = -1
            else:
                cluster_id = _compute_cluster_id(
                    slopy_prop=slopy_prop,
                    plain_prop=plain_prop,
                    ridge_prop=ridge_prop,
                    valley_prop=valley_prop,
                    hill_slopes_prop=hill_slopes_prop,
                )

            computed_rows.append(
                {
                    "plain_area": plain_prop * 100.0,
                    "valley_area": valley_prop * 100.0,
                    "hill_slopes_area": hill_slopes_prop * 100.0,
                    "ridge_area": ridge_prop * 100.0,
                    "slopy_area": slopy_prop * 100.0,
                    "terrainClusters": cluster_id,
                }
            )

            if index % 200 == 0 or index == total:
                print(f"Computed terrain properties for {index}/{total} watersheds")

    result = watersheds_gdf.copy()
    computed_df = pd.DataFrame(computed_rows)
    for column in computed_df.columns:
        result[column] = computed_df[column].values
    return result


def resolve_lulc_raster_paths(
    start_year, end_year, lulc_dir=LULC_BASE_DIR, lulc_version=LULC_VERSION
):
    raster_paths = []
    for year in range(int(start_year), int(end_year) + 1):
        raster_path = Path(lulc_dir) / f"lulc_{lulc_version}_{year}_{year + 1}.tif"
        ensure_file_exists(raster_path, f"LULC raster for {year}-{year + 1}")
        raster_paths.append(str(raster_path))
    return raster_paths


# ── cropping intensity (shared by the watershed and farm pipelines) ─────────────
SINGLE_CROP_CLASSES = (LulcClass.SINGLE_KHARIF, LulcClass.SINGLE_NON_KHARIF)
ALL_CROP_CLASSES = SINGLE_CROP_CLASSES + (
    LulcClass.DOUBLE_CROPPING,
    LulcClass.TRIPLE_ANNUAL_PERENNIAL,
)


def compute_cropping_intensity(single_area, double_area, triple_area, denominator):
    """
    Cropping intensity = (single + 2*double + 3*triple) / denominator, where the
    denominator is the area ever cropped. Element-wise on arrays; 0.0 where the
    denominator is 0 (never cropped).
    """
    single = np.asarray(single_area, dtype="float64")
    double = np.asarray(double_area, dtype="float64")
    triple = np.asarray(triple_area, dtype="float64")
    denominator = np.asarray(denominator, dtype="float64")
    intensity = np.zeros(denominator.shape, dtype="float64")
    nonzero = denominator > 0
    intensity[nonzero] = (
        single[nonzero] + 2.0 * double[nonzero] + 3.0 * triple[nonzero]
    ) / denominator[nonzero]
    return intensity


def get_watershed_areas_in_hectares(watersheds_gdf):
    if "area_in_ha" in watersheds_gdf.columns:
        area_in_ha = pd.to_numeric(watersheds_gdf["area_in_ha"], errors="coerce")
        if area_in_ha.notna().any():
            return area_in_ha
    projected = watersheds_gdf.to_crs("EPSG:6933")
    return projected.geometry.area / 10000.0


def filter_large_watersheds(
    watersheds_gdf,
    min_watershed_area_ha=MIN_WATERSHED_AREA_HA,
):
    area_in_ha = get_watershed_areas_in_hectares(watersheds_gdf)
    filtered = watersheds_gdf.loc[area_in_ha > min_watershed_area_ha].copy()
    filtered["area"] = area_in_ha.loc[filtered.index].astype(float) * 10000.0
    return filtered.reset_index(drop=True)


def resolve_aez_code(
    watersheds_gdf,
    aez_vector_path=AEZ_VECTOR_PATH,
):
    ensure_file_exists(aez_vector_path, "AEZ vector")

    aez_gdf = read_validated_vector_file(
        aez_vector_path,
        f"AEZ vector has no valid geometries: {aez_vector_path}",
    )

    study_area = watersheds_gdf[["geometry"]].copy()
    if study_area.crs is None:
        raise ValueError("Watershed CRS is missing; cannot resolve AEZ.")
    if aez_gdf.crs and study_area.crs != aez_gdf.crs:
        study_area = study_area.to_crs(aez_gdf.crs)

    study_union = get_union_geometry(study_area)
    intersecting_aez = aez_gdf.loc[aez_gdf.intersects(study_union)].copy()
    if intersecting_aez.empty:
        raise ValueError("No AEZ polygon intersects the watershed study area.")

    intersecting_aez["overlap_area"] = intersecting_aez.geometry.intersection(
        study_union
    ).area
    return int(
        intersecting_aez.sort_values("overlap_area", ascending=False).iloc[0][
            "ae_regcode"
        ]
    )


def compute_mode_lulc_array(reprojected_arrays, lulc_classes=LULC_CLASSES):
    stack = np.rint(np.stack(reprojected_arrays, axis=0)).astype(
        np.int16,
        copy=False,
    )
    valid_mask = np.isfinite(stack) & (stack > 0)
    counts = np.zeros(
        (len(lulc_classes), stack.shape[1], stack.shape[2]),
        dtype=np.uint16,
    )

    for index, lulc_class in enumerate(lulc_classes):
        counts[index] = np.sum((stack == lulc_class) & valid_mask, axis=0)

    mode_index = np.argmax(counts, axis=0)
    mode_values = lulc_classes[mode_index]
    max_counts = np.max(counts, axis=0)
    mode_values[max_counts == 0] = 0
    return mode_values


def get_compute_mode(request, default="gee"):
    compute = str(request.data.get("compute") or default).strip().lower()
    if compute not in VALID_COMPUTE_TYPES:
        raise ValueError("compute must be either 'gee' or 'local'")
    return compute


def select_compute_task(compute, gee_task, local_task):
    return gee_task if compute == "gee" else local_task


def read_geojson_with_string_coords(path, mask_gdf):
    """
    Safely reads a GeoJSON file with malformed string coordinates that cause fiona to crash.
    Pre-filters using the bounding box of mask_gdf to prevent high memory usage.
    """
    import json

    with open(path, "r") as f:
        data = json.load(f)

    def _convert_coords(coords):
        if not coords:
            return coords
        if isinstance(coords[0], (list, tuple)):
            return [_convert_coords(c) for c in coords]
        return [float(c) for c in coords]

    minx, miny, maxx, maxy = mask_gdf.total_bounds
    buffer_deg = 0.05

    def _is_roughly_in_bounds(coords):
        if not coords:
            return False
        if isinstance(coords[0], (list, tuple)):
            for c in coords:
                if _is_roughly_in_bounds(c):
                    return True
            return False
        else:
            try:
                x, y = float(coords[0]), float(coords[1])
                return (minx - buffer_deg <= x <= maxx + buffer_deg) and (
                    miny - buffer_deg <= y <= maxy + buffer_deg
                )
            except Exception:
                return True

    filtered_features = []
    for feature in data.get("features", []):
        geom = feature.get("geometry")
        if geom and "coordinates" in geom:
            if _is_roughly_in_bounds(geom["coordinates"]):
                try:
                    geom["coordinates"] = _convert_coords(geom["coordinates"])
                    filtered_features.append(feature)
                except Exception:
                    pass

    return gpd.GeoDataFrame.from_features(filtered_features, crs="EPSG:4326")
