"""
Tree in Grassland pipeline.

Generates a vector layer with tree-shrub context metrics per micro-watershed.
Analyses tree-shrub spatial context using multi-year LULC data to quantify
grassland area, tree loss, and land-use transition patterns.

"""

import ee
from computing.utils import (
    sync_fc_to_geoserver,
    save_layer_info_to_db,
    update_layer_sync_status,
)
from gee_computing.models import GEEAccount
from utilities.constants import GEE_PATHS, AEZ, MWS_DATASET
from utilities.gee_utils import (
    ee_initialize,
    check_task_status,
    valid_gee_text,
    get_gee_dir_path,
    is_gee_asset_exists,
    make_asset_public,
    export_vector_asset_to_gee,
    # export_raster_asset_to_gee,
)
from nrm_app.celery import app
from .tree_in_grassland_utils import (
    SCALE,
    MAXPIX,
    load_pan_india_lulc,
    temporal_context,
)


def tree_in_grassland_for_AEZ(aez_no, start_year=None, end_year=None, gee_account_id=7):
    ee_initialize(gee_account_id)
    aez = ee.FeatureCollection(AEZ)
    mwses = ee.FeatureCollection(MWS_DATASET)

    filter_aez = aez.filter(ee.Filter.eq("ae_regcode", aez_no))
    roi = mwses.filterBounds(filter_aez.geometry())

    asset_suffix = f"AEZ_{aez_no}"
    asset_folder_list = ["tree_in_grassland"]
    generate_tree_in_grassland_layer(
        roi=roi,
        asset_suffix=asset_suffix,
        asset_folder_list=asset_folder_list,
        start_year=start_year,
        end_year=end_year,
        gee_account_id=gee_account_id,
        app_type="tree_in_grassland",
        sync_to_db=False,
        sync_to_geoserver=False,
    )


@app.task(
    bind=True,
    name="computing.tree_in_grassland.tree_in_grassland.generate_tree_in_grassland_layer",
)
def generate_tree_in_grassland_layer(
    self,
    state=None,
    district=None,
    block=None,
    roi=None,
    asset_suffix=None,
    asset_folder_list=None,
    start_year=None,
    end_year=None,
    gee_account_id=None,
    app_type="MWS",
    sync_to_db=True,
    sync_to_geoserver=True,
):
    """
    Generate tree-in-grassland context metrics as a vector layer.

    Computes tree-shrub spatial context analysis using pan-India LULC v3 data
    across a multi-year window. For each micro-watershed, calculates:

      Metrics A – grassland area, tree-in-shrub area, isolated shrub area,
                  shrubland area, tree loss, tree-loss-to-grassland ratio,
                  tree-loss-to-tree-in-shrub ratio, tree-shrub-to-barren area.

      Metrics B – tree-shrub transitions to built-up, kharif water,
                  kharif-rabi water.

      Metrics C – tree-shrub transitions to kharif-rabi-zaid water, crops.

    The temporal analysis works with two overlapping 3-year windows:
        start period = [start_year, start_year+1, start_year+2]
        end   period = [end_year-1, end_year-2, end_year]

    Results are exported as a vector asset to GEE, synced to GeoServer,
    and metadata is saved to the database.

    Args:
        state:          str – state name.
        district:       str – district name.
        block:          str – block / tehsil name.
        start_year:     int – first year of the analysis window (default 2018).
        end_year:       int – last year of the analysis window  (default 2021).
        gee_account_id: int – GEE service-account ID for authentication.
        app_type:       str – application type key in GEE_PATHS (default "MWS").
    """
    # ------------------------------------------------------------------
    # Initialize GEE and set up paths
    # ------------------------------------------------------------------
    ee_initialize(gee_account_id)

    start_year = int(start_year)
    end_year = int(end_year)

    if state and district and block:
        asset_suffix = (
            valid_gee_text(district.lower()) + "_" + valid_gee_text(block.lower())
        )
        asset_folder_list = [state, district, block]

        roi = ee.FeatureCollection(
            get_gee_dir_path(
                asset_folder_list,
                asset_path=GEE_PATHS[app_type]["GEE_ASSET_PATH"],
            )
            + f"filtered_mws_{valid_gee_text(district.lower())}"
            + f"_{valid_gee_text(block.lower())}_uid"
        )

    description = f"tree_in_grassland_{asset_suffix}_{start_year}_{end_year}"
    layer_name = f"{asset_suffix}_tree_in_grassland"

    if app_type in GEE_PATHS:
        asset_path = GEE_PATHS[app_type]["GEE_ASSET_PATH"]
    else:
        gee_obj = GEEAccount.objects.get(pk=gee_account_id)
        asset_path = f"projects/{gee_obj.name}/assets/"

    asset_id = get_gee_dir_path(asset_folder_list, asset_path=asset_path) + description
    print(f"Tree in Grassland pipeline started: {asset_id=}")

    # ------------------------------------------------------------------
    # Compute tree-in-grassland metrics
    # ------------------------------------------------------------------
    if not is_gee_asset_exists(asset_id):

        # Load pan-India LULC images for the required year range
        lulc_by_year = {
            year: load_pan_india_lulc(year) for year in range(start_year, end_year + 1)
        }

        pixel_area = ee.Image.pixelArea()

        # Temporal windows (overlapping 3-year periods)
        start_years = [
            start_year,
            start_year + 1,
            start_year + 2,
        ]  # [start_year-1, start_year, start_year + 1]
        end_years = [
            end_year - 2,
            end_year - 1,
            end_year,
        ]  # [end_year - 1, end_year, end_year+1] #need to change

        # ---- inner compute functions (closures over EE objects) ------

        def compute_stats(f):
            """Grassland area, tree loss, and degradation metrics."""
            aoi = f.geometry()

            def area(mask):
                area_in_m2 = (
                    pixel_area.updateMask(mask)
                    .reduceRegion(ee.Reducer.sum(), aoi, SCALE, maxPixels=MAXPIX)
                    .get("area")
                )
                return ee.Number(area_in_m2).multiply(0.0001)

            lulc_start = (
                ee.ImageCollection([lulc_by_year[y] for y in start_years])
                .reduce(ee.Reducer.mode())
                .clip(aoi)
            )
            lulc_end = (
                ee.ImageCollection([lulc_by_year[y] for y in end_years])
                .reduce(ee.Reducer.mode())
                .clip(aoi)
            )

            context_start, context_end = temporal_context(
                lulc_by_year, aoi, start_years, end_years
            )

            grassland_mask = (context_start.eq(1)).Or(context_start.eq(2))

            tree_in_shrubs = context_start.eq(1)

            tree_loss = tree_in_shrubs.And(context_end.eq(0))
            tree_to_barren = tree_loss.And(lulc_end.eq(7))

            to_built = tree_loss.And(lulc_end.eq(1))
            to_kharif = tree_loss.And(lulc_end.eq(2))
            to_kharif_rabi = tree_loss.And(lulc_end.eq(3))

            to_zaid = tree_loss.And(lulc_end.eq(4))
            to_crops = tree_loss.And(
                lulc_end.eq(5)
                .Or(lulc_end.eq(8))
                .Or(lulc_end.eq(9))
                .Or(lulc_end.eq(10))
                .Or(lulc_end.eq(11))
            )
            to_shrubs = tree_loss.And(lulc_end.eq(12))
            to_trees = tree_loss.And(lulc_end.eq(6))

            return f.set(
                {
                    "shrubs_trees_area_in_ha": area(grassland_mask),
                    "tree_in_shrubs_trees_area_in_ha": area(tree_in_shrubs),
                    "isolated_shrub_area_in_ha": area(
                        lulc_start.eq(12).And(context_start.eq(0))
                    ),
                    "shrubland_area_in_ha": area(lulc_start.eq(12)),
                    "tree_loss_in_tree_in_shrub_area_in_ha": area(tree_loss),
                    "tree_in_tree_in_shrub_to_barren_area_in_ha": area(tree_to_barren),
                    "tree_in_tree_in_shrub_to_built_area_in_ha": area(to_built),
                    "tree_in_tree_in_shrub_to_kharif_water_area_in_ha": area(to_kharif),
                    "tree_in_tree_in_shrub_to_kharif_rabi_water_area_in_ha": area(
                        to_kharif_rabi
                    ),
                    "tree_in_tree_in_shrub_to_kharif_rabi_zaid_water_area_in_ha": area(
                        to_zaid
                    ),
                    "tree_in_tree_in_shrub_to_crops_area_in_ha": area(to_crops),
                    "tree_in_tree_in_shrub_to_shrubs_area_in_ha": area(to_shrubs),
                    "tree_in_tree_in_shrub_to_trees_area_in_ha": area(to_trees),
                }
            )

        # raster_image = _build_tree_in_grassland_raster(
        #     lulc_by_year=lulc_by_year,
        #     aoi=roi.geometry(),
        #     start_years=start_years,
        #     end_years=end_years,
        # )

        results_fc = roi.map(compute_stats)

        fc = results_fc.select(
            [
                "uid",
                "area_in_ha",
                "shrubland_area_in_ha",
                "isolated_shrub_area_in_ha",
                "shrubs_trees_area_in_ha",
                "tree_in_shrubs_trees_area_in_ha",
                "tree_loss_in_tree_in_shrub_area_in_ha",
                "tree_in_tree_in_shrub_to_barren_area_in_ha",
                "tree_in_tree_in_shrub_to_built_area_in_ha",
                "tree_in_tree_in_shrub_to_kharif_water_area_in_ha",
                "tree_in_tree_in_shrub_to_kharif_rabi_water_area_in_ha",
                "tree_in_tree_in_shrub_to_kharif_rabi_zaid_water_area_in_ha",
                "tree_in_tree_in_shrub_to_crops_area_in_ha",
                "tree_in_tree_in_shrub_to_shrubs_area_in_ha",
                "tree_in_tree_in_shrub_to_trees_area_in_ha",
            ]
        )

        # --------------------------------------------------------------
        # Export vector outputs to GEE
        # --------------------------------------------------------------
        vector_task_id = export_vector_asset_to_gee(fc, description, asset_id)
        if vector_task_id and (sync_to_db or sync_to_geoserver):
            check_task_status([vector_task_id])
            print("Tree in Grassland vector layer exported to GEE.")

        # --------------------------------------------------------------
        # Export raster outputs to GEE for validation
        # --------------------------------------------------------------
        # raster_description = f"{description}_raster"
        # raster_asset_id = asset_id + "_raster"
        # raster_task_id = export_raster_asset_to_gee(
        #     image=raster_image,
        #     description=raster_description,
        #     asset_id=raster_asset_id,
        #     scale=SCALE,
        #     region=roi.geometry(),
        # )
        # if raster_task_id:
        #     check_task_status([raster_task_id])
        #     make_asset_public(raster_asset_id)
        #     print("Tree in Grassland validation raster exported to GEE.")

    # ------------------------------------------------------------------
    # Publish to GeoServer and save metadata to DB
    # ------------------------------------------------------------------
    layer_at_geoserver = _save_to_db_and_sync_to_geoserver(
        layer_name=layer_name,
        asset_id=asset_id,
        start_year=start_year,
        end_year=end_year,
        asset_suffix=asset_suffix,
        state=state,
        district=district,
        block=block,
        sync_to_db=sync_to_db,
        sync_to_geoserver=sync_to_geoserver,
    )
    return layer_at_geoserver


def _build_tree_in_grassland_raster(lulc_by_year, aoi, start_years, end_years):
    """Build a categorical raster for validating context and transitions."""
    context_start, context_end = temporal_context(
        lulc_by_year, aoi, start_years, end_years
    )
    lulc_end = (
        ee.ImageCollection([lulc_by_year[y] for y in end_years])
        .reduce(ee.Reducer.mode())
        .clip(aoi)
    )

    tree_context = context_start.eq(1)
    # shrub_context = context_start.eq(2)
    tree_loss = tree_context.And(context_end.eq(0))

    tree_to_barren = tree_loss.And(lulc_end.eq(7))
    tree_to_built = tree_loss.And(lulc_end.eq(1))
    tree_to_kharif = tree_loss.And(lulc_end.eq(2))
    tree_to_kharif_rabi = tree_loss.And(lulc_end.eq(3))
    tree_to_zaid = tree_loss.And(lulc_end.eq(4))
    tree_to_crops = tree_loss.And(
        lulc_end.eq(5)
        .Or(lulc_end.eq(8))
        .Or(lulc_end.eq(9))
        .Or(lulc_end.eq(10))
        .Or(lulc_end.eq(11))
    )
    tree_to_shrub = tree_loss.And(lulc_end.eq(12))
    tree_to_tree = tree_loss.And(lulc_end.eq(6))

    transition = (
        ee.Image(0)
        .where(tree_to_barren, 1)
        .where(tree_to_built, 2)
        .where(tree_to_crops, 3)
        .where(tree_to_kharif.Or(tree_to_kharif_rabi).Or(tree_to_zaid), 4)
        .where(tree_to_shrub, 5)
        .where(tree_to_tree, 6)
        .clip(aoi)
        .toInt()
    )

    return (
        ee.ImageCollection(
            [context_start, context_end, lulc_end, transition, tree_loss]
        )
        .toBands()
        .rename(["start_context", "end_context", "end_lulc", "transition", "tree_loss"])
        .setDefaultProjection(lulc_end.projection())
    )


def _save_to_db_and_sync_to_geoserver(
    layer_name=None,
    asset_id=None,
    start_year=None,
    end_year=None,
    asset_suffix=None,
    state=None,
    district=None,
    block=None,
    sync_to_db=True,
    sync_to_geoserver=True,
):
    """Publish asset to GeoServer and persist metadata to the database."""
    print("Tree in Grassland: save_to_db_and_sync_to_geoserver")

    layer_id = None
    if sync_to_db and state and district and block:
        layer_id = save_layer_info_to_db(
            state=state,
            district=district,
            block=block,
            layer_name=layer_name,
            asset_id=asset_id,
            dataset_name="Tree in Grassland",
            misc={
                "start_year": start_year,
                "end_year": end_year,
            },
        )

    make_asset_public(asset_id)
    if sync_to_geoserver:
        layer_at_geoserver = False
        fc = ee.FeatureCollection(asset_id)
        res = sync_fc_to_geoserver(fc, asset_suffix, layer_name, "tree_in_grassland")
        print(res)

        if res["status_code"] == 201 and layer_id:
            update_layer_sync_status(layer_id=layer_id, sync_to_geoserver=True)
            print("Tree in Grassland: sync to geoserver flag updated")
            layer_at_geoserver = True

        return layer_at_geoserver
    return False
