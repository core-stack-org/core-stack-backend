"""
The AOI's row in each get_tehsil_data sheet, for GET /aois/<uid>/data/.

When a step ends the worker writes data/<dataset>.json: the dataset's rows
with the column names the tehsil Excel gives them (stats_generator/utils.py,
create_excel_for_*), "UID" being the AOI's uid. aoi/data.py then shapes and
filters them with the public API's own code, so both APIs read alike.

A sheet the tehsil Excel fills per watershed or per village has one row here,
for the AOI as a whole. A sheet of features (canals, rivers, mines, ...) has a
row per feature inside the AOI, as there. The values come from what the step
wrote, or from the backend function that makes the tehsil layer, given the AOI
as its one shape. The hydrology, drought, forest fire, forest fringe and tree in
grassland values are the watersheds' own, weighted by overlap
(aoi/steps/lookup.py), since the base layers have no other.
"""

import json
import logging
import math
import tempfile
from pathlib import Path

import numpy as np
import pandas as pd
import pyogrio

from aoi import registry
from aoi.steps import StepContext, write_json
from aoi.steps.derived import TERRAIN_CLUSTER_NAMES, aoi_frame

logger = logging.getLogger(__name__)


def rows_path(folder: Path, dataset: str) -> Path:
    return folder / "data" / f"{dataset}.json"


def save(ctx: StepContext, layer, outputs: list) -> str:
    """Write the dataset's rows; returns a note for the step when they could not
    be made. The step's files stand without them."""
    builder = BUILDERS.get(layer.id)
    if builder is None:
        return ""
    path = rows_path(ctx.folder, layer.id)
    try:
        built = builder(ctx, layer, outputs)
        rows, units = built if isinstance(built, tuple) else (built, {})
        rows = [{"UID": ctx.aoi.uid, **{k: _plain(v) for k, v in row.items()}} for row in rows]
        write_json(path, {"dataset": layer.id, "run_uid": ctx.run.uid, "rows": rows, "units": units})
    except Exception as exc:  # noqa: BLE001
        logger.exception("Rows of %s for AOI %s failed", layer.id, ctx.aoi.uid)
        path.unlink(missing_ok=True)  # never an older run's rows beside this run's files
        return f"its values for the data endpoint could not be made: {type(exc).__name__}: {exc}"
    return ""


def _plain(value):
    """Plain JSON: no NaN, no numpy types."""
    if isinstance(value, dict):
        return {str(k): _plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_plain(v) for v in value]
    if isinstance(value, np.generic):
        value = value.item()
    if value is None or value is pd.NaT or (isinstance(value, float) and not math.isfinite(value)):
        return None
    return value if isinstance(value, (str, int, float, bool)) else str(value)


# --- What the steps wrote ---------------------------------------------------------

def _area(ctx) -> dict:
    return {"area_in_ha": ctx.aoi.area_sqkm * 100}


def _frame(ctx):
    """The AOI as the backend's one watershed."""
    frame = aoi_frame(ctx)
    frame["uid"] = ctx.aoi.uid
    frame["area_in_ha"] = ctx.aoi.area_sqkm * 100
    return frame


def _rasters(outputs) -> list:
    return [o for o in outputs if o["path"].startswith("rasters/")]


def _classes(output) -> dict:
    return {int(c["class"]): c["area_ha"] for c in output["class_areas"]}


def _class_sum(areas: dict, codes) -> float:
    return sum(areas.get(int(c), 0.0) for c in (codes if isinstance(codes, (list, tuple)) else [codes]))


def _table(ctx, outputs, name=None) -> pd.DataFrame:
    tables = [o for o in outputs if o["path"].startswith("tables/") and (name is None or o["name"] == name)]
    return pd.read_parquet(ctx.folder / tables[0]["path"])


def _features(ctx, outputs) -> pd.DataFrame:
    vector = next(o for o in outputs if o["path"].startswith("vectors/"))
    return pyogrio.read_dataframe(ctx.folder / vector["path"], read_geometry=False)


def _lookup(ctx, outputs) -> pd.DataFrame:
    path = next(o["path"] for o in outputs if o.get("role") == "aoi_values")
    return pd.read_parquet(ctx.folder / path)


# --- Land -------------------------------------------------------------------------

def lulc_vector(ctx, layer, outputs):
    from computing.lulc.lulc_vector_local import LULC_VECTOR_CLASS_DEFINITIONS

    row = _area(ctx)
    for output in _rasters(outputs):
        areas = _classes(output)
        for definition in LULC_VECTOR_CLASS_DEFINITIONS:
            row[f"{definition['label']}in_ha_{output['year']}"] = _class_sum(areas, definition["value"])
    return [row]


def croppingintensity_annual(ctx, layer, outputs):
    row = _area(ctx)
    table = _table(ctx, outputs)
    for record in table.to_dict("records"):
        period = record["year"]
        row[f"cropping_intensity_unit_less_{period}"] = record["cropping_intensity"]
        for kind in ("single", "single_kharif", "single_non_kharif", "doubly", "triply"):
            row[f"{kind}_cropped_area_in_ha_{period}"] = record[f"{kind}_cropped_area_ha"]
        row["sum_area_in_ha"] = record["total_cropable_area_ever_ha"]
    return [row]


CHANGE_COLUMNS = {
    "Afforestation": {
        "ba_fo": "barren_to_forest", "bu_fo": "built_up_to_forest", "fa_fo": "farm_to_forest",
        "fo_fo": "forest_to_forest", "sc_fo": "scrub_land_to_forest", "total_aff": "total_afforestation"},
    "Deforestation": {
        "fo_ba": "forest_to_barren", "fo_bu": "forest_to_built_up", "fo_fa": "forest_to_farm",
        "fo_fo": "forest_to_forest", "fo_sc": "forest_to_scrub_land", "total_def": "total_deforestation"},
    "Degradation": {
        "f_ba": "farm_to_barren", "f_bu": "farm_to_built_up", "f_f": "farm_to_farm",
        "f_sc": "farm_to_scrub_land", "total_deg": "total_degradation"},
    "Urbanization": {
        "b_bu": "barren_shrub_to_built_up", "bu_bu": "built_up_to_built_up", "tr_bu": "tree_farm_to_built_up",
        "w_bu": "water_to_built_up", "total_urb": "total_urbanization"},
    "CropIntensity": {
        "si_si": "single_to_single", "si_do": "single_to_double", "si_tr": "single_to_triple",
        "do_si": "double_to_single", "do_do": "double_to_double", "do_tr": "double_to_triple",
        "tr_si": "triple_to_single", "tr_do": "triple_to_double", "tr_tr": "triple_to_triple",
        "total_change": "total_change_crop_intensity"},
    "ShrubChange": {
        "sh_sh": "shrub_to_shrub", "sh_fa": "shrub_to_farm", "sh_tr": "shrub_to_tree", "sh_bu": "shrub_to_built_up",
        "sh_wa": "shrub_to_water", "sh_ba": "shrub_to_barren", "total_change": "total_change"},
}


def change_detection(ctx, layer, outputs):
    areas = _table(ctx, outputs).set_index("label")["area_ha"]
    columns = CHANGE_COLUMNS[layer.options["change"]]
    return [{**_area(ctx), **{f"{column}_area_in_ha": areas[label] for label, column in columns.items()}}]


RESTORATION_COLUMNS = {
    "Wide-scale Restoration": "wide_scale_restoration_area_in_ha", "Protection": "protection_area_in_ha",
    "Mosaic Restoration": "mosaic_restoration_area_in_ha", "Excluded Areas": "excluded_areas_in_ha"}


def restoration_vector(ctx, layer, outputs):
    from computing.misc.restoration_opportunity_local_compute import RESTORATION_CLASSES

    areas = _classes(_rasters(outputs)[0])
    return [{**_area(ctx), **{RESTORATION_COLUMNS[c["label"]]: _class_sum(areas, c["value"])
                              for c in RESTORATION_CLASSES}}]


# --- Terrain ----------------------------------------------------------------------

def dem(ctx, layer, outputs):
    (raster,) = _rasters(outputs)
    return [{f"{kind}_elevation_in_m": raster[kind] for kind in ("min", "max", "mean")}]


def terrain(ctx, layer, outputs):
    row = _features(ctx, outputs).iloc[0]
    return [{
        **_area(ctx),
        "terrain_cluster_id": row["terrainClusters"], "terrain_description": row["terrain_description"],
        "hill_slope_area_percent": row["hill_slopes_area"], "plain_area_percent": row["plain_area"],
        "ridge_area_percent": row["ridge_area"], "slopy_area_percent": row["slopy_area"],
        "valley_area_percent": row["valley_area"],
    }]


TERRAIN_LULC_COLUMNS = {
    "plains": {"barren": "barren", "forests": "forest", "shrub_scrubs": "shrubs_scrubs",
               "single_kharif": "sing_crop", "single_non_kharif": "sing_non_kharif_crop",
               "double_cropping": "double_crop", "triple_cropping": "triple_crop"},
    "slopes": {"barren": "barren", "forests": "forests", "shrub_scrubs": "shrub_scrub",
               "single_kharif": "sing_kharif", "single_non_kharif": "sing_non_kharif",
               "double_cropping": "double", "triple_cropping": "triple"},
}


def terrain_lulc(ctx, layer, outputs):
    row = _features(ctx, outputs).iloc[0]
    cluster = int(row["terrain_cluster"])
    return [{
        **_area(ctx),
        "terrain_cluster_id": cluster, "terrain_description": TERRAIN_CLUSTER_NAMES.get(cluster),
        "cluster_name": row["clust_name"],
        **{f"{name}_area_percent": row[column]
           for name, column in TERRAIN_LULC_COLUMNS[layer.options["part"]].items()},
    }]


# --- Water ------------------------------------------------------------------------

def stream_order(ctx, layer, outputs):
    from computing.local_compute_helper import compute_categorical_raster_percentages_for_watersheds
    from computing.misc.stream_order_local_compute import STREAM_ORDER_CLASSES

    (raster,) = _rasters(outputs)
    shares = compute_categorical_raster_percentages_for_watersheds(
        _frame(ctx), str(ctx.folder / raster["path"]), STREAM_ORDER_CLASSES).iloc[0]
    return [{f"order_{c['label']}_area_percent": shares[c["label"]] for c in STREAM_ORDER_CLASSES}]


def drainage_density(ctx, layer, outputs):
    row = _features(ctx, outputs).iloc[0]
    return [{
        **_area(ctx),
        "drainage_density_weighted_in_km_per_km2": row["drainage_density_weighted"],
        "drainage_density_std_in_km_per_km2": row["drainage_density_std"],
        "stream_order_length_in_km": sum(json.loads(row["stream_length_km"])),
    }]


def surfacewaterbodies_annual(ctx, layer, outputs):
    """Every waterbody with a part inside the AOI, whole, also one that crosses
    its edge: the tehsil sheet counts them whole too (user, 2026-12-28). k_, kr_
    and krz_ are percents of a waterbody's union extent, area_ored."""
    bodies = _features(ctx, outputs)
    years = sorted(2000 + int(c[5:7]) for c in bodies if c.startswith("area_") and c[5:7].isdigit() and c[7:8] == "-")

    def column(name):
        if name not in bodies:
            return pd.Series(0.0, index=bodies.index)
        return pd.to_numeric(bodies[name], errors="coerce").fillna(0.0)

    ored = column("area_ored").copy()
    for year in reversed(years):  # as stats_generator's _swb_ored_area
        short = f"{year % 100:02d}-{(year + 1) % 100:02d}"
        area, kharif = column(f"area_{short}"), column(f"k_{short}")
        fill = (ored <= 0) & (area > 0) & (kharif > 0)
        ored[fill] = area[fill] * 100 / kharif[fill]
    row = {}
    for year in years:
        if (ctx.run.start_year and year < ctx.run.start_year) or (ctx.run.end_year and year > ctx.run.end_year):
            continue
        short, period = f"{year % 100:02d}-{(year + 1) % 100:02d}", f"{year}-{year + 1}"
        row[f"total_area_in_ha_{period}"] = column(f"area_{short}").sum()
        for season, prefix in (("kharif", "k"), ("rabi", "kr"), ("zaid", "krz")):
            row[f"{season}_area_in_ha_{period}"] = (ored * column(f"{prefix}_{short}") / 100).sum()
    return [{**row, "total_swb_area_in_ha": column("area_ored").sum()}]


def aquifer_vector(ctx, layer, outputs):
    """The backend counts only aquifers with a yield. Where the AOI has none of
    those its percents are all 0, as a watershed's there; the class is then left
    empty, where the tehsil sheet says Alluvium."""
    from computing.misc.aquifer_vector_local import (
        PRINCIPAL_AQUIFERS,
        YIELD_VALUE_MAP,
        _compute_aquifer_properties_for_watersheds,
        _safe_string,
    )

    vector = next(o for o in outputs if o["path"].startswith("vectors/"))
    aquifers = pyogrio.read_dataframe(ctx.folder / vector["path"])
    no_yield = [text for text, value in YIELD_VALUE_MAP.items() if value is None]
    if all(_safe_string(text) in no_yield for text in aquifers["yeild__"]):
        found = {"aquifer_count": 0, **{f"principle_aq_{name}_percent": 0.0 for name in PRINCIPAL_AQUIFERS}}
    else:
        found = _compute_aquifer_properties_for_watersheds(_frame(ctx), aquifers_gdf=aquifers).iloc[0]
    classes = {"Hard-Rock": "Hard Rock", "Alluvium": "Alluvium"}
    return [{
        **_area(ctx),
        "aquifer_class": classes.get(found["aquifer_class"]) if found["aquifer_count"] else None,
        **{f"principle_aq_{name}_percent": found[f"principle_aq_{name}_percent"] for name in PRINCIPAL_AQUIFERS},
    }]


NO_DATA = -9999  # what the backend fills a missing number with; empty here
SOGE_COLUMNS = {
    "soge_dev_percent": "sgw_dev_pe", "class_name": "class", "extraction_for_irrigation_in_bcm": "agwd_irr",
    "extraction_for_domestic_and_industrial_in_bcm": "agwd_dom_i", "total_extraction_in_bcm": "agwd_tot",
    "groundwater_recharge_in_bcm": "ar_gwr_tot", "natural_discharge_in_bcm": "nat_discharge",
    "groundwater_availability_in_bcm": "na_gwa"}


def soge_vector(ctx, layer, outputs):
    """Each year, the assessment unit the AOI overlaps most, as the backend
    gives it to a watershed. The volumes are that whole unit's."""
    from computing.misc.soge_vector_local_compute import _compute_soge_for_watersheds

    row = _area(ctx)
    for output in outputs:
        found = _compute_soge_for_watersheds(
            _frame(ctx), pyogrio.read_dataframe(ctx.folder / output["path"])).iloc[0]
        for name, column in SOGE_COLUMNS.items():
            value = found.get(column)
            row[f"{name}_{output['year']}"] = None if value == NO_DATA else value
    return [row]


def hydrological_annual(ctx, layer, outputs):
    values = _lookup(ctx, outputs)
    return [{f"{r.variable}_in_mm_{r.period}": r.value for r in values.itertuples()}]


FORTNIGHT_COLUMNS = {"Precipitation": "precipitation", "ET": "et", "RunOff": "runoff", "DeltaG": "delta_g", "G": "g"}


def fortnight_hydrology(ctx, layer, outputs):
    """One row per fortnight, for /timeseries/."""
    wide = _lookup(ctx, outputs).pivot(index="period", columns="variable", values="value").sort_index()
    return [{"date": period, **{name: record.get(v) for v, name in FORTNIGHT_COLUMNS.items()}}
            for period, record in zip(wide.index, wide.to_dict("records"))]


# --- Climate ----------------------------------------------------------------------

DROUGHT_COLUMNS = {
    "No_Drought_in_weeks": "number_of_weeks_in_no_drought", "Mild_in_weeks": "number_of_weeks_in_mild_drought",
    "Moderate_in_weeks": "number_of_weeks_in_moderate_drought", "Severe_in_weeks": "number_of_weeks_in_severe_drought",
    "drysp_unit_4_weeks": "dryspell_length", "kharif_cropped_sqkm": "kharif_cropped_sqkm",
    "kharif_cropped_area_percent": "percent_of_area_cropped_kharif", "total_weeks": "total_weeks"}


def croppingdrought_kharif(ctx, layer, outputs):
    values = _lookup(ctx, outputs)
    numbers = values[values["class"].isna()].set_index(["period", "variable"])["value"]
    onset = values[values["variable"] == "monsoon_onset"].dropna(subset=["value"])
    row = {}
    for year in sorted(p for p in values["period"].unique() if p.isdigit()):
        for name, variable in DROUGHT_COLUMNS.items():
            row[f"{name}_{year}"] = numbers.get((year, variable))
        dates = onset[onset["period"] == year]
        # One date, as the sheet has it: the one over most of the AOI.
        row[f"monsoon_onset_{year}"] = dates.loc[dates["value"].idxmax(), "class"] if len(dates) else None
    return [row]


def drought_causality(ctx, layer, outputs):
    """{cause: % of the AOI it holds for}, where a watershed's sheet has
    {cause: weeks}; {} in a year without a drought year."""
    values = _lookup(ctx, outputs)
    names = ("severe_moderate_drought_causality", "mild_drought_causality")
    row = _area(ctx)
    for year in sorted(values["period"].unique()):
        for name in names:
            causes = values[(values["period"] == year) & (values["variable"] == name)].dropna(subset=["class", "value"])
            row[f"{name}_{year}"] = dict(zip(causes["class"], causes["value"]))
    return [row], {f"{name}.values": "% of the AOI" for name in names}


# --- Soil -------------------------------------------------------------------------

SOIL_TYPE_COLUMNS = {
    "available_water_capacity": "available_water_capacity_in_mm_per_m",
    "subsoil_bulk_density": "subsoil_bulk_density_in_kg_per_dm3",
    "subsoil_exchange_capacity": "subsoil_exchange_capacity_in_cmol_per_kg",
    "topsoil_bulk_density": "topsoil_bulk_density_in_kg_per_dm3",
    "topsoil_exchange_capacity": "topsoil_exchange_capacity_in_cmol_per_kg"}


def soil_type(ctx, layer, outputs):
    from computing.soil_type.soil_type_local import SOIL_PROPERTY_SPECS, compute_soil_properties_for_geometries

    paths = {f.name.lower(): f.path for f in layer.input_files()}  # topsoil_pH -> topsoil_ph
    found = compute_soil_properties_for_geometries(aoi_frame(ctx), raster_paths=paths).iloc[0]
    columns = [spec["column"] for spec in SOIL_PROPERTY_SPECS]
    return [{**_area(ctx), **{SOIL_TYPE_COLUMNS.get(c, c): found[c] for c in columns}}]


def soil_health(ctx, layer, outputs):
    """The nutrients on the pixels the backend keeps: N, P, K and OC on
    cropland, OC_OLM under trees and shrubs, by the LULC mode of the latest
    three years (aoi.lulc, aoi.lulc_years)."""
    from computing.soil_health import soil_health as backend
    from computing.soil_health.soil_health_helper import (
        lulc_area_stats_for_geometries,
        nutrient_stats_for_geometries,
    )

    frame = _frame(ctx)
    base = {f.name.removeprefix("soil_health_"): str(f.path) for f in layer.input_files()}
    lulc = [registry.base_input(layer.options["lulc"], y) for y in registry._years(layer.options["lulc_years"])][-3:]
    reference, meta = backend._clip_raster_to_roi(frame, base["N"])
    mode = backend._prepare_mode_lulc(meta, [str(f.path) for f in lulc])
    row = _area(ctx)
    with tempfile.TemporaryDirectory(prefix="aoi-soil-") as scratch:
        for nutrient in backend.NUTRIENTS:
            data, own = (reference, meta) if nutrient == "N" else backend._align_to_reference_grid(
                *backend._clip_raster_to_roi(frame, base[nutrient]), meta)
            masked = backend._apply_lulc_mask_and_write(
                data, own, str(Path(scratch) / f"{nutrient}.tif"), mode, backend._get_lulc_mask_classes(nutrient))
            stats = nutrient_stats_for_geometries(frame, masked, backend.NUTRIENT_PERCENTILES, nutrient).iloc[0]
            unit = "in_percent" if nutrient.startswith("OC") else "in_kg_per_ha"
            for name in ("mean", *(f"p{p:02d}" for p in backend.NUTRIENT_PERCENTILES)):
                row[f"{nutrient}_{name}_{unit}"] = stats[f"{nutrient}_{name}"]
    areas = lulc_area_stats_for_geometries(frame, mode, meta).iloc[0]
    row["area_under_cropping_in_ha"] = areas["crop_cover_area"]
    row["area_under_tree_cover_in_ha"] = areas["tree_shrub_area"]
    return [row]


# --- Trees ------------------------------------------------------------------------

def _yearly_classes(columns):
    def build(ctx, layer, outputs):
        row = _area(ctx)
        for output in _rasters(outputs):
            areas = _classes(output)
            for name, code in columns.items():
                row[f"{name}_area_in_ha_{output['year']}"] = _class_sum(areas, code)
        return [row]
    return build


TREE_CHANGE_COLUMNS = {
    "afforestation_area_in_ha": 2, "deforestation_area_in_ha": -2, "degradation_area_in_ha": -1,
    "improvement_area_in_ha": 1, "missing_data_in_ha": 5, "no_change_area_in_ha": 0,
    "partially_degraded_area_in_ha": [3, 4]}
TREE_COVER_YEARS = range(2017, 2020)  # as create_excel_for_overall_tree_change and _forest_fringe


def _tree_cover(ctx, layer) -> float:
    """Hectares of trees in the AOI: the mean of the first three LULC years (aoi.lulc)."""
    from computing.local_compute_helper import compute_categorical_raster_areas_for_watersheds
    from computing.lulc.lulc_vector_local import LULC_VECTOR_CLASS_DEFINITIONS

    trees = [d for d in LULC_VECTOR_CLASS_DEFINITIONS if d["label"].startswith("tree_forest")]
    frame = _frame(ctx)
    return sum(
        float(compute_categorical_raster_areas_for_watersheds(
            frame, str(registry.base_input(layer.options["lulc"], year).path), trees).iloc[0][trees[0]["label"]])
        for year in TREE_COVER_YEARS) / len(TREE_COVER_YEARS)


def overall_tree_change(ctx, layer, outputs):
    areas = _classes(_rasters(outputs)[0])
    row = {**_area(ctx), **{name: _class_sum(areas, codes) for name, codes in TREE_CHANGE_COLUMNS.items()}}
    cover = _tree_cover(ctx, layer)
    row["area_under_tree_cover_in_ha"] = cover
    for kind in ("degradation", "improvement"):
        row[f"{kind}_in_percent"] = 100 * row[f"{kind}_area_in_ha"] / cover if cover else None
    return [row]


def _values(ctx, outputs) -> dict:
    """variable -> the AOI's value, of a lookup without periods."""
    return _lookup(ctx, outputs).set_index("variable")["value"].to_dict()


def forest_fire(ctx, layer, outputs):
    values = _values(ctx, outputs)
    return [{"fire_count_per_year": values["fire_count_per_year"], "fire_frp_max_in_MW": values["fire_frp_max"],
             "fire_frp_mean_in_MW": values["fire_frp_mean"]}]


def forest_fringes(ctx, layer, outputs):
    """The sheet's names, "mws" in them too: here they are the AOI's."""
    return [{"mws_area_in_ha": ctx.aoi.area_sqkm * 100, **_values(ctx, outputs),
             "area_under_tree_cover": _tree_cover(ctx, layer)}]


def tree_in_grassland(ctx, layer, outputs):
    return [{**_area(ctx), **_values(ctx, outputs)}]


# --- People -----------------------------------------------------------------------

def facilities_proximity(ctx, layer, outputs):
    """Distances from the AOI's edge (0 inside it), where a tehsil row has a village's."""
    names = {"apmc": "apmc_markets", "apmc_access": "apmc_markets"}
    row = {}
    for r in _features(ctx, outputs).to_dict("records"):
        kind = r["class_l3_facility_class"]
        row[f"{names.get(kind, kind)}_distance_in_km"] = r["distance_km"]
    for r in _table(ctx, outputs).to_dict("records"):
        group = r["class_l2_filter_group"]
        row[f"{names.get(group, group)}_cat_distance_in_km"] = r["distance_km"]
        row[f"{names.get(group, group)}_facility_label"] = r["selected_l3_label"]
    return [row]


def antyodaya(ctx, layer, outputs):
    """The AOI's values by the rules of aoi/steps/villages.py: counts split by
    the share of each village inside it, yes/no columns as the number of
    villages answering yes, answers as the number of villages giving each,
    scores averaged, High/Medium/Low as % of the AOI. The money columns are left
    out (not added up), and the feature values the tehsil sheet leaves out."""
    from aoi.steps.villages import _weighted_mean
    from utilities.pipelines.schema import STATUS_MATCHED

    villages = _features(ctx, outputs)
    data = villages[villages["status"] == STATUS_MATCHED]
    row, units = {}, {}
    for column in [c for c in data if c.endswith("_cat_cluster")]:
        score = f"{column.removesuffix('_cluster')}_value"
        classes = data[column].astype(str).str.upper()
        row[column] = {c: round(100 * float(data.loc[classes == c, "share_of_aoi"].sum()), 2)
                       for c in ("HIGH", "MEDIUM", "LOW")}
        units[f"{column}.values"] = "% of the AOI"
        row[score] = _weighted_mean(data, score)
    indicators = _table(ctx, outputs, "indicators").set_index("indicator")["value"]
    row["shg_pen_feat_value"] = indicators.get("shg_pen_feat_value")
    for r in _table(ctx, outputs, "survey").to_dict("records"):
        if r["kind"] == "answers":
            pairs = [p.rpartition(": ") for p in (r["answers"] or "").split("; ") if p]
            row[r["column"]] = {answer: int(count) for answer, _, count in pairs}
            units[f"{r['column']}.values"] = "villages"
        elif r["kind"] != "money":
            row[r["column"]] = r["value"]
            if r["kind"] == "yes_no":
                units[r["column"]] = "villages"
    return [row], units


def livestock(ctx, layer, outputs):
    """Animals, each village's split by its share inside the AOI."""
    from aoi.steps.villages import _split_sum
    from utilities.pipelines.schema import STATUS_MATCHED

    villages = _features(ctx, outputs)
    data = villages[villages["status"] == STATUS_MATCHED]
    return [{column: _split_sum(data, column) for column in data if column.endswith("_total")}]


def _per_feature(columns: dict):
    """One row per feature inside the AOI: {sheet column: base attribute}."""
    def build(ctx, layer, outputs):
        return [{name: r.get(attribute) for name, attribute in columns.items()}
                for r in _features(ctx, outputs).to_dict("records")]
    return build


BUILDERS = {
    "lulc_vector": lulc_vector,
    "croppingintensity_annual": croppingintensity_annual,
    "change_detection_urbanization": change_detection,
    "change_detection_degradation": change_detection,
    "change_detection_cropintensity": change_detection,
    "change_detection_shrubchange": change_detection,
    "change_detection_tree_cover_decrease": change_detection,
    "change_detection_tree_cover_increase": change_detection,
    "restoration_vector": restoration_vector,
    "dem": dem,
    "terrain": terrain,
    "terrain_lulc_plain": terrain_lulc,
    "terrain_lulc_slope": terrain_lulc,
    "stream_order": stream_order,
    "drainage_density": drainage_density,
    "river": _per_feature({"river_name": "rivname"}),
    "canal": _per_feature({"project_name": "prjname", "canal_code": "cancode", "canal_name": "canname"}),
    "surfacewaterbodies_annual": surfacewaterbodies_annual,
    "aquifer_vector": aquifer_vector,
    "soge_vector": soge_vector,
    "hydrological_annual": hydrological_annual,
    "fortnight_hydrology": fortnight_hydrology,
    "croppingdrought_kharif": croppingdrought_kharif,
    "drought_causality": drought_causality,
    "soil_health": soil_health,
    "soil_type": soil_type,
    # The tehsil sheet has the named codes only: 4-8 of the canopy height
    # rasters are in the AOI's files and Excel, not here.
    "canopy_cover_density": _yearly_classes({"high_density": 1, "low_density": 0, "missing_data": 2}),
    "canopy_height": _yearly_classes({"short_trees": 0, "medium_trees": 1, "tall_trees": 2, "missing_data": 3}),
    "overall_tree_change": overall_tree_change,
    "forest_fire": forest_fire,
    "forest_fringes": forest_fringes,
    "tree_in_grassland": tree_in_grassland,
    "green_credit": _per_feature({"division": "division", "land_info": "land_info", "kml_url": "kml_url"}),
    "facilities_proximity": facilities_proximity,
    "antyodaya": antyodaya,
    "livestock": livestock,
    "lcw_conflict": _per_feature({"title_of_conflict": "Title of Conflict", "link_to_conflict": "Link to conflict"}),
    "factory_csr": _per_feature({"Company_Name": "COMPANY NAME", "ADDRESS": "ADDRESS", "LOCATION T": "LOCATION TYPE"}),
    "mining": _per_feature({"division": "company_na", "proposal": "proposal", "sector_moefcc": "sector_moe",
                            "village": "village"}),
}
