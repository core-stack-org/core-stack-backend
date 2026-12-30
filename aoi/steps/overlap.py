"""
aoi_overlap: the villages, admin units and watersheds an AOI overlaps, with
the shares that area-weighted carry-over uses. For each overlapping unit i:
a_i is its overlap with the AOI, M_i its own area and A the AOI's area;
share_of_aoi = a_i / A (w_i) and share_of_unit = a_i / M_i (f_i).
Areas are measured in EPSG:6933, an equal-area projection.
"""

import os

import geopandas as gpd
import pandas as pd
import pyogrio

from aoi import registry
from aoi.models import AoiFile, AoiStep
from aoi.steps import StepContext, StepResult
from aoi.steps.clip import input_version

EQUAL_AREA = "EPSG:6933"
VILLAGE_COLUMNS = {
    "village_id": "village_id",
    "pc11_village_id": "pc11_village_id",
    "NAME": "village_name",
    "TEHSIL": "tehsil",
    "district_name": "district",
    "state_name": "state",
}


def run(ctx: StepContext, layer=None) -> StepResult:
    aoi_area = gpd.GeoSeries([ctx.geometry], crs="EPSG:4326").to_crs(EQUAL_AREA)
    aoi_geom = aoi_area.iloc[0]
    total = aoi_geom.area
    details = {"area_sqkm": round(total / 1e6, 4)}
    files, items, notes, versions = [], [], [], {}

    villages_in = registry.overlap_input("villages")
    if villages_in and villages_in.exists:
        versions["villages"] = input_version(villages_in.path)
        table = overlapping(villages_in, ctx.geometry, aoi_geom, total)
        table = table.rename(columns=VILLAGE_COLUMNS)
        keep = [c for c in VILLAGE_COLUMNS.values() if c in table.columns]
        table = table[keep + ["overlap_ha", "unit_area_ha", "share_of_unit", "share_of_aoi"]]
        _record_table(ctx, table, "villages", files, items)
        details["villages"] = {"count": int(len(table)), "covered_share": _covered(table)}
        details["admin"] = admin_units(table)
    else:
        notes.append("village boundaries missing")
        details["villages"] = {"available": False}

    watersheds_in = registry.overlap_input("watersheds")
    if watersheds_in and watersheds_in.exists:
        versions["watersheds"] = input_version(watersheds_in.readable_path())
        table = overlapping(watersheds_in, ctx.geometry, aoi_geom, total)
        uid_column = next((c for c in ("uid", "UID", "mws_id") if c in table.columns), None)
        keep = [uid_column] if uid_column else []
        table = table[keep + ["overlap_ha", "unit_area_ha", "share_of_unit", "share_of_aoi"]]
        if uid_column and uid_column != "uid":
            table = table.rename(columns={uid_column: "uid"})
        _record_table(ctx, table, "watersheds", files, items)
        details["watersheds"] = {"count": int(len(table)), "covered_share": _covered(table)}
    else:
        notes.append("watershed boundaries missing; carry-over datasets need them")
        details["watersheds"] = {"available": False}

    ctx.aoi.details = details
    ctx.aoi.save(update_fields=["details", "updated_at"])
    return StepResult(
        state=AoiStep.State.SUCCESS if files else AoiStep.State.FAILED,
        message="; ".join(notes),
        summary={"details": details, "inputs": versions},
        files=files,
        stac_items=items,
    )


def overlapping(inp, geometry_4326, aoi_equal_area, aoi_total_m2) -> pd.DataFrame:
    source = inp.readable_path()
    info = pyogrio.read_info(source, layer=inp.layer)
    src_crs = info.get("crs") or "EPSG:4326"
    bbox = tuple(gpd.GeoSeries([geometry_4326], crs="EPSG:4326").to_crs(src_crs).total_bounds)
    units = pyogrio.read_dataframe(source, layer=inp.layer, bbox=bbox)
    if units.crs is None:
        units = units.set_crs(src_crs)
    if units.empty:
        return pd.DataFrame(columns=["overlap_ha", "unit_area_ha", "share_of_unit", "share_of_aoi"])
    units = units.to_crs(EQUAL_AREA)
    units["geometry"] = units.geometry.make_valid()
    unit_area = units.geometry.area
    overlap = units.geometry.intersection(aoi_equal_area).area
    hit = overlap > 0
    table = pd.DataFrame(units.drop(columns="geometry")[hit])
    table["overlap_ha"] = (overlap[hit] / 1e4).round(4)
    table["unit_area_ha"] = (unit_area[hit] / 1e4).round(4)
    table["share_of_unit"] = (overlap[hit] / unit_area[hit]).round(6)
    table["share_of_aoi"] = (overlap[hit] / aoi_total_m2).round(6)
    return table.sort_values("share_of_aoi", ascending=False).reset_index(drop=True)


def admin_units(villages: pd.DataFrame) -> list[dict]:
    """States, districts and tehsils, each with its share of the AOI."""
    columns = [c for c in ("state", "district", "tehsil") if c in villages.columns]
    if not columns:
        return []
    grouped = villages.groupby(columns, dropna=False)["share_of_aoi"].sum().reset_index()
    grouped["share_of_aoi"] = grouped["share_of_aoi"].round(6)
    grouped = grouped.sort_values("share_of_aoi", ascending=False)
    return grouped.where(grouped.notna(), None).to_dict(orient="records")


def _covered(table: pd.DataFrame) -> float:
    # Units do not overlap each other, so their shares add up.
    return round(min(float(table["share_of_aoi"].sum()), 1.0), 6) if len(table) else 0.0


def _record_table(ctx, table, name, files, items):
    out = ctx.path("tables", f"{name}.parquet")
    tmp = ctx.temp_path(out)
    table.to_parquet(tmp, index=False)
    os.replace(tmp, out)
    aoi_file, item = ctx.record(out, registry.OVERLAP_STEP, name, AoiFile.Kind.TABLE)
    files.append(aoi_file)
    items.append(item)

