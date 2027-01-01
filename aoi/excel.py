"""
The AOI's Excel summary (outputs/aoi_summary.xlsx), written by aoi_finalize
from what the run produced:

    aoi            the AOI's facts
    datasets       each dataset's state and message
    admin          states, districts and tehsils, with their share of the AOI
    villages, mws  the villages and micro-watersheds it overlaps, with shares
    <layer>        class areas (ha and % of the AOI) of a categorical raster,
                   one column per year or file
    <layer> AOI    a watershed lookup's values for the AOI (aoi/steps/lookup.py),
                   one column per period (one row, when there are many periods)
    <layer>        a table computed for the AOI itself (aoi/steps/derived.py),
                   one row per year
    raster_stats   pixel statistics of every raster
    <layer>        attributes of a vector layer's features inside the AOI,
                   with each feature's area (ha) or length (km) inside it
"""

import os
import re

import geopandas as gpd
import pandas as pd
from openpyxl.utils import get_column_letter
from pyproj import Geod

from aoi import registry

MAX_ROWS = 1_000_000  # Excel's limit is 1,048,576
_GEOD = Geod(ellps="WGS84")
_BAD_SHEET_CHARS = re.compile(r"[\[\]:*?/\\]")
DATASET_STEPS = (registry.OVERLAP_STEP, registry.FINALIZE_STEP)


def build(aoi, steps, folder, out_path) -> list[str]:
    """Write the workbook to out_path; returns its sheet names."""
    layers = registry.aoi_layers()
    aoi_ha = aoi.area_sqkm * 100
    sheets = [("aoi", _facts(aoi)), ("datasets", _datasets(steps, layers))]
    sheets += _overlap(aoi, folder)
    raster_stats, vector_sheets = [], []
    for step in steps:
        if step.dataset in DATASET_STEPS:
            continue
        outputs = (step.result or {}).get("summary", {}).get("outputs", [])
        layer = layers.get(step.dataset)
        rasters = [o for o in outputs if o.get("path", "").startswith("rasters/")]
        for o in rasters:
            raster_stats.append({
                "dataset": step.dataset, "file": o["name"], "year": o.get("year"),
                "bands": o.get("bands"), "pixels_in_aoi": o.get("pixels"),
                "band1_min": o.get("min"), "band1_max": o.get("max"), "band1_mean": o.get("mean"),
            })
        categorical = [o for o in rasters if o.get("class_areas")]
        if categorical:
            sheets.append((step.dataset, _class_table(categorical, layer, aoi_ha)))
        # The watersheds' own values (role mws_values) stay out: the workbook is
        # about the AOI, and they are only what its value is weighted from.
        for o in outputs:
            if o.get("role") == "aoi_values" and (folder / o["path"]).exists():
                sheets.append((f"{step.dataset} AOI", _lookup_aoi_table(folder / o["path"])))
        tables = [o for o in outputs if o.get("role") == "table" and (folder / o["path"]).exists()]
        for o in tables:
            name = o["name"] if len(tables) == 1 else f"{step.dataset} {o['name']}"
            sheets.append((name, pd.read_parquet(folder / o["path"])))
        for o in outputs:
            if o.get("path", "").startswith("vectors/"):
                vector_sheets.append((step.dataset if len(outputs) == 1 else o["name"], folder / o["path"]))
    if raster_stats:
        sheets.append(("raster_stats", pd.DataFrame(raster_stats)))
    for name, path in vector_sheets:
        sheets.append((name, _vector_table(path)))

    tmp = out_path.with_name(f".{out_path.name}.tmp")
    used, titles = set(), []
    try:
        with pd.ExcelWriter(tmp, engine="openpyxl") as writer:
            for name, frame in sheets:
                title = _sheet_name(name, used)
                frame.head(MAX_ROWS).to_excel(writer, sheet_name=title, index=False)
                _tidy(writer.sheets[title], frame)
                titles.append(title)
        os.replace(tmp, out_path)
    finally:
        tmp.unlink(missing_ok=True)
    return titles


def _facts(aoi) -> pd.DataFrame:
    details = aoi.details or {}
    villages = details.get("villages", {})
    watersheds = details.get("watersheds", {})
    rows = [
        ("uid", aoi.uid),
        ("name", aoi.name),
        ("project", aoi.project.uid if aoi.project_id else "(none)"),
        ("visibility", aoi.visibility),
        ("area_sqkm", aoi.area_sqkm),
        ("area_ha", round(aoi.area_sqkm * 100, 4)),
        ("bbox_west_south_east_north", ", ".join(str(v) for v in aoi.bbox)),
        ("polygons", aoi.n_parts),
        ("vertices", aoi.n_vertices),
        ("registered", aoi.created_at.isoformat()),
        ("villages_overlapped", villages.get("count", "")),
        ("share_inside_villages", villages.get("covered_share", "")),
        ("mws_overlapped", watersheds.get("count", "")),
        ("share_inside_mws", watersheds.get("covered_share", "")),
    ]
    return pd.DataFrame(rows, columns=["field", "value"]).astype({"value": str})


def _datasets(steps, layers) -> pd.DataFrame:
    rows = []
    for step in steps:
        if step.dataset == registry.FINALIZE_STEP:
            continue
        layer = layers.get(step.dataset)
        outputs = (step.result or {}).get("summary", {}).get("outputs", [])
        rows.append({
            "dataset": step.dataset,
            "title": layer.title if layer else "Villages and watersheds overlapped",
            "state": step.state,
            "files": len(outputs) if layer else len((step.result or {}).get("asset_id", [])),
            "message": step.message,
        })
    return pd.DataFrame(rows)


def _overlap(aoi, folder) -> list:
    sheets = []
    admin = (aoi.details or {}).get("admin") or []
    if admin:
        sheets.append(("admin", pd.DataFrame(admin)))
    for name, sheet in (("villages", "villages"), ("watersheds", "mws")):
        path = folder / "tables" / f"{name}.parquet"
        if path.exists():
            sheets.append((sheet, pd.read_parquet(path)))
    return sheets


def _class_table(outputs, layer, aoi_ha) -> pd.DataFrame:
    """One row per class; area (ha) and % of the AOI per year or file."""
    # Columns: "area_ha" for one file; for several "area_ha 2017_2018", the
    # file name less the part all of them start with (lulc_v4_).
    names = [o["name"] for o in outputs]
    shared = os.path.commonprefix(names)
    shared = shared[:shared.rfind("_") + 1]
    columns = {name: name[len(shared):] if len(names) > 1 else "" for name in names}
    table = {}
    for o in outputs:
        for row in o["class_areas"]:
            table.setdefault(row["class"], {})[o["name"]] = row["area_ha"]
    rows = []
    for code in sorted(table):
        row = {"class": code}
        if layer and layer.classes:
            row["class_name"] = layer.classes.get(int(code), "") if float(code).is_integer() else ""
        for o in outputs:
            label = columns[o["name"]]
            area = table[code].get(o["name"], 0.0)
            row[f"area_ha {label}".strip()] = area
        for o in outputs:
            label = columns[o["name"]]
            area = table[code].get(o["name"], 0.0)
            row[f"% of AOI {label}".strip()] = round(100 * area / aoi_ha, 3) if aoi_ha else None
        rows.append(row)
    return pd.DataFrame(rows)


def _lookup_aoi_table(path, max_columns=40) -> pd.DataFrame:
    """One row per variable, one column per period; turned round when there
    are more periods than max_columns (fortnights). A category's cell lists
    its classes with their % of the AOI: "2022-6-19 (97.6%)"."""
    long = pd.read_parquet(path)
    if long.empty:
        return long
    long["label"] = [f"{v} ({u})" if u and not v.endswith(f"_in_{u}") else str(v)
                     for v, u in zip(long["variable"], long["unit"])]
    periods = list(dict.fromkeys(long["period"]))
    labels = list(dict.fromkeys(long["label"]))
    rules = long.drop_duplicates("label").set_index("label")["rule"]
    coverage = long.groupby("period", sort=False)["share_of_aoi_with_data"].max().reindex(periods)
    category = long["rule"].isin(("category", "multi_category"))
    if category.any():
        classes = long[category]
        text = [f"{c} ({v:.1f}%)" for c, v in zip(classes["class"], classes["value"])]
        joined = classes.assign(value=text).groupby(["period", "label"], sort=False)["value"].agg("; ".join)
        long = pd.concat([long[~category].astype({"value": object}), joined.reset_index()], ignore_index=True)
    wide = long.pivot(index="label", columns="period", values="value").reindex(index=labels, columns=periods)
    wide.loc["% of the AOI with data"] = (coverage * 100).round(2)
    if len(periods) > max_columns:
        return wide.T.rename_axis(None, axis=1).rename_axis("period").reset_index()
    # One value for all years has no period.
    table = wide.rename(columns={"": "value"}).rename_axis(None, axis=1).rename_axis("variable").reset_index()
    table.insert(1, "rule", table["variable"].map(rules).fillna(""))
    return table


def _vector_table(path) -> pd.DataFrame:
    frame = gpd.read_file(path, engine="pyogrio")
    kinds = frame.geometry.geom_type.fillna("").str.replace("Multi", "")
    if (kinds == "Polygon").any():
        frame["area_ha_in_aoi"] = [
            round(abs(_GEOD.geometry_area_perimeter(g)[0]) / 1e4, 4) if k == "Polygon" else None
            for g, k in zip(frame.geometry, kinds)
        ]
    if (kinds == "LineString").any():
        frame["length_km_in_aoi"] = [
            round(_GEOD.geometry_length(g) / 1000, 4) if k == "LineString" else None
            for g, k in zip(frame.geometry, kinds)
        ]
    if (kinds == "Point").any():
        frame["longitude"] = [g.x if k == "Point" else None for g, k in zip(frame.geometry, kinds)]
        frame["latitude"] = [g.y if k == "Point" else None for g, k in zip(frame.geometry, kinds)]
    table = pd.DataFrame(frame.drop(columns="geometry"))
    # Excel cannot hold timezone-aware datetimes or nested values.
    for column in table.columns:
        if isinstance(table[column].dtype, pd.DatetimeTZDtype):
            table[column] = table[column].dt.tz_localize(None)
        elif table[column].dtype == object:
            table[column] = table[column].map(
                lambda v: v if v is None or isinstance(v, (str, int, float, bool)) else str(v)
            )
    return table


def _sheet_name(name, used) -> str:
    base = _BAD_SHEET_CHARS.sub("_", str(name))[:31] or "sheet"
    title, n = base, 2
    while title.lower() in used:
        suffix = f"_{n}"
        title = base[: 31 - len(suffix)] + suffix
        n += 1
    used.add(title.lower())
    return title


def _tidy(sheet, frame) -> None:
    sheet.freeze_panes = "A2"
    for index, column in enumerate(frame.columns, start=1):
        sample = [len(str(column))] + [len(str(v)) for v in frame[column].head(200)]
        sheet.column_dimensions[get_column_letter(index)].width = min(max(sample) + 2, 60)
