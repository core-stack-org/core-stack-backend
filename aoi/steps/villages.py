"""
village_data: the backend's village datasets for the villages an AOI
overlaps, Mission Antyodaya 2020 (computing/misc/antyodaya) and the 20th
livestock census (computing/misc/livestocks), carried to the AOI by the rules
the user chose on 2026-12-22 (to be discussed again when finalizing):

    counts and hectares    split by the share of the village inside the AOI
    yes/no answers         the number of villages answering yes
    other answers          the number of villages giving each answer
    ratio indicators       recomputed from the split counts (the backend's
                           normalize() is the plain ratio, held to 0-1)
    other indicators and   averaged, weighted by the village's area inside
    theme scores           the AOI
    High/Medium/Low        the percent of the AOI in each class

Two findings in the 2020 file shape the rules: its gp_* columns hold each
village's own number, not the panchayat's (in 98% of panchayats of two or
more villages they differ between villages), so they are counts like any
other; and its NREGA budget and expenditure mix rupees and lakhs, so they are
not added up and the indicator built on them is averaged.

Villages are joined by id as the backend joins them (Antyodaya on
village_id, the livestock census on pc11_village_id = village_code). A
village's share inside the AOI is its area inside over the area of all its
parts, in EPSG:6933 as aoi_overlap measures. The CSVs are read through the
backend's SQLite sidecar, kept in the AOI's own data folder.
"""

import fcntl
import re
from pathlib import Path

import geopandas as gpd
import numpy as np
import pandas as pd
import pyogrio
from django.conf import settings

from aoi import registry
from aoi.models import AoiStep
from aoi.steps import StepContext, StepResult
from aoi.steps.clip import _result, input_version
from aoi.steps.derived import write_table, write_vector

EQUAL_AREA = "EPSG:6933"
VILLAGE_COLUMNS = ["village_id", "pc11_village_id", "NAME", "TEHSIL", "district_name", "state_name"]

# Antyodaya 2020 raw columns that hold answers in words (the rest are numbers).
ANSWERS = (
    "availability_of_fpos_pacs", "availability_of_public_information_board",
    "availablility_hours_of_domestic_electricity", "availability_of_internal_pucca_road",
    "availability_of_public_transport", "availability_of_piped_tap_water",
    "availability_of_drainage_system", "availability_of_livestock_extension_services",
    "availability_of_major_source_of_irrigation", "availability_of_market",
)
# Rupees in some villages and lakhs in others.
MONEY = ("total_approved_labour_budget_for_year", "total_expenditure_approved_under_nrm_labour_budget_during_yr")
YES_NO_PREFIXES = ("is_", "availability_of_")


def raw_kind(column: str) -> str:
    """How an Antyodaya raw column is carried to the AOI."""
    if column in ANSWERS:
        return "answers"
    if column in MONEY:
        return "money"
    if column.startswith(YES_NO_PREFIXES):
        return "yes_no"
    if column.endswith("_in_hac"):
        return "hectares"
    return "count"


# --- Villages -----------------------------------------------------------------------

def aoi_villages(ctx: StepContext, key: str) -> gpd.GeoDataFrame:
    """One row per village the AOI overlaps (per shape where it has no `key`):
    its part inside the AOI, area_in_aoi_ha, village_area_ha (all its parts),
    share_inside and share_of_aoi."""
    source = registry.overlap_input("villages")
    path = source.readable_path()
    crs = pyogrio.read_info(path, layer=source.layer).get("crs") or "EPSG:4326"
    bbox = tuple(gpd.GeoSeries([ctx.geometry], crs="EPSG:4326").to_crs(crs).total_bounds)
    units = pyogrio.read_dataframe(path, layer=source.layer, bbox=bbox, columns=VILLAGE_COLUMNS)
    if units.crs is None:
        units = units.set_crs(crs)
    aoi_eq = gpd.GeoSeries([ctx.geometry], crs="EPSG:4326").to_crs(EQUAL_AREA).iloc[0]
    eq = units.to_crs(EQUAL_AREA)
    eq["geometry"] = eq.geometry.make_valid()
    inside = eq.geometry.intersection(aoi_eq)
    eq["area_in_aoi_ha"] = inside.area / 1e4
    eq["part_area_ha"] = eq.geometry.area / 1e4
    eq["geometry"] = inside
    eq = eq[eq["area_in_aoi_ha"] > 0]
    if eq.empty:
        return gpd.GeoDataFrame(eq, crs=EQUAL_AREA).to_crs("EPSG:4326")

    keyed, loose = eq[eq[key].notna()], eq[eq[key].isna()]
    # The whole village: all its parts, those outside the AOI's box too.
    ids = sorted({int(v) for v in keyed[key]})
    whole = {}
    if ids:
        parts = pyogrio.read_dataframe(path, layer=source.layer, columns=[key],
                                       where=f"{key} IN ({', '.join(str(i) for i in ids)})")
        parts = (parts.set_crs(crs) if parts.crs is None else parts).to_crs(EQUAL_AREA)
        parts["area"] = parts.geometry.make_valid().area / 1e4
        whole = parts.groupby(parts[key].astype("int64"))["area"].sum().to_dict()
    rows = []
    for value, group in keyed.groupby(keyed[key].astype("int64")):
        first = group.iloc[0]
        rows.append({**{c: first[c] for c in VILLAGE_COLUMNS}, key: int(value),
                     "area_in_aoi_ha": group["area_in_aoi_ha"].sum(),
                     "village_area_ha": whole.get(int(value), group["part_area_ha"].sum()),
                     "geometry": group.geometry.unary_union})
    for _, part in loose.iterrows():
        rows.append({**{c: part[c] for c in VILLAGE_COLUMNS}, "area_in_aoi_ha": part["area_in_aoi_ha"],
                     "village_area_ha": part["part_area_ha"], "geometry": part.geometry})
    villages = gpd.GeoDataFrame(rows, geometry="geometry", crs=EQUAL_AREA)
    villages["share_inside"] = (villages["area_in_aoi_ha"] / villages["village_area_ha"]).clip(upper=1.0)
    villages["share_of_aoi"] = villages["area_in_aoi_ha"] * 1e4 / aoi_eq.area
    for column in ("area_in_aoi_ha", "village_area_ha"):
        villages[column] = villages[column].round(4)
    villages = villages.rename(columns={"NAME": "village_name", "TEHSIL": "tehsil",
                                        "district_name": "district", "state_name": "state"})
    return villages.sort_values("share_of_aoi", ascending=False).reset_index(drop=True).to_crs("EPSG:4326")


def sidecar_rows(csv_path: Path, table: str, key: str, values, columns=None) -> pd.DataFrame:
    """The CSV rows whose `key` is in values, through the backend's SQLite
    sidecar, built once (under a lock) in the AOI's data folder."""
    from utilities.pipelines.tabular import CSVSQLiteSidecar, csv_header

    cache = Path(settings.AOI_DATA_DIR) / "cache"
    cache.mkdir(parents=True, exist_ok=True)
    sidecar = CSVSQLiteSidecar(csv_path, table_name=table, key_columns=(key,),
                               sidecar_path=cache / f"{csv_path.name}.sqlite",
                               source_columns=tuple(columns or csv_header(csv_path)))
    with open(cache / f"{csv_path.name}.lock", "w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if not sidecar.is_fresh():
            sidecar.materialize()
    return sidecar.fetch_by_values(key, list(values))


def _join(villages, rows, village_key, source_key):
    from utilities.pipelines.schema import STATUS_MATCHED, STATUS_NO_DATA, STATUS_NO_VILLAGE_ID

    duplicates = int(rows[source_key].duplicated().sum())
    rows = rows.drop_duplicates(subset=[source_key]).copy()
    rows["_matched"] = True
    joined = villages.merge(rows, how="left", left_on=village_key, right_on=source_key,
                            suffixes=("", "_source"))
    joined["status"] = np.where(joined[village_key].isna(), STATUS_NO_VILLAGE_ID,
                                np.where(joined["_matched"].fillna(False).astype(bool), STATUS_MATCHED, STATUS_NO_DATA))
    return gpd.GeoDataFrame(joined.drop(columns="_matched"), geometry="geometry", crs=villages.crs), duplicates


def _coverage(joined) -> dict:
    from utilities.pipelines.schema import STATUS_MATCHED, STATUS_NO_VILLAGE_ID

    by = joined.groupby("status")["share_of_aoi"]
    return {
        "villages": int(len(joined)),
        "villages_with_data": int((joined["status"] == STATUS_MATCHED).sum()),
        "pct_of_aoi_with_data": round(100 * float(by.sum().get(STATUS_MATCHED, 0.0)), 2),
        "villages_without_id": int((joined["status"] == STATUS_NO_VILLAGE_ID).sum()),
        "pct_of_aoi_without_id": round(100 * float(by.sum().get(STATUS_NO_VILLAGE_ID, 0.0)), 2),
        "pct_of_aoi_in_no_village": round(100 * max(0.0, 1 - float(joined["share_of_aoi"].sum())), 2),
    }


def _coverage_note(c: dict, what: str) -> str:
    note = (f"{c['villages_with_data']} of {c['villages']} villages have {what}, "
            f"{c['pct_of_aoi_with_data']:.0f}% of the AOI")
    if c["villages_without_id"]:
        note += (f"; {c['villages_without_id']} ({c['pct_of_aoi_without_id']:.0f}% of the AOI) have no census id "
                 "in the admin file")
    return note


def _split_sum(data, column) -> float | None:
    values = pd.to_numeric(data[column], errors="coerce")
    known = values.notna()
    return None if not known.any() else float((values[known] * data.loc[known, "share_inside"]).sum())


def _weighted_mean(data, column) -> float | None:
    values = pd.to_numeric(data[column], errors="coerce")
    known = values.notna() & (data["area_in_aoi_ha"] > 0)
    if not known.any():
        return None
    return float(np.average(values[known], weights=data.loc[known, "area_in_aoi_ha"]))


def _round(value, digits=4):
    return None if value is None else round(value, digits)


# --- The step --------------------------------------------------------------------------

def village_data(ctx: StepContext, layer) -> StepResult:
    (source,) = layer.input_files()
    villages_in = registry.overlap_input("villages")
    missing = [f.name for f in (source, villages_in) if f is None or not f.exists]
    if missing:
        return _result(layer, [], missing, [], {})
    versions = {source.name: input_version(source.path), "villages": input_version(villages_in.path)}
    kind = layer.options["source"]
    ctx.check_cancelled()
    if kind == "antyodaya":
        return _antyodaya(ctx, layer, source.path, versions)
    return _livestock(ctx, layer, source.path, versions)


def _finish(ctx, layer, joined, tables, message, versions, summary):
    files, items, outputs = [], [], []
    for name, sheet, table in tables:
        output, aoi_file, item = write_table(ctx, layer, name, table, sheet=sheet)
        outputs.append(output)
        files.append(aoi_file)
        items.append(item)
    stats = {"features": int(len(joined)), **summary}
    aoi_file, item = write_vector(ctx, layer, joined, stats)
    outputs.insert(0, {"name": layer.id, "path": aoi_file.path, **stats})
    return StepResult(state=AoiStep.State.SUCCESS, message=message,
                      summary={"outputs": outputs, "inputs": versions},
                      files=[aoi_file, *files], stac_items=[item, *items])


def _antyodaya(ctx, layer, csv_path, versions):
    from computing.misc.antyodaya.pipeline import CONFIG_PATH
    from utilities.pipelines import load_config
    from utilities.pipelines.outputs import slug
    from utilities.pipelines.schema import STATUS_MATCHED
    from utilities.pipelines.tabular import csv_header

    config = load_config(CONFIG_PATH)
    mapping = load_config(Path(settings.BASE_DIR) / config["sources"]["mapping_yaml"])
    keys = config["keys"]
    villages = aoi_villages(ctx, keys["admin_join_key"])
    if villages.empty:
        return StepResult(state=AoiStep.State.SKIPPED, message="The AOI overlaps no village")
    ids = villages[keys["admin_join_key"]].dropna().astype("int64").tolist()
    rows = sidecar_rows(Path(csv_path), config["name"], keys["source_join_key"], ids)
    joined, duplicates = _join(villages, rows, keys["admin_join_key"], keys["source_join_key"])
    data = joined[joined["status"] == STATUS_MATCHED]
    coverage = _coverage(joined)

    header = csv_header(csv_path)
    validation = config["validation"]
    # The backend drops the CSV's own admin names when it joins (_merge_admin_antyodaya).
    location = set(config["source_location_columns"]) | {keys["source_join_key"], keys["source_unique_key"],
                                                         "state_name", "district_name", "sub_district_name"}
    clusters = [c for c in header if c.endswith(validation["category_cluster_suffix"])]
    features = [c for c in header if c.endswith(validation["feature_value_suffix"])]
    raw = [c for c in header if c not in location and not c.endswith(
        (validation["category_cluster_suffix"], validation["category_value_suffix"], validation["feature_value_suffix"]))]

    titles, labels, theme_of, used_by, ratios = {}, {}, {}, {}, {}
    for entry in mapping.get("categories", []):
        title = str(entry["category"]).strip()
        titles[slug(title)] = title
        # Its columns' stem, which the title does not always give ("Farm
        # Employment" is livelihoods_employment).
        for stem in re.findall(r"CATEGORY::(\w+?)_category\b", str(entry.get("raw_to_category_maps", ""))):
            titles[stem] = title
        for item in entry.get("constituent_features", []) or []:
            name, _, label = str(item).partition("::")
            column = name.removesuffix("_feature") + validation["feature_value_suffix"]
            labels[column], theme_of[column] = label, title
        for column in entry.get("raw_columns_used", []) or []:
            used_by.setdefault(column, []).append(title)
        for line in str(entry.get("calculations_formulae", "")).splitlines():
            m = re.match(r"CALC::(\w+)_feature := normalize\((\w+) / (\w+)\)", line.strip())
            if m and all(c in raw and raw_kind(c) == "count" for c in m.group(2, 3)):
                ratios[m.group(1) + validation["feature_value_suffix"]] = (m.group(2), m.group(3))

    themes = []
    for column in clusters:
        stem = column.removesuffix(validation["category_cluster_suffix"])
        classes = data[column].astype(str).str.upper()
        share = {c: 100 * float(data.loc[classes == c, "share_of_aoi"].sum()) for c in ("HIGH", "MEDIUM", "LOW")}
        themes.append({"theme": titles.get(stem, stem), "score": _round(_weighted_mean(data, stem + validation["category_value_suffix"])),
                       "high_pct_of_aoi": round(share["HIGH"], 2), "medium_pct_of_aoi": round(share["MEDIUM"], 2),
                       "low_pct_of_aoi": round(share["LOW"], 2),
                       "no_data_pct_of_aoi": round(max(0.0, 100 - sum(share.values())), 2)})

    indicators = []
    for column in features:
        if column in ratios:
            top, bottom = (_split_sum(data, c) for c in ratios[column])
            value = None if not bottom else min(1.0, max(0.0, top / bottom))
            rule = f"{ratios[column][0]} / {ratios[column][1]}, from the split counts"
        else:
            value, rule = _weighted_mean(data, column), "village values averaged, weighted by area in the AOI"
        indicators.append({"theme": theme_of.get(column), "indicator": column, "label": labels.get(column),
                           "rule": rule, "value": _round(value),
                           "villages_with_data": int(pd.to_numeric(data[column], errors="coerce").notna().sum())})

    survey = []
    for column in raw:
        how = raw_kind(column)
        known = data[column].notna()
        value, answers = None, None
        if how in ("count", "hectares"):
            value, rule = _round(_split_sum(data, column), 3), "split by the share of each village inside the AOI"
        elif how == "yes_no":
            value, rule = float((pd.to_numeric(data[column], errors="coerce") == 1).sum()), "villages answering yes"
        elif how == "answers":
            counts = data.loc[known, column].astype(str).value_counts()
            answers = "; ".join(f"{k}: {v}" for k, v in counts.items()) or None
            rule = "villages giving each answer"
        else:
            rule = "not added up: the file mixes rupees and lakhs"
        survey.append({"themes": ", ".join(used_by.get(column, [])) or None, "column": column, "kind": how,
                       "rule": rule, "value": value, "answers": answers, "villages_with_data": int(known.sum())})

    notes = [_coverage_note(coverage, "Antyodaya data")]
    if duplicates:
        notes.append(f"{duplicates} village ids have two rows in the file: the first is used")
    return _finish(ctx, layer, joined,
                   [(f"{layer.id}_themes", "themes", pd.DataFrame(themes)),
                    (f"{layer.id}_indicators", "indicators", pd.DataFrame(indicators)),
                    (f"{layer.id}_survey", "survey", pd.DataFrame(survey))],
                   "; ".join(notes), versions, coverage)


def _livestock(ctx, layer, csv_path, versions):
    from computing.misc.livestocks.pipeline import CONFIG_PATH, _derive_livestock_metrics
    from utilities.pipelines import load_config
    from utilities.pipelines.schema import STATUS_MATCHED

    config = load_config(CONFIG_PATH)
    schema = load_config(Path(settings.BASE_DIR) / config["sources"]["schema_yaml"])
    keys = config["keys"]
    villages = aoi_villages(ctx, keys["admin_join_key"])
    if villages.empty:
        return StepResult(state=AoiStep.State.SKIPPED, message="The AOI overlaps no village")
    ids = villages[keys["admin_join_key"]].dropna().astype("int64").tolist()
    rows = sidecar_rows(Path(csv_path), config["name"], keys["source_join_key"], ids,
                        columns=config["metrics"]["sidecar_columns"])
    rows = _derive_livestock_metrics(rows, schema)
    joined, _ = _join(villages, rows, keys["admin_join_key"], keys["source_join_key"])
    data = joined[joined["status"] == STATUS_MATCHED]
    coverage = _coverage(joined)

    totals = []
    for group, animals in schema.get("livestock", {}).items():
        for animal, fields in animals.items():
            totals.append({"group": group, "animal": animal,
                           **{part: _round(_split_sum(data, fields[part]), 2) for part in ("male", "female", "total")}})
    for metric, spec in schema.get("derived_metrics", {}).items():
        totals.append({"group": "total", "animal": spec.get("label", metric), "male": None, "female": None,
                       "total": _round(_split_sum(data, metric), 2)})
    message = (_coverage_note(coverage, "livestock census data")
               + "; counts split by the share of each village inside the AOI")
    return _finish(ctx, layer, joined, [(f"{layer.id}_totals", None, pd.DataFrame(totals))],
                   message, versions, coverage)
