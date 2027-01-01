"""
mws_lookup: values the base layers hold per micro-watershed (MWS), looked up
for each MWS the AOI overlaps (tables/watersheds.parquet, from aoi_overlap)
and carried over to the AOI. The registry gives each value a rule:

    mean      the same everywhere in the MWS (a depth in mm, a %, an index, a
              number of weeks): each MWS keeps its value; the AOI's is the
              mean of the MWS values weighted by their overlap with the AOI.
    sum       an amount that grows with area (km2 sown): an MWS adds its value
              times share_of_unit, the part of it inside the AOI; the AOI's is
              the sum.
    max       a peak (the strongest fire): the AOI's is the highest of the
              MWS values. It may lie in an MWS's part outside the AOI.
    category  a class: each MWS keeps its class; the AOI gets the % of its
              area in each class.
    multi_category
              several classes per MWS (a JSON object or list; drought
              causes): the AOI gets, for each class, the % of its area whose
              MWS lists it, so these can add up past 100. An empty object is
              an MWS with data and no class.
    none      kept per MWS only.

An MWS with no value is left out of the AOI's; share_of_aoi_with_data says
how much of the AOI the value covers.

Each dataset writes two tables:
    tables/<dataset>_mws.parquet  each MWS's values, as the base layer has them
    tables/<dataset>_aoi.parquet  the AOI's: period, variable, rule, class,
                                  value, unit, mws_with_data,
                                  share_of_aoi_with_data
"""

import json
import os
import re
import sqlite3
from contextlib import closing
from dataclasses import dataclass, field

import geopandas as gpd
import pandas as pd
import pyogrio

from aoi.models import AoiFile, AoiStep
from aoi.steps import StepContext, StepResult
from aoi.steps.clip import input_version

RULES = ("mean", "sum", "max", "category", "multi_category", "none")
UID = "uid"
SHARE_COLUMNS = ["share_of_unit", "share_of_aoi"]
SQL_BATCH = 500


@dataclass
class Lookup:
    """What a reader found: the per-MWS table to write and the same values in
    long form (uid, period, variable, value) for the AOI's."""
    mws_table: pd.DataFrame
    long: pd.DataFrame
    units: dict = field(default_factory=dict)
    missing: list = field(default_factory=list)  # base files not there
    versions: dict = field(default_factory=dict)
    notes: list = field(default_factory=list)


def mws_lookup(ctx: StepContext, layer) -> StepResult:
    path = ctx.folder / "tables" / "watersheds.parquet"
    if not path.exists():
        return StepResult(state=AoiStep.State.FAILED,
                          message="The watershed overlap table is missing: aoi_overlap did not write it")
    watersheds = pd.read_parquet(path)
    if watersheds.empty or UID not in watersheds.columns:
        return StepResult(state=AoiStep.State.SKIPPED, message="The AOI overlaps no micro-watershed")
    watersheds[UID] = watersheds[UID].astype(str)
    shares = unit_shares(watersheds)
    reader = READERS.get(layer.options.get("reader"))
    if reader is None:
        return StepResult(state=AoiStep.State.FAILED,
                          message=f"Unknown mws_lookup reader {layer.options.get('reader')!r}")

    found = reader(ctx, layer, shares.index.tolist())
    notes = list(found.notes)
    if found.missing:
        notes.insert(0, f"base files missing: {', '.join(found.missing)}")
    if found.long.empty or found.long["value"].isna().all():
        state = AoiStep.State.FAILED if found.missing and not found.versions else AoiStep.State.SKIPPED
        if state == AoiStep.State.SKIPPED:
            notes.append("no values for the watersheds the AOI overlaps")
        return StepResult(state=state, message="; ".join(notes), summary={"inputs": found.versions})

    mws_table = found.mws_table.join(shares, on=UID)
    mws_table = mws_table[[UID, *shares.columns, *[c for c in found.mws_table.columns if c != UID]]]
    aoi_table = aoi_values(found.long, shares, rule_for(layer), found.units)

    outputs, files, items = [], [], []
    for suffix, role, table in (("mws", "mws_values", mws_table), ("aoi", "aoi_values", aoi_table)):
        name = f"{layer.id}_{suffix}"
        out = ctx.path("tables", f"{name}.parquet")
        tmp = ctx.temp_path(out)
        table.to_parquet(tmp, index=False)
        os.replace(tmp, out)
        aoi_file, item = ctx.record(out, layer.id, name, AoiFile.Kind.TABLE)
        files.append(aoi_file)
        items.append(item)
        outputs.append({"name": name, "path": aoi_file.path, "role": role, "rows": int(len(table))})
    periods = [p for p in dict.fromkeys(found.long["period"]) if p]
    with_data = found.long.loc[found.long["value"].notna(), UID].nunique()
    if with_data < len(shares):
        notes.append(f"{len(shares) - with_data} of {len(shares)} overlapped watersheds have no values")
    return StepResult(
        state=AoiStep.State.SUCCESS,
        message="; ".join(notes),
        summary={
            "outputs": outputs,
            "inputs": found.versions,
            "mws": int(with_data),
            "periods": [periods[0], periods[-1]] if len(periods) > 1 else periods,
            "period_count": len(periods),
        },
        files=files,
        stac_items=items,
    )


def rule_for(layer):
    """variable -> rule: the ones the registry lists, mean for the rest."""
    named = {}
    for rule in RULES:
        for variable in layer.options.get(rule) or []:
            named[str(variable)] = rule
    return lambda variable: named.get(variable, "mean")


def unit_shares(watersheds: pd.DataFrame) -> pd.DataFrame:
    """overlap_ha, share_of_unit and share_of_aoi per uid. A uid that is several
    features in the watershed layer gets their totals."""
    if not watersheds[UID].duplicated().any():
        return watersheds.set_index(UID)[["overlap_ha", *SHARE_COLUMNS]]
    grouped = watersheds.groupby(UID, sort=False)[["overlap_ha", "unit_area_ha", "share_of_aoi"]].sum()
    grouped["share_of_unit"] = (grouped["overlap_ha"] / grouped["unit_area_ha"]).round(6)
    return grouped[["overlap_ha", *SHARE_COLUMNS]]


def aoi_values(long: pd.DataFrame, shares: pd.DataFrame, rule_of, units: dict) -> pd.DataFrame:
    """The AOI's value of each period and variable; shares is unit_shares()."""
    rows = []
    for (period, variable), group in long.groupby(["period", "variable"], sort=False):
        rule = rule_of(variable)
        if rule == "none":
            continue
        group = group[group["value"].notna()]
        share = shares.loc[group[UID], "share_of_aoi"].to_numpy(dtype="float64")
        covered = float(share.sum())
        base = {"period": period, "variable": variable, "rule": rule, "unit": units.get(variable, ""),
                "mws_with_data": int(len(group)), "share_of_aoi_with_data": round(covered, 6)}
        if rule in ("category", "multi_category"):
            if rule == "category":
                weights = pd.Series(share, index=group["value"].astype(str).to_numpy())
            else:
                held = [_classes_of(v) for v in group["value"]]
                weights = pd.Series([w for w, classes in zip(share, held) for _ in classes],
                                    index=[c for classes in held for c in classes], dtype="float64")
            areas = weights.groupby(level=0).sum()
            for cls in sorted(areas.index, key=_natural):
                rows.append({**base, "class": cls, "value": round(100 * float(areas[cls]), 4)})
            continue
        values = pd.to_numeric(group["value"], errors="coerce").to_numpy(dtype="float64")
        if rule == "sum":
            part = shares.loc[group[UID], "share_of_unit"].to_numpy(dtype="float64")
            value = float((values * part).sum()) if len(values) else None
        elif rule == "max":
            value = float(values[share > 0].max()) if (share > 0).any() else None
        else:
            value = float((values * share).sum() / covered) if covered > 0 else None
        rows.append({**base, "class": None, "value": None if value is None else round(value, 4)})
    columns = ["period", "variable", "rule", "class", "value", "unit", "mws_with_data", "share_of_aoi_with_data"]
    return pd.DataFrame(rows, columns=columns)


def _classes_of(value) -> list[str]:
    """The classes a multi_category value lists: the keys of a JSON object or
    the items of a JSON list."""
    held = json.loads(value) if isinstance(value, str) else value
    if isinstance(held, dict):
        return [str(k) for k in held]
    return [str(k) for k in held or []]


def _natural(text):
    """Sort key putting 2022-6-5 before 2022-6-19."""
    return [(0, int(part), "") if part.isdigit() else (1, 0, part) for part in re.split(r"(\d+)", text)]


# --- Readers ------------------------------------------------------------------

def _table_name(con) -> str:
    row = con.execute("SELECT table_name FROM gpkg_contents WHERE data_type = 'features' LIMIT 1").fetchone()
    if not row:
        raise ValueError("not a GeoPackage with a feature table")
    return row[0]


def gpkg_rows(path, uids, keep) -> pd.DataFrame:
    """The columns keep(name) picks, for the given uids, indexed by uid."""
    uri = f"{path.resolve().as_uri()}?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as con:
        table = _table_name(con)
        names = [r[1] for r in con.execute(f'PRAGMA table_info("{table}")')]
        if UID not in names:
            raise ValueError(f"{path.name} has no uid column")
        columns = [n for n in names if keep(n)]
        select = ", ".join(f'"{c}"' for c in [UID, *columns])
        rows = []
        for i in range(0, len(uids), SQL_BATCH):
            batch = uids[i:i + SQL_BATCH]
            marks = ", ".join("?" * len(batch))
            rows += con.execute(f'SELECT {select} FROM "{table}" WHERE "{UID}" IN ({marks})', batch).fetchall()
    frame = pd.DataFrame(rows, columns=[UID, *columns])
    frame[UID] = frame[UID].astype(str)
    return frame.drop_duplicates(UID, keep="last").set_index(UID)


_PERIOD = re.compile(r"\d{4}[-_]\d")  # 2017_2018 (annual) or 2017-07-01 (fortnightly)


def hydrology(ctx, layer, uids) -> Lookup:
    """Base files with one JSON column per period (computing/mws/generate_hydrology_local.py).
    Running sums (G from DeltaG) start at the first file, so files before the run's
    first year are read too."""
    variables = [str(v) for v in layer.options.get("variables") or []]
    running = {str(k): str(v) for k, v in (layer.options.get("running_sum") or {}).items()}
    unit = str(layer.options.get("unit", ""))
    start, end = ctx.run.start_year, ctx.run.end_year
    found = Lookup(mws_table=pd.DataFrame(), long=pd.DataFrame(), units={v: unit for v in variables})
    totals = {target: {} for target in running}  # target -> uid -> running sum; None once unknown
    broken_by = None
    records = []
    for inp in layer.input_files(None, end):
        ctx.check_cancelled()
        in_run = not start or inp.year is None or inp.year >= start
        if not inp.exists:
            if in_run:
                found.missing.append(inp.name)
            if running and broken_by is None:
                broken_by = inp.name
            for target in totals:
                totals[target] = {uid: None for uid in uids}
            continue
        found.versions[inp.name] = input_version(inp.path)
        frame = gpkg_rows(inp.path, uids, lambda name: bool(_PERIOD.match(name)))
        periods = sorted(frame.columns)
        year_label = f"{inp.year}-{inp.year + 1}" if inp.year else inp.name
        absent = 0
        for uid in uids:
            row = frame.loc[uid] if uid in frame.index else None
            if row is None:
                absent += 1
            for period in periods:
                raw = row[period] if row is not None else None
                values = json.loads(raw) if isinstance(raw, str) and raw else None
                for target, source in running.items():
                    before = totals[target].get(uid, 0.0)
                    have = values is not None and before is not None and values.get(source) is not None
                    totals[target][uid] = before + float(values[source]) if have else None
                if not in_run or values is None:
                    continue
                record = {UID: uid, "year": year_label,
                          "period": period.replace("_", "-") if len(periods) == 1 else period}
                for v in variables:
                    record[v] = totals[v][uid] if v in running else values.get(v)
                records.append(record)
        if in_run and absent:
            found.notes.append(f"{absent} watersheds not in {inp.path.name}")
    if broken_by:
        found.notes.append(
            f"{', '.join(running)} left empty from {broken_by} on: it is a running sum from the first year and {broken_by} is missing")
    if not records:
        return found
    table = pd.DataFrame.from_records(records)
    for v in variables:
        table[v] = pd.to_numeric(table[v], errors="coerce")
    long = table.melt(id_vars=[UID, "period"], value_vars=variables, var_name="variable")
    # Periods first, so the AOI's table and its sheet follow time.
    order = {p: i for i, p in enumerate(dict.fromkeys(table["period"]))}
    long = long.sort_values(["period", "variable"], key=lambda s: s.map(order) if s.name == "period"
                            else s.map({v: i for i, v in enumerate(variables)}), kind="stable")
    if (table["year"] == table["period"]).all():
        table = table.drop(columns="period")
    found.mws_table = table.rename(columns={v: f"{v}_in_{unit}" if unit else v for v in variables})
    found.long = long.reset_index(drop=True)
    return found


def _season_variable(name, year) -> str:
    """drought_labels_2022 -> drought_labels; freq_of_drought_2022_at_threshold_0 ->
    freq_of_drought_at_threshold_0; monthly_rainfall_deviation_2022-6-18 ->
    monthly_rainfall_deviation_06-18."""
    dated = re.fullmatch(rf"(.*)_{year}-(\d{{1,2}})-(\d{{1,2}})", name)
    if dated:
        return f"{dated.group(1)}_{int(dated.group(2)):02d}-{int(dated.group(3)):02d}"
    return re.sub(rf"_{year}(?=_|$)", "", name, count=1)


def drought(ctx, layer, uids) -> Lookup:
    """One file per season (computing/drought/local/mws.py), cut as the tehsil
    drought layer is (computing/drought/drought_local_compute.tehsil_drought):
    its columns, empty drought_labels as "[]", and avg_dryspell. Unlike the
    tehsil cut, an MWS missing from a season is left empty there, not an error."""
    from computing.drought.drought_local_compute import NO_CLASSES, read_season_columns

    found = Lookup(mws_table=pd.DataFrame(), long=pd.DataFrame())
    seasons, melted = {}, []
    for inp in layer.input_files(ctx.run.start_year, ctx.run.end_year):
        ctx.check_cancelled()
        if not inp.exists:
            found.missing.append(inp.name)
            continue
        found.versions[inp.name] = input_version(inp.path)
        frame = read_season_columns(inp.path, uids)
        frame.index = frame.index.astype(str)
        labels = f"drought_labels_{inp.year}"
        if labels in frame.columns:
            frame[labels] = frame[labels].fillna(NO_CLASSES)
        absent = len(set(uids) - set(frame.index))
        if absent:
            found.notes.append(f"{absent} watersheds not in {inp.path.name}")
        frame = frame.reindex(uids)
        seasons[inp.year] = frame
        long = frame.astype(object).rename_axis(UID).reset_index().melt(id_vars=UID, var_name="column")
        long["variable"] = long["column"].map(lambda c, y=inp.year: _season_variable(c, y))
        long["period"] = str(inp.year)
        # Empty values too: the AOI's table then has every column in the file's order.
        melted.append(long[[UID, "period", "variable", "value"]])
    if not seasons:
        return found
    columns = pd.concat(seasons.values(), axis=1)
    dryspell = [f"dryspell_length_{y}" for y in seasons if f"dryspell_length_{y}" in columns.columns]
    if dryspell:
        columns.insert(0, "avg_dryspell", columns[dryspell].astype("float64").mean(axis=1, skipna=False))
        first, last = min(seasons), max(seasons)
        span = str(first) if first == last else f"{first}-{last}"
        avg = columns["avg_dryspell"].dropna()
        melted.append(pd.DataFrame({UID: avg.index, "period": span, "variable": "avg_dryspell",
                                    "value": avg.to_numpy(dtype=object)}))
    found.mws_table = columns.rename_axis(UID).reset_index()
    found.long = pd.concat(melted, ignore_index=True)
    return found


def drought_causality(ctx, layer, uids) -> Lookup:
    """The causality columns of each season's file, as the tehsil drought causality
    layer has them (computing/drought/drought_causality_local.tehsil_causality),
    and drought_year: yes where they are set (more than DROUGHT_YEAR_WEEKS
    moderate + severe weeks), no where the season has week counts but no drought
    year, empty where it has no drought data. For the AOI's values a season
    without a drought year counts as data with no cause."""
    from computing.drought.drought_local_compute import read_season_columns
    from computing.drought.local import mws as drought_mws

    found = Lookup(mws_table=pd.DataFrame(), long=pd.DataFrame())
    seasons, melted = [], []
    for inp in layer.input_files(ctx.run.start_year, ctx.run.end_year):
        ctx.check_cancelled()
        if not inp.exists:
            found.missing.append(inp.name)
            continue
        y = inp.year
        weeks = [f"number_of_weeks_in_moderate_drought_{y}", f"number_of_weeks_in_severe_drought_{y}"]
        causes = [f"severe_moderate_drought_causality_{y}", f"mild_drought_causality_{y}"]
        frame = read_season_columns(inp.path, uids, keep=lambda n: n in weeks or n in causes)
        if not all(c in frame.columns for c in [*weeks, *causes]):
            found.notes.append(f"{inp.path.name} has no drought causality columns: it was made before they were added")
            continue
        found.versions[inp.name] = input_version(inp.path)
        frame.index = frame.index.astype(str)
        absent = len(set(uids) - set(frame.index))
        if absent:
            found.notes.append(f"{absent} watersheds not in {inp.path.name}")
        frame = frame.reindex(uids)
        has_data = frame[weeks].notna().all(axis=1)
        drought_year = pd.Series("no", index=frame.index, dtype=object)
        drought_year[frame[causes[0]].notna()] = "yes"
        drought_year = drought_year.where(has_data)
        season = pd.DataFrame({f"drought_year_{y}": drought_year}, index=frame.index)
        for name in causes:
            season[name] = frame[name].astype(object).where(frame[name].notna(), None)
        seasons.append(season)
        values = {"drought_year": drought_year}
        for name in causes:
            values[name.removesuffix(f"_{y}")] = frame[name].astype(object).where(
                frame[name].notna(), "{}").where(has_data)
        for variable, value in values.items():
            melted.append(pd.DataFrame({UID: frame.index, "period": str(y), "variable": variable,
                                        "value": value.to_numpy(dtype=object)}))
    if not seasons:
        return found
    found.mws_table = pd.concat(seasons, axis=1).rename_axis(UID).reset_index()
    found.long = pd.concat(melted, ignore_index=True)
    if found.long["value"].isna().all():
        found.long = pd.DataFrame()
    return found


BBOX_MARGIN = 0.005  # degrees: the layers' watershed edges differ a little


def columns(ctx, layer, uids) -> Lookup:
    """One file for all years, a column per value (forest fire, forest fringes,
    trees in grassland). Only the columns the registry gives a rule are read, so
    each needs one, a mean too. The file is found by place, not by uid: its
    FlatGeobuf twin has a spatial index and no other."""
    (inp,) = layer.input_files()
    found = Lookup(mws_table=pd.DataFrame(), long=pd.DataFrame())
    if not inp.exists:
        found.missing.append(inp.name)
        return found
    source = inp.readable_path()
    found.versions[inp.name] = input_version(source)
    info = pyogrio.read_info(source)
    wanted = [str(c) for rule in RULES for c in layer.options.get(rule) or []]
    absent = [c for c in (UID, *wanted) if c not in info["fields"]]
    if absent:
        raise ValueError(f"{source.name} has no column {', '.join(absent)}")
    near = gpd.GeoSeries([ctx.geometry.buffer(BBOX_MARGIN)], crs="EPSG:4326")
    bbox = tuple(near.to_crs(info.get("crs") or "EPSG:4326").total_bounds)
    # With the geometry: without it GDAL 3.6 finds nothing in a FlatGeobuf by bbox.
    frame = pd.DataFrame(pyogrio.read_dataframe(source, bbox=bbox, columns=[UID, *wanted]).drop(columns="geometry"))
    frame[UID] = frame[UID].astype(str)
    frame = frame[frame[UID].isin(uids)].drop_duplicates(UID, keep="last")
    if frame.empty:
        return found
    ordered = [c for c in info["fields"] if c in wanted]
    found.mws_table = frame.set_index(UID)[ordered].reindex(uids).rename_axis(UID).reset_index()
    found.long = found.mws_table.melt(id_vars=UID, var_name="variable").assign(period="")
    unit = layer.options.get("unit") or ""  # one for all, or {column: unit}
    found.units = {str(k): str(v) for k, v in unit.items()} if isinstance(unit, dict) else {c: unit for c in ordered}
    return found


READERS = {"hydrology": hydrology, "drought": drought, "drought_causality": drought_causality, "columns": columns}
