"""mws_lookup: hydrology and drought values of the watersheds an AOI overlaps."""

import json

import geopandas as gpd
import numpy as np
import pandas as pd
import rasterio
from django.test import TestCase
from rasterio.transform import from_origin
from shapely.geometry import box

from aoi import data, excel, orchestration, registry
from aoi.executor import execute_step
from aoi.models import AoiStep
from aoi.steps import lookup
from aoi.tests.helpers import TEST_REGISTRY, TempDataMixin, square
from aoi.tests.test_steps import make_aoi
from aoi.auth import user_for_google_identity

LOOKUP_REGISTRY = TEST_REGISTRY.replace("overlap:", """  - id: hydrological_annual
    title: Water balance, annual
    category: water
    aoi:
      method: mws_lookup
      reader: hydrology
      unit: mm
      variables: [Precipitation, DeltaG, G]
      running_sum: {G: DeltaG}
    inputs:
      - path: base_layers/hydrology/annual/hydrology_annual_{year}_{next_year}.gpkg
        years: 2017-2019
  - id: fortnight_hydrology
    title: Water balance, fortnightly
    category: water
    aoi:
      method: mws_lookup
      reader: hydrology
      unit: mm
      variables: [DeltaG, G]
      running_sum: {G: DeltaG}
    inputs:
      - path: base_layers/hydrology/fortnightly/hydrology_fortnightly_{year}_{next_year}.gpkg
        years: 2017-2018
  - id: croppingdrought_kharif
    title: Drought
    category: climate
    aoi:
      method: mws_lookup
      reader: drought
      sum: [kharif_cropped_sqkm]
      category: [monsoon_onset]
      none: [drought_labels]
    inputs:
      - path: base_layers/drought/drought_mws_{year}.gpkg
        years: 2020-2021
  - id: drought_causality
    title: Drought causality
    category: climate
    aoi:
      method: mws_lookup
      reader: drought_causality
      category: [drought_year]
      multi_category: [severe_moderate_drought_causality, mild_drought_causality]
    inputs:
      - path: base_layers/drought/drought_mws_{year}.gpkg
        years: 2020-2021
overlap:""", 1)

# Causes of the drought windows (computing/drought/local/mws.py causality_columns).
RAIN = "moderate: scanty rain; VCI severe, MAI severe, area sown normal"
SPELL = "severe: dry spell; VCI severe, MAI severe, area sown severe"
MILD = "mild: SPI; VCI normal, MAI moderate, area sown normal"
# Per season: (moderate weeks, severe weeks, severe+moderate causes, mild causes)
# of 12_1 and 12_2. 2020: 12_1 a drought year (7 weeks), 12_2 not. 2021: 12_1
# has no drought data, 12_2 a drought year.
CAUSALITY = {
    2020: [(4, 3, {RAIN: 3, SPELL: 2}, {}), (1, 0, None, None)],
    2021: [(None, None, None, None), (3, 4, {RAIN: 4}, {MILD: 2})],
}

# DeltaG per year of the two watersheds: G is their running sum from 2017.
DELTA_G = {"12_1": [10.0, 20.0, 30.0], "12_2": [1.0, 2.0, 3.0]}


def write_gpkg(path, columns: dict, uids):
    path.parent.mkdir(parents=True, exist_ok=True)
    frame = gpd.GeoDataFrame({"uid": uids, **columns},
                             geometry=[box(0, 0, 1, 1)] * len(uids), crs="EPSG:4326")
    frame.to_file(path, layer=path.stem, driver="GPKG")


def balance(delta_g, g_from_file):
    # The base files restart G every year: G here is that year's DeltaG.
    return json.dumps({"Precipitation": 100.0, "RunOff": 5.0, "ET": 50.0, "DeltaG": delta_g,
                       "G": g_from_file, "WellDepth": 0.1})


class LookupTests(TempDataMixin, TestCase):
    def setUp(self):
        super().setUp()
        (self.tmp / "layer_registry.yaml").write_text(LOOKUP_REGISTRY)
        registry._load.cache_clear()
        self.write_layers()
        # Two watersheds: 12_1 covers the square's southern half, 12_2 its
        # northern half and more; 12_3 overlaps it too but no base file has it.
        layers = self.base_dir / "base_layers"
        gpd.GeoDataFrame(
            {"uid": ["12_1", "12_2", "12_3"]},
            geometry=[box(77.1, 28.5, 77.3, 28.605), box(77.19, 28.605, 77.205, 28.62),
                      box(77.205, 28.605, 77.22, 28.62)],
            crs="EPSG:4326",
        ).to_file(layers / "mws.fgb", driver="FlatGeobuf")
        for i, year in enumerate((2017, 2018, 2019)):
            write_gpkg(layers / "hydrology" / "annual" / f"hydrology_annual_{year}_{year + 1}.gpkg",
                       {f"{year}_{year + 1}": [balance(DELTA_G[u][i], DELTA_G[u][i]) for u in DELTA_G]},
                       list(DELTA_G))
        for year in (2017, 2018):
            dates = (f"{year}-07-01", f"{year + 1}-01-01")
            write_gpkg(layers / "hydrology" / "fortnightly" / f"hydrology_fortnightly_{year}_{year + 1}.gpkg",
                       {d: [balance(1.0 + k, 1.0 + k), balance(2.0, 2.0)] for k, d in enumerate(dates)},
                       ["12_1", "12_2"])
        for year, onset in ((2020, ["2020-6-19", "2020-6-5"]), (2021, ["2021-6-5", "2021-6-5"])):
            write_gpkg(layers / "drought" / f"drought_mws_{year}.gpkg", {
                f"drought_labels_{year}": ["[0,1,1]", None],
                f"dryspell_length_{year}": [2, 4] if year == 2020 else [6, 8],
                f"freq_of_drought_{year}_at_threshold_1": [3, 5],
                f"kharif_cropped_sqkm_{year}": [10.0, 1.0],
                f"monsoon_onset_{year}": onset,
                f"monthly_rainfall_deviation_{year}-6-11": [None, None] if year == 2020 else [5.0, 5.0],
                f"monthly_rainfall_deviation_{year}-6-18": [-20.0, 40.0],
                f"spi_{year}-6-18": [0.5, 0.7],  # a weekly column the tehsil layer leaves out
                f"number_of_weeks_in_moderate_drought_{year}": [r[0] for r in CAUSALITY[year]],
                f"number_of_weeks_in_severe_drought_{year}": [r[1] for r in CAUSALITY[year]],
                f"severe_moderate_drought_causality_{year}": [
                    None if r[2] is None else json.dumps(r[2]) for r in CAUSALITY[year]],
                f"mild_drought_causality_{year}": [
                    None if r[3] is None else json.dumps(r[3]) for r in CAUSALITY[year]],
            }, ["12_1", "12_2"])
        self.user = user_for_google_identity("sub-1", "owner@example.org")
        self.aoi = make_aoi(self.user)

    def run_steps(self, datasets, **years):
        run = orchestration.start_run(self.aoi, datasets, **years)
        for dataset in run.steps.values_list("dataset", flat=True):
            execute_step(run.uid, dataset)
        return run

    def shares(self):
        table = pd.read_parquet(self.aoi.folder / "tables" / "watersheds.parquet").set_index("uid")
        return table["share_of_aoi"], table["share_of_unit"]

    def aoi_table(self, dataset):
        return pd.read_parquet(self.aoi.folder / "tables" / f"{dataset}_aoi.parquet")

    def value(self, table, period, variable, cls=None):
        rows = table[(table.period == period) & (table.variable == variable)]
        if cls is not None:
            rows = rows[rows["class"] == cls]
        self.assertEqual(len(rows), 1, f"{period} {variable} {cls}")
        return rows.iloc[0]

    def test_annual_g_is_a_running_sum_from_2017_and_the_aoi_a_weighted_mean(self):
        run = self.run_steps(["hydrological_annual"], start_year=2018, end_year=2019)
        step = run.steps.get(dataset="hydrological_annual")
        self.assertEqual(step.state, AoiStep.State.SUCCESS, step.message)
        self.assertIn("1 of 3 overlapped watersheds have no values", step.message)

        mws = pd.read_parquet(self.aoi.folder / "tables" / "hydrological_annual_mws.parquet")
        self.assertEqual(sorted(mws.year.unique()), ["2018-2019", "2019-2020"])  # only the run's years
        self.assertNotIn("WellDepth_in_mm", mws.columns)
        self.assertIn("share_of_aoi", mws.columns)
        g = mws.set_index(["uid", "year"])["G_in_mm"]
        self.assertEqual(g["12_1", "2018-2019"], 30.0)  # 10 (2017) + 20
        self.assertEqual(g["12_1", "2019-2020"], 60.0)
        self.assertEqual(g["12_2", "2019-2020"], 6.0)

        share, _ = self.shares()
        w1, w2 = share["12_1"], share["12_2"]
        table = self.aoi_table("hydrological_annual")
        row = self.value(table, "2019-2020", "G")
        self.assertAlmostEqual(row.value, (60 * w1 + 6 * w2) / (w1 + w2), places=3)
        self.assertEqual(row.rule, "mean")
        self.assertEqual(row.unit, "mm")
        self.assertEqual(row.mws_with_data, 2)
        self.assertAlmostEqual(row.share_of_aoi_with_data, w1 + w2, places=5)
        self.assertAlmostEqual(self.value(table, "2018-2019", "Precipitation").value, 100.0)

    def test_a_missing_year_leaves_g_empty_from_there_on(self):
        (self.base_dir / "base_layers" / "hydrology" / "annual" / "hydrology_annual_2018_2019.gpkg").unlink()
        run = self.run_steps(["hydrological_annual"])
        step = run.steps.get(dataset="hydrological_annual")
        self.assertEqual(step.state, AoiStep.State.SUCCESS)
        self.assertIn("base files missing: hydrology_annual_2018_2019", step.message)
        self.assertIn("G left empty from hydrology_annual_2018_2019 on", step.message)
        mws = pd.read_parquet(self.aoi.folder / "tables" / "hydrological_annual_mws.parquet").set_index(["uid", "year"])
        self.assertEqual(mws.loc[("12_1", "2017-2018"), "G_in_mm"], 10.0)
        self.assertTrue(pd.isna(mws.loc[("12_1", "2019-2020"), "G_in_mm"]))
        self.assertEqual(mws.loc[("12_1", "2019-2020"), "DeltaG_in_mm"], 30.0)
        row = self.value(self.aoi_table("hydrological_annual"), "2019-2020", "G")
        self.assertTrue(pd.isna(row.value))
        self.assertEqual(row.mws_with_data, 0)

    def test_fortnightly_g_runs_on_across_years(self):
        run = self.run_steps(["fortnight_hydrology"])
        self.assertEqual(run.steps.get(dataset="fortnight_hydrology").state, AoiStep.State.SUCCESS)
        mws = pd.read_parquet(self.aoi.folder / "tables" / "fortnight_hydrology_mws.parquet")
        first = mws[mws.uid == "12_1"]
        self.assertEqual(list(first.period), ["2017-07-01", "2018-01-01", "2018-07-01", "2019-01-01"])
        self.assertEqual(list(first.year), ["2017-2018", "2017-2018", "2018-2019", "2018-2019"])
        self.assertEqual(list(first.G_in_mm), [1.0, 3.0, 4.0, 6.0])
        periods = list(dict.fromkeys(self.aoi_table("fortnight_hydrology").period))
        self.assertEqual(periods, ["2017-07-01", "2018-01-01", "2018-07-01", "2019-01-01"])

    def test_drought_keeps_the_tehsil_layer_columns_and_applies_each_rule(self):
        run = self.run_steps(["croppingdrought_kharif"])
        step = run.steps.get(dataset="croppingdrought_kharif")
        self.assertEqual(step.state, AoiStep.State.SUCCESS, step.message)

        mws = pd.read_parquet(self.aoi.folder / "tables" / "croppingdrought_kharif_mws.parquet").set_index("uid")
        self.assertNotIn("spi_2020-6-18", mws.columns)
        self.assertIn("monthly_rainfall_deviation_2020-6-18", mws.columns)
        self.assertEqual(mws.loc["12_2", "drought_labels_2020"], "[]")  # as the tehsil layer has it
        self.assertEqual(mws.loc["12_1", "avg_dryspell"], 4.0)  # mean of 2 and 6
        self.assertTrue(pd.isna(mws.loc["12_3", "avg_dryspell"]))

        share, part = self.shares()
        w1, w2 = share["12_1"], share["12_2"]
        table = self.aoi_table("croppingdrought_kharif")
        self.assertNotIn("drought_labels", set(table.variable))
        self.assertAlmostEqual(self.value(table, "2020", "kharif_cropped_sqkm").value,
                               10.0 * part["12_1"] + 1.0 * part["12_2"], places=3)
        self.assertEqual(self.value(table, "2020", "kharif_cropped_sqkm").rule, "sum")
        self.assertAlmostEqual(self.value(table, "2020", "dryspell_length").value,
                               (2 * w1 + 4 * w2) / (w1 + w2), places=3)
        self.assertAlmostEqual(self.value(table, "2020", "freq_of_drought_at_threshold_1").value,
                               (3 * w1 + 5 * w2) / (w1 + w2), places=3)
        self.assertAlmostEqual(self.value(table, "2021", "monthly_rainfall_deviation_06-18").value,
                               (-20 * w1 + 40 * w2) / (w1 + w2), places=3)
        self.assertAlmostEqual(self.value(table, "2020-2021", "avg_dryspell").value,
                               (4 * w1 + 6 * w2) / (w1 + w2), places=3)
        onset = table[(table.period == "2020") & (table.variable == "monsoon_onset")]
        self.assertEqual(list(onset["class"]), ["2020-6-5", "2020-6-19"])  # in date order
        self.assertAlmostEqual(self.value(table, "2020", "monsoon_onset", "2020-6-19").value, 100 * w1, places=2)
        self.assertAlmostEqual(self.value(table, "2021", "monsoon_onset", "2021-6-5").value,
                               100 * (w1 + w2), places=2)

    def test_drought_causality_gives_the_share_of_the_aoi_listing_each_cause(self):
        run = self.run_steps(["drought_causality"])
        step = run.steps.get(dataset="drought_causality")
        self.assertEqual(step.state, AoiStep.State.SUCCESS, step.message)

        mws = pd.read_parquet(self.aoi.folder / "tables" / "drought_causality_mws.parquet").set_index("uid")
        self.assertEqual(json.loads(mws.loc["12_1", "severe_moderate_drought_causality_2020"]), {RAIN: 3, SPELL: 2})
        self.assertEqual(mws.loc["12_1", "mild_drought_causality_2020"], "{}")
        self.assertIsNone(mws.loc["12_2", "severe_moderate_drought_causality_2020"])  # as the file has it
        self.assertEqual(mws.loc["12_1", "drought_year_2020"], "yes")
        self.assertEqual(mws.loc["12_2", "drought_year_2020"], "no")
        self.assertIsNone(mws.loc["12_1", "drought_year_2021"])  # no drought data that season
        self.assertIsNone(mws.loc["12_3", "drought_year_2020"])  # not in the files
        self.assertNotIn("monsoon_onset_2020", mws.columns)

        share, _ = self.shares()
        w1, w2 = share["12_1"], share["12_2"]
        table = self.aoi_table("drought_causality")
        self.assertAlmostEqual(self.value(table, "2020", "drought_year", "yes").value, 100 * w1, places=2)
        self.assertAlmostEqual(self.value(table, "2020", "drought_year", "no").value, 100 * w2, places=2)
        # An MWS lists up to three causes; each gets the whole MWS's share.
        for cause in (RAIN, SPELL):
            row = self.value(table, "2020", "severe_moderate_drought_causality", cause)
            self.assertAlmostEqual(row.value, 100 * w1, places=2)
            self.assertEqual(row.rule, "multi_category")
            self.assertEqual(row.mws_with_data, 2)  # 12_2: data, not a drought year
            self.assertAlmostEqual(row.share_of_aoi_with_data, w1 + w2, places=5)
        self.assertNotIn("mild_drought_causality",
                         set(table[table.period == "2020"].variable))  # no mild cause in 2020
        row = self.value(table, "2021", "mild_drought_causality", MILD)
        self.assertAlmostEqual(row.value, 100 * w2, places=2)
        self.assertEqual(row.mws_with_data, 1)
        self.assertAlmostEqual(self.value(table, "2021", "drought_year", "yes").value, 100 * w2, places=2)

        sheets = pd.read_excel(self.aoi.folder / "outputs" / "aoi_summary.xlsx", sheet_name=None)
        sheet = sheets["drought_causality AOI"].set_index("variable")
        self.assertEqual(sheet.loc["severe_moderate_drought_causality", "rule"], "multi_category")
        self.assertEqual(sheet.loc["severe_moderate_drought_causality", "2020"],
                         f"{RAIN} ({100 * w1:.1f}%); {SPELL} ({100 * w1:.1f}%)")
        self.assertNotIn("drought_causality MWS", sheets)

    def test_the_data_endpoint_gets_the_weighted_values_in_the_tehsil_columns(self):
        self.run_steps(["hydrological_annual", "croppingdrought_kharif", "drought_causality"])
        answer = data.data_payload(self.aoi)
        share, part = self.shares()
        w1, w2 = share["12_1"], share["12_2"]

        (water,) = answer["aoi_data"]["hydrological_annual"]
        self.assertEqual(water["annual"]["time"], ["2017", "2018", "2019"])
        self.assertEqual(water["annual"]["precipitation"], [100.0] * 3)
        self.assertAlmostEqual(water["annual"]["g"][2], (60 * w1 + 6 * w2) / (w1 + w2), delta=0.01)

        (drought,) = answer["aoi_data"]["croppingdrought_kharif"]
        annual = drought["annual"]
        self.assertEqual(annual["time"], ["2020", "2021"])
        self.assertAlmostEqual(annual["moderate"][0], (4 * w1 + 1 * w2) / (w1 + w2), delta=0.01)
        self.assertAlmostEqual(annual["severe"][1], 4.0)  # 12_1 has no data that season
        self.assertAlmostEqual(annual["kharif_cropped"][0], 10 * part["12_1"] + part["12_2"], delta=0.01)
        # One date: the one over most of the AOI.
        self.assertGreater(w1, w2)
        self.assertEqual(annual["monsoon_onset"], ["2020-6-19", "2021-6-5"])

        (causes,) = answer["aoi_data"]["drought_causality"]
        severe = causes["annual"]["severe_moderate_drought_causality"]
        self.assertEqual(sorted(severe[0]["keys"]), sorted([RAIN, SPELL]))
        self.assertAlmostEqual(severe[0]["values"][0], 100 * w1, delta=0.01)
        self.assertEqual(causes["annual"]["mild_drought_causality"][0], {})
        mild = causes["annual"]["mild_drought_causality"][1]
        self.assertEqual(mild["keys"], [MILD])
        self.assertAlmostEqual(mild["values"][0], 100 * w2, delta=0.01)
        self.assertEqual(causes["annual_units"]["severe_moderate_drought_causality.values"], "% of the AOI")
        self.assertNotIn("12_1", json.dumps(answer["aoi_data"]))  # no watershed

    def test_the_excel_summary_has_the_aoi_values_only(self):
        self.run_steps(["croppingdrought_kharif", "hydrological_annual", "fortnight_hydrology"])
        sheets = pd.read_excel(self.aoi.folder / "outputs" / "aoi_summary.xlsx", sheet_name=None)
        for name in ("croppingdrought_kharif AOI", "hydrological_annual AOI", "fortnight_hydrology AOI"):
            self.assertIn(name, sheets)
        self.assertEqual([name for name in sheets if name.endswith("MWS")], [])
        self.assertIn("mws", sheets)  # which watersheds it overlaps, not their values
        annual = sheets["hydrological_annual AOI"]
        self.assertEqual(list(annual.columns), ["variable", "rule", "2017-2018", "2018-2019", "2019-2020"])
        self.assertEqual(list(annual.variable), ["Precipitation (mm)", "DeltaG (mm)", "G (mm)",
                                                 "% of the AOI with data"])
        drought = sheets["croppingdrought_kharif AOI"].set_index("variable")
        self.assertEqual(drought.loc["kharif_cropped_sqkm", "rule"], "sum")
        # A category is one row; its cells list each class with its % of the AOI.
        share, _ = self.shares()
        w1, w2 = share["12_1"], share["12_2"]
        self.assertEqual(drought.loc["monsoon_onset", "rule"], "category")
        self.assertEqual(drought.loc["monsoon_onset", "2020"],
                         f"2020-6-5 ({100 * w2:.1f}%); 2020-6-19 ({100 * w1:.1f}%)")
        self.assertEqual(drought.loc["monsoon_onset", "2021"], f"2021-6-5 ({100 * (w1 + w2):.1f}%)")
        self.assertEqual(list(drought.columns), ["rule", "2020", "2021", "2020-2021"])
        # Weeks keep the file's order even when the first season has no value for one.
        weeks = [v for v in drought.index if v.startswith("monthly_rainfall_deviation")]
        self.assertEqual(weeks, ["monthly_rainfall_deviation_06-11", "monthly_rainfall_deviation_06-18"])
        self.assertTrue(pd.isna(drought.loc["monthly_rainfall_deviation_06-11", "2020"]))
        # Many periods: one row per period instead (here max_columns is 40, so
        # check the turn on the stored table directly).
        turned = excel._lookup_aoi_table(self.aoi.folder / "tables" / "fortnight_hydrology_aoi.parquet",
                                         max_columns=2)
        self.assertEqual(list(turned.columns), ["period", "DeltaG (mm)", "G (mm)", "% of the AOI with data"])

    def test_an_aoi_without_watersheds_is_skipped(self):
        self.aoi = make_aoi(self.user, square(x=79.0, y=21.0), name="Far")
        run = self.run_steps(["croppingdrought_kharif"])
        step = run.steps.get(dataset="croppingdrought_kharif")
        self.assertEqual(step.state, AoiStep.State.SKIPPED)

    def test_a_uid_split_over_features_gets_their_totals(self):
        table = pd.DataFrame({"uid": ["a", "a", "b"], "overlap_ha": [1.0, 3.0, 2.0],
                              "unit_area_ha": [10.0, 10.0, 4.0], "share_of_unit": [0.1, 0.3, 0.5],
                              "share_of_aoi": [0.2, 0.6, 0.2]})
        shares = lookup.unit_shares(table)
        self.assertEqual(list(shares.index), ["a", "b"])
        self.assertAlmostEqual(shares.loc["a", "share_of_unit"], 0.2)
        self.assertAlmostEqual(shares.loc["a", "share_of_aoi"], 0.8)


FOREST_REGISTRY = TEST_REGISTRY.replace("overlap:", """  - id: forest_fire
    title: Forest fires
    category: forest
    aoi:
      method: mws_lookup
      reader: columns
      unit: {fire_count_per_year: fires, fire_frp_max: MW, fire_frp_mean: MW}
      sum: [fire_count_per_year]
      max: [fire_frp_max]
      mean: [fire_frp_mean]
    inputs:
      - path: base_layers/fire.geojson
  - id: forest_fringes
    title: Forest fringes
    category: forest
    aoi:
      method: mws_lookup
      reader: columns
      unit: ha
      sum: [forest_fringe_area_in_ha, tree_degradation_mws_area_in_ha]
      none: [mws_area_in_ha]
      lulc: base_layers/lulc_{year}.tif
    inputs:
      - path: base_layers/fringe.geojson
  - id: tree_in_grassland
    title: Trees in grasslands
    category: forest
    aoi:
      method: mws_lookup
      reader: columns
      unit: ha
      sum: [shrubland_area_in_ha]
      none: [area_in_ha]
    inputs:
      - path: base_layers/grass.geojson
overlap:""", 1)
FOREST = ["forest_fire", "forest_fringes", "tree_in_grassland"]


class ForestLookupTests(TempDataMixin, TestCase):
    """One value per watershed and no years. 12_1 and 12_2 have values, 12_3
    overlaps the AOI but is not in the layers, 12_9 is near it and outside."""

    WATERSHEDS = {"12_1": box(77.1, 28.5, 77.3, 28.605), "12_2": box(77.19, 28.605, 77.205, 28.62),
                  "12_3": box(77.205, 28.605, 77.22, 28.62), "12_9": box(77.19, 28.62, 77.22, 28.63)}

    def setUp(self):
        super().setUp()
        (self.tmp / "layer_registry.yaml").write_text(FOREST_REGISTRY)
        registry._load.cache_clear()
        self.write_layers()
        self.layers = self.base_dir / "base_layers"
        inside = {u: g for u, g in self.WATERSHEDS.items() if u != "12_9"}
        gpd.GeoDataFrame({"uid": list(inside)}, geometry=list(inside.values()), crs="EPSG:4326").to_file(
            self.layers / "mws.fgb", driver="FlatGeobuf")
        self.write("fire", fire_count_per_year=[4.0, 2.0, 500.0], fire_frp_max=[30.0, 90.0, 999.0],
                   fire_frp_mean=[1.0, 5.0, 999.0])
        self.write("fringe", mws_area_in_ha=[1000.0, 500.0, 700.0], forest_fringe_area_in_ha=[100.0, 40.0, 999.0],
                   tree_degradation_mws_area_in_ha=[10.0, 0.0, 999.0])
        self.write("grass", area_in_ha=[1000.0, 500.0, 700.0], shrubland_area_in_ha=[200.0, 60.0, 999.0])
        profile = {"driver": "GTiff", "height": 500, "width": 500, "count": 1, "crs": "EPSG:4326",
                   "transform": from_origin(77.0, 28.9, 0.001, 0.001), "dtype": "uint8", "nodata": 0}
        for year, trees in ((2017, 2), (2018, 3), (2019, 4)):  # of the AOI's ten columns
            band = np.ones((500, 500), dtype="uint8")
            band[:, 200:200 + trees] = 6
            with rasterio.open(self.layers / f"lulc_{year}.tif", "w", **profile) as dst:
                dst.write(band, 1)
        self.aoi = make_aoi(user_for_google_identity("sub-1", "owner@example.org"))

    def write(self, name, uids=("12_1", "12_2", "12_9"), **values):
        """The GeoJSON and the FlatGeobuf twin that is read in its place."""
        frame = gpd.GeoDataFrame({"uid": list(uids), **values}, geometry=[self.WATERSHEDS[u] for u in uids],
                                 crs="EPSG:4326")
        frame.to_file(self.layers / f"{name}.geojson", driver="GeoJSON")
        frame.to_file(self.layers / f"{name}.fgb", driver="FlatGeobuf")

    def run_steps(self):
        run = orchestration.start_run(self.aoi, FOREST)
        for dataset in run.steps.values_list("dataset", flat=True):
            execute_step(run.uid, dataset)
        table = pd.read_parquet(self.aoi.folder / "tables" / "watersheds.parquet").set_index("uid")
        return run, table["share_of_aoi"], table["share_of_unit"]

    def test_areas_and_counts_are_split_peaks_are_the_highest_and_averages_weighted(self):
        run, share, part = self.run_steps()
        for dataset in FOREST:
            step = run.steps.get(dataset=dataset)
            self.assertEqual(step.state, AoiStep.State.SUCCESS, step.message)
            self.assertEqual(step.message, "1 of 3 overlapped watersheds have no values")
            self.assertEqual(step.result["summary"]["periods"], [])
        w1, w2, p1, p2 = share["12_1"], share["12_2"], part["12_1"], part["12_2"]
        self.assertLess(p1, 0.01)  # the AOI is a small part of 12_1
        answer = data.data_payload(self.aoi)
        (fire,), (fringe,), (grass,) = (answer["aoi_data"][d] for d in FOREST)
        self.assertAlmostEqual(fire["fire_count_per_year"], 4 * p1 + 2 * p2, delta=0.01)
        self.assertEqual(fire["fire_frp_max_in_mw"], 90.0)
        self.assertAlmostEqual(fire["fire_frp_mean_in_mw"], (1 * w1 + 5 * w2) / (w1 + w2), delta=0.01)
        self.assertAlmostEqual(fringe["forest_fringe_area"], 100 * p1 + 40 * p2, delta=0.01)
        self.assertAlmostEqual(fringe["tree_degradation_mws_area"], 10 * p1, delta=0.01)
        # Not the watersheds': the AOI's own area, and its trees from LULC (2, 3 and 4 columns of 10).
        self.assertAlmostEqual(fringe["mws_area"], self.aoi.area_sqkm * 100, delta=0.01)
        self.assertAlmostEqual(fringe["area_under_tree_cover"], self.aoi.area_sqkm * 100 * 0.3, delta=0.5)
        self.assertAlmostEqual(grass["shrubland_area"], 200 * p1 + 60 * p2, delta=0.01)
        self.assertAlmostEqual(grass["area"], self.aoi.area_sqkm * 100, delta=0.01)
        self.assertNotIn("missing_datasets", answer)

    def test_the_files_and_the_excel(self):
        run, _, part = self.run_steps()
        tables = self.aoi.folder / "tables"
        mws = pd.read_parquet(tables / "forest_fringes_mws.parquet").set_index("uid")
        self.assertEqual(sorted(mws.index), ["12_1", "12_2", "12_3"])
        self.assertEqual(mws.loc["12_1", "mws_area_in_ha"], 1000.0)  # as the layer has it
        self.assertTrue(pd.isna(mws.loc["12_3", "forest_fringe_area_in_ha"]))
        aoi = pd.read_parquet(tables / "forest_fire_aoi.parquet").set_index("variable")
        self.assertEqual(aoi["rule"].to_dict(),
                         {"fire_count_per_year": "sum", "fire_frp_max": "max", "fire_frp_mean": "mean"})
        self.assertFalse(list((self.aoi.folder / "vectors").glob("forest_*")))

        sheets = pd.read_excel(self.aoi.folder / "outputs" / "aoi_summary.xlsx", sheet_name=None)
        fire = sheets["forest_fire AOI"]
        self.assertEqual(list(fire.columns), ["variable", "rule", "value"])
        self.assertEqual(fire.set_index("variable").loc["fire_frp_max (MW)", "value"], 90)
        fringe = sheets["forest_fringes AOI"].set_index("variable")
        self.assertAlmostEqual(fringe.loc["forest_fringe_area_in_ha", "value"],
                               100 * part["12_1"] + 40 * part["12_2"], places=3)
        self.assertNotIn("mws_area_in_ha", fringe.index)

    def test_the_geojson_alone_gives_the_same(self):
        self.run_steps()
        twin = data.data_payload(self.aoi)["aoi_data"]
        for path in self.layers.glob("*.fgb"):
            if path.stem != "mws":
                path.unlink()
        self.run_steps()
        self.assertEqual(data.data_payload(self.aoi)["aoi_data"], twin)
        self.assertEqual(len(twin["forest_fire"]), 1)

    def test_a_layer_without_a_column_the_registry_names_fails(self):
        self.write("grass", area_in_ha=[1.0, 1.0, 1.0])
        run, _, _ = self.run_steps()
        step = run.steps.get(dataset="tree_in_grassland")
        self.assertEqual(step.state, AoiStep.State.FAILED)
        self.assertIn("has no column shrubland_area_in_ha", step.message)

    def test_no_watershed_in_the_layer_is_skipped(self):
        self.write("fire", uids=["12_9"], fire_count_per_year=[1.0], fire_frp_max=[1.0], fire_frp_mean=[1.0])
        run, _, _ = self.run_steps()
        self.assertEqual(run.steps.get(dataset="forest_fire").state, AoiStep.State.SKIPPED)
        self.assertEqual(data.data_payload(self.aoi)["aoi_data"]["forest_fire"], [])
