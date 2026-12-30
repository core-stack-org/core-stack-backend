"""Village datasets (Antyodaya 2020, livestock census 2020) for the AOI's villages."""

import geopandas as gpd
import pandas as pd
from django.test import TestCase
from shapely.geometry import MultiPolygon, box

from aoi import data, orchestration, registry
from aoi.auth import user_for_google_identity
from aoi.executor import execute_step
from aoi.models import AoiStep
from aoi.tests.helpers import TEST_REGISTRY, TempDataMixin
from aoi.tests.test_steps import make_aoi

VILLAGE_REGISTRY = TEST_REGISTRY.replace("overlap:", """  - id: antyodaya
    title: Mission Antyodaya 2020
    category: people
    aoi: {method: village_data, source: antyodaya}
    inputs:
      - path: base_resources/antyodaya.csv
  - id: livestock
    title: Livestock census 2020
    category: people
    aoi: {method: village_data, source: livestock}
    inputs:
      - path: base_resources/livestock.csv
overlap:""", 1)

ANTYODAYA = pd.DataFrame({
    "village_key": ["k1", "k2", "k3"], "village_id": [1, 2, 3], "village_name": ["A", "B", "Far"],
    "state_name": ["DELHI"] * 3, "gp_name": ["G", "G", "H"],
    "institutionalization_cat_cluster": ["High", "low", "MEDIUM"],
    "institutionalization_cat_value": [0.8, 0.2, 0.5],
    "shg_pen_feat_value": [0.1, 0.5, 0.9], "fpo_feat_value": [0.2, 0.6, 1.0],
    "total_hhd": [100, 200, 999], "total_hhd_mobilized_into_shg": [10, 100, 999],
    "gp_total_hhd_eligible_under_nfsa": [40, 60, 999],
    "is_bank_available": [1, 0, 1], "availability_of_market": ["Weekly haat", "Mandis", "Mandis"],
    "net_sown_area_in_hac": [50.0, 80.0, 999.0],
    "total_approved_labour_budget_for_year": [1000000.0, 3.5, 7.0],
})
LIVESTOCK_COLUMNS = ["cattle_male", "cattle_female", "buffalo_male", "buffalo_female", "sheep_male",
                     "sheep_female", "goat_male", "goat_female", "pig_male", "pig_female"]


class VillageDataTests(TempDataMixin, TestCase):
    """The AOI, 77.20-77.21 E, 28.60-28.61 N: village A its south-west
    quarter, all of A; village B its east half, one of B's two equal parts;
    and a village without a census id its north-west quarter."""

    def setUp(self):
        super().setUp()
        (self.tmp / "layer_registry.yaml").write_text(VILLAGE_REGISTRY)
        registry._load.cache_clear()
        self.write_layers()
        resources = self.base_dir / "base_resources"
        gpd.GeoDataFrame(
            {"state_name": ["DELHI"] * 4, "district_name": ["New Delhi"] * 4, "TEHSIL": ["T"] * 4,
             "NAME": ["A", "B", "No id", "Far"], "village_id": [1, 2, None, 3],
             "pc11_village_id": [11, 12, None, 13]},
            geometry=[box(77.20, 28.60, 77.205, 28.605),
                      MultiPolygon([box(77.205, 28.60, 77.21, 28.61), box(77.30, 28.60, 77.305, 28.61)]),
                      box(77.20, 28.605, 77.205, 28.61), box(85.0, 25.0, 85.1, 25.1)],
            crs="EPSG:4326",
        ).explode(index_parts=False).to_file(resources / "villages.gpkg", layer="cs_admin_standard", driver="GPKG")
        ANTYODAYA.to_csv(resources / "antyodaya.csv", index=False)
        livestock = pd.DataFrame({"village_code": [11, 12, 13], **{c: [0, 0, 0] for c in LIVESTOCK_COLUMNS}})
        livestock["cattle_male"], livestock["cattle_female"] = [10, 20, 99], [30, 40, 99]
        livestock.to_csv(resources / "livestock.csv", index=False)
        self.aoi = make_aoi(user_for_google_identity("sub-1", "owner@example.org"))

    def run_steps(self):
        run = orchestration.start_run(self.aoi, ["antyodaya", "livestock"])
        for dataset in run.steps.values_list("dataset", flat=True):
            execute_step(run.uid, dataset)
        return run.steps.get(dataset="antyodaya"), run.steps.get(dataset="livestock")

    def test_antyodaya_by_the_chosen_rules(self):
        step, _ = self.run_steps()
        self.assertEqual(step.state, AoiStep.State.SUCCESS, step.message)
        self.assertEqual(step.message, "2 of 3 villages have Antyodaya data, 75% of the AOI; "
                                       "1 (25% of the AOI) have no census id in the admin file")
        folder = self.aoi.folder
        villages = gpd.read_file(folder / "vectors" / "antyodaya.gpkg").set_index("village_name")
        self.assertAlmostEqual(villages.loc["B", "share_inside"], 0.5, places=3)  # its far part counts
        self.assertEqual(villages.loc["No id", "status"], "no village id available")

        survey = pd.read_parquet(folder / "tables" / "antyodaya_survey.parquet").set_index("column")
        self.assertNotIn("state_name", survey.index)
        self.assertAlmostEqual(survey.loc["total_hhd", "value"], 100 + 200 * 0.5, places=1)
        self.assertAlmostEqual(survey.loc["gp_total_hhd_eligible_under_nfsa", "value"], 40 + 60 * 0.5, places=1)
        self.assertAlmostEqual(survey.loc["net_sown_area_in_hac", "value"], 50 + 80 * 0.5, places=1)
        self.assertEqual(survey.loc["is_bank_available", "value"], 1)  # villages answering yes
        self.assertEqual(sorted(survey.loc["availability_of_market", "answers"].split("; ")),
                         ["Mandis: 1", "Weekly haat: 1"])
        self.assertTrue(pd.isna(survey.loc["total_approved_labour_budget_for_year", "value"]))
        self.assertIn("rupees and lakhs", survey.loc["total_approved_labour_budget_for_year", "rule"])

        indicators = pd.read_parquet(folder / "tables" / "antyodaya_indicators.parquet").set_index("indicator")
        # Recomputed: (10 + 100 x 0.5) / (100 + 200 x 0.5), not the villages' 0.1 and 0.5 averaged.
        self.assertAlmostEqual(indicators.loc["shg_pen_feat_value", "value"], 0.3, places=4)
        self.assertEqual(indicators.loc["shg_pen_feat_value", "theme"], "Institutionalization")
        # Averaged by area in the AOI, a quarter and a half of it.
        self.assertAlmostEqual(indicators.loc["fpo_feat_value", "value"], (0.2 * 0.25 + 0.6 * 0.5) / 0.75, places=3)

        theme = pd.read_parquet(folder / "tables" / "antyodaya_themes.parquet").iloc[0]
        self.assertEqual(theme["theme"], "Institutionalization")
        self.assertAlmostEqual(theme["score"], (0.8 * 0.25 + 0.2 * 0.5) / 0.75, places=3)
        self.assertAlmostEqual(theme["high_pct_of_aoi"], 25, delta=0.5)
        self.assertAlmostEqual(theme["low_pct_of_aoi"], 50, delta=0.5)
        self.assertEqual(theme["medium_pct_of_aoi"], 0)
        self.assertAlmostEqual(theme["no_data_pct_of_aoi"], 25, delta=0.5)

        sheets = pd.read_excel(folder / "outputs" / "aoi_summary.xlsx", sheet_name=None)
        for name in ("antyodaya", "antyodaya themes", "antyodaya indicators", "antyodaya survey"):
            self.assertIn(name, sheets)

    def test_the_data_endpoint_has_one_row_for_the_aoi(self):
        self.run_steps()
        answer = data.data_payload(self.aoi)
        (row,) = answer["aoi_data"]["antyodaya"]
        units = answer["aoi_units"]["antyodaya"]
        self.assertEqual(row["uid"], self.aoi.uid)
        self.assertAlmostEqual(row["total_hhd"], 200, delta=0.1)
        self.assertAlmostEqual(row["shg_pen_feat_value"], 0.3, delta=0.01)
        self.assertNotIn("fpo_feat_value", row)  # the tehsil sheet leaves it out
        self.assertEqual((row["is_bank_available"], units["is_bank_available"]), (1, "villages"))
        market = row["availability_of_market"]
        self.assertEqual(dict(zip(market["keys"], market["values"])), {"Mandis": 1, "Weekly haat": 1})
        self.assertNotIn("total_approved_labour_budget_for_year", row)  # money is not added up
        cluster = dict(zip(*row["institutionalization_cat_cluster"].values()))
        self.assertAlmostEqual(cluster["HIGH"], 25, delta=0.5)
        self.assertAlmostEqual(cluster["LOW"], 50, delta=0.5)
        self.assertEqual(cluster["MEDIUM"], 0)
        self.assertEqual(units["institutionalization_cat_cluster.values"], "% of the AOI")

        (animals,) = answer["aoi_data"]["livestock"]
        self.assertAlmostEqual(animals["cattle_total"], 40 + 60 * 0.5, delta=0.1)

    def test_livestock_counts_split_by_share_inside(self):
        _, step = self.run_steps()
        self.assertEqual(step.state, AoiStep.State.SUCCESS, step.message)
        totals = pd.read_parquet(self.aoi.folder / "tables" / "livestock_totals.parquet").set_index("animal")
        self.assertAlmostEqual(totals.loc["cattle", "male"], 10 + 20 * 0.5, places=1)
        self.assertAlmostEqual(totals.loc["cattle", "female"], 30 + 40 * 0.5, places=1)
        self.assertAlmostEqual(totals.loc["cattle", "total"], 40 + 60 * 0.5, places=1)
        self.assertAlmostEqual(totals.loc["All Livestock Total", "total"], 70, places=1)
        sheets = pd.read_excel(self.aoi.folder / "outputs" / "aoi_summary.xlsx", sheet_name=None)
        self.assertIn("livestock_totals", sheets)
