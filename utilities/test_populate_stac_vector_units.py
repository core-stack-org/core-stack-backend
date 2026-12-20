import importlib.util
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
MODULE_PATH = ROOT / "utilities/populate_stac_vector_units.py"
SPEC = importlib.util.spec_from_file_location("populate_stac_vector_units", MODULE_PATH)
MODULE = importlib.util.module_from_spec(SPEC)
assert SPEC and SPEC.loader
SPEC.loader.exec_module(MODULE)


class UnitSchemaTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.schema = MODULE.load_schema(ROOT / "utilities/schemas/stac_vector_unit_schema.yaml")

    def test_schema_has_usage_and_valid_references(self):
        self.assertTrue(self.schema["usage"].strip())
        self.assertTrue(
            all(definition["usage"].strip() for definition in self.schema["unit_catalog"].values())
        )
        self.assertTrue(all(rule["usage"].strip() for rule in self.schema["rules"]))

    def test_every_current_row_resolves_once_and_has_a_unit(self):
        _, rows, audit = MODULE.process(
            ROOT / "data/units/stac_vector_column_descriptions.csv", self.schema, overwrite=True
        )
        self.assertGreaterEqual(len(rows), 2093)
        self.assertEqual(len(audit), len(rows))
        self.assertTrue(all(row["units"].strip() for row in rows))
        self.assertTrue(all(item["rule_id"] for item in audit))
        used_rules = {item["rule_id"] for item in audit}
        defined_rules = {rule["id"] for rule in self.schema["rules"]}
        self.assertEqual(used_rules, defined_rules)
        fallback_rate = sum(item["rule_id"] == "fallback_unknown" for item in audit) / len(audit)
        self.assertLessEqual(fallback_rate, 0.05)

    def test_representative_semantics(self):
        def inferred(layer, column, description):
            row = {
                "ee_layer_name": layer,
                "column_name": column,
                "column_name_normalized": column.lower(),
                "column_data_type": "float",
                "column_name_description": description,
                "units": "",
            }
            return MODULE.infer_unit(row, self.schema)[0]

        self.assertEqual(inferred("borewells_vector", "Pre-monsoon_2022", "ground water level"), "m bgl")
        self.assertEqual(inferred("forest_fire", "fire_frp_max", "Peak fire intensity"), "MW")
        self.assertEqual(inferred("soil_type", "available_water_capacity", "water storage in mm/m"), "mm/m")
        self.assertEqual(inferred("admin_boundary", "TOT_P", "total population"), "count")
        self.assertEqual(inferred("pm25", "pm25_latest_mean", "Latest annual mean PM2.5"), "ug/m3")
        self.assertEqual(inferred("pm25", "pm25_trend_per_year", "PM2.5 trend"), "ug/m3/year")
        self.assertEqual(inferred("viirs_nightlights", "viirs_latest_radiance", "VIIRS radiance"), "nW/cm2/sr")
        self.assertEqual(inferred("viirs_nightlights", "viirs_trend_per_year", "VIIRS trend"), "nW/cm2/sr/year")
        self.assertEqual(inferred("vcf_forest", "vcf_trend_pp_per_year", "VCF trend"), "percent/year")
        self.assertEqual(inferred("rwi", "pop_2021_density_km2", "2021 density"), "persons/km2")
        self.assertEqual(inferred("secc_consumption", "secc_cons_pc_combined", "Per capita consumption"), "INR/year")
        self.assertEqual(inferred("abp_block_scorecard", "tap_water_hh_pct", "Tap water households"), "percent")
        self.assertEqual(inferred("abp_block_scorecard", "abp_overall_cat_cluster", "Overall ABP cluster"), "NA")
        self.assertEqual(inferred("abp_block_trajectory", "rank_2026_03", "Overall Delta Rank"), "dimensionless")
        self.assertEqual(inferred("abp_district_profile", "cgwb_annual_gw_recharge_ham", "Annual GW recharge"), "ha-m")
        self.assertEqual(inferred("abp_district_profile", "pmjay_hospitals_empanelled", "Empanelled hospitals"), "count")
        self.assertEqual(inferred("unknown_layer", "opaque_value", ""), "unknown")


if __name__ == "__main__":
    unittest.main()
