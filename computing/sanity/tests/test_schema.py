"""Load errors of the config grammar (GRAMMAR.md, "Load errors").

Run from the repo root:
  python -m unittest discover -s computing/sanity/tests -t .
"""

import copy
import unittest
from pathlib import Path

from computing.sanity.schema import ConfigError, config_from_dict, load_config, parse_config

SANITY_DIR = Path(__file__).resolve().parents[1]

BASE = {
    "layer_name": "layer",
    "sheet_names": ["layer_sheet"],
    "table_rules": [
        {"name": "schema", "applies_to": "vector_and_excel", "require_all": ["uid", "area_in_ha"]},
    ],
    "column_rules": [
        {"name": "uid", "applies_to": "vector_and_excel", "not_null": True, "fields": ["uid"]},
        {"name": "area", "applies_to": "vector_and_excel", "min_value": 0, "fields": ["area_in_ha"]},
    ],
}


def config(**changes):
    data = copy.deepcopy(BASE)
    data.update(changes)
    return data


def column_rule(**keys):
    rule = {"name": "extra", "applies_to": "vector"}
    rule.update(keys)
    return rule


def table_rule(**keys):
    rule = {"name": "extra", "applies_to": "vector"}
    rule.update(keys)
    return rule


class LoadErrorTests(unittest.TestCase):
    def assertLoadError(self, data, *fragments):
        with self.assertRaises(ConfigError) as ctx:
            config_from_dict(data, source="test.yaml")
        text = str(ctx.exception)
        for fragment in fragments:
            self.assertIn(fragment, text)
        self.assertTrue(all(p.startswith("test.yaml") for p in ctx.exception.problems), text)
        return ctx.exception

    def test_base_config_loads(self):
        cfg = config_from_dict(config())
        self.assertEqual(cfg.forms, ["vector", "excel"])
        self.assertEqual([r.name for r in cfg.column_rules], ["uid", "area"])

    def test_repo_example_loads(self):
        cfg = load_config(SANITY_DIR / "examples" / "dem.yaml")
        self.assertEqual(cfg.layer_name, "dem")

    def test_duplicate_key(self):
        text = "layer_name: a\nlayer_name: b\n"
        with self.assertRaises(ConfigError) as ctx:
            parse_config(text, source="dup.yaml")
        self.assertIn("appears twice", str(ctx.exception))

    def test_unhashable_key_is_a_config_error(self):
        with self.assertRaises(ConfigError):
            parse_config("{[1]: 2}", source="bad.yaml")

    def test_unknown_key(self):
        rule = column_rule(not_null=True, fields=["uid"], allow_missing_fields=True)
        self.assertLoadError(config(column_rules=BASE["column_rules"] + [rule]), "unknown key 'allow_missing_fields'")

    def test_unknown_top_level_key(self):
        self.assertLoadError(config(rules=[]), "unknown top-level key 'rules'")

    def test_key_order(self):
        rule = {"name": "extra", "applies_to": "vector", "fields": ["uid"], "not_null": True}
        self.assertLoadError(config(column_rules=BASE["column_rules"] + [rule]), "order")
        data = config()
        data = {"sheet_names": data["sheet_names"], "layer_name": data["layer_name"],
                "table_rules": data["table_rules"], "column_rules": data["column_rules"]}
        self.assertLoadError(data, "order")

    def test_rule_with_no_check(self):
        self.assertLoadError(config(column_rules=BASE["column_rules"] + [column_rule(fields=["uid"])]), "has no check")
        self.assertLoadError(config(table_rules=BASE["table_rules"] + [table_rule()]), "has no check")

    def test_table_rule_with_fields(self):
        rule = table_rule(require_all=["uid"])
        rule["fields"] = ["uid"]
        self.assertLoadError(config(table_rules=BASE["table_rules"] + [rule]), "don't take 'fields'")

    def test_column_rule_without_fields(self):
        self.assertLoadError(config(column_rules=BASE["column_rules"] + [column_rule(not_null=True)]), "need 'fields'")

    def test_check_in_wrong_list(self):
        self.assertLoadError(
            config(column_rules=BASE["column_rules"] + [column_rule(require_all=["uid"], fields=["uid"])]),
            "'require_all' is a table check",
        )
        self.assertLoadError(
            config(table_rules=BASE["table_rules"] + [table_rule(min_value=0)]),
            "'min_value' is a column check",
        )

    def test_wrong_value_types(self):
        cases = [
            (dict(max_value="9000"), "must be a number"),
            (dict(min_value=True), "must be a number"),
            (dict(max_null_fraction=50), "fraction from 0 to 1"),
            (dict(data_type="float"), "must be one of integer"),
            (dict(allowed_values=[]), "non-empty list"),
            (dict(allowed_values=[[1]]), "numbers, strings or booleans"),
            (dict(not_null=False), "only allowed value is true"),
            (dict(unique="yes"), "only allowed value is true"),
        ]
        for keys, fragment in cases:
            with self.subTest(keys=keys):
                rule = column_rule(fields=["uid"], **keys)
                self.assertLoadError(config(column_rules=BASE["column_rules"] + [rule]), fragment)

    def test_bad_option_values(self):
        rule = table_rule(distinct=["area_*"], min_rows="3")
        self.assertLoadError(config(table_rules=BASE["table_rules"] + [rule]), "whole number")
        rule = column_rule(not_null=True, allow_empty_strings="yes", fields=["uid"])
        self.assertLoadError(config(column_rules=BASE["column_rules"] + [rule]), "true or false")

    def test_date_formats(self):
        rule = column_rule(data_type="string", date_formats=["%Y"], fields=["uid"])
        self.assertLoadError(config(column_rules=BASE["column_rules"] + [rule]), "only applies with data_type: date")
        rule = column_rule(data_type="date", date_formats=["YYYY-MM-DD"], fields=["uid"])
        self.assertLoadError(config(column_rules=BASE["column_rules"] + [rule]), "not a strptime format")
        rule = column_rule(not_null=True, date_formats=["%Y"], fields=["uid"])
        self.assertLoadError(config(column_rules=BASE["column_rules"] + [rule]), "no check in this rule takes it")
        ok = column_rule(data_type="date", date_formats=["%d/%m/%Y"], fields=["uid"])
        config_from_dict(config(column_rules=BASE["column_rules"] + [ok]))

    def test_checks_that_contradict_the_data_type(self):
        for keys, fragment in (
            (dict(data_type="string", min_value=0), "can't apply to data_type string"),
            (dict(data_type="date", max_value=1), "can't apply to data_type date"),
            (dict(data_type="integer", allowed_values=["0", 1]), "don't match data_type integer"),
            (dict(data_type="string", allowed_values=[1]), "don't match data_type string"),
        ):
            with self.subTest(keys=keys):
                rule = column_rule(fields=["uid"], **keys)
                self.assertLoadError(config(column_rules=BASE["column_rules"] + [rule]), fragment)
        ok = column_rule(data_type="integer", min_value=0, allowed_values=[0, 1], fields=["uid"])
        config_from_dict(config(column_rules=BASE["column_rules"] + [ok]))

    def test_yaml_merge_keys(self):
        text = """
layer_name: layer
table_rules:
  - name: schema
    applies_to: vector
    require_all: [uid]
column_rules:
  - &base {name: uid, applies_to: vector, not_null: true, fields: [uid]}
  - <<: *base
    name: uid_again
"""
        with self.assertRaises(ConfigError) as ctx:
            parse_config(text, source="merge.yaml")
        self.assertIn("merge keys (<<) aren't allowed", str(ctx.exception))

    def test_min_above_max(self):
        rule = column_rule(min_value=10, max_value=1, fields=["uid"])
        self.assertLoadError(config(column_rules=BASE["column_rules"] + [rule]), "above max_value")

    def test_not_null_with_max_null_fraction(self):
        rule = column_rule(not_null=True, max_null_fraction=0.5, fields=["uid"])
        self.assertLoadError(config(column_rules=BASE["column_rules"] + [rule]), "either not_null or max_null_fraction")

    def test_unique_together_key_list(self):
        for keys, fragment in (
            (["uid"], "two or more"),
            (["uid", "swb_*"], "is a pattern"),
        ):
            with self.subTest(keys=keys):
                rule = table_rule(unique_together=keys)
                self.assertLoadError(config(table_rules=BASE["table_rules"] + [rule]), fragment)

    def test_globs(self):
        for entry, fragment in (
            ("*", "two literal characters"),
            ("*a*", "two literal characters"),
            ("x_{year}", "only work in expressions"),
            ("", "non-empty strings"),
        ):
            with self.subTest(entry=entry):
                rule = column_rule(not_null=True, fields=[entry])
                self.assertLoadError(config(column_rules=BASE["column_rules"] + [rule]), fragment)
        rule = column_rule(not_null=True, fields=["uid", "UID"])
        self.assertLoadError(config(column_rules=BASE["column_rules"] + [rule]), "more than once")

    def test_option_no_check_takes(self):
        rule = column_rule(data_type="numeric", ignore_values=[-9999], fields=["uid"])
        self.assertLoadError(config(column_rules=BASE["column_rules"] + [rule]), "no check in this rule takes it")
        rule = table_rule(require_all=["uid"], min_rows=3)
        self.assertLoadError(config(table_rules=BASE["table_rules"] + [rule]), "no check in this rule takes it")

    def test_expressions(self):
        cases = [
            ("a <=", "not valid Python syntax"),
            ("1 < 2", "names no column"),
            ("x_{yr} > 0", "unknown placeholder"),
            ("x_{year} > `y_{year}-{year}`", "same placeholders"),
        ]
        for expression, fragment in cases:
            with self.subTest(expression=expression):
                rule = table_rule(expression=expression)
                self.assertLoadError(config(table_rules=BASE["table_rules"] + [rule]), fragment)
        rule = table_rule(expression="a < b", suffix_min=2017)
        self.assertLoadError(config(table_rules=BASE["table_rules"] + [rule]), "need a {year}")
        rule = table_rule(expression="a_{year} < b_{year}", suffix_min=2020, suffix_max=2017)
        self.assertLoadError(config(table_rules=BASE["table_rules"] + [rule]), "suffix_min is above suffix_max")

    def test_form_without_require_all(self):
        data = config(table_rules=[{"name": "schema", "applies_to": "vector", "require_all": ["uid"]}])
        self.assertLoadError(data, "no require_all table rule applies to excel")

    def test_sheet_names(self):
        data = config()
        del data["sheet_names"]
        self.assertLoadError(data, "'sheet_names' is missing")
        vector_only = {
            "layer_name": "layer",
            "sheet_names": ["sheet"],
            "table_rules": [{"name": "schema", "applies_to": "vector", "require_all": ["uid"]}],
            "column_rules": [{"name": "uid", "applies_to": "vector", "not_null": True, "fields": ["uid"]}],
        }
        self.assertLoadError(vector_only, "no rule applies to excel")
        del vector_only["sheet_names"]
        self.assertEqual(config_from_dict(vector_only).forms, ["vector"])

    def test_rule_names(self):
        rule = column_rule(name="uid", applies_to="excel", not_null=True, fields=["uid"])
        self.assertLoadError(config(column_rules=BASE["column_rules"] + [rule]), "two rules are named 'uid'")
        rule = column_rule(name="bad name", not_null=True, fields=["uid"])
        self.assertLoadError(config(column_rules=BASE["column_rules"] + [rule]), "must be an identifier")
        ok = copy.deepcopy(BASE)
        ok["column_rules"][1]["applies_to"] = "vector"
        ok["column_rules"].append({"name": "area", "applies_to": "excel", "min_value": 0, "fields": ["area_in_ha"]})
        config_from_dict(ok)

    def test_reports_every_problem(self):
        bad = column_rule(max_value="1", fields=["*"])
        error = self.assertLoadError(config(column_rules=BASE["column_rules"] + [bad]))
        self.assertGreaterEqual(len(error.problems), 2)


if __name__ == "__main__":
    unittest.main()
