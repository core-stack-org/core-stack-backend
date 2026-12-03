"""Checks and semantics of the config grammar (GRAMMAR.md), plus one
regression test per bug found in the review of the previous rule engine.

Run from the repo root:
  python -m unittest discover -s computing/sanity/tests -t .
"""

import unittest

import pandas as pd

from computing.sanity import engine
from computing.sanity.engine import validate_frame
from computing.sanity.schema import config_from_dict


def make_config(table_rules, column_rules, sheet=True, layer="layer"):
    data = {"layer_name": layer}
    if sheet:
        data["sheet_names"] = ["layer_sheet"]
    data["table_rules"] = table_rules
    data["column_rules"] = column_rules
    return config_from_dict(data)


def run(df, column_rules, table_rules=None, form="excel", coverage=False):
    """Validate df with the given rules plus a require_all on its first column."""
    def with_form(rule):
        out = {"name": rule["name"], "applies_to": rule.get("applies_to", "vector_and_excel")}
        out.update({k: v for k, v in rule.items() if k not in out})
        return out

    table_rules = [{"name": "schema", "applies_to": "vector_and_excel", "require_all": [df.columns[0]]}] + [
        with_form(r) for r in table_rules or []
    ]
    cfg = make_config(table_rules, [with_form(r) for r in column_rules])
    return validate_frame(df, cfg, form, coverage=coverage)


def failed(report, check=None):
    return [r for r in report["results"] if not r["passed"] and (check is None or r["check"] == check)]


def col(name, checks, fields=None, **options):
    rule = {"name": name, "applies_to": "vector_and_excel", **checks, **options}
    rule["fields"] = fields or [name]
    return rule


class GlobTests(unittest.TestCase):
    def test_star_is_one_or_more_characters_on_the_whole_name(self):
        cols = ["rd17-5-28", "rd", "frth0_2017", "xrd1", "RD2"]
        self.assertEqual(engine.match_entry("rd*", cols), ["rd17-5-28", "RD2"])
        self.assertEqual(engine.match_entry("frth*", cols), ["frth0_2017"])

    def test_other_characters_are_literal(self):
        cols = ["area_[0-9]", "area_1", "a.b", "axb"]
        self.assertEqual(engine.match_entry("area_[0-9]", cols), ["area_[0-9]"])
        self.assertEqual(engine.match_entry("a.b", cols), ["a.b"])


class ColumnCheckTests(unittest.TestCase):
    def test_data_type_is_per_value(self):
        df = pd.DataFrame({"uid": ["a", "b", "c"], "n": [5.0, 6.5, None], "i": [5.0, 6.0, None],
                           "s": ["5", 5, None], "b": [True, False, None]})
        report = run(df, [
            col("n", {"data_type": "numeric"}),
            col("i", {"data_type": "integer"}),
            col("s", {"data_type": "string"}),
            col("b", {"data_type": "boolean"}),
            col("uid", {"data_type": "integer"}, ["n"]),
        ])
        bad = {(r["rule"], r["field"]): r["invalid_count"] for r in failed(report)}
        self.assertEqual(bad, {("s", "s"): 1, ("uid", "n"): 1})

    def test_date_defaults_to_iso_8601(self):
        df = pd.DataFrame({"uid": list("abcdefg"), "d": [
            "2017-06-25", "2024-10-29T16:12:59.819641", "2020-02-15 14:22:44", pd.Timestamp("2017-01-01"),
            "2017-6-25", "2017-02-30", None,
        ]})
        report = run(df, [col("d", {"data_type": "date"})])
        self.assertEqual(failed(report)[0]["invalid_ids"], ["e", "f"])

    def test_date_formats_lists_what_is_accepted(self):
        df = pd.DataFrame({"uid": list("abcd"), "d": [
            "05-MAR-21 12:38:17.752665", "19-DEC-16 06:03:55", "2024-10-29T16:12:59.819641", "-9",
        ]})
        report = run(df, [col("d", {"data_type": "date"}, date_formats=["%d-%b-%y %H:%M:%S.%f", "%d-%b-%y %H:%M:%S"])])
        self.assertEqual(failed(report)[0]["invalid_ids"], ["c", "d"])

    def test_text_numbers_are_strings(self):
        report = run(pd.DataFrame({"uid": ["a"], "n": ["5"]}), [col("n", {"data_type": "numeric"})])
        self.assertEqual(len(failed(report, "data_type")), 1)

    def test_bounds_skip_nulls_and_ignored_but_fail_non_numbers(self):
        df = pd.DataFrame({"uid": list("abcde"), "x": [1, -9999, None, "oops", -1]})
        report = run(df, [col("x", {"min_value": 0}, ignore_values=[-9999])])
        bad = failed(report)
        self.assertEqual([r["invalid_ids"] for r in bad], [["d", "e"]])
        self.assertIn("min_value is invalid for 1 string", bad[0]["message"])
        report = run(df, [col("x", {"max_value": 0})])
        self.assertEqual([r["invalid_ids"] for r in failed(report)], [["a", "d"]])
        # Numeric text is still text, and a bound is invalid for it.
        report = run(pd.DataFrame({"uid": ["a"], "x": ["5"]}), [col("x", {"min_value": 0})])
        self.assertEqual([r["invalid_ids"] for r in failed(report)], [["a"]])
        self.assertIn("min_value is invalid for 1 string", failed(report)[0]["message"])

    def test_failures_list_rows_with_their_values(self):
        df = pd.DataFrame({"uid": ["a", "b", "c"], "x": [5, "7", -1]})
        bad = failed(run(df, [col("x", {"min_value": 0})]))[0]
        self.assertEqual(bad["invalid_rows"], [{"row": "b", "value": "7"}, {"row": "c", "value": -1}])
        self.assertIn("1 value below 0", bad["message"])
        # Without an id column, rows are numbered from 1.
        df = pd.DataFrame({"name": ["ok", None]})
        bad = failed(run(df, [col("name", {"not_null": True})]))[0]
        self.assertEqual(bad["invalid_rows"], [{"row": "row 2", "value": None}])
        # Expressions show every column they name.
        df = pd.DataFrame({"uid": ["a"], "lo": [5], "hi": [1]})
        report = run(df, [col("uid", {"not_null": True})], [{"name": "e", "expression": "lo <= hi"}])
        self.assertEqual(failed(report)[0]["invalid_rows"], [{"row": "a", "values": {"lo": 5, "hi": 1}}])

    def test_allowed_values_compare_like_with_like(self):
        df = pd.DataFrame({"uid": list("abcd"), "c": ["Safe", "Unknown", 1, None]})
        report = run(df, [col("c", {"allowed_values": ["Safe", "Critical"]})])
        self.assertEqual([r["invalid_ids"] for r in failed(report)], [["b", "c"]])  # 1 isn't "Safe"
        df = pd.DataFrame({"uid": list("abc"), "c": [0, 0.0, False]})
        report = run(df, [col("c", {"allowed_values": [0]})])
        self.assertEqual([r["invalid_ids"] for r in failed(report)], [["c"]])  # false isn't 0

    def test_expression_marks_rows_it_cannot_evaluate(self):
        # Review: one stray value used to disable the whole expression.
        df = pd.DataFrame({"uid": list("abcd"), "x": ["5", "NA", "x", "50"]})
        report = run(df, [col("uid", {"not_null": True})], [
            {"name": "e", "expression": "0 <= x <= 10", "ignore_values": ["NA"]},
        ])
        bad = {tuple(r["invalid_ids"]): r["message"] for r in failed(report)}
        self.assertEqual(sorted(bad), [("c",), ("d",)])
        self.assertIn("can't be evaluated", bad[("c",)])

    def test_not_null_counts_blank(self):
        df = pd.DataFrame({"uid": list("abcd"), "name": ["x", "", "  ", None]})
        report = run(df, [col("name", {"not_null": True})])
        self.assertEqual(failed(report)[0]["invalid_ids"], ["b", "c", "d"])
        report = run(df, [col("name", {"not_null": True}, allow_empty_strings=True)])
        self.assertEqual(failed(report)[0]["invalid_ids"], ["d"])

    def test_max_null_fraction(self):
        df = pd.DataFrame({"uid": list("abcd"), "x": [1, -9999, "", None]})
        self.assertEqual(len(failed(run(df, [col("x", {"max_null_fraction": 0.5}, ignore_values=[-9999])]))), 1)
        self.assertEqual(failed(run(df, [col("x", {"max_null_fraction": 0.75}, ignore_values=[-9999])])), [])
        self.assertEqual(
            failed(run(df, [col("x", {"max_null_fraction": 0.5}, allow_empty_strings=True)])), []
        )

    def test_unique(self):
        df = pd.DataFrame({"uid": list("abcde"), "v": [1, 1.0, 0, 0, None]})
        report = run(df, [col("v", {"unique": True}, ignore_values=[0])])
        self.assertEqual(failed(report)[0]["invalid_ids"], ["a", "b"])

    def test_options_apply_to_every_check_that_takes_them(self):
        df = pd.DataFrame({"uid": list("abc"), "v": [-9999, -9999, 5]})
        report = run(df, [col("v", {"min_value": 0, "unique": True}, ignore_values=[-9999])])
        self.assertEqual(failed(report), [])


class TableCheckTests(unittest.TestCase):
    def test_require_all_and_one_of(self):
        df = pd.DataFrame({"uid": ["a"], "area_2017": [1]})
        report = run(df, [col("uid", {"not_null": True})], [
            {"name": "need", "require_all": ["area_*", "missing_*"]},
            {"name": "any", "require_one_of": ["x_*", "y_*"]},
        ])
        self.assertEqual(
            sorted((r["rule"], r["field"]) for r in failed(report)),
            [("any", "x_*, y_*"), ("need", "missing_*")],
        )

    def test_unique_together(self):
        df = pd.DataFrame({"uid": ["a", "a", "a", "b"], "swb": [1, 1, 2, 0]})
        report = run(df, [col("uid", {"not_null": True})], [
            {"name": "key", "unique_together": ["UID", "swb"], "ignore_values": [0]},
        ])
        self.assertEqual(failed(report)[0]["invalid_count"], 2)
        report = run(df, [col("uid", {"not_null": True})], [{"name": "key", "unique_together": ["uid", "nope"]}])
        self.assertIn("missing", failed(report)[0]["message"])

    def test_distinct_reports_only_identical_pairs(self):
        df = pd.DataFrame({"uid": list("abcd"), "p_a": [1, 2, 3, 4], "p_b": [1, 2, 3, 4], "p_c": [4, 3, 2, 1]})
        report = run(df, [col("uid", {"not_null": True})], [{"name": "d", "distinct": ["p_*"]}])
        bad = failed(report, "distinct")
        self.assertEqual([r["field"] for r in bad], ["p_a, p_b"])
        self.assertEqual(len([r for r in report["results"] if r["check"] == "distinct"]), 1)

    def test_distinct_needs_two_columns_and_ignores_zero_rows(self):
        df = pd.DataFrame({"uid": list("abcd"), "p_a": [0, 0, 0, 1], "p_b": [0, 0, 0, 1]})
        report = run(df, [col("uid", {"not_null": True})], [{"name": "d", "distinct": ["p_*"]}])
        self.assertEqual(failed(report), [])  # only one informative row, min_rows is 3
        report = run(df, [col("uid", {"not_null": True})], [{"name": "d", "distinct": ["p_a"]}])
        self.assertIn("two or more", failed(report)[0]["message"])

    def test_expression_per_suffix_with_limits(self):
        df = pd.DataFrame({"uid": ["a", "b"], "x_2016": [5, 5], "y_2016": [1, 1],
                           "x_2017": [1, 5], "y_2017": [2, 2], "x_2018": [1, 1]})
        report = run(df, [col("uid", {"not_null": True})], [
            {"name": "e", "expression": "x_{year} <= y_{year}", "suffix_min": 2017},
        ])
        self.assertEqual(
            sorted((r["field"], r["passed"], r["invalid_ids"]) for r in report["results"] if r["rule"] == "e"),
            [("2017", False, ["b"]), ("2018", False, [])],
        )
        missing = [r for r in failed(report) if r["field"] == "2018"][0]
        self.assertIn("y_2018", missing["message"])

    def test_expression_hydro_year_ranges(self):
        df = pd.DataFrame({"uid": ["a"], "et_2017-2018": [1.0], "p_2017-2018": [2.0]})
        report = run(df, [col("uid", {"not_null": True})], [
            {"name": "e", "expression": "`et_{year}-{year}` <= `p_{year}-{year}`"},
        ])
        self.assertEqual([r["field"] for r in report["results"] if r["rule"] == "e"], ["2017-2018"])
        self.assertEqual(failed(report), [])

    def test_expression_skips_nulls_and_ignored_and_supports_strings(self):
        df = pd.DataFrame({"uid": list("abcd"), "c": ["Safe", "Critical", None, "Safe"], "s": [10, 90, 99, -9999]})
        report = run(df, [col("uid", {"not_null": True})], [
            {"name": "e", "expression": "c != 'Safe' or s <= 70", "ignore_values": [-9999]},
        ])
        self.assertEqual(failed(report), [])

    def test_expression_that_is_not_boolean(self):
        df = pd.DataFrame({"uid": ["a"], "x": [1]})
        report = run(df, [col("uid", {"not_null": True})], [{"name": "e", "expression": "x + 1"}])
        self.assertIn("true or false", failed(report)[0]["message"])


class SemanticsTests(unittest.TestCase):
    def test_fields_entry_matching_nothing_fails_unless_an_alternative(self):
        df = pd.DataFrame({"uid": ["a"], "mws_uid": ["m"]})
        rules = [col("uid", {"not_null": True}, ["uid", "mws_uid", "mws_uid_list"])]
        report = run(df, rules)
        self.assertEqual([(r["check"], r["field"]) for r in failed(report)], [("fields", "mws_uid_list")])
        report = run(df, [col("uid", {"not_null": True}, ["uid", "mws_uid", "mws_uid_list"])],
                     [{"name": "alt", "require_one_of": ["mws_uid", "mws_uid_list"]}])
        self.assertEqual(failed(report), [])

    def test_coverage_names_unchecked_columns_and_exempts_geometry(self):
        df = pd.DataFrame({"uid": ["a"], "extra": [1], "geometry": [None]})
        report = run(df, [col("uid", {"not_null": True})], coverage=True, form="vector")
        cov = failed(report, "coverage")
        self.assertEqual(report["uncovered"], ["extra"])
        self.assertEqual(cov[0]["id"], "layer.vector.coverage")

    def test_table_rules_dont_count_for_coverage(self):
        df = pd.DataFrame({"uid": ["a"], "extra": [1]})
        report = run(df, [col("uid", {"not_null": True})], [{"name": "need", "require_all": ["extra"]}], coverage=True)
        self.assertEqual(report["uncovered"], ["extra"])

    def test_empty_table_is_one_failure(self):
        cfg = make_config(
            [{"name": "schema", "applies_to": "vector_and_excel", "require_all": ["uid"]}],
            [{"name": "uid", "applies_to": "vector_and_excel", "not_null": True, "fields": ["uid"]}],
        )
        for df in (pd.DataFrame(), pd.DataFrame({"uid": []})):
            with self.subTest(columns=list(df.columns)):
                report = validate_frame(df, cfg, "vector")
                self.assertEqual(report["status"], "FAILED")
                self.assertEqual([r["id"] for r in report["results"]], ["layer.vector.empty"])

    def test_placeholder_table_is_one_failure(self):
        cfg = make_config(
            [{"name": "schema", "applies_to": "vector_and_excel", "require_all": ["uid", "area"]}],
            [{"name": "uid", "applies_to": "vector_and_excel", "not_null": True, "fields": ["uid", "area"]}],
        )
        placeholder = pd.DataFrame({"uid": ["a", "b"], "area": [None, ""]})
        report = validate_frame(placeholder, cfg, "excel")
        self.assertEqual([r["id"] for r in report["results"]], ["layer.excel.empty"])
        self.assertIn("placeholder", report["results"][0]["message"])
        # One real value anywhere means it's data, checked as usual.
        report = validate_frame(pd.DataFrame({"uid": ["a", "b"], "area": [None, 5]}), cfg, "excel")
        self.assertNotIn("layer.excel.empty", [r["id"] for r in report["results"]])

    def test_check_ids_and_matches(self):
        df = pd.DataFrame({"uid": ["a"], "area_2017": [-1], "area_2018": [1]})
        report = run(df, [col("area", {"min_value": 0}, ["area_*"])], form="vector")
        self.assertEqual(failed(report)[0]["id"], "layer.vector.area.min_value")
        self.assertEqual(report["matches"]["area"]["area_*"], ["area_2017", "area_2018"])
        self.assertEqual(report["errors"][0]["rule"], "layer.vector.area.min_value")

    def test_rules_only_run_on_their_form(self):
        df = pd.DataFrame({"uid": ["a"], "x": [-1]})
        cfg = make_config(
            [{"name": "schema", "applies_to": "vector_and_excel", "require_all": ["uid"]}],
            [
                {"name": "uid", "applies_to": "vector_and_excel", "not_null": True, "fields": ["uid", "x"]},
                {"name": "x", "applies_to": "vector", "min_value": 0, "fields": ["x"]},
            ],
        )
        self.assertEqual(validate_frame(df, cfg, "excel")["status"], "PASSED")
        self.assertEqual(validate_frame(df, cfg, "vector")["status"], "FAILED")


class ReviewRegressionTests(unittest.TestCase):
    """One test per finding in the review of the old engine (rules.py)."""

    def test_expression_with_no_suffix_column_names_what_is_missing(self):
        # Old: "No fields matched ''" with an empty label on the unsuffixed SOGE sheet.
        df = pd.DataFrame({"uid": ["a"], "soge_dev_percent": [50]})
        report = run(df, [col("uid", {"not_null": True})], [
            {"name": "e", "expression": "soge_dev_percent_{year} <= 100"},
        ])
        message = failed(report)[0]["message"]
        self.assertIn("soge_dev_percent_{year}", message)

    def test_expression_converts_text_numbers(self):
        # Old: "5" + "5" == "55", and a text "-9999" wasn't ignored.
        df = pd.DataFrame({"uid": ["a", "b"], "m": ["5", "-9999"], "f": ["5", "1"], "t": ["10", "3"]})
        report = run(df, [col("uid", {"not_null": True})], [
            {"name": "e", "expression": "m + f == t", "ignore_values": [-9999]},
        ])
        self.assertEqual(failed(report), [])

    def test_expression_guarding_zero_division(self):
        # Old SOGE rule flagged availability 0 (0/0 is NaN, x/0 is inf).
        df = pd.DataFrame({"uid": ["a", "b", "c"], "ext": [0, 1, 5], "avail": [0, 0, 10], "stage": [0, 0, 50]})
        expression = "avail == 0 or abs(stage - 100 * ext / avail) <= 1"
        report = run(df, [col("uid", {"not_null": True})], [{"name": "e", "expression": expression}])
        self.assertEqual(failed(report), [])
        report = run(df, [col("uid", {"not_null": True})], [
            {"name": "e", "expression": "abs(stage - 100 * ext / avail) <= 1"},
        ])
        self.assertEqual(failed(report)[0]["invalid_ids"], ["a", "b"])

    def test_not_null_blank_strings_are_opt_out(self):
        # Old: blank strings became null for every config with no documented opt-out.
        df = pd.DataFrame({"uid": ["a"], "vill_name": [""], "TOT_P": [5]})
        self.assertEqual(len(failed(run(df, [col("vill_name", {"not_null": True})]))), 1)
        self.assertEqual(failed(run(df, [col("vill_name", {"not_null": True}, allow_empty_strings=True)])), [])

    def test_expression_keeps_codes_with_leading_zeros_as_text(self):
        df = pd.DataFrame({"uid": ["a", "b"], "bacode": ["09", "10"], "wsconc": ["C09X", "C10Y"]})
        report = run(df, [col("uid", {"not_null": True})], [
            {"name": "e", "expression": "wsconc.str.slice(1, 3) == bacode"},
        ])
        self.assertEqual(failed(report), [])

    def test_expression_str_methods_skip_null_rows(self):
        # Second review: a null row made every .str expression fail with "doesn't give true or false".
        df = pd.DataFrame({"uid": ["a", "b", "c"], "node": ["1_2", None, "x"]})
        report = run(df, [col("uid", {"not_null": True})], [
            {"name": "e", "expression": "node.str.fullmatch('[0-9]+_[0-9]+')"},
        ])
        self.assertEqual([r["invalid_ids"] for r in failed(report)], [["c"]])

    def test_expression_reads_text_as_numbers_only_where_used_as_numbers(self):
        # Second review: converting each column on its own broke text comparisons.
        df = pd.DataFrame({"uid": ["a", "b"], "ab": ["12", "13"], "cd": ["12", "13x"],
                           "code": ["10", "10"], "lst": ["1,2", "3"]})
        cases = {
            "ab == cd": ["b"],
            "code == '10'": [],
            "lst.str.count(',') <= 1": [],
            "ab + 1 > 12": [],
            "ab < 13": ["b"],
        }
        for expression, bad in cases.items():
            with self.subTest(expression=expression):
                report = run(df, [col("uid", {"not_null": True})], [{"name": "e", "expression": expression}])
                self.assertEqual([r["invalid_ids"] for r in failed(report)], [bad] if bad else [])

    def test_expression_bounds_numeric_text_next_to_ignored_sentinels(self):
        df = pd.DataFrame({"uid": list("abcd"), "year": ["1957.0", "NA", "None", "19570"]})
        rules = [{"name": "e", "expression": "1800 <= year <= 2030", "ignore_values": ["NA", "None"]}]
        report = run(df, [col("uid", {"not_null": True})], rules)
        self.assertEqual([r["invalid_ids"] for r in failed(report)], [["d"]])
        # Without ignore_values the sentinels are rows that can't be evaluated.
        report = run(df, [col("uid", {"not_null": True})], [{"name": "e", "expression": "1800 <= year <= 2030"}])
        self.assertEqual(sorted(tuple(r["invalid_ids"]) for r in failed(report)), [("b", "c"), ("d",)])
        # A column that holds only sentinels has nothing to check, so it passes.
        df = pd.DataFrame({"uid": list("ab"), "year": ["NA", "None"]})
        report = run(df, [col("uid", {"not_null": True})], rules)
        self.assertEqual(failed(report), [])

    def test_expression_compares_numeric_text_columns_as_numbers(self):
        df = pd.DataFrame({"uid": ["a"], "small": ["9"], "big": ["10"]})
        report = run(df, [col("uid", {"not_null": True})], [{"name": "e", "expression": "small < big"}])
        self.assertEqual(failed(report), [])

    def test_str_method_result_compared_with_digit_codes(self):
        # Review: .str.slice() was taken for a number, so "12" became 12.0 and every row failed.
        df = pd.DataFrame({"uid": ["a", "b"], "bacode": ["12", "12"], "wsconc": ["C12PEU16", "C13X"]})
        report = run(df, [col("uid", {"not_null": True})], [
            {"name": "e", "expression": "wsconc.str.slice(1, 3) == bacode"},
        ])
        self.assertEqual([r["invalid_ids"] for r in failed(report)], [["b"]])

    def test_expression_names_are_case_insensitive(self):
        # Old: suffix matched case-insensitively, column lookup didn't.
        df = pd.DataFrame({"uid": ["a"], "Total_Extraction_In_Bcm_2020": [1.0], "Availability_2020": [2.0]})
        report = run(df, [col("uid", {"not_null": True})], [
            {"name": "e", "expression": "total_extraction_in_bcm_{year} <= availability_{year}"},
        ])
        self.assertEqual([r["field"] for r in report["results"] if r["rule"] == "e"], ["2020"])
        self.assertEqual(failed(report), [])


if __name__ == "__main__":
    unittest.main()
