"""Unit tests for additive utilities/pipelines multilevel helpers."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

import numpy as np

from utilities.pipelines.data_paths import resolve_data_path
from utilities.pipelines.multilevel import MultilevelScope, resolve_contextual_granularity
from utilities.pipelines.admin_crosswalk import (
    canonical_state_key,
    is_generic_toponym,
    normalize_indian_toponym,
    toponym_similarity,
)
from utilities.pipelines.tabular_runner import (
    compute_ols_slope,
    multilevel_api_request_payload,
    parse_year_filter,
)


class DataPathsTests(unittest.TestCase):
    def test_storage_map_redirects_missing_local_path(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "data").mkdir()
            ext_dir = root / "external_drive" / "multilevel"
            ext_dir.mkdir(parents=True)
            map_path = root / "data" / ".local_storage_map.json"
            map_path.write_text(
                json.dumps({"data/base_resources/multilevel": ext_dir.as_posix()}),
                encoding="utf-8",
            )
            resolved = resolve_data_path("data/base_resources/multilevel/pm25.sqlite", base_dir=root)
            self.assertEqual(resolved, ext_dir / "pm25.sqlite")

    def test_existing_local_file_wins_over_storage_map(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            local_file = root / "data" / "base_resources" / "multilevel" / "pm25.sqlite"
            local_file.parent.mkdir(parents=True)
            local_file.write_text("ok", encoding="utf-8")
            (root / "data" / ".local_storage_map.json").write_text(
                json.dumps({"data/base_resources/multilevel": (root / "other").as_posix()}),
                encoding="utf-8",
            )
            resolved = resolve_data_path("data/base_resources/multilevel/pm25.sqlite", base_dir=root)
            self.assertEqual(resolved, local_file)

    def test_legacy_shrug_filename_fallback_resolves_transparently(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            legacy_file = root / "data" / "base_resources" / "shrug" / "shrug_pm25.sqlite"
            legacy_file.parent.mkdir(parents=True)
            legacy_file.write_text("ok", encoding="utf-8")
            resolved = resolve_data_path("data/base_resources/multilevel/pm25.sqlite", base_dir=root)
            self.assertEqual(resolved, legacy_file)


class ToponymNormalizerTests(unittest.TestCase):
    def test_state_aliases_handle_splits_and_renames(self):
        self.assertEqual(canonical_state_key("Telangana"), canonical_state_key("Andhra Pradesh"))
        self.assertEqual(canonical_state_key("Odisha"), canonical_state_key("Orissa"))
        self.assertEqual(canonical_state_key("Ladakh"), canonical_state_key("Jammu and Kashmir"))

    def test_generic_labels_are_blocked_from_fuzzy_matching(self):
        for label in ("0", "Forest", "RF", "Reserved Forest", "7   Q", None, ""):
            self.assertTrue(is_generic_toponym(label), f"Expected generic: {label!r}")
        self.assertFalse(is_generic_toponym("Bhim Buzurg"))
        self.assertFalse(is_generic_toponym("Managanahalli"))

    def test_indian_spelling_variants_and_parenthetical_aliases_score_high(self):
        self.assertGreaterEqual(toponym_similarity("Bhim Buzurg", ["Bhim Bujurg"]), 0.99)
        self.assertGreaterEqual(toponym_similarity("Khantha Wali(Shalun Bhatta)", ["Shalun Bhatta"]), 0.99)
        self.assertGreaterEqual(toponym_similarity("Rampura", ["Rampur"]), 0.99)
        self.assertEqual(normalize_indian_toponym("0"), ())


class ContextualZoomTests(unittest.TestCase):
    def test_zoom_levels_select_expected_granularity(self):
        cases = [
            (5, "admin", "state"),
            (8, "admin", "district"),
            (10, "admin", "tehsil"),
            (11, "admin", "gp"),
            (12, "mws", "mws"),
            (14, "admin", "village"),
        ]
        for zoom, prefer, expected in cases:
            scope = MultilevelScope.from_mapping(
                {"bbox": [85.0, 23.0, 88.0, 25.0], "zoom": zoom, "prefer_unit": prefer}
            )
            target, _ = resolve_contextual_granularity(scope)
            self.assertEqual(target, expected)

    def test_default_tehsil_request_remains_village_granular(self):
        scope = MultilevelScope.from_mapping({"state": "jharkhand", "district": "dumka", "block": "masalia"})
        target, tol = resolve_contextual_granularity(scope)
        self.assertEqual(target, "village")
        self.assertIsNone(tol)

    def test_state_and_district_default_to_unit_and_support_children(self):
        st_unit = MultilevelScope.from_mapping({"state": "jharkhand"})
        self.assertEqual(resolve_contextual_granularity(st_unit)[0], "state")
        st_children = MultilevelScope.from_mapping({"state": "jharkhand", "granularity": "children"})
        self.assertEqual(resolve_contextual_granularity(st_children)[0], "district")


class TabularRunnerHelpersTests(unittest.TestCase):
    def test_ols_slope_and_year_filter(self):
        years = [2015, 2016, 2017, 2018]
        mat = np.array([[10.0, 12.0, 14.0, 16.0], [5.0, np.nan, 5.0, 5.0]])
        slopes = compute_ols_slope(years, mat)
        self.assertAlmostEqual(slopes[0], 2.0, places=5)
        self.assertAlmostEqual(slopes[1], 0.0, places=5)

        self.assertEqual(parse_year_filter("latest", years), [2018])
        self.assertEqual(parse_year_filter("2016-2017", years), [2016, 2017])
        self.assertEqual(parse_year_filter("all", years), years)

    def test_multilevel_payload_preserves_options_and_zoom(self):
        payload = multilevel_api_request_payload(
            {
                "state": "jharkhand",
                "zoom": 8,
                "detail_level": "compact",
                "years": "2016-2020",
                "sync_to_geoserver": False,
            }
        )
        self.assertEqual(payload["scope"]["zoom"], 8.0)
        self.assertEqual(payload["options"]["detail_level"], "compact")
        self.assertEqual(payload["options"]["years"], "2016-2020")


class BrandNeutralityInvariantTests(unittest.TestCase):
    def test_zero_restricted_brand_words_across_multilevel_code_and_docs(self):
        restricted = ("face" + "book", "goo" + "gle", "fbrwi")
        repo = Path(__file__).resolve().parents[3]
        targets = [
            *repo.glob("docs/multilevel_pipelines/*.md"),
            *repo.glob("computing/misc/rwi/*"),
            *repo.glob("computing/misc/pm25/*"),
            *repo.glob("computing/misc/viirs_nightlights/*"),
            *repo.glob("computing/misc/vcf_forest/*"),
            *repo.glob("computing/misc/secc_consumption/*"),
            *repo.glob("computing/misc/economic_census/*"),
            repo / "utilities/pipelines/data_paths.py",
            repo / "utilities/pipelines/admin_crosswalk.py",
            repo / "utilities/pipelines/multilevel.py",
            repo / "utilities/pipelines/tabular_runner.py",
            repo / "utilities/scripts/prepare_multilevel_base_resources.py",
            repo / "utilities/scripts/register_multilevel_stac_metadata.py",
            repo / "utilities/scripts/deploy_and_verify_multilevel_pipelines.py",
        ]
        for path in targets:
            if not path.is_file():
                continue
            text = path.read_text(encoding="utf-8").lower()
            for token in restricted:
                self.assertNotIn(token, text, f"Restricted token found in {path}")


if __name__ == "__main__":
    unittest.main()
