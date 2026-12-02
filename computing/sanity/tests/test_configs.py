"""The repo's configs and the run_validation entry points.

Run from the repo root:
  python -m unittest discover -s computing/sanity/tests -t .
"""

import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path

import pandas as pd

from computing.sanity import engine, run_validation
from computing.sanity.schema import load_config

CONFIG_DIR = Path(run_validation.__file__).resolve().parent / "configs"


def write_layer(path: Path, rows, feature_ids=None):
    features = [
        {
            "type": "Feature",
            **({"id": feature_ids[i]} if feature_ids else {}),
            "properties": row,
            "geometry": {"type": "Point", "coordinates": [86.0, 24.0]},
        }
        for i, row in enumerate(rows)
    ]
    path.write_text(json.dumps({"type": "FeatureCollection", "features": features}))


DEM_ROWS = [
    {"uid": f"12_{i}", "min_elevation": 1.0, "max_elevation": 3.0, "mean_elevation": 2.0} for i in (1, 2)
]


def run_cli(*args):
    out = io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
        code = run_validation.main([str(a) for a in args])
    return code, out.getvalue()


class RepoConfigTests(unittest.TestCase):
    def test_every_config_loads(self):
        paths = sorted(CONFIG_DIR.glob("*.yaml"))
        self.assertGreater(len(paths), 30)
        for path in paths:
            with self.subTest(config=path.name):
                load_config(path)

    def test_configs_resolve_by_sheet_name(self):
        self.assertEqual(run_validation._config_path("DEM").name, "dem.yaml")
        self.assertEqual(run_validation._load_config("dem").layer_name, "dem")


class RunValidationTests(unittest.TestCase):
    def test_one_id_column_list(self):
        # Review: ID_COLUMNS was defined twice, and the copies had diverged.
        self.assertIs(run_validation.ID_COLUMNS, engine.ID_COLUMNS)
        df = pd.DataFrame({"Asset_ID": ["x1", "x2"], "v": [1, -1]})
        self.assertEqual(engine.id_column(df), "Asset_ID")

    def test_cli(self):
        # Review: the README documented `python -m computing.sanity.run_validation`, which did nothing.
        with tempfile.TemporaryDirectory() as tmp:
            good, bad = Path(tmp) / "good.geojson", Path(tmp) / "bad.geojson"
            write_layer(good, DEM_ROWS, [f"dumka_masalia_dem_vector.{i}" for i in (1, 2)])
            write_layer(bad, [dict(DEM_ROWS[0], min_elevation=-600.0)])
            code, out = run_cli(good, "--rule", "dem", "--vector")
            self.assertEqual(code, 0, out)
            self.assertIn("dem vector: PASSED", out)
            code, out = run_cli(bad, "--rule", "dem", "--vector")
            self.assertEqual(code, 1, out)
            self.assertIn("dem.vector.elevation.min_value", out)
            code, out = run_cli(good, "--rule", "dem", "--vector", "--json")
            self.assertEqual(json.loads(out)["dem"]["status"], "PASSED")

    def test_check_configs(self):
        code, out = run_cli("--check-configs")
        self.assertEqual(code, 0, out)
        self.assertIn("0 broken", out)
        with tempfile.TemporaryDirectory() as tmp:
            bad = Path(tmp) / "bad.yaml"
            bad.write_text("layer_name: bad\ntable_rules: []\ncolumn_rules: []\n")
            code, out = run_cli("--check-configs", bad)
            self.assertEqual(code, 2, out)
            self.assertIn("FAIL bad.yaml", out)

    def test_workbook_continues_past_a_broken_config(self):
        # Review: one config that broke the grammar aborted the whole workbook.
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "stats.xlsx"
            pd.DataFrame({"UID": ["12_1"], "min_elevation_in_m": [1.0], "max_elevation_in_m": [3.0],
                          "mean_elevation_in_m": [2.0]}).to_excel(path, sheet_name="dem", index=False)
            original = run_validation._load_config

            def fake_load(name):
                if name == "broken":
                    raise run_validation.ConfigError(["broken.yaml: unknown key 'x'"])
                return original(name)

            run_validation._load_config = fake_load
            try:
                reports = run_validation.run_excel_workbook_validation(path, ["broken", "dem"])
            finally:
                run_validation._load_config = original
            self.assertEqual(reports["dem"]["report"]["status"], "PASSED")
            self.assertEqual(reports["<config broken>"]["report"]["status"], "FAILED")

    def test_read_layer_drops_only_wfs_feature_ids(self):
        with tempfile.TemporaryDirectory() as tmp:
            wfs, own = Path(tmp) / "wfs.geojson", Path(tmp) / "own.geojson"
            write_layer(wfs, DEM_ROWS, [f"dumka_masalia_dem_vector.{i}" for i in (1, 2)])
            write_layer(own, [dict(r, id=f"village-{i}") for i, r in enumerate(DEM_ROWS)])
            self.assertNotIn("id", run_validation.read_layer(wfs).columns)
            self.assertIn("id", run_validation.read_layer(own).columns)

    def test_workbook_uses_configs_and_generic_rules(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "stats.xlsx"
            with pd.ExcelWriter(path) as writer:
                pd.DataFrame(
                    {"UID": ["12_1"], "min_elevation_in_m": [1.0], "max_elevation_in_m": [3.0],
                     "mean_elevation_in_m": [2.0]}
                ).to_excel(writer, sheet_name="dem", index=False)
                pd.DataFrame({"uid": ["12_1", None], "count": [1, None], "note": ["x", "y"]}).to_excel(
                    writer, sheet_name="unconfigured sheet", index=False
                )
            reports = run_validation.run_excel_workbook_validation(path, ["dem"])
            self.assertEqual(reports["dem"]["report"]["status"], "PASSED")
            generic = reports["unconfigured sheet"]["report"]
            self.assertEqual(generic["status"], "FAILED")
            self.assertEqual({e["field"] for e in generic["errors"]}, {"uid", "count"})
            self.assertNotIn("coverage", {r["check"] for r in generic["results"]})


    def test_generic_rules_survive_awkward_sheets(self):
        # Second review: an empty sheet, a non-ASCII name or case-duplicate headers
        # raised ConfigError and stopped the whole workbook run.
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "stats.xlsx"
            with pd.ExcelWriter(path) as writer:
                pd.DataFrame().to_excel(writer, sheet_name="empty", index=False)
                pd.DataFrame({"x": [1]}).to_excel(writer, sheet_name="गाँव", index=False)
                pd.DataFrame({"Uid": [1], "uid": [2], "n": [3]}).to_excel(writer, sheet_name="dupes", index=False)
            reports = run_validation.run_excel_workbook_validation(path, ["dem"])
            self.assertEqual(reports["empty"]["report"]["status"], "PASSED")
            self.assertIn("note", reports["empty"]["report"])
            self.assertEqual(reports["गाँव"]["report"]["status"], "PASSED")
            self.assertEqual(reports["dupes"]["report"]["status"], "PASSED")

    def test_read_layer_keeps_dates_as_served(self):
        # GDAL would otherwise turn an all-ISO column into "2024-10-29T16:12:59.800000".
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "nrega.geojson"
            write_layer(path, [dict(r, creation_time="2024-10-29 16:12:59.8") for r in DEM_ROWS])
            self.assertEqual(run_validation.read_layer(path)["creation_time"].tolist(), ["2024-10-29 16:12:59.8"] * 2)

    def test_read_layer_keeps_numeric_ids(self):
        # Second review: a numeric id read as float ("1191921.0") looked like a WFS feature id.
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "mws.geojson"
            write_layer(path, [dict(r, id=v) for r, v in zip(DEM_ROWS, (1191921, None))])
            self.assertIn("id", run_validation.read_layer(path).columns)

if __name__ == "__main__":
    unittest.main()
