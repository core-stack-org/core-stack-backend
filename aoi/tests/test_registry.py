import io
from pathlib import Path

from django.conf import settings
from django.core.management import call_command
from django.core.management.base import CommandError
from django.test import SimpleTestCase, override_settings

from aoi import registry
from aoi.tests.helpers import TempDataMixin


class RegistryTests(TempDataMixin, SimpleTestCase):
    def test_yearly_inputs_expand_and_filter_by_year(self):
        layer = registry.aoi_layers()["cat_raster"]
        self.assertEqual([f.name for f in layer.input_files()], ["cat_2020", "cat_2021"])
        self.assertEqual([f.year for f in layer.input_files(start_year=2021)], [2021])
        self.assertTrue(layer.is_yearly)

    def test_a_single_file_takes_the_layers_name(self):
        self.assertEqual(registry.aoi_layers()["dem_raster"].input_files()[0].name, "dem_raster")

    def test_dependencies_run_first(self):
        self.assertEqual(registry.run_order(["derived"]), ["dem_raster", "derived"])
        self.assertEqual(
            registry.step_order(["derived", "rivers"]),
            ["aoi_overlap", "dem_raster", "derived", "rivers", "aoi_finalize"],
        )

    def test_unknown_datasets_are_refused(self):
        with self.assertRaisesMessage(registry.RegistryError, "nope"):
            registry.run_order(["nope"])

    def test_availability_counts_present_files(self):
        self.write_layers()
        availability = registry.aoi_layers()["cat_raster"].availability()
        self.assertEqual((availability["inputs_present"], availability["inputs_total"]), (1, 2))
        self.assertEqual(availability["years"], [2020])
        self.assertFalse(registry.aoi_layers()["missing_layer"].availability()["available"])

    def test_geojson_is_read_from_its_flatgeobuf_twin(self):
        layers = self.base_dir / "base_layers"
        (layers / "rivers.geojson").write_text("{}")
        self.assertEqual(registry.aoi_layers()["rivers"].input_files()[0].readable_path().suffix, ".geojson")
        (layers / "rivers.fgb").write_bytes(b"")
        self.assertEqual(registry.aoi_layers()["rivers"].input_files()[0].readable_path().suffix, ".fgb")

    def test_reserved_ids_are_refused(self):
        bad = self.tmp / "bad.yaml"
        bad.write_text("layers:\n  - id: aoi_overlap\n")
        with override_settings(AOI_REGISTRY_PATH=bad):
            with self.assertRaises(registry.RegistryError):
                registry.load()


class TwinTests(SimpleTestCase):
    def test_a_fresh_fgb_twin_is_read_and_a_stale_one_is_not(self):
        import os
        import tempfile

        with tempfile.TemporaryDirectory() as folder:
            geojson = Path(folder) / "layer.geojson"
            fgb = Path(folder) / "layer.fgb"
            geojson.write_text("{}")
            fgb.write_bytes(b"fgb")
            inp = registry.InputFile(path=geojson, name="layer")
            os.utime(geojson, (1000, 1000))
            os.utime(fgb, (2000, 2000))
            self.assertEqual(inp.readable_path(), fgb)
            os.utime(fgb, (500, 500))  # made before the GeoJSON changed
            with self.assertLogs("aoi.registry", "WARNING"):
                self.assertEqual(inp.readable_path(), geojson)
            fgb.unlink()
            fgb.mkdir()  # a folder of layers is not a twin
            self.assertEqual(inp.readable_path(), geojson)


class BaseFilesTests(TempDataMixin, SimpleTestCase):
    def test_lists_every_file_the_registry_names(self):
        layers = self.base_dir / "base_layers"
        for name in ("cat_2020.tif", "dem.tif", "rivers.geojson", "rivers.fgb", "mws.fgb", "not_used.tif"):
            (layers / name).write_bytes(b"x")
        out = io.StringIO()
        with self.assertRaisesMessage(CommandError, "nothing_here.geojson"):  # names what is not on disk
            call_command("aoi_base_files", stdout=out, stderr=io.StringIO())
        self.assertEqual(out.getvalue().split(), [
            f"base_layers/{name}" for name in ("cat_2020.tif", "dem.tif", "mws.fgb", "rivers.fgb", "rivers.geojson")])


class ShippedRegistryTests(SimpleTestCase):
    """The layer list in the repo loads, and every path stays under the base root."""

    def test_shipped_registry_loads(self):
        registry._load.cache_clear()
        loaded = registry._load(str(Path(settings.BASE_DIR) / "computing" / "layer_registry.yaml"))
        self.assertGreater(len(loaded["layers"]), 20)
        for layer in loaded["layers"].values():
            self.assertTrue(layer.supported, layer.id)
            for spec in layer.input_specs:
                self.assertFalse(spec["path"].startswith("/"), layer.id)
                self.assertNotIn("..", spec["path"], layer.id)


class AirflowDagTests(TempDataMixin, SimpleTestCase):
    def build(self, *args):
        out = io.StringIO()
        call_command("aoi_build_dag", *args, stdout=out)
        return out.getvalue()

    def test_the_role_may_run_only_this_dag(self):
        source = self.build("--role", "AOI_Op")
        compile(source, "dag.py", "exec")
        self.assertIn(
            """access_control={'AOI_Op': {"DAGs": {"can_read", "can_edit", "can_delete"}, "DAG Runs": """
            """{"can_read", "can_create", "can_delete", "menu_access"}}},""",
            source,
        )

    def test_no_role_unless_asked(self):
        self.assertIn("access_control=None,", self.build())

    def test_limits_for_a_shared_airflow(self):
        source = self.build("--max-active-runs", "1", "--max-active-tasks", "2")
        self.assertIn("max_active_runs=1,", source)
        self.assertIn("max_active_tasks=2,", source)
