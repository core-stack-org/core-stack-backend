import json
import tempfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

from django.test import SimpleTestCase

from computing.geoserver_cleanup import (
    StoreCandidate,
    build_active_lookup,
    classify_store,
    execute_inactive_store_cleanup,
    extract_district_block,
    plan_inactive_store_cleanup,
)


def _loc(state, district, block):
    return SimpleNamespace(state=state, district=district, block=block)


class StoreClassificationTests(SimpleTestCase):
    def setUp(self):
        self.locations = [
            _loc("Maharashtra", "Bid", "Parli-Vai"),
            _loc("Karnataka", "Bengaluru Urban", "Bengaluru South"),
            _loc("Jharkhand", "Ranchi", "Ormanjhi"),
            _loc("Odisha", "Koraput", "Boipariguda"),
        ]
        self.exact, self.loose, self.blocks = build_active_lookup(self.locations)

    def test_active_exact_match_is_protected(self):
        cls, db = classify_store(
            "terrain", "ranchi_ormanjhi_cluster", self.exact, self.loose, self.blocks
        )
        self.assertEqual(cls, "active")
        self.assertEqual(db, "ranchi_ormanjhi")

    def test_spelling_or_punctuation_variant_of_active_is_protected(self):
        cls1, _ = classify_store(
            "terrain",
            "bengaluru_urban_bengaluru__south_cluster",
            self.exact,
            self.loose,
            self.blocks,
        )
        cls2, _ = classify_store(
            "mws", "mws_bid__parli-vai", self.exact, self.loose, self.blocks
        )
        self.assertEqual(cls1, "protected_variant")
        self.assertEqual(cls2, "protected_variant")

    def test_legacy_block_only_name_matching_active_block_is_protected(self):
        cls, _ = classify_store(
            "LULC_level_3",
            "LULC_16_17_boipariguda_level_3",
            self.exact,
            self.loose,
            self.blocks,
        )
        self.assertEqual(cls, "protected_block_only")

    def test_unparsed_store_is_never_deleted(self):
        cls, db = classify_store(
            "terrain", "Jharkhand", self.exact, self.loose, self.blocks
        )
        self.assertEqual(cls, "unparsed")
        self.assertIsNone(db)

    def test_inactive_location_is_flagged_for_cleanup(self):
        cls, db = classify_store(
            "terrain", "adilabad_bela_cluster", self.exact, self.loose, self.blocks
        )
        self.assertEqual(cls, "inactive")
        self.assertEqual(db, "adilabad_bela")

    def test_extract_district_block_handles_major_workspaces(self):
        self.assertEqual(
            extract_district_block("panchayat_boundaries", "adilabad_bela"),
            "adilabad_bela",
        )
        self.assertEqual(
            extract_district_block("mws", "mws_adilabad_bela"),
            "adilabad_bela",
        )
        self.assertEqual(
            extract_district_block("LULC_level_3", "LULC_22_23_ranchi_kanke_level_3"),
            "ranchi_kanke",
        )
        self.assertEqual(
            extract_district_block("change_detection", "change_vector_ranchi_kanke_Afforestation"),
            "ranchi_kanke",
        )


class PlanAndExecuteCleanupTests(SimpleTestCase):
    def test_plan_rejects_non_tehsil_workspace(self):
        client = MagicMock()
        with self.assertRaises(ValueError):
            plan_inactive_store_cleanup(
                client, [_loc("Bihar", "Banka", "Banka")], workspaces=["pan_india_asset"]
            )

    def test_plan_separates_active_variant_and_inactive(self):
        client = MagicMock()
        client.list_stores.side_effect = lambda ws, kind: (
            ["ranchi_ormanjhi_cluster", "adilabad_bela_cluster", "Jharkhand"]
            if kind == "datastores"
            else ["ranchi_ormanjhi_terrain_raster", "adilabad_bela_terrain_raster"]
        )
        plan = plan_inactive_store_cleanup(
            client,
            [_loc("Jharkhand", "Ranchi", "Ormanjhi")],
            workspaces=["terrain"],
            list_delay=0,
        )
        self.assertEqual(plan.per_workspace["terrain"]["active"], 2)
        self.assertEqual(plan.per_workspace["terrain"]["unparsed"], 1)
        self.assertEqual(plan.per_workspace["terrain"]["inactive"], 2)
        self.assertEqual(
            {(c.store_kind, c.store_name) for c in plan.candidates},
            {
                ("datastores", "adilabad_bela_cluster"),
                ("coveragestores", "adilabad_bela_terrain_raster"),
            },
        )

    def test_execute_throttles_checkpoints_and_resumes(self):
        client = MagicMock()
        client.delete_store.return_value = (200, 0.12, "")
        sleeps = []
        candidates = [
            StoreCandidate("terrain", "datastores", f"d_{i}_cluster", f"d_{i}")
            for i in range(4)
        ]

        with tempfile.TemporaryDirectory() as tmp:
            ckpt = Path(tmp) / "ckpt.jsonl"
            res1 = execute_inactive_store_cleanup(
                client,
                candidates,
                delay=0.4,
                batch_pause_every=2,
                batch_pause_seconds=5.0,
                max_deletes=2,
                checkpoint_path=ckpt,
                sleep_fn=sleeps.append,
            )
            self.assertEqual(res1["deleted"], 2)
            self.assertEqual(sleeps, [0.4, 5.0])

            # Resume: first 2 are skipped via checkpoint, remaining 2 deleted
            res2 = execute_inactive_store_cleanup(
                client,
                candidates,
                delay=0.4,
                batch_pause_every=10,
                checkpoint_path=ckpt,
                sleep_fn=sleeps.append,
            )
            self.assertEqual(res2["skipped_checkpoint"], 2)
            self.assertEqual(res2["deleted"], 2)
            self.assertEqual(client.delete_store.call_count, 4)

    def test_execute_aborts_after_consecutive_errors_and_backs_off(self):
        client = MagicMock()
        client.delete_store.return_value = (503, 0.5, "busy")
        sleeps = []
        candidates = [
            StoreCandidate("terrain", "datastores", f"d_{i}_cluster", f"d_{i}")
            for i in range(5)
        ]
        res = execute_inactive_store_cleanup(
            client,
            candidates,
            delay=0.4,
            max_consecutive_errors=2,
            sleep_fn=sleeps.append,
        )
        self.assertEqual(res["failed"], 2)
        self.assertIsNotNone(res["aborted_reason"])
        self.assertIn(10.0, sleeps)
