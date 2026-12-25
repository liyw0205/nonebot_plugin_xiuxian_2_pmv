from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

import nonebot

nonebot.init()

from nonebot_plugin_xiuxian_2.features.mixelixir.transaction_service import MixelixirRecipeService
from tests.test_db_backend import db_backend


class RecipeServiceTests(unittest.TestCase):
    def test_mixelixir_facade_defers_recipe_service_construction(self):
        from nonebot_plugin_xiuxian_2.features.mixelixir.presentation import mixelixir_commands as xiuxian_mixelixir

        self.assertIsNone(xiuxian_mixelixir._mixelixir_recipe_service_instance)

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = Path(self.tmp.name) / "game.db"
        with db_backend.transaction(self.db) as conn:
            conn.execute("CREATE TABLE user_xiuxian (user_id TEXT PRIMARY KEY, mixelixir_num INTEGER)")
            conn.execute("INSERT INTO user_xiuxian VALUES (%s,%s)", ("u", 1))
            conn.execute("CREATE TABLE back (user_id TEXT, goods_id INTEGER, goods_name TEXT, goods_type TEXT, goods_num INTEGER, UNIQUE(user_id,goods_id))")
            conn.execute("INSERT INTO back VALUES (%s,%s,%s,%s,%s)", ("u", 1, "草", "药材", 3))
            conn.execute("INSERT INTO back VALUES (%s,%s,%s,%s,%s)", ("u", 2, "炉", "炼丹炉", 1))
        self.service = MixelixirRecipeService(self.db)
        self.materials = [{"id": 1, "name": "草", "quantity": 3}]
        self.furnaces = [{"id": 2, "name": "炉", "quantity": 1}]
        self.recipes = [{"recipe_key": "r", "materials": [{"id": 1, "quantity": 2}], "furnace": {"id": 2}, "reward_id": 3, "reward_name": "丹"}]

    def tearDown(self):
        self.tmp.cleanup()

    def save(self, op="op", recipes=None):
        return self.service.save(op, "u", 1, self.materials, self.furnaces, recipes or self.recipes)

    def test_success_and_idempotency(self):
        self.assertEqual(self.save().status, "applied")
        self.assertEqual(self.save().status, "duplicate")
        # mutable recipe roll must not break same-op replay
        replay = self.save(recipes=[{**self.recipes[0], "reward_id": 9}])
        self.assertEqual(replay.status, "duplicate")
        self.assertEqual(replay.recipes, tuple(self.recipes))
        self.assertEqual(self.service.get_result("op"), replay)
        self.assertEqual(self.service.find("u", "r"), ("op", self.recipes[0]))

    def test_operation_failure_rolls_back_recipe(self):
        self.assertEqual(self.save("first").status, "applied")
        with db_backend.transaction(self.db) as conn:
            conn.execute("CREATE TRIGGER reject_recipe BEFORE INSERT ON mixelixir_recipe_save_operations BEGIN SELECT RAISE(ABORT,'reject'); END")
        rejected = self.save("second", [{**self.recipes[0], "reward_id": 9}])
        self.assertEqual((rejected.status, rejected.reason, rejected.subject),
                         ("write_rejected", "mixelixir_recipe_receipt_write_rejected", "receipt"))
        self.assertEqual(self.service.find("u", "r")[0], "first")
        self.assertIsNone(self.service.get_result("second"))

    def test_changed_snapshots_keep_specific_reason_and_original_set(self):
        self.assertEqual(self.save("first").status, "applied")
        cases = (
            ("UPDATE user_xiuxian SET mixelixir_num=2", "UPDATE user_xiuxian SET mixelixir_num=1",
             "mixelixir_recipe_count_changed", "player_mixelixir"),
            ("UPDATE back SET goods_num=2 WHERE goods_id=1", "UPDATE back SET goods_num=3 WHERE goods_id=1",
             "mixelixir_recipe_materials_changed", "source"),
            ("UPDATE back SET goods_name='新炉' WHERE goods_id=2", "UPDATE back SET goods_name='炉' WHERE goods_id=2",
             "mixelixir_recipe_furnaces_changed", "source"),
        )
        for mutation, restore, reason, subject in cases:
            with self.subTest(reason=reason):
                with db_backend.transaction(self.db) as conn:
                    conn.execute(mutation)
                result = self.save("second")
                self.assertEqual((result.status, result.reason, result.subject), ("state_changed", reason, subject))
                self.assertEqual(self.service.find("u", "r")[0], "first")
                self.assertIsNone(self.service.get_result("second"))
                with db_backend.transaction(self.db) as conn:
                    conn.execute(restore)

    def test_missing_user_and_conflicting_request_are_distinct(self):
        self.assertEqual(self.save().status, "applied")
        conflict = self.service.save("op", "other", 1, self.materials, self.furnaces, self.recipes)
        self.assertEqual((conflict.reason, conflict.subject), ("operation_conflict", "actor"))
        with db_backend.transaction(self.db) as conn:
            conn.execute("DELETE FROM user_xiuxian")
        missing = self.save("second")
        self.assertEqual((missing.status, missing.reason, missing.subject),
                         ("user_missing", "mixelixir_recipe_user_missing", "player_mixelixir"))
        self.assertEqual(self.save().recipes, tuple(self.recipes))

    def test_ignored_or_rewritten_writes_roll_back_both_tables(self):
        self.assertEqual(self.save("first").status, "applied")
        cases = (
            ("BEFORE INSERT ON mixelixir_recipe_sets BEGIN SELECT RAISE(IGNORE); END",
             "mixelixir_recipe_set_write_rejected", "player_mixelixir"),
            ("BEFORE INSERT ON mixelixir_recipe_save_operations BEGIN SELECT RAISE(IGNORE); END",
             "mixelixir_recipe_receipt_write_rejected", "receipt"),
        )
        with db_backend.connection(self.db, row_factory=None) as conn:
            original = conn.execute("SELECT * FROM mixelixir_recipe_sets").fetchall()
            original_receipts = conn.execute("SELECT * FROM mixelixir_recipe_save_operations").fetchall()
        for trigger, reason, subject in cases:
            with self.subTest(reason=reason):
                with db_backend.transaction(self.db) as conn:
                    conn.execute("CREATE TRIGGER reject_recipe " + trigger)
                try:
                    result = self.save("second")
                    self.assertEqual((result.status, result.reason, result.subject), ("write_rejected", reason, subject))
                    with db_backend.connection(self.db, row_factory=None) as conn:
                        self.assertEqual(conn.execute("SELECT * FROM mixelixir_recipe_sets").fetchall(), original)
                        self.assertEqual(conn.execute("SELECT * FROM mixelixir_recipe_save_operations").fetchall(), original_receipts)
                finally:
                    with db_backend.transaction(self.db) as conn:
                        conn.execute("DROP TRIGGER reject_recipe")
        self.assertEqual(self.save("second").status, "applied")

    def test_after_trigger_rewrites_still_commit_and_replay(self):
        after_cases = (
            ("AFTER UPDATE ON mixelixir_recipe_sets BEGIN UPDATE mixelixir_recipe_sets SET daily_count=9 WHERE user_id=NEW.user_id; END", "set-rewrite"),
            ("AFTER INSERT ON mixelixir_recipe_save_operations BEGIN UPDATE mixelixir_recipe_save_operations SET recipe_set_id='wrong' WHERE operation_id=NEW.operation_id; END", "receipt-rewrite"),
        )
        for index, (trigger, op_id) in enumerate(after_cases):
            with self.subTest(trigger=trigger):
                self.save(f"seed-{index}")
                with db_backend.transaction(self.db) as conn:
                    conn.execute("CREATE TRIGGER rewrite_recipe " + trigger)
                try:
                    result = self.save(f"{op_id}-{index}")
                    self.assertEqual(result.status, "applied")
                    self.assertEqual(self.save(f"{op_id}-{index}").status, "duplicate")
                finally:
                    with db_backend.transaction(self.db) as conn:
                        conn.execute("DROP TRIGGER rewrite_recipe")

    def test_unknown_database_exception_still_raises(self):
        self.assertEqual(self.save("first").status, "applied")
        with db_backend.transaction(self.db) as conn:
            conn.execute("DROP TABLE back")
        with self.assertRaises(db_backend.OperationalError):
            self.save("second")
        self.assertEqual(self.service.find("u", "r")[0], "first")


if __name__ == "__main__":
    unittest.main()
