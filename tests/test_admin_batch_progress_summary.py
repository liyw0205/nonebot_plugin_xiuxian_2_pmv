"""Summary invalidation, exact deltas and rollback at target write boundaries."""

import json
import tempfile
import unittest
from pathlib import Path

from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from nonebot_plugin_xiuxian_2.infrastructure.database import MigrationRunner
from nonebot_plugin_xiuxian_2.features.admin_asset.batch_progress import ensure_summary, read_summary, record_target
from nonebot_plugin_xiuxian_2.features.admin_asset.migrations import (
    apply_admin_accessory_batch, apply_admin_batch_progress_summaries,
    apply_admin_impart_stone_batch, apply_admin_item_batch,
)


class AdminBatchProgressSummaryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.database = Path(self.temp.name) / "game.db"
        with DatabaseUnitOfWork(self.database) as uow:
            apply_admin_accessory_batch(uow)
            apply_admin_impart_stone_batch(uow)
            apply_admin_item_batch(uow)
            for kind in ("accessory", "impart_stone", "item"):
                action = "" if kind == "impart_stone" else ",action"
                value = "" if kind == "impart_stone" else ",'grant'"
                uow.execute(f"INSERT INTO admin_{kind}_batch_operations(operation_id,payload,total{action}) VALUES('op','{{}}',2{value})")
                uow.executemany(f"INSERT INTO admin_{kind}_batch_targets(operation_id,user_id) VALUES('op',?)", (("a",), ("b",)))
            apply_admin_batch_progress_summaries(uow)
            apply_admin_batch_progress_summaries(uow)

    def tearDown(self):
        self.temp.cleanup()

    @staticmethod
    def values(kind, amount=2):
        if kind == "accessory":
            quantities = {"affected_quantity": amount}
        elif kind == "impart_stone":
            quantities = {"applied_delta": amount}
        else:
            quantities = {"added_quantity": amount, "removed_quantity": 0}
        return dict(status="done", result_json=json.dumps({"applied_delta": amount}), **quantities)

    def test_all_families_count_each_target_once_and_rebuild_after_external_changes(self):
        for kind in ("accessory", "impart_stone", "item"):
            with self.subTest(kind=kind), DatabaseUnitOfWork(self.database) as uow:
                self.assertEqual(ensure_summary(uow, kind, "op", "grant")["target_count"], 2)
                record_target(uow, kind, "op", "a", self.values(kind), action="grant")
                record_target(uow, kind, "op", "a", self.values(kind, 999), action="grant")
                saved = read_summary(uow, kind, "op")
                self.assertEqual((saved["completed"], saved["affected_users"], saved["primary_amount"]), (1, 1, 2))
                uow.execute(f"DELETE FROM admin_{kind}_batch_targets WHERE user_id='a'")
                self.assertIsNone(read_summary(uow, kind, "op"))
                rebuilt = ensure_summary(uow, kind, "op", "grant")
                self.assertEqual((rebuilt["target_count"], rebuilt["completed"], rebuilt["primary_amount"]), (1, 0, 0))
                uow.execute(f"INSERT INTO admin_{kind}_batch_targets(operation_id,user_id) VALUES('op','new')")
                self.assertIsNone(read_summary(uow, kind, "op"))
                self.assertEqual(ensure_summary(uow, kind, "op", "grant")["target_count"], 2)

    def test_crystal_positive_negative_huge_json_values_stay_exact(self):
        huge = 10**45 + 123
        with DatabaseUnitOfWork(self.database) as uow:
            record_target(uow, "impart_stone", "op", "a", self.values("impart_stone", huge))
            record_target(uow, "impart_stone", "op", "b", self.values("impart_stone", -huge + 7))
            summary = read_summary(uow, "impart_stone", "op")
            self.assertEqual((summary["primary_amount"], summary["completed"], summary["affected_users"]), (7, 2, 2))
            uow.execute("UPDATE admin_impart_stone_batch_targets SET result_json=result_json WHERE user_id='a'")
            self.assertEqual(ensure_summary(uow, "impart_stone", "op")["primary_amount"], 7)

    def test_additive_migration_handles_empty_and_existing_targets_without_rewriting_history(self):
        from nonebot_plugin_xiuxian_2.plugin import build_migrations

        migration = next(value for value in build_migrations() if value.version == "admin_asset.014")
        for populated in (False, True):
            with self.subTest(populated=populated), DatabaseUnitOfWork(Path(self.temp.name) / f"upgrade-{populated}.db") as uow:
                if populated:
                    apply_admin_item_batch(uow)
                    uow.execute("INSERT INTO admin_item_batch_operations(operation_id,action,payload,total) VALUES('old','grant','{}',1)")
                    uow.execute("INSERT INTO admin_item_batch_targets(operation_id,user_id,status,added_quantity) VALUES('old','a','granted',7)")
                runner = MigrationRunner((migration,))
                self.assertEqual(runner.apply(uow), [migration.version])
                self.assertEqual(runner.apply(uow), [])
                if populated:
                    saved = ensure_summary(uow, "item", "old", "grant")
                    self.assertEqual((saved["target_count"], saved["completed"], saved["primary_amount"]), (1, 1, 7))

    def test_destroy_and_skipped_targets_keep_distinct_quantity_and_affected_counts(self):
        with DatabaseUnitOfWork(self.database) as uow:
            values = self.values("item", 0)
            values["removed_quantity"] = 3
            record_target(uow, "item", "op", "a", values, action="destroy")
            record_target(uow, "item", "op", "b", self.values("item", 0), action="destroy")
            saved = read_summary(uow, "item", "op")
            self.assertEqual((saved["completed"], saved["affected_users"], saved["primary_amount"], saved["secondary_amount"]), (2, 1, 0, 3))

    def test_ignored_or_rewritten_summary_and_target_writes_roll_back_with_specific_reason(self):
        triggers = (
            ("BEFORE UPDATE ON admin_item_batch_targets BEGIN SELECT RAISE(IGNORE);", "batch_target_write_rejected"),
            ("BEFORE UPDATE ON admin_batch_progress_summaries WHEN NEW.valid=1 BEGIN SELECT RAISE(IGNORE);", "batch_summary_write_rejected"),
            ("AFTER UPDATE ON admin_item_batch_targets WHEN NEW.user_id='a' BEGIN UPDATE admin_item_batch_targets SET status='late' WHERE user_id='b';", "batch_target_write_rejected"),
            ("AFTER UPDATE ON admin_batch_progress_summaries WHEN NEW.valid=1 BEGIN UPDATE admin_batch_progress_summaries SET completed=99;", "batch_summary_write_rejected"),
        )
        for trigger, reason in triggers:
            with self.subTest(trigger=trigger):
                with DatabaseUnitOfWork(self.database) as uow:
                    ensure_summary(uow, "item", "op", "grant")
                    uow.execute("CREATE TRIGGER reject_progress " + trigger + " END")
                with self.assertRaises(DomainError) as caught:
                    with DatabaseUnitOfWork(self.database) as uow:
                        record_target(uow, "item", "op", "a", self.values("item"), action="grant")
                self.assertEqual(caught.exception.details, {"reason": reason, "subject": "a"})
                with DatabaseUnitOfWork(self.database) as uow:
                    self.assertEqual(read_summary(uow, "item", "op")["completed"], 0)
                    self.assertEqual([row["status"] for row in uow.query_all("SELECT status FROM admin_item_batch_targets")], ["pending", "pending"])
                    uow.execute("DROP TRIGGER reject_progress")
