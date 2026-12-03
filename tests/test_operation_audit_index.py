from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from nonebot_plugin_xiuxian_2.core.result import OperationOutcome
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, MigrationRunner, OperationLedger
from nonebot_plugin_xiuxian_2.plugin import apply_operation_audit_indexes, build_migrations, migrations_for_database


class OperationAuditIndexTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.database = Path(self.temp.name) / "ledger.db"
        self.ledger = OperationLedger()
        with DatabaseUnitOfWork(self.database) as uow:
            self.ledger.ensure_schema(uow)

    def test_new_startup_migration_routes_with_platform_schema_to_all_databases(self):
        catalog = build_migrations()
        MigrationRunner(catalog)
        for key in ("game_db", "player_db", "trade_db", "impart_db", "message_db", "other_db"):
            with self.subTest(database=key):
                platform = [m.version for m in migrations_for_database(catalog, key) if m.version.startswith("platform.")]
                self.assertEqual(platform, ["platform.001", "platform.002"])

    def test_upgrade_preserves_audit_rows_and_old_migration_history(self):
        platform = tuple(m for m in build_migrations() if m.version.startswith("platform."))
        with DatabaseUnitOfWork(self.database) as uow:
            MigrationRunner(platform[:1]).apply(uow)
            self._history(uow)
            old_rows = uow.query_all("SELECT * FROM operation_audit ORDER BY audit_id")
            old_migration = uow.query_one("SELECT * FROM schema_migrations WHERE version='platform.001'")
        with DatabaseUnitOfWork(self.database) as uow:
            runner = MigrationRunner(platform)
            self.assertEqual(runner.apply(uow), ["platform.002"])
            self.assertEqual(runner.apply(uow), [])
            self.assertEqual(old_rows, uow.query_all("SELECT * FROM operation_audit ORDER BY audit_id"))
            self.assertEqual(old_migration, uow.query_one("SELECT * FROM schema_migrations WHERE version='platform.001'"))
            columns = [row[2] for row in uow.execute("PRAGMA index_info(operation_audit_operation_action)").fetchall()]
            self.assertEqual(columns, ["operation_id", "action"])

    def _history(self, uow):
        for index, (operation, action) in enumerate((
            ("same", "test.action"), ("other", "test.action"), ("same", "test.action"), ("same", "other.action"),
        )):
            uow.execute("INSERT INTO operation_audit(operation_id,action,status,occurred_at,created_at) VALUES(?,?,'failed',?,?)",
                        (operation, action, f"old-{index}", f"old-{index}"))

    def test_count_and_latest_use_index_without_changing_duplicate_action_semantics(self):
        with DatabaseUnitOfWork(self.database) as uow:
            self._history(uow)
            apply_operation_audit_indexes(uow)
            queries = (
                "SELECT COUNT(*) AS n FROM operation_audit WHERE operation_id=? AND action=?",
                "SELECT audit_id FROM operation_audit WHERE operation_id=? AND action=? ORDER BY audit_id DESC LIMIT 1",
            )
            self.assertEqual(uow.query_one(queries[0], ("same", "test.action"))["n"], 2)
            self.assertEqual(uow.query_one(queries[1], ("same", "test.action"))["audit_id"], 3)
            self.assertIsNone(uow.query_one(queries[1], ("missing", "test.action")))
            for sql in queries:
                detail = " ".join(str(row[3]) for row in uow.execute("EXPLAIN QUERY PLAN " + sql, ("same", "test.action")).fetchall())
                self.assertIn("operation_audit_operation_action", detail)
                self.assertNotIn("SCAN operation_audit", detail)
                self.assertNotIn("TEMP B-TREE", detail)

    def test_finish_appends_to_existing_history_without_collapsing_actions(self):
        with DatabaseUnitOfWork(self.database) as uow:
            self._history(uow)
            apply_operation_audit_indexes(uow)
            self.ledger.begin(uow, "same", "test.action", {})
            self.ledger.finish(uow, OperationOutcome.applied("same", "test.action", granted={"item": ((1, 2),)}))
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            self.assertEqual(uow.query_one("SELECT COUNT(*) AS n FROM operation_audit WHERE operation_id='same' AND action='test.action'")["n"], 3)
            self.assertEqual(uow.query_one("SELECT COUNT(*) AS n FROM operation_audit WHERE operation_id='same' AND action='other.action'")["n"], 1)
            self.assertTrue(self.ledger.get(uow, "same", "test.action").outcome().ok)

    def test_extra_same_operation_audit_insert_still_rejects_and_rolls_back(self):
        with DatabaseUnitOfWork(self.database) as uow:
            apply_operation_audit_indexes(uow)
            self.ledger.begin(uow, "same", "test.action", {})
            uow.execute("CREATE TRIGGER extra_audit AFTER INSERT ON operation_audit BEGIN "
                        "INSERT INTO operation_audit(operation_id,action,status,occurred_at,created_at) "
                        "VALUES(NEW.operation_id,NEW.action,NEW.status,NEW.occurred_at,NEW.created_at); END")
        with patch("nonebot_plugin_xiuxian_2.infrastructure.database.ledger.emit") as emitted:
            with self.assertRaisesRegex(RuntimeError, "operation audit finish write rejected"):
                with DatabaseUnitOfWork(self.database) as uow:
                    self.ledger.finish(uow, OperationOutcome.applied("same", "test.action"))
            emitted.assert_not_called()
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            self.assertEqual(uow.query_one("SELECT COUNT(*) AS n FROM operation_audit")["n"], 0)
            self.assertEqual(self.ledger.get(uow, "same", "test.action").status, "started")
