from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
import sqlite3
import tempfile
import unittest

import nonebot

nonebot.init()

from nonebot_plugin_xiuxian_2.core.result import OperationOutcome
from nonebot_plugin_xiuxian_2.features.logs.history_repository import MessageHistoryRepository
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, OperationLedger
from nonebot_plugin_xiuxian_2.infrastructure.database.audit_retention import prune_operation_audit
from nonebot_plugin_xiuxian_2.plugin import apply_platform_schema


class A10DateRangeFilterTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.db = Path(self.temp.name) / "message.db"
        with sqlite3.connect(self.db) as conn:
            conn.execute(
                "CREATE TABLE messages("
                "id INTEGER PRIMARY KEY, adapter TEXT, bot_id TEXT, direction TEXT, scene TEXT, "
                "message_id TEXT, reference_id TEXT, source_message_id TEXT, group_id TEXT, "
                "group_name TEXT, user_id TEXT, username TEXT, nickname TEXT, avatar TEXT, "
                "content TEXT, reply_used_count INTEGER, created_at TEXT)"
            )
            rows = [
                (1, "QQ", "b1", "recv", "group", "m1", "", "", "g1", "G", "u1", "A", "", "", "day start", 0, "2026-10-08 00:00:00"),
                (2, "QQ", "b1", "recv", "group", "m2", "", "", "g1", "G", "u1", "A", "", "", "day iso", 0, "2026-10-08T23:59:59"),
                (3, "QQ", "b1", "recv", "group", "m3", "", "", "g1", "G", "u1", "A", "", "", "prev day", 0, "2026-10-07 23:59:59"),
                (4, "QQ", "b1", "recv", "group", "m4", "", "", "g1", "G", "u1", "A", "", "", "next day", 0, "2026-10-09 00:00:00"),
            ]
            conn.executemany("INSERT INTO messages VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", rows)
            conn.execute(
                "CREATE INDEX idx_test_group_created ON messages(scene, adapter, group_id, created_at, id)"
            )

    def test_list_since_date_uses_range_without_substr(self) -> None:
        repo = MessageHistoryRepository(self.db)
        result = repo.list_since(scene="group", target_id="g1", adapter="QQ", date="2026-10-08", last_row_id=0)
        self.assertEqual(result["rows"] and [r["id"] for r in result["rows"]], [1, 2])

        # Static contract: repository no longer wraps created_at in substr for date filters.
        src = Path(
            __import__("inspect").getsourcefile(MessageHistoryRepository)
        ).read_text(encoding="utf-8")
        self.assertNotIn("substr(CAST(created_at AS TEXT), 1, 10) = ?", src)
        self.assertNotIn('where.append("substr(CAST(created_at AS TEXT), 1, 10) = ?")', src)

    def test_date_range_boundary_and_query_plan(self) -> None:
        repo = MessageHistoryRepository(self.db)
        before = repo.list_before(scene="group", target_id="g1", adapter="QQ", date="2026-10-08", before_row_id=100)
        self.assertEqual(sorted(r["id"] for r in before["rows"]), [1, 2])

        listed = repo.list_messages(scene="group", group_id="g1", adapter="QQ", date="2026-10-08")
        self.assertEqual(sorted(r["id"] for r in listed["rows"]), [1, 2])
        empty = repo.list_messages(scene="group", group_id="g1", adapter="QQ", date="2026-10-10")
        self.assertEqual(empty["total"], 0)

        with sqlite3.connect(self.db) as conn:
            plan = conn.execute(
                "EXPLAIN QUERY PLAN SELECT * FROM messages WHERE id > ? AND scene = ? AND created_at >= ? AND created_at < ? ORDER BY id ASC LIMIT 200",
                (0, "group", "2026-10-08", "2026-10-09"),
            ).fetchall()
            detail = " ".join(str(r[3]) for r in plan)
        self.assertIn("idx_test_group_created", detail)

    def test_real_message_schema_date_query_uses_time_index(self) -> None:
        from nonebot_plugin_xiuxian_2.infrastructure.database.message_store import apply_message_store_schema

        schema_db = Path(self.temp.name) / "real_message.db"
        with DatabaseUnitOfWork(str(schema_db)) as uow:
            apply_message_store_schema(uow)
            # list_messages orders by created_at DESC: composite time index avoids sorting and narrows the date.
            plan = uow.query_all(
                "EXPLAIN QUERY PLAN SELECT * FROM messages "
                "WHERE scene = ? AND adapter = ? AND group_id = ? AND created_at >= ? AND created_at < ? "
                "ORDER BY created_at DESC, id DESC LIMIT 50 OFFSET 0",
                ("group", "QQ", "g1", "2026-10-08", "2026-10-09"),
            )
            detail = " ".join(str(row.get("detail", "")) for row in plan)
            self.assertIn("idx_messages_group_time", detail)
            self.assertNotIn("TEMP B-TREE", detail)

            # list_since without date keeps its primary-key id range search.
            plan = uow.query_all(
                "EXPLAIN QUERY PLAN SELECT * FROM messages "
                "WHERE id > ? AND scene = ? AND adapter = ? AND created_at >= ? AND created_at < ? AND group_id = ? "
                "ORDER BY id ASC LIMIT 200",
                (0, "group", "QQ", "2026-10-08", "2026-10-09", "g1"),
            )
            detail_since = " ".join(str(row.get("detail", "")) for row in plan)
            self.assertIn("idx_messages_group_latest", detail_since)
            self.assertIn("id>?", detail_since.replace(" ", ""))


class A8AuditRetentionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.db = Path(self.temp.name) / "game.db"
        with DatabaseUnitOfWork(self.db) as uow:
            apply_platform_schema(uow)

    def test_prune_deletes_only_old_audit_rows_in_batches_and_keeps_ledger(self) -> None:
        ledger = OperationLedger()
        base = datetime(2026, 12, 31, 12, 0, 0, tzinfo=timezone.utc)
        with DatabaseUnitOfWork(self.db) as uow:
            for idx in range(7):
                ledger.begin(uow, f"op-{idx}", "demo.act", {"user_id": "u", "idx": idx})
                age_days = 45 if idx < 4 else 2
                stamp = (base - timedelta(days=age_days)).isoformat()
                uow.execute(
                    "INSERT INTO operation_audit(operation_id,action,status,before_json,after_json,consumed_json,granted_json,category,occurred_at,created_at) "
                    "VALUES(?,?,?,?,?,?,?,?,?,?)",
                    (f"op-{idx}", "demo.act", "applied", "{}", "{}", "{}", "{}", "demo", stamp, stamp),
                )

        first = prune_operation_audit(self.db, retention_days=30, max_rows=3, batch_size=2, now=base)
        self.assertEqual(first["deleted"], 3)
        self.assertGreaterEqual(first["batches"], 2)

        second = prune_operation_audit(self.db, retention_days=30, max_rows=100, batch_size=50, now=base)
        self.assertEqual(second["deleted"], 1)

        third = prune_operation_audit(self.db, retention_days=30, now=base)
        self.assertEqual(third["deleted"], 0)

        with DatabaseUnitOfWork(self.db, read_only=True) as uow:
            remaining = uow.query_all("SELECT operation_id FROM operation_audit ORDER BY audit_id")
            self.assertEqual([r["operation_id"] for r in remaining], ["op-4", "op-5", "op-6"])
            # operation_ledger idempotency rows are never pruned.
            ledger_count = uow.query_one("SELECT COUNT(*) AS n FROM operation_ledger")["n"]
            self.assertEqual(ledger_count, 7)


if __name__ == "__main__":
    unittest.main()


class A7A15MessageCleanupBatchingTests(unittest.TestCase):
    def test_keep_days_cleanup_deletes_in_batches_without_unbounded_transaction(self):
        from unittest.mock import patch
        from nonebot_plugin_xiuxian_2.infrastructure.database import message_archive as message_db

        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        db_path = Path(tmp.name) / "message.db"
        with sqlite3.connect(db_path) as conn:
            conn.execute(
                "CREATE TABLE messages(id INTEGER PRIMARY KEY, scene TEXT, created_at TEXT)"
            )
            conn.executemany(
                "INSERT INTO messages(id, scene, created_at) VALUES(?,?,?)",
                [(i, "group", "2020-01-01 00:00:00") for i in range(1, 1251)],
            )
            conn.commit()

        from nonebot_plugin_xiuxian_2.infrastructure.database import backend as db_backend
        conn = db_backend.connect(db_path)
        try:
            conn.execute("INSERT INTO messages VALUES(999999,'group','2020-01-01 00:00:00')")
            with patch.object(message_db, "_vacuum_message_db") as vacuum:
                deleted = message_db._cleanup_message_db_by_keep_days(conn, 30, 0)
            self.assertEqual(deleted, 1250)
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM messages").fetchone()[0], 0)
            vacuum.assert_called_once()
        finally:
            conn.close()

    def test_vacuum_skips_active_transaction(self):
        from nonebot_plugin_xiuxian_2.infrastructure.database import message_archive as message_db

        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        db_path = Path(tmp.name) / "message.db"
        with sqlite3.connect(db_path) as conn:
            conn.execute("CREATE TABLE messages(id INTEGER PRIMARY KEY, content TEXT)")
            conn.execute("INSERT INTO messages VALUES(1,'x')")
            conn.commit()
            conn.execute("INSERT INTO messages VALUES(2,'y')")
            self.assertTrue(conn.in_transaction)
            message_db._vacuum_message_db(conn)
            self.assertTrue(conn.in_transaction)
