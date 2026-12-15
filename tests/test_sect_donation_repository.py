import json
import sqlite3
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.features.economy_ledger.contribution_flow import ContributionFlowApplication
from nonebot_plugin_xiuxian_2.features.sect.application import SectApplication
from nonebot_plugin_xiuxian_2.features.sect.repository import SectRenameSqlRepository
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, OperationLedger, OutboxStore
from nonebot_plugin_xiuxian_2.infrastructure.database.economy import apply_economy_log
from tests.test_db_backend import db_backend


class SectDonationRepositoryTests(unittest.TestCase):
    def setUp(self):
        self.t = tempfile.TemporaryDirectory()
        self.db = Path(self.t.name) / "s.db"
        with db_backend.transaction(self.db) as connection:
            connection.execute(
                "CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY,sect_id INTEGER,"
                "stone INTEGER,sect_contribution INTEGER)"
            )
            connection.execute("INSERT INTO user_xiuxian VALUES('u',1,100,0)")
            connection.execute(
                "CREATE TABLE sects(sect_id INTEGER PRIMARY KEY,sect_used_stone INTEGER,"
                "sect_scale INTEGER,sect_materials INTEGER)"
            )
            connection.execute("INSERT INTO sects VALUES(1,0,0,0)")
            connection.execute(
                "CREATE TABLE sect_donation_operations(operation_id TEXT PRIMARY KEY,user_id TEXT,"
                "sect_id INTEGER,stone INTEGER,materials INTEGER)"
            )
        self.repository = SectRenameSqlRepository(self.db)

    def tearDown(self):
        self.t.cleanup()

    def snapshot(self):
        with db_backend.connection(self.db) as connection:
            return (
                tuple(connection.execute(
                    "SELECT stone,sect_contribution FROM user_xiuxian WHERE user_id='u'"
                ).fetchone()),
                tuple(connection.execute(
                    "SELECT sect_used_stone,sect_scale,sect_materials FROM sects WHERE sect_id=1"
                ).fetchone()),
                connection.execute("SELECT COUNT(*) FROM sect_donation_operations").fetchone()[0],
            )

    def prepare_effects(self):
        with DatabaseUnitOfWork(self.db) as uow:
            apply_economy_log(uow)
            OperationLedger().ensure_schema(uow)
            OutboxStore().ensure_schema(uow)

    def test_durable_donation_records_flow_and_replays_original_pending_event(self):
        self.prepare_effects()
        clock = SimpleNamespace(now=lambda: datetime(2026, 12, 15, 23, 59, 59))
        effects = Mock()
        effects.dispatch.return_value = False
        app = SectApplication(self.db, clock=clock, game_event_effects=effects)
        request = dict(operation_id="message-1", user_id="u", sect_id=1, stone=30,
                       materials=3, durable_effects=True)
        first = app.donate(**request)
        self.assertTrue(first.ok)
        self.assertTrue(first.data["effects_pending"])
        self.assertEqual(self.snapshot(), ((70, 30), (30, 30, 3), 1))
        summary = ContributionFlowApplication(self.db, clock=clock).summary("u")
        self.assertEqual((summary["records"], summary["gained"]), (1, 30))
        with DatabaseUnitOfWork(self.db, read_only=True) as uow:
            row = OutboxStore().get(uow, first.data["effects_event_id"])
            event = json.loads(row["payload_json"])
            self.assertEqual((row["event_type"], row["status"]), ("game_event.projection", "pending"))
            self.assertEqual((event["event_key"], event["amount"], event["occurred_at"]),
                             ("sect_donate", 30, "2026-12-15T23:59:59"))
            self.assertEqual(event["meta"]["sect_contribution_delta"], 30)
            self.assertTrue(event["meta"]["skip_statistics"])
        clock.now = lambda: datetime(2026, 12, 16, 0, 1)
        restarted = SectApplication(self.db, clock=clock, game_event_effects=effects)
        replay = restarted.donate(**request)
        self.assertTrue(replay.ok and replay.replayed)
        self.assertEqual(effects.dispatch.call_count, 2)
        effects.dispatch.assert_called_with(first.data["effects_event_id"])
        self.assertEqual(self.snapshot(), ((70, 30), (30, 30, 3), 1))
        conflict = restarted.donate(**{**request, "stone": 31})
        self.assertEqual(conflict.code, "operation_conflict")
        self.assertEqual(effects.dispatch.call_count, 2)
        with DatabaseUnitOfWork(self.db, read_only=True) as uow:
            self.assertEqual(OutboxStore().get(uow, row["event_id"]), row)
            self.assertEqual(uow.query_one("SELECT COUNT(*) AS n FROM economy_log")["n"], 1)

    def test_durable_writes_roll_back_and_same_request_recovers(self):
        self.prepare_effects()
        for table, step in (("economy_log", "economy"), ("domain_outbox", "outbox")):
            with self.subTest(table=table):
                with db_backend.transaction(self.db) as connection:
                    connection.execute(f"CREATE TRIGGER refuse_effect BEFORE INSERT ON {table} "
                                       "BEGIN SELECT RAISE(IGNORE); END")
                before = self.snapshot()
                result = self.repository.donate(table, "u", 1, 30, 3, durable_effects=True)
                self.assertEqual((result["status"], result["reason"], result["subject"]),
                                 ("write_rejected", f"sect_donation_{step}_write_rejected", table))
                self.assertEqual(self.snapshot(), before)
                with db_backend.transaction(self.db) as connection:
                    for effects_table in ("economy_log", "domain_outbox"):
                        self.assertEqual(connection.execute(f"SELECT COUNT(*) FROM {effects_table}").fetchone()[0],
                                         before[2])
                    connection.execute("DROP TRIGGER refuse_effect")
                recovered = self.repository.donate(table, "u", 1, 30, 3, durable_effects=True)
                self.assertEqual(recovered["status"], "donated")

    def test_durable_mode_keeps_legacy_receipt_and_requires_existing_schema(self):
        legacy = self.repository.donate("legacy", "u", 1, 30, 3)
        self.assertEqual(legacy["status"], "donated")
        replay = self.repository.donate("legacy", "u", 1, 30, 3, durable_effects=True)
        self.assertEqual(replay["status"], "duplicate")
        self.assertNotIn("effects_event_id", replay)
        before = self.snapshot()
        missing = self.repository.donate("missing", "u", 1, 30, 3, durable_effects=True)
        self.assertEqual((missing["reason"], missing["subject"]), ("schema_missing", "economy_log"))
        self.assertEqual(self.snapshot(), before)
        self.prepare_effects()
        replay = self.repository.donate("legacy", "u", 1, 30, 3, durable_effects=True)
        self.assertNotIn("effects_event_id", replay)
        with DatabaseUnitOfWork(self.db, read_only=True) as uow:
            self.assertEqual(uow.query_one("SELECT COUNT(*) AS n FROM economy_log")["n"], 0)
            self.assertEqual(uow.query_one("SELECT COUNT(*) AS n FROM domain_outbox")["n"], 0)

    def test_success_duplicate_and_insufficient(self):
        first = self.repository.donate("x", "u", 1, 30, 3)
        duplicate = self.repository.donate("x", "u", 1, 99, 9)
        insufficient = self.repository.donate("y", "u", 1, 100, 1)
        self.assertEqual(
            (first["status"], duplicate["status"], insufficient["status"]),
            ("donated", "operation_conflict", "stone_insufficient"),
        )

    def test_large_donation_values_are_exact_and_rounded_legacy_receipts_are_rejected(self):
        stone, materials = 10**25, 10**26
        with db_backend.transaction(self.db) as connection:
            connection.execute(
                "UPDATE user_xiuxian SET stone=? WHERE user_id='u'",
                (str(2 * stone).encode("ascii"),),
            )

        first = self.repository.donate("large", "u", 1, stone, materials)
        self.assertEqual(first["status"], "donated")
        with DatabaseUnitOfWork(self.db, read_only=True) as uow:
            sect = uow.query_one(
                "SELECT sect_used_stone,sect_scale,sect_materials,"
                "typeof(sect_scale) AS scale_type FROM sects WHERE sect_id=1"
            )
            receipt = uow.query_one(
                "SELECT stone,materials,typeof(materials) AS materials_type "
                "FROM sect_donation_operations WHERE operation_id='large'"
            )
            self.assertEqual(
                tuple(int(sect[key]) for key in ("sect_used_stone", "sect_scale", "sect_materials")),
                (stone, stone, materials),
            )
            self.assertEqual((sect["scale_type"], receipt["materials_type"]), ("blob", "blob"))
            self.assertEqual((int(receipt["stone"]), int(receipt["materials"])), (stone, materials))

        replay = self.repository.donate("large", "u", 1, stone, materials)
        self.assertEqual(replay["status"], "duplicate")
        self.assertEqual(self.repository.donate("after-large", "u", 1, 1, 1)["status"], "donated")
        with DatabaseUnitOfWork(self.db, read_only=True) as uow:
            sect = uow.query_one("SELECT sect_scale,sect_materials FROM sects WHERE sect_id=1")
            self.assertEqual((int(sect["sect_scale"]), int(sect["sect_materials"])),
                             (stone + 1, materials + 1))

        with db_backend.transaction(self.db) as connection:
            connection.execute(
                "INSERT INTO sect_donation_operations(operation_id,user_id,sect_id,stone,materials) "
                "VALUES('legacy-real','u',1,10,?)",
                (float(materials),),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT typeof(materials) FROM sect_donation_operations WHERE operation_id='legacy-real'"
                ).fetchone()[0],
                "real",
            )
        with self.assertRaises(DomainError) as caught:
            self.repository.donate("legacy-real", "u", 1, 10, materials)
        self.assertEqual(caught.exception.details.get("reason"), "materials_precision_lost_real")

    def test_ignore_at_each_write_returns_reason_and_recovers(self):
        cases = (
            ("user_xiuxian", "UPDATE", "sect_donation_member_write_rejected", "actor"),
            ("sects", "UPDATE", "sect_donation_assets_write_rejected", "sect"),
            ("sect_donation_operations", "INSERT", "sect_donation_receipt_write_rejected", "actor"),
        )
        for table, verb, reason, subject in cases:
            with self.subTest(table=table):
                with db_backend.transaction(self.db) as connection:
                    connection.execute(
                        f"CREATE TRIGGER refuse_donation BEFORE {verb} ON {table} "
                        "BEGIN SELECT RAISE(IGNORE); END"
                    )
                before = self.snapshot()
                failed = self.repository.donate("recover-" + table, "u", 1, 30, 3)
                self.assertEqual(
                    (failed["status"], failed["reason"], failed["subject"]),
                    ("write_rejected", reason, subject),
                )
                self.assertEqual(self.snapshot(), before)
                with db_backend.transaction(self.db) as connection:
                    connection.execute("DROP TRIGGER refuse_donation")
                recovered = self.repository.donate("recover-" + table, "u", 1, 30, 3)
                self.assertEqual(recovered["status"], "donated")
                self.assertEqual(self.snapshot()[2], before[2] + 1)

    def test_trigger_rewrite_is_rejected_and_rolled_back(self):
        with db_backend.transaction(self.db) as connection:
            connection.execute(
                "CREATE TRIGGER rewrite_donation AFTER UPDATE OF sect_contribution ON user_xiuxian "
                "BEGIN UPDATE user_xiuxian SET sect_contribution=sect_contribution+1 "
                "WHERE user_id=NEW.user_id; END"
            )
        before = self.snapshot()
        result = self.repository.donate("rewrite", "u", 1, 30, 3)
        self.assertEqual(
            (result["status"], result["reason"]),
            ("write_rejected", "sect_donation_member_write_rejected"),
        )
        self.assertEqual(self.snapshot(), before)

    def test_abort_is_transparent_and_rolls_back(self):
        with db_backend.transaction(self.db) as connection:
            connection.execute(
                "CREATE TRIGGER abort_donation BEFORE INSERT ON sect_donation_operations "
                "BEGIN SELECT RAISE(ABORT,'donation receipt failed'); END"
            )
        before = self.snapshot()
        with self.assertRaises(sqlite3.IntegrityError):
            self.repository.donate("abort", "u", 1, 30, 3)
        self.assertEqual(self.snapshot(), before)


if __name__ == "__main__":
    unittest.main()
