from __future__ import annotations

import sqlite3
import tempfile
import unittest
from pathlib import Path

from nonebot_plugin_xiuxian_2.features.back.equipment_application import EquipmentApplication
from nonebot_plugin_xiuxian_2.features.back.migrations import apply_equipment, apply_equipment_receipts
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from nonebot_plugin_xiuxian_2.plugin import build_migrations, migrations_for_database
from tests.test_db_backend import db_backend


class EquipmentApplicationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.database = Path(self.temp_dir.name) / "equipment.sqlite3"
        with db_backend.transaction(self.database) as conn:
            conn.execute(
                "CREATE TABLE back (user_id TEXT NOT NULL,goods_id INTEGER NOT NULL,"
                "goods_num INTEGER NOT NULL,state INTEGER DEFAULT 0,update_time TEXT,"
                "action_time TEXT,UNIQUE(user_id,goods_id))"
            )
            conn.execute(
                "CREATE TABLE BuffInfo (user_id TEXT PRIMARY KEY,faqi_buff INTEGER DEFAULT 0,"
                "armor_buff INTEGER DEFAULT 0)"
            )
            conn.execute("INSERT INTO BuffInfo VALUES (%s,%s,%s)", ("u1", 101, 0))
            conn.execute("INSERT INTO back VALUES (%s,%s,%s,%s,NULL,NULL)", ("u1", 101, 1, 1))
            conn.execute("INSERT INTO back VALUES (%s,%s,%s,%s,NULL,NULL)", ("u1", 102, 1, 0))
            conn.execute("INSERT INTO back VALUES (%s,%s,%s,%s,NULL,NULL)", ("u1", 7001, 1, 0))
        with DatabaseUnitOfWork(self.database) as uow:
            apply_equipment(uow)
            apply_equipment_receipts(uow)
        self.application = EquipmentApplication(self.database)

    def tearDown(self) -> None:
        self.temp_dir.cleanup()

    def scalar(self, sql, params=()):
        with db_backend.connection(self.database) as conn:
            row = conn.execute(sql, params).fetchone()
            return row[0] if row else None

    def test_equipment_replacement_updates_slot_and_item_states(self) -> None:
        result = self.application.change("equip-1", "u1", 102, "法器", equip=True)

        self.assertEqual((result.status, result.previous_id), ("equipped", 101))
        self.assertEqual(self.scalar("SELECT faqi_buff FROM BuffInfo WHERE user_id=%s", ("u1",)), 102)
        self.assertEqual(self.scalar("SELECT state FROM back WHERE user_id=%s AND goods_id=%s", ("u1", 101)), 0)
        self.assertEqual(self.scalar("SELECT state FROM back WHERE user_id=%s AND goods_id=%s", ("u1", 102)), 1)
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            receipt = uow.query_one(
                "SELECT outcome_status,result_status,reason,subject FROM equipment_operations WHERE operation_id=?",
                ("equip-1",),
            )
        self.assertEqual(
            (receipt["outcome_status"], receipt["result_status"], receipt["reason"], receipt["subject"]),
            ("applied", "equipped", "", ""),
        )

    def test_unequip_and_duplicate_replay(self) -> None:
        unequipped = self.application.change("unequip-1", "u1", 101, "法器", equip=False)
        first = self.application.change("equip-repeat", "u1", 102, "法器", equip=True)
        second = self.application.change("equip-repeat", "u1", 102, "法器", equip=True)

        self.assertEqual(unequipped.status, "unequipped")
        self.assertEqual((first.status, second.status), ("equipped", "duplicate"))
        self.assertEqual(self.scalar("SELECT faqi_buff FROM BuffInfo WHERE user_id=%s", ("u1",)), 102)

    def test_conflict_and_invalid_transitions_do_not_mutate(self) -> None:
        first = self.application.change("conflict", "u1", 102, "法器", equip=True)
        conflict = self.application.change("conflict", "u1", 101, "法器", equip=True)
        missing = self.application.change("missing", "u1", 999, "法器", equip=True)
        wrong = self.application.change("wrong", "u1", 101, "法器", equip=False)

        self.assertEqual((first.status, conflict.status, missing.status, wrong.status), ("equipped", "state_changed", "item_missing", "not_equipped"))
        self.assertEqual((conflict.reason, conflict.subject), ("operation_conflict", "operation"))
        self.assertEqual((missing.reason, missing.subject), ("item_missing", "item:999"))
        self.assertEqual((wrong.reason, wrong.subject), ("not_equipped", "item:101"))
        self.assertEqual(self.scalar("SELECT faqi_buff FROM BuffInfo WHERE user_id=%s", ("u1",)), 102)

    def test_rejected_receipt_replays_after_state_is_repaired(self) -> None:
        first = self.application.change("missing-replay", "u1", 999, "法器", equip=True)
        self.assertEqual((first.status, first.reason, first.subject), ("item_missing", "item_missing", "item:999"))

        with db_backend.transaction(self.database) as conn:
            conn.execute("INSERT INTO back VALUES (%s,%s,%s,%s,NULL,NULL)", ("u1", 999, 1, 0))

        replay = self.application.change("missing-replay", "u1", 999, "法器", equip=True)
        self.assertEqual((replay.status, replay.reason, replay.subject), ("item_missing", "item_missing", "item:999"))
        self.assertEqual(self.scalar("SELECT state FROM back WHERE user_id=%s AND goods_id=%s", ("u1", 999)), 0)
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            row = uow.query_one(
                "SELECT outcome_status,result_status,reason,subject FROM equipment_operations WHERE operation_id=?",
                ("missing-replay",),
            )
        self.assertEqual(
            (row["outcome_status"], row["result_status"], row["reason"], row["subject"]),
            ("rejected", "item_missing", "item_missing", "item:999"),
        )

    def test_rejection_receipts_cover_buff_and_transition_guards(self) -> None:
        with db_backend.transaction(self.database) as conn:
            conn.execute("INSERT INTO back VALUES (%s,%s,%s,%s,NULL,NULL)", ("u2", 201, 1, 0))

        buff_missing = self.application.change("buff-reject", "u2", 201, "法器", equip=True)
        already = self.application.change("already-reject", "u1", 101, "法器", equip=True)
        not_equipped = self.application.change("not-reject", "u1", 102, "法器", equip=False)
        self.assertEqual((buff_missing.reason, buff_missing.subject), ("buff_missing", "BuffInfo:u2"))
        self.assertEqual((already.reason, already.subject), ("already_equipped", "item:101"))
        self.assertEqual((not_equipped.reason, not_equipped.subject), ("not_equipped", "item:102"))

        with db_backend.transaction(self.database) as conn:
            conn.execute("INSERT INTO BuffInfo VALUES (%s,%s,%s)", ("u2", 0, 0))
            conn.execute("UPDATE BuffInfo SET faqi_buff=102 WHERE user_id=%s", ("u1",))
        self.assertEqual(self.application.change("buff-reject", "u2", 201, "法器", equip=True).status, "buff_missing")
        self.assertEqual(self.application.change("already-reject", "u1", 101, "法器", equip=True).status, "already_equipped")
        self.assertEqual(self.application.change("not-reject", "u1", 102, "法器", equip=False).status, "not_equipped")

    def test_rank_rejection_is_recorded_and_replayed_after_upgrade(self) -> None:
        locked = self.application.change(
            "rank-locked", "u1", 7001, "法器", equip=True,
            user_rank=75, item_rank=54, root_type="伪灵根", added_ranks=20,
        )
        self.assertEqual(
            (locked.status, locked.reason, locked.subject),
            ("equipment_rank_insufficient", "equipment_rank_insufficient", "item:7001"),
        )
        self.assertEqual(self.scalar("SELECT faqi_buff FROM BuffInfo WHERE user_id=%s", ("u1",)), 101)
        self.assertEqual(self.scalar("SELECT state FROM back WHERE user_id=%s AND goods_id=%s", ("u1", 101)), 1)
        self.assertEqual(self.scalar("SELECT state FROM back WHERE user_id=%s AND goods_id=%s", ("u1", 7001)), 0)
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            receipt = uow.query_one(
                "SELECT outcome_status,result_status,reason,subject FROM equipment_operations "
                "WHERE operation_id=?",
                ("rank-locked",),
            )
        self.assertEqual(
            (receipt["outcome_status"], receipt["result_status"], receipt["reason"], receipt["subject"]),
            ("rejected", "equipment_rank_insufficient", "equipment_rank_insufficient", "item:7001"),
        )

        replay = self.application.change(
            "rank-locked", "u1", 7001, "法器", equip=True,
            user_rank=72, item_rank=54, root_type="伪灵根", added_ranks=20,
        )
        self.assertEqual(
            (replay.status, replay.reason, replay.subject),
            ("equipment_rank_insufficient", "equipment_rank_insufficient", "item:7001"),
        )
        self.assertEqual(self.scalar("SELECT faqi_buff FROM BuffInfo WHERE user_id=%s", ("u1",)), 101)
        self.assertEqual(self.scalar("SELECT state FROM back WHERE user_id=%s AND goods_id=%s", ("u1", 7001)), 0)

        upgraded = self.application.change(
            "rank-unlocked", "u1", 7001, "法器", equip=True,
            user_rank=72, item_rank=54, root_type="伪灵根", added_ranks=20,
        )
        self.assertEqual(upgraded.status, "equipped")
        self.assertEqual(self.scalar("SELECT faqi_buff FROM BuffInfo WHERE user_id=%s", ("u1",)), 7001)

    def test_legacy_json_spacing_is_replayed_as_the_same_payload(self) -> None:
        with db_backend.transaction(self.database) as conn:
            conn.execute("DROP TABLE equipment_operations")
            conn.execute(
                "CREATE TABLE equipment_operations ("
                "operation_id TEXT PRIMARY KEY,user_id TEXT NOT NULL,goods_id INTEGER NOT NULL,"
                "action TEXT NOT NULL,previous_id INTEGER NOT NULL DEFAULT 0,payload TEXT NOT NULL DEFAULT '',"
                "created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)"
            )
            conn.execute(
                "INSERT INTO equipment_operations(operation_id,user_id,goods_id,action,previous_id,payload) "
                "VALUES (%s,%s,%s,%s,%s,%s)",
                ("legacy-space", "u1", 102, "equip", 101, '["u1", 102, "法器", true]'),
            )
        with DatabaseUnitOfWork(self.database) as uow:
            apply_equipment(uow)
            apply_equipment_receipts(uow)

        replay = self.application.change("legacy-space", "u1", 102, "法器", equip=True)
        self.assertEqual(replay.status, "duplicate")
        self.assertEqual(self.scalar("SELECT faqi_buff FROM BuffInfo WHERE user_id=%s", ("u1",)), 101)

    def test_trigger_failure_rolls_back(self) -> None:
        with db_backend.transaction(self.database) as conn:
            conn.execute(
                "CREATE TRIGGER fail_equipment BEFORE UPDATE ON BuffInfo "
                "BEGIN SELECT RAISE(ABORT,'equipment failed'); END"
            )

        with self.assertRaises(sqlite3.IntegrityError):
            self.application.change("equip-fail", "u1", 102, "法器", equip=True)
        self.assertEqual(self.scalar("SELECT faqi_buff FROM BuffInfo WHERE user_id=%s", ("u1",)), 101)
        self.assertEqual(self.scalar("SELECT state FROM back WHERE user_id=%s AND goods_id=%s", ("u1", 101)), 1)
        self.assertEqual(self.scalar("SELECT state FROM back WHERE user_id=%s AND goods_id=%s", ("u1", 102)), 0)

    def test_request_does_not_create_missing_schema(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            database = Path(directory) / "missing.sqlite3"
            with db_backend.transaction(database) as conn:
                conn.execute("CREATE TABLE back(user_id TEXT,goods_id INTEGER,goods_num INTEGER,state INTEGER)")
                conn.execute("CREATE TABLE BuffInfo(user_id TEXT PRIMARY KEY,faqi_buff INTEGER)")
                conn.execute("INSERT INTO BuffInfo VALUES ('u',0)")
                conn.execute("INSERT INTO back VALUES ('u',1,1,0)")
            with self.assertRaises(sqlite3.OperationalError):
                EquipmentApplication(database).change("missing-schema", "u", 1, "法器", equip=True)
            with DatabaseUnitOfWork(database) as uow:
                self.assertIsNone(uow.query_one("SELECT name FROM sqlite_master WHERE name='equipment_operations'"))

    def test_migration_is_routed_only_to_game_database(self) -> None:
        migrations = build_migrations()
        routed = {
            key: {migration.version for migration in migrations_for_database(migrations, key)}
            for key in ("game_db", "player_db", "trade_db", "impart_db", "message_db")
        }
        self.assertIn("back.013", routed["game_db"])
        self.assertIn("back.019", routed["game_db"])
        for key in routed:
            if key != "game_db":
                self.assertNotIn("back.013", routed[key])
                self.assertNotIn("back.019", routed[key])


if __name__ == "__main__":
    unittest.main()
