from __future__ import annotations

import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from nonebot_plugin_xiuxian_2.features.back.accessory_upgrade_application import (
    AccessoryUpgradeApplication,
)
from nonebot_plugin_xiuxian_2.features.back.migrations import apply_accessory_affix_operations
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from nonebot_plugin_xiuxian_2.infrastructure.database.attached_uow import AttachedDatabaseUnitOfWork


class FixedRandom:
    def sample(self, values, count):
        return list(values)[:count]

    def uniform(self, low, high):
        return low


class AccessoryUpgradeApplicationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        root = Path(self.temp.name)
        self.game, self.player = root / "game.db", root / "player.db"
        self.main = {
            "uid": "main",
            "item_id": 101,
            "name": "烈阳戒指",
            "part": "戒指",
            "set_type": "烈阳",
            "quality": 3,
            "wash_count": 8,
            "affixes": [
                {"type": "攻击", "value": 0.12},
                {"type": "速度", "value": 20},
            ],
            "locked_affixes": [0],
        }
        self.material_one = dict(self.main, uid="material-1", wash_count=0)
        self.material_two = dict(self.main, uid="material-2", wash_count=2)
        self.other = dict(self.main, uid="other", item_id=999)
        equipped = {"戒指": self.main}
        bag = [self.material_one, self.material_two, self.other]
        with sqlite3.connect(self.player) as conn:
            conn.execute(
                "CREATE TABLE player_accessory(user_id TEXT PRIMARY KEY,equipped TEXT,bag TEXT)"
            )
            conn.execute(
                "INSERT INTO player_accessory VALUES(?,?,?)",
                ("u", json.dumps(equipped, ensure_ascii=False), json.dumps(bag, ensure_ascii=False)),
            )
        with DatabaseUnitOfWork(self.game) as uow:
            apply_accessory_affix_operations(uow)
        self.application = AccessoryUpgradeApplication(
            self.game, self.player, random_source=FixedRandom()
        )

    def tearDown(self) -> None:
        self.temp.cleanup()

    def state(self):
        with sqlite3.connect(self.player) as conn:
            row = conn.execute(
                "SELECT equipped,bag FROM player_accessory WHERE user_id='u'"
            ).fetchone()
        return json.loads(row[0]), json.loads(row[1])

    def test_upgrade_replay_fills_affix_and_consumes_materials(self) -> None:
        equipped, bag = self.state()
        first = self.application.upgrade(
            "upgrade-1",
            "u",
            "戒指",
            equipped,
            bag,
            ("material-1", "material-2"),
        )
        duplicate = self.application.upgrade(
            "upgrade-1",
            "u",
            "戒指",
            equipped,
            bag,
            ("material-1", "material-2"),
        )
        self.assertEqual((first.status, duplicate.status), ("applied", "duplicate"))
        self.assertEqual(first.affected, 2)
        self.assertEqual(first.accessory["quality"], 4)
        self.assertEqual(first.accessory["wash_count"], 0)
        self.assertEqual(len(first.accessory["affixes"]), 3)
        self.assertEqual(first.accessory["locked_affixes"], [0])
        self.assertEqual([item["uid"] for item in self.state()[1]], ["other"])

    def test_verbatim_projection_skips_canonical_reencoding(self) -> None:
        equipped, bag = self.state()
        repository = self.application.repository
        with patch.object(repository, "_state_matches", wraps=repository._state_matches) as fallback:
            result = self.application.upgrade(
                "verbatim", "u", "戒指", equipped, bag, ("material-1", "material-2"),
            )
        self.assertEqual(result.status, "applied")
        fallback.assert_not_called()
        self.assertEqual(self.state()[1], [self.other])

    def test_serialization_rewrite_keeps_semantic_projection_and_replay(self) -> None:
        execute = AttachedDatabaseUnitOfWork.execute

        def reencode(uow, sql, parameters=()):
            cursor = execute(uow, sql, parameters)
            if sql.startswith("UPDATE player_data.player_accessory SET equipped=?,bag=?"):
                encoded = tuple(
                    json.dumps(json.loads(value), ensure_ascii=True, sort_keys=True, indent=2)
                    for value in parameters[:2]
                )
                execute(uow, "UPDATE player_data.player_accessory SET equipped=?,bag=? WHERE user_id=?",
                        (*encoded, parameters[2]))
            return cursor

        equipped, bag = self.state()
        repository = self.application.repository
        with patch.object(AttachedDatabaseUnitOfWork, "execute", reencode), \
                patch.object(repository, "_state_matches", wraps=repository._state_matches) as fallback:
            result = self.application.upgrade(
                "reencoded", "u", "戒指", equipped, bag, ("material-1", "material-2"),
            )
        self.assertEqual(result.status, "applied")
        self.assertEqual(fallback.call_count, 2)
        self.assertEqual(self.state()[1], [self.other])
        before_replay = self.snapshot()
        duplicate = self.application.upgrade(
            "reencoded", "u", "戒指", equipped, bag, ("material-1", "material-2"),
        )
        self.assertEqual((duplicate.status, duplicate.accessory), ("duplicate", result.accessory))
        self.assertEqual(self.snapshot(), before_replay)

    def test_invalid_json_projection_rolls_back_and_recovers(self) -> None:
        self.assert_rejected_write(
            self.player, "AFTER UPDATE OF equipped ON player_accessory",
            "UPDATE player_accessory SET bag='{' WHERE user_id=NEW.user_id",
            "accessory_upgrade_state_projection_mismatch",
        )

    def test_untouched_column_rewrite_is_still_rejected(self) -> None:
        with sqlite3.connect(self.player) as conn:
            conn.execute("ALTER TABLE player_accessory ADD COLUMN preset_1 TEXT")
            conn.execute("UPDATE player_accessory SET preset_1='original'")
        self.assert_rejected_write(
            self.player, "AFTER UPDATE OF equipped ON player_accessory",
            "UPDATE player_accessory SET preset_1='changed' WHERE user_id=NEW.user_id",
            "accessory_upgrade_state_projection_mismatch",
        )

    def test_stale_snapshot_and_material_mismatch_do_not_mutate(self) -> None:
        equipped, bag = self.state()
        stale = dict(equipped, 戒指=dict(self.main, wash_count=99))
        self.assertEqual(
            self.application.upgrade(
                "stale", "u", "戒指", stale, bag, ("material-1", "material-2")
            ).status,
            "state_changed",
        )
        mismatch = dict(self.material_one, item_id=999)
        mismatched_bag = [mismatch, self.material_two, self.other]
        self.assertEqual(
            self.application.upgrade(
                "mismatch",
                "u",
                "戒指",
                equipped,
                mismatched_bag,
                ("material-1", "material-2"),
            ).status,
            "material_mismatch",
        )
        self.assertEqual(self.state(), (equipped, bag))

    def test_domain_validation_and_trigger_failure(self) -> None:
        equipped, bag = self.state()
        self.assertEqual(
            self.application.upgrade(
                "missing", "u", "戒指", equipped, bag, ("missing", "material-2")
            ).status,
            "material_missing",
        )
        max_equipped = dict(equipped, 戒指=dict(self.main, quality=5))
        self.assertEqual(
            self.application.upgrade(
                "max", "u", "戒指", max_equipped, bag, ("material-1", "material-2")
            ).status,
            "max_quality",
        )
        with sqlite3.connect(self.game) as conn:
            conn.execute(
                "CREATE TRIGGER fail_upgrade BEFORE INSERT ON accessory_transaction_operations "
                "BEGIN SELECT RAISE(ABORT,'reject'); END"
            )
        before = self.state()
        with self.assertRaises(sqlite3.IntegrityError):
            self.application.upgrade(
                "rollback", "u", "戒指", equipped, bag, ("material-1", "material-2")
            )
        self.assertEqual(self.state(), before)

    def test_request_requires_startup_migration(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            game = Path(directory) / "game.db"
            with self.assertRaises(sqlite3.OperationalError):
                AccessoryUpgradeApplication(game, self.player).upgrade(
                    "no-ddl",
                    "u",
                    "戒指",
                    self.state()[0],
                    self.state()[1],
                    ("material-1", "material-2"),
                )
            with sqlite3.connect(game) as conn:
                self.assertIsNone(
                    conn.execute(
                        "SELECT name FROM sqlite_master WHERE name='accessory_transaction_operations'"
                    ).fetchone()
                )

    def snapshot(self):
        with sqlite3.connect(self.player) as conn:
            state = conn.execute("SELECT * FROM player_accessory ORDER BY user_id").fetchall()
        with sqlite3.connect(self.game) as conn:
            receipts = conn.execute(
                "SELECT operation_id,action,payload,result_json "
                "FROM accessory_transaction_operations ORDER BY operation_id"
            ).fetchall()
        return state, receipts

    def assert_rejected_write(self, database, event, fault, reason):
        before = self.snapshot()
        equipped, bag = self.state()
        with sqlite3.connect(database) as conn:
            conn.execute("CREATE TABLE isolated_upgrade_effect(effect INTEGER)")
            conn.execute(
                f"CREATE TRIGGER reject_upgrade {event} BEGIN "
                f"INSERT INTO isolated_upgrade_effect VALUES(1); {fault}; END"
            )
        result = self.application.upgrade(
            "rejected-upgrade", "u", "戒指", equipped, bag, ("material-1", "material-2"),
        )
        self.assertEqual((result.status, result.reason), ("failed", reason))
        self.assertEqual(result.subject, "main")
        self.assertEqual(self.snapshot(), before)
        with sqlite3.connect(database) as conn:
            self.assertEqual(conn.execute("SELECT * FROM isolated_upgrade_effect").fetchall(), [])
            conn.execute("DROP TRIGGER reject_upgrade")
        recovered = self.application.upgrade(
            "rejected-upgrade", "u", "戒指", equipped, bag, ("material-1", "material-2"),
        )
        self.assertEqual(recovered.status, "applied")
        self.assertEqual(self.state()[0]["戒指"]["quality"], 4)
        self.assertEqual(self.state()[0]["戒指"]["wash_count"], 0)
        self.assertEqual(self.state()[1], [self.other])
        after = self.snapshot()
        replay = self.application.replay("rejected-upgrade")
        self.assertEqual((replay.status, replay.accessory), ("duplicate", recovered.accessory))
        self.assertEqual(self.snapshot(), after)
        for database in (self.game, self.player):
            with DatabaseUnitOfWork(database, read_only=True) as uow:
                self.assertEqual(uow.query_one("PRAGMA integrity_check"), {"integrity_check": "ok"})

    def test_state_ignore_rolls_back_and_recovers(self):
        self.assert_rejected_write(
            self.player, "BEFORE UPDATE OF equipped ON player_accessory", "SELECT RAISE(IGNORE)",
            "accessory_upgrade_state_write_rejected",
        )

    def test_state_rewrite_rolls_back_material_consumption(self):
        self.assert_rejected_write(
            self.player, "AFTER UPDATE OF equipped ON player_accessory",
            "UPDATE player_accessory SET bag='[]' WHERE user_id=NEW.user_id",
            "accessory_upgrade_state_projection_mismatch",
        )

    def test_receipt_ignore_rolls_back_upgrade(self):
        self.assert_rejected_write(
            self.game, "BEFORE INSERT ON accessory_transaction_operations", "SELECT RAISE(IGNORE)",
            "accessory_upgrade_receipt_write_rejected",
        )

    def test_receipt_rewrite_rolls_back_upgrade(self):
        self.assert_rejected_write(
            self.game, "AFTER INSERT ON accessory_transaction_operations",
            "UPDATE accessory_transaction_operations SET result_json='{}' WHERE operation_id=NEW.operation_id",
            "accessory_upgrade_receipt_projection_mismatch",
        )

    def test_final_receipt_step_cannot_change_equipment(self):
        execute = AttachedDatabaseUnitOfWork.execute

        def corrupt_equipment(uow, sql, parameters=()):
            cursor = execute(uow, sql, parameters)
            if sql.startswith("INSERT INTO accessory_transaction_operations"):
                execute(uow, "UPDATE player_data.player_accessory SET equipped='{}' WHERE user_id='u'")
            return cursor

        before = self.snapshot()
        equipped, bag = self.state()
        with patch.object(AttachedDatabaseUnitOfWork, "execute", corrupt_equipment):
            result = self.application.upgrade(
                "final-upgrade", "u", "戒指", equipped, bag, ("material-1", "material-2"),
            )
        self.assertEqual((result.status, result.reason, result.subject),
                         ("failed", "accessory_upgrade_state_projection_mismatch", "main"))
        self.assertEqual(self.snapshot(), before)

    def test_abort_keeps_original_exception_and_rolls_back_side_effects(self):
        equipped, bag = self.state()
        before = self.snapshot()
        with sqlite3.connect(self.game) as conn:
            conn.execute("CREATE TABLE isolated_upgrade_effect(effect INTEGER)")
            conn.execute(
                "CREATE TRIGGER abort_upgrade BEFORE INSERT ON accessory_transaction_operations "
                "BEGIN INSERT INTO isolated_upgrade_effect VALUES(1); "
                "SELECT RAISE(ABORT,'isolated accessory upgrade abort'); END"
            )
        with self.assertRaisesRegex(sqlite3.IntegrityError, "isolated accessory upgrade abort"):
            self.application.upgrade("abort-upgrade", "u", "戒指", equipped, bag, ("material-1", "material-2"))
        self.assertEqual(self.snapshot(), before)
        with sqlite3.connect(self.game) as conn:
            self.assertEqual(conn.execute("SELECT * FROM isolated_upgrade_effect").fetchall(), [])


if __name__ == "__main__":
    unittest.main()
