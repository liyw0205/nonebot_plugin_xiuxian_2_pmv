"""Real UOW regression for normal-return rejections after earlier writes."""
import sqlite3
import tempfile
import unittest
from pathlib import Path

from nonebot_plugin_xiuxian_2.features.back import migrations
from nonebot_plugin_xiuxian_2.features.back.alchemy_repository import AlchemySqlRepository
from nonebot_plugin_xiuxian_2.features.back.recovery_item_repository import RecoveryItemSqlRepository
from nonebot_plugin_xiuxian_2.features.back.stone_reward_repository import StoneRewardSqlRepository
from nonebot_plugin_xiuxian_2.features.back.cultivation_item_repository import CultivationItemSqlRepository
from nonebot_plugin_xiuxian_2.features.back.three_cultivation_pill_repository import ThreeCultivationPillSqlRepository
from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


def seed(database):
    with DatabaseUnitOfWork(database) as uow:
        uow.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY,user_name TEXT,"
                    "stone INTEGER,exp INTEGER,hp INTEGER,mp INTEGER,atk INTEGER,"
                    "power INTEGER,user_stamina INTEGER)")
        uow.execute("INSERT INTO user_xiuxian VALUES('u','actor',100,1000,100,200,80,1000,120)")
        uow.execute("CREATE TABLE back(user_id TEXT,goods_id INTEGER,goods_num INTEGER,"
                    "state INTEGER,bind_num INTEGER,day_num INTEGER,all_num INTEGER,"
                    "update_time TEXT,action_time TEXT,UNIQUE(user_id,goods_id))")
        uow.executemany("INSERT INTO back VALUES('u',?,5,0,3,2,4,'old','old')", [(1,), (2,)])
        for name in ("alchemy", "recovery_item", "stone_reward", "cultivation_item", "three_cultivation_pill", "item_use"):
            getattr(migrations, "apply_" + name)(uow)


def snapshot(database):
    with DatabaseUnitOfWork(database, read_only=True) as uow:
        tables = [row["name"] for row in uow.query_all(
            "SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")]
        return {name: uow.query_all(f'SELECT * FROM "{name}" ORDER BY rowid') for name in tables}


def apply(database, kind, operation="same"):
    if kind == "cultivation":
        return CultivationItemSqlRepository(database).apply(
            operation, "u", 1, 2, 50, hp_gain=5, mp_gain=3, atk_gain=1,
            power_multiplier=1.5, track_usage=True)
    if kind == "three":
        return ThreeCultivationPillSqlRepository(database).apply(
            operation, "u", 1, 2, 50, max_exp=5000, power_multiplier=1.5)
    if kind == "recovery":
        return RecoveryItemSqlRepository(database).apply(
            operation, "u", 1, 2, mode="hp_mp", hp_gain=200, mp_gain=300)
    if kind == "stone":
        return StoneRewardSqlRepository(database).apply(
            operation, "u", reward_type="bag", item_id=1, rewards=(10, 20))
    return AlchemySqlRepository(database).apply(operation, "u", 30, [(1, 2), (2, 1)])


class BackPartialWriteAtomicityTests(unittest.TestCase):
    maxDiff = None

    def test_rejected_later_update_rolls_back_every_business_column(self):
        for kind in ("recovery", "stone", "alchemy"):
            with self.subTest(kind=kind), tempfile.TemporaryDirectory() as directory:
                database = Path(directory) / "isolated.db"
                seed(database)
                before = snapshot(database)
                target = "back" if kind == "alchemy" else "user_xiuxian"
                condition = " WHEN OLD.goods_id=2" if kind == "alchemy" else ""
                with DatabaseUnitOfWork(database) as uow:
                    uow.execute(f"CREATE TRIGGER reject_later BEFORE UPDATE ON {target}{condition} "
                                "BEGIN SELECT RAISE(IGNORE); END")
                result = apply(database, kind)
                self.assertFalse(result.succeeded)
                self.assertEqual(before, snapshot(database))
                self.assertEqual(result.reason, {
                    "recovery": "recovery_write_rejected", "stone": "stone_item_reward_write_rejected",
                    "alchemy": "item_write_rejected"}[kind])
                self.assertEqual(result.subject, "item" if kind == "alchemy" else "actor")
                with DatabaseUnitOfWork(database) as uow:
                    uow.execute("DROP TRIGGER reject_later")
                self.assertEqual(apply(database, kind).status, "applied")
                committed = snapshot(database)
                self.assertEqual(apply(database, kind).status, "duplicate")
                self.assertEqual(committed, snapshot(database))

    def test_item_effect_and_receipt_ignore_or_abort_never_partially_commit(self):
        for kind in ("recovery", "stone", "alchemy"):
            receipt = {"recovery": "recovery_item_operations", "stone": "stone_item_reward_operations",
                       "alchemy": "alchemy_operations"}[kind]
            for target, event in (("back", "UPDATE"), ("user_xiuxian", "UPDATE"), (receipt, "INSERT")):
                for failure in ("IGNORE", "ABORT, 'injected'"):
                    with self.subTest(kind=kind, target=target, failure=failure), tempfile.TemporaryDirectory() as directory:
                        database = Path(directory) / "isolated.db"
                        seed(database)
                        before = snapshot(database)
                        with DatabaseUnitOfWork(database) as uow:
                            uow.execute(f"CREATE TRIGGER reject_write BEFORE {event} ON {target} "
                                        f"BEGIN SELECT RAISE({failure}); END")
                        if failure == "IGNORE":
                            result = apply(database, kind)
                            self.assertFalse(result.succeeded)
                            self.assertEqual(result.reason, "item_write_rejected" if target == "back" else
                                             "back_operation_write_rejected" if event == "INSERT" else
                                             "recovery_write_rejected" if kind == "recovery" else
                                             "stone_item_reward_write_rejected" if kind == "stone" else
                                             "alchemy_stone_write_rejected")
                        else:
                            with self.assertRaisesRegex(sqlite3.IntegrityError, "injected"):
                                apply(database, kind)
                        self.assertEqual(before, snapshot(database))
                        with DatabaseUnitOfWork(database) as uow:
                            self.assertEqual(uow.query_one("PRAGMA integrity_check"), {"integrity_check": "ok"})
                            uow.execute("DROP TRIGGER reject_write")
                        self.assertEqual(apply(database, kind).status, "applied")
                        committed = snapshot(database)
                        self.assertEqual(apply(database, kind).status, "duplicate")
                        self.assertEqual(committed, snapshot(database))

    def test_failure_reason_reaches_existing_command_reply(self):
        from nonebot_plugin_xiuxian_2.adapters.nonebot.command_guard import result_failure

        for kind in ("recovery", "stone", "alchemy"):
            with self.subTest(kind=kind), tempfile.TemporaryDirectory() as directory:
                database = Path(directory) / "isolated.db"
                seed(database)
                with DatabaseUnitOfWork(database) as uow:
                    uow.execute("CREATE TRIGGER reject_write BEFORE UPDATE ON user_xiuxian "
                                "BEGIN SELECT RAISE(IGNORE); END")
                result = apply(database, kind)
                text = result_failure("test", result)
                self.assertIn({"recovery": "恢复属性", "stone": "道具灵石奖励", "alchemy": "炼金灵石"}[kind], text)
                self.assertNotIn("未知", text)

    def test_cultivation_and_three_keep_exception_rollback_at_all_writes(self):
        for kind in ("cultivation", "three"):
            receipt = "cultivation_item_operations" if kind == "cultivation" else "three_cultivation_pill_operations"
            for target, event, reason in (("back", "UPDATE", "item_write_rejected"),
                                           ("user_xiuxian", "UPDATE", "cultivation_write_rejected"),
                                           (receipt, "INSERT", "back_operation_write_rejected")):
                with self.subTest(kind=kind, target=target), tempfile.TemporaryDirectory() as directory:
                    database = Path(directory) / "isolated.db"
                    seed(database)
                    before = snapshot(database)
                    with DatabaseUnitOfWork(database) as uow:
                        uow.execute(f"CREATE TRIGGER reject_write BEFORE {event} ON {target} "
                                    "BEGIN SELECT RAISE(IGNORE); END")
                    with self.assertRaises(DomainError) as caught:
                        apply(database, kind)
                    self.assertEqual(caught.exception.code, reason)
                    self.assertEqual(caught.exception.details["reason"], reason)
                    self.assertEqual(caught.exception.details["subject"], "item" if target == "back" else "operation" if event == "INSERT" else "actor")
                    self.assertEqual(before, snapshot(database))
                    with DatabaseUnitOfWork(database) as uow:
                        uow.execute("DROP TRIGGER reject_write")
                    self.assertEqual(apply(database, kind).status, "applied")
                    committed = snapshot(database)
                    self.assertEqual(apply(database, kind).status, "duplicate")
                    self.assertEqual(committed, snapshot(database))

    def test_consumption_options_preserve_binding_counters_and_timestamps(self):
        optional = {"bind_num", "day_num", "all_num", "update_time", "action_time"}
        schemas = [optional, set()] + [optional - {column} for column in sorted(optional)]
        for kind in ("cultivation", "three", "recovery", "stone"):
            for columns in schemas:
                for binding in (None, 0, 1, 3, 5):
                    with self.subTest(kind=kind, columns=columns, binding=binding), tempfile.TemporaryDirectory() as directory:
                        database = Path(directory) / "isolated.db"
                        seed(database)
                        with DatabaseUnitOfWork(database) as uow:
                            uow.execute("UPDATE back SET bind_num=? WHERE goods_id=1", (binding,))
                            for column in sorted(optional - columns):
                                uow.execute(f'ALTER TABLE back DROP COLUMN "{column}"')
                        self.assertEqual(apply(database, kind).status, "applied")
                        with DatabaseUnitOfWork(database, read_only=True) as uow:
                            item = uow.query_one("SELECT * FROM back WHERE goods_id=1")
                        self.assertEqual(item["goods_num"], 3)
                        if "bind_num" in columns:
                            bound = binding or 0
                            expected = min(bound, 3) if kind == "stone" or bound < 2 else bound - 2
                            self.assertEqual(item["bind_num"], expected)
                        for column, initial in (("day_num", 2), ("all_num", 4)):
                            if column in columns:
                                self.assertEqual(item[column], initial + (2 if kind in {"cultivation", "recovery"} else 0))
                        for column in ("update_time", "action_time"):
                            if column in columns:
                                self.assertEqual(item[column] == "old", kind == "recovery")

    def test_consumption_exhausts_bound_inventory_and_tracking_is_optional(self):
        for kind in ("cultivation", "three", "recovery", "stone"):
            with self.subTest(kind=kind), tempfile.TemporaryDirectory() as directory:
                database = Path(directory) / "isolated.db"
                seed(database)
                with DatabaseUnitOfWork(database) as uow:
                    uow.execute("UPDATE back SET goods_num=2,bind_num=2 WHERE goods_id=1")
                apply(database, kind)
                with DatabaseUnitOfWork(database) as uow:
                    item = uow.query_one("SELECT goods_num,bind_num FROM back WHERE goods_id=1")
                self.assertEqual(item, {"goods_num": 0, "bind_num": 0})
        with tempfile.TemporaryDirectory() as directory:
            database = Path(directory) / "isolated.db"
            seed(database)
            CultivationItemSqlRepository(database).apply("no-track", "u", 1, 2, 0,
                hp_gain=0, mp_gain=0, atk_gain=0, power_multiplier=1, track_usage=False)
            with DatabaseUnitOfWork(database) as uow:
                self.assertEqual(uow.query_one("SELECT day_num,all_num FROM back WHERE goods_id=1"),
                                 {"day_num": 2, "all_num": 4})


if __name__ == "__main__":
    unittest.main()
