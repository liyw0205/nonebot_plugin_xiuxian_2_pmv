"""背包容量体检：单件口径、警示边界与降级行为。

背包上限 `max_goods_num` 在写入前按**单件物品件数**判定（`当前件数 + 本次发放 > 上限`
即 `inventory_full`），见 tasks/dongfu/combat_settlement/pet 各 repository。
本套件钉住视图必须与同一口径一致——否则给出的"剩余空间"会误导玩家：

1. 占用按单件件数算，与 inventory_full 判定同源同值；
2. 剩余可容纳件数 = 上限 − 该件当前件数，不受其他物品影响；
3. 前 3 件按占用降序，并列按名称稳定；
4. 80% 警示边界（79% 不进、80% 进）；
5. 空背包明确文案且仍显示上限；
6. 缺 back 表 → notice，不建表；
7. 缺 goods_num 列 → notice；
8. 条目数与总件数正确（用于展示，但不冒充上限口径）；
9. 精确库存排序、拒绝原因与读取诊断。
"""

from __future__ import annotations

import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import nonebot

nonebot.init()

from nonebot_plugin_xiuxian_2.features.back.capacity_view import (
    WARN_RATIO,
    BackpackCapacityApplication,
    format_backpack_capacity,
)
from nonebot_plugin_xiuxian_2.core.numeric import bind_sqlite_param

ME = "10001"
OTHER = "20002"
LIMIT = 100


def create_back(path: Path, columns=None) -> None:
    cols = columns or ("user_id", "goods_id", "goods_name", "goods_num")
    defs = {
        "user_id": "TEXT",
        "goods_id": "INTEGER",
        "goods_name": "TEXT",
        "goods_type": "TEXT",
        "goods_num": "INTEGER DEFAULT 0",
    }
    with sqlite3.connect(path) as conn:
        conn.execute("CREATE TABLE back(" + ",".join(f'"{c}" {defs[c]}' for c in cols) + ")")
        conn.commit()


def seed(path: Path, rows: list[dict]) -> None:
    with sqlite3.connect(path) as conn:
        for row in rows:
            keys = ",".join(f'"{k}"' for k in row)
            marks = ",".join("?" for _ in row)
            conn.execute(f"INSERT INTO back({keys}) VALUES({marks})", list(row.values()))
        conn.commit()


class BackpackCapacityTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db = Path(self._tmp.name) / "game.db"
        self.app = BackpackCapacityApplication(str(self.db), LIMIT)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    # -------------------------------------------------- 1. 单件口径
    def test_usage_is_per_item_not_total(self) -> None:
        create_back(self.db)
        seed(self.db, [
            {"user_id": ME, "goods_id": 1, "goods_name": "破境丹", "goods_num": 90},
            {"user_id": ME, "goods_id": 2, "goods_name": "玄铁", "goods_num": 5},
        ])
        p = self.app.capacity(ME)
        self.assertTrue(p["ok"])
        top = p["top"][0]
        self.assertEqual(top["name"], "破境丹")
        self.assertEqual(top["count"], 90)
        # 关键：剩余只与该件当前件数有关，不被另一件 5 件影响
        self.assertEqual(top["remaining"], 10)
        self.assertEqual(p["total_items"], 95)
        self.assertEqual(p["entries"], 2)
        text = format_backpack_capacity(p)
        self.assertIn("90/100", text)
        self.assertIn("还剩 10 件", text)

    # -------------------------------------------------- 2. 排序与并列
    def test_top_three_ordering_and_tie_break(self) -> None:
        create_back(self.db)
        seed(self.db, [
            {"user_id": ME, "goods_id": 1, "goods_name": "B", "goods_num": 50},
            {"user_id": ME, "goods_id": 2, "goods_name": "A", "goods_num": 50},
            {"user_id": ME, "goods_id": 3, "goods_name": "C", "goods_num": 70},
            {"user_id": ME, "goods_id": 4, "goods_name": "D", "goods_num": 10},
        ])
        names = [item["name"] for item in self.app.capacity(ME)["top"]]
        self.assertEqual(names, ["C", "A", "B"])

    def test_exact_large_inventory_keeps_the_full_item_in_top_and_warnings(self) -> None:
        create_back(self.db)
        counts = [10**20, 99 * 10**18, 98 * 10**18, 97 * 10**18]
        seed(self.db, [
            {"user_id": ME, "goods_id": index, "goods_name": f"item{index}",
             "goods_num": bind_sqlite_param(count, exact=True)}
            for index, count in enumerate(counts, 1)
        ])
        before = self.db.read_bytes()
        payload = BackpackCapacityApplication(self.db, counts[0]).capacity(ME)
        self.assertTrue(payload["ok"])
        self.assertEqual([item["count"] for item in payload["top"]], counts[:3])
        self.assertEqual([item["count"] for item in payload["warnings"]], counts)
        self.assertEqual(payload["total_items"], sum(counts))
        self.assertEqual(payload["top"][0]["remaining"], 0)
        self.assertIn("item1", payload["notice"])
        self.assertIn("item1", format_backpack_capacity(payload))
        self.assertEqual(self.db.read_bytes(), before)

    def test_invalid_inventory_is_not_reported_as_zero_or_truncated(self) -> None:
        create_back(self.db)
        seed(self.db, [{"user_id": ME, "goods_id": 7, "goods_name": "invalid", "goods_num": 1}])
        for value, reason in (
            ("broken", "goods_num_invalid_numeric_value"),
            (1.5, "goods_num_invalid_numeric_value"),
            (float("inf"), "goods_num_invalid_numeric_value"),
            (float(2**63), "goods_num_precision_lost_real"),
        ):
            with self.subTest(value=value):
                with sqlite3.connect(self.db) as connection:
                    connection.execute("UPDATE back SET goods_num=?", (value,))
                before = self.db.read_bytes()
                payload = self.app.capacity(ME)
                self.assertFalse(payload["ok"], payload)
                self.assertEqual((payload["reason"], payload["subject"]), (reason, "7"))
                self.assertFalse(payload["top"])
                text = format_backpack_capacity(payload)
                self.assertIn("数量", text)
                self.assertNotIn("空空如也", text)
                self.assertNotIn("单件 100", text)
                self.assertEqual(self.db.read_bytes(), before)
        with sqlite3.connect(self.db) as connection:
            connection.execute("UPDATE back SET goods_num=90")
        self.assertEqual(self.app.capacity(ME)["top"][0]["count"], 90)

    # -------------------------------------------------- 3. 警示边界
    def test_warning_boundary(self) -> None:
        create_back(self.db)
        seed(self.db, [{"user_id": ME, "goods_id": 1, "goods_name": "刚好79", "goods_num": 79}])
        self.assertFalse(self.app.capacity(ME)["has_warning"])

        with sqlite3.connect(self.db) as conn:
            conn.execute("UPDATE back SET goods_num=80")
            conn.commit()
        p = self.app.capacity(ME)
        self.assertTrue(p["has_warning"], f"阈值应为 {WARN_RATIO}")
        self.assertEqual(p["warnings"][0]["name"], "刚好79")
        self.assertIn("80", format_backpack_capacity(p))

    def test_display_rounding_does_not_raise_an_early_warning(self) -> None:
        create_back(self.db)
        seed(self.db, [{"user_id": ME, "goods_id": 1, "goods_name": "near", "goods_num": 79996}])
        app = BackpackCapacityApplication(self.db, 100000)
        self.assertEqual(app.capacity(ME)["top"][0]["ratio"], 0.8)
        self.assertFalse(app.capacity(ME)["has_warning"])
        with sqlite3.connect(self.db) as conn:
            conn.execute("UPDATE back SET goods_num=80000")
        self.assertTrue(app.capacity(ME)["has_warning"])

    def test_missing_optional_name_uses_item_id(self) -> None:
        create_back(self.db, columns=("user_id", "goods_id", "goods_num"))
        seed(self.db, [{"user_id": ME, "goods_id": 7, "goods_num": 90}])
        payload = self.app.capacity(ME)
        self.assertTrue(payload["ok"], payload)
        self.assertEqual(payload["top"][0]["name"], "物品#7")

    def test_denied_read_keeps_reason_and_subject(self) -> None:
        from nonebot_plugin_xiuxian_2.features.back import capacity_view

        create_back(self.db)
        base = capacity_view.DatabaseUnitOfWork

        class Denied(base):
            def __enter__(self):
                result = super().__enter__()
                self.connection.set_authorizer(lambda action, table, *_:
                    sqlite3.SQLITE_DENY if action == sqlite3.SQLITE_READ and table == "back" else sqlite3.SQLITE_OK)
                return result

        with self.assertLogs(capacity_view.__name__, level="ERROR") as logs:
            with patch.object(capacity_view, "DatabaseUnitOfWork", Denied):
                payload = self.app.capacity(ME)
        self.assertFalse(payload["ok"])
        self.assertEqual(payload["reason"], "inventory_read_failed")
        self.assertEqual(payload["subject"], "backpack")
        self.assertRegex(payload["diagnostic_id"], r"^[a-f0-9]{12}$")
        text = format_backpack_capacity(payload)
        self.assertIn("无法读取", text)
        self.assertIn(payload["diagnostic_id"], text)
        record = logs.records[0]
        self.assertIn(payload["diagnostic_id"], record.getMessage())
        self.assertIsInstance(record.exc_info[1], sqlite3.Error)
        self.assertNotIn(str(record.exc_info[1]), text)
        self.assertTrue(self.app.capacity(ME)["ok"])

    def test_unknown_reader_failure_reaches_the_command_guard(self) -> None:
        from nonebot_plugin_xiuxian_2.features.back import capacity_view

        with patch.object(capacity_view, "DatabaseUnitOfWork", side_effect=RuntimeError("private fixture")):
            with self.assertRaisesRegex(RuntimeError, "private fixture"):
                self.app.capacity(ME)

    # -------------------------------------------------- 4. 空背包
    def test_empty_backpack(self) -> None:
        create_back(self.db)
        p = self.app.capacity(ME)
        self.assertTrue(p["ok"])
        self.assertEqual(p["entries"], 0)
        self.assertEqual(p["limit"], LIMIT)
        text = format_backpack_capacity(p)
        self.assertIn("背包空空如也", text)
        self.assertIn("100", text)

    def test_zero_and_negative_rows_are_ignored(self) -> None:
        create_back(self.db)
        seed(self.db, [
            {"user_id": ME, "goods_id": 1, "goods_name": "空", "goods_num": 0},
            {"user_id": ME, "goods_id": 2, "goods_name": "负", "goods_num": -3},
            {"user_id": ME, "goods_id": 3, "goods_name": "正常", "goods_num": 4},
        ])
        p = self.app.capacity(ME)
        self.assertEqual(p["entries"], 1)
        self.assertEqual(p["top"][0]["name"], "正常")
        self.assertEqual(p["top"][0]["count"], 4)

    # -------------------------------------------------- 5. 他人隔离
    def test_other_users_are_excluded(self) -> None:
        create_back(self.db)
        seed(self.db, [
            {"user_id": ME, "goods_id": 1, "goods_name": "我的", "goods_num": 10},
            {"user_id": OTHER, "goods_id": 2, "goods_name": "别人的", "goods_num": 99},
        ])
        p = self.app.capacity(ME)
        self.assertEqual(p["entries"], 1)
        self.assertEqual(p["top"][0]["name"], "我的")

    # -------------------------------------------------- 6. 缺表 / 缺列
    def test_missing_table_degrades_without_creating(self) -> None:
        self.db.parent.mkdir(parents=True, exist_ok=True)
        sqlite3.connect(self.db).close()
        p = self.app.capacity(ME)
        self.assertFalse(p["ok"])
        self.assertEqual((p["reason"], p["subject"]), ("schema_missing", "back"))
        self.assertIn("背包表", p["notice"])
        with sqlite3.connect(self.db) as conn:
            names = {r[0] for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        self.assertNotIn("back", names, "只读视图不得建表")

    def test_missing_required_column_is_specific_and_read_only(self) -> None:
        for field in ("user_id", "goods_num"):
            with self.subTest(field=field):
                database = self.db.with_name(f"missing-{field}.db")
                create_back(database)
                with sqlite3.connect(database) as connection:
                    connection.execute(f"ALTER TABLE back DROP COLUMN {field}")
                before = database.read_bytes()
                payload = BackpackCapacityApplication(database, LIMIT).capacity(ME)
                self.assertFalse(payload["ok"])
                self.assertEqual((payload["reason"], payload["subject"]), ("schema_missing", "back"))
                self.assertIn("结构不完整", payload["notice"])
                self.assertEqual(database.read_bytes(), before)

    def test_missing_identity_does_not_open_the_database(self) -> None:
        with patch("nonebot_plugin_xiuxian_2.features.back.capacity_view.DatabaseUnitOfWork") as uow:
            payload = self.app.capacity(" ")
        self.assertFalse(payload["ok"])
        self.assertEqual((payload["reason"], payload["subject"]), ("user_missing", "actor"))
        uow.assert_not_called()

    def test_missing_database_or_parent_is_never_created(self) -> None:
        for database in (self.db, self.db.parent / "absent" / "game.db"):
            with self.subTest(database=database):
                with self.assertLogs("nonebot_plugin_xiuxian_2.features.back.capacity_view", level="ERROR"):
                    payload = BackpackCapacityApplication(database, LIMIT).capacity(ME)
                self.assertFalse(payload["ok"])
                self.assertEqual((payload["reason"], payload["subject"]), ("inventory_read_failed", "backpack"))
                self.assertFalse(database.exists())
        self.assertFalse((self.db.parent / "absent").exists())


if __name__ == "__main__":
    unittest.main()
