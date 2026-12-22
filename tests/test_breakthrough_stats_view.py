"""玩家「我的突破统计」派生视图（只读）。

突破的四个原始计数一直在 `player_data.statistics` 里累积
（`突破次数`/`突破成功`/`突破失败`/`突破损失修为`），但玩家侧唯一入口是 `修仙数据`，
而它只是把 55 个字段原样裸罗列（`xiuxian_base/__init__.py:1824`）——没有成功率、
没有累计损失的汇总。

本套件用真实 SQLite 的四列统计最小 schema 与真实应用钉住派生口径：
成功率的分母永远是 `突破次数`；当 `成功+失败 != 次数` 时如实标记不一致，
而不是悄悄改用"成功+失败"当分母。
"""

from __future__ import annotations

import ast
import sqlite3
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import nonebot
from nonebot.exception import FinishedException

nonebot.init()

from nonebot_plugin_xiuxian_2.features.base.breakthrough_stats import (
    BreakthroughStatsApplication,
    format_breakthrough_stats,
)
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork

# statistics 的真实形状：user_id 主键 + 业务列由各迁移按需 ALTER 补。
# 这里建最小可用集：主键 + 本切片四列。
STATISTICS_DDL = (
    "CREATE TABLE statistics(user_id TEXT PRIMARY KEY,"
    '"突破次数" INTEGER DEFAULT 0,"突破成功" INTEGER DEFAULT 0,'
    '"突破失败" INTEGER DEFAULT 0,"突破损失修为" INTEGER DEFAULT 0)'
)


def fmt(value) -> str:
    return f"{int(value):,}"


class BreakthroughStatsTests(unittest.TestCase):
    def build(self, temp: str) -> Path:
        player = Path(temp) / "player.db"
        with DatabaseUnitOfWork(str(player), immediate=True) as uow:
            uow.execute(STATISTICS_DDL)
            rows = [
                # 目标玩家：12 次，成功 5，失败 7，损失 3600
                ("u1", 12, 5, 7, 3600),
                # 全成功
                ("u2", 3, 3, 0, 0),
                # 不一致：成功+失败(6) != 次数(10)
                ("u3", 10, 3, 3, 900),
                # 从未突破
                ("u4", 0, 0, 0, 0),
            ]
            for row in rows:
                uow.execute(
                    'INSERT INTO statistics(user_id,"突破次数","突破成功","突破失败",'
                    '"突破损失修为") VALUES(?,?,?,?,?)',
                    row,
                )
        return player

    def app(self, player: Path) -> BreakthroughStatsApplication:
        return BreakthroughStatsApplication(str(player))

    # ------------------------------------------------------------ 汇总
    def test_summary_values_and_rate(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            player = self.build(temp)
            before = player.read_bytes()
            payload = self.app(player).summary("u1")
            self.assertTrue(payload["ok"])
            self.assertEqual(payload["total"], 12)
            self.assertEqual(payload["success"], 5)
            self.assertEqual(payload["failure"], 7)
            self.assertEqual(payload["exp_lost"], 3600)
            self.assertEqual(payload["rate"], 41.7)
            self.assertFalse(payload["inconsistent"])
            self.assertEqual(player.read_bytes(), before)
            self.assertIsNone(payload["reason"])
            self.assertIsNone(payload["diagnostic_id"])

    def test_zero_total_has_no_rate(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            payload = self.app(self.build(temp)).summary("u4")
            self.assertTrue(payload["ok"])
            self.assertEqual(payload["total"], 0)
            self.assertIsNone(payload["rate"])
            self.assertIn("还没有突破记录", format_breakthrough_stats(payload, format_number=fmt))

    # ------------------------------------------------------------ 一致性
    def test_inconsistent_total_is_used_and_explained(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            payload = self.app(self.build(temp)).summary("u3")
            self.assertTrue(payload["inconsistent"])
            # 分母是突破次数 10，而不是 成功+失败 6
            self.assertEqual(payload["rate"], 30.0)
            text = format_breakthrough_stats(payload, format_number=fmt)
            self.assertIn("成功率：30.0%", text)
            self.assertIn("不一致", text)

    # ------------------------------------------------------------ 隔离
    def test_other_player_does_not_leak(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            player = self.build(temp)
            payload = self.app(player).summary("u2")
            self.assertEqual(payload["total"], 3)
            self.assertEqual(payload["exp_lost"], 0)
            self.assertEqual(payload["rate"], 100.0)
            self.assertEqual(payload["failure"], 0)
            text = format_breakthrough_stats(payload, format_number=fmt)
            self.assertNotIn("3,600", text)
            self.assertNotIn("12 次", text)

    # ------------------------------------------------------------ 渲染
    def test_render_with_data(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            text = format_breakthrough_stats(
                self.app(self.build(temp)).summary("u1"), format_number=fmt
            )
            self.assertIn("【我的突破统计】", text)
            self.assertIn("突破次数：12 次", text)
            self.assertIn("成功：5 次", text)
            self.assertIn("失败：7 次", text)
            self.assertIn("成功率：41.7%", text)
            self.assertIn("累计损失修为：3,600", text)
            self.assertNotIn("不一致", text)

    # ------------------------------------------------------------ 降级
    def test_missing_table_degrades(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            player = Path(temp) / "player.db"
            with DatabaseUnitOfWork(str(player), immediate=True):
                pass
            payload = self.app(player).summary("u1")
            self.assertFalse(payload["ok"])
            self.assertEqual((payload["reason"], payload["subject"]), ("schema_missing", "statistics"))
            self.assertIn("暂无突破统计数据", format_breakthrough_stats(payload, format_number=fmt))
            with sqlite3.connect(player) as conn:
                tables = {r[0] for r in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'")}
            self.assertNotIn("statistics", tables)

    def test_missing_required_column_refuses_incomplete_statistics(self) -> None:
        for missing in ("user_id", "突破次数", "突破成功", "突破失败", "突破损失修为", "all_statistics"):
            with self.subTest(missing=missing), tempfile.TemporaryDirectory() as temp:
                player = self.build(temp)
                with DatabaseUnitOfWork(player, immediate=True) as uow:
                    if missing == "user_id":
                        uow.execute('ALTER TABLE statistics RENAME COLUMN user_id TO old_user_id')
                    elif missing == "all_statistics":
                        for field in ("突破次数", "突破成功", "突破失败", "突破损失修为"):
                            uow.execute(f'ALTER TABLE statistics DROP COLUMN "{field}"')
                    else:
                        uow.execute(f'ALTER TABLE statistics DROP COLUMN "{missing}"')
                before = player.read_bytes()
                payload = self.app(player).summary("u1")
                self.assertFalse(payload["ok"])
                self.assertEqual((payload["reason"], payload["subject"]), ("schema_missing", "statistics"))
                self.assertIsNone(payload["total"])
                self.assertIsNone(payload["exp_lost"])
                self.assertNotIn("累计损失修为：0", format_breakthrough_stats(payload, format_number=fmt))
                self.assertEqual(player.read_bytes(), before)

    def test_database_failure_keeps_cause_and_same_visible_diagnostic_id(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            player = self.build(temp)
            fault = sqlite3.OperationalError("statistics fixture read denied")
            with patch.object(DatabaseUnitOfWork, "query_one", side_effect=fault):
                with self.assertLogs(
                    "nonebot_plugin_xiuxian_2.features.base.breakthrough_stats", level="ERROR",
                ) as logs:
                    payload = self.app(player).summary("u1")
            self.assertFalse(payload["ok"])
            self.assertEqual((payload["reason"], payload["subject"]), ("statistics_read_failed", "statistics"))
            self.assertRegex(payload["diagnostic_id"], r"^[a-f0-9]{12}$")
            self.assertIn(payload["diagnostic_id"], format_breakthrough_stats(payload, format_number=fmt))
            record, = logs.records
            self.assertIn(payload["diagnostic_id"], record.getMessage())
            self.assertIs(record.exc_info[1], fault)
            self.assertNotIn(str(fault), format_breakthrough_stats(payload, format_number=fmt))
            self.assertTrue(self.app(player).summary("u1")["ok"])

    def test_missing_database_is_not_created(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            player = Path(temp) / "missing" / "player.db"
            with self.assertLogs("nonebot_plugin_xiuxian_2.features.base.breakthrough_stats", level="ERROR"):
                payload = self.app(player).summary("u1")
            self.assertFalse(payload["ok"])
            self.assertEqual((payload["reason"], payload["subject"]), ("statistics_read_failed", "statistics"))
            self.assertTrue(payload["diagnostic_id"])
            self.assertFalse(player.parent.exists())

    def test_negative_values_are_clamped(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            player = Path(temp) / "player.db"
            with DatabaseUnitOfWork(str(player), immediate=True) as uow:
                uow.execute(STATISTICS_DDL)
                uow.execute(
                    'INSERT INTO statistics(user_id,"突破次数","突破成功","突破失败",'
                    '"突破损失修为") VALUES(\'u1\',5,-2,-1,-100)'
                )
            payload = self.app(player).summary("u1")
            self.assertEqual(payload["success"], 0)
            self.assertEqual(payload["failure"], 0)
            self.assertEqual(payload["exp_lost"], 0)
            self.assertEqual(payload["rate"], 0.0)
            text = format_breakthrough_stats(payload, format_number=fmt)
            self.assertNotIn("-", text.split("【我的突破统计】")[1].replace("累计损失修为：0", ""))

    def test_unknown_player_renders_guidance(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            payload = self.app(self.build(temp)).summary("nobody")
            self.assertTrue(payload["ok"])
            self.assertIn("还没有突破记录", format_breakthrough_stats(payload, format_number=fmt))

    def test_blank_user_id(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            payload = self.app(self.build(temp)).summary("   ")
            self.assertFalse(payload["ok"])
            self.assertEqual((payload["reason"], payload["subject"]), ("user_missing", "actor"))
            self.assertIn("无法查询", format_breakthrough_stats(payload, format_number=fmt))


class BreakthroughStatsHandlerTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        source = Path(__file__).resolve().parents[1] / 'nonebot_plugin_xiuxian_2/features/base/presentation/breakthrough_tribulation.py'
        tree = ast.parse(source.read_text(encoding="utf-8"))
        self.matcher = SimpleNamespace(finish=AsyncMock(side_effect=FinishedException))

        def register(**kwargs):
            def decorate(handler):
                self.handler = handler
                return handler
            return decorate

        self.matcher.handle = register
        self.command = Mock(return_value=self.matcher)
        self.application = Mock()
        self.send = AsyncMock()
        self.check_user = Mock(return_value=(True, {"user_id": "role-1"}, ""))
        self.namespace = {
            "Bot": object, "GroupMessageEvent": object, "PrivateMessageEvent": object,
            "on_command": self.command, "Cooldown": lambda **kwargs: None,
            "assign_bot": AsyncMock(return_value=(object(), None)), "check_user": self.check_user,
            "breakthrough_stats_application": self.application, "handle_send": self.send,
            "format_breakthrough_stats": format_breakthrough_stats, "number_to": fmt,
        }
        selected = [
            node for node in tree.body
            if isinstance(node, ast.AsyncFunctionDef) and node.name == "breakthrough_stats_"
            or isinstance(node, ast.Assign) and any(
                isinstance(target, ast.Name) and target.id == "breakthrough_stats" for target in node.targets
            )
        ]
        exec(compile(ast.Module(body=selected, type_ignores=[]), str(source), "exec"), self.namespace)
        self.event = SimpleNamespace(user_id="platform-user", message="我的突破统计 another-role")

    async def test_query_uses_logged_in_role_and_sends_shared_diagnostic(self):
        self.application.summary.return_value = {
            "ok": False, "notice": "暂时无法读取突破统计，请稍后再试。",
            "reason": "statistics_read_failed", "subject": "statistics", "diagnostic_id": "123456abcdef",
        }
        with self.assertRaises(FinishedException):
            await self.handler(object(), self.event)
        self.assertEqual(self.command.call_args.args, ("我的突破统计",))
        self.assertEqual(self.command.call_args.kwargs["aliases"], {"突破统计", "突破记录"})
        self.application.summary.assert_called_once_with("role-1")
        self.send.assert_awaited_once()
        self.assertIn("定位号：123456abcdef", self.send.call_args.args[2])

    async def test_unregistered_user_stops_before_statistics_query(self):
        self.check_user.return_value = (False, None, "请先注册")
        with self.assertRaises(FinishedException):
            await self.handler(object(), self.event)
        self.application.summary.assert_not_called()
        self.send.assert_awaited_once()
        self.assertEqual(self.send.call_args.args[2], "请先注册")


if __name__ == "__main__":
    unittest.main()
