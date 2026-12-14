"""玩家「我的资产总览」视图（跨库个人资产一览）。

The gap this feature closes: a player's holdings live in two databases and five
tables — 灵石 (`user_xiuxian`), 灵庄 (`bank_accounts`), 宗门 (`sects`),
背包 (`back`), 竞技场 (`arena`) — and before this slice there was no single
command that showed them together.  `grep` over every `on_command`/`on_regex`
in `xiuxian/` for 资产/总览/一览 returned nothing.

This suite pins the composition against REAL column sets (the legacy
`user_xiuxian`/`sects`/`back` shape from `xiuxian2_handle` + `XiuConfig` ALTERs,
and the migrated `bank_accounts`/`arena` shape), the real
`PlayerAssetsOverviewApplication`, and a pure-rendering contract.
"""

from __future__ import annotations

import ast
import asyncio
import sqlite3
import tempfile
import unittest
from unittest.mock import Mock, patch
from pathlib import Path
from types import SimpleNamespace

import nonebot

nonebot.init()

from nonebot_plugin_xiuxian_2.features.base.assets_overview import (
    PlayerAssetsOverviewApplication,
    format_assets_overview,
)
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from nonebot_plugin_xiuxian_2.infrastructure.database.uow import _CONNECTION_SCOPE
from nonebot_plugin_xiuxian_2.features.info.profile_repository import PlayerProfileSqlRepository

# Authoritative legacy shapes (xiuxian2_handle DDL + XiuConfig().sql_user_xiuxian).
USER_XIUXIAN_DDL = (
    "CREATE TABLE user_xiuxian("
    "id INTEGER PRIMARY KEY,user_id TEXT UNIQUE,user_name TEXT,stone INTEGER,"
    "sect_id INTEGER,sect_position INTEGER,sect_contribution INTEGER)"
)
SECTS_DDL = "CREATE TABLE sects(sect_id INTEGER PRIMARY KEY,sect_name TEXT,sect_owner TEXT)"
BACK_DDL = (
    "CREATE TABLE back(user_id TEXT,goods_id INTEGER,goods_name TEXT,goods_num INTEGER,"
    "bind_num INTEGER)"
)
# Migrated shapes (features/bank/migrations.py, features/arena/migrations.py).
BANK_DDL = (
    "CREATE TABLE bank_accounts(user_id TEXT PRIMARY KEY,saved_stone INTEGER NOT NULL,"
    "bank_level TEXT NOT NULL,updated_at TEXT NOT NULL)"
)
ARENA_DDL = (
    "CREATE TABLE arena(user_id TEXT PRIMARY KEY,score INTEGER,rank TEXT,honor_points INTEGER)"
)


def _fmt(value) -> str:
    return f"{int(value):,}"


class AssetsOverviewTests(unittest.TestCase):
    """Drive the overview the way the ``我的资产总览`` handler drives it."""

    def build(
        self,
        temp: str,
        *,
        with_bank: bool = True,
        with_arena: bool = True,
        with_player_db: bool = True,
        with_sects: bool = True,
        with_back: bool = True,
    ) -> tuple[Path, Path]:
        game = Path(temp) / "game.db"
        player = Path(temp) / "player.db"
        with DatabaseUnitOfWork(str(game)) as uow:
            uow.execute(USER_XIUXIAN_DDL)
            if with_sects:
                uow.execute(SECTS_DDL)
            if with_back:
                uow.execute(BACK_DDL)
            if with_bank:
                uow.execute(BANK_DDL)
            # 目标玩家：有宗门、有贡献
            uow.execute(
                "INSERT INTO user_xiuxian(id,user_id,user_name,stone,sect_id,sect_position,"
                "sect_contribution) VALUES(1,'u1','甲',123456,7,0,8800)"
            )
            # 另一名玩家：全部资产都很大，用于验证玩家隔离
            uow.execute(
                "INSERT INTO user_xiuxian(id,user_id,user_name,stone,sect_id,sect_position,"
                "sect_contribution) VALUES(2,'u2','乙',999999,8,0,777777)"
            )
            if with_sects:
                uow.execute("INSERT INTO sects(sect_id,sect_name,sect_owner) VALUES(7,'青云宗','u1')")
                uow.execute("INSERT INTO sects(sect_id,sect_name,sect_owner) VALUES(8,'黑水宗','u2')")
            if with_back:
                uow.execute("INSERT INTO back VALUES('u1',1,'丹药',5,0)")
                uow.execute("INSERT INTO back VALUES('u1',2,'材料',12,0)")
                uow.execute("INSERT INTO back VALUES('u1',3,'空物',0,0)")  # goods_num=0 不计
                uow.execute("INSERT INTO back VALUES('u2',9,'巨款',5000,0)")
            if with_bank:
                uow.execute("INSERT INTO bank_accounts VALUES('u1',500000,'黄金','2026-10-30T00:00:00')")
                uow.execute("INSERT INTO bank_accounts VALUES('u2',888888,'钻石','2026-10-30T00:00:00')")

        if with_player_db:
            with DatabaseUnitOfWork(str(player)) as uow:
                if with_arena:
                    uow.execute(ARENA_DDL)
                    uow.execute("INSERT INTO arena VALUES('u1',1520,'白银',3300)")
                    uow.execute("INSERT INTO arena VALUES('u2',9999,'王者',99999)")
        return game, player

    def app(self, temp: str, **kwargs) -> PlayerAssetsOverviewApplication:
        game, player = self.build(temp, **kwargs)
        return PlayerAssetsOverviewApplication(str(game), str(player))

    # ------------------------------------------------------------ 完整取数
    def test_overview_reads_all_five_sections(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            game, player = self.build(temp)
            before = (game.read_bytes(), player.read_bytes())
            payload = PlayerAssetsOverviewApplication(game, player).overview("u1")
            self.assertTrue(payload["found"])
            self.assertIsNone(payload["reason"])
            self.assertIsNone(payload["diagnostic_id"])
            self.assertEqual(payload["stone"], 123456)
            self.assertEqual(payload["bank_saved"], 500000)
            self.assertEqual(payload["bank_level"], "黄金")
            self.assertEqual(payload["sect_name"], "青云宗")
            self.assertEqual(payload["sect_contribution"], 8800)
            self.assertEqual(payload["bag_kinds"], 2)
            self.assertEqual(payload["bag_items"], 17)  # 5 + 12，goods_num=0 的行不计
            self.assertEqual(payload["arena_rank"], "白银")
            self.assertEqual(payload["arena_score"], 1520)
            self.assertEqual(payload["arena_honor"], 3300)
            text = format_assets_overview(payload, format_number=_fmt)
            self.assertIn("【我的资产总览】", text)
            self.assertIn("灵石：123,456", text)
            self.assertIn("灵庄存款：500,000（黄金）", text)
            self.assertIn("宗门：青云宗（贡献 8,800）", text)
            self.assertIn("背包：2 种 / 共 17 个", text)
            self.assertIn("竞技场：白银 · 1,520 分 · 荣誉 3,300", text)
            self.assertEqual((game.read_bytes(), player.read_bytes()), before)

    def test_profile_snapshot_reuses_main_values_only_for_same_user(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            game, player = self.build(temp)
            application = PlayerAssetsOverviewApplication(str(game), str(player))
            queries = []
            original_query_one = DatabaseUnitOfWork.query_one

            def capture_query_one(uow, sql, params=()):
                queries.append(sql)
                return original_query_one(uow, sql, params)

            with patch.object(DatabaseUnitOfWork, "query_one", capture_query_one):
                payload = application.overview(
                    "u1",
                    profile={
                        "user_id": "u1",
                        "stone": "123456",
                        "sect_id": 7,
                        "sect_contribution": 8800,
                    },
                )
            self.assertTrue(payload["found"])
            self.assertEqual(payload["stone"], 123456)
            self.assertEqual(payload["sect_contribution"], 8800)
            self.assertFalse(any("FROM user_xiuxian" in sql for sql in queries))

            mismatched = application.overview(
                "u1", profile={"user_id": "u2", "stone": "999999", "sect_id": None}
            )
            self.assertEqual(mismatched["stone"], 123456)
            self.assertEqual(mismatched["sect_name"], "青云宗")

    def _dispatch_handler(self, application, check_user):
        path = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/base/presentation/base_commands.py')
        tree = ast.parse(path.read_text(encoding="utf-8"))
        selected = [
            node for node in tree.body
            if isinstance(node, ast.AsyncFunctionDef) and node.name == "assets_overview_"
            or isinstance(node, ast.Assign) and any(
                isinstance(target, ast.Name) and target.id == "assets_overview"
                for target in node.targets
            )
        ]
        replies = []
        handlers = []

        class Finished(Exception):
            pass

        async def assign_bot(**kwargs):
            self.assertIsNone(_CONNECTION_SCOPE.get())
            return kwargs["bot"], 1

        async def send(bot, event, text, **kwargs):
            self.assertIsNone(_CONNECTION_SCOPE.get(), "a connection scope must never span await")
            replies.append(text)

        async def finish():
            self.assertIsNone(_CONNECTION_SCOPE.get())
            raise Finished

        def register(**kwargs):
            def decorate(handler):
                handlers.append(handler)
                return handler
            return decorate

        command = Mock(return_value=SimpleNamespace(finish=finish, handle=register))
        namespace = {"DatabaseUnitOfWork": DatabaseUnitOfWork, "assign_bot": assign_bot,
                     "check_user": check_user, "handle_send": send,
                     "assets_overview_application": application,
                     "format_assets_overview": format_assets_overview, "number_to": _fmt,
                     "on_command": command, "Cooldown": lambda **kwargs: None}
        exec(compile(ast.Module(body=selected, type_ignores=[]), str(path), "exec"), namespace)
        command.assert_called_once_with(
            "我的资产总览", aliases={"资产总览", "我的资产"}, priority=7, block=True,
        )
        handler, = handlers
        event = SimpleNamespace(user_id="platform-u2", message="我的资产总览 u2",
                                extract_plain_text=lambda: "u2")
        with self.assertRaises(Finished):
            asyncio.run(handler(object(), event))
        self.assertIsNone(_CONNECTION_SCOPE.get())
        return replies

    def test_handler_reuses_one_read_connection_and_refreshes_assets_between_requests(self):
        with tempfile.TemporaryDirectory() as temp:
            game, player = self.build(temp)
            application = PlayerAssetsOverviewApplication(game, player)
            repository = PlayerProfileSqlRepository(game)
            profiles = []

            def check_user(event):
                profile = repository.get_user_profile("u1", raise_errors=True)
                profiles.append(profile)
                return True, profile, ""

            for attempt in range(2):
                with self.subTest(attempt=attempt), patch("sqlite3.connect", wraps=sqlite3.connect) as connect, patch.object(
                    application, "overview", wraps=application.overview,
                ) as overview:
                    replies = self._dispatch_handler(application, check_user)
                    self.assertEqual(connect.call_count, 1)
                    overview.assert_called_once_with("u1", profile=profiles[-1])
                    self.assertIs(overview.call_args.kwargs["profile"], profiles[-1])
                expected = ("123,456", "500,000", "1,520", "17") if attempt == 0 else (
                    "123,457", "500,001", "1,521", "18")
                for amount in expected:
                    self.assertIn(amount, replies[0])
                if attempt == 0:
                    with DatabaseUnitOfWork(game) as uow:
                        uow.execute("UPDATE user_xiuxian SET stone=stone+1 WHERE user_id='u1'")
                        uow.execute("UPDATE bank_accounts SET saved_stone=saved_stone+1 WHERE user_id='u1'")
                        uow.execute("UPDATE back SET goods_num=goods_num+1 WHERE user_id='u1' AND goods_id=1")
                    with DatabaseUnitOfWork(player) as uow:
                        uow.execute("UPDATE arena SET score=score+1 WHERE user_id='u1'")

    def test_handler_rejected_user_does_not_read_assets_or_hold_scope_for_reply(self):
        application = SimpleNamespace(overview=lambda *args, **kwargs: self.fail("rejected user read"))
        self.assertEqual(self._dispatch_handler(application, lambda event: (False, None, "blocked")), ["blocked"])

    def test_schema_metadata_cache_tracks_schema_version(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            game, player = self.build(temp)
            application = PlayerAssetsOverviewApplication(str(game), str(player))
            self.assertEqual(application.overview("u1")["bank_saved"], 500000)
            with DatabaseUnitOfWork(str(game), immediate=True) as uow:
                uow.execute("DROP TABLE bank_accounts")
            payload = application.overview("u1")
            self.assertIsNone(payload["bank_saved"])
            self.assertNotIn("灵庄存款", format_assets_overview(payload, format_number=_fmt))

    def test_schema_metadata_cache_skips_repeated_table_probes(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            game, player = self.build(temp)
            application = PlayerAssetsOverviewApplication(str(game), str(player))
            application.overview("u1")
            queries = []
            original_query_all = DatabaseUnitOfWork.query_all

            def capture_query_all(uow, sql, params=()):
                queries.append(sql)
                return original_query_all(uow, sql, params)

            with patch.object(DatabaseUnitOfWork, "query_all", capture_query_all):
                application.overview("u1")
            self.assertFalse(any("sqlite_master" in sql for sql in queries))
            self.assertFalse(any("table_info" in sql for sql in queries))

    # ------------------------------------------------------------ 玩家隔离
    def test_other_player_assets_never_leak(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            payload = self.app(temp).overview("u1")
            text = format_assets_overview(payload, format_number=_fmt)
            for leaked in ("999,999", "888,888", "777,777", "黑水宗", "王者", "9,999", "99,999", "5,000"):
                self.assertNotIn(leaked, text)
            self.assertEqual(payload["sect_name"], "青云宗")

    # ---------------------------------------------------------- 分段省略
    def test_missing_bank_row_omits_bank_line(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            game, player = self.build(temp)
            with DatabaseUnitOfWork(str(game), immediate=True) as uow:
                uow.execute("DELETE FROM bank_accounts WHERE user_id='u1'")
            payload = PlayerAssetsOverviewApplication(str(game), str(player)).overview("u1")
            self.assertIsNone(payload["bank_saved"])
            self.assertNotIn("灵庄存款", format_assets_overview(payload, format_number=_fmt))

    def test_no_sect_omits_sect_line(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            game, player = self.build(temp)
            with DatabaseUnitOfWork(str(game), immediate=True) as uow:
                uow.execute("UPDATE user_xiuxian SET sect_id=NULL WHERE user_id='u1'")
            payload = PlayerAssetsOverviewApplication(str(game), str(player)).overview("u1")
            self.assertIsNone(payload["sect_name"])
            self.assertNotIn("宗门：", format_assets_overview(payload, format_number=_fmt))

    def test_empty_bag_omits_bag_line(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            game, player = self.build(temp)
            with DatabaseUnitOfWork(str(game), immediate=True) as uow:
                uow.execute("DELETE FROM back WHERE user_id='u1'")
            payload = PlayerAssetsOverviewApplication(str(game), str(player)).overview("u1")
            self.assertIsNone(payload["bag_kinds"])
            self.assertNotIn("背包：", format_assets_overview(payload, format_number=_fmt))

    def test_no_arena_row_omits_arena_line(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            game, player = self.build(temp)
            with DatabaseUnitOfWork(str(player), immediate=True) as uow:
                uow.execute("DELETE FROM arena WHERE user_id='u1'")
            payload = PlayerAssetsOverviewApplication(str(game), str(player)).overview("u1")
            self.assertIsNone(payload["arena_rank"])
            self.assertNotIn("竞技场：", format_assets_overview(payload, format_number=_fmt))

    def test_all_optional_sections_absent_still_shows_stone(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            game, player = self.build(temp)
            with DatabaseUnitOfWork(str(game), immediate=True) as uow:
                uow.execute("UPDATE user_xiuxian SET sect_id=NULL WHERE user_id='u1'")
                uow.execute("DELETE FROM back WHERE user_id='u1'")
                uow.execute("DELETE FROM bank_accounts WHERE user_id='u1'")
            with DatabaseUnitOfWork(str(player), immediate=True) as uow:
                uow.execute("DELETE FROM arena WHERE user_id='u1'")
            text = format_assets_overview(
                PlayerAssetsOverviewApplication(str(game), str(player)).overview("u1"),
                format_number=_fmt,
            )
            self.assertEqual(text, "【我的资产总览】\n灵石：123,456")

    # ---------------------------------------------------------- 错误响应
    def test_unknown_user_returns_guidance(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            payload = self.app(temp).overview("nobody")
            self.assertFalse(payload["found"])
            self.assertEqual((payload["reason"], payload["subject"]), ("user_missing", "actor"))
            self.assertEqual(
                format_assets_overview(payload), "未找到角色数据，请先发送【我要修仙】。"
            )

    def test_blank_user_id_returns_guidance(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            payload = self.app(temp).overview("   ")
            self.assertFalse(payload["found"])
            self.assertEqual((payload["reason"], payload["subject"]), ("user_missing", "actor"))
            self.assertEqual(
                format_assets_overview(payload), "未找到角色数据，请先发送【我要修仙】。"
            )

    def test_missing_bank_table_degrades_without_creating_it(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            game, player = self.build(temp, with_bank=False)
            payload = PlayerAssetsOverviewApplication(str(game), str(player)).overview("u1")
            self.assertTrue(payload["found"])
            self.assertIsNone(payload["bank_saved"])
            self.assertEqual(payload["sect_name"], "青云宗")  # 其他段不受影响
            with sqlite3.connect(game) as conn:
                created = conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='bank_accounts'"
                ).fetchone()
            self.assertIsNone(created, "read path must not create tables")

    def test_missing_arena_table_degrades(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            game, player = self.build(temp, with_arena=False)
            payload = PlayerAssetsOverviewApplication(str(game), str(player)).overview("u1")
            self.assertTrue(payload["found"])
            self.assertIsNone(payload["arena_rank"])
            self.assertEqual(payload["stone"], 123456)

    def test_absent_player_database_degrades(self) -> None:
        for missing_parent in (False, True):
            with self.subTest(missing_parent=missing_parent), tempfile.TemporaryDirectory() as temp:
                game, player = self.build(temp, with_player_db=False)
                if missing_parent:
                    player = player.parent / "missing" / player.name
                application = PlayerAssetsOverviewApplication(game, player)
                with self.assertLogs(application.__module__, level="ERROR") as logs:
                    payload = application.overview("u1")
                self.assertTrue(payload["found"])
                self.assertIsNone(payload["arena_rank"])
                self.assertEqual(payload["bank_saved"], 500000)
                self.assertEqual((payload["reason"], payload["subject"]), ("assets_read_failed", "arena"))
                self.assertIn(payload["diagnostic_id"], format_assets_overview(payload))
                self.assertIn(payload["diagnostic_id"], logs.records[0].getMessage())
                self.assertFalse(player.exists(), "a read must not create the secondary database")
                if missing_parent:
                    self.assertFalse(player.parent.exists())

    def test_missing_back_columns_omit_only_bag_without_writing(self) -> None:
        for column in ("user_id", "goods_id", "goods_num"):
            with self.subTest(column=column), tempfile.TemporaryDirectory() as temp:
                game, player = self.build(temp)
                with DatabaseUnitOfWork(game) as uow:
                    uow.execute(f'ALTER TABLE back DROP COLUMN "{column}"')
                before = (game.read_bytes(), player.read_bytes())
                payload = PlayerAssetsOverviewApplication(game, player).overview("u1")
                self.assertTrue(payload["found"])
                self.assertEqual(payload["stone"], 123456)
                self.assertEqual(payload["bank_saved"], 500000)
                self.assertEqual(payload["arena_score"], 1520)
                self.assertIsNone(payload["bag_kinds"])
                self.assertIsNone(payload["bag_items"])
                self.assertNotIn("背包：", format_assets_overview(payload))
                self.assertEqual((game.read_bytes(), player.read_bytes()), before)

    def test_missing_main_schema_is_distinct_from_an_unregistered_user(self) -> None:
        for column in (None, "user_id", "stone"):
            with self.subTest(column=column), tempfile.TemporaryDirectory() as temp:
                game, player = self.build(temp)
                with DatabaseUnitOfWork(game) as uow:
                    if column is None:
                        uow.execute("DROP TABLE user_xiuxian")
                    else:
                        uow.execute(f'ALTER TABLE user_xiuxian RENAME COLUMN "{column}" TO old_column')
                before = (game.read_bytes(), player.read_bytes())
                payload = PlayerAssetsOverviewApplication(game, player).overview("u1")
                self.assertFalse(payload["found"])
                self.assertEqual((payload["reason"], payload["subject"]), ("schema_missing", "user_xiuxian"))
                self.assertNotIn("我要修仙", format_assets_overview(payload))
                self.assertIn("数据结构", format_assets_overview(payload))
                self.assertEqual((game.read_bytes(), player.read_bytes()), before)

    def test_main_read_failure_keeps_cause_and_visible_diagnostic_then_recovers(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            application = self.app(temp)
            failure = sqlite3.OperationalError("private database path /secret/game.db")
            with patch.object(DatabaseUnitOfWork, "query_one", side_effect=failure):
                with self.assertLogs(application.__module__, level="ERROR") as logs:
                    payload = application.overview("u1")
            self.assertFalse(payload["found"])
            self.assertEqual((payload["reason"], payload["subject"]), ("assets_read_failed", "assets"))
            self.assertRegex(payload["diagnostic_id"], r"^[a-f0-9]{12}$")
            record, = logs.records
            self.assertIs(record.exc_info[1], failure)
            self.assertIn(payload["diagnostic_id"], record.getMessage())
            replies = self._dispatch_handler(
                SimpleNamespace(overview=lambda *args, **kwargs: payload),
                lambda event: (True, {"user_id": "u1"}, ""),
            )
            self.assertIn(payload["diagnostic_id"], replies[0])
            self.assertNotIn("我要修仙", replies[0])
            self.assertNotIn("/secret", replies[0])
            self.assertTrue(application.overview("u1")["found"])

    def test_arena_read_failure_preserves_main_assets_and_diagnostic(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            application = self.app(temp)
            failure = sqlite3.OperationalError("private arena failure")
            original = DatabaseUnitOfWork.query_one

            def query_one(uow, sql, params=()):
                if "FROM player_data.arena" in sql:
                    raise failure
                return original(uow, sql, params)

            with patch.object(DatabaseUnitOfWork, "query_one", query_one):
                with self.assertLogs(application.__module__, level="ERROR") as logs:
                    payload = application.overview("u1")
            self.assertTrue(payload["found"])
            self.assertEqual(payload["stone"], 123456)
            self.assertEqual(payload["bank_saved"], 500000)
            self.assertIsNone(payload["arena_score"])
            self.assertEqual((payload["reason"], payload["subject"]), ("assets_read_failed", "arena"))
            record, = logs.records
            self.assertIs(record.exc_info[1], failure)
            text = format_assets_overview(payload)
            self.assertIn(payload["diagnostic_id"], record.getMessage())
            self.assertIn(payload["diagnostic_id"], text)
            self.assertIn("灵石：123,456", text)
            self.assertNotIn(str(failure), text)
            self.assertEqual(application.overview("u1")["arena_score"], 1520)

    def test_missing_main_database_is_not_created(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            game = Path(temp) / "missing" / "game.db"
            player = Path(temp) / "player.db"
            application = PlayerAssetsOverviewApplication(game, player)
            with self.assertLogs(application.__module__, level="ERROR"):
                payload = application.overview("u1")
            self.assertEqual(payload["reason"], "assets_read_failed")
            self.assertFalse(game.parent.exists())
            self.assertFalse(player.exists())

    def test_missing_sects_and_back_tables_degrade(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            game, player = self.build(temp, with_sects=False, with_back=False)
            payload = PlayerAssetsOverviewApplication(str(game), str(player)).overview("u1")
            self.assertTrue(payload["found"])
            self.assertIsNone(payload["sect_name"])
            self.assertIsNone(payload["bag_kinds"])
            self.assertEqual(payload["stone"], 123456)

    # ------------------------------------------------------------ 纯函数
    def test_render_omits_bank_level_when_blank(self) -> None:
        payload = {
            "found": True, "stone": 10, "bank_saved": 500, "bank_level": None,
            "sect_name": None, "sect_contribution": None,
            "bag_kinds": None, "bag_items": None,
            "arena_rank": None, "arena_score": None, "arena_honor": None,
        }
        text = format_assets_overview(payload, format_number=_fmt)
        self.assertIn("灵庄存款：500", text)
        self.assertNotIn("（", text)

    def test_render_sect_without_contribution(self) -> None:
        payload = {
            "found": True, "stone": 10, "bank_saved": None, "bank_level": None,
            "sect_name": "青云宗", "sect_contribution": None,
            "bag_kinds": None, "bag_items": None,
            "arena_rank": None, "arena_score": None, "arena_honor": None,
        }
        self.assertIn("宗门：青云宗", format_assets_overview(payload, format_number=_fmt))

if __name__ == "__main__":
    unittest.main()
