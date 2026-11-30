"""Execute actual target-selection code against isolated profile repositories."""
import ast
import asyncio
import sqlite3
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

from nonebot_plugin_xiuxian_2.features.info.profile_application import PlayerProfileApplication
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from nonebot_plugin_xiuxian_2.infrastructure.database.game_repositories import UserRepository

ROOT = (Path(__file__).parents[1]) / 'nonebot_plugin_xiuxian_2'


def load_functions(path, names, namespace, *, before_operation=False, return_names=()):
    functions = [node for node in ast.parse(path.read_text(encoding="utf-8")).body
                 if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in names]
    for node in functions:
        node.decorator_list = []
        node.args.defaults = []
        node.returns = None
        for arg in node.args.args + node.args.kwonlyargs:
            arg.annotation = None
        if before_operation:
            boundary = next(i for i, statement in enumerate(node.body) if isinstance(statement, ast.Assign)
                            and any(isinstance(target, ast.Name) and target.id == "operation_id" for target in statement.targets))
            node.body = node.body[:boundary] + [ast.Return(value=ast.Tuple(
                elts=[ast.Name(id=name, ctx=ast.Load()) for name in return_names], ctx=ast.Load()))]
    exec(compile(ast.fix_missing_locations(ast.Module(body=functions, type_ignores=[])), str(path), "exec"), namespace)


class StopCommand(Exception):
    pass


class TargetProfileReuseTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.database = Path(self.temp.name) / "profiles.db"
        with DatabaseUnitOfWork(self.database) as uow:
            uow.execute("CREATE TABLE user_xiuxian(user_id TEXT,user_name TEXT,exp INTEGER,hp INTEGER)")
            uow.executemany("INSERT INTO user_xiuxian VALUES(?,?,1000,100)",
                            [("active", "actor"), ("first", "same"), ("second", "same"), ("raw", "mentioned")])
        self.application = Mock(wraps=PlayerProfileApplication(self.database))
        self.env = {"_player_profile": lambda: self.application}
        load_functions((Path(__file__).parents[1]) / 'nonebot_plugin_xiuxian_2/adapters/nonebot/player_checks.py',
                       {"get_target_profile", "get_user_profile", "get_user_profile_by_name"}, self.env)
        self.resolve = self.env["get_target_profile"]

    def test_precedence_missing_name_no_fallback_duplicate_name_and_known_identity(self):
        known = self.application.get_user_profile("active")
        self.application.reset_mock()
        self.assertEqual(self.resolve(mentioned_id="raw", name="same", priority="mention")["user_id"], "raw")
        self.assertEqual(self.resolve(mentioned_id="raw", name="same", priority="name")["user_id"], "first")
        self.assertIsNone(self.resolve(mentioned_id="raw", name="absent", priority="name"))
        self.assertEqual(self.application.get_user_profile.call_count, 1)
        self.assertEqual(self.application.get_user_profile_by_name.call_count, 2)
        self.assertIs(self.resolve(mentioned_id="active", known_profile=known), known)
        # A name match must use the database's first row, never a supplied row.
        self.assertEqual(self.resolve(name="same", known_profile={"user_id": "second", "user_name": "same"})["user_id"], "first")
        self.assertEqual(self.application.get_user_profile.call_count, 1)
        with self.assertRaises(ValueError):
            self.resolve(mentioned_id="raw", priority="user SQL")

    def test_raw_target_is_not_remapped_and_read_failure_keeps_fail_closed_contract(self):
        actor = self.application.get_user_profile("active")
        self.assertEqual(self.resolve(mentioned_id="raw", known_profile=actor)["user_id"], "raw")
        with DatabaseUnitOfWork(self.database) as uow:
            uow.execute("DROP TABLE user_xiuxian")
        self.assertIsNone(self.resolve(mentioned_id="raw"))
        self.assertIsNone(self.resolve(name="same"))

    def test_base_handlers_read_each_profile_once_and_preserve_input_priority(self):
        class Group:
            pass

        async def assign_bot(**kwargs):
            return None, None

        async def finish():
            raise StopCommand()

        async def send(*args, **kwargs):
            pass

        self.env.update(assign_bot=assign_bot, GroupMessageEvent=Group,
                        check_user=lambda event: (True, self.application.get_user_profile("active"), ""),
                        get_at_user_id=lambda message: message.mention,
                        XiuConfig=lambda: SimpleNamespace(tou=10), convert_rank=lambda rank: (1,),
                        handle_send=send)
        for handler, target, actor, expected_both in (
            ("give_stone_", "give_user", "user_info", "raw"),
            ("steal_stone_", "steal_user", "user_info", "first"),
            ("rob_stone_", "user_2", "user_mes", "first"),
        ):
            self.env[handler[:-1]] = SimpleNamespace(finish=finish)
            load_functions((Path(__file__).parents[1]) / 'nonebot_plugin_xiuxian_2/features/base/presentation/base_commands.py', {handler}, self.env,
                           before_operation=True, return_names=(target, actor))
            for name, mention, expected in (("same", None, "first"), ("", "raw", "raw"),
                                            ("same", "raw", expected_both), ("absent", "raw", "raw" if handler == "give_stone_" else None),
                                            ("", "active", None)):
                with self.subTest(handler=handler, name=name, mention=mention):
                    self.application.reset_mock()
                    text = (name or "ignored") + " 10" if handler == "give_stone_" else name
                    message = SimpleNamespace(extract_plain_text=lambda: text, mention=mention)
                    if expected is None:
                        with self.assertRaises(StopCommand):
                            asyncio.run(self.env[handler](None, Group(), message))
                    else:
                        profile, checked = asyncio.run(self.env[handler](None, Group(), message))
                        self.assertEqual(profile["user_id"], expected)
                        self.assertEqual(checked["user_id"], "active")
                    self.assertLessEqual(self.application.get_user_profile.call_count +
                                         self.application.get_user_profile_by_name.call_count, 2)

    def test_sparring_uses_legacy_name_row_and_rereads_initialized_actor(self):
        reads = []

        def query(sql, params, **kwargs):
            reads.append((sql, params))
            with sqlite3.connect(self.database) as conn:
                conn.row_factory = sqlite3.Row
                row = conn.execute(sql.replace("%s", "?"), params).fetchone()
                return dict(row) if row else None

        repository = UserRepository(query, lambda: None, lambda row, extra: row)
        manager = SimpleNamespace(get_user_info_with_name=repository.get_by_name,
                                  get_user_info_with_id=repository.get_by_id)
        initialized = []

        def initialize(user_id, profile):
            initialized.append(user_id)
            with DatabaseUnitOfWork(self.database) as uow:
                uow.execute("UPDATE user_xiuxian SET hp=500 WHERE user_id=?", (user_id,))

        async def assign_bot(**kwargs):
            return None, None

        env = {"assign_bot": assign_bot, "check_user": lambda event: (True, repository.get_by_id("active"), ""),
               "get_at_user_id": lambda message: message.mention, "_sql_message": lambda: manager,
               "get_player_attributes": Mock(side_effect=repository.get_by_id), "_initialize_player_state": initialize}
        load_functions((Path(__file__).parents[1]) / 'nonebot_plugin_xiuxian_2/features/buff/presentation/buff_commands.py', {"qc_"}, env,
                       before_operation=True, return_names=("base1", "base2"))
        message = SimpleNamespace(mention=None, extract_plain_text=lambda: "same")
        first, target = asyncio.run(env["qc_"](None, None, message))
        self.assertEqual(target["user_id"], "first")
        # The dynamic-attribute availability check still reads the opponent.
        self.assertEqual(sum(params == ("first",) for _, params in reads), 1)
        with DatabaseUnitOfWork(self.database) as uow:
            uow.execute("UPDATE user_xiuxian SET hp=0 WHERE user_id='active'")
        first, target = asyncio.run(env["qc_"](None, None, message))
        self.assertEqual(first["hp"], 500)
        self.assertEqual(initialized, ["active"])
        # Keep the legacy reader's exception rather than fail-closing through a new boundary.
        with DatabaseUnitOfWork(self.database) as uow:
            uow.execute("DROP TABLE user_xiuxian")
        env["check_user"] = lambda event: (True, {"user_id": "active"}, "")
        with self.assertRaises(sqlite3.OperationalError):
            asyncio.run(env["qc_"](None, None, message))
