from __future__ import annotations

import ast
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, OutboxStore
from nonebot_plugin_xiuxian_2.compatibility.base_breakthrough_effects import LegacyDirectBreakthroughEffects
from nonebot_plugin_xiuxian_2.adapters.nonebot.command_guard import result_failure
from nonebot_plugin_xiuxian_2.features.game_events.migrations import apply_game_event_statistics_player
from nonebot_plugin_xiuxian_2.features.base.application import BaseApplication
from nonebot_plugin_xiuxian_2.features.base.direct_breakthrough_inputs import (
    DirectBreakthroughInputsReader, check_direct_breakthrough_preconditions,
    direct_breakthrough_root_rate,
)
from nonebot_plugin_xiuxian_2.features.base.direct_breakthrough_planner import (
    DirectBreakthroughPlan,
    plan_direct_breakthrough,
)
from nonebot_plugin_xiuxian_2.features.base.migrations import (
    apply_base_direct_breakthrough_operations, apply_base_direct_breakthrough_plans,
    apply_base_direct_breakthrough_player,
)


class _Finished(Exception):
    pass


class _Matcher:
    def handle(self, **kwargs):
        def register(handler):
            self.handler = handler
            return handler

        return register

    async def finish(self):
        raise _Finished()


class DirectBreakthroughHandlerTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.database = Path(self.directory.name) / "game.db"
        with DatabaseUnitOfWork(self.database, immediate=True) as uow:
            uow.execute(
                "CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY,level TEXT,exp INTEGER,"
                "hp INTEGER,mp INTEGER,atk INTEGER,power INTEGER,level_up_rate INTEGER,level_up_cd TIMESTAMP)"
            )
            uow.execute("INSERT INTO user_xiuxian VALUES('u','before',10000,5000,10000,1000,10000,5,NULL)")
            uow.execute("CREATE TABLE BuffInfo(user_id TEXT,main_buff INTEGER)")
            uow.execute("INSERT INTO BuffInfo VALUES('u',0)")
            apply_base_direct_breakthrough_operations(uow)
            OutboxStore().ensure_schema(uow)
            apply_base_direct_breakthrough_plans(uow)
        self.player = Path(self.directory.name) / "player.db"
        with DatabaseUnitOfWork(self.player, immediate=True) as uow:
            apply_base_direct_breakthrough_player(uow)
            apply_game_event_statistics_player(uow)
        self.effects = LegacyDirectBreakthroughEffects(
            self.database, self.player, players_dir=Path(self.directory.name) / "players", refresh_titles=Mock(),
        )
        self.effects.plan_relations = Mock(return_value=[])
        self.profile = dict(
            user_id="u", level="before", exp=10000, hp=5000, mp=10000, level_up_rate=5,
            level_up_cd=None, root_type="root",
        )
        self.matcher = _Matcher()
        self.event = SimpleNamespace(message_id="message-1")
        self.resolve = Mock(return_value=["after"])
        self.statistics = Mock()
        self.relations = Mock(return_value="")
        self.send = AsyncMock()
        self.command = Mock(return_value=self.matcher)
        sql = SimpleNamespace(get_user_info_with_id=lambda _: dict(self.profile), get_root_rate=lambda *_: 1.5)
        self.namespace = dict(
            BaseApplication=BaseApplication,
            result_failure=result_failure,
            direct_breakthrough_root_rate=direct_breakthrough_root_rate,
            check_direct_breakthrough_preconditions=check_direct_breakthrough_preconditions,
            _direct_breakthrough_inputs=Mock(side_effect=DirectBreakthroughInputsReader(
                self.database, Mock(side_effect=AssertionError("no skill is equipped")),
            ).read),
            Bot=object, GroupMessageEvent=object, PrivateMessageEvent=object,
            _direct_breakthrough_application_instance=None,
            on_command=self.command, Cooldown=lambda **_: None,
            assign_bot=AsyncMock(return_value=(object(), None)),
            check_user=lambda _: (True, dict(self.profile), ""),
            _sql_message=lambda: sql, OtherSet=lambda: SimpleNamespace(get_type=self.resolve),
            XiuConfig=lambda: SimpleNamespace(
                level_punishment_floor=10, level_punishment_limit=10, level_up_probability=0.2,
                level=["before", "after"],
                level_up_cd=60, tribulation_min_level="after", max_stamina=100,
            ),
            convert_rank=lambda _: (0, ["before", "after"]),
            jsondata=SimpleNamespace(
                level_rate_data=lambda: {"before": 10},
                level_data=lambda: {"after": {"spend": 2, "power": 10000}},
                root_data=Mock(return_value={"root": {"type_speeds": 1.5}}),
            ),
            random=SimpleNamespace(randint=Mock(return_value=10)), number_to=str,
            record_level_up_result=self.statistics,
            trigger_breakthrough_relation_rewards=self.relations, handle_send=self.send,
            plan_direct_breakthrough=plan_direct_breakthrough,
        )
        source = ((Path(__file__).parents[1] / "nonebot_plugin_xiuxian_2")) / 'features/base/presentation/breakthrough_tribulation.py'
        tree = ast.parse(source.read_text(encoding="utf-8"))
        names = {
            "_breakthrough_operation_id", "configure_direct_breakthrough_application",
            "_direct_breakthrough_application", "level_up_zj_",
        }
        # Execute the source registration and handler without booting unrelated legacy plugins.
        selected = [
            node for node in tree.body
            if (isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in names)
            or (isinstance(node, ast.Assign) and any(
                isinstance(target, ast.Name) and target.id == "level_up_zj" for target in node.targets
            ))
        ]
        exec(compile(ast.Module(body=selected, type_ignores=[]), str(source), "exec"), self.namespace)
        self.namespace["configure_direct_breakthrough_application"](
            BaseApplication(self.database, self.player, direct_breakthrough_effects=self.effects)
        )

    async def invoke(self):
        with self.assertRaises(_Finished):
            await self.matcher.handler(object(), self.event)

    def row(self):
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            return uow.query_one("SELECT * FROM user_xiuxian WHERE user_id='u'")

    async def test_success_and_delayed_same_message_replay_do_not_repeat_effects(self):
        self.assertEqual(self.command.call_args.args, ("直接突破",))
        self.assertEqual(self.command.call_args.kwargs["aliases"], {"破"})
        await self.invoke()
        self.assertEqual(self.row()["level"], "after")
        self.assertEqual(self.row()["power"], 30000)
        self.namespace["_direct_breakthrough_inputs"].side_effect = AssertionError("replay must skip inputs")
        self.namespace["jsondata"].root_data.side_effect = AssertionError("replay must skip catalogs")
        self.namespace["check_direct_breakthrough_preconditions"] = Mock(side_effect=AssertionError("replay must skip gates"))
        await self.invoke()
        self.namespace["random"].randint.assert_called_once_with(0, 100)
        self.statistics.assert_not_called()
        self.relations.assert_not_called()
        with DatabaseUnitOfWork(self.player, read_only=True) as uow:
            self.assertEqual(uow.query_one("SELECT * FROM statistics WHERE user_id='u'")["突破成功"], 1)

    async def test_failure_and_delayed_same_message_replay_do_not_repeat_penalty(self):
        self.namespace["random"].randint.side_effect = [100, 10]
        await self.invoke()
        await self.invoke()
        self.assertEqual(self.row()["exp"], 9000)
        self.assertEqual(self.namespace["random"].randint.call_count, 2)
        self.statistics.assert_not_called()
        self.relations.assert_not_called()
        with DatabaseUnitOfWork(self.player, read_only=True) as uow:
            self.assertEqual(uow.query_one("SELECT * FROM statistics WHERE user_id='u'")["突破损失修为"], 1000)

    async def test_stale_snapshot_does_not_run_post_commit_effects(self):
        with DatabaseUnitOfWork(self.database, immediate=True) as uow:
            uow.execute("UPDATE user_xiuxian SET exp=9999")
        await self.invoke()
        self.assertEqual(self.row()["exp"], 9999)
        self.assertEqual(self.row()["level"], "before")
        self.statistics.assert_not_called()
        self.relations.assert_not_called()

    async def test_known_planner_rejection_reaches_player_with_subject(self):
        planner = Mock(side_effect=[
            DirectBreakthroughPlan(
                "rejected", "", reason="insufficient_exp", subject="cultivation",
            ),
            DirectBreakthroughPlan("ready", "unexpected success"),
        ])
        self.namespace["plan_direct_breakthrough"] = planner

        await self.invoke()

        rejection = self.send.call_args.args[2]
        self.assertEqual(
            rejection,
            "直接突破：修为不足以完成本次突破，请查看当前修为。",
        )
        self.send.assert_awaited_once()
        self.assertEqual(self.row()["exp"], 10000)
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            operation = uow.query_one("SELECT * FROM direct_breakthrough_operations")
            self.assertEqual(operation["outcome"], "rejected")
            self.assertEqual(operation["exp_loss"], 0)
            plan = uow.query_one("SELECT * FROM direct_breakthrough_plans")
            payload = json.loads(plan["payload"])
            self.assertEqual(payload["reason"], "insufficient_exp")
            self.assertEqual(payload["subject"], "cultivation")
            self.assertEqual(payload["message"], "")
            self.assertIsNone(uow.query_one("SELECT 1 FROM domain_outbox"))

        with DatabaseUnitOfWork(self.database, immediate=True) as uow:
            uow.execute("UPDATE user_xiuxian SET exp=20000 WHERE user_id='u'")
        self.namespace["_direct_breakthrough_inputs"].side_effect = AssertionError("rejected replay must skip inputs")
        self.namespace["jsondata"].root_data.side_effect = AssertionError("rejected replay must skip catalogs")
        self.send.reset_mock()
        await self.invoke()

        planner.assert_called_once()
        self.send.assert_awaited_once()
        self.assertEqual(self.send.call_args.args[2], rejection)
        self.assertEqual(self.row()["exp"], 20000)

    async def test_missing_buff_record_refuses_before_random_or_asset_write(self):
        with DatabaseUnitOfWork(self.database, immediate=True) as uow:
            uow.execute("DELETE FROM BuffInfo")
        await self.invoke()
        self.assertIn("缺少角色功法记录", self.send.call_args.args[2])
        self.namespace["random"].randint.assert_not_called()
        self.assertEqual(self.row()["exp"], 10000)
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            self.assertIsNone(uow.query_one("SELECT 1 FROM direct_breakthrough_operations"))
            self.assertIsNone(uow.query_one("SELECT 1 FROM domain_outbox"))

    async def test_rejection_receipt_ignore_rolls_back_both_records(self):
        self.namespace["plan_direct_breakthrough"] = lambda **_: DirectBreakthroughPlan(
            "rejected", "not enough exp", reason="insufficient_exp", subject="cultivation",
        )
        for table in ("direct_breakthrough_operations", "direct_breakthrough_plans"):
            with self.subTest(table=table):
                with DatabaseUnitOfWork(self.database, immediate=True) as uow:
                    uow.execute(
                        f"CREATE TRIGGER reject_receipt BEFORE INSERT ON {table} "
                        "BEGIN SELECT RAISE(IGNORE); END"
                    )
                with self.assertRaises(DomainError) as raised:
                    await self.matcher.handler(object(), self.event)
                self.assertEqual(raised.exception.details["reason"], "breakthrough_write_rejected")
                with DatabaseUnitOfWork(self.database, immediate=True) as uow:
                    self.assertIsNone(uow.query_one("SELECT 1 FROM direct_breakthrough_operations"))
                    self.assertIsNone(uow.query_one("SELECT 1 FROM direct_breakthrough_plans"))
                    self.assertIsNone(uow.query_one("SELECT 1 FROM domain_outbox"))
                    uow.execute("DROP TRIGGER reject_receipt")
        self.assertEqual(self.row()["exp"], 10000)
        self.send.assert_not_awaited()

    async def test_missing_message_id_does_not_start_application(self):
        self.event = SimpleNamespace(event_id="event", reference_id="reference")
        application = Mock()
        self.namespace["_direct_breakthrough_application"] = application
        await self.invoke()
        application.assert_not_called()
        self.assertEqual(
            self.send.call_args.args[2],
            "直接突破：未取得真实消息编号，本次操作未开始，请重新发送指令。",
        )

    async def test_real_planner_rejection_is_frozen_and_owned_by_original_user(self):
        self.namespace["jsondata"].level_data = lambda: {"after": {"power": 20000, "spend": 2}}
        await self.invoke()
        rejection = self.send.call_args.args[2]
        self.assertIn("需要10000修为", rejection)
        self.namespace["random"].randint.assert_not_called()

        with DatabaseUnitOfWork(self.database, immediate=True) as uow:
            uow.execute("UPDATE user_xiuxian SET exp=20000 WHERE user_id='u'")
        self.send.reset_mock()
        await self.invoke()
        self.assertEqual(self.send.call_args.args[2], rejection)
        self.namespace["random"].randint.assert_not_called()
        application = self.namespace["_direct_breakthrough_application"]()
        result = application.direct_breakthrough_replay("breakthrough:message-1:direct:u", "other")
        self.assertEqual((result.status, result.reason, result.subject), (
            "operation_conflict", "operation_conflict", "operation",
        ))
        self.assertEqual(self.row()["level"], "before")

    async def test_missing_schema_does_not_create_receipt_or_run_effects(self):
        with DatabaseUnitOfWork(self.database, immediate=True) as uow:
            uow.execute("DROP TABLE direct_breakthrough_operations")
        await self.invoke()
        self.assertEqual(self.row()["level"], "before")
        self.statistics.assert_not_called()
        self.relations.assert_not_called()
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            self.assertIsNone(uow.query_one(
                "SELECT name FROM sqlite_master WHERE name='direct_breakthrough_operations'"
            ))
