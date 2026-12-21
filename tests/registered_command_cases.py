"""Reproduce command wiring failures through the actual registry, DI and storage."""
from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import unittest
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import patch

from tests import _data_dir
from tests.command_probe import FixtureSnapshot, inventory, prepare, run_case, isolate_source, install_boundary, check_routes
from scripts.export_nonebot_command_inventory import build_inventory
from scripts.export_nonebot_permission_inventory import build_inventory as build_permission_inventory


class RegisteredCommandDiagnosticsTests(unittest.IsolatedAsyncioTestCase):
    @staticmethod
    def use_fixture_data_dir():
        from nonebot_plugin_xiuxian_2.paths import configure_paths

        os.environ["XIUXIAN_DATA_DIR"] = str(_data_dir)
        configure_paths(_data_dir)

    @classmethod
    def setUpClass(cls):
        # This class keeps a class-scoped runtime snapshot; pytest's autouse fixture
        # otherwise points global guards at a different per-test database.
        os.environ["XIUXIAN_DATA_DIR"] = str(_data_dir)
        isolate_source()
        cls.context, cls.managers = asyncio.run(prepare())
        cls.entries = inventory()
        cls.snapshot = FixtureSnapshot(_data_dir, cls.managers)

    async def asyncSetUp(self):
        self.use_fixture_data_dir()
        self.snapshot.restore()

    async def test_aliases_and_unknown_command_routing(self):
        result = await check_routes(self.entries)
        self.assertEqual(result["unknown_command_matches"], [])
        self.assertTrue(result["routes"])
        self.assertEqual([row for row in result["routes"] if not row["selected"]], [])

    async def test_platform_inventory_exports_live_matcher_contract(self):
        payload = build_inventory(self.entries)
        self.assertEqual(payload["count"], len(self.entries))
        self.assertEqual(payload["source"], "live NoneBot matcher registry")
        sign_in = next(row for row in payload["commands"] if row["command"] == "修仙签到")
        self.assertIn("签到", sign_in["aliases"])
        self.assertEqual(sign_in["priority"], 1)
        self.assertTrue(sign_in["block"])
        self.assertIn("command", {term["kind"] for term in sign_in["rule_terms"]})
        self.assertIn("adapters/nonebot/commands.py", sign_in["handler_sources"][0]["file"])
        self.assertEqual(sign_in["permission_mode"], "none")
        self.assertIn("business and global guards", payload["scope"]["permission_checkers"])
        json.dumps(payload, ensure_ascii=False)

    async def test_growth_adapter_keeps_live_registration_and_player_rejection(self):
        self.assertEqual(len(self.entries), 687)
        expected = {"修行目标": "status_", "领取成长奖励": "claim_", "修行目标帮助": "help_"}
        entries = [entry for entry in self.entries if entry["command"] in expected]
        self.assertEqual(len(entries), 3)
        for entry in entries:
            with self.subTest(command=entry["command"]):
                self.assertEqual(entry["priority"], 6)
                self.assertTrue(entry["block"])
                self.assertTrue(any(
                    handler["name"] == expected[entry["command"]]
                    and handler["file"].endswith("/adapters/nonebot/growth.py")
                    for handler in entry["handler_sources"]
                ))
        status = next(entry for entry in entries if entry["command"] == "修行目标")
        self.assertIn("新手引导", status["aliases"])
        for number, (name, text) in enumerate((
            ("新手引导", "新手引导"),
            ("领取成长奖励", "领取成长奖励 初次签到"),
        ), 900400):
            with self.subTest(command=name):
                self.snapshot.restore()
                result = await self.command(name, text=text, scenario="unregistered_player", number=number)
                self.assertIn("修仙界没有道友的信息", "\n".join(result["replies"]))
        self.snapshot.restore()
        result = await self.command("修行目标帮助", scenario="unregistered_player", number=900402)
        self.assertIn("四项基础", "\n".join(result["replies"]))

    async def test_daily_adapter_keeps_live_registration_and_player_rejection(self):
        expected = {
            "今日修行": "overview_",
            "修行领取": "claim_",
            "修行追回": "recovery_",
            "确认修行追回": "confirmation_",
            "取消修行追回": "cancellation_",
            "修行领取记录": "history_",
            "修行帮助": "help_",
        }
        entries = [entry for entry in self.entries if entry["command"] in expected]
        self.assertEqual(len(entries), len(expected))
        for entry in entries:
            with self.subTest(command=entry["command"]):
                self.assertEqual(entry["priority"], 6)
                self.assertTrue(entry["block"])
                self.assertTrue(any(
                    handler["name"] == expected[entry["command"]]
                    and handler["file"].endswith("/adapters/nonebot/daily.py")
                    for handler in entry["handler_sources"]
                ))
        for number, command in enumerate((
            "今日修行", "修行领取", "修行追回", "确认修行追回", "取消修行追回", "修行领取记录",
        ), 900410):
            with self.subTest(command=command):
                self.snapshot.restore()
                result = await self.command(command, scenario="unregistered_player", number=number)
                self.assertIn("修仙界没有道友的信息", "\n".join(result["replies"]))
        self.snapshot.restore()
        result = await self.command("修行帮助", scenario="unregistered_player", number=900416)
        self.assertIn("今日修行", "\n".join(result["replies"]))

    async def test_season_adapter_keeps_live_registration_and_player_rejection(self):
        expected = {
            "赛季奖励": ("status_", "赛季奖励"),
            "领取赛季奖励": ("claim_", "领取赛季奖励 讨伐"),
            "赛季记录": ("history_", "赛季记录"),
            "赛季历史": ("snapshot_", "赛季历史 2026-11"),
        }
        entries = [entry for entry in self.entries if entry["command"] in expected]
        self.assertEqual(len(entries), len(expected))
        permissions = {item["command"]: item for item in self.permission_inventory()["commands"]}
        for number, entry in enumerate(entries, 900420):
            name, text = expected[entry["command"]]
            with self.subTest(command=entry["command"]):
                self.assertEqual(entry["priority"], 6)
                self.assertTrue(entry["block"])
                self.assertEqual(entry["aliases"], [])
                self.assertTrue(any(
                    handler["name"] == name and handler["file"].endswith("/adapters/nonebot/season_rewards.py")
                    for handler in entry["handler_sources"]
                ))
                guards = permissions[entry["command"]]["handler_guards"][0]["guard_calls"]
                self.assertEqual(len(guards), 1)
                self.assertEqual(guards[0]["result_binding"]["status"], "rejection_enforced")
                self.snapshot.restore()
                result = await self.command(entry["command"], text=text, scenario="unregistered_player", number=number)
                self.assertIn("修仙界没有道友的信息", "\n".join(result["replies"]))

    async def test_cooperative_adapter_keeps_aliases_player_rejection_and_public_help(self):
        expected = {
            "仙途共闯": ("trial_", "协作试炼"),
            "退出共闯": ("withdraw_", "退出协作"),
            "仙途共闯帮助": ("help_", "协作试炼帮助"),
        }
        entries = [entry for entry in self.entries if entry["command"] in expected]
        self.assertEqual(len(entries), len(expected))
        permissions = {item["command"]: item for item in self.permission_inventory()["commands"]}
        for entry in entries:
            with self.subTest(command=entry["command"]):
                name, alias = expected[entry["command"]]
                self.assertEqual(entry["priority"], 6)
                self.assertTrue(entry["block"])
                self.assertEqual(entry["aliases"], [alias])
                self.assertTrue(any(
                    handler["name"] == name and handler["file"].endswith("/adapters/nonebot/cooperative.py")
                    for handler in entry["handler_sources"]
                ))
                guards = permissions[entry["command"]]["handler_guards"][0]["guard_calls"]
                if name == "help_":
                    self.assertEqual(guards, [])
                else:
                    self.assertEqual(len(guards), 1)
                    self.assertEqual(guards[0]["result_binding"]["status"], "rejection_enforced")
        for number, name in enumerate(("仙途共闯", "协作试炼", "退出共闯", "退出协作"), 900430):
            with self.subTest(command=name):
                self.snapshot.restore()
                primary = "仙途共闯" if name in {"仙途共闯", "协作试炼"} else "退出共闯"
                result = await self.command(primary, text=name, scenario="unregistered_player", number=number)
                self.assertIn("修仙界没有道友的信息", "\n".join(result["replies"]))
        for number, name in enumerate(("仙途共闯帮助", "协作试炼帮助"), 900434):
            with self.subTest(command=name):
                self.snapshot.restore()
                result = await self.command("仙途共闯帮助", text=name, scenario="unregistered_player", number=number)
                self.assertIn("三职同心", "\n".join(result["replies"]))

    async def test_dungeon_query_adapter_preserves_registry_and_public_queries(self):
        expected = {
            "查看队伍": ("view_team_handler", {"队伍信息", "我的队伍"}, "修仙界没有道友的信息"),
            "队伍帮助": ("help_team_cmd_", {"组队帮助", "组队指令"}, "组队帮助"),
            "副本信息": ("handle_dungeon_info", {"今日副本"}, "【今日副本】"),
            "副本商店": ("handle_dungeon_shop", set(), "【副本商店】"),
            "我的副本状态": ("handle_dungeon_status", {"副本状态", "我的副本信息"}, "修仙界没有道友的信息"),
            "我的副本记录": ("dungeon_explore_history_", {"副本记录", "副本探索记录"}, "修仙界没有道友的信息"),
            "副本帮助": ("help_dungeon_cmd_", {"副本指令"}, "副本帮助"),
        }
        permissions = {item["command"]: item for item in self.permission_inventory()["commands"]}
        entries = [entry for entry in self.entries if entry["command"] in expected]
        self.assertEqual(len(entries), 7)
        number = 900440
        for entry in entries:
            name, aliases, phrase = expected[entry["command"]]
            with self.subTest(command=entry["command"]):
                self.assertEqual(entry["priority"], 5)
                self.assertTrue(entry["block"])
                self.assertEqual(set(entry["aliases"]), aliases)
                self.assertTrue(any(handler["name"] == name and handler["file"].endswith("/adapters/nonebot/dungeon_queries.py")
                                    for handler in entry["handler_sources"]))
                guards = permissions[entry["command"]]["handler_guards"][0]["guard_calls"]
                if name in {"view_team_handler", "handle_dungeon_status", "dungeon_explore_history_"}:
                    self.assertEqual(len(guards), 1)
                    self.assertEqual(guards[0]["result_binding"]["status"], "rejection_enforced")
                else:
                    self.assertEqual(guards, [])
            for text in [entry["command"], *sorted(aliases)]:
                with self.subTest(input=text):
                    self.snapshot.restore()
                    result = await self.command(entry["command"], text=text, scenario="unregistered_player", number=number)
                    self.assertIn(phrase, "\n".join(result["replies"]))
                    number += 1

    async def test_avatar_identity_query_adapter_preserves_aliases_and_source(self):
        entry = next(item for item in self.entries if item["command"] == "我的ID")
        self.assertEqual(set(entry["aliases"]), {"我的id", "myid", "id"})
        self.assertEqual(entry["priority"], 5)
        self.assertTrue(entry["block"])
        self.assertTrue(any(
            handler["name"] == "my_id_cmd_"
            and handler["file"].endswith("/adapters/nonebot/avatar_identity.py")
            for handler in entry["handler_sources"]
        ))
        for number, command in enumerate((entry["command"], *sorted(entry["aliases"])), 900490):
            with self.subTest(command=command):
                self.snapshot.restore()
                result = await self.command(command, scenario="unregistered_player", number=number)
                text = "\n".join(result["replies"])
                self.assertIn("你的ID信息如下：", text)
                self.assertIn("状态：正常（本体）", text)

    async def test_avatar_switch_adapter_preserves_registry_and_main_registration_rejection(self):
        entry = next(item for item in self.entries if item["command"] == "身外化身")
        self.assertEqual(entry["aliases"], [])
        self.assertEqual(entry["priority"], 5)
        self.assertTrue(entry["block"])
        permission = next(item for item in self.permission_inventory()["commands"] if item["command"] == "身外化身")
        self.assertEqual(permission["matcher_permission_checkers"], [])
        self.assertTrue(any(handler["name"] == "avatar_switch_cmd_"
                            and handler["file"].endswith("/adapters/nonebot/avatar_identity.py")
                            for handler in entry["handler_sources"]))
        self.snapshot.restore()
        result = await self.command("身外化身", scenario="unregistered_player", number=900494)
        self.assertIn("请先使用【我要修仙】", "\n".join(result["replies"]))

    async def test_user_info_adapter_keeps_aliases_profile_rejection_and_guard_inventory(self):
        expected = {
            "我的修仙信息": ("xiuxian_message_", {"我的存档", "存档", "修仙信息"}),
            "我的修仙信息图片版": ("xiuxian_message_img_", {"我的存档图片版", "存档图片版", "修仙信息图片版"}),
        }
        permissions = {item["command"]: item for item in self.permission_inventory()["commands"]}
        number = 900510
        for command, (name, aliases) in expected.items():
            entry = next(item for item in self.entries if item["command"] == command)
            self.assertEqual(set(entry["aliases"]), aliases)
            self.assertEqual(entry["priority"], 23)
            self.assertTrue(entry["block"])
            self.assertTrue(any(handler["name"] == name and handler["file"].endswith("/adapters/nonebot/user_info.py")
                                for handler in entry["handler_sources"]))
            guards = permissions[command]["handler_guards"][0]["guard_calls"]
            self.assertEqual(len(guards), 1)
            self.assertEqual(guards[0]["delegated_via"], "execute")
            self.assertEqual(guards[0]["result_binding"]["status"], "rejection_enforced")
            for spelling in (command, *sorted(aliases)):
                with self.subTest(command=spelling):
                    self.snapshot.restore()
                    result = await self.command(command, text=spelling, scenario="unregistered_player", number=number)
                    self.assertIn("修仙界没有道友的信息", "\n".join(result["replies"]))
                    number += 1

    async def test_permission_inventory_links_all_reviewed_state_guards(self):
        payload = self.permission_inventory()
        reviewed = payload["reviewed_state_guard_calls"]
        self.assertEqual(len(reviewed), 17)
        self.assertEqual(
            [item["command"] for item in reviewed if item["source_validation"]["status"] != "verified"],
            [],
        )
        for item in reviewed:
            with self.subTest(command=item["command"], line=item["call_line"]):
                self.assertEqual(item["actual_required_state"], item["required_state"])
                self.assertEqual(item["actual_subject_argument"], item["expected_subject_argument"])
                self.assertTrue(item["source_validation"]["checks"]["registered_matcher_links_handler"])
                self.assertTrue(item["source_validation"]["checks"]["rejection_branch_replies_and_finishes"])

    async def test_activity_queries_keep_registry_aliases_and_profile_semantics(self):
        from tests.profile_info_probe import database_projection
        from nonebot_plugin_xiuxian_2.features.activity.presentation import activity_config
        from nonebot_plugin_xiuxian_2.adapters.nonebot import activity_queries
        from nonebot_plugin_xiuxian_2.features.activity.presentation import activity_commands

        expected = {
            "活动帮助": ("help_", set()), "活动管理": ("manage_", set()),
            "活动": ("info_", {"活动信息", "活动进度", "活动日程"}),
            "活动中心": ("center_", {"活动大厅"}), "活动奖励": ("rewards_", set()),
            "活动任务": ("tasks_", {"活动目标", "活动日常"}),
            "活动战令": ("pass_", {"活动通行证", "活动活跃"}), "活动玩法": ("gameplay_", set()),
            "活动排行": ("rank_", set()), "活动背包": ("bag_", {"活动字牌", "集字背包"}),
            "活动积分": ("points_", {"积分活动"}), "活动商店": ("shop_", {"积分商店"}),
            "活动首领": ("boss_", {"活动BOSS", "活动Boss"}),
            "活动首领排行": ("boss_rank_", {"活动BOSS排行", "首领伤害榜"}),
            "活动阶段": ("stage_", set()), "活动共建": ("community_", set()),
        }
        players = {"活动", "活动战令", "活动背包", "活动积分", "活动商店"}
        public_profiles = {"活动中心", "活动奖励", "活动任务", "活动玩法", "活动排行", "活动阶段", "活动共建"}
        permissions = {item["command"]: item for item in self.permission_inventory()["commands"]}
        entries = [entry for entry in self.entries if entry["command"] in expected]
        self.assertEqual(len(entries), 16)
        config = activity_config._load_default_config()
        paths = (self.context.paths.game_db, self.context.paths.player_db, self.context.paths.impart_db)
        with sqlite3.connect(self.context.paths.player_db) as conn:
            conn.execute("INSERT INTO avatar(user_id,main_id,avatar_id,active_id,create_time) "
                         "VALUES('900001','900001','900002','900002','2026-11-11 00:00:00')")
        before = tuple(database_projection(path) for path in paths)
        number = 901000
        service_calls = []
        real_execute = activity_queries.ActivityQueryCommandService.execute

        def observe_query(service, context, action, text=""):
            reply = real_execute(service, context, action, text)
            service_calls.append((service, context, action, text, reply))
            return reply

        async def verify_query(entry, scenario, text, event_type="group"):
            nonlocal number
            number += 1
            command = entry["command"]
            start, checks = len(service_calls), check_profile.call_count
            result = await run_case(entry, scenario, number, input_text=text, event_type=event_type)
            self.assertEqual(result["status"], "pass", json.dumps(result, ensure_ascii=False))
            reply_text = "\n".join(result["replies"])
            self.assertTrue(reply_text.strip())
            rejected = scenario == "unregistered_player" and command in players
            self.assertEqual("修仙界没有道友的信息" in reply_text, rejected)
            self.assertEqual(check_profile.call_count - checks, int(command in players | public_profiles))
            if rejected:
                self.assertEqual(len(service_calls), start)
                return
            self.assertEqual(len(service_calls), start + 1)
            service, context, action, argument, reply = service_calls[-1]
            self.assertIs(service.read_model, activity_commands.activity_application.read_model)
            self.assertEqual(action, expected[command][0].removesuffix("_"))
            self.assertEqual(argument, text[len(command):].lstrip() if text.startswith(command + " ") else "")
            if command in players | public_profiles:
                uid = None if scenario == "unregistered_player" else "900002"
            elif command == "活动首领":
                uid = "900099" if scenario == "unregistered_player" else "900001"
            else:
                uid = None
            self.assertEqual(context.user_id, uid)
            self.assertEqual(context.message_id, str(number))
            self.assertEqual(context.scene, event_type)
            self.assertEqual(context.group_id, "900100" if event_type == "group" else None)
            self.assertEqual(context.account_id, "900000")
            self.assertIsNone(context.event_id)
            self.assertIsNone(context.reply_to_message_id)
            expected_title = activity_queries.strip_md_command_links(
                activity_queries.render_message(reply.content)
            ).splitlines()[0]
            self.assertIn(expected_title, reply_text)

        with patch.object(activity_config, "load_config", return_value=config), \
                patch.object(activity_queries.ActivityQueryCommandService, "execute", autospec=True,
                             side_effect=observe_query), \
                patch.object(activity_queries, "check_user", wraps=activity_queries.check_user) as check_profile:
            for entry in entries:
                command = entry["command"]
                name, aliases = expected[command]
                with self.subTest(command=command):
                    self.assertEqual(entry["priority"], 7 if command == "活动帮助" else 5 if command == "活动管理" else 10)
                    self.assertTrue(entry["block"])
                    self.assertEqual({value.casefold() for value in entry["aliases"]}, {value.casefold() for value in aliases})
                    self.assertTrue(any(handler["name"] == name and handler["file"].endswith("/adapters/nonebot/activity_queries.py")
                                        for handler in entry["handler_sources"]))
                    matcher_name = next(key for key, value in vars(activity_queries).items() if value is entry["matcher"])
                    self.assertIs(getattr(activity_commands, matcher_name), entry["matcher"])
                    guards = permissions[command]["handler_guards"][0]["guard_calls"]
                    if command in players | public_profiles:
                        self.assertEqual(len(guards), 1)
                        self.assertEqual(guards[0]["result_binding"]["status"], "rejection_enforced" if command in players else "reviewed_exception")
                    else:
                        self.assertEqual(guards, [])
                    if command == "活动管理":
                        self.assertEqual(permissions[command]["matcher_permission_checkers"], ["nonebot.permission.SuperUser"])
                        for event_type in ("group", "private"):
                            number += 1
                            start, checks = len(service_calls), check_profile.call_count
                            result = await run_case(entry, "unregistered_player", number, input_text=command,
                                                    event_type=event_type)
                            self.assertEqual(result["status"], "blocked", json.dumps(result, ensure_ascii=False))
                            self.assertEqual(result["replies"], [])
                            self.assertEqual(result["reason"], "permission/rule rejected")
                            self.assertEqual(len(service_calls), start)
                            self.assertEqual(check_profile.call_count, checks)
                            await verify_query(entry, "admin_missing", command, event_type)
                        continue
                    for text in sorted({command, *aliases}):
                        for scenario in ("missing", "unregistered_player"):
                            await verify_query(entry, scenario, text)
                    for scenario in ("missing", "unregistered_player"):
                        await verify_query(entry, scenario, command, "private")
                    if command in {"活动排行", "活动共建"}:
                        await verify_query(entry, "missing", command + " __fixture_unknown_activity__")
        self.assertEqual(tuple(database_projection(path) for path in paths), before)

    @classmethod
    def permission_inventory(cls):
        if not hasattr(cls, "_permission_inventory"):
            cls._permission_inventory = build_permission_inventory(cls.entries)
        return cls._permission_inventory

    async def test_permission_inventory_covers_all_registered_player_guards(self):
        payload = self.permission_inventory()
        coverage = payload["player_guard_coverage"]
        self.assertEqual(coverage["call_count"], 397)
        self.assertEqual(coverage["status_counts"], {
            "rejection_enforced": 373, "reviewed_exception": 24, "needs_review": 0,
        })
        self.assertEqual(coverage["unresolved"], [])
        for command in payload["commands"]:
            for handler in command["handler_guards"]:
                for guard in handler["guard_calls"]:
                    review = guard.get("result_binding", {}).get("manual_review")
                    if review is not None:
                        with self.subTest(command=command["command"], line=guard["line"]):
                            self.assertEqual(review["status"], "verified")
                            self.assertTrue(review["checks"]["handler_source_matches_review"])
                            self.assertTrue(all(review["checks"].values()))

    async def test_admin_matchers_reject_non_superusers_before_handlers(self):
        payload = self.permission_inventory()
        commands = (
            "封闭拍卖", "开启拍卖", "清空仙肆", "清空鬼市", "系统仙肆上架",
            "系统仙肆下架", "结束拍卖", "解封拍卖", "背包检测",
            "小黑屋", "解除小黑屋", "查看小黑屋",
        )
        permission_by_command = {item["command"]: item for item in payload["commands"]}
        for number, command in enumerate(commands, 900300):
            with self.subTest(command=command):
                self.snapshot.restore()
                self.assertEqual(
                    permission_by_command[command]["matcher_permission_checkers"],
                    ["nonebot.permission.SuperUser"],
                )
                result = await self.command(
                    command, scenario="unregistered_player", number=number, expected="blocked",
                )
                self.assertEqual(result["reason"], "permission/rule rejected")
                self.assertEqual(result["replies"], [])

    async def test_non_adjacent_and_legacy_profile_rejections_use_the_registered_handler(self):
        commands = ("回忆前世", "轮回印记", "我的宗门", "我的师徒", "我的道侣", "我的资产总览", "宗主传位",
                    "地图委托", "接取委托", "委托完成", "活动任务领取")
        for number, command in enumerate(commands, 900200):
            with self.subTest(command=command):
                self.snapshot.restore()
                result = await self.command(command, scenario="unregistered_player", number=number)
                self.assertIn("修仙界没有道友的信息", "\n".join(result["replies"]))

    async def test_migrated_commands_use_real_gateway_and_bare_work_replies(self):
        for name in ("卜卦", "签到", "补签", "送灵石", "赠送流水", "悬赏令"):
            with self.subTest(command=name):
                self.snapshot.restore()
                await self.command(name)

    async def test_activity_collect_conversion_runs_registered_handler(self):
        from nonebot_plugin_xiuxian_2.features.activity.presentation import activity_config

        config = activity_config._load_default_config()
        key = config["gameplay_activities"][0]["key"]
        with sqlite3.connect(self.context.paths.game_db) as conn:
            conn.execute(
                "INSERT INTO activity_collect_inventory(activity_key,user_id,word_char,count) "
                "VALUES(?,'900001','福',6) ON CONFLICT(activity_key,user_id,word_char) DO UPDATE SET count=6",
                (key,),
            )
        with patch.object(activity_config, "load_config", return_value=config):
            result = await self.command("活动换字", text="活动换字 福 运")
            self.assertIn("换字成功", "\n".join(result["replies"]))
            replay = await self.command("活动换字", text="活动换字 福 运")
            self.assertIn("换字成功", "\n".join(replay["replies"]))
            denied = await self.command("活动换字", text="集字换字 福 运", number=900101)
            self.assertIn("源字【福】不足", "\n".join(denied["replies"]))
        with sqlite3.connect(self.context.paths.game_db) as conn:
            tokens = dict(conn.execute(
                "SELECT word_char,count FROM activity_collect_inventory WHERE activity_key=? AND user_id='900001'",
                (key,),
            ))
            self.assertEqual({"福": 1, "运": 1}, tokens)
            self.assertEqual(1, conn.execute("SELECT COUNT(*) FROM activity_collect_synthesis_operations").fetchone()[0])

    def update_player(self, **values):
        game = self.managers[0]
        game.conn.execute(
            "UPDATE user_xiuxian SET " + ",".join(f"{name}=?" for name in values) + " WHERE user_id='900001'",
            tuple(values.values()),
        )
        game.conn.commit()
        game._clear_read_cache()

    def assets(self):
        with sqlite3.connect(self.context.paths.game_db) as conn:
            return conn.execute("SELECT exp,stone FROM user_xiuxian WHERE user_id='900001'").fetchone()

    async def command(self, name, *, text=None, scenario="missing", number=900100, expected="pass"):
        entry, = [entry for entry in self.entries if entry["command"] == name or name in entry["aliases"]]
        if text is None:
            text = name + (" 1" if scenario == "argument" else "")
        result = await run_case(entry, scenario, number, input_text=text)
        self.assertEqual(result["status"], expected, json.dumps(result, ensure_ascii=False))
        return result

    async def test_rename_rejections_preserve_the_actual_reason(self):
        for name, text, hint in (
            ("修仙改名", "修仙改名", "灵石不足"),
            ("修仙改名", "修仙改名 新道号", "易名符"),
            ("灵根改名", "灵根改名 新灵根", "灵根改名卡"),
        ):
            with self.subTest(command=text):
                self.snapshot.restore()
                before = self.assets()
                result = await self.command(name, text=text)
                self.assertIn(hint, "\n".join(result["replies"]))
                self.assertEqual(self.assets(), before)

    async def test_rename_with_item_reaches_real_repository(self):
        self.managers[0].send_back("900001", 20011, "道号改名卡", "特殊道具", 1)
        result = await self.command("修仙改名", text="修仙改名 新道号")
        self.assertIn("道号更新", "\n".join(result["replies"]))
        self.assertEqual(self.managers[0].get_user_info_with_id("900001")["user_name"], "新道号")

    async def test_backpack_repair_accepts_feature_result(self):
        result = await self.command("背包检测", scenario="admin_missing")
        self.assertTrue(result["replies"])

    async def test_blessed_spot_purchase_charges_once(self):
        from nonebot_plugin_xiuxian_2.features.buff.presentation import buff_commands as buff

        self.update_player(stone=buff.BLESSEDSPOTCOST + 100)
        await self.command("洞天福地购买")
        self.assertEqual(self.assets()[1], 100)
        await self.command("洞天福地购买")
        self.assertEqual(self.assets()[1], 100)

    async def test_stone_training_success_and_replay_do_not_charge_twice(self):
        self.update_player(exp=0, stone=1000)
        result = await self.command("灵石修炼", text="灵石修炼 100")
        first = self.assets()
        self.assertIn("修炼结束", "\n".join(result["replies"]))
        self.assertGreater(first[0], 0)
        self.assertLess(first[1], 1000)
        repeat = await self.command("灵石修炼", text="灵石修炼 100")
        self.assertIn("已经处理", "\n".join(repeat["replies"]))
        self.assertEqual(self.assets(), first)

    async def test_normal_training_runs_completion_after_fixture_wait(self):
        # The input reader is intentionally read-only: successful training needs
        # an existing BuffInfo row, just as a fully initialized player has.
        game = self.managers[0]
        self.assertIsNone(game.get_user_buff_info("900001"))
        game.initialize_user_buff_info("900001")
        self.assertIsNotNone(game.get_user_buff_info("900001"))
        self.update_player(exp=0)
        from nonebot_plugin_xiuxian_2.features.buff.presentation import buff_commands as buff

        # Replacing the sleep alone does not make a real pending operation due.
        # Advance the injected lifecycle clock by the requested wait, leaving
        # start/completion repositories and their due-time guards untouched.
        moment = buff.buff_application.clock.now()
        clock = SimpleNamespace(now=lambda: moment)

        async def advance(seconds):
            nonlocal moment
            self.assertEqual(seconds, 60)
            moment += timedelta(seconds=seconds)

        waiter = SimpleNamespace(sleep=advance)
        with patch.object(buff.buff_application, "clock", clock), \
                patch.object(buff, "runtime_clock", clock), patch.object(buff, "asyncio", waiter):
            result = await self.command("修炼")
        self.assertIn("修炼结束", "\n".join(result["replies"]))
        self.assertGreater(self.assets()[0], 0)

    async def test_no_pet_or_unknown_uid_is_a_rejection_not_unpack_error(self):
        for text in ("宠物启明", "宠物启明 unknown-pet"):
            with self.subTest(text=text):
                result = await self.command("宠物启明", text=text)
                self.assertIn("未找到可启明的宠物", "\n".join(result["replies"]))

    async def test_existing_pet_reroll_checks_item_then_applies(self):
        from nonebot_plugin_xiuxian_2.features.pet import storage as pet_system

        pet = pet_system.create_pet_instance(next(iter(pet_system.load_pet_pool().values())))
        pet_system.grant_pet_as_active("900001", pet)
        result = await self.command("宠物启明")
        self.assertIn("没有启明石", "\n".join(result["replies"]))
        self.managers[0].send_back("900001", 20032, "启明石", "特殊道具", 1)
        result = await self.command("宠物启明", number=900101)
        self.assertIn("启明成功", "\n".join(result["replies"]))
        self.assertEqual(self.managers[0].goods_num("900001", 20032), 0)

    async def test_qiaoxue_missing_profile_and_existing_profile(self):
        result = await self.command("冲窍")
        self.assertIn("未找到炼体档案", "\n".join(result["replies"]))
        from nonebot_plugin_xiuxian_2.features.tianti_training.repository import TiantiBreakthroughSqlRepository

        TiantiBreakthroughSqlRepository(self.context.paths.player_db).ensure_profile("900001")
        with sqlite3.connect(self.context.paths.player_db) as conn:
            conn.execute("UPDATE tianti_info SET tianti_hp=1000 WHERE user_id='900001'")
        from nonebot_plugin_xiuxian_2.adapters.nonebot.cooldown import _shutdown_cooldown_runtimes

        _shutdown_cooldown_runtimes()
        result = await self.command("冲窍", number=900101)
        self.assertIn("冲窍成功", "\n".join(result["replies"]))
        with sqlite3.connect(self.context.paths.player_db) as conn:
            self.assertEqual(int(conn.execute("SELECT tianti_hp FROM tianti_info WHERE user_id='900001'").fetchone()[0]), 900)

    async def test_season_rank_reads_weekly_fallback_without_hidden_exception(self):
        from nonebot_plugin_xiuxian_2.features.base.presentation import base_commands as base

        week = base.get_current_season("weekly").key
        with sqlite3.connect(self.context.paths.game_db) as conn:
            conn.execute("INSERT INTO sect_weekly_goal(sect_id,week_key,goal_key,progress,target) VALUES(1,?,'probe',7,10)", (week,))
        rows = base._get_sect_weekly_rank_fallback()
        self.assertEqual(int(rows[0]["total_progress"]), 7)
        await self.command("赛季榜")

    async def test_sect_help_and_membership_preconditions(self):
        await self.command("宗门帮助")
        result = await self.command("宗门职位变更")
        self.assertIn("还未加入", "\n".join(result["replies"]))
        self.update_player(sect_id=1, sect_position=4)
        result = await self.command("宗门职位变更")
        self.assertIn("无权", "\n".join(result["replies"]))
        self.update_player(sect_position=0)
        result = await self.command("宗门职位变更")
        self.assertIn("请输入正确指令", "\n".join(result["replies"]))

    async def test_auction_quota_uses_the_feature_queue(self):
        with sqlite3.connect(self.context.paths.trade_db) as conn:
            conn.execute("INSERT INTO auction_player_upload VALUES(?,?,?,?,?)", ("900001", 1, "诊断拍品", 600000, "诊断道友"))
        result = await self.command("拍卖活动")
        self.assertIn("等待区1/", "\n".join(result["replies"]))

    async def test_changelog_empty_and_image_paths_preserve_finish_flow(self):
        from nonebot_plugin_xiuxian_2.features.info.presentation import changelog_command as module

        with patch.object(module, "get_commits", return_value=[]):
            result = await self.command("更新日志")
            self.assertIn("无法获取更新日志", "\n".join(result["replies"]))
        self.snapshot.restore()
        with patch.object(module, "get_commits", return_value=[{"message": "fixture"}]), patch.object(module, "create_changelog_image", return_value=b"fixture-image"):
            await self.command("更新日志")

    async def test_changelog_adapter_keeps_public_alias_registry_and_permissions(self):
        from nonebot_plugin_xiuxian_2.features.info.presentation import changelog_command as module

        entry = next(item for item in self.entries if item["command"] == "更新日志")
        self.assertEqual(entry["aliases"], ["更新记录"])
        self.assertEqual(entry["priority"], 5)
        self.assertTrue(entry["block"])
        self.assertEqual(entry["permission_mode"], "none")
        self.assertTrue(any(handler["name"] == "changelog_" and handler["file"].endswith("/adapters/nonebot/changelog.py")
                            for handler in entry["handler_sources"]))
        permissions = next(item for item in self.permission_inventory()["commands"] if item["command"] == "更新日志")
        self.assertEqual(permissions["handler_guards"][0]["guard_calls"], [])
        for number, spelling in enumerate(("更新日志", "更新记录"), 900530):
            with self.subTest(spelling=spelling), patch.object(module, "get_commits", return_value=[]):
                self.snapshot.restore()
                result = await self.command("更新日志", text=spelling, scenario="unregistered_player", number=number)
                self.assertIn("无法获取更新日志", "\n".join(result["replies"]))

    async def test_changelog_delivery_exception_remains_a_failed_diagnostic(self):
        from nonebot_plugin_xiuxian_2.features.info.presentation import changelog_command as module
        from nonebot_plugin_xiuxian_2.adapters.nonebot import changelog as adapter

        with patch.object(module, "get_commits", return_value=[{"message": "fixture"}]), patch.object(module, "create_changelog_image", return_value=b"fixture-image"), patch.object(adapter, "handle_pic_send", side_effect=RuntimeError("fixture delivery down")):
            result = await self.command("更新日志", expected="exception")
        log = next(log for log in result["logs"] if "[command] 更新日志" in log["message"])
        self.assertIn("actor=900001", log["message"])
        self.assertIn("fixture delivery down", log["exception"])
        self.assertIn("定位号", "\n".join(result["replies"]))

    async def test_xianshi_rejects_missing_listing_and_success_replays_once(self):
        result = await self.command("仙肆购买", text="仙肆购买 absent")
        self.assertIn("未找到仙肆ID", "\n".join(result["replies"]))
        with sqlite3.connect(self.context.paths.game_db) as conn:
            conn.execute("INSERT INTO xianshi_item(id,user_id,goods_id,name,type,price,quantity) VALUES('probe','900002',20032,'启明石','特殊道具',100,1)")
        result = await self.command("仙肆购买", text="仙肆购买 probe 1", number=900101)
        self.assertIn("成功", "\n".join(result["replies"]))
        after = self.assets()
        await self.command("仙肆购买", text="仙肆购买 probe 1", number=900101)
        self.assertEqual(self.assets(), after)

    async def test_diagnostic_fails_even_when_command_guard_replies(self):
        from nonebot_plugin_xiuxian_2.features.buff.presentation import buff_commands as buff

        self.update_player(exp=0)
        with patch.object(buff.buff_application, "stone_training", side_effect=ValueError("diagnostic injected failure")):
            result = await self.command("灵石修炼", text="灵石修炼 100", expected="exception")
        log = next(log for log in result["logs"] if "[command]" in log["message"])
        self.assertIn("灵石修炼", log["message"])
        self.assertIn("actor=900001", log["message"])
        self.assertIn("subject=actor", log["message"])
        self.assertIn("ValueError", log["exception"])
        self.assertTrue(any("Traceback" in error and "diagnostic injected failure" in error for error in result["errors"]))

    async def test_unhandled_exception_is_logged_with_command_actor_and_stack(self):
        from nonebot_plugin_xiuxian_2.features.sect.presentation import sect_commands as sect

        with patch.object(sect, "paginate_text_blocks", side_effect=ValueError("unhandled fixture failure")):
            result = await self.command("宗门帮助", expected="exception")
        log = next(log for log in result["logs"] if "phase=未捕获异常" in log["message"])
        self.assertIn("宗门帮助", log["message"])
        self.assertIn("actor=900001", log["message"])
        self.assertIn("ValueError", log["exception"])

    async def test_unretrieved_background_failure_fails_the_diagnostic(self):
        from nonebot_plugin_xiuxian_2.features.sect.presentation import sect_commands as sect

        paginate = sect.paginate_text_blocks

        async def fail():
            await asyncio.sleep(0)
            raise ValueError("unretrieved background fixture failure")

        def start_background(*args, **kwargs):
            asyncio.create_task(fail())
            return paginate(*args, **kwargs)

        with patch.object(sect, "paginate_text_blocks", side_effect=start_background):
            result = await self.command("宗门帮助", expected="exception")
        self.assertTrue(any("unretrieved background fixture failure" in error for error in result["errors"]))
        log = next(log for log in result["logs"] if "phase=未捕获后台异常" in log["message"])
        self.assertIn("宗门帮助 actor=900001 subject=actor", log["message"])
        self.assertIn("ValueError", log["exception"])

        async def handled():
            try:
                await asyncio.create_task(fail())
            except ValueError:
                pass

        def start_handled(*args, **kwargs):
            asyncio.create_task(handled())
            return paginate(*args, **kwargs)

        with patch.object(sect, "paginate_text_blocks", side_effect=start_handled):
            await self.command("宗门帮助", number=900101)


if __name__ == "__main__":
    isolate_source()
    install_boundary(_data_dir)
    unittest.main()
