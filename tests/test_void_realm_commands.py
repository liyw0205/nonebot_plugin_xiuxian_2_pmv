import ast
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from nonebot_plugin_xiuxian_2.features.void_realm.application import VoidRealmApplication
from nonebot_plugin_xiuxian_2.features.void_realm.commands import VoidRealmCommands
from nonebot_plugin_xiuxian_2.features.void_realm.content import CONTENT_VERSION, EQUIPMENT, EVENTS, IDENTITIES, ITEMS, SKILLS, V2_EVENTS
from nonebot_plugin_xiuxian_2.features.void_realm.map import equipment_instance
from nonebot_plugin_xiuxian_2.features.void_realm.randomness import RandomStreams
from nonebot_plugin_xiuxian_2.features.void_realm.run import new_run
from nonebot_plugin_xiuxian_2.features.void_realm.descriptions import equipment_description, item_description, skill_description
from nonebot_plugin_xiuxian_2.features.void_realm.jobs import advance_pending
from nonebot_plugin_xiuxian_2.features.void_realm.schemas import Rejection
from nonebot_plugin_xiuxian_2.features.void_realm.names import DisplayNames
from nonebot_plugin_xiuxian_2.features.void_realm.pvp import VoidRealmPvpApplication
from nonebot_plugin_xiuxian_2.features.void_realm.repository import VoidRealmRepository
from nonebot_plugin_xiuxian_2.features.void_realm.replies import REASONS
from nonebot_plugin_xiuxian_2.features.void_realm.migrations import apply_schema
from nonebot_plugin_xiuxian_2.features.void_realm.interaction_migration import apply_interaction_schema
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


class CommandTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="void-commands-")
        self.addCleanup(self.temp.cleanup)
        self.db = Path(self.temp.name) / "game.db"
        with DatabaseUnitOfWork(self.db) as uow:
            apply_schema(uow)
            apply_interaction_schema(uow)
            uow.commit()
        self.repo = VoidRealmRepository(self.db)
        self.now = 1000
        self.pve = VoidRealmApplication(self.repo, clock=lambda: self.now, seed_factory=lambda: "seed")
        self.pvp = VoidRealmPvpApplication(self.repo, clock=lambda: self.now, seed_factory=lambda: "pvp-seed")
        self.commands = VoidRealmCommands(self.pve, self.pvp)
        self.owner = "onebot:bot:10001"
        self.sequence = 0

    def call(self, text, owner=None, operation=None):
        self.sequence += 1
        return self.commands.handle(owner or self.owner, operation or f"message-{self.sequence}", text)

    def assert_rejection(self, reason, text, **kwargs):
        with self.assertRaises(Rejection) as caught:
            self.call(text, **kwargs)
        self.assertEqual(caught.exception.reason, reason)

    def test_new_run_buttons_repeat_and_stale_token_never_overwrite(self):
        menu = self.call("")
        button = f"开始 @new.0.1000.{CONTENT_VERSION}"
        self.assertNotIn("@", menu.buttons[0][1])
        self.call(button, operation="same")
        before = self.repo.active(self.owner)
        repeated = self.call(button, operation="same")
        self.assertIn("未重复执行", repeated.lines[0])
        self.assertEqual(self.repo.active(self.owner), before)
        self.assert_rejection("operation_conflict", "开始 困难", operation="same")
        self.assert_rejection("wrong_run", button)

    def test_typed_actions_replay_after_versions_advance_and_restart(self):
        self.call("开始", operation="start")
        self.call("选线 A", operation="route")
        self.call("进入")
        before = self.repo.active(self.owner)[0].to_dict()
        screen = self.call("选线 A", operation="route")
        self.assertIn("未重复执行", screen.lines[0])
        self.assertEqual(self.repo.active(self.owner)[0].to_dict(), before)
        self.call("重开")
        self.call("重开 确认", operation="restart")
        current_id = self.repo.active(self.owner)[0].id
        self.commands = VoidRealmCommands(VoidRealmApplication(VoidRealmRepository(self.db), clock=lambda: self.now), self.pvp)
        self.call("重开 确认", operation="restart")
        self.assertEqual(self.repo.active(self.owner)[0].id, current_id)

    def test_parameters_boundary_pages_missing_and_expired_no_writes(self):
        self.call("开始")
        run, version = self.repo.active(self.owner)
        before = run.to_dict()
        for text, reason in (("攻击 extra", "parameters_invalid"), ("分叉 火", "action_unavailable_in_current_view"),
                             ("背包 ²", "page_invalid"), ("背包 " + "1" * 5000, "parameters_invalid"),
                             ("目录 技能 0", "page_invalid"), ("选线 Z", "route_choice_invalid"),
                             ("施放 no", "definition_missing"), ("PVP 技能 4 S01 1", "parameters_invalid")):
            self.assert_rejection(reason, text)
        self.assert_rejection("button_expired", f"选线 A @{run.id}.{version}.1.{CONTENT_VERSION}")
        self.assert_rejection("button_token_invalid", "选线 A @broken")
        self.assert_rejection("button_content_version_expired", f"选线 A @{run.id}.{version}.1000.old")
        self.assertEqual(self.repo.active(self.owner)[0].to_dict(), before)

    def test_all_read_views_and_content_descriptions_do_not_change_state(self):
        self.call("开始")
        before = self.repo.active(self.owner)[0].to_dict()
        for text in ("", "帮助", "帮助 战斗", "局面", "状态", "路线", "技能", "背包", "道具", "装备栏", "目录", "目录 身份", "目录 技能", "目录 装备", "目录 道具", "战绩", "榜", "称号", "构筑建议", "PVP", "PVP 编辑", "PVP 编辑 身份", "PVP 编辑 技能", "PVP 编辑 装备", "PVP 编辑 道具", "PVP 编辑 策略", "PVP 编辑 顺序", "PVP 邀请列表", "PVP 战绩", "PVP 榜", "PVP 道友"):
            screen = self.call(text)
            self.assertTrue(screen.lines, text)
            self.assertLessEqual(len(screen.buttons), 6, text)
        for skill in SKILLS.values():
            self.assertTrue(self.call("技能 " + skill.code).lines)
            for stage in skill.stages:
                self.assertTrue(skill_description(stage))
        for item in ITEMS.values():
            self.assertTrue(self.call("道具详情 " + item.id).lines)
            self.assertTrue(item_description(item))
        for equipment in EQUIPMENT.values():
            self.assertTrue(self.call("装备详情 " + equipment.id).lines)
            self.assertTrue(equipment_description(equipment))
        for identity in IDENTITIES.values():
            self.assertTrue(self.call("身份详情 " + identity.id).lines)
        self.assertEqual(self.repo.active(self.owner)[0].to_dict(), before)

    def test_real_pvp_menu_edit_invite_confirm_worker_restart_and_records(self):
        other = "onebot:bot:10002"
        for owner in (self.owner, other):
            self.call("开始", owner)
            self.call("PVP 保存", owner)
            self.call("PVP 装备 1 vr_eq_plain_sword 凡", owner)
            self.call("PVP 道具 1 vr_it_hp_25", owner)
        self.call("PVP 策略 防守")
        self.call("PVP 编辑 装备 1")
        self.call("PVP 编辑 装备 1 vr_eq_plain_sword")
        pve_before = [self.repo.active(o)[0].to_dict() for o in (self.owner, other)]
        self.call("PVP 邀请 10002")
        invite_id = self.pvp.invitations(self.owner)[0]["id"]
        self.call("PVP 应战 " + invite_id, other)
        config = self.call("PVP 邀请列表")
        self.assertTrue(any("朴素剑" in line for line in config.lines))
        self.call("PVP 确认 " + invite_id)
        match_id = self.pvp.match(self.owner)[0]["battle"]["id"]
        for _ in range(20):
            advance_pending(self.pvp)
            self.pvp = VoidRealmPvpApplication(VoidRealmRepository(self.db), clock=lambda: self.now)
            if not self.pvp.pending():
                break
        self.assertFalse(self.pvp.pending())
        self.assertTrue(self.pvp.records(other))
        self.assertEqual(len(self.pvp.leaderboard("onebot:bot:")), 2)
        self.assertIn("一致", self.call("PVP 重放 " + match_id).lines[0])
        self.assertNotIn("owners", self.pvp.spectate("onebot:bot:", match_id))
        self.assertNotIn("rng", self.pvp.spectate("onebot:bot:", match_id)["battle"])
        self.assertNotIn("initial_battle", self.pvp.spectate("onebot:bot:", match_id))
        spectator = "onebot:bot:10003"
        with sqlite3.connect(self.db) as conn:
            before_watch = list(conn.iterdump())
        watch = self.call("PVP 观战 " + match_id, owner=spectator)
        report_command = dict(watch.buttons)["完整战报"].removeprefix("虚空幻境 ")
        report = self.call(report_command, owner=spectator)
        self.assertTrue(report.lines)
        next_page = dict(report.buttons)["下一页"].removeprefix("虚空幻境 ")
        self.assertIn("观战战报", next_page)
        self.assertTrue(self.call(next_page, owner=spectator).lines)
        self.assert_rejection("pvp_match_not_participant", "PVP 战报 " + match_id, owner=spectator)
        self.assert_rejection("page_invalid", "PVP 观战战报 " + match_id + " 0", owner=spectator)
        with sqlite3.connect(self.db) as conn:
            self.assertEqual(list(conn.iterdump()), before_watch)
        self.assert_rejection("pvp_target_namespace_mismatch", "PVP 观战 " + match_id, owner="qq:bot:10001")
        self.assertEqual([self.repo.active(o)[0].to_dict() for o in (self.owner, other)], pve_before)

    def test_optional_name_only_selects_name_no_assets_and_failure_fallback(self):
        player_db = Path(self.temp.name) / "player.db"
        names = DisplayNames(player_db)
        self.assertEqual(names(self.owner, "昵称"), "昵称")
        self.assertFalse(player_db.exists())
        with sqlite3.connect(player_db) as conn:
            conn.execute("CREATE TABLE user_xiuxian(user_id,user_name,level,stone)")
            conn.execute("INSERT INTO user_xiuxian VALUES ('10001','道号',99,99999)")
        self.assertEqual(names(self.owner), "道号")
        with sqlite3.connect(player_db) as conn:
            conn.execute("ALTER TABLE user_xiuxian RENAME TO broken")
            conn.execute("CREATE TABLE user_xiuxian(user_id)")
        with self.assertLogs("nonebot_plugin_xiuxian_2.features.void_realm.names", "WARNING"):
            self.assertEqual(names(self.owner, "缓存名"), "缓存名")

    def test_known_rejections_have_specific_player_text(self):
        root = Path(__file__).resolve().parents[1] / "nonebot_plugin_xiuxian_2/features/void_realm"
        reasons = set()
        for path in root.glob("*.py"):
            tree = ast.parse(path.read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "Rejection" and node.args and isinstance(node.args[0], ast.Constant):
                    reasons.add(node.args[0].value)
        self.assertFalse(reasons - set(REASONS))
        for reason in reasons:
            self.assertNotIn("未知错误", REASONS[reason])
            self.assertNotIn("数据已变化", REASONS[reason])

    def test_title_unlock_and_receipt_tamper_roll_back(self):
        from nonebot_plugin_xiuxian_2.features.void_realm.run import Gain
        self.repo.operate(self.owner, "gain", {}, self.now, lambda active, uow: ([], [Gain("title", "vr_title_three_gates")], {"status": "success"}))
        self.call("称号 三门行者")
        self.assertEqual(self.repo.profile(self.owner), "vr_title_three_gates")
        with sqlite3.connect(self.db) as conn:
            conn.execute("CREATE TRIGGER fail AFTER INSERT ON void_realm_operations WHEN NEW.operation='title' BEGIN UPDATE void_realm_profiles SET display_title='bad'; END")
        self.assert_rejection("title_save_projection_changed", "称号 空", operation="title")
        self.assertEqual(self.repo.profile(self.owner), "vr_title_three_gates")
        self.assertIsNone(self.repo.receipt(self.owner, "title"))

    def save_view_fixture(self, kind, event=None, content_version=None):
        self.call("开始")
        if content_version:
            saved, _ = self.repo.active(self.owner)
            run, _ = new_run(saved.id, self.owner, "seed", content_version=content_version)
            with sqlite3.connect(self.db) as conn:
                conn.execute("UPDATE void_realm_runs SET state_json=? WHERE run_id=?", (json.dumps(run.to_dict()), run.id))
        self.call("选线 A")
        run, version = self.repo.active(self.owner)
        run.map["1"][0]["kind"] = kind
        if event:
            run.map["1"][0]["event"] = event
        with sqlite3.connect(self.db) as conn:
            conn.execute("UPDATE void_realm_runs SET state_json=? WHERE run_id=?", (json.dumps(run.to_dict()), run.id))
        self.call("进入")
        return self.repo.active(self.owner)

    def test_accident_previews_all_options_do_not_mutate_and_confirmation_is_versioned(self):
        self.save_view_fixture("accident", "vr_ev_bridge")
        for event in EVENTS.values():
            if event.kind != "accident":
                continue
            run, _ = self.repo.active(self.owner)
            run.content_version = "vr_3" if event.id not in V2_EVENTS else "vr_2"
            run.map["1"][0]["event"] = event.id
            with sqlite3.connect(self.db) as conn:
                conn.execute("UPDATE void_realm_runs SET state_json=? WHERE run_id=?", (json.dumps(run.to_dict()), run.id))
            before = self.repo.active(self.owner)[0].to_dict()
            for choice in (1, 2):
                screen = self.call(f"事件 {choice}")
                self.assertIn("事故确认", screen.buttons[0][1])
                self.assertFalse(any("@" in target for _, target in screen.buttons))
                self.call("取消确认")
            self.assertEqual(self.repo.active(self.owner)[0].to_dict(), before)
        self.call("取消确认")
        screen = self.call("事件 1")
        confirmation = screen.buttons[0][1].removeprefix("虚空幻境 ")
        self.call("用物 vr_it_energy_25")
        self.assert_rejection("preview_stale", confirmation)

    def test_sealed_gate_selected_instance_and_reward_full_bag_choices(self):
        run, _ = self.save_view_fixture("accident", "vr_ev_sealed_gate")
        run.equipment_bag = [equipment_instance(RandomStreams("gear"), "gear" + str(i), item, "ling") for i, item in enumerate(("vr_eq_plain_sword", "vr_eq_star_spear"))]
        with sqlite3.connect(self.db) as conn:
            conn.execute("UPDATE void_realm_runs SET state_json=? WHERE run_id=?", (json.dumps(run.to_dict()), run.id))
        selection = self.call("事故物品 1")
        preview = self.call(selection.inline[2][1].removeprefix("虚空幻境 "))
        self.assertIn("断星枪", "".join(preview.lines))
        self.call(preview.buttons[0][1].removeprefix("虚空幻境 "))
        self.assertEqual([e["id"] for e in self.repo.active(self.owner)[0].equipment_bag], ["gear0"])
        self.call("重开")
        self.call("重开 确认")
        self.call("选线 C")
        self.call("进入")
        run, _ = self.repo.active(self.owner)
        run.books = [{"id": str(i), "definition": "vr_sk_regrowth"} for i in range(6)]
        with sqlite3.connect(self.db) as conn:
            conn.execute("UPDATE void_realm_runs SET state_json=? WHERE run_id=?", (json.dumps(run.to_dict()), run.id))
        preview = self.call("奖励选择 1")
        self.assertIn("背包已满", "".join(preview.lines))
        self.assertFalse(any(label == "接收" for label, _ in preview.buttons))
        before = self.repo.active(self.owner)[0].coin
        self.call(next(target for label, target in preview.buttons if label == "接收即出售").removeprefix("虚空幻境 "))
        self.assertGreater(self.repo.active(self.owner)[0].coin, before)
        self.assertEqual(len(self.repo.active(self.owner)[0].books), 6)

    def test_typed_expired_invite_keeps_specific_reason(self):
        other = "onebot:bot:10002"
        for owner in (self.owner, other):
            self.call("开始", owner)
            self.call("PVP 保存", owner)
        self.call("PVP 邀请 10002")
        invite = self.pvp.invitations(self.owner)[0]["id"]
        self.now += 901
        self.assert_rejection("pvp_invitation_expired", "PVP 应战 " + invite, owner=other)

    def test_item_detail_supports_full_bag_cleanup_without_spending_battle_turn(self):
        self.call("开始")
        screen = self.call("道具详情 vr_it_hp_25")
        self.assertFalse(any(label == "使用" for label, _ in screen.buttons))
        self.call(next(target for label, target in screen.buttons if label == "丢弃一件").removeprefix("虚空幻境 "))
        self.call("确认丢弃")
        self.assertEqual(self.repo.active(self.owner)[0].actor.items["vr_it_hp_25"], 1)
        self.call("选线 A")
        run, _ = self.repo.active(self.owner)
        run.depth = next(n["depth"] for n in run.map["1"] if n["route"] == "A" and n["kind"] in ("normal", "elite"))
        with sqlite3.connect(self.db) as conn:
            conn.execute("UPDATE void_realm_runs SET state_json=? WHERE run_id=?", (json.dumps(run.to_dict()), run.id))
        self.call("进入")
        before = self.repo.active(self.owner)[0].to_dict()
        screen = self.call("道具详情 vr_it_hp_25")
        self.assertFalse(any(label == "丢弃一件" for label, _ in screen.buttons))
        self.assertEqual(self.repo.active(self.owner)[0].to_dict(), before)


class MatcherTests(unittest.IsolatedAsyncioTestCase):
    async def test_actual_matcher_complete_three_rounds_and_write_failure_recovery(self):
        import nonebot
        nonebot.init()
        from types import SimpleNamespace
        from unittest.mock import AsyncMock, patch
        from nonebot.adapters.onebot.v11 import Adapter, Bot, Message, PrivateMessageEvent
        from nonebot_plugin_xiuxian_2.adapters.nonebot.void_realm import register_void_realm_matchers
        from tests.void_realm_play import choose

        fixture = CommandTests()
        fixture.setUp()
        try:
            fixture.pve.seed_factory = lambda: "normal-8"
            holder = {"context": SimpleNamespace(services={"void_realm": fixture.commands})}
            matcher = register_void_realm_matchers(SimpleNamespace(), holder)[0]
            bot = Bot(Adapter(nonebot.get_driver()), "bot")
            delivery = SimpleNamespace(reply_enhanced=AsyncMock(), reply=AsyncMock())
            sequence = 0

            async def send(raw, ident=None, user=10001):
                nonlocal sequence
                sequence += 1
                event = PrivateMessageEvent.model_validate(dict(time=0, self_id=12345, post_type="message", sub_type="friend", message_type="private", user_id=user, message_id=ident or sequence, raw_message=raw, font=0, sender={"user_id": user, "nickname": "昵称"}, message=Message(raw)))
                with patch("nonebot_plugin_xiuxian_2.infrastructure.messaging.delivery.delivery_service", delivery):
                    await matcher().run(bot, event, {"_prefix": {"command_arg": Message(raw)}})

            with sqlite3.connect(fixture.db) as conn:
                conn.execute("CREATE TRIGGER fail BEFORE INSERT ON void_realm_operations BEGIN SELECT RAISE(ABORT,'blocked'); END")
            await send("开始", 90001)
            self.assertIsNone(fixture.repo.active(fixture.owner))
            self.assertIn("定位", delivery.reply_enhanced.await_args.kwargs["fallback_text"])
            with sqlite3.connect(fixture.db) as conn:
                conn.execute("DROP TRIGGER fail")
            await send("开始", 90001)
            run, _ = fixture.repo.active(fixture.owner)
            # Keep the accepted full-handler clear on its original content pool.
            # New content journeys and counter failures are checked separately.
            from nonebot_plugin_xiuxian_2.features.void_realm.map import make_map
            run.content_version = "vr_1"
            run.map = make_map(RandomStreams("normal-8"), "vr_1")
            with sqlite3.connect(fixture.db) as conn:
                conn.execute("UPDATE void_realm_runs SET state_json=? WHERE run_id=?", (json.dumps(run.to_dict()), run.id))
            run_id = run.id
            used = set()
            for _ in range(1200):
                run, _ = fixture.repo.get_run(fixture.owner, run_id)
                if run.phase == "terminal":
                    break
                action, args = choose(run)
                used.add(action)
                if action == "act":
                    op = args["op"]
                    raw = "施放 " + args["skill"] if op == "skill" else "用物 " + args["item"] if op == "item" else {"attack": "攻击", "guard": "防守", "focus": "凝神", "wait": "等待", "release": "释放", "cancel": "取消蓄力", "retreat": "撤退"}[op]
                elif action == "take":
                    raw = f"奖励 {args['choice']} " + {"receive": "接收", "sell": "出售", "abandon": "放弃"}[args["mode"]]
                elif action == "event":
                    raw = f"事件 {args['choice']}" + (" " + args["equipment"] if "equipment" in args else "")
                elif action in ("route", "branch", "upgrade", "use", "buy", "sell_equipment", "learn", "sell_book"):
                    label, key = {"route": ("选线", "route"), "branch": ("分叉", "side"), "upgrade": ("强化", "skill"), "use": ("用物", "item"), "buy": ("购买", "stock"), "sell_equipment": ("卖装", "equipment"), "learn": ("学习", "book"), "sell_book": ("卖书", "book")}[action]
                    raw = label + " " + args[key]
                elif action == "equip":
                    raw = f"装备 {args['equipment']} {args['slot'] + 1}"
                else:
                    raw = {"enter": "进入", "leave": "离开", "resume_boss": "续战"}[action]
                previous = fixture.repo.get_run(fixture.owner, run_id)[1]
                if action == "take":
                    await send(f"奖励选择 {args['choice']}")
                await send(raw)
                confirmations = {"buy": "确认购买", "upgrade": "确认强化", "learn": "确认学习", "sell_book": "确认卖书", "sell_equipment": "确认卖装"}
                if action in confirmations:
                    await send(confirmations[action])
                elif action == "event" and "equipment" in args:
                    await send("确认升品")
                self.assertGreater(fixture.repo.get_run(fixture.owner, run_id)[1], previous, delivery.reply_enhanced.await_args.kwargs["fallback_text"])
            self.assertEqual(run.summary["result"], "clear")
            self.assertEqual(run.summary["counts"]["resolved"], 30)
            self.assertTrue({"buy", "equip", "event", "upgrade", "take"} <= used)
            await send("战绩")
            self.assertIn("三轮通关", delivery.reply_enhanced.await_args.kwargs["fallback_text"])
            await send("称号 三门行者")
            self.assertEqual(fixture.repo.profile(fixture.owner), "vr_title_three_gates")
            await send("PVP 保存")
            await send("开始", user=10002)
            await send("PVP 保存", user=10002)
            await send("PVP 邀请 10002")
            invite = fixture.pvp.invitations(fixture.owner)[0]["id"]
            await send("PVP 应战 " + invite, user=10002)
            await send("PVP 确认 " + invite)
            match_id = fixture.pvp.match(fixture.owner)[0]["battle"]["id"]
            for _ in range(20):
                advance_pending(fixture.pvp)
                if not fixture.pvp.pending():
                    break
            self.assertFalse(fixture.pvp.pending())
            await send("PVP 战报 " + match_id)
            await send("PVP 重放 " + match_id)
            self.assertIn("一致", delivery.reply_enhanced.await_args.kwargs["fallback_text"])
        finally:
            fixture.doCleanups()

    async def test_actual_matcher_di_parameters_persistence_and_adapter_payloads(self):
        import nonebot
        nonebot.init()
        from types import SimpleNamespace
        from unittest.mock import AsyncMock, patch
        from nonebot.adapters.onebot.v11 import Adapter, Bot, Message, PrivateMessageEvent
        from nonebot_plugin_xiuxian_2.adapters.nonebot.void_realm import register_void_realm_matchers

        fixture = CommandTests()
        fixture.setUp()
        try:
            driver = SimpleNamespace()
            holder = {"context": SimpleNamespace(services={"void_realm": fixture.commands})}
            matchers = register_void_realm_matchers(driver, holder)
            self.assertEqual(register_void_realm_matchers(driver, holder), matchers)
            bot = Bot(Adapter(nonebot.get_driver()), "bot")
            delivery = SimpleNamespace(reply_enhanced=AsyncMock(), reply=AsyncMock())

            async def send(raw, ident, index=0, user=10001):
                event = PrivateMessageEvent.model_validate(dict(time=0, self_id=12345, post_type="message", sub_type="friend", message_type="private", user_id=user, message_id=ident, raw_message=raw, font=0, sender={"user_id": user, "nickname": "昵称"}, message=Message(raw)))
                with patch("nonebot_plugin_xiuxian_2.infrastructure.messaging.delivery.delivery_service", delivery):
                    await matchers[index]().run(bot, event, {"_prefix": {"command_arg": Message(raw)}})

            await send("开始", 1)
            self.assertIsNotNone(fixture.repo.active(fixture.owner))
            current = fixture.repo.active(fixture.owner)[0].to_dict()
            await send("开始", 1)
            self.assertEqual(fixture.repo.active(fixture.owner)[0].to_dict(), current)
            self.assertIn("未重复执行", delivery.reply_enhanced.await_args.kwargs["fallback_text"])
            await send("选线 A", 2)
            run, _ = fixture.repo.active(fixture.owner)
            run.depth = next(n["depth"] for n in run.map["1"] if n["route"] == "A" and n["kind"] in ("normal", "elite"))
            with sqlite3.connect(fixture.db) as conn:
                conn.execute("UPDATE void_realm_runs SET state_json=? WHERE run_id=?", (json.dumps(run.to_dict()), run.id))
            await send("进入", 3)
            self.assertEqual(fixture.repo.active(fixture.owner)[0].phase, "battle")
            await send("攻击 extra", 4)
            self.assertIn(REASONS["parameters_invalid"], delivery.reply_enhanced.await_args.kwargs["fallback_text"])
            await send("开始", 5, user=10002)
            self.assertNotEqual(fixture.repo.active("onebot:bot:10002")[0].id, fixture.repo.active(fixture.owner)[0].id)
            await send("战斗", 6)
            payload = delivery.reply_enhanced.await_args.kwargs
            self.assertIn("mqqapi://aio/inlinecmd", payload["markdown"])
            self.assertTrue(payload["keyboard_rows"])
            actions = [target for row in payload["keyboard_rows"] for _, target in row]
            self.assertEqual(len(actions), len(set(actions)))
            self.assertIn("%E8%99%9A%E7%A9%BA%E5%B9%BB%E5%A2%83%20%E6%94%BB%E5%87%BB&enter=false&reply=false", payload["markdown"])
            await send("技能", 7, index=1)
            self.assertIn("另外最多再学三个", delivery.reply_enhanced.await_args.kwargs["fallback_text"])
        finally:
            fixture.doCleanups()
