import json
import sqlite3
import unittest
from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import tests.test_void_realm_commands as fixtures
from nonebot_plugin_xiuxian_2.features.void_realm.battle import Battle, retreat_probability
from nonebot_plugin_xiuxian_2.features.void_realm.commands import VoidRealmCommands, definition
from nonebot_plugin_xiuxian_2.features.void_realm.content import CONTENT_VERSION, EQUIPMENT, IDENTITIES, ITEMS, SKILLS
from nonebot_plugin_xiuxian_2.features.void_realm.map import equipment_instance
from nonebot_plugin_xiuxian_2.features.void_realm.randomness import RandomStreams
from nonebot_plugin_xiuxian_2.features.void_realm.schemas import Rejection
from nonebot_plugin_xiuxian_2.features.void_realm.route_map import project_route_map
from nonebot_plugin_xiuxian_2.features.void_realm.screens import run_screen


class InteractionTests(unittest.TestCase):
    def setUp(self):
        self.f = fixtures.CommandTests()
        self.f.setUp()
        self.addCleanup(self.f.doCleanups)

    def save(self, run):
        with sqlite3.connect(self.f.db) as conn:
            conn.execute("UPDATE void_realm_runs SET state_json=? WHERE run_id=?", (json.dumps(run.to_dict()), run.id))

    def dump(self):
        with sqlite3.connect(self.f.db) as conn:
            return list(conn.iterdump())

    def test_shop_preview_restart_replay_atomic_consume_and_late_failure(self):
        self.f.save_view_fixture("shop")
        before = self.f.repo.active(self.f.owner)
        preview = self.f.call("购买 5")
        self.assertIn("小还生露", " ".join(preview.lines))
        self.assertEqual(self.f.repo.active(self.f.owner), before)
        pending = self.dump()
        with sqlite3.connect(self.f.db) as conn:
            conn.execute("CREATE TRIGGER late AFTER INSERT ON void_realm_operations WHEN NEW.operation='buy-confirm' BEGIN UPDATE void_realm_runs SET version=version+1; END")
        self.f.assert_rejection("run_save_projection_changed", "确认购买", operation="buy-confirm")
        self.assertEqual(self.f.repo.active(self.f.owner), before)
        with sqlite3.connect(self.f.db) as conn:
            conn.execute("DROP TRIGGER late")
        self.assertEqual(self.dump(), pending)
        self.f.commands = VoidRealmCommands(self.f.pve, self.f.pvp)
        self.f.call("确认购买", operation="buy-confirm")
        run, _ = self.f.repo.active(self.f.owner)
        self.assertEqual(run.coin, before[0].coin - 8)
        self.assertEqual(run.actor.items["vr_it_hp_25"], before[0].actor.items["vr_it_hp_25"] + 1)
        completed = self.dump()
        self.f.call("确认购买", operation="buy-confirm")
        self.assertEqual(self.dump(), completed)
        self.f.assert_rejection("preview_required", "确认购买")

    def test_current_object_price_inventory_expiry_scene_and_pending_are_bound(self):
        self.f.save_view_fixture("shop")
        self.f.call("购买 5")
        self.f.assert_rejection("preview_pending", "购买 6")
        with self.assertRaises(Rejection) as caught:
            self.f.commands.handle(self.f.owner, "other-scene", "确认购买", scene="group:elsewhere")
        self.assertEqual(caught.exception.reason, "preview_wrong_scene")
        run, _ = self.f.repo.active(self.f.owner)
        run.node_state["stock"][4]["price"] = 11
        self.save(run)
        before = self.dump()
        self.f.assert_rejection("preview_stale", "确认购买")
        self.assertEqual(self.dump(), before)
        self.f.call("取消确认")
        self.f.call("购买 5")
        self.f.now += 901
        before = self.dump()
        self.f.assert_rejection("preview_expired", "确认购买")
        self.assertEqual(self.dump(), before)
        self.f.call("取消确认")
        self.f.call("购买 5")
        run, _ = self.f.repo.active(self.f.owner)
        run.node_state["stock"][4]["stock"] = 0
        self.save(run)
        self.f.assert_rejection("preview_stale", "确认购买")

    def test_discard_freezes_instance_and_does_not_switch_after_reordering(self):
        self.f.call("开始")
        run, _ = self.f.repo.active(self.f.owner)
        run.equipment_bag = [equipment_instance(RandomStreams("gear"), "gear-" + str(i), key, "ling") for i, key in enumerate(list(EQUIPMENT)[:2])]
        self.save(run)
        self.f.call("丢弃 装备 1")
        run.equipment_bag.reverse()
        self.save(run)
        before = self.dump()
        self.f.assert_rejection("preview_stale", "确认丢弃")
        self.assertEqual(self.dump(), before)
        self.f.call("取消确认")
        self.f.call("丢弃 装备 1")
        self.f.call("确认丢弃")
        self.assertEqual([e["id"] for e in self.f.repo.active(self.f.owner)[0].equipment_bag], ["gear-0"])

    def test_refresh_preview_is_readonly_and_confirms_one_current_shop(self):
        self.f.save_view_fixture("shop")
        before = self.f.repo.active(self.f.owner)
        screen = self.f.call("刷新商店")
        self.assertIn("更换仍有库存", " ".join(screen.lines))
        self.assertEqual(self.f.repo.active(self.f.owner), before)
        other = "onebot:bot:10002"
        self.f.call("开始", owner=other)
        saved = self.dump()
        self.f.assert_rejection("preview_required", "确认刷新商店", owner=other)
        self.assertEqual(self.dump(), saved)
        self.f.call("确认刷新商店", operation="refresh")
        refreshed = self.f.repo.active(self.f.owner)[0]
        self.assertEqual(refreshed.coin, before[0].coin - 8)
        self.assertTrue(refreshed.node_state["refresh_used"])
        saved = self.dump()
        self.f.call("确认刷新商店", operation="refresh")
        self.assertEqual(self.dump(), saved)
        self.f.assert_rejection("shop_refresh_already_used", "刷新商店")

    def test_skill_upgrade_and_free_grade_preview_freeze_cost_and_target(self):
        run, _ = self.f.save_view_fixture("encounter", "vr_ev_anvil")
        skill_id = next(iter(run.actor.skills))
        before = self.f.repo.active(self.f.owner)
        self.f.call("强化 " + SKILLS[skill_id].at(1).name)
        self.assertEqual(self.f.repo.active(self.f.owner), before)
        self.f.call("确认强化")
        run, _ = self.f.repo.active(self.f.owner)
        self.assertEqual(run.actor.skills[skill_id], 2)
        self.assertEqual(run.coin, before[0].coin - 8)
        before = self.f.repo.active(self.f.owner)
        self.f.call("事件 1 1")
        self.assertEqual(self.f.repo.active(self.f.owner), before)
        run.coin += 1
        self.save(run)
        self.f.assert_rejection("preview_stale", "确认升品")
        self.f.call("取消确认")
        self.f.call("事件 1 1")
        self.f.call("确认升品")
        upgraded = self.f.repo.active(self.f.owner)[0]
        self.assertEqual(upgraded.actor.equipment[0]["id"], before[0].actor.equipment[0]["id"])
        self.assertEqual(upgraded.actor.equipment[0]["grade"], "ling")
        self.assertEqual(upgraded.coin, run.coin)
        self.assertTrue(upgraded.node_state["free_used"])

    def test_preview_save_and_cancellation_late_trigger_failures_roll_back(self):
        self.f.save_view_fixture("shop")
        before = self.dump()
        with sqlite3.connect(self.f.db) as conn:
            conn.execute("CREATE TRIGGER corrupt AFTER INSERT ON void_realm_operations WHEN NEW.operation='preview' BEGIN UPDATE void_realm_runs SET version=version+1; END")
        self.f.assert_rejection("preview_stale", "购买 5", operation="preview")
        with sqlite3.connect(self.f.db) as conn:
            conn.execute("DROP TRIGGER corrupt")
        self.assertEqual(self.dump(), before)
        self.f.call("购买 5")
        before = self.dump()
        with sqlite3.connect(self.f.db) as conn:
            conn.execute("CREATE TRIGGER keep BEFORE DELETE ON void_realm_previews BEGIN SELECT RAISE(IGNORE); END")
        self.f.assert_rejection("preview_consume_rejected", "取消确认")
        with sqlite3.connect(self.f.db) as conn:
            conn.execute("DROP TRIGGER keep")
        self.assertEqual(self.dump(), before)
        self.f.call("取消确认")

    def test_pvp_surrender_persistent_preview_participant_scene_tick_expiry_and_replay(self):
        other = "onebot:bot:10002"
        for owner in (self.f.owner, other):
            self.f.call("开始", owner=owner)
            self.f.call("PVP 保存", owner=owner)
        self.f.call("PVP 邀请 10002")
        self.f.call("PVP 应战 1", owner=other)
        self.f.call("PVP 确认 1")
        pve_before = [self.f.repo.active(owner) for owner in (self.f.owner, other)]
        self.f.assert_rejection("preview_required", "PVP 认输 当前 确认")
        state, version = self.f.pvp.match(self.f.owner)
        match_id = state["battle"]["id"]
        self.f.call("PVP 认输 当前")
        self.f.commands = VoidRealmCommands(self.f.pve, self.f.pvp)
        self.f.assert_rejection("preview_required", "PVP 认输 当前 确认", owner=other)
        with self.assertRaises(Rejection) as caught:
            self.f.commands.handle(self.f.owner, "wrong-scene", "PVP 认输 当前 确认", scene="group:elsewhere")
        self.assertEqual(caught.exception.reason, "preview_wrong_scene")
        self.f.pvp.execute(self.f.owner, "tick", "tick", {"match": match_id}, version=version)
        self.f.assert_rejection("preview_stale", "PVP 认输 当前 确认")
        self.f.call("取消确认")
        self.f.call("PVP 认输 当前")
        self.f.now += 901
        self.f.assert_rejection("preview_expired", "PVP 认输 当前 确认")
        self.f.call("取消确认")
        self.f.call("PVP 认输 当前")
        before = self.dump()
        with sqlite3.connect(self.f.db) as conn:
            conn.execute("CREATE TRIGGER keep BEFORE DELETE ON void_realm_previews BEGIN SELECT RAISE(IGNORE); END")
        self.f.assert_rejection("preview_consume_rejected", "PVP 认输 当前 确认", operation="surrender")
        with sqlite3.connect(self.f.db) as conn:
            conn.execute("DROP TRIGGER keep")
        self.assertEqual(self.dump(), before)
        self.f.call("PVP 认输 当前 确认", operation="surrender")
        before = self.dump()
        self.f.call("PVP 认输 当前 确认", operation="surrender")
        self.assertEqual(self.dump(), before)
        self.assertEqual(self.f.pvp.match(self.f.owner, match_id)[0]["end_reason"], "surrender")
        self.assertEqual([self.f.repo.active(owner) for owner in (self.f.owner, other)], pve_before)

    def test_restart_reward_preview_and_legacy_tokens_preserve_semantics(self):
        self.f.call("开始", operation="start")
        self.f.assert_rejection("preview_required", "重开 确认")
        self.f.call("重开")
        screen = self.f.call("重开 确认", operation="restart")
        self.assertTrue(screen.auto_map)
        self.assertFalse(self.f.call("重开 确认", operation="restart").auto_map)
        self.f.call("选线 C")
        self.f.call("进入")
        self.f.call("奖励选择 1")
        self.f.assert_rejection("preview_object_mismatch", "奖励 2 放弃")
        self.f.call("奖励 1 出售")
        self.f.call("取消确认")
        run, version = self.f.repo.active(self.f.owner)
        self.f.call(f"重开 确认 @{run.id}.{version}.1000.{CONTENT_VERSION}")
        self.f.assert_rejection("wrong_run", f"选线 A @{run.id}.{version}.1000.{CONTENT_VERSION}")

    def test_legacy_preview_tokens_are_checked_and_non_grade_event_keeps_its_meaning(self):
        run, version = self.f.save_view_fixture("encounter", "vr_ev_anvil")
        before = self.dump()
        self.f.assert_rejection("stale_state", f"重开 @{run.id}.{version - 1}.1000.{CONTENT_VERSION}")
        self.f.assert_rejection("button_expired", f"重开 @{run.id}.{version}.1.{CONTENT_VERSION}")
        self.assertEqual(self.dump(), before)
        self.f.call("事件 2 1")
        run, _ = self.f.repo.active(self.f.owner)
        self.assertEqual(run.phase, "reward")
        self.assertEqual({r["kind"] for r in run.node_state["offer"]}, {"item"})

    def battle_fixture(self):
        self.f.call("开始")
        self.f.call("选线 A")
        run, _ = self.f.repo.active(self.f.owner)
        run.depth = next(n["depth"] for n in run.map["1"] if n["route"] == "A" and n["kind"] in ("normal", "elite"))
        self.save(run)
        self.f.call("进入")
        run, _ = self.f.repo.active(self.f.owner)
        for actor in run.battle.actors:
            actor.base["max_hp"] = 10000
            actor.hp = 9000
            actor.base["attack"] = 1
            actor.base["max_energy"] = 100
            actor.energy = 40
        run.actor.skills = {"vr_sk_thorn": 1, "vr_sk_star_charge": 1}
        self.save(run)
        return run

    def test_real_command_rounds_attack_skill_medicine_guard_focus_and_queries(self):
        self.battle_fixture()
        for turn, action in enumerate(("攻击", "施放 棘毒刺", "用物 小还生露", "防守", "凝神"), 1):
            run, _ = self.f.repo.active(self.f.owner)
            self.assertEqual(run.battle.turn, turn)
            before = self.dump()
            for query in ("局面", "道具", "技能", "技能 S01", "路线", "路线图"):
                screen = self.f.call(query)
                if query == "局面":
                    self.assertIn(str(retreat_probability(turn) // 100) + "%", " ".join(screen.lines))
            self.assertEqual(self.dump(), before)
            self.f.assert_rejection("parameters_invalid", "攻击 extra")
            self.f.assert_rejection("definition_missing", "施放 不存在")
            screen = self.f.call(action, operation="turn-" + str(turn))
            self.assertIn("查看路线图", dict(screen.buttons))
            after = self.dump()
            self.f.call(action, operation="turn-" + str(turn))
            self.assertEqual(self.dump(), after)
        run, _ = self.f.repo.active(self.f.owner)
        self.assertEqual(run.battle.turn, 6)
        self.assertIn("100%", " ".join(self.f.call("局面").lines))

    def test_actual_retreat_random_thresholds_and_failure_complete_round(self):
        self.battle_fixture()
        original = RandomStreams.below
        for turn, probability in enumerate((1000, 3000, 5000, 7000, 9000, 10000), 1):
            run, _ = self.f.repo.active(self.f.owner)
            run.battle.turn = turn
            run.battle.start_turn()
            self.save(run)
            draws = []
            def below(rng, key, limit):
                if key.endswith("/retreat"):
                    draws.append(limit)
                    return probability if probability < 10000 else 9999
                return original(rng, key, limit)
            with patch.object(RandomStreams, "below", below):
                self.f.call("撤退")
            current, _ = self.f.repo.active(self.f.owner)
            self.assertEqual(draws, [10000])
            if probability < 10000:
                row = next(r for r in current.battle.trace if r["event"] == "retreat" and r["turn"] == turn)
                self.assertEqual((row["probability"], row["success"]), (probability, False))
                self.assertEqual(current.battle.turn, turn + 1)
            else:
                self.assertEqual(current.history[-1]["outcome"], "skipped")
            if probability < 10000:
                self.save(run)
                def below_success(rng, key, limit):
                    return probability - 1 if key.endswith("/retreat") else original(rng, key, limit)
                with patch.object(RandomStreams, "below", below_success):
                    self.f.call("撤退")
                self.assertEqual(self.f.repo.active(self.f.owner)[0].history[-1]["outcome"], "skipped")
                self.save(run)

    def test_charge_control_invalid_action_and_skill_stage_name_compatibility(self):
        self.battle_fixture()
        self.f.call("施放 S06")
        run, _ = self.f.repo.active(self.f.owner)
        self.assertEqual(run.battle.turn, 2)
        self.assertTrue(run.actor.charge)
        self.assertNotIn("撤退", " ".join(target for _, target in run_screen(run, 1, 1000).buttons))
        self.f.assert_rejection("charge_release_required", "撤退")
        self.f.call("取消蓄力")
        run, _ = self.f.repo.active(self.f.owner)
        self.assertEqual(run.battle.turn, 3)
        run.actor.statuses["control"] = {"kind": "stun", "source": "enemy", "negative": True, "defense": 0, "ice_break_damage": 0}
        self.save(run)
        before = self.dump()
        self.f.assert_rejection("actor_controlled", "攻击")
        self.assertEqual(self.dump(), before)
        self.f.call("等待")
        self.assertEqual(self.f.repo.active(self.f.owner)[0].battle.turn, 4)
        for skill in SKILLS.values():
            for stage in skill.stages:
                self.assertEqual(definition(stage.name, SKILLS), skill.id)
            self.assertEqual(definition(skill.code.lower(), SKILLS), skill.id)

    def test_all_pages_use_natural_unique_actions_and_inline_combat_effects(self):
        self.battle_fixture()
        for text in ("局面", "道具", "技能", "帮助", "帮助 PVP", "背包", "目录 技能", "PVP", "PVP 编辑", "PVP 编辑 顺序"):
            screen = self.f.call(text)
            targets = [target for _, target in list(screen.inline.values()) + screen.buttons + screen.links]
            self.assertEqual(len(targets), len(set(targets)), text)
            self.assertFalse(any("@" in target for target in targets))
            self.assertFalse(any("vr_" in line or "HP " in line or "实例ID" in line for line in screen.lines))
        screen = self.f.call("局面")
        self.assertIn("攻击", [label for label, _ in screen.inline.values()])
        self.assertIn("棘毒刺", [label for label, _ in screen.inline.values()])
        self.assertIn("攻击倍率70%", " ".join(screen.lines))

    def test_pvp_order_two_transforms_with_same_result_have_one_action(self):
        self.f.call("开始")
        self.f.call("PVP 保存")
        self.f.call("PVP 道具 1 小还生露")
        self.f.call("PVP 道具 2 小凝神露")
        screen = self.f.call("PVP 编辑 顺序")
        targets = [target for _, target in screen.buttons]
        self.assertEqual(len(targets), len(set(targets)))
        reorder = [target for target in targets if "道具顺序" in target]
        self.assertEqual(len(reorder), 1)
        self.assertFalse(any("技能顺序" in target for target in targets))
        before = self.f.pvp.build(self.f.owner)[0]["item_order"]
        self.f.call(reorder[0].removeprefix("虚空幻境 "))
        self.assertEqual(self.f.pvp.build(self.f.owner)[0]["item_order"], list(reversed(before)))
