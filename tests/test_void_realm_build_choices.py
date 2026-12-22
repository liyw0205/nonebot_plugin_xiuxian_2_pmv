"""Build references and selected event costs through real command/repository paths."""

import json
import sqlite3
import unittest

from tests import test_void_realm_commands as fixtures
from tests.test_void_realm_run import at_node, step
from nonebot_plugin_xiuxian_2.features.void_realm import content as c
from nonebot_plugin_xiuxian_2.features.void_realm.build_guides import GUIDES, SECTIONS
from nonebot_plugin_xiuxian_2.features.void_realm.choices import accident_preview
from nonebot_plugin_xiuxian_2.features.void_realm.descriptions import MECHANICS
from nonebot_plugin_xiuxian_2.features.void_realm.map import make_map, reward_offer
from nonebot_plugin_xiuxian_2.features.void_realm.randomness import RandomStreams
from nonebot_plugin_xiuxian_2.features.void_realm.schemas import Rejection
from nonebot_plugin_xiuxian_2.features.void_realm.pvp import replay_match
from nonebot_plugin_xiuxian_2.features.void_realm.themes import theme_name


class BuildChoicesTests(unittest.TestCase):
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

    def test_twelve_guides_ids_growth_navigation_and_all_queries_are_read_only(self):
        self.f.call("开始")
        before = self.dump()
        self.assertEqual(set(GUIDES), {b.id for b in c.BUILDS})
        for index, build in enumerate(c.BUILDS, 1):
            guide = GUIDES[build.id]
            self.assertEqual({c.SKILL_CODES[s] for s in guide.pvp_order}, {c.IDENTITIES[build.identity].special, *build.extras})
            for alt, replaced, _ in guide.alternatives:
                for key in (alt, replaced):
                    self.assertIn(c.SKILL_CODES.get(key, key), {*c.SKILLS, *c.EQUIPMENT})
            for section in SECTIONS:
                with self.subTest(build=build.id, section=section):
                    screen = self.f.call(f"构筑建议 {index} {section}")
                    self.assertIn(build.name, screen.lines[0])
                    self.assertEqual(len(screen.buttons), 6 if 5 <= index <= 8 else 5)
                    self.assertIn((build.name, f"虚空幻境 构筑建议 {index} {section}"), screen.buttons)
                    self.assertEqual(len(screen.links), 4)
                    self.assertIn("不能替换", " ".join(screen.lines))
                    if section == "成长":
                        self.assertEqual(sum(line.startswith("第") and "阶段" in line for line in screen.lines), 25)
                        self.assertLess(len("\n".join(screen.lines)), 5000)
                    self.assertEqual(self.dump(), before)
        for text in ("构筑建议 0", "构筑建议 13", "构筑建议 1 未知", "构筑建议 1 成长 extra"):
            with self.assertRaises(Rejection):
                self.f.call(text)
            self.assertEqual(self.dump(), before)

    def test_current_books_candidates_missing_and_catalog_not_mistaken_for_inventory(self):
        self.f.call("开始")
        run, _ = self.f.repo.active(self.f.owner)
        run.actor.identity = "vr_id_thorn"
        run.actor.skills = {c.SKILL_CODES[s]: 1 for s in ("S01", "S13", "S09", "S21")}
        run.books = [{"id": "clarity", "definition": c.SKILL_CODES["S20"]}]
        self.save(run)
        text = " ".join(self.f.call("构筑建议 1 取舍").lines)
        self.assertIn("额外3/3", text)
        self.assertIn("已持书，满槽只能卖", text)
        self.assertIn("毒爆：本局缺件", text)
        self.assertIn("不能再学", text)
        self.assertIn("未解锁", " ".join(self.f.call("构筑建议 1 PVP").lines))
        run = step(run, "route", route="A")
        run.map["1"][0]["kind"] = "fortune"
        run = step(run, "enter")
        run.node_state["offer"][0] = {"kind": "book", "definition": c.SKILL_CODES["S16"]}
        self.save(run)
        before = self.dump()
        self.assertIn("毒爆：当前候选，尚未获得", " ".join(self.f.call("构筑建议 1 取舍").lines))
        self.assertEqual(self.dump(), before)

    def test_guide_theme_names_follow_saved_version_or_new_default(self):
        for index, build in enumerate(c.BUILDS, 1):
            text = " ".join(self.f.call(f"构筑建议 {index} 联动").lines)
            self.assertTrue(all(theme_name(t, "vr_3") in text for t in build.themes))
        self.f.save_view_fixture("fortune", content_version="vr_2")
        before = self.dump()
        for index, build in enumerate(c.BUILDS[:5], 1):
            text = " ".join(self.f.call(f"构筑建议 {index} 联动").lines)
            self.assertTrue(all(theme_name(t, "vr_2") in text for t in build.themes))
        for index, build in enumerate(c.BUILDS[5:], 6):
            text = " ".join(self.f.call(f"构筑建议 {index} 联动").lines)
            self.assertIn("新局规划", text)
            self.assertTrue(all(theme_name(t, "vr_4") in text for t in build.themes))
        self.assertEqual(self.dump(), before)

    def test_interrupt_description_is_recipient_not_attacker_and_pvp_priority_explained(self):
        self.assertIn("本人", MECHANICS["interrupt_energy"])
        self.assertIn("受有效", MECHANICS["interrupt_energy"])
        self.f.call("开始")
        text = " ".join(self.f.call("PVP 编辑 顺序").lines)
        self.assertIn("第一个当前能用的技能", text)
        self.assertIn("没有冷却", text)
        self.assertNotIn("CD0", text)
        self.assertIn("50%/25%/65%", text)

    def test_build_choice_at_unselected_branch_is_read_only_and_menu_count_current(self):
        self.f.call("开始")
        run, _ = self.f.repo.active(self.f.owner)
        run = step(run, "route", route="A")
        run.depth = next(n["depth"] for n in run.map["1"] if n["route"] == "A" and n["side"])
        run.phase = "branch"
        self.save(run)
        before = self.dump()
        self.assertIn("装备3/52", " ".join(self.f.call("").lines))
        for index in range(1, 13):
            self.assertTrue(self.f.call(f"构筑建议 {index} 取舍").lines)
        self.assertEqual(self.dump(), before)

    def test_selected_accident_previews_cost_once_replay_and_frozen_reward(self):
        for event, resource in (("vr_ev_mirror_chest", "hp"), ("vr_ev_echo_tide", "energy")):
            with self.subTest(event=event):
                self.f = fixtures.CommandTests()
                self.f.setUp()
                self.addCleanup(self.f.doCleanups)
                run, _ = self.f.save_view_fixture("accident", event)
                before = self.dump()
                preview = self.f.call("事件 1")
                self.assertIn("只扣一次", " ".join(preview.lines))
                self.assertEqual(self.f.repo.active(self.f.owner)[0].to_dict(), run.to_dict())
                before_value = getattr(run.actor, resource)
                self.f.call("事故确认 1", operation="open")
                opened, _ = self.f.repo.active(self.f.owner)
                bp = 1000 if resource == "hp" else 2500
                cost = min(before_value - 1 if resource == "hp" else before_value, max(1, run.actor.stats()["max_" + resource] * bp // 10000))
                self.assertEqual(getattr(opened.actor, resource), before_value - cost)
                self.assertEqual(opened.phase, "reward")
                self.assertEqual(len(opened.node_state["offer"]), 3 if resource == "hp" else 2)
                snapshot = self.dump()
                self.f.call("事故确认 1", operation="open")
                self.assertEqual(self.dump(), snapshot)
                self.f.call("构筑建议 1 取舍")
                self.assertEqual(self.dump(), snapshot)
                self.f.call("奖励选择 1")
                self.f.call("奖励 1 放弃", operation="abandon")
                self.assertEqual(getattr(self.f.repo.active(self.f.owner)[0].actor, resource), before_value - cost)
                self.assertNotEqual(self.dump(), before)

    def test_late_event_projection_failure_rolls_back_cost_offer_rng_and_confirmation(self):
        self.f.save_view_fixture("accident", "vr_ev_echo_tide")
        self.f.call("事件 1")
        before = self.dump()
        with sqlite3.connect(self.f.db) as conn:
            conn.execute("CREATE TRIGGER late AFTER INSERT ON void_realm_operations WHEN NEW.operation='open' BEGIN UPDATE void_realm_runs SET version=version+1; END")
        with self.assertRaises(Rejection) as caught:
            self.f.call("事故确认 1", operation="open")
        self.assertEqual(caught.exception.reason, "run_save_projection_changed")
        with sqlite3.connect(self.f.db) as conn:
            conn.execute("DROP TRIGGER late")
        self.assertEqual(self.dump(), before)
        self.f.call("事故确认 1", operation="open")
        self.assertEqual(self.f.repo.active(self.f.owner)[0].phase, "reward")

    def test_cost_boundaries_full_skills_and_two_nothing_remain_legal(self):
        for event, resource, value in (("vr_ev_mirror_chest", "hp", 1), ("vr_ev_echo_tide", "energy", 0)):
            run = at_node("accident", event)
            setattr(run.actor, resource, value)
            run.actor.skills = {c.SKILL_CODES[s]: 1 for s in ("S01", "S02", "S03", "S04")}
            opened = step(run, "accident", choice=1)
            self.assertEqual(getattr(opened.actor, resource), value)
            self.assertEqual(len({o.get("definition", o.get("instance", {}).get("definition")) for o in opened.node_state["offer"]}), len(opened.node_state["offer"]))
            if event == "vr_ev_echo_tide":
                self.assertIn("只能出售", " ".join(accident_preview(run, 1, 1000, 1).lines))
                sold = step(opened, "take", choice=1, mode="sell")
                self.assertEqual(sold.actor.skills, run.actor.skills)
        for choice in (1, 2):
            run = at_node("accident", "vr_ev_falling_star")
            result = step(run, "accident", choice=choice)
            self.assertEqual(result.actor.hp, run.actor.hp)
            self.assertEqual(result.actor.energy, run.actor.energy)
            self.assertEqual(result.coin, run.coin)
        self.assertEqual([o.op for o in c.EVENTS["vr_ev_tax_shadow"].options], ["lose_coin", "lose_hp"])

    def test_legacy_events_pools_resume_and_unknown_version_rejected(self):
        self.assertEqual(len(c.equipment_ids("vr_1")), 24)
        self.assertEqual(len(c.equipment_ids("vr_2")), 27)
        self.assertEqual(len(c.equipment_ids()), 52)
        for seed in range(40):
            old_map = make_map(RandomStreams(str(seed)), "vr_1")
            self.assertFalse(any(n.get("enemy") == "vr_e_reaver" for row in old_map.values() for n in row))
            offer = reward_offer(RandomStreams(str(seed)), "reward", 1, 2, "normal", "thorn", True, "vr_1")
            self.assertNotIn(offer[1]["instance"]["definition"], c.NEW_EQUIPMENT)
        run = at_node("accident", "vr_ev_echo_tide")
        run.content_version = "vr_1"
        self.assertIn("获得 12", " ".join(accident_preview(run, 1, 1000, 1).lines))
        old = step(run, "accident", choice=1)
        self.assertEqual(old.coin, run.coin + 12)
        self.assertNotEqual(old.phase, "reward")
        run = at_node("accident", "vr_ev_mirror_chest")
        run.content_version = "vr_1"
        old = step(run, "accident", choice=1)
        self.assertEqual(old.actor.hp, run.actor.hp)
        self.assertFalse(any(o["instance"]["definition"] in c.NEW_EQUIPMENT for o in old.node_state["offer"]))
        run.content_version = "unknown"
        with self.assertRaises(Rejection) as caught:
            step(run, "accident", choice=1)
        self.assertEqual(caught.exception.reason, "saved_content_version_unavailable")

    def test_legacy_persisted_pve_event_and_automatic_pvp_resume_with_current_commands(self):
        run, _ = self.f.save_view_fixture("accident", "vr_ev_echo_tide")
        run.content_version = "vr_1"
        self.save(run)
        self.f.call("事件 1")
        self.f.call("事故确认 1")
        self.assertEqual(self.f.repo.active(self.f.owner)[0].coin, run.coin + 12)
        other = "onebot:bot:10002"
        self.f.call("开始", owner=other)
        for owner in (self.f.owner, other):
            self.f.call("PVP 保存", owner=owner)
        self.f.call("PVP 邀请 10002")
        invite = self.f.pvp.invitations(self.f.owner)[0]["id"]
        self.f.call("PVP 应战 " + invite, owner=other)
        self.f.call("PVP 确认 " + invite)
        state, _ = self.f.pvp.match(self.f.owner)
        match_id = state["battle"]["id"]
        state["content_version"] = "vr_1"
        with sqlite3.connect(self.f.db) as conn:
            conn.execute("UPDATE void_realm_matches SET state_json=? WHERE match_id=?", (json.dumps(state), match_id))
        before_pve = [self.f.repo.active(o)[0].to_dict() for o in (self.f.owner, other)]
        for tick in range(11):
            state, version = self.f.pvp.match(self.f.owner, match_id)
            if state["result"]:
                break
            self.f.pvp.execute(self.f.owner, f"tick-{tick}", "tick", {"match": match_id}, version=version)
        state, _ = self.f.pvp.match(self.f.owner, match_id)
        self.assertTrue(state["result"])
        self.assertEqual(state["battle"], replay_match(state).to_dict())
        self.assertEqual([self.f.repo.active(o)[0].to_dict() for o in (self.f.owner, other)], before_pve)
