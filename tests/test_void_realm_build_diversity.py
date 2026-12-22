"""Formed build fixtures prove triggers and fallbacks, not random drop guarantees."""

import json
import sqlite3
import unittest
from dataclasses import replace
from unittest.mock import patch

from tests import test_void_realm_commands as commands_fixture
from tests.test_void_realm_rules import battle_fixture, dummy, equip
from tests.test_void_realm_run import at_node, step
from nonebot_plugin_xiuxian_2.features.void_realm import content as c
from nonebot_plugin_xiuxian_2.features.void_realm.application import VoidRealmApplication
from nonebot_plugin_xiuxian_2.features.void_realm.battle import Battle, advance, new_battle, use_noncombat_item
from nonebot_plugin_xiuxian_2.features.void_realm.build_guides import GUIDES, validate_guides
from nonebot_plugin_xiuxian_2.features.void_realm.commands import VoidRealmCommands
from nonebot_plugin_xiuxian_2.features.void_realm.map import reward_offer
from nonebot_plugin_xiuxian_2.features.void_realm.pvp import VoidRealmPvpApplication, build_actor, validate_build, replay_match
from nonebot_plugin_xiuxian_2.features.void_realm.randomness import RandomStreams
from nonebot_plugin_xiuxian_2.features.void_realm.repository import VoidRealmRepository
from nonebot_plugin_xiuxian_2.features.void_realm.run import Gain
from nonebot_plugin_xiuxian_2.features.void_realm.schemas import Rejection
from nonebot_plugin_xiuxian_2.features.void_realm.screens import token, trace_lines
from nonebot_plugin_xiuxian_2.features.void_realm.strategy import automatic_action


def config(template, level=5):
    guide = GUIDES[template.id]
    return {"identity": template.identity, "special_level": level,
            "extras": [{"skill": s, "level": level} for s in template.extras],
            "equipment": [{"definition": e, "grade": "fan"} for e in template.equipment],
            "items": ["vr_it_" + i for i in guide.items],
            "skill_order": [c.SKILL_CODES[s] for s in guide.pvp_order],
            "item_order": ["vr_it_" + i for i in guide.items], "strategy": "balanced"}


def catalog_for(build):
    return [{"kind": kind, "definition": key, "rank": rank} for kind, key, rank in (
        ("identity", build["identity"], 1),
        ("skill", c.IDENTITIES[build["identity"]].special, build["special_level"]),
        *(("skill", s["skill"], s["level"]) for s in build["extras"]),
        *(("equipment", e["definition"], c.GRADES.index(e["grade"]) + 1) for e in build["equipment"] if e),
        *(("item", i, 1) for i in build["items"]))]


def formed_battle(template, variant=None):
    build = config(template)
    if variant:
        alt, replaced, _ = variant
        alt, replaced = c.SKILL_CODES.get(alt, alt), c.SKILL_CODES.get(replaced, replaced)
        if replaced in c.SKILLS:
            for extra in build["extras"]:
                if extra["skill"] == replaced:
                    extra["skill"] = alt
            build["skill_order"] = [alt if s == replaced else s for s in build["skill_order"]]
        else:
            for entry in build["equipment"]:
                if entry["definition"] == replaced:
                    entry["definition"] = alt
    validate_build(build, catalog_for(build))
    actor = build_actor(build, "player", "fixture")
    actor.base["speed"] = 100
    actor.base["crit_bp"] = 0
    battle = new_battle("formed", actor, dummy(hp=10000, attack=9), RandomStreams("formed"),
                        enemy_definition="vr_m_rat")
    return battle, build


def act(battle, code):
    action = {"op": "release"} if code == "release" else {"op": "skill", "skill": c.SKILL_CODES[code]}
    for _ in range(5):
        try:
            battle.validate_action(battle.actors[0], action)
            break
        except Rejection as exc:
            if exc.reason not in ("insufficient_energy", "skill_cooling_down"):
                raise
            battle = advance(battle, {"op": "focus"})
    before = battle.to_dict()
    result = advance(battle, action)
    assert battle.to_dict() == before
    return Battle.from_dict(json.loads(json.dumps(result.to_dict())))


class BuildDiversityTests(unittest.TestCase):
    def test_reference_slot_and_tactical_cap_validators_reject_bad_content(self):
        original = c.BUILDS[-1]
        invalid = (
            replace(original, extras=(original.extras[0],) * 3),
            replace(original, equipment=(original.equipment[1], *original.equipment[1:])),
            replace(original, equipment=(*original.equipment[:4], original.equipment[2])),
        )
        for entry in invalid:
            with patch.object(c, "BUILDS", (*c.BUILDS[:-1], entry)):
                with self.assertRaises(ValueError):
                    c.validate_content()
        item = c.ITEMS["vr_it_shield_sunder"]
        for amount in (-1, 0, 13):
            with patch.object(c, "ITEMS", dict(c.ITEMS, vr_it_shield_sunder=replace(item, params={"remove_shield": amount}))):
                with self.assertRaises(ValueError):
                    c.validate_content()
        guide = GUIDES[original.id]
        for invalid_guide in (replace(guide, items=("hp_35",) * 3),
                              replace(guide, pvp_order=("S07",) * 4),
                              replace(guide, core_skills=("S50",))):
            with patch.dict(GUIDES, {original.id: invalid_guide}):
                with self.assertRaises(ValueError):
                    validate_guides()
        validate_guides()
        c.validate_content()

    def test_all_templates_legal_and_core_chains_execute_after_roundtrip(self):
        validate_guides()
        plans = (
            (("S01", "S13", "S16"), "vr_eq_corrosion_needle"),
            (("S02", "S15", "S14"), "vr_eq_ash_coat"),
            (("S25", "S09", "S26"), "vr_eq_echo_blade"),
            (("S17", "S06", "release"), "vr_eq_charge_robe"),
            (("S31", "S22", "S21"), "vr_eq_ember_ring"),
            (("S03", "S35"), "vr_eq_stun_chime"),
            (("S42", "S38"), "vr_eq_thunder_pike"),
            (("S50", "S38"), "vr_eq_hunt_token"),
            (("S05", "S39"), "vr_eq_shield_flow"),
            (("S46", "S01", "S33"), "vr_eq_purge_bell"),
            (("S32", "S33", "S34"), "vr_eq_cinder_spore"),
            (("S08", "S07"), None),
        )
        for template, (codes, trigger) in zip(c.BUILDS, plans, strict=True):
            with self.subTest(build=template.id):
                battle, _ = formed_battle(template)
                actor, target = battle.actors
                if template.id == "vr_build_counter":
                    target.charge = {"source": "enemy", "params": {"coefficient": 20000}}
                    battle.enemy_action = {"op": "release"}
                if template.id == "vr_build_cleanse":
                    actor.hp -= 15
                    actor.dots["poison"] = [{"source": target.id, "ticks": 4}]
                    actor.dots["fire"] = [{"source": target.id, "ticks": 4}]
                if template.id == "vr_build_reflect":
                    target.base["attack"] = 20
                if template.id == "vr_build_execute":
                    target.hp = 2500
                for code in codes:
                    battle = act(battle, code)
                self.assertGreater(battle.turns_committed, 1)
                self.assertLess(battle.actors[1].hp, target.hp)
                if trigger:
                    self.assertGreater(battle.actors[0].battle_counts.get("equipment/" + trigger, 0), 0)
                if template.id == "vr_build_freeze":
                    self.assertTrue(any(e["event"] == "controlled" and e["kind"] == "ice" for e in battle.trace))
                if template.id == "vr_build_counter":
                    self.assertTrue(any(e["event"] == "charge_interrupted" for e in battle.trace))
                if template.id == "vr_build_hunt":
                    self.assertNotIn("mark", battle.actors[1].statuses)
                print("FORMED_BUILD " + json.dumps({"id": template.id, "actions": codes,
                      "turns": battle.turns_committed, "trigger": trigger}, sort_keys=True))

    def test_all_missing_piece_alternatives_remain_legal_and_playable(self):
        for template in c.BUILDS:
            for variant in GUIDES[template.id].alternatives:
                with self.subTest(build=template.id, alternative=variant[0]):
                    battle, build = formed_battle(template, variant)
                    for _ in range(6):
                        selected = automatic_action(battle, 0, build["skill_order"], [])
                        battle = advance(battle, selected)
                        battle = Battle.from_dict(battle.to_dict())
                    self.assertEqual(battle.turns_committed, 6)
                    self.assertGreater(battle.actors[0].hp, 0)
                    self.assertLessEqual(len(battle.actors[0].skills), 4)

    def test_low_hp_execute_multiplier_is_not_an_instant_kill(self):
        damage = []
        for hp in (3000, 3001):
            battle, _ = formed_battle(c.BUILDS[-1])
            battle.actors[1].hp = hp
            result = act(battle, "S07")
            damage.append(hp - result.actors[1].hp)
            self.assertGreater(result.actors[1].hp, 0)
        self.assertGreater(damage[0], damage[1])

    def test_new_pool_reachable_old_pools_exclude_it_and_freeze_rng(self):
        self.assertEqual([len(c.item_ids(v)) for v in c.SUPPORTED_CONTENT_VERSIONS], [18, 18, 18, 20])
        self.assertEqual([len(c.equipment_ids(v)) for v in c.SUPPORTED_CONTENT_VERSIONS], [24, 27, 51, 52])
        seen_items, seen_equipment = set(), set()
        for seed in range(500):
            for version in ("vr_3", "vr_4"):
                rng = RandomStreams(str(seed))
                offer = reward_offer(rng, "diversity", 1, 2, "normal", "bastion", True, version)
                self.assertEqual(offer, reward_offer(RandomStreams(str(seed)), "diversity", 1, 2, "normal", "bastion", True, version))
                self.assertIn(offer[1]["instance"]["definition"], c.equipment_ids(version))
                if offer[2]["kind"] == "item":
                    self.assertIn(offer[2]["definition"], c.item_ids(version))
                    if version == "vr_4":
                        seen_items.add(offer[2]["definition"])
                if version == "vr_4":
                    seen_equipment.add(offer[1]["instance"]["definition"])
        self.assertTrue({"vr_it_disrupt", "vr_it_shield_sunder"} <= seen_items)
        self.assertIn("vr_eq_shield_flow", seen_equipment)
        for version in c.SUPPORTED_CONTENT_VERSIONS:
            shop = at_node("shop")
            shop.content_version = version
            shop.phase = "node"
            shop.nodes.clear()
            opened = step(shop, "enter")
            self.assertEqual(len(opened.node_state["stock"]), 12)
            self.assertTrue(all(row["reward"]["definition"] in c.item_ids(version)
                                for row in opened.node_state["stock"] if row["reward"]["kind"] == "item"))


class TacticalItemTests(unittest.TestCase):
    def prepared(self, item="disrupt", first=True, mode="pve"):
        battle = battle_fixture("S39")
        battle.mode = mode
        battle.order = [0, 1] if first else [1, 0]
        actor, target = battle.actors
        actor.items = {"vr_it_" + item: 2}
        if item == "disrupt":
            target.charge = {"source": "enemy", "params": {"coefficient": 20000}}
            battle.enemy_action = {"op": "release"}
        else:
            battle.shield(target, 18, "fixture")
        return battle

    def test_disrupt_consumes_one_action_and_triggers_only_successful_interrupt(self):
        bare = self.prepared()
        bare_result = advance(bare, {"op": "item", "item": "vr_it_disrupt"})
        self.assertEqual(bare_result.actors[1].hp, bare.actors[1].hp)
        battle = self.prepared()
        equip(battle.actors[0], "thunder_pike")
        equip(battle.actors[0], "thunder_seed", 2)
        before = battle.to_dict()
        result = advance(battle, {"op": "item", "item": "vr_it_disrupt"})
        self.assertEqual(battle.to_dict(), before)
        actor, target = result.actors
        self.assertEqual(actor.items["vr_it_disrupt"], 1)
        self.assertIsNone(target.charge)
        self.assertFalse(any(e["event"] == "skill" for e in result.trace))
        self.assertTrue(any(e["event"] == "charge_interrupted" for e in result.trace))
        self.assertEqual(actor.battle_counts["equipment/vr_eq_thunder_pike"], 1)
        self.assertEqual(actor.battle_counts["equipment/vr_eq_thunder_seed"], 1)
        self.assertTrue(all(e["kind"] in ("chase", "fire") for e in result.trace
                            if e["event"] == "damage" and e["actor"] == actor.id))

    def test_late_window_keeps_item_specific_reason_and_pvp_falls_back(self):
        for mode in ("pve", "pvp"):
            battle = self.prepared(first=False, mode=mode)
            result = advance(battle, {"op": "item", "item": "vr_it_disrupt"}, {"op": "release"})
            self.assertEqual(result.actors[0].items["vr_it_disrupt"], 2)
            self.assertTrue(any(e.get("reason") == "consumable_target_not_charging" and e.get("subject") == "enemy" for e in result.trace))
            damage = [e for e in result.trace if e["event"] == "damage" and e["actor"] == "player"]
            self.assertEqual(bool(damage), mode == "pvp")

    def test_invalid_target_and_noncombat_are_rejected_without_mutation(self):
        for suffix, reason in (("disrupt", "consumable_target_not_charging"),
                               ("shield_sunder", "consumable_target_has_no_shield")):
            battle = battle_fixture()
            actor = battle.actors[0]
            item = "vr_it_" + suffix
            actor.items[item] = 1
            before = battle.to_dict()
            with self.assertRaises(Rejection) as caught:
                advance(battle, {"op": "item", "item": item})
            self.assertEqual((caught.exception.reason, caught.exception.subject), (reason, "enemy"))
            for saved in (None, battle):
                with self.assertRaises(Rejection) as caught:
                    use_noncombat_item(actor, item, saved)
                self.assertEqual(caught.exception.reason, "consumable_battle_only")
            self.assertEqual(battle.to_dict(), before)

    def test_shield_sunder_no_hp_reaction_mark_or_mirror_hit_and_cap(self):
        for shield in (1, 12, 18):
            battle = self.prepared("shield_sunder", mode="pvp")
            actor, target = battle.actors
            target.shields.clear()
            battle.shield(target, shield, "fixture")
            battle.buff(target, "mirror_shield", {"mirror_poison": 2, "mirror_fire": 2}, 3)
            battle.buff(target, c.SKILL_CODES["S22"], {"coefficient": 10000}, 3)
            target.statuses["mark"] = {"source": actor.id, "expires": 9, "negative": True, "chase": 3}
            result = advance(battle, {"op": "item", "item": "vr_it_shield_sunder"}, {"op": "focus"})
            self.assertEqual(result.actors[1].shield_total(), max(0, shield - 12))
            self.assertEqual(result.actors[1].hp, target.hp)
            self.assertEqual(result.actors[0].hp, actor.hp)
            self.assertIn("mark", result.actors[1].statuses)
            self.assertIn("mirror_shield", result.actors[1].statuses)
            self.assertFalse(result.actors[0].dots["poison"])
            self.assertEqual(result.actors[0].items["vr_it_shield_sunder"], 1)

    def test_automatic_policy_respects_window_threshold_and_emergency_order(self):
        battle = self.prepared()
        self.assertEqual(automatic_action(battle, 0), {"op": "item", "item": "vr_it_disrupt"})
        battle.order = [1, 0]
        self.assertNotEqual(automatic_action(battle, 0).get("item"), "vr_it_disrupt")
        battle = self.prepared("shield_sunder")
        battle.actors[1].shields[0]["amount"] = 5
        self.assertNotEqual(automatic_action(battle, 0).get("item"), "vr_it_shield_sunder")
        battle.actors[1].shields[0]["amount"] = 6
        self.assertEqual(automatic_action(battle, 0)["item"], "vr_it_shield_sunder")
        battle.actors[0].hp = 1
        battle.actors[0].items["vr_it_hp_25"] = 1
        self.assertEqual(automatic_action(battle, 0)["item"], "vr_it_hp_25")
        battle.actors[0].hp = battle.actors[0].stats()["max_hp"]
        battle.actors[0].dots["poison"] = [{"source": "enemy", "ticks": 3}]
        battle.actors[0].items["vr_it_antidote"] = 1
        self.assertEqual(automatic_action(battle, 0)["item"], "vr_it_antidote")

    def test_shield_flow_all_grades_real_consumption_empty_miss_and_shared_cap(self):
        for grade in c.GRADES:
            for shield in (0, 1, 12):
                for miss in (False, True):
                    with self.subTest(grade=grade, shield=shield, miss=miss):
                        battle = battle_fixture("S39", 5)
                        actor, target = battle.actors
                        equip(actor, "shield_flow", 2, grade)
                        actor.energy = 2
                        battle.shield(actor, shield, "fixture")
                        if miss:
                            battle.buff(actor, "mirage", {"source": target.id}, 3, True)
                        with patch.object(RandomStreams, "below", return_value=0 if miss else 9999):
                            battle.execute(actor, {"op": "skill", "skill": c.SKILL_CODES["S39"]})
                        self.assertEqual(actor.energy, int(shield > 0))
                        self.assertEqual(actor.shield_total(), 0)
                        self.assertLessEqual(actor.budget.get("energy", 0), 1)
                        if shield:
                            battle.gear(actor, target, {"shield_consumed": True})
                            self.assertEqual(actor.energy, 1)
                            self.assertLessEqual(actor.budget["energy"], 1)
        battle = battle_fixture("S39")
        actor, target = battle.actors
        equip(actor, "shield_flow", 2)
        actor.energy = 0
        battle.shield(actor, 8, "fixture", True)
        battle.spend_shield(actor, 8)
        battle.gear(actor, target, {"shield_broken": True})
        self.assertEqual(actor.energy, 0)
        actor.budget["energy"] = 1
        battle.gear(actor, target, {"shield_consumed": True})
        self.assertEqual(actor.energy, 0)

    def test_shield_flow_all_five_skill_stages_real_turns_and_no_expiry_rebate(self):
        for level in range(1, 6):
            battle = battle_fixture("S39", level)
            actor = battle.actors[0]
            equip(actor, "shield_flow", 2)
            battle.shield(actor, 18, "fixture")
            result = advance(battle, {"op": "skill", "skill": c.SKILL_CODES["S39"]})
            self.assertEqual(result.actors[0].battle_counts["equipment/vr_eq_shield_flow"], 1)
            self.assertEqual(sum(row["amount"] for row in result.trace if row["event"] == "energy" and row.get("automatic")), 1)
        battle = battle_fixture("S39")
        actor = battle.actors[0]
        equip(actor, "shield_flow", 2)
        actor.energy = 0
        battle.shield(actor, 12, "fixture")
        for _ in range(3):
            battle.end_turn()
        self.assertEqual(actor.shield_total(), 0)
        self.assertNotIn("equipment/vr_eq_shield_flow", actor.battle_counts)


class DiversityPersistenceTests(unittest.TestCase):
    def setUp(self):
        self.f = commands_fixture.CommandTests()
        self.f.setUp()
        self.addCleanup(self.f.doCleanups)

    def dump(self):
        with sqlite3.connect(self.f.db) as conn:
            return list(conn.iterdump())

    def save(self, run):
        with sqlite3.connect(self.f.db) as conn:
            conn.execute("UPDATE void_realm_runs SET state_json=? WHERE run_id=?", (json.dumps(run.to_dict()), run.id))

    def test_item_command_late_projection_rolls_back_and_retry_replay_restart(self):
        run, _ = self.f.save_view_fixture("normal", content_version="vr_2")
        run.content_version = "vr_4"
        identity = run.actor.identity
        run.battle = TacticalItemTests().prepared("shield_sunder")
        run.actor.identity = identity
        self.save(run)
        before = self.dump()
        for text in ("道具", "道具详情 裂盾砂", "构筑建议 12 联动"):
            self.assertTrue(self.f.call(text).lines)
            self.assertEqual(self.dump(), before)
        with sqlite3.connect(self.f.db) as conn:
            conn.execute("CREATE TRIGGER late AFTER INSERT ON void_realm_operations WHEN NEW.operation='sunder' BEGIN UPDATE void_realm_runs SET version=version+1; END")
        with self.assertRaises(Rejection) as caught:
            self.f.call("用物 裂盾砂", operation="sunder")
        self.assertEqual(caught.exception.reason, "run_save_projection_changed")
        with sqlite3.connect(self.f.db) as conn:
            conn.execute("DROP TRIGGER late")
        self.assertEqual(self.dump(), before)
        self.f.call("用物 裂盾砂", operation="sunder")
        committed = self.dump()
        self.assertEqual(self.f.repo.active(self.f.owner)[0].actor.items["vr_it_shield_sunder"], 1)
        self.f.commands = VoidRealmCommands(VoidRealmApplication(VoidRealmRepository(self.f.db), clock=lambda: 1000), self.f.pvp)
        self.f.call("用物 裂盾砂", operation="sunder")
        self.assertEqual(self.dump(), committed)

    def test_command_tactical_refusals_preserve_reason_subject_and_whole_database(self):
        run, _ = self.f.save_view_fixture("fortune", content_version="vr_3")
        for phase in ("reward", "battle", "boss_regroup"):
            if phase != "reward":
                identity = run.actor.identity
                run.battle = battle_fixture()
                run.actor.identity = identity
                if phase == "boss_regroup":
                    run.battle.phase = "end_turn_pending"
                    run.battle.tier = "stage_boss"
            run.phase = phase
            run.actor.items.update(vr_it_disrupt=1, vr_it_shield_sunder=1)
            self.save(run)
            before = self.dump()
            for suffix, target_reason in (("disrupt", "consumable_target_not_charging"),
                                          ("shield_sunder", "consumable_target_has_no_shield")):
                with self.assertRaises(Rejection) as caught:
                    self.f.call("用物 " + c.ITEMS["vr_it_" + suffix].name)
                reason = target_reason if phase == "battle" else "consumable_battle_only"
                subject = "enemy" if phase == "battle" else "vr_it_" + suffix
                self.assertEqual((caught.exception.reason, caught.exception.subject), (reason, subject))
                self.assertEqual(self.dump(), before)

    def test_saved_vr3_reward_token_works_under_vr4_and_replays_without_reroll(self):
        run, counter = self.f.save_view_fixture("fortune", content_version="vr_3")
        frozen = json.loads(json.dumps(run.node_state["offer"]))
        mark = token(run.id, counter, 1000, "vr_3")
        self.f.call("奖励 1 放弃 " + mark, operation="legacy-reward")
        self.assertEqual(self.f.repo.active(self.f.owner)[0].content_version, "vr_3")
        committed = self.dump()
        self.f.call("奖励 1 放弃 " + mark, operation="legacy-reward")
        self.assertEqual(self.dump(), committed)
        self.assertEqual(run.node_state["offer"], frozen)

    def test_tactical_result_text_distinguishes_sunder_and_automatic_fallback(self):
        battle = TacticalItemTests().prepared(first=False, mode="pvp")
        result = advance(battle, {"op": "item", "item": "vr_it_disrupt"}, {"op": "release"})
        text = " ".join(trace_lines(result.trace))
        self.assertIn("改用普攻", text)
        self.assertIn("道具未消耗", text)
        battle = TacticalItemTests().prepared("shield_sunder")
        result = advance(battle, {"op": "item", "item": "vr_it_shield_sunder"})
        text = " ".join(trace_lines(result.trace))
        self.assertIn("拆除敌方护盾12", text)
        self.assertNotIn("消耗自身护盾", text)

    def test_old_version_missing_items_equipment_and_all_guide_pages_read_only(self):
        run, _ = self.f.save_view_fixture("fortune", content_version="vr_3")
        self.save(run)
        before = self.dump()
        self.assertIn("这局没有此物品或技能", " ".join(self.f.call("构筑建议 9 取舍").lines))
        self.assertIn("这局没有此物品或技能", " ".join(self.f.call("构筑建议 12 联动").lines))
        for index in range(1, 13):
            self.assertEqual(len(self.f.call(f"构筑建议 {index} 联动").buttons), 6 if 5 <= index <= 8 else 5)
        self.assertEqual(self.dump(), before)

    def test_pvp_new_item_not_unlocked_full_rollback_then_unlocked_match_replay(self):
        self.f.call("开始")
        before = self.dump()
        with self.assertRaises(Rejection) as caught:
            self.f.call("PVP 道具 1 断势符")
        self.assertEqual(caught.exception.reason, "pvp_item_not_unlocked")
        self.assertEqual(self.dump(), before)
        template = c.BUILDS[8]
        build = config(template)
        for omitted in ("vr_it_ward", "vr_eq_shield_flow"):
            catalog = [r for r in catalog_for(build) if r["definition"] != omitted]
            with self.assertRaises(Rejection):
                validate_build(build, catalog)
        for item in ("vr_it_disrupt", "vr_it_shield_sunder"):
            battle = TacticalItemTests().prepared(item.removeprefix("vr_it_"), mode="pvp")
            configs = [
                {
                    "identity": "vr_id_thorn", "special_level": 1,
                    "extras": [{"skill": skill, "level": 1} for skill in actor.skills],
                    "equipment": [], "items": list(actor.items),
                    "skill_order": list(actor.skills), "item_order": list(actor.items),
                    "strategy": "balanced",
                }
                for actor in battle.actors
            ]
            state = {"initial_battle": battle.to_dict(), "battle": battle.to_dict(),
                     "content_version": c.CONTENT_VERSION, "rules_version": c.RULES_VERSION,
                     "builds": configs}
            decisions = [automatic_action(battle, i) for i in (0, 1)]
            for i, decision in enumerate(decisions):
                battle.log(battle.actors[i], "automatic_decision", action=decision)
            state["battle"] = advance(battle, *decisions).to_dict()
            self.assertEqual(replay_match(state).to_dict(), state["battle"])

    def test_catalog_fixture_saved_pvp_auto_ticks_restart_and_replay_no_pve_writes(self):
        owners = (self.f.owner, "onebot:bot:10002")
        for owner, template in zip(owners, (c.BUILDS[6], c.BUILDS[3]), strict=True):
            self.f.call("开始", owner=owner)
            build = config(template)
            gains = [Gain(r["kind"], r["definition"], r["rank"]) for r in catalog_for(build)]
            self.f.repo.operate(owner, "fixture-catalog", {}, 1000,
                               lambda active, uow: ([], gains, {"status": "success"}))
            self.f.pvp.execute(owner, "save-build", "save_build", {"build": build})
        pve_before = [self.f.repo.active(owner)[0].to_dict() for owner in owners]
        invite = self.f.pvp.execute(owners[0], "invite", "invite", {"target": owners[1]}, version=1)
        args = {"invite": invite["invite_id"]}
        self.f.pvp.execute(owners[1], "accept", "accept", args, version=1)
        started = self.f.pvp.execute(owners[0], "confirm", "confirm", args, version=2)
        match = started["match_id"]
        for tick in range(20):
            pvp = VoidRealmPvpApplication(VoidRealmRepository(self.f.db), clock=lambda: 1000)
            state, version = pvp.match(owners[0], match)
            self.assertEqual(state["battle"], replay_match(state).to_dict())
            if state["result"]:
                break
            pvp.execute(owners[0], f"tick-{tick}", "tick", {"match": match}, version=version)
            committed = self.dump()
            pvp.execute(owners[0], f"tick-{tick}", "tick", {"match": match}, version=version)
            self.assertEqual(self.dump(), committed)
        self.assertTrue(state["result"])
        self.assertEqual(state["content_version"], "vr_4")
        self.assertEqual([self.f.repo.active(owner)[0].to_dict() for owner in owners], pve_before)
        self.assertTrue(any(row.get("item") == "vr_it_disrupt" for row in state["battle"]["trace"] if row["event"] == "item_used"))
