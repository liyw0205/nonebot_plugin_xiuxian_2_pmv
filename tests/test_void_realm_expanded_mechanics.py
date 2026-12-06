import json
import unittest
from copy import deepcopy
from unittest.mock import patch

from tests.test_void_realm_rules import battle_fixture, equip
from nonebot_plugin_xiuxian_2.features.void_realm import content as c
from nonebot_plugin_xiuxian_2.features.void_realm.battle import Battle, advance, use_noncombat_item
from nonebot_plugin_xiuxian_2.features.void_realm.descriptions import equipment_description, skill_description
from nonebot_plugin_xiuxian_2.features.void_realm.map import reward_offer
from nonebot_plugin_xiuxian_2.features.void_realm.randomness import RandomStreams
from nonebot_plugin_xiuxian_2.features.void_realm.schemas import Rejection
from nonebot_plugin_xiuxian_2.features.void_realm.strategy import automatic_action
from nonebot_plugin_xiuxian_2.features.void_realm.themes import EQUIPMENT_THEMES, ROUTE_THEMES, content_tags


def effect(battle, code, level=5):
    skill = c.SKILLS[c.SKILL_CODES[code]]
    battle.effect(*battle.actors, skill.at(level).op, dict(skill.at(level).params), skill.id, level)


class ExpandedSkillTests(unittest.TestCase):
    def test_counts_stage_names_descriptions_and_old_pools(self):
        self.assertEqual((len(c.SKILLS), len(c.SKILL_NAMES), len(c.EQUIPMENT)), (51, 255, 52))
        self.assertEqual((len(c.skill_ids("vr_1")), len(c.skill_ids("vr_2")), len(c.skill_ids("vr_3"))), (31, 31, 51))
        self.assertEqual((len(c.equipment_ids("vr_1")), len(c.equipment_ids("vr_2")), len(c.equipment_ids("vr_3"))), (24, 27, 51))
        for skill in c.SKILLS.values():
            for stage in skill.stages:
                self.assertTrue(skill_description(stage))
        for gear in c.EQUIPMENT.values():
            self.assertTrue(equipment_description(gear))
        self.assertEqual(set(EQUIPMENT_THEMES), set(c.EQUIPMENT) - set(c.V2_EQUIPMENT_IDS))
        for tags in EQUIPMENT_THEMES.values():
            self.assertTrue(set(tags) <= {*ROUTE_THEMES, "general"})
        for key in set(c.SKILLS) - set(c.V2_SKILL_IDS):
            self.assertNotEqual(content_tags("skill", key), ("general",))

    def test_all_new_content_is_reachable_in_actual_themed_reward_slots(self):
        skills, equipment = set(), set()
        for theme in ROUTE_THEMES:
            for seed in range(250):
                offer = reward_offer(RandomStreams(f"reach-{theme}-{seed}"), "reward", 1, 2, "normal", theme,
                                     content_version="vr_3")
                self.assertEqual(len(offer), 3)
                skills.add(offer[0]["definition"])
                equipment.add(offer[1]["instance"]["definition"])
        self.assertEqual(skills, set(c.SKILLS))
        self.assertEqual(equipment, set(c.equipment_ids("vr_3")))

    def test_new_stance_and_mark_duration_changes_expire_on_real_turns(self):
        for code, low, high, key, turns in (("S40", 3, 4, c.SKILL_CODES["S40"], 2),
                                           ("S44", 3, 4, c.SKILL_CODES["S44"], 2),
                                           ("S50", 3, 4, "mark", 3)):
            for level in (low, high):
                battle = battle_fixture(code, level)
                effect(battle, code, level)
                owner = battle.actors[1] if key == "mark" else battle.actors[0]
                for _ in range(turns):
                    battle.end_turn()
                self.assertEqual(key in owner.statuses, level == high)

    def test_all_new_stage_changes_affect_saved_state_or_actual_followup(self):
        for code in (f"S{i:02d}" for i in range(32, 52)):
            outcomes = []
            for level in range(1, 6):
                states = []
                for context in ("open", "prepared", "blocked"):
                    battle = battle_fixture(code, level)
                    actor, target = battle.actors
                    actor.base.update(max_hp=200, attack=40)
                    stage = c.SKILLS[c.SKILL_CODES[code]].at(level)
                    actor.hp = 150 if stage.op in ("riposte", "reflect") else 40
                    actor.energy = 0
                    target.base.update(attack=60, defense=6)
                    target.toughness = 3
                    target.steady = int(context == "blocked")
                    battle.shield(actor, 18, "fixture")
                    battle.dot(target, actor, "poison", 2)
                    battle.dot(target, actor, "fire", 2)
                    battle.weakness(actor, 1000)
                    battle.slow(actor, 2, 3)
                    battle.buff(target, "attack_buff", {"attack_bp": 1000}, 3)
                    battle.buff(target, "defense_buff", {"defense": 2}, 3)
                    if context != "open":
                        battle.dot(actor, target, "poison", 4)
                        battle.dot(actor, target, "fire", 4)
                        battle.slow(target, 2, 1)
                        battle.mirage(actor, target)
                        target.charge = {"source": "enemy_intent", "params": {"coefficient": 20000}, "level": 1}
                    effect(battle, code, level)
                    # Observe both the persisted window and the later triggering action.
                    states.append(deepcopy([actor.hp, actor.energy, actor.shields, actor.dots, actor.statuses,
                                           target.hp, target.dots, target.statuses, target.charge, target.break_points]))
                    if stage.op == "charge":
                        battle.execute(actor, {"op": "release"})
                    elif stage.op == "eagle_eye" or stage.params.get("mark"):
                        battle.attack(actor, target, {"coefficient": 10000}, "followup")
                    elif stage.op in ("riposte", "reflect"):
                        target.statuses.pop("mirage", None)
                        battle.attack(target, actor, {"coefficient": 10000}, "followup")
                    states.append([actor.hp, actor.energy, actor.shields, actor.dots, actor.statuses,
                                   target.hp, target.dots, target.statuses, target.charge, target.break_points])
                    self.assertLessEqual(len(target.dots["poison"]), 6)
                    self.assertLessEqual(len(target.dots["fire"]), 5)
                outcomes.append(json.dumps(states, sort_keys=True))
            with self.subTest(code=code):
                self.assertEqual(len(set(outcomes)), 5)

    def test_transmutation_requires_real_consumption_and_retains_resistance(self):
        for code, kind in (("S33", "poison"), ("S34", "fire")):
            for count in (0, 1, 4):
                battle = battle_fixture(code)
                actor, target = battle.actors
                target.resists[kind] = 5000
                battle.dot(actor, target, kind, count)
                effect(battle, code)
                self.assertEqual(target.hp, 1000 - count * 5 // 2 if count else 1000)
                self.assertFalse(target.dots[kind])
                if code == "S33":
                    self.assertEqual(len(target.dots["fire"]), min(2, count))
                    self.assertEqual("weakness" in target.statuses, count > 0)
                else:
                    self.assertEqual("control" in target.statuses, count > 0)

    def test_frost_lock_and_quake_boss_break_windows(self):
        battle = battle_fixture("S35")
        actor, target = battle.actors
        target.toughness = 3
        effect(battle, "S35")
        self.assertEqual(target.break_points, 0)
        effect(battle, "S35")
        self.assertEqual(target.break_points, 1)
        effect(battle, "S37")
        self.assertEqual(target.break_points, 2)
        self.assertTrue(any(r.get("kind") == "chase" for r in battle.trace))
        effect(battle, "S37")
        self.assertIn("control", target.statuses)
        battle.clear_control(target)
        effect(battle, "S35")
        self.assertEqual(target.break_points, 0)
        self.assertLessEqual(actor.budget.get("shield", 0), 12)

    def test_dream_conversion_only_converts_own_existing_mirage(self):
        for own in (False, True):
            battle = battle_fixture("S36")
            actor, target = battle.actors
            actor.energy = 0
            battle.buff(target, "mirage", {"source": actor.id if own else "other", "miss_weakness": 0}, 2, True)
            effect(battle, "S36")
            self.assertEqual("weakness" in target.statuses, own)
            self.assertEqual(actor.energy, int(own))
            self.assertEqual("mirage" in target.statuses, not own)

    def test_shield_spend_is_bounded_no_break_reaction_and_survives_save(self):
        battle = battle_fixture("S39")
        actor, target = battle.actors
        battle.shield(actor, 20, "fixture", mirror=True)
        equip(actor, "lava_robe", 1)
        effect(battle, "S39")
        self.assertEqual(actor.shield_total(), 8)
        self.assertIn("vr_sk_bastion_lance", actor.statuses)
        self.assertNotIn("vr_eq_lava_robe", actor.statuses)
        restored = Battle.from_dict(json.loads(json.dumps(battle.to_dict())))
        self.assertEqual(restored.to_dict(), battle.to_dict())
        before = target.hp
        effect(battle, "S39")
        self.assertEqual(actor.shield_total(), 0)
        self.assertGreater(before - target.hp, 0)

    def test_new_stances_work_and_replace_same_op_without_changing_old_ids(self):
        for old, new, op in (("S25", "S40", "eagle_eye"), ("S22", "S44", "riposte"), ("S31", "S45", "reflect")):
            battle = battle_fixture(new)
            actor, target = battle.actors
            effect(battle, old)
            effect(battle, new)
            self.assertNotIn(c.SKILL_CODES[old], actor.statuses)
            self.assertIn(c.SKILL_CODES[new], actor.statuses)
            if op == "eagle_eye":
                battle.attack(actor, target, {"coefficient": 10000}, "basic")
                self.assertNotIn(c.SKILL_CODES[new], actor.statuses)
                self.assertEqual(actor.budget["shield"], 4)
            else:
                target.base["attack"] = 25
                battle.attack(target, actor, {"coefficient": 10000}, "enemy")
                self.assertTrue(any(r.get("kind") == op for r in battle.trace))
                if op == "reflect":
                    self.assertEqual(len(target.dots["fire"]), 1)
                else:
                    self.assertIn("slow", target.statuses)
                    self.assertNotIn(c.SKILL_CODES[new], actor.statuses)
                self.assertLessEqual(actor.budget["reaction"], 20)
            effect(battle, old)
            self.assertNotIn(c.SKILL_CODES[new], actor.statuses)

    def test_cleanse_rejection_rolls_back_and_heal_resource_requires_real_gain(self):
        battle = battle_fixture("S46")
        before = battle.to_dict()
        with self.assertRaises(Rejection) as caught:
            advance(battle, {"op": "skill", "skill": c.SKILL_CODES["S46"]})
        self.assertEqual(caught.exception.reason, "skill_no_cleanable_status")
        self.assertEqual(battle.to_dict(), before)
        self.assertEqual(automatic_action(battle, 0), {"op": "attack"})
        actor, target = battle.actors
        actor.hp, actor.energy = 40, 0
        battle.dot(target, actor, "poison", 3)
        effect(battle, "S46")
        self.assertEqual((actor.hp, actor.energy, actor.shield_total()), (44, 1, 4))
        actor.hp = actor.stats()["max_hp"]
        actor.budget.clear()
        actor.energy = 0
        effect(battle, "S48")
        self.assertEqual(actor.energy, 0)
        actor.hp -= 1
        effect(battle, "S48")
        self.assertEqual(actor.energy, 1)

    def test_mark_is_saved_owned_one_shot_and_not_consumed_by_dot_or_new_hit(self):
        battle = battle_fixture("S51")
        actor, target = battle.actors
        effect(battle, "S51")
        self.assertIn("mark", target.statuses)
        self.assertFalse(any(r["event"] == "mark_consumed" for r in battle.trace))
        restored = Battle.from_dict(json.loads(json.dumps(battle.to_dict())))
        self.assertEqual(restored.to_dict(), battle.to_dict())
        battle.damage(actor, target, 5, "poison")
        self.assertIn("mark", target.statuses)
        battle.shield(target, 100, "fixture")
        battle.attack(actor, target, {"coefficient": 10000}, "basic")
        self.assertIn("mark", target.statuses)
        target.shields.clear()
        battle.attack(actor, target, {"coefficient": 10000}, "basic")
        self.assertNotIn("mark", target.statuses)
        self.assertEqual(sum(r["event"] == "mark_consumed" for r in battle.trace), 1)
        self.assertEqual(actor.budget["chase"], 3)
        self.assertEqual(actor.budget["shield"], 4)
        self.assertIn("slow", target.statuses)
        effect(battle, "S51")
        target.dots = {"poison": [], "fire": []}
        battle.attack(actor, target, {"coefficient": 10000}, "basic")
        self.assertIn("mark", target.statuses)
        self.assertEqual(battle.cleanse(target, 1), ["slow"])
        self.assertEqual(battle.cleanse(target, 1), ["mark"])

    def test_interrupt_recipient_and_attacker_rebates_are_distinct_bounded(self):
        battle = battle_fixture("S42")
        actor, target = battle.actors
        actor.energy = target.energy = 0
        target.toughness = 3
        equip(target, "star_ring", 2)
        equip(actor, "thunder_seed", 2)
        target.charge = {"source": "enemy_intent", "params": {"coefficient": 20000}, "level": 1}
        effect(battle, "S42")
        self.assertEqual((actor.energy, target.energy), (1, 1))
        self.assertEqual(target.break_points, 1)
        self.assertEqual(len(target.dots["fire"]), 1)
        self.assertIsNone(target.charge)
        self.assertEqual((actor.budget["energy"], target.budget["energy"]), (1, 1))


class ExpandedEquipmentTests(unittest.TestCase):
    def test_noncombat_cleanse_with_saved_boss_does_not_trigger_combat_gear(self):
        battle = battle_fixture("S46")
        actor, target = battle.actors
        actor.energy = 0
        actor.items["vr_it_cleanse"] = 1
        equip(actor, "vine_armor", 1)
        equip(actor, "clear_bead", 2)
        equip(actor, "purge_bell", 3)
        battle.dot(target, actor, "poison", 2)
        before = battle.to_dict()
        updated = use_noncombat_item(actor, "vr_it_cleanse", battle)
        self.assertFalse(updated.dots["poison"])
        self.assertEqual((updated.energy, updated.shield_total()), (0, 0))
        self.assertFalse(any(key.startswith("equipment/") for key in updated.battle_counts))
        self.assertEqual(battle.to_dict(), before)

    def trigger(self, suffix, eligible, grade="ling"):
        battle = battle_fixture("S07")
        actor, target = battle.actors
        actor.energy = 0
        gear = c.EQUIPMENT["vr_eq_" + suffix]
        equip(actor, suffix, {"weapon": 0, "armor": 1, "accessory": 2}[gear.slot], grade)
        m = gear.mechanic
        if m in ("poison_consume_chase", "fire_consume_chase"):
            battle.dot(actor, target, "poison" if m.startswith("poison") else "fire", 3 if eligible else 0)
            effect(battle, "S16" if m.startswith("poison") else "S14")
        elif m == "slow_control_chase":
            target.toughness = 3
            if eligible:
                battle.slow(target, 2, 2)
            effect(battle, "S35")
        elif m in ("interrupt_chase", "interrupt_fire"):
            if eligible:
                target.charge = {"source": "enemy_intent", "params": {"coefficient": 20000}, "level": 1}
            effect(battle, "S42")
        elif m == "dispel_chase":
            if eligible:
                battle.buff(target, "fixture", {"defense": 3}, 2)
            effect(battle, "S47")
        elif m == "shield_hit_chase":
            if eligible:
                battle.shield(actor, 6, "fixture")
            effect(battle, "S07")
        elif m == "miss_mark_poison":
            if eligible:
                battle.mirage(actor, target)
            effect(battle, "S04")
        elif m in ("marked_double_chase", "mark_consume_shield"):
            if eligible:
                battle.buff(target, "mark", {"source": actor.id, "chase": 2}, 3, True)
            effect(battle, "S38" if m == "marked_double_chase" else "S07")
        elif m in ("dot_cleanse_shield", "cleanse_energy", "cleanse_chase"):
            if eligible:
                battle.dot(target, actor, "poison", 1)
            elif m == "dot_cleanse_shield":
                battle.weakness(actor, 1000)
            effect(battle, "S46")
        elif m == "shield_break_guard":
            if eligible:
                battle.shield(actor, 1, "fixture")
            battle.attack(target, actor, {"coefficient": 10000}, "enemy")
        elif m == "control_block_shield":
            actor.steady = 1 if eligible else 0
            battle.control(target, actor, "ice", {})
        elif m == "charge_release_shield":
            effect(battle, "S41")
            battle.execute(actor, {"op": "release" if eligible else "cancel"})
        elif m == "miss_cleanse":
            battle.dot(target, actor, "poison", 1)
            if eligible:
                battle.mirage(actor, target)
            with patch.object(type(battle.rng), "below", return_value=0):
                battle.attack(target, actor, {"coefficient": 10000}, "enemy")
        elif m == "low_hp_guard":
            actor.hp = 30 if eligible else 80
            battle.attack(target, actor, {"coefficient": 10000}, "enemy")
        elif m in ("heal_shield", "heal_overflow_energy"):
            actor.hp = 80 if eligible else actor.stats()["max_hp"] if m == "heal_shield" else 40
            effect(battle, "S48")
        elif m == "mark_energy":
            effect(battle, "S50" if eligible else "S07")
        elif m == "control_energy":
            target.toughness = 1 if eligible else 3
            effect(battle, "S10")
        elif m == "mixed_hit_chase":
            battle.dot(actor, target, "poison", 1)
            if eligible:
                battle.dot(actor, target, "fire", 1)
            effect(battle, "S07")
        elif m == "item_recover_shield":
            actor.hp = 40 if eligible else actor.stats()["max_hp"]
            battle.item_effect(actor, "vr_it_hp_25")
        else:
            self.fail(m)
        return battle

    def test_all_24_new_definitions_real_triggers_nontriggers_and_five_grades(self):
        new = set(c.equipment_ids("vr_3")) - set(c.V2_EQUIPMENT_IDS)
        self.assertEqual(len(new), 24)
        for key in sorted(new):
            for grade in c.GRADES:
                for eligible in (False, True):
                    with self.subTest(gear=key, grade=grade, eligible=eligible):
                        battle = self.trigger(key.removeprefix("vr_eq_"), eligible, grade)
                        actor = battle.actors[0]
                        self.assertEqual(actor.battle_counts.get("equipment/" + key, 0), int(eligible))
                        self.assertLessEqual(actor.budget.get("energy", 0), 1)
                        self.assertLessEqual(actor.budget.get("shield", 0), 12)
                        self.assertLessEqual(actor.budget.get("chase", 0), 6)
                        self.assertLessEqual(actor.budget.get("reaction", 0), 20)
                        self.assertEqual(Battle.from_dict(json.loads(json.dumps(battle.to_dict()))).to_dict(), battle.to_dict())

    def test_shared_budgets_and_no_recursive_cleanse_reaction(self):
        battle = battle_fixture("S51")
        actor, target = battle.actors
        actor.energy = 0
        for slot, suffix in enumerate(("star_compass", "hunt_token", "mixed_prism"), 2):
            equip(actor, suffix, slot)
        effect(battle, "S51")
        effect(battle, "S51")
        self.assertEqual(actor.budget["energy"], 1)
        self.assertLessEqual(actor.budget["chase"], 6)
        for key in ("vr_eq_star_compass", "vr_eq_hunt_token", "vr_eq_mixed_prism"):
            self.assertLessEqual(actor.battle_counts.get("equipment/" + key, 0), 1)
        battle = self.trigger("dream_robe", True)
        actor, target = battle.actors
        equip(actor, "clear_bead", 2)
        equip(actor, "purge_bell", 3)
        actor.turn_counts.clear()
        battle.dot(target, actor, "poison", 1)
        battle.mirage(actor, target)
        with patch.object(type(battle.rng), "below", return_value=0):
            battle.attack(target, actor, {"coefficient": 10000}, "enemy")
        self.assertFalse(any(r["event"] == "energy" and r["automatic"] for r in battle.trace))
        self.assertFalse(any(r.get("kind") == "chase" for r in battle.trace))


if __name__ == "__main__":
    unittest.main()
