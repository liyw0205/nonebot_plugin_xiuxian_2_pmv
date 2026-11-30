"""Equipment effects execute through the shared PVE/PVP battle rules."""

import unittest

from nonebot_plugin_xiuxian_2.features.void_realm import content as c
from nonebot_plugin_xiuxian_2.features.void_realm.battle import advance, new_battle
from nonebot_plugin_xiuxian_2.features.void_realm.randomness import RandomStreams
from tests.test_void_realm_rules import battle_fixture, equip


class EquipmentTests(unittest.TestCase):
    def test_all_five_grades_have_real_stats_without_healing_or_scaling_mechanics(self):
        for definition in c.EQUIPMENT.values():
            previous = {}
            for grade in c.GRADES:
                with self.subTest(equipment=definition.id, grade=grade):
                    battle = battle_fixture()
                    actor = battle.actors[0]
                    actor.hp = 20
                    slot = {"weapon": 0, "armor": 1, "accessory": 2}[definition.slot]
                    equip(actor, definition.id.removeprefix("vr_eq_"), slot, grade)
                    actor.clamp_resources()
                    stats = actor.stats()["equipment_raw"]
                    self.assertTrue(stats)
                    self.assertTrue(all(stats[k] >= v for k, v in previous.items()))
                    self.assertEqual(actor.hp, 20)
                    self.assertEqual(actor.shield_total(), 0)
                    self.assertTrue(actor.equipped(definition.mechanic))
                    previous = stats

    def test_six_weapons_trigger_from_actual_attack_and_release(self):
        for suffix in ("plain_sword", "corrosion_needle", "ember_staff", "echo_blade", "star_spear", "frost_bow"):
            battle = battle_fixture()
            actor, target = battle.actors
            equip(actor, suffix, grade="xian")
            actor.equipment[0]["affixes"] = []
            target.base["defense"] = 5
            if suffix == "ember_staff":
                battle.dot(actor, target, "fire", 1)
            if suffix == "frost_bow":
                battle.slow(target, 2, 2)
            before = len(battle.trace)
            double = suffix in ("ember_staff", "echo_blade", "corrosion_needle")
            battle.attack(actor, target, {"coefficient": 10000, "segments": 2 if double else 1}, "basic", suffix == "star_spear")
            trace = battle.trace[before:]
            direct = [r for r in trace if r.get("kind") == "direct"]
            attack = actor.stats()["attack"]
            expected = attack - 4 if suffix == "star_spear" else attack * 11000 // 10000 - 5 if suffix == "frost_bow" else attack - 5
            self.assertEqual([r["amount"] for r in direct], [expected] * (2 if double else 1), suffix)
            self.assertEqual(len(target.dots["poison"]), int(suffix == "corrosion_needle"), suffix)
            self.assertEqual(len(target.dots["fire"]), 2 if suffix == "ember_staff" else 0, suffix)
            self.assertEqual([r["amount"] for r in trace if r.get("kind") == "chase"], [3] if suffix == "echo_blade" else [], suffix)

    def test_all_armor_shields_charge_limit_and_riposte_take_highest(self):
        cases = (("spore_coat", "S13", 3), ("ash_coat", "S14", 4), ("frost_robe", "S03", 4), ("charge_robe", "S06", 8))
        for suffix, code, shield in cases:
            battle = battle_fixture(code)
            actor, target = battle.actors
            equip(actor, suffix, 1, "xian")
            battle.dot(actor, target, "fire", 3)
            result = advance(battle, {"op": "skill", "skill": c.SKILL_CODES[code]})
            rows = [r for r in result.trace if r["event"] == "shield" and r["source"] == "vr_eq_" + suffix]
            self.assertEqual([r["amount"] for r in rows], [shield], suffix)
        battle = battle_fixture("S06")
        actor, target = battle.actors
        equip(actor, "charge_robe", 1, "xian")
        stage = c.SKILLS[c.SKILL_CODES["S06"]].at(1)
        for turn in range(1, 5):
            battle.turn = turn
            actor.turn_counts.clear()
            actor.budget.clear()
            actor.shields.clear()
            battle.effect(actor, target, stage.op, dict(stage.params), c.SKILL_CODES["S06"], 1)
            self.assertEqual(actor.shield_total(), 8 if turn <= 2 else 0)
        battle = battle_fixture("S22", 5)
        actor, enemy = battle.actors
        equip(actor, "riposte_armor", 1)
        battle.effect(actor, enemy, "riposte", dict(c.SKILLS[c.SKILL_CODES["S22"]].at(5).params), c.SKILL_CODES["S22"], 5)
        battle.attack(enemy, actor, {"coefficient": 10000}, "enemy")
        counters = [r for r in battle.trace if r.get("kind") == "riposte"]
        self.assertEqual(len(counters), 1)
        self.assertEqual(counters[0]["amount"], actor.stats()["attack"] * 12000 // 10000)
        plain = battle_fixture()
        equip(plain.actors[0], "plain_robe", 1)
        self.assertGreater(plain.actors[0].stats()["defense"], 4)
        self.assertEqual(plain.actors[0].shield_total(), 0)

    def test_dot_ignite_and_double_hit_accessories(self):
        battle = battle_fixture()
        actor, enemy = battle.actors
        equip(actor, "venom_pendant", 2)
        enemy.resists["poison"] = 5000
        battle.dot(actor, enemy, "poison", 4)
        battle.end_turn()
        self.assertEqual([r["amount"] for r in battle.trace if r["event"] == "damage" and r.get("kind") == "poison"], [5])
        battle = battle_fixture("S14")
        actor, enemy = battle.actors
        equip(actor, "fire_seed", 2)
        equip(actor, "ember_ring", 3)
        battle.dot(actor, enemy, "fire", 4)
        result = advance(battle, {"op": "skill", "skill": c.SKILL_CODES["S14"]})
        self.assertEqual([r["amount"] for r in result.trace if r["event"] == "damage" and r.get("kind") == "fire" and r["actor"] == "player"], [20])
        self.assertTrue(any(r["event"] == "shield" and r["source"] == "vr_eq_ember_ring" and r["amount"] == 2 for r in result.trace))
        battle = battle_fixture("S09")
        equip(battle.actors[0], "twin_ring", 2)
        result = advance(battle, {"op": "skill", "skill": c.SKILL_CODES["S09"]})
        self.assertEqual(len([r for r in result.trace if r["event"] == "energy" and r["automatic"]]), 1)

    def test_clarity_heal_interrupt_start_and_release_accessories(self):
        battle = battle_fixture()
        actor, enemy = battle.actors
        equip(actor, "plain_cord", 2)
        restarted = new_battle("next", actor, enemy, RandomStreams("new"), enemy_definition="vr_m_rat")
        self.assertEqual(restarted.actors[0].shield_total(), 2)
        restarted.start_turn()
        self.assertEqual(restarted.actors[0].shield_total(), 2)
        battle = battle_fixture("S20", 5)
        actor = battle.actors[0]
        equip(actor, "guard_charm", 2)
        equip(actor, "clarity_mirror", 3)
        actor.energy = 2
        actor.statuses["slow"] = {"speed": -1, "expires": 5, "negative": True}
        result = advance(battle, {"op": "skill", "skill": c.SKILL_CODES["S20"]})
        self.assertEqual(result.actors[0].shield_total(), 10)
        self.assertEqual(result.actors[0].budget["energy"], 1)
        battle = battle_fixture("S21")
        actor = battle.actors[0]
        equip(actor, "healer_ring", 2)
        actor.hp = 20
        result = advance(battle, {"op": "skill", "skill": c.SKILL_CODES["S21"]})
        self.assertEqual([r["amount"] for r in result.trace if r["event"] == "heal"], [20, 3])
        actor.items["vr_it_hp_25"] = 1
        potion = advance(battle, {"op": "item", "item": "vr_it_hp_25"})
        self.assertEqual(len([r for r in potion.trace if r["event"] == "heal"]), 1)
        battle = battle_fixture("S06")
        actor, enemy = battle.actors
        equip(actor, "star_ring", 2)
        actor.energy = 0
        for turn in (1, 2):
            battle.turn = turn
            actor.turn_counts.clear()
            actor.budget.clear()
            actor.charge = {"source": "S06"}
            battle.interrupt(actor)
        self.assertEqual(actor.energy, 1)
        battle = battle_fixture("S06")
        equip(battle.actors[0], "charge_stone", 2)
        result = advance(advance(battle, {"op": "skill", "skill": c.SKILL_CODES["S06"]}), {"op": "release"})
        self.assertTrue(any(r["event"] == "energy" and r["automatic"] for r in result.trace))

    def test_critical_and_miss_accessories_use_once_per_action(self):
        for suffix in ("feather_pendant", "mirage_glass"):
            found = False
            for seed in range(32):
                battle = battle_fixture()
                battle.rng = RandomStreams(str(seed))
                actor, target = battle.actors
                equip(actor, suffix, 2)
                if suffix == "feather_pendant":
                    actor.base["crit_bp"] = 5000
                    battle.attack(actor, target, {"segments": 2}, "basic")
                    amounts = [r["amount"] for r in battle.trace if r.get("kind") == "chase"]
                    if amounts:
                        self.assertEqual(amounts, [3])
                        found = True
                else:
                    battle.mirage(actor, target)
                    battle.attack(target, actor, {"segments": 2}, "basic")
                    amounts = [r["amount"] for r in battle.trace if r["event"] == "shield" and r["source"] == "vr_eq_mirage_glass"]
                    if amounts:
                        self.assertEqual(amounts, [3])
                        found = True
                if found:
                    break
            self.assertTrue(found, suffix)
