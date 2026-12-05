"""Cross-system equipment, their counters and unchanged strategy/shield boundaries."""

import json
import unittest
from copy import deepcopy

from tests.test_void_realm_rules import battle_fixture, equip
from tests.test_void_realm_run import step
from nonebot_plugin_xiuxian_2.features.void_realm import content as c
from nonebot_plugin_xiuxian_2.features.void_realm.battle import Battle, advance, new_battle
from nonebot_plugin_xiuxian_2.features.void_realm.map import enemy_fighter
from nonebot_plugin_xiuxian_2.features.void_realm.randomness import RandomStreams
from nonebot_plugin_xiuxian_2.features.void_realm.run import Run, new_run
from nonebot_plugin_xiuxian_2.features.void_realm.schemas import identity_fighter
from nonebot_plugin_xiuxian_2.features.void_realm.strategy import automatic_action, automatic_turn


class BuildComponentTests(unittest.TestCase):
    def test_mixed_dot_energy_both_consumers_all_five_stages_and_grades(self):
        for code in ("S14", "S16"):
            for level, grade in enumerate(c.GRADES, 1):
                with self.subTest(code=code, level=level, grade=grade):
                    battle = battle_fixture(code, level)
                    actor, target = battle.actors
                    actor.energy = 4
                    equip(actor, "cinder_spore", 2, grade)
                    battle.dot(actor, target, "poison", 5)
                    battle.dot(actor, target, "fire", 4)
                    before = battle.to_dict()
                    result = advance(battle, {"op": "skill", "skill": c.SKILL_CODES[code]})
                    self.assertEqual(battle.to_dict(), before)
                    self.assertEqual([r["amount"] for r in result.trace if r["event"] == "energy" and r["automatic"]], [1])
                    self.assertLessEqual(len(result.actors[1].dots["poison"]), 6)
                    self.assertLessEqual(len(result.actors[1].dots["fire"]), 5)

    def test_mixed_dot_energy_requires_actual_consumption_opposite_layer_and_budget(self):
        for condition in ("no_opposite", "first_ignite_one", "energy_budget", "full_energy", "dead_target"):
            with self.subTest(condition=condition):
                battle = battle_fixture("S14")
                actor, target = battle.actors
                actor.energy = 3
                equip(actor, "cinder_spore", 2)
                battle.dot(actor, target, "fire", 1 if condition == "first_ignite_one" else 3)
                if condition != "no_opposite":
                    battle.dot(actor, target, "poison", 2)
                if condition == "first_ignite_one":
                    actor.identity = "vr_id_ember"
                elif condition == "energy_budget":
                    actor.budget["energy"] = 1
                elif condition == "full_energy":
                    actor.energy = 6
                elif condition == "dead_target":
                    target.hp = 1
                # Exact effect boundary; unlike action execution this does not spend energy first.
                battle.effect(actor, target, "ignite", dict(c.SKILLS[c.SKILL_CODES["S14"]].at(1).params), c.SKILL_CODES["S14"], 1)
                self.assertFalse(any(r["event"] == "energy" and r["automatic"] for r in battle.trace))

    def test_mixed_dot_separate_resistances_and_consumed_layers_never_tick(self):
        battle = battle_fixture("S14")
        actor, target = battle.actors
        equip(actor, "cinder_spore", 2)
        actor.energy = 3
        target.resists = {"poison": 2500, "fire": 5000}
        battle.dot(actor, target, "poison", 2)
        battle.dot(actor, target, "fire", 3)
        result = advance(battle, {"op": "skill", "skill": c.SKILL_CODES["S14"]})
        self.assertEqual([(r["kind"], r["amount"]) for r in result.trace if r["event"] == "damage" and r.get("kind") in ("poison", "fire")], [("fire", 6), ("poison", 3)])

    def test_slow_double_requires_preexisting_slow_second_hp_and_once_budget(self):
        for condition in ("eligible", "new_slow", "shield", "single", "chase_cap"):
            with self.subTest(condition=condition):
                battle = battle_fixture("S09", 3)
                actor, target = battle.actors
                equip(actor, "frost_echo", 2)
                if condition != "new_slow":
                    battle.slow(target, 2, 2)
                if condition == "shield":
                    battle.shield(target, 100, "fixture")
                if condition == "chase_cap":
                    actor.budget["chase"] = 6
                params = dict(c.SKILLS[c.SKILL_CODES["S09"]].at(3).params)
                if condition == "single":
                    params["segments"] = 1
                battle.attack(actor, target, params, "vr_sk_swallow")
                chases = [r["amount"] for r in battle.trace if r.get("kind") == "chase"]
                self.assertEqual(chases, [3] if condition == "eligible" else [])
                if condition == "eligible":
                    battle.attack(actor, target, params, "vr_sk_swallow")
                    self.assertEqual([r["amount"] for r in battle.trace if r.get("kind") == "chase"], [3])

    def test_slow_double_five_stages_suppliers_shared_chase_and_mirage_counter(self):
        for level in range(1, 6):
            battle = battle_fixture("S09", level)
            actor, target = battle.actors
            equip(actor, "echo_blade", 0)
            equip(actor, "frost_echo", 2, c.GRADES[level - 1])
            battle.slow(target, 3, 2)
            result = advance(battle, {"op": "skill", "skill": c.SKILL_CODES["S09"]})
            self.assertEqual([r["amount"] for r in result.trace if r.get("kind") == "chase"], [3, 3])
            self.assertEqual(sum(r["amount"] for r in result.trace if r.get("kind") == "chase"), 6)
        found = False
        for seed in range(16):
            battle = battle_fixture("S09", 3)
            actor, target = battle.actors
            equip(actor, "frost_echo", 2)
            battle.slow(target, 3, 2)
            battle.mirage(target, actor)
            battle.rng = RandomStreams(str(seed))
            result = advance(battle, {"op": "skill", "skill": c.SKILL_CODES["S09"]})
            if any(r["event"] == "miss" for r in result.trace):
                self.assertFalse(any(r.get("kind") == "chase" for r in result.trace))
                found = True
                break
        self.assertTrue(found)

    def test_charge_riposte_all_five_stages_once_and_take_highest_with_skill_armor(self):
        for level in range(1, 6):
            battle = battle_fixture("S06", level)
            actor, target = battle.actors
            equip(actor, "return_star", 2, c.GRADES[level - 1])
            equip(actor, "riposte_armor", 1)
            battle.buff(actor, "vr_sk_riposte", {"coefficient": 12000, "reaction_shield": 6}, 3)
            result = advance(battle, {"op": "skill", "skill": c.SKILL_CODES["S06"]})
            counters = [r for r in result.trace if r.get("kind") == "riposte"]
            self.assertEqual(len(counters), 1)
            self.assertEqual(counters[0]["amount"], actor.stats()["attack"] * 12000 // 10000)
            self.assertNotIn("vr_eq_return_star", result.actors[0].statuses)
            self.assertNotIn("vr_sk_riposte", result.actors[0].statuses)
            self.assertLessEqual(sum(r["amount"] for r in result.trace if r.get("kind") in ("reflect", "riposte")), 20)
            self.assertLessEqual(sum(r["amount"] for r in result.trace if r["event"] == "shield" and r["actor"] == actor.id), 12)

    def test_charge_riposte_dot_does_not_trigger_expires_and_reflect_budget_caps(self):
        battle = battle_fixture("S06")
        actor, target = battle.actors
        equip(actor, "return_star", 2)
        battle.effect(actor, target, "charge", dict(c.SKILLS[c.SKILL_CODES["S06"]].at(1).params), "vr_sk_star_charge", 1)
        battle.dot(target, actor, "poison", 3)
        battle.end_turn()
        self.assertFalse(any(r.get("kind") == "riposte" for r in battle.trace))
        battle.end_turn()
        self.assertNotIn("vr_eq_return_star", actor.statuses)
        battle = battle_fixture("S06")
        actor, target = battle.actors
        equip(actor, "return_star", 2)
        battle.buff(actor, "vr_eq_return_star", {"coefficient": 5000}, 2)
        actor.budget["reaction"] = 19
        battle.attack(target, actor, {"segments": 2, "coefficient": 10000}, "enemy")
        self.assertEqual([r["amount"] for r in battle.trace if r.get("kind") == "riposte"], [1])
        self.assertEqual(actor.budget["reaction"], 20)

    def test_real_interrupt_recipient_rebate_and_cancel_has_no_rebate(self):
        battle = battle_fixture("S28")
        actor, target = battle.actors
        equip(target, "star_ring", 2)
        target.charge = {"source": "enemy_intent", "level": 1, "params": {"coefficient": 20000}}
        target.energy = 0
        result = advance(battle, {"op": "skill", "skill": c.SKILL_CODES["S28"]})
        self.assertIsNone(result.actors[1].charge)
        self.assertEqual([r["actor"] for r in result.trace if r["event"] == "energy" and r["automatic"]], [target.id])
        battle = battle_fixture("S06")
        equip(battle.actors[0], "star_ring", 2)
        result = advance(advance(battle, {"op": "skill", "skill": c.SKILL_CODES["S06"]}), {"op": "cancel"})
        self.assertFalse(any(r["event"] == "energy" and r["automatic"] for r in result.trace))

    def test_reaver_real_intents_interrupt_clean_dots_and_slow_without_immunity(self):
        player = identity_fighter("vr_id_star", "player")
        equip(player, "star_ring", 2)
        enemy = enemy_fighter("vr_e_reaver", 1, 5, "elite", "enemy")
        battle = new_battle("counter", player, enemy, RandomStreams("counter"), tier="elite", enemy_definition="vr_e_reaver")
        charged = advance(battle, {"op": "skill", "skill": "vr_sk_star_charge"})
        self.assertEqual(charged.enemy_action["name"], "雷裁")
        result = advance(charged, {"op": "release"})
        self.assertTrue(any(r["event"] == "action_skipped" and r.get("reason") == "charge_interrupted" for r in result.trace))
        self.assertEqual(result.actors[0].ready["vr_sk_star_charge"], 5)
        self.assertIsNone(result.actors[0].charge)
        result.dot(result.actors[0], result.actors[1], "poison", 2)
        result.dot(result.actors[0], result.actors[1], "fire", 2)
        result = advance(result, {"op": "guard"})
        self.assertEqual(result.actors[1].dots, {"poison": [], "fire": []})
        result.slow(result.actors[1], 3, 2)
        result = advance(result, {"op": "guard"})
        self.assertNotIn("slow", result.actors[1].statuses)
        self.assertGreater(result.actors[1].shield_total(), 0)
        self.assertFalse(result.actors[1].immune)
        self.assertEqual(result.actors[1].resists, {"poison": 0, "fire": 0})

    def test_fixed_strategy_same_snapshot_priority_changes_not_tactical_search(self):
        battle = battle_fixture()
        actor, target = battle.actors
        actor.skills = {c.SKILL_CODES[s]: 1 for s in ("S01", "S13", "S14", "S02")}
        battle.dot(actor, target, "fire", 3)
        before = battle.to_dict()
        first = automatic_action(battle, 0, skill_order=[c.SKILL_CODES[s] for s in ("S01", "S13", "S14", "S02")])
        second = automatic_action(battle, 0, skill_order=[c.SKILL_CODES[s] for s in ("S14", "S13", "S01", "S02")])
        self.assertEqual(first["skill"], c.SKILL_CODES["S01"])
        self.assertEqual(second["skill"], c.SKILL_CODES["S14"])
        self.assertEqual(second, automatic_action(battle, 0, skill_order=[c.SKILL_CODES[s] for s in ("S14", "S13", "S01", "S02")]))
        self.assertEqual(battle.to_dict(), before)

    def test_boss_regroup_old_shield_is_add_only_boundary_not_rule_change(self):
        run, _ = new_run("shield-boundary", "owner", "shield")
        run = step(run, "route", route="A")
        run.depth = 10
        for slot, suffix in enumerate(("healer_ring", "venom_pendant", "guard_charm"), 2):
            equip(run.actor, suffix, slot, "xian")
            run.actor.equipment[slot]["affixes"] = [["max_hp", 8], ["speed", 1]]
        run = step(run, "enter")
        run.battle.turn = 6
        run.battle.phase = "turn_start"
        run.battle.start_turn()
        run.battle.shield(run.actor, 60, "boundary")
        run = step(run, "act", op="retreat")
        self.assertEqual(run.phase, "boss_regroup")
        old_shields = deepcopy(run.actor.shields)
        ready = dict(run.actor.ready)
        for slot in (2, 3, 4):
            run = step(run, "unequip", slot=slot)
        self.assertGreater(run.actor.shield_total(), run.actor.stats()["max_hp"] // 2)
        self.assertEqual(run.actor.shields, old_shields)
        self.assertEqual(run.battle.shield(run.actor, 1, "add"), 0)
        restored = Run.from_dict(json.loads(json.dumps(run.to_dict())))
        resumed = step(restored, "resume_boss")
        self.assertEqual(resumed.battle.turn, 7)
        self.assertEqual(resumed.actor.ready, ready)
        self.assertEqual(resumed.actor.shields, old_shields)
        print("boss old shield observation: add-only cap retained, gameplay choice pending", run.actor.shield_total(), run.actor.stats()["max_hp"] // 2)

    def test_automatic_pvp_new_components_round_trip_replay_determinism(self):
        left = identity_fighter("vr_id_mirror", "left")
        left.skills = {c.SKILL_CODES[s]: 3 for s in ("S04", "S03", "S09", "S26")}
        equip(left, "echo_blade", 0)
        equip(left, "frost_echo", 2)
        right = identity_fighter("vr_id_star", "right")
        right.skills = {c.SKILL_CODES[s]: 3 for s in ("S06", "S17", "S22", "S20")}
        equip(right, "return_star", 2)
        equip(right, "star_ring", 3)
        battle = new_battle("new-components-pvp", left, right, RandomStreams("pvp-cross"), mode="pvp", tier="pvp")
        replay = Battle.from_dict(battle.to_dict())
        policies = ({"skill_order": [c.SKILL_CODES[s] for s in ("S03", "S09", "S26", "S04")]},
                    {"skill_order": [c.SKILL_CODES[s] for s in ("S17", "S06", "S22", "S20")]})
        for _ in range(30):
            if battle.result:
                break
            battle = automatic_turn(battle, *policies)
            replay = automatic_turn(Battle.from_dict(replay.to_dict()), *policies)
            self.assertEqual(battle.to_dict(), replay.to_dict())
        self.assertTrue(battle.result)
        self.assertLessEqual(battle.turns_committed, 30)
        print("automatic cross-component PVP:", battle.result, battle.turns_committed,
              [(a.id, a.hp, a.metrics) for a in battle.actors])

    def test_automatic_poison_fire_pvp_gets_real_consumption_rebate_and_replays(self):
        left = identity_fighter("vr_id_thorn", "left")
        left.skills = {c.SKILL_CODES[s]: 3 for s in ("S01", "S13", "S02", "S14")}
        equip(left, "cinder_spore", 2)
        right = identity_fighter("vr_id_bulwark", "right")
        right.skills = {c.SKILL_CODES[s]: 3 for s in ("S05", "S22", "S21", "S31")}
        battle = new_battle("mixed-dot-pvp", left, right, RandomStreams("mixed-dot-pvp"), mode="pvp", tier="pvp")
        initial = Battle.from_dict(battle.to_dict())
        policies = ({"skill_order": [c.SKILL_CODES[s] for s in ("S14", "S13", "S02", "S01")]},
                    {"skill_order": [c.SKILL_CODES[s] for s in ("S21", "S31", "S22", "S05")]})
        for _ in range(30):
            if battle.result:
                break
            battle = automatic_turn(battle, *policies)
            initial = automatic_turn(Battle.from_dict(initial.to_dict()), *policies)
            self.assertEqual(battle.to_dict(), initial.to_dict())
        self.assertTrue(battle.result)
        rebates = [r for r in battle.trace if r["event"] == "energy" and r["automatic"] and r["actor"] == "left"]
        self.assertTrue(rebates)
        self.assertTrue(all(r["amount"] == 1 for r in rebates))
        print("automatic poison/fire PVP:", battle.result, battle.turns_committed, "mixed rebates", len(rebates))
