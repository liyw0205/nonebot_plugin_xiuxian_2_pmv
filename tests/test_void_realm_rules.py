import itertools
import json
import unittest
from copy import deepcopy

from nonebot_plugin_xiuxian_2.features.void_realm import content as c
from nonebot_plugin_xiuxian_2.features.void_realm.battle import (
    EQUIPMENT_MECHANICS, ITEM_OPS, SKILL_OPS, Battle, advance, finish_actor,
    new_battle, recovery_amount, resume_boss, use_noncombat_item,
)
from nonebot_plugin_xiuxian_2.features.void_realm.map import (
    enemy_fighter, equipment_instance, make_map, reward_offer, selected_node,
)
from nonebot_plugin_xiuxian_2.features.void_realm.schemas import Fighter, Rejection, identity_fighter
from nonebot_plugin_xiuxian_2.features.void_realm.randomness import RandomStreams
from nonebot_plugin_xiuxian_2.features.void_realm.strategy import automatic_action, automatic_turn


def dummy(actor_id="enemy", hp=1000, attack=1, speed=1):
    return Fighter(actor_id, actor_id, {"max_hp": hp, "attack": attack, "defense": 0,
                                      "speed": speed, "max_energy": 6, "crit_bp": 0}, hp=hp)


def battle_fixture(skill="S01", level=1):
    player = identity_fighter("vr_id_thorn", "player")
    player.base["speed"] = 100
    player.base["crit_bp"] = 0
    player.identity = ""
    player.skills = {c.SKILL_CODES[skill]: level}
    player.energy = 6
    return new_battle("test", player, dummy(), RandomStreams("fixture"),
                      enemy_definition="vr_m_rat")


def equip(actor, suffix, slot=0, grade="ling"):
    actor.equipment[slot] = equipment_instance(RandomStreams("gear"), suffix, "vr_eq_" + suffix, grade)


class ContentTests(unittest.TestCase):
    def test_complete_counts_and_references(self):
        c.validate_content()
        self.assertEqual([len(c.IDENTITIES), len(c.SKILLS), len(c.SKILL_NAMES), len(c.EQUIPMENT),
                          len(c.ITEMS), len(c.ENEMIES), len(c.EVENTS)], [6, 51, 255, 52, 20, 36, 22])
        self.assertEqual([sum(e.slot == slot for e in c.EQUIPMENT.values()) for slot in ("weapon", "armor", "accessory")], [14, 12, 26])
        self.assertTrue({s.op for skill in c.SKILLS.values() for s in skill.stages} <= SKILL_OPS)
        self.assertTrue({i.op for i in c.ITEMS.values()} <= ITEM_OPS)
        self.assertEqual({e.mechanic for e in c.EQUIPMENT.values()}, EQUIPMENT_MECHANICS)

    def test_all_names_are_same_stable_skill(self):
        for skill in c.SKILLS.values():
            for stage in skill.stages:
                self.assertEqual(c.SKILL_NAMES[stage.name], skill.id)
                with self.assertRaises(TypeError):
                    stage.params["coefficient"] = 0

    def test_all_expanded_stages_inherit_and_change(self):
        for skill in c.SKILLS.values():
            for previous, current in zip(skill.stages, skill.stages[1:]):
                self.assertTrue(set(previous.params) <= set(current.params))
                self.assertNotEqual(previous.params, current.params)
        self.assertEqual(c.SKILLS[c.SKILL_CODES["S06"]].at(5).params["coefficient"], 38000)
        self.assertEqual(c.SKILLS[c.SKILL_CODES["S17"]].at(5).params["turns"], 3)
        self.assertEqual(c.SKILLS[c.SKILL_CODES["S31"]].at(5).params["reflect_cap"], 12)

    def test_rng_serialization_isolation_and_uniform_boundaries(self):
        rng = RandomStreams("seed")
        original = deepcopy(rng)
        a = [rng.below("battle", 7) for _ in range(100)]
        for _ in range(100):
            original.below("map", 100)
        self.assertEqual(a, [original.below("battle", 7) for _ in range(100)])
        restored = RandomStreams(**json.loads(json.dumps({"seed": rng.seed, "cursors": rng.cursors})))
        self.assertEqual(rng.below("battle", 65537), restored.below("battle", 65537))
        self.assertEqual(rng.weighted("only", ["a", "b"], [0, 100]), "b")

    def test_every_route_branch_is_ten_nodes_with_correct_quotas(self):
        maps = make_map(RandomStreams("map"), "vr_2")
        for stage, route in itertools.product(range(1, 4), ("A", "B", "C")):
            for choices in itertools.product(("left", "right"), repeat=2):
                path = [selected_node(maps, stage, route, d, choices[int(d == 6)] if d in (2, 6) and route != "C" else "") for d in range(1, 11)]
                self.assertEqual(len({n["id"] for n in path}), 10)
                self.assertEqual([n["kind"] for n in path[-3:]], ["elite", "encounter", "stage_boss"])
                self.assertEqual(path[-1]["enemy"], c.STAGE_BOSSES[stage - 1])
                if route == "C":
                    self.assertEqual([n["kind"] for n in path[4:8]], ["risk_elite", "risk_elite", "route_boss", "elite"])
                    self.assertNotEqual(path[6]["enemy"], path[-1]["enemy"])
                else:
                    kinds = [n["kind"] for n in path]
                    self.assertEqual([kinds.count(k) for k in ("normal", "elite", "encounter", "fortune", "shop", "accident", "stage_boss")], [2, 2, 2, 1, 1, 1, 1])

    def test_high_risk_reference_and_stage_scaling(self):
        risk = enemy_fighter("vr_e_venom", 1, 5, "risk_elite", "e")
        self.assertEqual((risk.hp, risk.base["attack"]), (64, 11))
        boss = enemy_fighter("vr_b_gate", 1, 7, "route_boss", "e")
        self.assertEqual((boss.hp, boss.base["attack"]), (144, 13))
        common = enemy_fighter("vr_b_gate", 1, 10, "stage_boss", "e")
        self.assertEqual((common.hp, common.base["attack"]), (120, 12))
        self.assertGreater(enemy_fighter("vr_b_gate", 3, 10, "stage_boss", "e").hp, common.hp)

    def test_offers_frozen_no_early_illegal_grade_and_all_content_reachable(self):
        seen_skills, seen_equipment, seen_items = set(), set(), set()
        for index in range(500):
            offer = reward_offer(RandomStreams(str(index)), "reward", 1, 2, "normal", "thorn", content_version="vr_2")
            self.assertEqual([o["kind"] for o in offer[:2]], ["book", "equipment"])
            self.assertIn(offer[1]["instance"]["grade"], ("fan", "ling"))
            seen_skills.add(offer[0]["definition"])
            seen_equipment.add(offer[1]["instance"]["definition"])
            if offer[2]["kind"] == "item":
                seen_items.add(offer[2]["definition"])
        self.assertEqual(seen_skills, set(c.skill_ids("vr_2")))
        self.assertEqual(seen_equipment, set(c.equipment_ids("vr_2")))
        self.assertEqual(seen_items, set(c.item_ids("vr_2")))


class BattleTests(unittest.TestCase):
    def test_all_255_skill_stages_execute_actual_effect(self):
        for skill in c.SKILLS.values():
            for level in range(1, 6):
                with self.subTest(skill=skill.code, level=level):
                    battle = battle_fixture(skill.code, level)
                    actor, enemy = battle.actors
                    actor.hp = 40
                    actor.statuses["slow"] = {"speed": -2, "expires": 8, "negative": True}
                    actor.dots["poison"] = [{"ticks": 3, "source": enemy.id}]
                    enemy.dots = {"poison": [{"ticks": 3, "source": actor.id} for _ in range(5)],
                                  "fire": [{"ticks": 2, "source": actor.id} for _ in range(5)]}
                    before = battle.to_dict()
                    updated = advance(battle, {"op": "skill", "skill": skill.id})
                    self.assertEqual(battle.to_dict(), before)
                    self.assertTrue(any(e["event"] == "skill" and e["skill"] == skill.id for e in updated.trace))
                    self.assertEqual(updated.actors[0].ready[skill.id], 1 + skill.at(level).cooldown + 1)
                    op = skill.at(level).op
                    if op == "charge":
                        self.assertIsNotNone(updated.actors[0].charge)
                        released = advance(updated, {"op": "release"})
                        self.assertIsNone(released.actors[0].charge)
                        self.assertTrue(any(e["event"] == "damage" and e["actor"] == actor.id for e in released.trace))
                    elif op == "clarity":
                        self.assertIsNone(updated.actors[0].delayed)
                        self.assertIn("clarity_success", updated.actors[0].statuses)
                    elif op == "heal":
                        self.assertGreater(updated.actors[0].hp, 40)
                    elif op == "cleanse":
                        self.assertFalse(updated.actors[0].dots["poison"])
                        self.assertGreater(updated.actors[0].hp, 40)
                    elif op in ("attack", "poison", "ignite", "venom_burst"):
                        self.assertLess(updated.actors[1].hp, enemy.hp)
                    elif op in ("shield", "mirror_shield"):
                        self.assertGreater(updated.actors[0].shield_total(), 0)
                    else:
                        self.assertTrue(updated.actors[0].statuses)

    def test_rejection_does_not_mutate_or_advance_rng(self):
        battle = battle_fixture("S10")
        battle.actors[0].energy = 0
        snapshot = battle.to_dict()
        with self.assertRaises(Rejection) as caught:
            advance(battle, {"op": "skill", "skill": c.SKILL_CODES["S10"]})
        self.assertEqual(caught.exception.reason, "insufficient_energy")
        self.assertEqual(battle.to_dict(), snapshot)

    def test_exact_cooldown_no_off_by_one(self):
        battle = battle_fixture("S07")
        skill = c.SKILL_CODES["S07"]
        battle = advance(battle, {"op": "skill", "skill": skill})
        self.assertEqual(battle.turn, 2)
        with self.assertRaises(Rejection) as caught:
            advance(battle, {"op": "skill", "skill": skill})
        self.assertEqual(caught.exception.reason, "skill_cooling_down")
        battle = advance(battle, {"op": "focus"})
        self.assertEqual(battle.turn, 3)
        advance(battle, {"op": "skill", "skill": skill})

    def test_dot_aggregate_resistance_and_independent_expiry(self):
        battle = battle_fixture()
        source, target = battle.actors
        target.resists["poison"] = 2500
        target.dots["poison"] = [{"ticks": n, "source": source.id} for n in (1, 2, 3)]
        battle.end_turn()
        self.assertEqual(target.hp, 996)
        self.assertEqual([d["ticks"] for d in target.dots["poison"]], [1, 2])

    def test_simultaneous_dot_death_is_pve_failure(self):
        battle = battle_fixture()
        for actor in battle.actors:
            actor.hp = 2
            actor.dots["poison"] = [{"ticks": 3, "source": battle.other(actor).id}]
        battle.end_turn()
        self.assertEqual(battle.result, "mutual_death")
        self.assertEqual([a.hp for a in battle.actors], [0, 0])

    def test_shield_expiry_order_and_total_cap(self):
        battle = battle_fixture()
        actor = battle.actors[0]
        battle.shield(actor, 10, "old")
        battle.turn = 2
        battle.shield(actor, 100, "new")
        self.assertEqual(actor.shield_total(), actor.stats()["max_hp"] // 2)
        battle.damage(battle.actors[1], actor, 12)
        self.assertEqual([s["source"] for s in actor.shields], ["new"])
        battle.turn = 4
        battle.end_turn()
        self.assertEqual(actor.shield_total(), 0)

    def test_shared_automatic_budgets(self):
        battle = battle_fixture()
        actor, enemy = battle.actors
        for _ in range(20):
            battle.shield(actor, 4, "extra", True)
            battle.energy(actor, 1, True)
            battle.chase(actor, enemy, 3)
        self.assertEqual(actor.budget["shield"], 12)
        self.assertLessEqual(actor.budget.get("energy", 0), 1)
        self.assertEqual(actor.budget["chase"], 6)

    def test_charge_uses_release_attack_and_frozen_level(self):
        battle = battle_fixture("S06", 1)
        skill = c.SKILL_CODES["S06"]
        battle = advance(battle, {"op": "skill", "skill": skill})
        battle.actors[0].skills[skill] = 5
        battle.actors[0].base["attack"] = 20
        updated = advance(battle, {"op": "release"})
        event = [e for e in updated.trace if e["event"] == "damage" and e["actor"] == "player"][-1]
        self.assertEqual(event["amount"], 60)

    def test_war_cry_covers_charge_release_and_dispel_does_not_retain_snapshot(self):
        battle = battle_fixture("S17")
        battle.actors[0].skills[c.SKILL_CODES["S06"]] = 1
        battle = advance(battle, {"op": "skill", "skill": c.SKILL_CODES["S17"]})
        battle = advance(battle, {"op": "skill", "skill": c.SKILL_CODES["S06"]})
        self.assertIn(c.SKILL_CODES["S17"], battle.actors[0].statuses)
        battle.actors[0].statuses.pop(c.SKILL_CODES["S17"])
        battle = advance(battle, {"op": "release"})
        damage = [e for e in battle.trace if e["event"] == "damage" and e["actor"] == "player"][-1]
        self.assertEqual(damage["amount"], 36)

    def test_cancel_charge_is_preemptive_guard_without_refund(self):
        battle = battle_fixture("S06")
        battle = advance(battle, {"op": "skill", "skill": c.SKILL_CODES["S06"]})
        ready = dict(battle.actors[0].ready)
        updated = advance(battle, {"op": "cancel"})
        self.assertIsNone(updated.actors[0].charge)
        self.assertEqual(updated.actors[0].ready, ready)
        self.assertTrue(any(e["event"] == "guard" for e in updated.trace))

    def test_hard_control_toughness_and_two_action_steady(self):
        battle = battle_fixture("S10")
        source, target = battle.actors
        target.toughness = 2
        self.assertEqual(battle.control(source, target, "stun", {}), "building")
        self.assertEqual(battle.control(source, target, "stun", {}), "applied")
        battle.execute(target, {"op": "attack"})
        self.assertEqual(target.steady, 2)
        self.assertEqual(battle.control(source, target, "ice", {}), "blocked")
        battle.execute(target, {"op": "attack"})
        self.assertEqual(target.steady, 1)

    def test_ice_break_before_next_action_and_one_chase(self):
        battle = battle_fixture("S12", 5)
        source, target = battle.actors
        battle.control(source, target, "ice", {"ice_break_damage": 5})
        battle.attack(source, target, {"coefficient": 5000, "segments": 2}, "test")
        self.assertNotIn("control", target.statuses)
        self.assertEqual(len([e for e in battle.trace if e.get("kind") == "chase"]), 1)
        self.assertEqual(target.statuses["slow"]["speed"], -2)

    def test_clarity_no_negative_no_success_and_multiple_cleans_only_once(self):
        battle = battle_fixture("S20", 5)
        actor = battle.actors[0]
        equip(actor, "guard_charm", 2)
        equip(actor, "clarity_mirror", 3)
        empty = advance(battle, {"op": "skill", "skill": c.SKILL_CODES["S20"]})
        self.assertNotIn("clarity_success", empty.actors[0].statuses)
        self.assertEqual(empty.actors[0].shield_total(), 0)
        actor.dots["poison"] = [{"ticks": 3, "source": "enemy"}]
        actor.dots["fire"] = [{"ticks": 2, "source": "enemy"}]
        actor.energy = 2
        actor.statuses["slow"] = {"speed": -3, "expires": 10, "negative": True}
        updated = advance(battle, {"op": "skill", "skill": c.SKILL_CODES["S20"]})
        self.assertEqual(updated.actors[0].shield_total(), 10)
        self.assertEqual(updated.actors[0].budget["energy"], 1)

    def test_double_hit_equipment_only_once(self):
        battle = battle_fixture("S09", 5)
        actor, target = battle.actors
        equip(actor, "corrosion_needle")
        equip(actor, "spore_coat", 1)
        updated = advance(battle, {"op": "skill", "skill": c.SKILL_CODES["S09"]})
        self.assertEqual(len(updated.actors[1].dots["poison"]), 1)
        shields = [e for e in updated.trace if e["event"] == "shield" and e.get("source") == "vr_eq_spore_coat"]
        self.assertEqual([e["amount"] for e in shields], [3])
        direct = [e for e in updated.trace if e["event"] == "damage" and e.get("kind") == "direct" and e["actor"] == actor.id]
        self.assertEqual(len(direct), 2)

    def test_reflection_hp_basis_shield_and_one_double_hit_reaction(self):
        battle = battle_fixture("S31", 5)
        defender, attacker = battle.actors
        defender.hp = 60
        battle.buff(defender, c.SKILL_CODES["S31"], dict(c.SKILLS[c.SKILL_CODES["S31"]].at(5).params), 3)
        battle.shield(defender, 10, "shield")
        attacker.base["attack"] = 20
        battle.attack(attacker, defender, {"coefficient": 10000, "segments": 2}, "enemy")
        reflections = [e for e in battle.trace if e.get("kind") == "reflect"]
        self.assertEqual(len(reflections), 1)
        self.assertEqual(reflections[0]["amount"], (2 * (20 - 4) - 10) * 3500 // 10000)

    def test_fatal_reflection_can_mutual_kill_no_heal_or_counter(self):
        battle = battle_fixture("S31", 5)
        defender, attacker = battle.actors
        defender.hp, attacker.hp = 5, 1
        attacker.base["attack"] = 100
        battle.buff(defender, c.SKILL_CODES["S31"], dict(c.SKILLS[c.SKILL_CODES["S31"]].at(5).params), 3)
        equip(defender, "riposte_armor", 1)
        battle.attack(attacker, defender, {"coefficient": 10000}, "enemy")
        battle.check_death()
        self.assertEqual(battle.result, "mutual_death")
        self.assertEqual(defender.shield_total(), 0)
        self.assertFalse(any(e.get("kind") == "riposte" for e in battle.trace))

    def test_riposte_reflect_share_20_and_do_not_recurse(self):
        battle = battle_fixture("S31", 5)
        defender, attacker = battle.actors
        defender.base["attack"] = 100
        attacker.base["attack"] = 30
        for actor in (defender, attacker):
            battle.buff(actor, c.SKILL_CODES["S31"], dict(c.SKILLS[c.SKILL_CODES["S31"]].at(5).params), 3)
            battle.buff(actor, c.SKILL_CODES["S22"], dict(c.SKILLS[c.SKILL_CODES["S22"]].at(5).params), 3)
        battle.attack(attacker, defender, {"coefficient": 10000}, "enemy")
        self.assertEqual(defender.budget["reaction"], 20)
        self.assertEqual(len([e for e in battle.trace if e.get("kind") in ("reflect", "riposte")]), 2)
        self.assertNotIn("reflect", attacker.budget)

    def test_shield_fully_blocks_reflection(self):
        battle = battle_fixture("S31")
        defender, attacker = battle.actors
        battle.buff(defender, c.SKILL_CODES["S31"], dict(c.SKILLS[c.SKILL_CODES["S31"]].at(1).params), 3)
        battle.shield(defender, 20, "shield")
        battle.attack(attacker, defender, {"coefficient": 10000}, "enemy")
        self.assertFalse(any(e.get("kind") == "reflect" for e in battle.trace))

    def test_retreat_rates_are_turn_not_attempt(self):
        observed = []
        for turn in range(1, 8):
            battle = battle_fixture()
            battle.turn = turn
            updated = advance(battle, {"op": "retreat"})
            observed.append([e["probability"] for e in updated.trace if e["event"] == "retreat"][-1])
            if turn >= 6:
                self.assertEqual(updated.result, "skipped")
        self.assertEqual(observed, [1000, 3000, 5000, 7000, 9000, 10000, 10000])

    def test_boss_regroup_retains_all_cursors_and_resumes_pending_dot_once(self):
        battle = battle_fixture()
        battle.tier = "stage_boss"
        battle.turn = 6
        battle.actors[1].dots["poison"] = [{"ticks": 3, "source": "player"}]
        battle.actors[1].hp = 100
        battle.actors[0].ready["some_skill"] = 10
        updated = advance(battle, {"op": "retreat"})
        self.assertEqual(updated.phase, "end_turn_pending")
        self.assertEqual(updated.actors[1].hp, 100)
        self.assertEqual(updated.turn, 6)
        restored = Battle.from_dict(json.loads(json.dumps(updated.to_dict())))
        resumed = resume_boss(restored)
        self.assertEqual(resumed.turn, 7)
        self.assertEqual(resumed.actors[1].hp, 98)
        self.assertEqual(resumed.actors[0].ready["some_skill"], 10)
        self.assertEqual(resumed.turns_committed, 1)
        with self.assertRaises(Rejection):
            resume_boss(resumed)

    def test_boss_pending_dot_can_win_without_extra_turn(self):
        battle = battle_fixture()
        battle.tier, battle.turn = "stage_boss", 6
        battle.actors[1].hp = 2
        battle.actors[1].dots["poison"] = [{"ticks": 3, "source": "player"}]
        battle = advance(battle, {"op": "retreat"})
        resumed = resume_boss(battle)
        self.assertEqual(resumed.result, "won")
        self.assertEqual(resumed.turn, 6)

    def test_potions_all_six_scale_floor_and_full_reject(self):
        actor = dummy("player", 94)
        for item in c.ITEMS.values():
            if item.op != "recover":
                continue
            actor.items = {item.id: 1}
            actor.hp, actor.energy = 1, 0
            amount = recovery_amount(actor, item.id)
            self.assertEqual(amount, max(1, actor.stats()["max_" + item.params["target"]] * item.params["bp"] // 10000))
            result = use_noncombat_item(actor, item.id)
            self.assertEqual(getattr(result, item.params["target"]) - getattr(actor, item.params["target"]), amount)
            setattr(actor, item.params["target"], actor.stats()["max_" + item.params["target"]])
            with self.assertRaises(Rejection) as caught:
                use_noncombat_item(actor, item.id)
            self.assertEqual(caught.exception.reason, "consumable_target_full")
            self.assertEqual(actor.items[item.id], 1)

    def test_every_functional_item_has_effect_and_no_upper_stat_heal(self):
        for item in c.ITEMS.values():
            if item.op == "recover":
                continue
            with self.subTest(item=item.id):
                actor = dummy("player", 94)
                actor.items[item.id] = 1
                actor.hp = 20
                actor.next_effects = {"poison": {"count": 2}, "weakness": {"bp": 2000, "turns": 2}}
                if item.op in ("interrupt", "shield_sunder"):
                    with self.assertRaises(Rejection) as caught:
                        use_noncombat_item(actor, item.id)
                    self.assertEqual(caught.exception.reason, "consumable_battle_only")
                    self.assertEqual(actor.items[item.id], 1)
                    continue
                used = use_noncombat_item(actor, item.id)
                self.assertEqual(used.items[item.id], 0)
                self.assertEqual(used.hp, 20)
                if item.op == "permanent":
                    self.assertGreater(used.stats()[item.params["stat"]], actor.stats()[item.params["stat"]])
                elif item.op in ("cleanse", "antidote"):
                    self.assertNotIn("poison", used.next_effects)
                else:
                    self.assertIn(item.id, used.next_effects)

    def test_battle_item_consumes_only_action_and_hard_control_does_not_spend(self):
        battle = battle_fixture()
        actor, enemy = battle.actors
        actor.items["vr_it_hp_25"] = 2
        actor.hp = 30
        updated = advance(battle, {"op": "item", "item": "vr_it_hp_25"})
        self.assertEqual(updated.actors[0].items["vr_it_hp_25"], 1)
        self.assertFalse(any(e["event"] == "damage" and e["actor"] == "player" for e in updated.trace))
        enemy.base["speed"] = 1000
        battle.order = [1, 0]
        battle.enemy_action = {"op": "attack", "energy": 0, "params": {"coefficient": 1000, "control": "stun"}}
        updated = advance(battle, {"op": "item", "item": "vr_it_hp_25"})
        self.assertEqual(updated.actors[0].items["vr_it_hp_25"], 2)

    def test_stats_caps_gear_grade_and_finish_does_not_heal(self):
        actor = identity_fighter("vr_id_thorn", "player")
        for slot, suffix in enumerate(("star_spear", "charge_robe", "star_ring", "guard_charm", "charge_stone")):
            equip(actor, suffix, slot, "xian")
        raw = actor.stats()["equipment_raw"]
        self.assertGreater(raw["attack"], 0)
        self.assertLessEqual(actor.stats()["attack"] - 12, 10)
        actor.hp, actor.energy = 13, 1
        result = finish_actor(actor)
        self.assertEqual((result.hp, result.energy), (13, 1))

    def test_pvp_auto_is_finite_inventory_replay_and_shared_engine(self):
        left = identity_fighter("vr_id_bulwark", "left")
        right = identity_fighter("vr_id_mirror", "right")
        left.skills.update({c.SKILL_CODES[s]: 5 for s in ("S31", "S22", "S21")})
        right.skills.update({c.SKILL_CODES[s]: 5 for s in ("S09", "S25", "S26")})
        left.items = {"vr_it_hp_35": 1, "vr_it_cleanse": 1, "vr_it_fury": 1}
        right.items = {"vr_it_hp_25": 1, "vr_it_energy_35": 1, "vr_it_ward": 1}
        battle = new_battle("pvp", left, right, RandomStreams("auto"), mode="pvp")
        snapshots = []
        while battle.phase != "terminal":
            snapshots.append(battle.to_dict())
            battle = automatic_turn(battle)
        self.assertLessEqual(battle.turn, 30)
        self.assertIn(battle.result, ("won", "loss", "draw"))
        for snapshot in snapshots:
            restored = Battle.from_dict(json.loads(json.dumps(snapshot)))
            self.assertEqual(automatic_turn(restored).to_dict(), automatic_turn(Battle.from_dict(snapshot)).to_dict())
        for actor in battle.actors:
            used = [e["item"] for e in battle.trace if e["event"] == "item_used" and e["actor"] == actor.id]
            self.assertEqual(len(used), len(set(used)))
            self.assertTrue(all(count >= 0 for count in actor.items.values()))


if __name__ == "__main__":
    unittest.main()
