import json
import unittest
from collections import Counter

from tests.test_void_realm_rules import dummy
from tests.test_void_realm_run import at_node, step
from nonebot_plugin_xiuxian_2.features.void_realm import content as c
from nonebot_plugin_xiuxian_2.features.void_realm.battle import Battle, SKILL_OPS, advance, new_battle
from nonebot_plugin_xiuxian_2.features.void_realm.descriptions import event_summary
from nonebot_plugin_xiuxian_2.features.void_realm.map import enemy_fighter
from nonebot_plugin_xiuxian_2.features.void_realm.randomness import RandomStreams
from nonebot_plugin_xiuxian_2.features.void_realm.schemas import Rejection
from nonebot_plugin_xiuxian_2.features.void_realm.themes import ROUTE_THEMES


class ThemeContentTests(unittest.TestCase):
    def test_theme_enemy_and_event_references_are_actual_distinct_definitions(self):
        self.assertEqual(Counter(e.kind for e in c.ENEMIES.values()), {"normal": 18, "elite": 8, "boss": 10})
        self.assertEqual(len(c.EVENTS), 22)
        self.assertEqual(len({theme.boss for theme in ROUTE_THEMES.values()}), 10)
        for theme in ROUTE_THEMES.values():
            self.assertTrue(all(c.ENEMIES[key].kind == "normal" for key in theme.normals))
            self.assertTrue(all(c.ENEMIES[key].kind == "elite" for key in theme.elites))
            self.assertEqual(c.ENEMIES[theme.boss].kind, "boss")
            self.assertEqual({c.EVENTS[key].kind for key in theme.events}, {"encounter", "accident"})
        for enemy in c.ENEMIES.values():
            for intent in (*enemy.intents, *enemy.phase_intents):
                self.assertIn(intent.op, SKILL_OPS | {"release"})
                p = dict(intent.params)
                self.assertLessEqual(p.get("poison", 0), 6)
                self.assertLessEqual(p.get("fire", 0), 5)
                self.assertLessEqual(p.get("segments", 1), 2)
                self.assertLessEqual(p.get("pierce", 0), 8000)
            self.assertLessEqual(max(enemy.poison_resist, enemy.fire_resist), 5000)

    def test_new_boss_phase_switch_is_real_persisted_and_not_reversed_by_healing(self):
        for key in c.enemy_ids("vr_3"):
            enemy = c.ENEMIES[key]
            if enemy.kind != "boss" or not enemy.phase_intents:
                continue
            with self.subTest(enemy=key):
                actor = dummy("player", hp=10000, attack=1, speed=100)
                battle = new_battle("phase-" + key, actor, enemy_fighter(key, 1, 10, "stage_boss", "enemy"),
                                    RandomStreams("phase"), enemy_definition=key, tier="stage_boss")
                self.assertEqual(battle.enemy_action["name"], enemy.intents[0].name)
                battle.damage(battle.actors[0], battle.actors[1], (battle.actors[1].stats()["max_hp"] + 1) // 2)
                battle = advance(battle, {"op": "guard"})
                self.assertEqual(battle.actors[1].battle_counts["boss_phase_two"], 1)
                saved = json.loads(json.dumps(battle.to_dict()))
                restored = Battle.from_dict(saved)
                self.assertEqual(restored.to_dict(), saved)
                self.assertEqual(restored.enemy_intents(), enemy.phase_intents)
                restored.actors[1].hp = restored.actors[1].stats()["max_hp"]
                self.assertEqual(restored.enemy_intents(), enemy.phase_intents)
                while restored.actors[1].charge:
                    restored = advance(restored, {"op": "guard"})
                restored.actors[1].energy = 6
                restored.intent_index = 0
                self.assertEqual(restored.plan_enemy()["name"], enemy.phase_intents[0].name)
                self.assertEqual(sum(row["event"] == "boss_phase" for row in restored.trace), 1)

    def test_new_enemy_intents_execute_in_both_phases_under_shared_caps(self):
        for key in set(c.ENEMIES) - set(c.V2_ENEMY_IDS):
            enemy = c.ENEMIES[key]
            for low in (False, True) if enemy.phase_intents else (False,):
                with self.subTest(enemy=key, phase_two=low):
                    battle = new_battle("intents-" + key, dummy("player", hp=10000, attack=1, speed=100),
                                        enemy_fighter(key, 1, 10 if enemy.kind == "boss" else 4, enemy.kind, "enemy"),
                                        RandomStreams("intents"), enemy_definition=key)
                    target = battle.actors[1]
                    if low:
                        target.hp //= 2
                        battle.enemy_intents()
                        battle.enemy_action = battle.plan_enemy()
                    seen = set()
                    for _ in range(10):
                        seen.add(battle.enemy_action["name"])
                        battle = advance(battle, {"op": "wait" if "control" in battle.actors[0].statuses else "guard"})
                        if battle.phase == "terminal":
                            break
                        target = battle.actors[1]
                        self.assertLessEqual(len(target.dots["poison"]), 6)
                        self.assertLessEqual(len(target.dots["fire"]), 5)
                        self.assertLessEqual(target.shield_total(), target.stats()["max_hp"] // 2)
                    self.assertGreaterEqual(len(seen), 2)

    def test_phase_change_keeps_prior_charge_intent_and_parameters(self):
        key = "vr_b_thunder"
        battle = new_battle("charged-phase", dummy("player", hp=10000, attack=1, speed=100),
                            enemy_fighter(key, 1, 10, "stage_boss", "enemy"),
                            RandomStreams("phase-charge"), enemy_definition=key, tier="stage_boss")
        battle = advance(battle, {"op": "guard"})
        actor = battle.actors[1]
        old_charge = json.loads(json.dumps(actor.charge))
        old_intent = dict(battle.enemy_action)
        battle.damage(battle.actors[0], actor, (actor.stats()["max_hp"] + 1) // 2)
        self.assertEqual(battle.enemy_action, old_intent)
        self.assertEqual(actor.charge, old_charge)
        restored = Battle.from_dict(json.loads(json.dumps(battle.to_dict())))
        planned = restored.plan_enemy()
        self.assertEqual(planned, {"op": "release", "name": "天雷蓄·释放"})
        self.assertEqual(restored.actors[1].charge["params"]["coefficient"], 24000)

    def test_theme_events_report_real_effects_and_failed_take_rolls_back_cost(self):
        for key in set(c.EVENTS) - set(c.V2_EVENTS):
            event = c.EVENTS[key]
            for index, option in enumerate(event.options, 1):
                with self.subTest(event=key, choice=index):
                    self.assertTrue(event_summary(option))
                    run = at_node(event.kind, key)
                    run.actor.next_effects["weakness"] = {"bp": 1000, "turns": 2}
                    before = run.to_dict()
                    updated = step(run, "event" if event.kind == "encounter" else "accident", choice=index,
                                   equipment=run.actor.equipment[0]["id"])
                    self.assertEqual(run.to_dict(), before)
                    p = dict(option.params)
                    if p.get("hp_cost_bp"):
                        self.assertLess(updated.actor.hp, run.actor.hp)
                    if p.get("energy_cost_bp"):
                        self.assertLess(updated.actor.energy, run.actor.energy)
                    if option.op == "nothing":
                        self.assertEqual(updated.coin, run.coin)
                        self.assertEqual(updated.actor.hp, run.actor.hp)
                    if updated.phase == "reward":
                        updated.books = [{"id": str(i), "definition": "vr_sk_thorn"} for i in range(6)]
                        updated.equipment_bag = [dict(updated.actor.equipment[0], id=str(i)) for i in range(12)]
                        updated.actor.items = {"vr_it_hp_25": 12}
                        frozen = updated.to_dict()
                        with self.assertRaises(Rejection) as caught:
                            step(updated, "take", choice=1)
                        self.assertEqual(caught.exception.reason, "inventory_full")
                        self.assertEqual(updated.to_dict(), frozen)


if __name__ == "__main__":
    unittest.main()
