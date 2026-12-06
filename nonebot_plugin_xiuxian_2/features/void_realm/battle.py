"""One deterministic battle engine for PVE and automatic PVP.

Public transitions copy input first: rejected choices cannot spend resources,
advance cursors or partially mutate a caller's saved state.
"""

from copy import deepcopy
from dataclasses import dataclass, field
from hashlib import sha256

from .content import ENEMIES, EQUIPMENT, IDENTITIES, ITEMS, SKILLS
from .schemas import Fighter, Rejection
from .randomness import RandomStreams

SKILL_OPS = frozenset({"attack", "shield", "charge", "poison", "ignite", "venom_burst",
                       "buff", "clarity", "heal", "riposte", "eagle_eye", "mirror_shield",
                       "energy_flow", "reflect", "cleanse"})
ITEM_OPS = frozenset({"recover", "permanent", "shield", "buff", "cleanse", "clear_eye",
                      "antidote", "discount", "interrupt", "shield_sunder"})
EQUIPMENT_MECHANICS = frozenset({
    "none", "attack_poison", "attack_fire", "second_hit_damage", "charge_pierce",
    "slow_damage", "poison_shield", "ignite_shield", "riposte", "charge_shield",
    "slow_shield", "start_shield", "poison_damage", "ignite_damage", "both_hit_energy",
    "clarity_shield", "interrupt_energy", "clarity_energy", "heal_extra", "ember_shield",
    "crit_damage", "miss_shield", "release_energy",
    "mixed_dot_energy", "slow_double_chase", "charge_riposte",
    "poison_consume_chase", "fire_consume_chase", "slow_control_chase", "interrupt_chase",
    "dispel_chase", "shield_hit_chase", "miss_mark_poison", "marked_double_chase",
    "dot_cleanse_shield", "shield_break_guard", "control_block_shield", "charge_release_shield",
    "miss_cleanse", "low_hp_guard", "cleanse_energy", "cleanse_chase", "heal_shield",
    "heal_overflow_energy", "mark_energy", "mark_consume_shield", "control_energy",
    "interrupt_fire", "mixed_hit_chase", "item_recover_shield",
    "shield_consume_energy",
})
NEGATIVE_ORDER = ("control", "mirage", "poison", "fire", "weakness", "slow", "mark")


def retreat_probability(turn):
    return min(10000, 1000 + 2000 * (turn - 1))


def recovery_amount(actor: Fighter, item_id: str) -> int:
    item = ITEMS[item_id]
    maximum = actor.stats()["max_" + item.params["target"]]
    return max(1, maximum * item.params["bp"] // 10000)


def cleanable(actor: Fighter, kinds=NEGATIVE_ORDER) -> list[str]:
    return [
        k for k in kinds if bool(actor.dots[k] if k in ("poison", "fire") else actor.statuses.get(k))
    ]


def validate_item(actor: Fighter, item_id: str, in_battle: bool = True, target: Fighter | None = None) -> None:
    if item_id not in ITEMS:
        raise Rejection("consumable_definition_invalid", item_id)
    if actor.items.get(item_id, 0) <= 0:
        raise Rejection("consumable_missing", item_id)
    item = ITEMS[item_id]
    p = item.params
    if item.op in ("interrupt", "shield_sunder"):
        if not in_battle or target is None:
            raise Rejection("consumable_battle_only", item_id)
        if item.op == "interrupt" and not target.charge:
            raise Rejection("consumable_target_not_charging", target.id)
        if item.op == "shield_sunder" and not target.shield_total():
            raise Rejection("consumable_target_has_no_shield", target.id)
    elif item.op == "recover":
        if getattr(actor, p["target"]) >= actor.stats()["max_" + p["target"]]:
            raise Rejection("consumable_target_full", p["target"])
    elif item.op == "permanent":
        if actor.permanent.get(p["stat"], 0) >= p["cap"]:
            raise Rejection("effect_cap_reached", item_id)
    elif item.op in ("cleanse", "antidote"):
        kinds = NEGATIVE_ORDER if item.op == "cleanse" else ("poison", "fire")
        available = cleanable(actor, kinds) if in_battle else [k for k in kinds if k in actor.next_effects]
        if not available:
            raise Rejection("consumable_no_cleanable_status", item_id)
    elif item.op == "shield" and in_battle and actor.shield_total() >= actor.stats()["max_hp"] // 2:
        raise Rejection("effect_cap_reached", "shield")
    elif item.op == "clear_eye":
        if "mirage" not in actor.statuses and (item_id in actor.statuses or item_id in actor.next_effects):
            raise Rejection("effect_already_active", item_id)
    elif item_id in actor.statuses or item_id in actor.next_effects:
        raise Rejection("effect_already_active", item_id)


@dataclass
class Battle:
    id: str
    actors: list[Fighter]
    rng: RandomStreams
    mode: str = "pve"
    tier: str = "normal"
    stage: int = 1
    enemy_definition: str = ""
    turn: int = 1
    phase: str = "turn_start"
    intent_index: int = 0
    enemy_action: dict = field(default_factory=dict)
    enemy_advanced_turn: int = 0
    order: list[int] = field(default_factory=list)
    result: str = ""
    turns_committed: int = 0
    trace: list[dict] = field(default_factory=list)

    def to_dict(self):
        return {"id": self.id, "actors": [a.to_dict() for a in self.actors],
                "rng": {"seed": self.rng.seed, "cursors": dict(self.rng.cursors)},
                **{k: deepcopy(getattr(self, k)) for k in (
                    "mode", "tier", "stage", "enemy_definition", "turn", "phase", "intent_index",
                    "enemy_action", "enemy_advanced_turn", "order", "result", "turns_committed", "trace")}}

    @classmethod
    def from_dict(cls, value):
        data = deepcopy(value)
        data["actors"] = [Fighter.from_dict(a) for a in data["actors"]]
        data["rng"] = RandomStreams(**data["rng"])
        return cls(**data)

    def log(self, actor, event, **details):
        if len(self.trace) >= 4096:
            raise Rejection("battle_event_budget_exceeded", self.id)
        self.trace.append({"turn": self.turn, "actor": actor.id, "event": event, **details})

    def once(self, actor, key):
        if actor.turn_counts.get(key, 0):
            return False
        actor.turn_counts[key] = 1
        return True

    def energy(self, actor, amount, automatic=False):
        if actor.hp <= 0:
            return 0
        if automatic:
            amount = min(amount, 1 - actor.budget.get("energy", 0))
        effective = max(0, min(amount, actor.stats()["max_energy"] - actor.energy))
        actor.energy += effective
        if automatic:
            actor.budget["energy"] = actor.budget.get("energy", 0) + effective
        if effective:
            self.log(actor, "energy", amount=effective, automatic=automatic)
        return effective

    def shield(self, actor, amount, source, automatic=False, **metadata):
        if actor.hp <= 0:
            return 0
        if automatic:
            amount = min(amount, 12 - actor.budget.get("shield", 0))
        effective = max(0, min(amount, actor.stats()["max_hp"] // 2 - actor.shield_total()))
        if effective:
            actor.shields.append({"amount": effective, "expires": self.turn + 2,
                                  "source": source, **metadata})
            self.log(actor, "shield", amount=effective, source=source)
        if automatic:
            actor.budget["shield"] = actor.budget.get("shield", 0) + effective
        if effective and actor.identity and IDENTITIES[actor.identity].passive == "first_shield" and not actor.battle_counts.get("first_shield"):
            actor.battle_counts["first_shield"] = 1
            self.shield(actor, 5, "first_shield", True)
        return effective

    def heal(self, actor, amount, skill=False):
        if actor.hp <= 0:
            return 0
        effective = max(0, min(amount, actor.stats()["max_hp"] - actor.hp))
        actor.hp += effective
        if effective:
            self.log(actor, "heal", amount=effective, skill=skill)
            if skill:
                self.gear(actor, self.other(actor), {"heal": True, "heal_overflow": amount > effective})
        return effective

    def other(self, actor):
        return self.actors[1] if actor is self.actors[0] else self.actors[0]

    def buff(self, actor, source, params, turns, negative=False):
        actor.statuses[source] = {**params, "expires": self.turn + turns - 1, "negative": negative}
        self.log(actor, "status", source=source)

    def slow(self, target, amount, turns):
        old = target.statuses.get("slow", {})
        target.statuses["slow"] = {"speed": -max(amount, -old.get("speed", 0)),
                                   "expires": max(self.turn + turns - 1, old.get("expires", 0)), "negative": True}
        return True

    def weakness(self, target, bp, turns=2):
        old = target.statuses.get("weakness", {})
        target.statuses["weakness"] = {"attack_bp": -max(bp, -old.get("attack_bp", 0)),
                                       "expires": max(self.turn + turns - 1, old.get("expires", 0)), "negative": True}

    def dot(self, source, target, kind, count, ticks=None):
        limit, default_ticks = (6, 3) if kind == "poison" else (5, 2)
        effective = min(count, limit - len(target.dots[kind]))
        for _ in range(effective):
            target.dots[kind].append({"ticks": ticks or default_ticks, "source": source.id})
        if effective:
            self.log(target, "dot_added", kind=kind, amount=effective)
        if effective and kind == "poison" and source.identity and IDENTITIES[source.identity].passive == "first_poison" and not source.battle_counts.get("first_poison"):
            source.battle_counts["first_poison"] = 1
            self.dot(source, target, kind, 1, ticks)
        return effective

    def mirage(self, source, target, weakness=0):
        if target.mirage_guard or "mirage" in target.statuses or "vr_it_clear_eye" in target.statuses:
            return False
        self.buff(target, "mirage", {"source": source.id, "miss_weakness": weakness}, 2, True)
        return True

    def interrupt(self, target):
        if target.charge is None:
            return False
        target.charge = None
        target.interrupted_turn = self.turn
        self.log(target, "charge_interrupted")
        if self.mode == "pve" and target is self.actors[1] and self.enemy_action.get("op") == "release":
            self.advance_intent()
        self.gear(target, self.other(target), {"interrupted": True})
        return True

    def control(self, source, target, kind, params):
        if target.steady or kind in target.immune or "control" in target.statuses:
            self.gear(target, source, {"control_blocked": True})
            return "blocked"
        target.break_points += 1
        target.break_turn = self.turn
        if target.break_points < target.toughness:
            return "building"
        target.break_points = 0
        target.statuses["control"] = {"kind": kind, "source": source.id, "negative": True,
                                       "defense": params.get("stone_defense", 4) if kind == "petrify" else 0,
                                       "ice_break_damage": params.get("ice_break_damage", 0)}
        self.interrupt(target)
        self.log(target, "controlled", kind=kind)
        self.gear(source, target, {"control_applied": True})
        return "applied"

    def clear_control(self, actor):
        status = actor.statuses.pop("control", None)
        if status is not None:
            actor.steady = 2
        return status

    def cleanse(self, actor, count, kinds=NEGATIVE_ORDER, notify=True):
        removed = []
        for kind in cleanable(actor, kinds)[:count]:
            if kind in ("poison", "fire"):
                actor.dots[kind].clear()
            elif kind == "control":
                self.clear_control(actor)
            else:
                actor.statuses.pop(kind, None)
                if kind == "mirage":
                    actor.mirage_guard = 1
            removed.append(kind)
        if removed:
            self.log(actor, "cleanse", kinds=removed)
            if notify:
                self.gear(actor, self.other(actor), {"cleanse": True, "dot_cleanse": bool(set(removed) & {"poison", "fire"})})
        return removed

    def spend_shield(self, actor, amount, *, notify=True):
        spent = 0
        for shield in sorted(actor.shields, key=lambda s: s["expires"]):
            take = min(max(0, amount - spent), shield["amount"])
            shield["amount"] -= take
            spent += take
        actor.shields[:] = [s for s in actor.shields if s["amount"] > 0]
        if spent and notify:
            self.log(actor, "shield_spent", amount=spent)
        return spent

    def stance(self, actor, op, strength):
        choices = [(key, value) for key, value in actor.statuses.items()
                   if key in SKILLS and SKILLS[key].at(1).op == op]
        return max(choices, key=lambda row: (row[1].get(strength, 0), row[0]), default=("", None))

    def consume_mark(self, actor, target, mark, events):
        if not mark or mark["source"] != actor.id or not events.get("direct_hp"):
            return
        if mark.get("requires_dot") and not (events["poison_before"] or events["fire_before"]):
            return
        target.statuses.pop("mark", None)
        self.log(actor, "mark_consumed", target=target.id)
        self.chase(actor, target, mark.get("chase", 0))
        self.energy(actor, mark.get("energy", 0), True)
        self.shield(actor, mark.get("shield", 0), "mark", True)
        if mark.get("slow") and target.hp > 0:
            events["slow"] = self.slow(target, mark["slow"], 2)
        events["mark_consumed"] = True

    def damage(self, source, target, amount, kind="direct", shield_breaks=None):
        remaining = max(0, amount)
        for shield in sorted(target.shields, key=lambda s: s["expires"]):
            absorbed = min(remaining, shield["amount"])
            remaining -= absorbed
            shield["amount"] -= absorbed
            if absorbed and shield["amount"] == 0 and shield_breaks is not None and shield.get("mirror"):
                shield_breaks.append(deepcopy(shield))
        target.shields[:] = [s for s in target.shields if s["amount"] > 0]
        hp_loss = min(target.hp, remaining)
        target.hp -= hp_loss
        if hp_loss:
            source.metrics["damage_hp"] = source.metrics.get("damage_hp", 0) + hp_loss
            if kind == "poison":
                source.metrics["poison_hp"] = source.metrics.get("poison_hp", 0) + hp_loss
        self.log(source, "damage", target=target.id, amount=amount, hp_loss=hp_loss, kind=kind)
        if hp_loss and target.hp > 0 and self.mode == "pve" and target is self.actors[1]:
            self.enemy_intents()
        return hp_loss

    def chase(self, source, target, amount):
        effective = max(0, min(amount, 6 - source.budget.get("chase", 0)))
        if effective and source.hp > 0 and target.hp > 0:
            source.budget["chase"] = source.budget.get("chase", 0) + effective
            self.damage(source, target, effective, "chase")

    def gear(self, source, target, events):
        for instance in source.equipment:
            if instance is None or source.hp <= 0:
                continue
            definition = EQUIPMENT[instance["definition"]]
            mechanic = definition.mechanic
            key = "equipment/" + definition.id
            amount = None
            event = None
            if mechanic == "attack_poison" and events.get("hit") and target.hp > 0:
                event = "poison"
            elif mechanic == "attack_fire" and events.get("hit") and events.get("fire_before") and target.hp > 0:
                event = "fire"
            elif mechanic == "second_hit_damage" and events.get("second_hp"):
                event, amount = "chase", 3
            elif mechanic == "crit_damage" and events.get("crit_hp"):
                event, amount = "chase", 3
            elif mechanic == "poison_shield" and events.get("poison_added"):
                event, amount = "shield", 3
            elif mechanic == "ignite_shield" and events.get("fire_consumed"):
                event, amount = "shield", 4
            elif mechanic == "charge_shield" and events.get("charge_start") and source.battle_counts.get(key, 0) < 2:
                event, amount = "shield", 8
            elif mechanic == "slow_shield" and events.get("slow"):
                event, amount = "shield", 4
            elif mechanic == "start_shield" and events.get("battle_start") and not source.battle_counts.get(key):
                event, amount = "shield", 2
            elif mechanic == "both_hit_energy" and events.get("both_hit"):
                event, amount = "energy", 1
            elif mechanic == "clarity_shield" and events.get("clarity"):
                event, amount = "shield", 6
            elif mechanic == "clarity_energy" and events.get("clarity"):
                event, amount = "energy", 1
            elif mechanic == "interrupt_energy" and events.get("interrupted") and not source.battle_counts.get(key):
                event, amount = "energy", 1
            elif mechanic == "heal_extra" and events.get("heal"):
                event, amount = "heal", 3
            elif mechanic == "ember_shield" and (events.get("fire_consumed") or events.get("reflect")):
                event, amount = "shield", 2
            elif mechanic == "miss_shield" and events.get("enemy_miss"):
                event, amount = "shield", 3
            elif mechanic == "release_energy" and events.get("release_hit"):
                event, amount = "energy", 1
            elif mechanic == "mixed_dot_energy" and target.hp > 0 and (
                    events.get("fire_consumed") and target.dots["poison"]
                    or events.get("poison_consumed") and target.dots["fire"]):
                event, amount = "energy", 1
            elif mechanic == "slow_double_chase" and events.get("slow_before") and events.get("both_hit") and events.get("second_hp"):
                event, amount = "chase", 3
            elif mechanic == "charge_riposte" and events.get("charge_start"):
                event = "riposte"
            elif mechanic == "poison_consume_chase" and events.get("poison_consumed"):
                event, amount = "chase", 3
            elif mechanic == "fire_consume_chase" and events.get("fire_consumed"):
                event, amount = "chase", 3
            elif mechanic == "slow_control_chase" and events.get("slow_before") and events.get("control_progress"):
                event, amount = "chase", 3
            elif mechanic == "interrupt_chase" and events.get("interrupt_success"):
                event, amount = "chase", 3
            elif mechanic == "dispel_chase" and events.get("dispel"):
                event, amount = "chase", 3
            elif mechanic == "shield_hit_chase" and events.get("shield_before") and events.get("direct_hp"):
                event, amount = "chase", 3
            elif mechanic == "miss_mark_poison" and events.get("mirage_before") and events.get("hit") and target.hp > 0:
                event = "poison"
            elif mechanic == "marked_double_chase" and events.get("mark_before") and events.get("both_hit") and events.get("second_hp"):
                event, amount = "chase", 3
            elif mechanic == "dot_cleanse_shield" and events.get("dot_cleanse"):
                event, amount = "shield", 4
            elif mechanic == "shield_break_guard" and events.get("shield_broken"):
                event, amount = "guard", 1000
            elif mechanic == "control_block_shield" and events.get("control_blocked"):
                event, amount = "shield", 4
            elif mechanic == "charge_release_shield" and events.get("release_hit"):
                event, amount = "shield", 4
            elif mechanic == "miss_cleanse" and events.get("enemy_miss") and cleanable(source):
                event = "cleanse"
            elif (mechanic == "low_hp_guard" and events.get("received_hp") and not source.battle_counts.get(key)
                  and source.hp * 10000 <= source.stats()["max_hp"] * 3500):
                event, amount = "guard", 1500
            elif mechanic == "cleanse_energy" and events.get("cleanse"):
                event, amount = "energy", 1
            elif mechanic == "cleanse_chase" and events.get("cleanse"):
                event, amount = "chase", 3
            elif mechanic == "heal_shield" and events.get("heal"):
                event, amount = "shield", 3
            elif mechanic == "heal_overflow_energy" and events.get("heal_overflow"):
                event, amount = "energy", 1
            elif mechanic == "mark_energy" and events.get("mark_added"):
                event, amount = "energy", 1
            elif mechanic == "mark_consume_shield" and events.get("mark_consumed"):
                event, amount = "shield", 4
            elif mechanic == "control_energy" and events.get("control_applied"):
                event, amount = "energy", 1
            elif mechanic == "interrupt_fire" and events.get("interrupt_success") and target.hp > 0:
                event = "fire"
            elif mechanic == "mixed_hit_chase" and events.get("poison_before") and events.get("fire_before") and events.get("direct_hp"):
                event, amount = "chase", 3
            elif mechanic == "item_recover_shield" and events.get("item_recover"):
                event, amount = "shield", 4
            elif mechanic == "shield_consume_energy" and events.get("shield_consumed"):
                event, amount = "energy", 1
            if event and self.once(source, key):
                source.battle_counts[key] = source.battle_counts.get(key, 0) + 1
                if event in ("poison", "fire"):
                    added = self.dot(source, target, event, 1)
                    if event == "poison" and added:
                        events["poison_added"] = True
                elif event == "shield":
                    self.shield(source, amount, definition.id, True)
                elif event == "energy":
                    self.energy(source, amount, True)
                elif event == "chase":
                    self.chase(source, target, amount)
                elif event == "heal":
                    self.heal(source, amount)
                elif event == "riposte":
                    self.buff(source, definition.id, {"coefficient": 5000}, 2)
                elif event == "guard":
                    self.buff(source, definition.id, {"reduction": amount}, 2)
                elif event == "cleanse":
                    self.cleanse(source, 1, notify=False)

    def advance_intent(self):
        if self.enemy_advanced_turn != self.turn:
            intents = self.enemy_intents()
            if self.actors[1].battle_counts.pop("boss_phase_pending", 0):
                self.intent_index = 0
            else:
                self.intent_index = (self.intent_index + 1) % len(intents)
            self.enemy_advanced_turn = self.turn

    def enemy_intents(self):
        enemy, actor = ENEMIES[self.enemy_definition], self.actors[1]
        if enemy.phase_intents:
            if actor.hp * 2 <= actor.stats()["max_hp"] and not actor.battle_counts.get("boss_phase_two"):
                actor.battle_counts["boss_phase_two"] = 1
                actor.battle_counts["boss_phase_pending"] = 1
                self.log(actor, "boss_phase", phase=2)
            if actor.battle_counts.get("boss_phase_two"):
                return enemy.phase_intents
        return enemy.intents

    def plan_enemy(self):
        actor = self.actors[1]
        intents = self.enemy_intents()
        if actor.battle_counts.pop("boss_phase_pending", 0):
            self.intent_index = 0
        intent = intents[self.intent_index % len(intents)]
        if actor.charge:
            return {"op": "release", "name": actor.charge.get("release_name", "蓄力释放" if ENEMIES[self.enemy_definition].phase_intents else intent.name)}
        if intent.op == "release" or actor.energy < intent.energy:
            return {"op": "attack", "name": "普攻", "energy": 0, "params": {"coefficient": 10000}}
        p = dict(intent.params)
        if intent.op == "shield" and ENEMIES[self.enemy_definition].kind == "boss":
            if self.enemy_definition == "vr_b_gate" and actor.hp * 2 < actor.stats()["max_hp"] and not actor.battle_counts.get("low_hp_shield"):
                p["shield"] = 18
            p["shield"] += 4 * (self.stage - 1)
        return {"op": intent.op, "energy": intent.energy, "params": p, "name": intent.name}

    def start_turn(self):
        if self.phase != "turn_start":
            return
        for actor in self.actors:
            actor.turn_counts.clear()
            actor.budget.clear()
            self.energy(actor, 2)
            if self.turn == 1 and actor.identity and IDENTITIES[actor.identity].passive == "first_speed":
                self.buff(actor, "first_speed", {"speed": 2}, 1)
            if actor.delayed:
                delayed = actor.delayed
                if delayed["turn"] <= self.turn:
                    actor.delayed = None
                    p = dict(SKILLS[delayed["skill"]].at(delayed["level"]).params)
                    if self.cleanse(actor, p["clean_count"]):
                        self.buff(actor, "clarity_success", {"attack_bp": p["attack_bp"]}, 2)
                        self.shield(actor, p.get("success_shield", 0), delayed["skill"], True)
                        self.gear(actor, self.other(actor), {"clarity": True})
            for source, effect in list(actor.next_effects.items()):
                actor.next_effects.pop(source)
                if source in ITEMS:
                    self.item_effect(actor, source)
                elif source == "poison":
                    self.dot(self.other(actor), actor, "poison", effect["count"])
                elif source == "fire":
                    self.dot(self.other(actor), actor, "fire", effect["count"])
                elif source == "weakness":
                    self.weakness(actor, effect["bp"], effect["turns"])
            if self.turn == 1:
                self.gear(actor, self.other(actor), {"battle_start": True})
            if self.turn - actor.break_turn >= 2:
                actor.break_points = 0
            if self.turn >= 9 and (self.mode == "pvp" or actor is self.actors[1]):
                bp = min(5000, ((self.turn - 9) // 2 + 1) * 1000)
                self.buff(actor, "erosion", {"attack_bp": bp}, 1)
        if self.check_death():
            return
        speeds = [a.stats()["speed"] for a in self.actors]
        if speeds[0] == speeds[1]:
            first = 0 if self.mode == "pve" else (int.from_bytes(
                sha256((self.rng.seed + "/tie").encode()).digest(), "big") % 2 + self.turn - 1) % 2
        else:
            first = 0 if speeds[0] > speeds[1] else 1
        self.order = [first, 1 - first]
        if self.mode == "pve":
            self.enemy_action = self.plan_enemy()
        self.phase = "await_action"

    def validate_action(self, actor, action):
        op = action.get("op")
        if "control" in actor.statuses:
            if op != "wait":
                raise Rejection("actor_controlled", actor.id)
            return
        if actor.charge:
            if op not in ("release", "cancel"):
                raise Rejection("charge_release_required", actor.id)
            return
        if op in ("attack", "guard", "focus"):
            return
        if op == "retreat" and self.mode == "pve":
            return
        if op == "item":
            validate_item(actor, action.get("item", ""), target=self.other(actor))
            return
        if op != "skill":
            raise Rejection("battle_action_invalid", str(op))
        skill_id = action.get("skill", "")
        if skill_id not in actor.skills:
            raise Rejection("skill_not_learned", skill_id)
        if action.get("level", actor.skills[skill_id]) != actor.skills[skill_id]:
            raise Rejection("skill_source_level_changed", skill_id)
        skill = SKILLS[skill_id].at(actor.skills[skill_id])
        if self.turn < actor.ready.get(skill_id, 0):
            raise Rejection("skill_cooling_down", skill_id)
        if self.skill_cost(actor, skill.energy) > actor.energy:
            raise Rejection("insufficient_energy", skill_id)
        if skill.op in ("ignite", "venom_burst") and not self.other(actor).dots["fire" if skill.op == "ignite" else "poison"]:
            raise Rejection("skill_target_has_no_layers", skill_id)
        if skill.op == "heal" and actor.hp == actor.stats()["max_hp"] and not (
                skill.params.get("clean_dot_count") and cleanable(actor, ("poison", "fire"))
                or skill.params.get("clean_count") and cleanable(actor)):
            raise Rejection("healing_target_full", skill_id)
        if skill.op == "cleanse" and not cleanable(actor):
            raise Rejection("skill_no_cleanable_status", skill_id)

    def skill_cost(self, actor, energy):
        discount = max((s.get("discount", 0) for s in actor.statuses.values()), default=0)
        return max(1, energy - discount) if energy else 0

    def consume_discount(self, actor):
        for key in [k for k, v in actor.statuses.items() if "discount" in v]:
            actor.statuses.pop(key)

    def item_effect(self, actor, item_id):
        item = ITEMS[item_id]
        p = dict(item.params)
        if item.op == "recover":
            amount = recovery_amount(actor, item_id)
            if p["target"] == "hp":
                effective = self.heal(actor, amount)
            else:
                effective = self.energy(actor, amount)
            if effective:
                self.gear(actor, self.other(actor), {"item_recover": True})
        elif item.op == "permanent":
            actor.permanent[p["stat"]] = min(p["cap"], actor.permanent.get(p["stat"], 0) + p["amount"])
        elif item.op == "shield":
            self.shield(actor, p["shield"], item_id)
        elif item.op == "buff":
            self.buff(actor, item_id, {k: v for k, v in p.items() if k != "turns"}, p["turns"])
        elif item.op == "cleanse":
            self.cleanse(actor, p["clean_count"])
        elif item.op == "antidote":
            self.cleanse(actor, 2, ("poison", "fire"))
        elif item.op == "clear_eye":
            self.cleanse(actor, 1, ("mirage",))
            self.buff(actor, item_id, {"immune_mirage": 1}, p["turns"])
        elif item.op == "discount":
            self.buff(actor, item_id, {"discount": p["discount"]}, p["turns"])
        elif item.op == "interrupt":
            target = self.other(actor)
            if self.interrupt(target):
                self.gear(actor, target, {"interrupt_success": True})
        elif item.op == "shield_sunder":
            target = self.other(actor)
            removed = self.spend_shield(target, p["remove_shield"], notify=False)
            self.log(actor, "shield_sunder", target=target.id, amount=removed)
        else:
            raise Rejection("item_effect_unavailable", item_id)

    def execute(self, actor, action, automatic=False):
        target = self.other(actor)
        if "control" in actor.statuses:
            self.clear_control(actor)
            self.log(actor, "action_skipped", reason="hard_control")
            return
        if actor.interrupted_turn == self.turn:
            self.log(actor, "action_skipped", reason="charge_interrupted")
            return
        try:
            self.validate_action(actor, action) if self.mode != "pve" or actor is self.actors[0] else None
        except Rejection as exc:
            item = ITEMS.get(action.get("item")) if action.get("op") == "item" else None
            tactical = item is not None and item.op in ("interrupt", "shield_sunder")
            if tactical:
                self.log(actor, "action_skipped", reason=exc.reason, subject=exc.subject, fallback_attack=automatic)
            if automatic:
                action = {"op": "attack"}
            else:
                if not tactical:
                    self.log(actor, "action_skipped", reason="action_condition_lost")
                return
        op = action["op"]
        if op in ("guard", "cancel", "wait"):
            self.log(actor, "guard" if op != "wait" else "action_skipped")
        elif op == "focus":
            self.energy(actor, 3)
        elif op == "retreat":
            probability = retreat_probability(self.turn)
            success = self.rng.below(f"{self.id}/{self.turn}/retreat", 10000) < probability
            self.log(actor, "retreat", probability=probability, success=success)
            if success:
                if self.tier == "stage_boss":
                    if self.enemy_advanced_turn != self.turn:
                        self.actors[1].charge = None if self.enemy_action["op"] == "release" else self.actors[1].charge
                        self.advance_intent()
                    self.phase = "end_turn_pending"
                else:
                    self.result, self.phase = "skipped", "terminal"
        elif op == "item":
            actor.items[action["item"]] -= 1
            self.log(actor, "item_used", item=action["item"])
            self.item_effect(actor, action["item"])
        elif op == "release":
            charge = actor.charge
            actor.charge = None
            if charge:
                p = dict(charge["params"])
                if actor.identity and IDENTITIES[actor.identity].passive == "first_release" and not actor.battle_counts.get("first_release"):
                    actor.battle_counts["first_release"] = 1
                    p["coefficient"] += 1000
                self.attack(actor, target, p, charge["source"], True)
                if self.mode == "pve" and actor is self.actors[0]:
                    actor.metrics["charge_hits"] = actor.metrics.get("charge_hits", 0) + int(actor.turn_counts.get("release_hit", 0))
                    if charge.get("level") == 5 and actor.turn_counts.get("release_hit"):
                        actor.metrics["l5_charge_hits"] = actor.metrics.get("l5_charge_hits", 0) + 1
        elif op == "skill":
            skill_id = action["skill"]
            level = actor.skills[skill_id]
            skill = SKILLS[skill_id].at(level)
            cost = self.skill_cost(actor, skill.energy)
            actor.energy -= cost
            if skill.energy:
                self.consume_discount(actor)
            actor.ready[skill_id] = self.turn + skill.cooldown + 1
            self.log(actor, "skill", skill=skill_id, level=level, cost=cost)
            if level == 5 and "毒" in SKILLS[skill_id].tags:
                actor.metrics["l5_poison_used"] = actor.metrics.get("l5_poison_used", 0) + 1
            self.effect(actor, target, skill.op, dict(skill.params), skill_id, level)
        else:
            energy = action.get("energy", 0)
            actor.energy -= energy
            self.effect(actor, target, op, action.get("params", {"coefficient": 10000}), "enemy_intent" if actor is self.actors[1] else "basic", 1)
            if (op == "charge" and actor is self.actors[1] and self.mode == "pve"
                    and ENEMIES[self.enemy_definition].phase_intents):
                actor.charge["release_name"] = action.get("name", "蓄力") + "·释放"
            if self.mode == "pve" and actor is self.actors[1] and self.enemy_definition == "vr_b_gate" and op == "shield" and actor.hp * 2 < actor.stats()["max_hp"]:
                actor.battle_counts["low_hp_shield"] = 1
        if self.mode == "pve" and actor is self.actors[1]:
            self.advance_intent()
        if actor.steady:
            actor.steady -= 1
        if actor.mirage_guard:
            actor.mirage_guard -= 1

    def effect(self, actor, target, op, p, source, level):
        if op == "attack":
            self.attack(actor, target, p, source)
        elif op == "charge":
            actor.charge = {"source": source, "level": level, "params": dict(p)}
            self.log(actor, "charge_start", source=source, level=level)
            self.shield(actor, p.get("start_shield", 0), source, True)
            self.gear(actor, target, {"charge_start": True})
        elif op in ("shield", "mirror_shield"):
            self.shield(actor, p["shield"], source, mirror=op == "mirror_shield",
                        break_defense=p.get("break_defense", 0), source_level=level)
            if p.get("defense"):
                self.buff(actor, source, {"defense": p["defense"]}, p.get("turns", 2))
            if p.get("reduction"):
                self.buff(actor, source, {"reduction": p["reduction"]}, p["turns"])
            if p.get("clean_slow"):
                self.cleanse(actor, 1, ("slow",))
            if p.get("clean_weakness"):
                self.cleanse(actor, 1, ("weakness",))
        elif op == "poison":
            if self.dot(actor, target, "poison", p["poison"], p.get("poison_ticks")):
                self.shield(actor, p.get("poison_shield", 0), source, True)
                self.gear(actor, target, {"poison_added": True})
            if p.get("fire"):
                self.dot(actor, target, "fire", p["fire"])
            if target.dots["poison"] and target.dots["fire"]:
                self.shield(actor, p.get("mixed_shield", 0), source, True)
        elif op in ("ignite", "venom_burst"):
            kind = "fire" if op == "ignite" else "poison"
            layers = target.dots[kind]
            count = min(p["consume"], len(layers))
            consume = count
            if op == "ignite" and actor.identity and IDENTITIES[actor.identity].passive == "first_ignite" and not actor.battle_counts.get("first_ignite"):
                actor.battle_counts["first_ignite"] = 1
                consume -= 1
            layers.sort(key=lambda s: s["ticks"])
            del layers[:consume]
            raw = count * p["per_layer"]
            if kind == "fire" and actor.equipped("ignite_damage"):
                raw += min(4, count)
            self.damage(actor, target, self.resisted(target, raw, kind), kind)
            if consume >= p.get("shield_threshold", 999):
                self.shield(actor, p.get("consume_shield", 0), source, True)
            if consume >= p.get("heal_threshold", 999) and target.hp > 0:
                self.heal(actor, p.get("consume_heal", 0), True)
            if consume and target.hp > 0:
                if p.get("convert_fire_cap"):
                    self.dot(actor, target, "fire", min(consume, p["convert_fire_cap"]))
                if p.get("consume_weakness"):
                    self.weakness(target, p["consume_weakness"])
                if p.get("consume_slow"):
                    self.slow(target, p["consume_slow"], 2)
                if p.get("consume_control"):
                    self.control(actor, target, p["consume_control"], p)
            self.gear(actor, target, {"fire_consumed": consume > 0 and kind == "fire",
                                      "poison_consumed": consume > 0 and kind == "poison"})
        elif op == "buff":
            self.buff(actor, source, {k: v for k, v in p.items() if k in ("attack_bp", "defense", "speed")}, p["turns"])
            self.shield(actor, p.get("extra_shield", 0), source, True)
        elif op == "clarity":
            actor.delayed = {"turn": self.turn + 1, "skill": source, "level": level}
        elif op == "heal":
            effective = self.heal(actor, p["heal"], True)
            self.cleanse(actor, p.get("clean_dot_count", 0), ("poison", "fire"))
            self.cleanse(actor, p.get("clean_count", 0))
            if effective:
                self.energy(actor, p.get("heal_energy", 0), True)
        elif op == "cleanse":
            removed = self.cleanse(actor, p["clean_count"])
            if removed:
                self.heal(actor, len(removed) * p.get("heal_per_clean", 0), True)
                self.shield(actor, p.get("success_shield", 0), source, True)
                self.energy(actor, p.get("success_energy", 0), True)
        elif op in ("riposte", "reflect", "eagle_eye"):
            for key in list(actor.statuses):
                if key in SKILLS and SKILLS[key].at(1).op == op:
                    actor.statuses.pop(key)
            self.buff(actor, source, {k: v for k, v in p.items() if k != "turns"}, p["turns"])
        elif op == "energy_flow":
            self.energy(actor, p["energy"])
            self.buff(actor, source, {"discount": p["discount"]}, p["turns"])
            self.shield(actor, p.get("extra_shield", 0), source, True)
            self.cleanse(actor, p.get("clean_count", 0))
        else:
            raise Rejection("skill_effect_unavailable", source)

    def resisted(self, target, raw, kind):
        resistance = target.resists.get(kind, 0)
        return max(1, raw * (10000 - resistance) // 10000) if raw > 0 and resistance < 10000 else 0

    def attack(self, actor, target, p, source, release=False):
        stats = actor.stats()
        coefficient = p.get("coefficient", 10000)
        poison_before, fire_before = len(target.dots["poison"]), len(target.dots["fire"])
        shield_before = actor.shield_total()
        target_shield_before = target.shield_total()
        mark_before = target.statuses.get("mark")
        target_mirage = target.statuses.get("mirage")
        spent = 0
        if p.get("shield_spend"):
            spent = self.spend_shield(actor, p["shield_spend"])
            coefficient += spent * p["shield_coefficient"]
            if spent and p.get("spend_defense"):
                self.buff(actor, source, {"defense": p["spend_defense"]}, 2)
        pierce = p.get("pierce", 0)
        if poison_before >= p.get("poison_pierce_threshold", 999):
            pierce += p.get("conditional_pierce", 0)
        if release and actor.equipped("charge_pierce"):
            pierce += 2000
        eye_source, eye = self.stance(actor, "eagle_eye", "crit_bp")
        pierce = min(8000, pierce + (eye.get("pierce", 0) if eye else 0))
        if target.hp * 10000 <= target.stats()["max_hp"] * p.get("execute_hp_bp", -1):
            coefficient += p.get("execute_coefficient", 0)
        bonus = p.get("burning_bonus", 0) if fire_before else 0
        if actor.equipped("slow_damage") and "slow" in target.statuses:
            bonus += 1000
        bonus = min(3000, bonus)
        original_mirage = actor.statuses.get("mirage")
        hit_count, direct_hp, second_hp, crit_hp = 0, 0, 0, False
        events = {"poison_before": poison_before > 0, "fire_before": fire_before > 0,
                  "slow_before": "slow" in target.statuses, "shield_before": shield_before > 0,
                  "mark_before": bool(mark_before and mark_before["source"] == actor.id),
                  "shield_consumed": spent > 0,
                  "mirage_before": target_mirage is not None}
        breaks = []
        for segment in range(p.get("segments", 1)):
            if actor.hp <= 0 or target.hp <= 0:
                break
            key = f"{self.id}/{self.turn}/{actor.id}/{source}/{segment}"
            if original_mirage and self.rng.below(key + "/mirage", 10000) < 3000:
                self.log(actor, "miss", source=source, segment=segment)
                if original_mirage.get("miss_weakness") and not original_mirage.get("triggered"):
                    original_mirage["triggered"] = True
                    self.weakness(actor, original_mirage["miss_weakness"])
                if target.identity and IDENTITIES[target.identity].passive == "first_miss" and not target.battle_counts.get("first_miss"):
                    target.battle_counts["first_miss"] = 1
                    self.energy(target, 1, True)
                self.gear(target, actor, {"enemy_miss": True})
                continue
            hit_count += 1
            if p.get("remove_shield") and hit_count == 1:
                remove = p["remove_shield"]
                for shield in sorted(target.shields, key=lambda s: s["expires"]):
                    take = min(remove, shield["amount"])
                    shield["amount"] -= take
                    remove -= take
                target.shields[:] = [s for s in target.shields if s["amount"] > 0]
            if p.get("dispel") and hit_count == 1:
                candidates = sorted((k for k, s in target.statuses.items() if not s.get("negative") and k != "erosion" and (s.get("attack_bp", 0) > 0 or s.get("defense", 0) > 0)),
                                    key=lambda k: (-target.statuses[k].get("expires", 0), k))
                categories = set()
                removed = 0
                for k in candidates:
                    category = "attack" if target.statuses[k].get("attack_bp", 0) > 0 else "defense"
                    if category not in categories:
                        target.statuses.pop(k)
                        categories.add(category)
                        removed += 1
                    if removed >= p["dispel"]:
                        break
                if removed:
                    self.shield(actor, p.get("dispel_shield", 0), source, True)
                    self.energy(actor, p.get("dispel_energy", 0), True)
                    events["dispel"] = True
            critical = self.rng.below(key + "/crit", 10000) < stats["crit_bp"]
            raw = stats["attack"] * coefficient * (10000 + bonus) * (15000 if critical else 10000) // (10000 ** 3)
            defense = target.stats()["defense"] * (10000 - pierce) // 10000
            amount = max(1, raw - defense)
            reduction = min(6000, sum(s.get("reduction", 0) for s in target.statuses.values()))
            amount = max(1, amount * (10000 - reduction) // 10000)
            loss = self.damage(actor, target, amount, "direct", breaks)
            direct_hp += loss
            second_hp += loss if segment == 1 else 0
            crit_hp |= critical and loss > 0
            control = target.statuses.get("control")
            if control and control["kind"] == "ice":
                self.clear_control(target)
                self.slow(target, 2, 2)
                breaker = next(a for a in self.actors if a.id == control["source"])
                self.chase(breaker, target, control.get("ice_break_damage", 0))
        events["direct_hp"] = direct_hp > 0
        self.consume_mark(actor, target, mark_before, events)
        if hit_count and p.get("clean_on_hit"):
            self.cleanse(actor, p["clean_on_hit"])
        if hit_count and target.hp > 0:
            if p.get("poison"):
                events["poison_added"] = bool(self.dot(actor, target, "poison", p["poison"], p.get("poison_ticks")))
            if p.get("fire"):
                self.dot(actor, target, "fire", p["fire"])
            if p.get("slow"):
                events["slow"] = self.slow(target, p["slow"], p.get("slow_turns", 2))
                self.shield(actor, p.get("slow_shield", 0), source, True)
            if p.get("mirage"):
                if (p.get("mirage_convert_weakness") and target_mirage
                        and target_mirage["source"] == actor.id):
                    target.statuses.pop("mirage", None)
                    target.mirage_guard = 1
                    self.weakness(target, p["mirage_convert_weakness"])
                    self.energy(actor, p.get("mirage_convert_energy", 0), True)
                    self.log(actor, "mirage_converted", target=target.id)
                else:
                    self.mirage(actor, target, p.get("miss_weakness", 0))
            control_kind = p.get("control") or (p.get("slow_control") if events["slow_before"] else None)
            if control_kind:
                outcome = self.control(actor, target, control_kind, p)
                events["control_progress"] = outcome != "blocked"
                if outcome == "blocked":
                    self.shield(actor, p.get("immune_shield", 0), source, True)
                if outcome != "applied":
                    self.chase(actor, target, p.get("control_chase", 0))
            if p.get("defense_down"):
                self.buff(target, "defense_down", {"defense": -p["defense_down"]}, 2, True)
            if p.get("weakness"):
                self.weakness(target, p["weakness"])
            if p.get("interrupt") and self.interrupt(target):
                self.shield(actor, p.get("interrupt_shield", 0), source, True)
                self.energy(actor, p.get("interrupt_energy", 0), True)
                events["interrupt_success"] = True
                if p.get("interrupt_control"):
                    self.control(actor, target, p["interrupt_control"], p)
            if p.get("segments") == 2 and hit_count == 2 and p.get("both_hit_slow"):
                events["slow"] = self.slow(target, p["both_hit_slow"], 2)
            if p.get("mark") and target.hp > 0:
                self.buff(target, "mark", {"source": actor.id, "chase": p.get("mark_chase", 0),
                          "energy": p.get("mark_energy", 0), "shield": p.get("mark_shield", 0),
                          "slow": p.get("mark_slow", 0), "requires_dot": p.get("mark_requires_dot", 0)},
                          p["mark_turns"], True)
                self.log(actor, "mark_added", target=target.id)
                events["mark_added"] = True
        if p.get("siphon_bp") and direct_hp and actor.hp > 0:
            self.heal(actor, min(p["siphon_cap"], direct_hp * p["siphon_bp"] // 10000), True)
        if original_mirage is not None and actor.statuses.get("mirage") is original_mirage:
            actor.statuses.pop("mirage")
            actor.mirage_guard = 2
        if eye is not None:
            actor.statuses.pop(eye_source, None)
            if hit_count:
                self.shield(actor, eye.get("eye_hit_shield", 0), eye_source, True)
        events.update(hit=hit_count > 0, second_hp=second_hp > 0, crit_hp=crit_hp,
                      both_hit=p.get("segments") == 2 and hit_count == 2, release_hit=release and hit_count > 0)
        if release and hit_count:
            actor.turn_counts["release_hit"] = 1
            self.energy(actor, p.get("release_energy", 0), True)
        if events["both_hit"]:
            self.energy(actor, p.get("both_hit_energy", 0), True)
        self.gear(actor, target, events)
        self.gear(target, actor, {"received_hp": direct_hp > 0,
                                 "shield_broken": target_shield_before > 0 and target.shield_total() == 0 and hit_count > 0})
        for broken in breaks:
            if target.hp > 0:
                self.mirage(target, actor)
                if broken.get("break_defense"):
                    self.buff(target, "mirror_break", {"defense": broken["break_defense"]}, 2)
        self.reactions(target, actor, direct_hp, hit_count > 0)

    def reactions(self, defender, attacker, direct_hp, hit):
        reflection_source, reflection = self.stance(defender, "reflect", "reflect_bp")
        if reflection and direct_hp > 0 and not defender.budget.get("reflect"):
            bp = min(5000, reflection["reflect_bp"] + (500 if defender.equipped("riposte") else 0))
            amount = min(reflection["reflect_cap"], max(1, direct_hp * bp // 10000),
                         20 - defender.budget.get("reaction", 0))
            defender.budget["reflect"] = 1
            defender.budget["reaction"] = defender.budget.get("reaction", 0) + amount
            self.damage(defender, attacker, amount, "reflect")
            if defender.hp > 0:
                self.shield(defender, reflection.get("reaction_shield", 0), reflection_source, True)
                if reflection.get("reaction_fire") and attacker.hp > 0:
                    self.dot(defender, attacker, "fire", reflection["reaction_fire"])
                self.gear(defender, attacker, {"reflect": True})
        riposte_source, riposte = self.stance(defender, "riposte", "coefficient")
        charge_riposte = defender.statuses.get("vr_eq_return_star")
        coefficient = max(riposte.get("coefficient", 0) if riposte else 0,
                          charge_riposte.get("coefficient", 0) if charge_riposte else 0,
                          5000 if defender.equipped("riposte") else 0)
        if hit and defender.hp > 0 and attacker.hp > 0 and coefficient and not defender.budget.get("riposte"):
            amount = max(1, defender.stats()["attack"] * coefficient // 10000 - attacker.stats()["defense"])
            amount = min(amount, 20 - defender.budget.get("reaction", 0))
            if amount > 0:
                defender.budget["riposte"] = 1
                defender.budget["reaction"] = defender.budget.get("reaction", 0) + amount
                self.damage(defender, attacker, amount, "riposte")
                if charge_riposte:
                    defender.statuses.pop("vr_eq_return_star")
                if riposte:
                    defender.statuses.pop(riposte_source)
                    self.shield(defender, riposte.get("reaction_shield", 0), riposte_source, True)
                    if riposte.get("reaction_slow") and attacker.hp > 0:
                        self.slow(attacker, riposte["reaction_slow"], 2)

    def check_death(self):
        left, right = (a.hp <= 0 for a in self.actors)
        if left or right:
            self.result = "draw" if left and right else "loss" if left else "won"
            if self.mode == "pve" and self.result == "draw":
                self.result = "mutual_death"
            self.phase = "terminal"
            return True
        return False

    def end_turn(self):
        if self.check_death():
            return
        pending = []
        for target in self.actors:
            source = self.other(target)
            for kind, layers in target.dots.items():
                raw = len(layers) * (2 if kind == "poison" else 3)
                if kind == "poison" and len(layers) >= 4 and source.equipped("poison_damage"):
                    raw += 2
                if raw:
                    pending.append((source, target, self.resisted(target, raw, kind), kind))
        for source, target, amount, kind in pending:
            self.damage(source, target, amount, kind)
        if self.check_death():
            return
        for actor in self.actors:
            for layers in actor.dots.values():
                for layer in layers:
                    layer["ticks"] -= 1
                layers[:] = [s for s in layers if s["ticks"] > 0]
            actor.shields[:] = [s for s in actor.shields if s["expires"] > self.turn]
            for source in [k for k, s in actor.statuses.items() if s.get("expires", self.turn + 1) <= self.turn]:
                actor.statuses.pop(source)
                if source == "mirage":
                    actor.mirage_guard = 1
        limit = 30 if self.mode == "pvp" or "boss" in self.tier else 25 if "elite" in self.tier else 20
        if self.turn >= limit:
            if self.mode == "pvp":
                ratios = [a.hp * 10000 // a.stats()["max_hp"] for a in self.actors]
                self.result = "draw" if ratios[0] == ratios[1] else "won" if ratios[0] > ratios[1] else "loss"
            else:
                self.result = "erosion_loss"
            self.phase = "terminal"
        else:
            self.turn += 1
            self.phase = "turn_start"
            self.start_turn()


def new_battle(encounter_id, player: Fighter, enemy: Fighter, rng: RandomStreams,
               tier="normal", stage=1, enemy_definition="", mode="pve") -> Battle:
    battle = Battle(encounter_id, [deepcopy(player), deepcopy(enemy)], deepcopy(rng),
                    mode=mode, tier=tier, stage=stage, enemy_definition=enemy_definition)
    for actor in battle.actors:
        actor.statuses.clear()
        actor.dots = {"poison": [], "fire": []}
        actor.shields.clear()
        actor.ready.clear()
        actor.charge = actor.delayed = None
        actor.battle_counts.clear()
        actor.break_points = actor.break_turn = actor.steady = actor.mirage_guard = 0
        actor.interrupted_turn = 0
        actor.metrics.clear()
    battle.start_turn()
    return battle


def advance(battle: Battle, action: dict, opponent_action: dict | None = None) -> Battle:
    updated = deepcopy(battle)
    if updated.phase != "await_action":
        raise Rejection("battle_not_accepting_action", battle.id)
    actions = [deepcopy(action), deepcopy(opponent_action if updated.mode == "pvp" else updated.enemy_action)]
    updated.validate_action(updated.actors[0], actions[0])
    if updated.mode == "pvp":
        if actions[1] is None:
            raise Rejection("pvp_opponent_action_required")
        updated.validate_action(updated.actors[1], actions[1])
    for actor, chosen in zip(updated.actors, actions, strict=True):
        if chosen["op"] in ("guard", "cancel"):
            if chosen["op"] == "cancel":
                actor.charge = None
                chosen["op"] = "guard"
            updated.buff(actor, "guard", {"reduction": 3500}, 1)
    updated.turns_committed += 1
    for index in updated.order:
        updated.execute(updated.actors[index], actions[index], automatic=updated.mode == "pvp")
        if updated.phase in ("terminal", "end_turn_pending") or updated.check_death():
            break
    if updated.phase not in ("terminal", "end_turn_pending"):
        updated.end_turn()
    return updated


def resume_boss(battle: Battle) -> Battle:
    updated = deepcopy(battle)
    if updated.phase != "end_turn_pending" or updated.tier != "stage_boss":
        raise Rejection("boss_regroup_not_active", battle.id)
    updated.end_turn()
    return updated


def use_noncombat_item(actor: Fighter, item_id: str, saved_battle: Battle | None = None) -> Fighter:
    updated = deepcopy(actor)
    validate_item(updated, item_id, saved_battle is not None)
    item = ITEMS[item_id]
    updated.items[item_id] -= 1
    p = item.params
    if item.op == "recover":
        target = p["target"]
        setattr(updated, target, min(updated.stats()["max_" + target], getattr(updated, target) + recovery_amount(updated, item_id)))
    elif item.op == "permanent":
        updated.permanent[p["stat"]] = min(p["cap"], updated.permanent.get(p["stat"], 0) + p["amount"])
    elif item.op in ("cleanse", "antidote"):
        if saved_battle:
            temporary = deepcopy(saved_battle)
            temporary.actors[0] = updated
            temporary.cleanse(updated, p.get("clean_count", 2), NEGATIVE_ORDER if item.op == "cleanse" else ("poison", "fire"), notify=False)
        else:
            kinds = NEGATIVE_ORDER if item.op == "cleanse" else ("poison", "fire")
            for key in [k for k in kinds if k in updated.next_effects][:p.get("clean_count", 2)]:
                updated.next_effects.pop(key)
    else:
        if saved_battle and item.op == "clear_eye":
            updated.statuses.pop("mirage", None)
        updated.next_effects[item_id] = dict(p)
    return updated


def finish_actor(actor: Fighter) -> Fighter:
    updated = deepcopy(actor)
    updated.statuses.clear()
    updated.dots = {"poison": [], "fire": []}
    updated.shields.clear()
    updated.ready.clear()
    updated.charge = updated.delayed = None
    updated.battle_counts.clear()
    updated.turn_counts.clear()
    updated.budget.clear()
    updated.break_points = updated.break_turn = updated.steady = updated.mirage_guard = 0
    updated.interrupted_turn = 0
    return updated
