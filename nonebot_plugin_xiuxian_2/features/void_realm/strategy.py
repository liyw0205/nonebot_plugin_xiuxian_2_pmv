"""Finite automatic policies; they choose actions, never implement effects."""

from .battle import Battle, cleanable, recovery_amount, validate_item
from .content import ITEMS, SKILLS
from .schemas import Rejection

STRATEGIES = ("balanced", "aggressive", "defensive")


def automatic_action(battle: Battle, index: int, skill_order=None, item_order=None,
                     strategy="balanced") -> dict:
    if strategy not in STRATEGIES:
        raise Rejection("pvp_strategy_invalid", strategy)
    actor, target = battle.actors[index], battle.actors[1 - index]
    if "control" in actor.statuses:
        return {"op": "wait"}
    if actor.charge:
        return {"op": "release"}
    skill_order = list(skill_order or actor.skills)
    item_order = list(item_order or actor.items)
    hp_threshold = {"balanced": 5000, "aggressive": 2500, "defensive": 6500}[strategy]
    stats = actor.stats()
    available = []
    for item_id in item_order:
        try:
            validate_item(actor, item_id, target=target)
        except Rejection:
            continue
        available.append(item_id)
    for item_id in available:
        item = ITEMS[item_id]
        if item.op == "recover" and item.params["target"] == "hp":
            missing = stats["max_hp"] - actor.hp
            if (actor.hp * 10000 <= stats["max_hp"] * hp_threshold and missing >= recovery_amount(actor, item_id)) or actor.hp * 4 <= stats["max_hp"]:
                return {"op": "item", "item": item_id}
    for item_id in ("vr_it_antidote", "vr_it_cleanse", "vr_it_clear_eye"):
        if item_id not in available:
            continue
        kinds = ("poison", "fire") if item_id == "vr_it_antidote" else ("mirage",) if item_id == "vr_it_clear_eye" else ("poison", "fire", "mirage", "weakness")
        if cleanable(actor, kinds):
            return {"op": "item", "item": item_id}
    first_cost = next((battle.skill_cost(actor, SKILLS[s].at(actor.skills[s]).energy)
                       for s in skill_order if s in actor.skills and battle.turn >= actor.ready.get(s, 0)
                       and SKILLS[s].at(actor.skills[s]).energy > 0), 0)
    if actor.energy <= 2 and first_cost > actor.energy:
        for item_id in available:
            item = ITEMS[item_id]
            if item.op == "recover" and item.params["target"] == "energy" and stats["max_energy"] - actor.energy >= recovery_amount(actor, item_id):
                return {"op": "item", "item": item_id}
    for item_id in available:
        op = ITEMS[item_id].op
        if (op == "interrupt" and battle.order[0] == index or
                op == "shield_sunder" and target.shield_total() >= 6):
            return {"op": "item", "item": item_id}
    if battle.turn <= 3:
        for item_id in available:
            item = ITEMS[item_id]
            if item.op == "shield" and stats["max_hp"] // 2 - actor.shield_total() < 6:
                continue
            if item.op == "discount" and not first_cost:
                continue
            if item.op in ("permanent", "shield", "buff", "discount"):
                return {"op": "item", "item": item_id}
    for skill_id in skill_order:
        if skill_id not in actor.skills:
            continue
        stage = SKILLS[skill_id].at(actor.skills[skill_id])
        p = stage.params
        if stage.op == "heal" and not (actor.hp * 10000 <= stats["max_hp"] * 6000 and stats["max_hp"] - actor.hp >= p["heal"]
                or p.get("clean_dot_count") and cleanable(actor, ("poison", "fire"))
                or p.get("clean_count") and cleanable(actor)):
            continue
        if stage.op == "cleanse" and not cleanable(actor):
            continue
        if stage.op == "clarity" and (not cleanable(actor) or actor.delayed):
            continue
        if stage.op in ("buff", "riposte", "reflect", "eagle_eye", "energy_flow") and skill_id in actor.statuses:
            continue
        if stage.op in ("shield", "mirror_shield") and stats["max_hp"] // 2 - actor.shield_total() < 6:
            continue
        if stage.op == "poison" and len(target.dots["poison"]) >= 6:
            continue
        action = {"op": "skill", "skill": skill_id}
        try:
            battle.validate_action(actor, action)
        except Rejection:
            continue
        return action
    return {"op": "attack"}


def automatic_turn(battle: Battle, left_config=None, right_config=None):
    from .battle import advance
    left = automatic_action(battle, 0, **(left_config or {}))
    right = automatic_action(battle, 1, **(right_config or {}))
    return advance(battle, left, right)
