"""Small deterministic player policy, using only legal transitions and offers."""

from nonebot_plugin_xiuxian_2.features.void_realm.content import EQUIPMENT, GRADES, ITEMS, SKILLS, UPGRADE_COST, events_for
from nonebot_plugin_xiuxian_2.features.void_realm.schemas import Rejection
from nonebot_plugin_xiuxian_2.features.void_realm.run import new_run, transition
from nonebot_plugin_xiuxian_2.features.void_realm.strategy import automatic_action

PREFERRED = {
    "vr_id_thorn": ("vr_sk_regrowth", "vr_sk_poison_pool", "vr_sk_venom_burst"),
    "vr_id_ember": ("vr_sk_regrowth", "vr_sk_ignite", "vr_sk_fire_gale"),
    "vr_id_frost": ("vr_sk_regrowth", "vr_sk_void_slash", "vr_sk_riposte"),
    "vr_id_mirror": ("vr_sk_regrowth", "vr_sk_swallow", "vr_sk_siphon"),
    "vr_id_bulwark": ("vr_sk_regrowth", "vr_sk_thorn_mail", "vr_sk_riposte"),
    "vr_id_star": ("vr_sk_regrowth", "vr_sk_war_cry", "vr_sk_riposte"),
}


def gear_value(instance, actor):
    if instance is None:
        return 0
    item = EQUIPMENT[instance["definition"]]
    weight = {"attack": 5, "defense": 5, "max_hp": 0.8, "speed": 1, "crit_bp": 0.005}
    value = sum(amount * weight[k] for k, amount in item.stats.items()) * (0.8 + GRADES.index(instance["grade"]) * 0.2)
    value += sum(amount * weight[k] for k, amount in instance["affixes"][:(0, 1, 1, 2, 2)[GRADES.index(instance["grade"])]])
    compatible = {"attack_poison": "vr_sk_thorn", "poison_damage": "vr_sk_thorn", "poison_shield": "vr_sk_thorn",
                  "attack_fire": "vr_sk_ember", "ignite_damage": "vr_sk_ignite", "ignite_shield": "vr_sk_ignite",
                  "charge_pierce": "vr_sk_star_charge", "charge_shield": "vr_sk_star_charge", "release_energy": "vr_sk_star_charge",
                  "heal_extra": "vr_sk_regrowth", "riposte": "vr_sk_riposte"}
    return value + (8 if compatible.get(item.mechanic) in actor.skills else 0)


def slot_for(instance, actor):
    kind = EQUIPMENT[instance["definition"]].slot
    slots = [0] if kind == "weapon" else [1] if kind == "armor" else [2, 3, 4]
    same = [i for i in slots if actor.equipment[i] and actor.equipment[i]["definition"] == instance["definition"]]
    return same[0] if same else min(slots, key=lambda i: gear_value(actor.equipment[i], actor))


def choose(run, route="C"):
    actor = run.actor
    if run.phase == "battle":
        order = sorted(actor.skills, key=lambda s: (0 if SKILLS[s].at(actor.skills[s]).op == "heal" else 2 if SKILLS[s].at(actor.skills[s]).op in ("shield", "buff", "clarity") else 1))
        return "act", automatic_action(run.battle, 0, skill_order=order)
    if run.phase == "boss_regroup":
        return "resume_boss", {}
    for item, count in actor.items.items():
        if not count:
            continue
        definition = ITEMS[item]
        if definition.op == "permanent" and actor.permanent.get(definition.params["stat"], 0) < definition.params["cap"]:
            return "use", {"item": item}
        if definition.op == "recover" and definition.params["target"] == "hp":
            missing = actor.stats()["max_hp"] - actor.hp
            if missing >= max(1, actor.stats()["max_hp"] * definition.params["bp"] // 10000):
                return "use", {"item": item}
    for book in run.books:
        if book["definition"] in PREFERRED[actor.identity] and book["definition"] not in actor.skills and len(actor.skills) < 4:
            return "learn", {"book": book["id"]}
        if book["definition"] in actor.skills or len(actor.skills) >= 4:
            return "sell_book", {"book": book["id"]}
    for instance in run.equipment_bag:
        slot = slot_for(instance, actor)
        if gear_value(instance, actor) > gear_value(actor.equipment[slot], actor) + 0.01:
            return "equip", {"equipment": instance["id"], "slot": slot}
    if run.phase == "route":
        return "route", {"route": route}
    if run.phase == "branch":
        return "branch", {"side": "left"}
    if run.phase == "node":
        return "enter", {}
    if run.phase == "reward":
        candidates = []
        for index, offer in enumerate(run.node_state["offer"], 1):
            value = 0
            if offer["kind"] == "book":
                value = 80 if offer["definition"] in PREFERRED[actor.identity] and offer["definition"] not in actor.skills and len(actor.skills) < 4 else -1
            elif offer["kind"] == "equipment":
                instance = offer["instance"]
                value = (gear_value(instance, actor) - gear_value(actor.equipment[slot_for(instance, actor)], actor)) * 2
            elif offer["kind"] == "coin":
                value = offer["amount"] * 0.5
            elif offer["kind"] == "item":
                item = ITEMS[offer["definition"]]
                value = 30 if item.op == "recover" and item.params["target"] == "hp" or item.op == "permanent" else 6
            candidates.append((value, index, offer))
        _, index, offer = max(candidates, key=lambda c: c[:2])
        mode = "sell" if offer["kind"] == "book" and (offer["definition"] in actor.skills or len(actor.skills) >= 4) else "receive"
        if offer["kind"] == "equipment" and len(run.equipment_bag) >= 12:
            mode = "abandon"
        if offer["kind"] == "item" and sum(actor.items.values()) >= 12:
            mode = "abandon"
        return "take", {"choice": index, "mode": mode}
    if run.phase == "event":
        for skill, level in actor.skills.items():
            if level < min(5, run.stage + 2) and run.coin >= UPGRADE_COST[level] + 12:
                return "upgrade", {"skill": skill}
        if run.node_state.get("free_used"):
            return "leave", {}
        event = events_for(run.content_version)[run.node["event"]]
        for index, option in enumerate(event.options, 1):
            if option.op == "grade_up":
                for instance in actor.equipment:
                    if instance and GRADES.index(instance["grade"]) < (1 if run.stage == 1 and run.depth < 6 else run.stage + 1):
                        return "event", {"choice": index, "equipment": instance["id"]}
            if option.op in ("stage_potion", "supply", "theme_books", "coin"):
                return "event", {"choice": index}
        return "leave", {}
    if run.phase == "accident":
        event = events_for(run.content_version)[run.node["event"]]
        preferred = next((i for i, o in enumerate(event.options, 1) if o.op in ("coin", "item", "nothing", "equipment_offer")), 1)
        return "accident", {"choice": preferred}
    if run.phase == "shop":
        for instance in run.equipment_bag:
            if gear_value(instance, actor) <= gear_value(actor.equipment[slot_for(instance, actor)], actor) + 0.01:
                return "sell_equipment", {"equipment": instance["id"]}
        for row in run.node_state["stock"]:
            if not row["stock"] or row["price"] > run.coin:
                continue
            reward = row["reward"]
            if reward["kind"] == "book" and reward["definition"] in PREFERRED[actor.identity] and reward["definition"] not in actor.skills and len(actor.skills) < 4:
                return "buy", {"stock": row["id"]}
            if reward["kind"] == "equipment":
                instance = reward["instance"]
                if gear_value(instance, actor) - gear_value(actor.equipment[slot_for(instance, actor)], actor) >= 5 and run.coin >= row["price"] + 16:
                    return "buy", {"stock": row["id"]}
            if reward["kind"] == "item":
                item = ITEMS[reward["definition"]]
                if item.op == "recover" and item.params["target"] == "hp" and sum(actor.items.values()) < 12 and sum(n for i, n in actor.items.items() if ITEMS[i].op == "recover" and ITEMS[i].params["target"] == "hp") < 4:
                    return "buy", {"stock": row["id"]}
        return "leave", {}
    raise AssertionError(run.phase)


def play(seed, route="C", execute=None, initial=None):
    run = initial if initial else new_run("play-" + seed, "player", seed)[0]
    identity = run.actor.identity
    moves = []
    for _ in range(1200):
        if run.phase == "terminal":
            return run, moves, identity
        action, args = choose(run, route)
        moves.append({"stage": run.stage, "depth": run.depth, "phase": run.phase,
                      "hp": run.actor.hp, "coin": run.coin, "action": action, "args": args})
        try:
            run = execute(run, action, args) if execute else transition(run, action, args)[0]
        except Rejection as exc:
            raise AssertionError((exc.reason, moves[-1])) from exc
    raise AssertionError("player policy did not terminate")
