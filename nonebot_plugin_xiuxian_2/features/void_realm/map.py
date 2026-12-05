"""Three-round route templates and keyed offers shared by the application."""

from .content import (
    AFFIX_RANGES, CONTENT_VERSION, ENEMIES, EQUIPMENT, EVENTS, GRADE_WEIGHTS, GRADES,
    ITEMS, SKILLS, SKILL_CODES, STAGE_ATTACK_BP, STAGE_BOSSES, STAGE_HP_BP, THEMES,
    equipment_ids, themes_for,
)
from .schemas import Fighter, Rejection
from .randomness import RandomStreams

MAP_PROFILE = "three_routes_10_v1"
ROUTES = {
    "A": ("normal", "fortune", "normal", "accident", "shop", "elite", "encounter"),
    "B": ("normal", "normal", "fortune", "encounter", "elite", "shop", "accident"),
    "C": ("fortune", "encounter", "shop", "encounter", "risk_elite", "risk_elite", "route_boss"),
}
COMMON = ("elite", "encounter", "stage_boss")


def grade_limit(stage: int, depth: int) -> int:
    return 1 if stage == 1 and depth < 6 else stage + 1


def equipment_instance(rng: RandomStreams, key: str, definition: str, grade: str,
                       standard: bool = False) -> dict:
    if definition not in EQUIPMENT or grade not in GRADES:
        raise Rejection("equipment_definition_invalid", definition)
    if standard:
        slot = EQUIPMENT[definition].slot
        priorities = {"weapon": ("attack", "crit_bp"), "armor": ("defense", "max_hp"),
                      "accessory": ("max_hp", "speed")}[slot]
        values = {"attack": 1, "defense": 1, "max_hp": 4, "speed": 1, "crit_bp": 300}
        affixes = [[stat, values[stat]] for stat in priorities]
    else:
        pool = list(AFFIX_RANGES)
        affixes = []
        for index in range(2):
            stat = rng.choose(key + "/affix_kind", pool)
            pool.remove(stat)
            low, high = AFFIX_RANGES[stat]
            affixes.append([stat, low + rng.below(key + f"/affix_value/{index}", high - low + 1)])
    return {"id": key, "definition": definition, "grade": grade, "affixes": affixes}


def _theme_pick(rng, key, all_values, theme_values):
    return rng.choose(key + "/value", theme_values if rng.below(key + "/theme", 100) < 40 else all_values)


def reward_offer(rng: RandomStreams, key: str, stage: int, depth: int, tier: str,
                 theme: str, empty_accessory: bool = False, content_version=CONTENT_VERSION) -> list[dict]:
    _, skill_codes, equipment_suffixes = themes_for(content_version)[theme]
    equipment_pool = equipment_ids(content_version)
    skill = _theme_pick(rng, key + "/book", tuple(SKILLS), tuple(SKILL_CODES[c] for c in skill_codes))
    definition = _theme_pick(rng, key + "/equipment", equipment_pool,
                             tuple("vr_eq_" + e for e in equipment_suffixes))
    if empty_accessory and rng.below(key + "/empty_slot", 100) < 35:
        definition = rng.choose(key + "/accessory", tuple(e for e in equipment_pool if EQUIPMENT[e].slot == "accessory"))
    weights = list(GRADE_WEIGHTS[tier][stage - 1])
    if stage == 1 and depth < 6:
        weights[1] += weights[2]
        weights[2] = 0
    grade = rng.weighted(key + "/grade", GRADES, weights)
    equipment = equipment_instance(rng, key + "/equipment_instance", definition, grade)
    from .content import REWARD_COINS
    coins = REWARD_COINS.get(tier, 16)
    if rng.below(key + "/supply_or_coin", 2) == 0:
        third = {"kind": "coin", "amount": coins}
    else:
        third = {"kind": "item", "definition": rng.choose(key + "/item", tuple(ITEMS)), "amount": 1}
    return [{"kind": "book", "definition": skill, "amount": 1},
            {"kind": "equipment", "instance": equipment}, third]


def make_map(rng: RandomStreams, content_version=CONTENT_VERSION) -> dict[str, list[dict]]:
    result = {}
    for stage in range(1, 4):
        nodes = []
        for route, kinds in ROUTES.items():
            for depth, kind in enumerate(kinds, 1):
                branches = ("left", "right") if route in ("A", "B") and depth in (2, 6) else ("",)
                for side in branches:
                    key = f"s{stage}/{route}/{depth}/{side}"
                    theme = ("thorn" if route == "A" else "mirror" if route == "B" else "star")
                    if side == "right":
                        theme = "ember" if route == "A" else "star"
                    node = {"id": key, "route": route, "depth": depth, "side": side,
                            "kind": kind, "theme": theme}
                    _freeze_node(rng, node, stage, content_version)
                    nodes.append(node)
        for depth, kind in enumerate(COMMON, 8):
            node = {"id": f"s{stage}/common/{depth}", "route": "common", "depth": depth,
                    "side": "", "kind": kind, "theme": rng.choose(f"map/{stage}/{depth}/theme", tuple(THEMES))}
            _freeze_node(rng, node, stage, content_version)
            nodes.append(node)
        result[str(stage)] = nodes
    return result


def _freeze_node(rng, node, stage, content_version):
    key, kind = node["id"], node["kind"]
    if kind in ("normal", "elite", "risk_elite"):
        pool = [e.id for e in ENEMIES.values() if e.kind == ("normal" if kind == "normal" else "elite")
                and (content_version != "vr_1" or e.id != "vr_e_reaver")]
        node["enemy"] = rng.choose("map/" + key + "/enemy", pool)
    elif kind == "stage_boss":
        node["enemy"] = STAGE_BOSSES[stage - 1]
    elif kind == "route_boss":
        node["enemy"] = "vr_b_ash" if STAGE_BOSSES[stage - 1] == "vr_b_gate" else "vr_b_gate"
    elif kind in ("accident", "encounter"):
        pool = [e.id for e in EVENTS.values() if e.kind == kind]
        if node["route"] == "common":
            pool = ["vr_ev_spring", "vr_ev_anvil"]
        node["event"] = rng.choose("map/" + key + "/event", pool)


def selected_node(map_state: dict, stage: int, route: str, depth: int, side: str = "") -> dict:
    if route not in ROUTES or not 1 <= stage <= 3 or not 1 <= depth <= 10:
        raise Rejection("route_position_invalid")
    effective_route = "common" if depth >= 8 else route
    choices = [n for n in map_state[str(stage)] if n["route"] == effective_route and n["depth"] == depth]
    if len(choices) == 2 and side not in ("left", "right"):
        raise Rejection("branch_choice_required")
    for node in choices:
        if node["side"] == side or len(choices) == 1:
            return node
    raise Rejection("branch_choice_invalid")


def enemy_fighter(definition: str, stage: int, depth: int, tier: str, actor_id: str,
                  difficulty: str = "normal") -> Fighter:
    enemy = ENEMIES[definition]
    reference = 1 if enemy.kind == "normal" else 5 if enemy.kind == "elite" else 7 if tier == "route_boss" else 10
    depth_bp = max(7500, min(15000, 10000 + 500 * (depth - reference)))
    hp_numerator = enemy.hp * depth_bp * STAGE_HP_BP[stage - 1]
    attack_numerator = enemy.attack * depth_bp * STAGE_ATTACK_BP[stage - 1]
    denominator = 10000 ** 2
    if difficulty == "hard":
        hp_numerator *= 11500
        attack_numerator *= 11500
        denominator *= 10000
    if tier in ("risk_elite", "route_boss"):
        hp_numerator *= 12000
        attack_numerator *= 11000
        denominator *= 10000
    hp, attack = hp_numerator // denominator, attack_numerator // denominator
    return Fighter(actor_id, enemy.name,
                   {"max_hp": hp, "attack": attack, "defense": enemy.defense,
                    "speed": enemy.speed, "max_energy": 6, "crit_bp": 500}, hp=hp,
                   toughness={"normal": 1, "elite": 2, "boss": 3}[enemy.kind],
                   immune=list(enemy.immune), resists={"poison": enemy.poison_resist, "fire": enemy.fire_resist})
