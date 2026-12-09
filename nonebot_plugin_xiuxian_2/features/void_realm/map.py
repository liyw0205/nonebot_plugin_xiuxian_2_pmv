"""Versioned three-round maps and independently keyed reward offers."""

from functools import lru_cache
from itertools import product

from .content import (
    AFFIX_RANGES, CONTENT_VERSION, ENEMIES, EQUIPMENT, EVENTS, GRADE_WEIGHTS, GRADES,
    ITEMS, SKILLS, SKILL_CODES, STAGE_ATTACK_BP, STAGE_BOSSES, STAGE_HP_BP, THEMES,
    enemy_ids, equipment_ids, events_for, require_content_version, skill_ids, themes_for,
)
from .schemas import Fighter, Rejection
from .randomness import RandomStreams
from .themes import (
    NEW_ROUND_WEIGHT, NODE_KINDS, PREVIOUS_ROUND_WEIGHT, ROUTE_THEMES, themed_pick,
)

LEGACY_MAP_PROFILE = "three_routes_10_v1"
MAP_PROFILE = "themed_routes_10_v2"
SUPPORTED_MAP_PROFILES = (LEGACY_MAP_PROFILE, MAP_PROFILE)


def map_profile_for(content_version):
    require_content_version(content_version)
    return MAP_PROFILE if content_version in ("vr_3", "vr_4") else LEGACY_MAP_PROFILE


ROUTES = {
    "A": ("normal", "fortune", "normal", "accident", "shop", "elite", "encounter"),
    "B": ("normal", "normal", "fortune", "encounter", "elite", "shop", "accident"),
    "C": ("fortune", "encounter", "shop", "encounter", "risk_elite", "risk_elite", "route_boss"),
}
COMMON = ("elite", "encounter", "stage_boss")


def grade_limit(stage: int, depth: int) -> int:
    return 1 if stage == 1 and depth < 6 else stage + 1


def equipment_instance(rng: RandomStreams, key: str, definition: str, grade: str,
                       standard: bool = False, *, random_key: str | None = None) -> dict:
    if definition not in EQUIPMENT or grade not in GRADES:
        raise Rejection("equipment_definition_invalid", definition)
    if standard:
        slot = EQUIPMENT[definition].slot
        priorities = {"weapon": ("attack", "crit_bp"), "armor": ("defense", "max_hp"),
                      "accessory": ("max_hp", "speed")}[slot]
        values = {"attack": 1, "defense": 1, "max_hp": 4, "speed": 1, "crit_bp": 300}
        affixes = [[stat, values[stat]] for stat in priorities]
    else:
        sampling = key if random_key is None else random_key
        pool = list(AFFIX_RANGES)
        affixes = []
        for index in range(2):
            stat = rng.choose(sampling + "/affix_kind", pool)
            pool.remove(stat)
            low, high = AFFIX_RANGES[stat]
            affixes.append([stat, low + rng.below(sampling + f"/affix_value/{index}", high - low + 1)])
    return {"id": key, "definition": definition, "grade": grade, "affixes": affixes}


def _theme_pick(rng, key, all_values, theme_values):
    return rng.choose(key + "/value", theme_values if rng.below(key + "/theme", 100) < 40 else all_values)


def reward_offer(rng: RandomStreams, key: str, stage: int, depth: int, tier: str,
                 theme: str, empty_accessory: bool = False, content_version=CONTENT_VERSION, *, instance_scope="") -> list[dict]:
    equipment_pool = equipment_ids(content_version)
    if content_version in ("vr_3", "vr_4"):
        skill = themed_pick(rng, key + "/book", skill_ids(content_version), theme, "skill")
        definition = themed_pick(rng, key + "/equipment", equipment_pool, theme, "equipment")
    else:
        _, skill_codes, equipment_suffixes = themes_for(content_version)[theme]
        skill = _theme_pick(rng, key + "/book", skill_ids(content_version), tuple(SKILL_CODES[c] for c in skill_codes))
        definition = _theme_pick(rng, key + "/equipment", equipment_pool,
                                 tuple("vr_eq_" + e for e in equipment_suffixes))
    if empty_accessory and rng.below(key + "/empty_slot", 100) < 35:
        pool = tuple(e for e in equipment_pool if EQUIPMENT[e].slot == "accessory")
        definition = (themed_pick(rng, key + "/accessory", pool, theme, "equipment") if content_version in ("vr_3", "vr_4")
                      else rng.choose(key + "/accessory", pool))
    weights = list(GRADE_WEIGHTS[tier][stage - 1])
    if stage == 1 and depth < 6:
        weights[1] += weights[2]
        weights[2] = 0
    grade = rng.weighted(key + "/grade", GRADES, weights)
    sampling = key + "/equipment_instance"
    instance = f"{instance_scope}/{sampling}" if instance_scope else sampling
    equipment = equipment_instance(rng, instance, definition, grade, random_key=sampling)
    from .content import REWARD_COINS
    coins = REWARD_COINS.get(tier, 16)
    if rng.below(key + "/supply_or_coin", 2) == 0:
        third = {"kind": "coin", "amount": coins}
    else:
        from .content import item_ids
        pool = item_ids(content_version)
        item = (themed_pick(rng, key + "/item", pool, theme, "item") if content_version in ("vr_3", "vr_4")
                else rng.choose(key + "/item", pool))
        third = {"kind": "item", "definition": item, "amount": 1}
    return [{"kind": "book", "definition": skill, "amount": 1},
            {"kind": "equipment", "instance": equipment}, third]


def make_map(rng: RandomStreams, content_version=CONTENT_VERSION) -> dict[str, list[dict]]:
    require_content_version(content_version)
    if content_version in ("vr_3", "vr_4"):
        return _themed_map(rng)
    return _legacy_map(rng, content_version)


def _legacy_map(rng, content_version):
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
        pool = [key for key in enemy_ids(content_version)
                if ENEMIES[key].kind == ("normal" if kind == "normal" else "elite")]
        node["enemy"] = rng.choose("map/" + key + "/enemy", pool)
    elif kind == "stage_boss":
        node["enemy"] = STAGE_BOSSES[stage - 1]
    elif kind == "route_boss":
        node["enemy"] = "vr_b_ash" if STAGE_BOSSES[stage - 1] == "vr_b_gate" else "vr_b_gate"
    elif kind in ("accident", "encounter"):
        pool = [e.id for e in events_for(content_version).values() if e.kind == kind]
        if node["route"] == "common":
            pool = ["vr_ev_spring", "vr_ev_anvil"]
        node["event"] = rng.choose("map/" + key + "/event", pool)


def selected_node(map_state: dict, stage: int, route: str, depth: int, side: str = "") -> dict:
    if route not in ROUTES or not 1 <= stage <= 3 or not 1 <= depth <= 10:
        raise Rejection("route_position_invalid")
    choices = nodes_at(map_state, stage, route, depth)
    if len(choices) == 2 and side not in ("left", "right"):
        raise Rejection("branch_choice_required")
    for node in choices:
        if node["side"] == side or len(choices) == 1:
            return node
    raise Rejection("branch_choice_invalid")


def nodes_at(map_state, stage, route, depth):
    nodes = map_state.get(str(stage), [])
    choices = [n for n in nodes if n["route"] == route and n["depth"] == depth]
    if not choices:
        choices = [n for n in nodes if n["route"] == "common" and n["depth"] == depth]
    return choices


def _major(kind):
    return "battle" if kind in ("normal", "elite", "risk_elite") else "supply" if kind in ("fortune", "encounter") else kind


@lru_cache(maxsize=65536)
def _completion_weight(weights, remaining, fights, elites, supply, accident, shops, last, streak):
    if fights > 5 or elites > 2 or shops > 1 or fights + remaining < 3 or elites + remaining < 1:
        return 0
    if remaining == 0:
        return int(3 <= fights <= 5 and 1 <= elites <= 2 and supply and accident)
    total = 0
    for kind, weight in zip(NODE_KINDS, weights, strict=True):
        major = _major(kind)
        if major == last and streak == 2:
            continue
        state = (remaining - 1, fights + int(major == "battle"), elites + int(kind == "elite"),
                 supply or major == "supply", accident or kind == "accident", shops + int(kind == "shop"),
                 major, streak + 1 if major == last else 1)
        total += weight * _completion_weight(weights, *state)
    return total


def _random_structure(rng, key, weights):
    state = (9, 0, 0, False, False, 0, "", 0)
    result = []
    for depth in range(1, 10):
        remaining, fights, elites, supply, accident, shops, last, streak = state
        candidates, chances, states = [], [], []
        for kind, weight in zip(NODE_KINDS, weights, strict=True):
            major = _major(kind)
            if major == last and streak == 2:
                continue
            next_state = (remaining - 1, fights + int(major == "battle"), elites + int(kind == "elite"),
                          supply or major == "supply", accident or kind == "accident", shops + int(kind == "shop"),
                          major, streak + 1 if major == last else 1)
            chance = weight * _completion_weight(weights, *next_state)
            if chance:
                candidates.append(kind)
                chances.append(chance)
                states.append(next_state)
        kind = rng.weighted(key + f"/structure/{depth}", candidates, chances)
        state = states[candidates.index(kind)]
        result.append(kind)
    return (*result, "stage_boss")


FORK_PAIRS = tuple((a, b) for a in range(2, 9) for b in range(a + 2, 9))


def _themed_map(rng):
    result, previous = {}, ()
    for stage in range(1, 4):
        pool, themes = list(ROUTE_THEMES), []
        for slot in ROUTES:
            theme = rng.weighted(f"map/{stage}/themes/{slot}", pool,
                                 [PREVIOUS_ROUND_WEIGHT if t in previous else NEW_ROUND_WEIGHT for t in pool])
            themes.append(theme)
            pool.remove(theme)
        nodes = []
        for route, theme in zip(ROUTES, themes, strict=True):
            key = f"map/{stage}/{route}"
            kinds = _random_structure(rng, key, ROUTE_THEMES[theme].weights)
            forks = rng.choose(key + "/forks", tuple(pair for pair in FORK_PAIRS
                               if all(kinds[depth - 1] != "shop" for depth in pair)))
            neighbor = rng.choose(key + "/branch_affinity", ROUTE_THEMES[theme].neighbors)
            for depth, kind in enumerate(kinds, 1):
                siblings = []
                for side in (("left", "right") if depth in forks else ("",)):
                    branch_kind = ("encounter" if kind == "fortune" else "fortune") if side == "right" and kind in ("fortune", "encounter") else kind
                    node = {"id": f"s{stage}/{route}/{depth}/{side}", "route": route, "depth": depth,
                            "side": side, "kind": branch_kind, "theme": theme,
                            "reward_theme": neighbor if side == "right" else theme}
                    _freeze_themed_node(rng, node, siblings)
                    siblings.append(node)
                    nodes.append(node)
        validate_themed_round(nodes)
        result[str(stage)], previous = nodes, tuple(themes)
    return result


def _freeze_themed_node(rng, node, siblings):
    key, kind, theme = "map/" + node["id"], node["kind"], node["theme"]
    if kind in ("normal", "elite", "stage_boss"):
        category = "boss" if kind == "stage_boss" else kind
        pool = tuple(e.id for e in ENEMIES.values() if e.kind == category)
        boss = ROUTE_THEMES[theme].boss
        if kind == "stage_boss" and boss in pool:
            node["enemy"] = boss
        else:
            node["enemy"] = themed_pick(rng, key + "/enemy", pool, theme, "enemy",
                                        exclude=tuple(n.get("enemy") for n in siblings))
    elif kind in ("accident", "encounter"):
        pool = tuple(e.id for e in EVENTS.values() if e.kind == kind)
        node["event"] = themed_pick(rng, key + "/event", pool, theme, "event",
                                    exclude=tuple(n.get("event") for n in siblings))


def validate_themed_round(nodes):
    if len(nodes) != 36:
        raise Rejection("route_map_invalid")
    ids, themes = set(), []
    for route in ROUTES:
        groups = {}
        for node in nodes:
            if node.get("route") != route:
                continue
            depth, side = node.get("depth"), node.get("side")
            if (type(depth) is not int or not 1 <= depth <= 10 or side not in ("", "left", "right")
                    or not isinstance(node.get("id"), str) or node["id"] in ids
                    or node.get("theme") not in ROUTE_THEMES):
                raise Rejection("route_map_invalid")
            ids.add(node["id"])
            groups.setdefault(depth, []).append(node)
        if set(groups) != set(range(1, 11)):
            raise Rejection("route_map_invalid")
        route_themes = {n["theme"] for group in groups.values() for n in group}
        if len(route_themes) != 1:
            raise Rejection("route_map_invalid")
        themes.extend(route_themes)
        forks = [depth for depth, group in groups.items() if len(group) == 2]
        if len(forks) != 2 or tuple(sorted(forks)) not in FORK_PAIRS:
            raise Rejection("route_map_invalid")
        for depth, group in groups.items():
            if {n["side"] for n in group} != ({"left", "right"} if depth in forks else {""}):
                raise Rejection("route_map_invalid")
            if depth == 10 and (len(group) != 1 or group[0]["kind"] != "stage_boss"):
                raise Rejection("route_map_invalid")
        # Four complete paths per route, not just the canonical left branch.
        for path in product(*(groups[depth] for depth in range(1, 10))):
            kinds = [n.get("kind") for n in path]
            majors = [_major(kind) for kind in kinds]
            if (any(kind not in NODE_KINDS for kind in kinds) or not 3 <= majors.count("battle") <= 5
                    or not 1 <= kinds.count("elite") <= 2 or "supply" not in majors
                    or "accident" not in kinds or kinds.count("shop") > 1
                    or any(len(set(majors[i:i + 3])) == 1 for i in range(7))):
                raise Rejection("route_map_invalid")
    if len(ids) != len(nodes) or len(set(themes)) != 3:
        raise Rejection("route_map_invalid")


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
