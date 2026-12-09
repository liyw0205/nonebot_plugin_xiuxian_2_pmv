"""Pure persistent PVE state transitions, with no main-game dependency."""

from copy import deepcopy
from dataclasses import dataclass, field

from .battle import Battle, advance, finish_actor, new_battle, resume_boss, use_noncombat_item
from .content import (
    CAPACITIES, COIN_RANGES, CONTENT_VERSION, EQUIPMENT, EQUIPMENT_BUY, EQUIPMENT_SELL,
    GRADES, IDENTITIES, INITIAL_EQUIPMENT, INITIAL_ITEMS, ITEMS, RULES_VERSION,
    SKILLS, UPGRADE_COST, SUPPORTED_CONTENT_VERSIONS, equipment_ids, events_for, item_ids,
    require_content_references, saved_versions, skill_ids, themes_for,
)
from .map import (
    LEGACY_MAP_PROFILE, MAP_PROFILE, ROUTES, SUPPORTED_MAP_PROFILES, enemy_fighter,
    equipment_instance, grade_limit, make_map, map_profile_for, nodes_at, reward_offer, selected_node,
)
from .schemas import Fighter, Rejection, identity_fighter
from .randomness import RandomStreams
from .themes import themed_pick


@dataclass(frozen=True)
class Gain:
    kind: str
    definition: str
    rank: int = 1


@dataclass
class Run:
    id: str
    owner: str
    rng: RandomStreams
    map: dict
    player: Fighter | None
    difficulty: str = "normal"
    content_version: str = CONTENT_VERSION
    rules_version: str = RULES_VERSION
    map_profile: str = MAP_PROFILE
    stage: int = 1
    depth: int = 1
    phase: str = "route"
    routes: dict[str, str] = field(default_factory=dict)
    branches: dict[str, str] = field(default_factory=dict)
    nodes: dict[str, dict] = field(default_factory=dict)
    history: list[dict] = field(default_factory=list)
    battle: Battle | None = None
    coin: int = 40
    equipment_bag: list[dict] = field(default_factory=list)
    books: list[dict] = field(default_factory=list)
    summary: dict = field(default_factory=dict)
    mode: str = "roam"
    challenge_id: str = ""
    challenge_day: str = ""
    challenge_version: str = ""

    @property
    def actor(self) -> Fighter:
        if self.battle is not None:
            return self.battle.actors[0]
        if self.player is None:
            raise Rejection("run_terminal", self.id)
        return self.player

    @property
    def route(self):
        return self.routes.get(str(self.stage), "")

    @property
    def branch_key(self):
        return f"{self.stage}/{self.route}/{self.depth}"

    @property
    def node(self):
        return selected_node(self.map, self.stage, self.route, self.depth, self.branches.get(self.branch_key, ""))

    @property
    def node_state(self):
        return self.nodes.setdefault(self.node["id"], {})

    def to_dict(self):
        return {"id": self.id, "owner": self.owner,
                "rng": self.rng.to_dict(),
                "player": None if self.player is None else self.player.to_dict(),
                "battle": None if self.battle is None else self.battle.to_dict(),
                **{k: deepcopy(getattr(self, k)) for k in (
                    "map", "difficulty", "content_version", "rules_version", "map_profile", "stage",
                    "depth", "phase", "routes", "branches", "nodes", "history", "coin",
                    "equipment_bag", "books", "summary", "mode", "challenge_id", "challenge_day", "challenge_version")}}

    @classmethod
    def from_dict(cls, value):
        data = deepcopy(value)
        # The first persisted schema already wrote all three versions. Only a
        # terminal summary provides redundant, authoritative missing-field proof.
        for key in ("content_version", "rules_version", "map_profile"):
            summary = data.get("summary", {}) if data.get("phase") == "terminal" else {}
            if key not in data:
                if key not in summary:
                    raise Rejection("saved_version_missing", key)
                data[key] = summary[key]
            elif key in summary and data[key] != summary[key]:
                raise Rejection("saved_version_conflict", key)
        saved_versions(data)
        if data["map_profile"] not in SUPPORTED_MAP_PROFILES:
            raise Rejection("saved_map_profile_unavailable", str(data["map_profile"]))
        data["rng"] = RandomStreams(**data["rng"])
        mode = data.get("mode", "roam")
        if mode not in ("roam", "daily"):
            raise Rejection("saved_mode_unavailable", str(mode))
        summary = data.get("summary", {}) if data.get("phase") == "terminal" else {}
        for key, expected in (("mode", mode), ("challenge_id", data.get("challenge_id", "")),
                              ("challenge_day", data.get("challenge_day", "")), ("challenge_version", data.get("challenge_version", ""))):
            if key in summary and summary[key] != expected:
                raise Rejection("saved_version_conflict", key)
        if mode == "daily" and (not data.get("challenge_id") or not data.get("challenge_day")
                                or data.get("challenge_version") != "daily_v1" or data["rng"].scope != data["challenge_id"]):
            raise Rejection("saved_challenge_invalid")
        data["player"] = None if data["player"] is None else Fighter.from_dict(data["player"])
        data["battle"] = None if data["battle"] is None else Battle.from_dict(data["battle"])
        return cls(**data)


def new_run(run_id: str, owner: str, seed: str, name: str = "旅人", difficulty="normal",
            content_version=CONTENT_VERSION, *, challenge_id="", challenge_day="", frozen_initial=None):
    if difficulty not in ("normal", "hard"):
        raise Rejection("difficulty_invalid", difficulty)
    if content_version not in SUPPORTED_CONTENT_VERSIONS:
        raise Rejection("saved_content_version_unavailable", content_version)
    if frozen_initial is not None:
        run = Run.from_dict(frozen_initial)
        if (not challenge_id or run.mode != "daily" or run.challenge_id != challenge_id or run.challenge_day != challenge_day
                or run.content_version != content_version or run.rng.seed != seed
                or run.phase != "route" or run.stage != 1 or run.depth != 1 or run.history or run.battle is not None):
            raise Rejection("saved_challenge_invalid")
        run.id, run.owner, run.difficulty = run_id, owner, difficulty
        actor, identity = run.actor, run.actor.identity
        actor.name = name
        for index, instance in enumerate(actor.equipment):
            if instance is not None:
                instance["id"] = f"{run_id}/initial/{index}"
    else:
        rng = RandomStreams(seed, scope=challenge_id)
        identity = rng.choose("identity", tuple(IDENTITIES))
        actor = identity_fighter(identity, "player", name)
        actor.equipment[:3] = [equipment_instance(rng, f"{run_id}/initial/{i}", definition, "fan",
                              random_key=f"initial/{i}" if challenge_id else None)
                               for i, definition in enumerate(INITIAL_EQUIPMENT)]
        actor.hp = actor.stats()["max_hp"]
        actor.items = dict(INITIAL_ITEMS)
        run = Run(run_id, owner, rng, make_map(rng, content_version), actor, difficulty=difficulty,
                  content_version=content_version, map_profile=map_profile_for(content_version),
                  mode="daily" if challenge_id else "roam", challenge_id=challenge_id,
                  challenge_day=challenge_day, challenge_version="daily_v1" if challenge_id else "")
    gains = [Gain("identity", identity), Gain("skill", IDENTITIES[identity].special)]
    gains += [Gain("equipment", d) for d in INITIAL_EQUIPMENT]
    gains += [Gain("item", d) for d in INITIAL_ITEMS]
    return run, gains


def _require_phase(run, *phases):
    if run.phase not in phases:
        raise Rejection("action_unavailable_in_current_view", run.phase)


def _noncombat(run):
    if run.phase == "battle":
        raise Rejection("battle_equipment_frozen", run.id)


def _record(run, outcome, battle=None):
    if any(h["node"] == run.node["id"] for h in run.history):
        return
    node = run.node
    entry = {"node": node["id"], "stage": run.stage, "depth": run.depth, "route": run.route,
             "kind": node["kind"], "outcome": outcome, "turns": 0, "metrics": {}}
    if battle:
        entry["turns"] = battle.turns_committed
        entry["metrics"] = dict(battle.actors[0].metrics)
    run.history.append(entry)


def _summary(run, result):
    counts = {"resolved": 0, "skipped": 0, "stage_boss": 0, "route_boss": 0, "elite": 0, "turns": 0}
    metrics = {}
    for h in run.history:
        counts["resolved"] += h["outcome"] in ("won", "resolved")
        counts["skipped"] += h["outcome"] == "skipped"
        counts["turns"] += h["turns"]
        if h["outcome"] == "won":
            if h["kind"] in ("stage_boss", "route_boss"):
                counts[h["kind"]] += 1
            elif h["kind"] in ("elite", "risk_elite"):
                counts["elite"] += 1
        for key, value in h["metrics"].items():
            metrics[key] = metrics.get(key, 0) + value
    clear = counts["resolved"] == 30 and counts["stage_boss"] == 3 and counts["skipped"] == 0
    if result == "finished":
        result = "clear" if clear else "finished_with_skips"
    score = (100000 * counts["resolved"] + 1000 * counts["stage_boss"] + 300 * counts["route_boss"]
             + 100 * counts["elite"] + 5000 * int(clear) + max(0, 500 - counts["turns"]))
    titles = []
    if result == "clear":
        titles.append("vr_title_three_gates")
        if run.difficulty == "hard":
            titles.append("vr_title_hard_clear")
        last_boss = next(h for h in run.history if h["stage"] == 3 and h["kind"] == "stage_boss")
        if last_boss["metrics"].get("l5_poison_used", 0) and metrics.get("poison_hp", 0) * 10000 >= metrics.get("damage_hp", 0) * 3000:
            titles.append("vr_title_venom")
        bosses = [h for h in run.history if h["kind"] == "stage_boss"]
        if all(h["metrics"].get("charge_hits", 0) for h in bosses) and last_boss["metrics"].get("l5_charge_hits", 0):
            titles.append("vr_title_charge")
    return {"run_id": run.id, "result": result, "identity": run.actor.identity,
            "difficulty": run.difficulty, "content_version": run.content_version,
            "rules_version": run.rules_version, "map_profile": run.map_profile,
            "risk_stages": sum(r == "C" for r in run.routes.values()) if run.map_profile == LEGACY_MAP_PROFILE else 0, "counts": counts,
            "metrics": metrics, "score": score if result not in ("abandoned", "expired") and counts["resolved"] else None,
            "titles": titles, "history": deepcopy(run.history), "mode": run.mode,
            "challenge_id": run.challenge_id, "challenge_day": run.challenge_day, "challenge_version": run.challenge_version}


def _terminal(run, result, gains):
    run.summary = _summary(run, result)
    gains.extend(Gain("title", t) for t in run.summary["titles"])
    run.phase = "terminal"
    run.player = run.battle = None
    run.coin = 0
    run.equipment_bag.clear()
    run.books.clear()


def expire_run(run):
    if run.mode != "daily" or run.phase == "terminal":
        raise Rejection("saved_challenge_invalid", run.id)
    updated = deepcopy(run)
    _terminal(updated, "expired", [])
    return updated


def _complete(run, outcome, gains, battle=None):
    _record(run, outcome, battle)
    if run.depth == 10:
        if outcome != "won":
            raise Rejection("stage_boss_must_be_defeated")
        if run.stage == 3:
            _terminal(run, "finished", gains)
        else:
            run.stage += 1
            run.depth = 1
            run.phase = "route"
    else:
        run.depth += 1
        run.phase = "branch" if len(nodes_at(run.map, run.stage, run.route, run.depth)) == 2 else "node"


def _battle_start(run, enemy, tier):
    low, high = COIN_RANGES[tier][run.stage - 1]
    state = run.node_state
    state["victory_coin"] = low + run.rng.below(run.node["id"] + "/coin", high - low + 1)
    if tier not in ("stage_boss", "accident"):
        state["offer"] = reward_offer(run.rng, run.node["id"] + "/reward", run.stage, run.depth,
                                       tier, run.node.get("reward_theme", run.node["theme"]), any(i is None for i in run.actor.equipment[2:]), run.content_version,
                                       instance_scope=run.id if run.mode == "daily" else "")
    opponent = enemy_fighter(enemy, run.stage, run.depth, tier, "enemy", run.difficulty)
    run.battle = new_battle(run.node["id"] + "/encounter", run.actor, opponent,
                            RandomStreams(run.rng.seed + "/battle/" + run.node["id"], scope=run.rng.scope),
                            tier=tier, stage=run.stage, enemy_definition=enemy)
    run.player = None
    run.phase = "battle"


def _battle_result(run, gains):
    battle = run.battle
    if battle.phase == "end_turn_pending":
        run.phase = "boss_regroup"
        return
    if battle.phase != "terminal":
        return
    state = run.node_state
    if battle.result in ("won", "skipped"):
        player = finish_actor(battle.actors[0])
        run.player = player
        run.battle = None
        if battle.result == "won":
            run.coin += state["victory_coin"]
            _record(run, "won", battle)
            if battle.tier in ("stage_boss", "accident"):
                _complete(run, "won", gains, battle)
            else:
                state["offer_after"] = "complete"
                run.phase = "reward"
        else:
            _complete(run, "skipped", gains, battle)
    else:
        _record(run, "failed", battle)
        _terminal(run, battle.result, gains)


def _receive(run, reward, mode, gains, source):
    kind = reward["kind"]
    require_content_references(run.content_version,
        skills=(reward["definition"],) if kind == "book" else (),
        equipment=(reward["instance"]["definition"],) if kind == "equipment" else (),
        items=(reward["definition"],) if kind == "item" else ())
    if mode not in ("receive", "sell", "abandon"):
        raise Rejection("reward_receive_mode_invalid", mode)
    if mode == "abandon":
        if kind == "coin":
            raise Rejection("coin_reward_cannot_be_abandoned")
        run.coin += 8 if kind == "equipment" else 4
        return
    if mode == "sell" and kind != "book":
        raise Rejection("instant_sale_only_for_books")
    if kind == "coin":
        run.coin += reward["amount"]
    elif kind == "book":
        definition = reward["definition"]
        if mode == "receive":
            if len(run.books) >= CAPACITIES["books"]:
                raise Rejection("inventory_full", "books")
            run.books.append({"id": source + "/book", "definition": definition})
        else:
            run.coin += 8 if definition in run.actor.skills else 6
        gains.append(Gain("skill", definition))
    elif kind == "equipment":
        if len(run.equipment_bag) >= CAPACITIES["equipment"]:
            raise Rejection("inventory_full", "equipment")
        instance = deepcopy(reward["instance"])
        run.equipment_bag.append(instance)
        gains.append(Gain("equipment", instance["definition"], GRADES.index(instance["grade"]) + 1))
    elif kind == "item":
        amount = reward.get("amount", 1)
        if sum(run.actor.items.values()) + amount > CAPACITIES["items"]:
            raise Rejection("inventory_full", "items")
        definition = reward["definition"]
        run.actor.items[definition] = run.actor.items.get(definition, 0) + amount
        gains.append(Gain("item", definition))
    else:
        raise Rejection("reward_kind_invalid", kind)


def _shop(run, refresh=False):
    key = run.node["id"] + ("/refresh" if refresh else "/shop")
    stock = []
    for index, slot in enumerate(("weapon", "armor", "accessory")):
        pool = tuple(e for e in equipment_ids(run.content_version) if EQUIPMENT[e].slot == slot)
        definition = _content_pick(run, key + f"/equipment/{slot}", pool, "equipment")
        allowed = GRADES[:grade_limit(run.stage, run.depth) + 1]
        allowed = allowed if run.stage == 1 else allowed[run.stage - 1:]
        grade = run.rng.choose(key + f"/grade/{slot}", allowed)
        stock.append({"id": str(index + 1), "stock": 1, "price": EQUIPMENT_BUY[GRADES.index(grade)],
                      "reward": {"kind": "equipment", "instance": _equipment(run, key + f"/instance/{index}", definition, grade)}})
    definition = _content_pick(run, key + "/book", tuple(s for s in skill_ids(run.content_version) if s not in run.actor.skills), "skill")
    stock.append({"id": "4", "stock": 1, "price": 20, "reward": {"kind": "book", "definition": definition}})
    for index, item in enumerate(tuple(ITEMS.values())[:6], 5):
        stock.append({"id": str(index), "stock": 2, "price": item.price,
                      "reward": {"kind": "item", "definition": item.id, "amount": 1}})
    pool = list(item_ids(run.content_version)[6:])
    for index in (11, 12):
        item = _content_pick(run, key + "/functional", pool, "item")
        pool.remove(item)
        stock.append({"id": str(index), "stock": 1, "price": ITEMS[item].price,
                      "reward": {"kind": "item", "definition": item, "amount": 1}})
    return stock


def _equipment(run, key, definition, grade):
    instance = f"{run.id}/{key}" if run.mode == "daily" else key
    return equipment_instance(run.rng, instance, definition, grade, random_key=key)


def _content_pick(run, key, pool, kind):
    if run.content_version in ("vr_3", "vr_4"):
        return themed_pick(run.rng, key, pool, run.node.get("reward_theme", run.node["theme"]), kind)
    return run.rng.choose(key, pool)


def _open_node(run):
    _require_phase(run, "node")
    node, state = run.node, run.node_state
    kind = node["kind"]
    if kind in COIN_RANGES and kind != "accident":
        _battle_start(run, node["enemy"], kind)
    elif kind == "fortune":
        state["offer"] = reward_offer(run.rng, node["id"] + "/fortune", run.stage, run.depth,
                                       "normal", node.get("reward_theme", node["theme"]), any(i is None for i in run.actor.equipment[2:]), run.content_version,
                                       instance_scope=run.id if run.mode == "daily" else "")
        state["offer_after"] = "complete"
        run.phase = "reward"
    elif kind == "shop":
        state["stock"] = _shop(run)
        state["refresh_used"] = False
        run.phase = "shop"
    else:
        run.phase = "event" if kind == "encounter" else "accident"


def _event_choice(run, option_index, args, gains):
    event = events_for(run.content_version)[run.node["event"]]
    if not isinstance(option_index, int) or isinstance(option_index, bool) or not 1 <= option_index <= len(event.options):
        raise Rejection("event_choice_invalid")
    state = run.node_state
    if state.get("free_used") or state.get("choice_locked"):
        raise Rejection("event_choice_already_used", event.id)
    option = event.options[option_index - 1]
    p = dict(option.params)
    op = option.op
    if option.probability_bp < 10000:
        if run.rng.below(run.node["id"] + "/accident_result", 10000) >= option.probability_bp:
            op = "nothing"
    if op == "coin":
        run.coin += p["amount"]
    elif op == "lose_hp":
        amount = max(1, run.actor.stats()["max_hp"] * p["bp"] // 10000)
        run.actor.hp -= min(amount, max(0, run.actor.hp - 1))
    elif op == "lose_coin":
        run.coin -= run.coin * p["bp"] // 10000
    elif op == "pending_weakness":
        run.actor.next_effects["weakness"] = {"bp": p["bp"], "turns": p["turns"]}
    elif op == "lose_item_or_energy":
        item = p["definition"]
        if run.actor.items.get(item, 0):
            run.actor.items[item] -= 1
        else:
            amount = max(1, run.actor.stats()["max_energy"] * p["energy_bp"] // 10000)
            run.actor.energy -= min(amount, run.actor.energy)
    elif op == "lose_equipment_or_coin":
        if run.equipment_bag:
            instance = args.get("equipment", run.equipment_bag[0]["id"])
            _bag_remove(run.equipment_bag, instance, "equipment_missing")
        else:
            run.coin -= run.coin * p["coin_bp"] // 10000
    elif op == "energy_for_coin":
        amount = max(1, run.actor.stats()["max_energy"] * p["bp"] // 10000)
        run.actor.energy -= min(amount, run.actor.energy)
        run.coin += p["amount"]
    elif op == "clean_pending":
        keys = [k for k in ("control", "mirage", "poison", "fire", "weakness", "slow") if k in run.actor.next_effects]
        if not keys:
            raise Rejection("event_no_pending_negative", event.id)
        for key in keys[:p["count"]]:
            run.actor.next_effects.pop(key)
    elif op == "grade_up":
        instance_id = args.get("equipment", "")
        instance = next((e for e in (*run.actor.equipment, *run.equipment_bag) if e and e["id"] == instance_id), None)
        if instance is None:
            raise Rejection("equipment_missing", instance_id)
        rank = GRADES.index(instance["grade"])
        if rank >= grade_limit(run.stage, run.depth):
            raise Rejection("equipment_grade_locked", instance["definition"])
        instance["grade"] = GRADES[rank + 1]
        run.actor.clamp_resources()
        gains.append(Gain("equipment", instance["definition"], rank + 2))
    elif op == "battle":
        state["choice_locked"] = option_index
        _battle_start(run, p["enemy"], p["tier"])
        return
    elif op in ("item", "stage_potion", "theme_books", "supply", "equipment_offer"):
        if p.get("hp_cost_bp"):
            cost = max(1, run.actor.stats()["max_hp"] * p["hp_cost_bp"] // 10000)
            run.actor.hp -= min(cost, max(0, run.actor.hp - 1))
        if p.get("energy_cost_bp"):
            cost = max(1, run.actor.stats()["max_energy"] * p["energy_cost_bp"] // 10000)
            run.actor.energy -= min(cost, run.actor.energy)
        key = run.node["id"] + "/event_offer"
        if op == "item":
            offers = [{"kind": "item", "definition": p["definition"], "amount": 1}]
        elif op == "stage_potion":
            grade = (25, 35, 50)[run.stage - 1]
            offers = [{"kind": "item", "definition": f"vr_it_{target}_{grade}", "amount": 1} for target in ("hp", "energy")]
        elif op == "supply":
            grade = (25, 35, 50)[run.stage - 1]
            offers = [{"kind": "item", "definition": f"vr_it_hp_{grade}", "amount": 1},
                      {"kind": "item", "definition": _content_pick(run, key, item_ids(run.content_version)[6:], "item"), "amount": 1}]
        elif op == "theme_books":
            from .content import SKILL_CODES
            pool = (list(skill_ids(run.content_version)) if run.content_version in ("vr_3", "vr_4") else
                    [SKILL_CODES[s] for s in themes_for(run.content_version)[run.node["theme"]][1]])
            offers = []
            for index in range(p["count"]):
                definition = _content_pick(run, key + f"/{index}", pool, "skill")
                pool.remove(definition)
                offers.append({"kind": "book", "definition": definition})
        else:
            pool = list(equipment_ids(run.content_version))
            offers = []
            for index in range(p["count"]):
                definition = _content_pick(run, key + f"/{index}", pool, "equipment")
                pool.remove(definition)
                minimum = p["minimum_grade"]
                grade = run.rng.choose(key + f"/grade/{index}", GRADES[minimum:grade_limit(run.stage, run.depth) + 1])
                offers.append({"kind": "equipment", "instance": _equipment(run, key + f"/instance/{index}", definition, grade)})
        state["offer"] = offers
        state["offer_after"] = "event" if event.kind == "encounter" else "complete"
        state["free_used"] = True
        run.phase = "reward"
        return
    elif op != "nothing":
        raise Rejection("event_effect_unavailable", event.id)
    if event.kind == "encounter":
        state["free_used"] = True
    else:
        state["choice_locked"] = option_index
        _complete(run, "resolved", gains)


def _bag_remove(bag, instance, reason):
    for index, value in enumerate(bag):
        if value["id"] == instance:
            return bag.pop(index)
    raise Rejection(reason, instance)


def transition(run: Run, command: str, args: dict | None = None):
    updated = deepcopy(run)
    args, gains = dict(args or {}), []
    if updated.phase == "terminal":
        raise Rejection("run_terminal", run.id)
    saved_versions({"content_version": updated.content_version, "rules_version": updated.rules_version})
    if updated.map_profile not in SUPPORTED_MAP_PROFILES:
        raise Rejection("saved_map_profile_unavailable", str(updated.map_profile))
    if command == "route":
        _require_phase(updated, "route")
        route = args.get("route", "")
        if route not in ROUTES:
            raise Rejection("route_choice_invalid", route)
        updated.routes[str(updated.stage)] = route
        updated.phase = "node"
    elif command == "branch":
        _require_phase(updated, "branch")
        side = args.get("side", "")
        if side not in ("left", "right"):
            raise Rejection("branch_choice_invalid", side)
        updated.branches[updated.branch_key] = side
        updated.phase = "node"
    elif command == "enter":
        _open_node(updated)
    elif command == "act":
        _require_phase(updated, "battle")
        updated.battle = advance(updated.battle, args)
        _battle_result(updated, gains)
    elif command == "resume_boss":
        _require_phase(updated, "boss_regroup")
        updated.battle = resume_boss(updated.battle)
        updated.phase = "battle"
        _battle_result(updated, gains)
    elif command == "take":
        _require_phase(updated, "reward")
        state = updated.node_state
        index = args.get("choice", 0)
        if not isinstance(index, int) or isinstance(index, bool) or not 1 <= index <= len(state["offer"]):
            raise Rejection("reward_choice_invalid")
        _receive(updated, state["offer"][index - 1], args.get("mode", "receive"), gains,
                 updated.node["id"] + f"/choice/{index}")
        state["offer_taken"] = index
        if state["offer_after"] == "event":
            updated.phase = "event"
        else:
            _complete(updated, "won" if any(h["node"] == updated.node["id"] and h["outcome"] == "won" for h in updated.history) else "resolved", gains)
    elif command in ("event", "accident"):
        _require_phase(updated, "event" if command == "event" else "accident")
        _event_choice(updated, args.get("choice", 0), args, gains)
    elif command == "leave":
        _require_phase(updated, "shop", "event")
        _complete(updated, "resolved", gains)
    elif command == "upgrade":
        _require_phase(updated, "event")
        skill = args.get("skill", "")
        if skill not in updated.actor.skills:
            raise Rejection("skill_not_learned", skill)
        level = updated.actor.skills[skill]
        if level >= min(5, updated.stage + 2):
            raise Rejection("skill_stage_locked", skill)
        cost = UPGRADE_COST[level]
        if updated.coin < cost:
            raise Rejection("insufficient_coin", skill)
        updated.coin -= cost
        updated.actor.skills[skill] += 1
        gains.append(Gain("skill", skill, level + 1))
    elif command == "buy":
        _require_phase(updated, "shop")
        stock = next((s for s in updated.node_state["stock"] if s["id"] == str(args.get("stock", ""))), None)
        if stock is None:
            raise Rejection("shop_stock_missing")
        if stock["stock"] <= 0:
            raise Rejection("shop_stock_sold_out", stock["id"])
        if updated.coin < stock["price"]:
            raise Rejection("insufficient_coin", stock["id"])
        _receive(updated, stock["reward"], "receive", gains,
                 updated.node["id"] + f"/stock/{stock['id']}/{stock['stock']}")
        updated.coin -= stock["price"]
        stock["stock"] -= 1
    elif command == "refresh":
        _require_phase(updated, "shop")
        state = updated.node_state
        if state["refresh_used"]:
            raise Rejection("shop_refresh_already_used")
        if updated.coin < 8:
            raise Rejection("insufficient_coin", "shop_refresh")
        fresh = _shop(updated, True)
        for old, new in zip(state["stock"], fresh, strict=True):
            if old["stock"]:
                new["stock"] = old["stock"]
                old.update(new)
        state["refresh_used"] = True
        updated.coin -= 8
    elif command in ("equip", "unequip"):
        _noncombat(updated)
        slot = args.get("slot")
        if not isinstance(slot, int) or isinstance(slot, bool) or not 0 <= slot < 5:
            raise Rejection("equipment_slot_invalid")
        actor = updated.actor
        if command == "equip":
            instance = _bag_remove(updated.equipment_bag, args.get("equipment", ""), "equipment_missing")
            expected = "weapon" if slot == 0 else "armor" if slot == 1 else "accessory"
            if EQUIPMENT[instance["definition"]].slot != expected:
                raise Rejection("equipment_slot_mismatch", instance["definition"])
            if slot >= 2 and any(i and n != slot and i["definition"] == instance["definition"] for n, i in enumerate(actor.equipment[2:], 2)):
                raise Rejection("duplicate_accessory", instance["definition"])
        else:
            instance = None
            if actor.equipment[slot] is None:
                raise Rejection("equipment_slot_empty")
            if len(updated.equipment_bag) >= CAPACITIES["equipment"]:
                raise Rejection("inventory_full", "equipment")
        if actor.equipment[slot] is not None:
            updated.equipment_bag.append(actor.equipment[slot])
        actor.equipment[slot] = instance
        actor.clamp_resources()
    elif command == "use":
        _noncombat(updated)
        actor = use_noncombat_item(updated.actor, args.get("item", ""), updated.battle)
        if updated.battle:
            updated.battle.actors[0] = actor
        else:
            updated.player = actor
    elif command in ("learn", "sell_book"):
        _noncombat(updated)
        book = _bag_remove(updated.books, args.get("book", ""), "book_missing")
        if command == "sell_book":
            updated.coin += 8 if book["definition"] in updated.actor.skills else 6
        else:
            actor = updated.actor
            if book["definition"] in actor.skills:
                raise Rejection("skill_already_learned", book["definition"])
            if len(actor.skills) >= 4:
                raise Rejection("extra_skill_slots_full")
            actor.skills[book["definition"]] = 1
    elif command == "sell_equipment":
        _require_phase(updated, "shop")
        instance = _bag_remove(updated.equipment_bag, args.get("equipment", ""), "equipment_missing")
        updated.coin += EQUIPMENT_SELL[GRADES.index(instance["grade"])]
    elif command == "discard":
        _noncombat(updated)
        kind = args.get("kind")
        if kind == "equipment":
            _bag_remove(updated.equipment_bag, args.get("instance", ""), "equipment_missing")
        elif kind == "book":
            _bag_remove(updated.books, args.get("instance", ""), "book_missing")
        elif kind == "item":
            item = args.get("instance", "")
            if updated.actor.items.get(item, 0) <= 0:
                raise Rejection("consumable_missing", item)
            updated.actor.items[item] -= 1
        else:
            raise Rejection("inventory_kind_invalid")
    elif command == "end":
        if args.get("confirmed") is not True:
            raise Rejection("end_confirmation_required")
        if updated.battle and not any(h["node"] == updated.node["id"] for h in updated.history):
            _record(updated, "abandoned", updated.battle)
        _terminal(updated, "abandoned", gains)
    else:
        raise Rejection("run_command_invalid", command)
    return updated, gains
