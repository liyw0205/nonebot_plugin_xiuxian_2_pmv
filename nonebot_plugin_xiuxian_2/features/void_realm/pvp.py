"""Unlocked standard builds and replayable automatic matches, no PVE assets."""

import json
import time
import uuid
from copy import deepcopy

from .battle import Battle, new_battle
from .content import (
    CONTENT_VERSION, EQUIPMENT, GRADES, IDENTITIES, ITEMS, RULES_VERSION, SKILLS,
    require_content_references, saved_versions,
)
from .map import equipment_instance
from .schemas import Rejection, identity_fighter
from .randomness import RandomStreams
from .repository import encode, owner_namespace_filter
from .strategy import STRATEGIES, automatic_action, automatic_turn


def _build_content(build, content_version):
    require_content_references(content_version,
        skills=(IDENTITIES[build["identity"]].special, *(s["skill"] for s in build["extras"])),
        equipment=(e["definition"] for e in build["equipment"] if e), items=build["items"])


def _match_versions(state):
    content_version, _ = saved_versions(state)
    for build in state["builds"]:
        _build_content(build, content_version)
    for key in ("initial_battle", "battle"):
        for actor in state[key]["actors"]:
            require_content_references(content_version, skills=actor["skills"],
                equipment=(e["definition"] for e in actor["equipment"] if e), items=actor["items"])


def _read_match(payload, match_id):
    try:
        state = json.loads(payload)
        _match_versions(state)
        return state
    except (ValueError, TypeError, KeyError) as exc:
        raise Rejection("pvp_save_corrupt", match_id) from exc


def validate_build(build, catalog, content_version=CONTENT_VERSION):
    if not isinstance(build, dict) or set(build) != {"identity", "special_level", "extras", "equipment", "items", "skill_order", "item_order", "strategy"}:
        raise Rejection("pvp_build_structure_invalid")
    unlocked = {(r["kind"], r["definition"]): r["rank"] for r in catalog}
    identity = build["identity"]
    if not isinstance(identity, str) or identity not in IDENTITIES or unlocked.get(("identity", identity), 0) < 1:
        raise Rejection("pvp_identity_not_unlocked", str(identity))
    skills = {IDENTITIES[identity].special: build["special_level"]}
    extras = build["extras"]
    if not isinstance(extras, list) or len(extras) > 3:
        raise Rejection("extra_skill_slots_full")
    for extra in extras:
        if not isinstance(extra, dict) or set(extra) != {"skill", "level"}:
            raise Rejection("pvp_skill_selection_invalid")
        if not isinstance(extra["skill"], str):
            raise Rejection("pvp_skill_selection_invalid")
        if extra["skill"] in skills:
            raise Rejection("pvp_duplicate_skill", extra["skill"])
        skills[extra["skill"]] = extra["level"]
    for skill, level in skills.items():
        if skill not in SKILLS or not isinstance(level, int) or isinstance(level, bool) or not 1 <= level <= unlocked.get(("skill", skill), 0):
            raise Rejection("pvp_skill_stage_not_unlocked", str(skill))
    equipment = build["equipment"]
    if not isinstance(equipment, list) or len(equipment) != 5:
        raise Rejection("pvp_equipment_slots_invalid")
    accessories = set()
    for index, instance in enumerate(equipment):
        if instance is None:
            continue
        if not isinstance(instance, dict) or set(instance) != {"definition", "grade"}:
            raise Rejection("pvp_equipment_selection_invalid")
        definition, grade = instance["definition"], instance["grade"]
        if not isinstance(definition, str) or not isinstance(grade, str) or definition not in EQUIPMENT or grade not in GRADES:
            raise Rejection("equipment_definition_invalid", str(definition))
        if GRADES.index(grade) + 1 > unlocked.get(("equipment", definition), 0):
            raise Rejection("pvp_equipment_grade_not_unlocked", definition)
        slot = "weapon" if index == 0 else "armor" if index == 1 else "accessory"
        if EQUIPMENT[definition].slot != slot:
            raise Rejection("equipment_slot_mismatch", definition)
        if index >= 2:
            if definition in accessories:
                raise Rejection("duplicate_accessory", definition)
            accessories.add(definition)
    items = build["items"]
    if not isinstance(items, list) or len(items) > 3 or any(not isinstance(i, str) for i in items) or len(set(items)) != len(items):
        raise Rejection("pvp_item_slots_invalid")
    for item in items:
        if item not in ITEMS or unlocked.get(("item", item), 0) < 1:
            raise Rejection("pvp_item_not_unlocked", str(item))
    if not isinstance(build["skill_order"], list) or any(not isinstance(s, str) for s in build["skill_order"]) or len(build["skill_order"]) != len(skills) or set(build["skill_order"]) != set(skills):
        raise Rejection("pvp_skill_priority_invalid")
    if not isinstance(build["item_order"], list) or any(not isinstance(i, str) for i in build["item_order"]) or len(build["item_order"]) != len(items) or set(build["item_order"]) != set(items):
        raise Rejection("pvp_item_priority_invalid")
    if build["strategy"] not in STRATEGIES:
        raise Rejection("pvp_strategy_invalid")
    _build_content(build, content_version)
    return deepcopy(build)


def build_actor(build, actor_id, name):
    actor = identity_fighter(build["identity"], actor_id, name)
    special = IDENTITIES[build["identity"]].special
    actor.skills = {special: build["special_level"], **{s["skill"]: s["level"] for s in build["extras"]}}
    rng = RandomStreams("standard-template-v1")
    actor.equipment = [None if e is None else equipment_instance(rng, f"standard/{i}", e["definition"], e["grade"], True)
                       for i, e in enumerate(build["equipment"])]
    actor.items = {item: 1 for item in build["items"]}
    actor.hp = actor.stats()["max_hp"]
    return actor


def strength(build):
    return build["special_level"] + sum(s["level"] for s in build["extras"]) + sum(GRADES.index(e["grade"]) + 1 for e in build["equipment"] if e)


def default_build(catalog):
    identity = next((r["definition"] for r in catalog if r["kind"] == "identity"), None)
    if identity is None:
        raise Rejection("pvp_no_identity_unlocked")
    special = IDENTITIES[identity].special
    level = next(r["rank"] for r in catalog if r["kind"] == "skill" and r["definition"] == special)
    return {"identity": identity, "special_level": level, "extras": [], "equipment": [None] * 5,
            "items": [], "skill_order": [special], "item_order": [], "strategy": "balanced"}


def replay_match(state):
    _match_versions(state)
    battle = Battle.from_dict(state["initial_battle"])
    for _ in range(state["battle"]["turns_committed"]):
        decisions = [automatic_action(battle, i, **_policy(state["builds"][i])) for i in (0, 1)]
        for i, decision in enumerate(decisions):
            battle.log(battle.actors[i], "automatic_decision", action=decision)
        from .battle import advance
        battle = advance(battle, *decisions)
    return battle


def _policy(build):
    return {"skill_order": build["skill_order"], "item_order": build["item_order"], "strategy": build["strategy"]}


class VoidRealmPvpApplication:
    def __init__(self, repository, *, clock=None, seed_factory=None):
        self.repository = repository
        self.clock = clock or time.time
        self.seed_factory = seed_factory or (lambda: uuid.uuid4().hex)

    def build(self, owner):
        with self.repository._uow() as uow:
            self.repository.require_schema(uow)
            row = uow.query_one("SELECT version,build_json FROM void_realm_builds WHERE owner=?", (owner,))
            return None if row is None else (json.loads(row["build_json"]), row["version"])

    def invitations(self, owner):
        now = int(self.clock())
        with self.repository._uow() as uow:
            self.repository.require_schema(uow)
            return [{"id": r["invite_id"], "version": r["version"], "expires_at": r["expires_at"],
                     "state": json.loads(r["state_json"])} for r in uow.query_all(
                "SELECT * FROM (SELECT * FROM (SELECT rowid AS sequence,* FROM void_realm_invites WHERE inviter=? AND expires_at>=? AND json_extract(state_json,'$.phase') IN ('invited','accepted') ORDER BY expires_at DESC,rowid LIMIT 20) "
                "UNION SELECT * FROM (SELECT rowid AS sequence,* FROM void_realm_invites WHERE target=? AND expires_at>=? AND json_extract(state_json,'$.phase') IN ('invited','accepted') ORDER BY expires_at DESC,rowid LIMIT 20)) ORDER BY expires_at DESC,sequence LIMIT 20",
                (owner, now, owner, now))]

    def invitation(self, owner, invite_id):
        with self.repository._uow() as uow:
            self.repository.require_schema(uow)
            row = uow.query_one("SELECT version,inviter,target FROM void_realm_invites WHERE invite_id=?", (invite_id,))
            if row is None:
                raise Rejection("pvp_invitation_missing", invite_id)
            if owner not in (row["inviter"], row["target"]):
                raise Rejection("pvp_invitation_wrong_participant")
            return {"version": row["version"]}

    def match(self, owner, match_id=""):
        with self.repository._uow() as uow:
            self.repository.require_schema(uow)
            if not match_id:
                active = uow.query_one("SELECT match_id FROM void_realm_pvp_active WHERE owner=?", (owner,))
                if active is None:
                    return None
                match_id = active["match_id"]
            row = uow.query_one("SELECT * FROM void_realm_matches WHERE match_id=?", (match_id,))
            if row is None:
                raise Rejection("pvp_match_missing", match_id)
            state = _read_match(row["state_json"], match_id)
            if owner not in state["owners"]:
                raise Rejection("pvp_match_not_participant", match_id)
            return state, row["version"]

    def pending(self, limit=20):
        with self.repository._uow() as uow:
            self.repository.require_schema(uow)
            # Keep the activity table outermost, including when all history is finished.
            return [{"id": r["match_id"], "version": r["version"], "owner": r["owner"]}
                    for r in uow.query_all("SELECT m.match_id,m.version,a.owner FROM void_realm_pvp_active a CROSS JOIN void_realm_matches m WHERE m.match_id=a.match_id AND a.owner=json_extract(m.state_json,'$.owners[0]') ORDER BY m.updated_at,m.match_id LIMIT ?", (min(50, max(1, limit)),))]

    def records(self, owner, limit=10):
        limit = min(50, max(1, limit))
        with self.repository._uow() as uow:
            self.repository.require_schema(uow)
            return [{"id": row["match_id"], "state": _read_match(row["state_json"], row["match_id"])} for row in uow.query_all(
                "SELECT match_id,state_json FROM (SELECT * FROM (SELECT match_id,state_json,updated_at FROM void_realm_matches WHERE json_extract(state_json,'$.owners[0]')=? AND json_extract(state_json,'$.result')<>'' ORDER BY updated_at DESC,match_id LIMIT ?) "
                "UNION SELECT * FROM (SELECT match_id,state_json,updated_at FROM void_realm_matches WHERE json_extract(state_json,'$.owners[1]')=? AND json_extract(state_json,'$.result')<>'' ORDER BY updated_at DESC,match_id LIMIT ?)) ORDER BY updated_at DESC,match_id LIMIT ?", (owner, limit, owner, limit, limit))]

    def opponents(self, owner):
        namespace = owner.rsplit(":", 1)[0] + ":"
        owner_filter, params = owner_namespace_filter("owner", namespace)
        with self.repository._uow() as uow:
            self.repository.require_schema(uow)
            return [r["owner"] for r in uow.query_all("SELECT owner FROM void_realm_builds WHERE owner<>? AND " + owner_filter + " ORDER BY owner LIMIT 100", (owner, *params))]

    def leaderboard(self, namespace, limit=20):
        owners = [f"json_extract(state_json,'$.owners[{side}]')" for side in (0, 1)]
        partitions = [owner_namespace_filter(column, namespace) for column in owners]
        with self.repository._uow() as uow:
            self.repository.require_schema(uow)
            rows = uow.query_all(
                ("WITH played AS (SELECT {left} AS owner,json_extract(state_json,'$.result') AS outcome FROM void_realm_matches WHERE json_extract(state_json,'$.result')<>'' AND {left_filter} "
                 "UNION ALL SELECT {right},CASE json_extract(state_json,'$.result') WHEN 'won' THEN 'loss' WHEN 'loss' THEN 'won' ELSE 'draw' END FROM void_realm_matches WHERE json_extract(state_json,'$.result')<>'' AND {right_filter}) "
                 "SELECT owner,SUM(outcome='won') AS wins,SUM(outcome='draw') AS draws,COUNT(*) AS games FROM played GROUP BY owner ORDER BY wins DESC,owner LIMIT ?").format(
                     left=owners[0], right=owners[1], left_filter=partitions[0][0], right_filter=partitions[1][0]),
                (*partitions[0][1], *partitions[1][1], min(50, max(1, limit))))
            result, previous, rank = [], None, 0
            for position, row in enumerate(rows, 1):
                if row["wins"] != previous:
                    rank = position
                previous = row["wins"]
                result.append({**dict(row), "rank": rank})
            return result

    def spectate(self, namespace, match_id):
        with self.repository._uow() as uow:
            self.repository.require_schema(uow)
            row = uow.query_one("SELECT state_json FROM void_realm_matches WHERE match_id=?", (match_id,))
            if row is None:
                raise Rejection("pvp_match_missing", match_id)
            state = _read_match(row["state_json"], match_id)
            if any(not owner.startswith(namespace) for owner in state["owners"]):
                raise Rejection("pvp_target_namespace_mismatch")
            battle = state["battle"]
            view = {key: battle[key] for key in ("id", "turn", "phase", "actors", "trace", "turns_committed")}
            return {"battle": view, "result": state["result"], "builds": state["builds"],
                    "content_version": state["content_version"], "rules_version": state["rules_version"]}

    def execute(self, owner, operation, command, args=None, *, version=0, issued_at=None):
        args = deepcopy(args or {})
        now = int(self.clock())
        request = {"command": "pvp_" + command, "args": args, "version": version, "issued_at": issued_at}
        expected = []
        released = []

        def prove(uow):
            if command == "surrender" and args.get("_confirmation") and uow.query_one("SELECT 1 FROM void_realm_previews WHERE owner=?", (owner,)):
                raise Rejection("preview_consume_rejected")
            for table, key, value, fields in expected:
                row = uow.query_one(f"SELECT * FROM {table} WHERE {key}=?", (value,))
                if row is None or any(row[k] != v for k, v in fields.items()):
                    raise Rejection("pvp_save_projection_changed", value)
            for participant in released:
                if uow.query_one("SELECT 1 FROM void_realm_pvp_active WHERE owner=?", (participant,)):
                    raise Rejection("pvp_active_release_rejected")

        def verify_row(uow, table, key, value, fields):
            expected.append((table, key, value, fields))
            prove(uow)

        def apply(active, uow):
            if not isinstance(version, int) or isinstance(version, bool) or version < 0:
                raise Rejection("pvp_version_invalid")
            if issued_at is not None and (not isinstance(issued_at, int) or isinstance(issued_at, bool) or issued_at > now + 30 or now - issued_at > 900):
                raise Rejection("button_expired")
            if command == "save_build":
                current = uow.query_one("SELECT version FROM void_realm_builds WHERE owner=?", (owner,))
                actual = current["version"] if current else 0
                if version != actual:
                    raise Rejection("pvp_build_stale")
                catalog = [dict(r) for r in uow.query_all("SELECT kind,definition,rank FROM void_realm_catalog WHERE owner=?", (owner,))]
                build = validate_build(args.get("build"), catalog)
                payload = encode(build)
                cursor = uow.execute("INSERT INTO void_realm_builds(owner,version,build_json) VALUES (?,?,?) ON CONFLICT(owner) DO UPDATE SET version=excluded.version,build_json=excluded.build_json", (owner, actual + 1, payload))
                if cursor.rowcount != 1:
                    raise Rejection("pvp_build_save_rejected")
                verify_row(uow, "void_realm_builds", "owner", owner, {"version": actual + 1, "build_json": payload})
                return [], [], {"status": "success", "build_version": actual + 1}
            if command == "invite":
                target = args.get("target", "")
                if not target or target == owner:
                    raise Rejection("pvp_self_or_missing_target")
                if target.split(":", 2)[:2] != owner.split(":", 2)[:2]:
                    raise Rejection("pvp_target_namespace_mismatch")
                row = uow.query_one("SELECT * FROM void_realm_builds WHERE owner=?", (owner,))
                if row is None:
                    raise Rejection("pvp_build_missing")
                if row["version"] != version:
                    raise Rejection("pvp_build_stale")
                if uow.query_one("SELECT 1 FROM void_realm_pvp_active WHERE owner IN (?,?)", (owner, target)):
                    raise Rejection("pvp_participant_already_active")
                if uow.query_one("SELECT 1 FROM void_realm_invites WHERE inviter=? AND expires_at>=? AND json_extract(state_json,'$.phase') IN ('invited','accepted')", (owner, now)):
                    raise Rejection("pvp_pending_invitation_exists")
                invite_id = uuid.uuid5(uuid.NAMESPACE_URL, owner + "/" + operation).hex
                state = {"phase": "invited", "owners": [owner, target], "builds": [json.loads(row["build_json"]), None]}
                payload = encode(state)
                cursor = uow.execute("INSERT INTO void_realm_invites VALUES (?,?,?,?,?,?)", (invite_id, owner, target, 1, now + 900, payload))
                if cursor.rowcount != 1:
                    raise Rejection("pvp_invitation_save_rejected")
                verify_row(uow, "void_realm_invites", "invite_id", invite_id, {"inviter": owner, "target": target, "version": 1, "expires_at": now + 900, "state_json": payload})
                return [], [], {"status": "success", "invite_id": invite_id, "invite_version": 1}
            if command in ("accept", "confirm", "decline"):
                invite_id = args.get("invite", "")
                row = uow.query_one("SELECT * FROM void_realm_invites WHERE invite_id=?", (invite_id,))
                if row is None:
                    raise Rejection("pvp_invitation_missing")
                if row["version"] != version:
                    raise Rejection("pvp_invitation_stale")
                if now > row["expires_at"]:
                    raise Rejection("pvp_invitation_expired")
                state = json.loads(row["state_json"])
                required_owner = row["inviter"] if command == "confirm" else row["target"]
                if owner != required_owner:
                    raise Rejection("pvp_invitation_wrong_participant")
                if state["phase"] != ("accepted" if command == "confirm" else "invited"):
                    raise Rejection("pvp_invitation_already_handled")
                if command == "accept":
                    build = uow.query_one("SELECT * FROM void_realm_builds WHERE owner=?", (owner,))
                    if build is None:
                        raise Rejection("pvp_build_missing")
                    state["builds"][1] = json.loads(build["build_json"])
                    state["phase"] = "accepted"
                elif command == "decline":
                    state["phase"] = "declined"
                else:
                    if uow.query_one("SELECT 1 FROM void_realm_pvp_active WHERE owner IN (?,?)", tuple(state["owners"])):
                        raise Rejection("pvp_participant_already_active")
                    for participant, build in zip(state["owners"], state["builds"], strict=True):
                        catalog = [dict(r) for r in uow.query_all("SELECT kind,definition,rank FROM void_realm_catalog WHERE owner=?", (participant,))]
                        validate_build(build, catalog)
                    match_id = uuid.uuid5(uuid.NAMESPACE_URL, invite_id + "/match").hex
                    actors = [build_actor(b, str(i), "甲" if i == 0 else "乙") for i, b in enumerate(state["builds"])]
                    battle = new_battle(match_id, *actors, RandomStreams(self.seed_factory()), mode="pvp")
                    match = {"owners": state["owners"], "builds": state["builds"], "content_version": CONTENT_VERSION,
                             "rules_version": RULES_VERSION, "initial_battle": battle.to_dict(), "battle": battle.to_dict(), "result": "", "end_reason": ""}
                    encoded_match = encode(match)
                    cursor = uow.execute("INSERT INTO void_realm_matches VALUES (?,?,?,?)", (match_id, 1, encoded_match, now))
                    if cursor.rowcount != 1:
                        raise Rejection("pvp_match_save_rejected")
                    verify_row(uow, "void_realm_matches", "match_id", match_id, {"version": 1, "state_json": encoded_match})
                    for participant in state["owners"]:
                        cursor = uow.execute("INSERT INTO void_realm_pvp_active VALUES (?,?)", (participant, match_id))
                        if cursor.rowcount != 1:
                            raise Rejection("pvp_active_lock_rejected")
                        verify_row(uow, "void_realm_pvp_active", "owner", participant, {"match_id": match_id})
                    state["phase"] = "matched"
                    state["match_id"] = match_id
                payload = encode(state)
                cursor = uow.execute("UPDATE void_realm_invites SET version=version+1,state_json=? WHERE invite_id=? AND version=?", (payload, invite_id, version))
                if cursor.rowcount != 1:
                    raise Rejection("pvp_invitation_save_rejected")
                verify_row(uow, "void_realm_invites", "invite_id", invite_id, {"state_json": payload, "version": version + 1})
                return [], [], {"status": "success", "invite_id": invite_id, "invite_version": version + 1, "match_id": state.get("match_id", "")}
            if command in ("tick", "surrender"):
                match_id = args.get("match", "")
                row = uow.query_one("SELECT * FROM void_realm_matches WHERE match_id=?", (match_id,))
                if row is None:
                    raise Rejection("pvp_match_missing")
                state = _read_match(row["state_json"], match_id)
                if owner not in state["owners"]:
                    raise Rejection("pvp_match_not_participant")
                if row["version"] != version:
                    raise Rejection("pvp_match_stale")
                if state["result"]:
                    raise Rejection("pvp_match_terminal")
                battle = Battle.from_dict(state["battle"])
                if command == "surrender":
                    if args.get("_confirmation"):
                        self.repository.confirm_surrender(uow, owner, args.get("_scene", owner), match_id, version, now)
                    battle.result = "loss" if owner == state["owners"][0] else "won"
                    battle.phase = "terminal"
                    state["end_reason"] = "surrender"
                else:
                    for _ in range(3):
                        if battle.phase == "terminal":
                            break
                        decisions = [automatic_action(battle, i, **_policy(state["builds"][i])) for i in (0, 1)]
                        for i, decision in enumerate(decisions):
                            battle.log(battle.actors[i], "automatic_decision", action=decision)
                        from .battle import advance
                        battle = advance(battle, *decisions)
                state["battle"] = battle.to_dict()
                if battle.phase == "terminal":
                    state["result"] = battle.result
                    state["end_reason"] = state["end_reason"] or "battle"
                    for participant in state["owners"]:
                        deleted = uow.execute("DELETE FROM void_realm_pvp_active WHERE owner=? AND match_id=?", (participant, match_id))
                        if deleted.rowcount != 1:
                            raise Rejection("pvp_active_release_rejected")
                        released.append(participant)
                payload = encode(state)
                cursor = uow.execute("UPDATE void_realm_matches SET version=version+1,state_json=?,updated_at=? WHERE match_id=? AND version=?", (payload, now, match_id, version))
                if cursor.rowcount != 1:
                    raise Rejection("pvp_match_save_rejected")
                verify_row(uow, "void_realm_matches", "match_id", match_id, {"version": version + 1, "state_json": payload})
                return [], [], {"status": "success", "match_id": match_id, "match_version": version + 1, "result": state["result"]}
            raise Rejection("pvp_command_invalid", command)

        return self.repository.operate(owner, operation, request, now, apply, prove)
