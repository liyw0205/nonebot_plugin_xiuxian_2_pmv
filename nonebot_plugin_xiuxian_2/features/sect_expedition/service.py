"""宗门远征应用服务：报名、出发冻结、子进程分关战斗与幂等发奖。"""

from __future__ import annotations

import json
import logging
import time
from copy import deepcopy
from hashlib import sha256
from pathlib import Path
from threading import Lock
from typing import Any
from uuid import uuid4

from ...core.errors import DomainError
from ...paths import get_paths
from ..daily.domain import encode
from ..dungeon.cooperative_domain import (
    RULE_VERSION,
    stage_plan,
    validate_plan,
    validate_result,
)
from .domain import (
    CHAPTER_NAMES,
    DEFAULT_MAX_CHAPTERS,
    LEADER_POSITIONS,
    DEFAULT_MAX_MEMBERS,
    MIN_MEMBERS,
    ROLE_ROTATION,
    STAGE_CANCELLED,
    STAGE_CHOICES,
    STAGE_FAILED,
    STAGE_PREPARING,
    STAGE_RUNNING,
    STAGE_SETTLED,
    failure_from_error,
    member_limit,
    page_number,
    parse_expedition_command,
    reject,
    result,
    scene_allowed,
)
from .migrations import apply_sect_expeditions
from .repository import ExpeditionRepository, payload_digest

logger = logging.getLogger(__name__)

STAGE_LABELS = {
    STAGE_PREPARING: "集结中",
    STAGE_RUNNING: "远征进行中",
    STAGE_SETTLED: "已通关",
    STAGE_FAILED: "远征失败",
    STAGE_CANCELLED: "已解散",
}
DEFAULT_CHOICES = {1: "稳守", 2: "绕行", 3: "持久"}
DEFAULT_PREPARE_SECONDS = 3600
LEASE_SECONDS = 30.0

HELP_TEXT = (
    "【宗门远征】宗门道友结伴远征三关（破阵、渡厄、镇岳）。\n"
    "• 宗门远征 发起：发起本宗远征（同宗同时限一场进行中）。\n"
    "• 宗门远征 加入：加入本宗集结中的远征（2~4人，重复加入不重复计费）。\n"
    "• 宗门远征 出发：发起人确认出发，按冻结名单一次性原子扣除入场灵石并冻结队伍快照。\n"
    "• 宗门远征 继续：推进下一关（本队成员或发起人均可触发）。\n"
    "• 宗门远征 退出：集结中退出（发起人退出则解散且未扣费）；远征中退出仅放弃后续关卡奖励，战斗仍按冻结快照打完。\n"
    "• 宗门远征 状态 / 战报 [页码]：查看进度与已保存战报（每页12条）。\n"
    "• 奖励：每胜一关发放灵石与修为给未退出成员，失败保留已得关卡奖励并给未退出成员保底参与奖。"
)


def _default_choice(chapter: int) -> str:
    return DEFAULT_CHOICES.get(chapter, STAGE_CHOICES.get(chapter, "稳守"))


class SectExpeditionService:
    def __init__(self, database, battle=None, clock=None, enabled=lambda: True,
                 entry_stone: int = 0, reward_stone_base: int = 5000, *, data_dir=None):
        self.database = Path(database)
        self.repository = ExpeditionRepository(self.database)
        self._battle = battle
        self.clock = clock
        self.enabled = enabled
        self.entry_stone = max(0, int(entry_stone))
        self.reward_stone_base = max(0, int(reward_stone_base))
        self.data_dir = Path(data_dir) if data_dir else Path(get_paths().data)
        self._advancing: set[tuple[str, str]] = set()
        self._advancing_lock = Lock()
        self._ensure_schema()

    def _ensure_schema(self) -> None:
        self.database.parent.mkdir(parents=True, exist_ok=True)
        with self.repository.transaction() as uow:
            apply_sect_expeditions(uow)

    def now(self) -> float:
        if self.clock is None:
            return time.time()
        value = self.clock.now() if callable(getattr(self.clock, "now", None)) else self.clock()
        return float(value.timestamp()) if hasattr(value, "timestamp") else float(value)

    def battle(self):
        if self._battle is None:
            from ..dungeon.cooperative_battle import CooperativeBattle

            self._battle = CooperativeBattle()
        return self._battle

    @staticmethod
    def _guard_call(action: str, fn, *args, **kwargs) -> dict:
        try:
            return fn(*args, **kwargs)
        except Exception as exc:
            if isinstance(exc, DomainError):
                return failure_from_error(action, exc)
            logger.exception("sect expedition action failed: action=%s", action)
            return failure_from_error(action, exc)

    # ------------------------------------------------------------------ #
    # 公开 API（统一返回 dict）
    # ------------------------------------------------------------------ #
    def start(self, user_id, operation_id, *, scene: str = "", max_members: int = DEFAULT_MAX_MEMBERS) -> dict:
        return self._guard_call("start", self._start, str(user_id), operation_id, scene, max_members)

    def join(self, user_id, operation_id, trial_id=None, *, scene: str = "") -> dict:
        return self._guard_call("join", self._join, str(user_id), operation_id, trial_id, scene)

    def leave(self, user_id, operation_id, trial_id=None) -> dict:
        return self._guard_call("leave", self._leave, str(user_id), operation_id, trial_id)

    def launch(self, user_id, operation_id, trial_id=None) -> dict:
        return self._guard_call("launch", self._launch, str(user_id), operation_id, trial_id)

    def advance(self, operation_id, trial_id=None, user_id=None) -> dict:
        return self._guard_call("advance", self._advance, operation_id, trial_id, user_id)

    def status(self, user_id=None, trial_id=None) -> dict:
        return self._guard_call("status", self._status, user_id, trial_id)

    def report(self, trial_id=None, page=1, user_id=None, page_size: int = 12) -> dict:
        return self._guard_call("report", self._report, trial_id, page, user_id, page_size)

    # ------------------------------------------------------------------ #
    # start / join / leave / launch
    # ------------------------------------------------------------------ #
    def _run_mutate(self, action: str, operation_id: str, payload: dict, handler) -> dict:
        if not operation_id or not str(operation_id).strip():
            reject("request_missing")
        digest = payload_digest(dict(action=action, **payload))
        with self.repository.transaction() as uow:
            replay = self.repository.replay(uow, str(operation_id), digest)
            if replay is not None:
                replay.setdefault("action", action)
                replay.setdefault("text", replay.get("message", ""))
                return replay
            out = handler(uow)
            out.setdefault("action", action)
            out.setdefault("text", out.get("message", ""))
            out["replayed"] = bool(out.get("replayed", False))
            self.repository.receipt(uow, str(operation_id), digest, out, self.now())
            return out

    def _start(self, user_id: str, operation_id: str, scene: str, max_members: int) -> dict:
        if not self.enabled():
            reject("disabled", user_id)
        limit = member_limit(max_members)

        def handler(uow):
            profile = self.repository.profile_safe(uow, user_id)
            if profile is None:
                reject("profile_missing", user_id)
            sect_id = int(profile.get("sect_id") or 0)
            if sect_id <= 0:
                reject("sect_required", user_id)
            if not self.repository.sect_exists(uow, sect_id):
                reject("sect_required", user_id)
            pos = profile.get("sect_position")
            pos_int = int(pos) if pos is not None else 0
            is_owner = False
            sect_row = uow.query_one("SELECT sect_owner FROM sects WHERE sect_id=?", (sect_id,)) \
                if uow.query_one("SELECT name FROM sqlite_master WHERE type='table' AND name='sects' AND sql LIKE '%sect_owner%'") is not None else None
            if sect_row and sect_row.get("sect_owner") is not None:
                is_owner = str(sect_row["sect_owner"]) == user_id
            if pos_int not in LEADER_POSITIONS and not is_owner:
                reject("sect_permission", user_id)
            active = self.repository.active_sect_trial(uow, sect_id)
            if active is not None:
                reject("sect_expedition_active", "sect")
            other_active = self.repository.active_member_trials(uow, user_id)
            if other_active:
                reject("sect_expedition_joined", user_id)
            now = self.now()
            trial_id = uuid4().hex
            seed = int.from_bytes(sha256(f"{trial_id}:{operation_id}".encode()).digest()[:4], "big")
            base_plan = {"max_members": limit, "rules": self._rules_snapshot()}
            uow.execute(
                "INSERT INTO sect_expeditions(trial_id,sect_id,leader_id,stage,chapter,max_chapters,version,seed,"
                "plan_json,result_json,scene,created_at,updated_at,deadline) VALUES(?,?,?,?,1,?,1,?,?,?,?,?,?,?)",
                (trial_id, sect_id, user_id, STAGE_PREPARING, DEFAULT_MAX_CHAPTERS, seed,
                 encode(base_plan), "{}", str(scene or ""), now, now, now + DEFAULT_PREPARE_SECONDS),
            )
            uow.execute(
                "INSERT INTO sect_expedition_members(trial_id,user_id,joined_at,ready,withdrawn,reward_json) VALUES(?,?,?,1,0,'{}')",
                (trial_id, user_id, now),
            )
            view = self._view(uow, trial_id)
            msg = (f"已发起宗门远征（{view['sect_name'] or '本宗'}），队伍编号 {trial_id[:8]}。"
                   f"请同宗道友发送「宗门远征 加入」（2~{limit}人，入场费 {self.entry_stone} 灵石于出发时扣除），满员后由你发送「宗门远征 出发」。")
            return result("start", True, msg, view)

        return self._run_mutate("start", operation_id, {"user_id": user_id, "scene": scene or "", "max_members": limit}, handler)

    def _rules_snapshot(self) -> dict:
        entry = self.entry_stone
        reward = self.reward_stone_base
        try:
            entry = max(0, int(getattr(_xiu_config(), "sect_expedition_entry_stone", entry) or 0))
        except Exception:
            pass
        return {
            "entry_stone": entry,
            "reward_stone_base": reward,
            "failure_stone_base": reward // 5,
        }

    def _resolve_trial(self, uow, trial_id=None, *, user_id=None, prefer_sect_preparing=False) -> str:
        if trial_id:
            return str(trial_id)
        if prefer_sect_preparing and user_id is not None:
            profile = self.repository.profile_safe(uow, str(user_id))
            if profile and int(profile.get("sect_id") or 0) > 0:
                active = self.repository.active_sect_trial(uow, int(profile["sect_id"]))
                if active is not None and active["stage"] == STAGE_PREPARING:
                    return str(active["trial_id"])
        found = self.repository.current_for_user(uow, str(user_id)) if user_id is not None else None
        if not found:
            reject("trial_missing", str(user_id or ""))
        return found

    def _join(self, user_id: str, operation_id: str, trial_id, scene: str) -> dict:
        if not self.enabled():
            reject("disabled", user_id)

        def handler(uow):
            profile = self.repository.profile_safe(uow, user_id)
            if profile is None:
                reject("profile_missing", user_id)
            sect_id = int(profile.get("sect_id") or 0)
            if sect_id <= 0:
                reject("sect_required", user_id)
            selected = self._resolve_trial(uow, trial_id, user_id=user_id, prefer_sect_preparing=True)
            trial = self.repository.trial(uow, selected)
            if trial is None:
                reject("trial_missing", selected)
            if not scene_allowed(trial["scene"], scene or ""):
                reject("scene_mismatch", user_id)
            existing = self.repository.member(uow, selected, user_id)
            if existing is not None and not int(existing["withdrawn"]):
                view = self._view(uow, selected)
                out = result("join", True, "你已在本次宗门远征队伍中，无需重复加入（未重复扣费）。", view)
                out["replayed"] = True
                return out
            if trial["stage"] != STAGE_PREPARING:
                reject("phase_invalid", selected)
            if int(trial["sect_id"]) != sect_id:
                reject("sect_mismatch", user_id)
            other_active = [row for row in self.repository.active_member_trials(uow, user_id)
                            if row["trial_id"] != selected]
            if other_active:
                reject("sect_expedition_joined", user_id)
            base_plan = json.loads(trial["plan_json"] or "{}")
            max_members = int(base_plan.get("max_members") or DEFAULT_MAX_MEMBERS)
            members = self.repository.members(uow, selected)
            if len(members) >= max_members:
                reject("team_full", "team")
            now = self.now()
            if existing is not None:
                uow.execute(
                    "UPDATE sect_expedition_members SET withdrawn=0, ready=1, joined_at=? WHERE trial_id=? AND user_id=?",
                    (now, selected, user_id),
                )
            else:
                uow.execute(
                    "INSERT INTO sect_expedition_members(trial_id,user_id,joined_at,ready,withdrawn,reward_json) VALUES(?,?,?,1,0,'{}')",
                    (selected, user_id, now),
                )
            view = self._view(uow, selected)
            return result("join", True, f"已加入宗门远征（当前 {len(members) + 1} 人），出发时由发起人统一支付入场费。", view)

        return self._run_mutate("join", operation_id, {"user_id": user_id, "trial_id": trial_id or "", "scene": scene or ""}, handler)

    def _leave(self, user_id: str, operation_id: str, trial_id) -> dict:
        def handler(uow):
            selected = self._resolve_trial(uow, trial_id, user_id=user_id)
            trial = self.repository.trial(uow, selected)
            if trial is None:
                reject("trial_missing", selected)
            member = self.repository.member(uow, selected, user_id)
            if member is None:
                reject("not_member", user_id)
            row_stage = trial["stage"]
            if row_stage == STAGE_PREPARING:
                if str(trial["leader_id"]) == user_id:
                    row = dict(trial)
                    row["stage"] = STAGE_CANCELLED
                    row["updated_at"] = self.now()
                    row["result_json"] = trial["result_json"]
                    self.repository.save_trial(uow, row, int(trial["version"]))
                    view = self._view(uow, selected)
                    return result("leave", True, "发起人退出，本次宗门远征报名已解散；尚未出发，无人扣除灵石。", view)
                uow.execute("DELETE FROM sect_expedition_members WHERE trial_id=? AND user_id=?", (selected, user_id))
                row = dict(trial, updated_at=self.now())
                self.repository.save_trial(uow, row, int(trial["version"]))
                return result("leave", True, "已退出宗门远征集结，未产生任何扣费。", {"trial_id": selected, "stage": STAGE_PREPARING})
            if row_stage == STAGE_RUNNING:
                if int(member["withdrawn"]):
                    out = result("leave", True, "你已标记退出后续奖励资格，战斗仍按出发时冻结快照进行。", self._view(uow, selected))
                    out["replayed"] = True
                    return out
                uow.execute("UPDATE sect_expedition_members SET withdrawn=1, ready=0 WHERE trial_id=? AND user_id=?",
                            (selected, user_id))
                row = dict(trial, updated_at=self.now())
                self.repository.save_trial(uow, row, int(trial["version"]))
                view = self._view(uow, selected)
                return result("leave", True, "已离开后续奖励名单：战斗仍按冻结快照打完以保证确定性，此前已获得的关卡奖励保留，后续关卡不再发奖。", view)
            reject("phase_invalid", selected)

        return self._run_mutate("leave", operation_id, {"user_id": user_id, "trial_id": trial_id or ""}, handler)

    def _launch(self, user_id: str, operation_id: str, trial_id) -> dict:
        def handler(uow):
            selected = self._resolve_trial(uow, trial_id, user_id=user_id)
            trial = self.repository.trial(uow, selected)
            if trial is None:
                reject("trial_missing", selected)
            if str(trial["leader_id"]) != user_id:
                reject("not_leader", user_id)
            if trial["stage"] == STAGE_RUNNING:
                # 重复出发友好幂等：不重新冻结、不重复扣费。
                out = result("launch", True, "本次远征已经出发，正在按冻结名单推进关卡。", self._view(uow, selected))
                out["replayed"] = True
                return out
            if trial["stage"] != STAGE_PREPARING:
                reject("phase_invalid", selected)
            members = self.repository.members(uow, selected)
            base_plan = json.loads(trial["plan_json"] or "{}")
            limit = int(base_plan.get("max_members") or DEFAULT_MAX_MEMBERS)
            if not (MIN_MEMBERS <= len(members) <= min(limit, 4)):
                reject("member_count", "team")
            # 校验同宗未变
            for member in members:
                profile = self.repository.profile_safe(uow, member["user_id"])
                if profile is None or int(profile.get("sect_id") or 0) != int(trial["sect_id"]):
                    reject("sect_mismatch", member["user_id"])
            snapshot = self._freeze_snapshot(uow, members, int(trial["seed"]), limit)
            rules = base_plan.get("rules") if isinstance(base_plan.get("rules"), dict) else self._rules_snapshot()
            snapshot["rules"] = dict(self._rules_snapshot(), **rules, max_members=limit)
            entry_cost = int(rules.get("entry_stone", self.entry_stone))
            # 先冻结名单再原子扣费；任一成员余额不足即抛错回滚整笔事务（含所有扣费）。
            for member in members:
                self.repository.stone_change(uow, member["user_id"], -entry_cost)
            row = dict(trial)
            row["stage"] = STAGE_RUNNING
            row["chapter"] = 1
            row["plan_json"] = encode(snapshot)
            row["updated_at"] = self.now()
            self.repository.save_trial(uow, row, int(trial["version"]))
            view = self._view(uow, selected)
            msg = (f"宗门远征出发！已冻结 {len(members)} 名队员快照并扣除每人 {entry_cost} 灵石入场费。"
                   f"发送「宗门远征 继续」挑战{CHAPTER_NAMES.get(1, '第一关')}。")
            return result("launch", True, msg, view)

        return self._run_mutate("launch", operation_id, {"user_id": user_id, "trial_id": trial_id or ""}, handler)

    # ------------------------------------------------------------------ #
    # 属性与怪物快照构造（符合 CooperativeBattle plan schema）
    # ------------------------------------------------------------------ #
    def _realm_table(self) -> dict:
        path = self.data_dir / "境界.json"
        if path.is_file():
            try:
                return json.loads(path.read_text(encoding="utf-8"))
            except ValueError:
                return {}
        return {}

    @staticmethod
    def _realm_main(level: str) -> str:
        from ..dungeon.explore_encounters import JINJIE_LIST

        text = str(level or "感气境初期")
        for main in sorted(JINJIE_LIST, key=len, reverse=True):
            if text.startswith(main):
                return main
        return "感气境"

    def _player_snapshot(self, profile: dict) -> tuple[dict, str, dict]:
        uid = str(profile["user_id"])
        level = str(profile.get("level") or "感气境初期")
        realms = self._realm_table()
        realm_row = realms.get(level) or {}
        main = self._realm_main(level)
        try:
            realm_index = sorted({self._realm_main(k) for k in realms} or {main}).index(main) if realms else 1
        except ValueError:
            realm_index = 1
        base_hp = int(profile.get("hp") or 0)
        base_mp = int(profile.get("mp") or 0)
        base_atk = int(profile.get("atk") or 0)
        anchor_hp = max(1000, int(realm_row.get("HP") or 10000))
        anchor_mp = max(1000, int(realm_row.get("MP") or 10000))
        max_hp = max(1000, base_hp if base_hp > 0 else anchor_hp)
        max_mp = max(500, base_mp if base_mp > 0 else anchor_mp)
        attack = max(200, base_atk if base_atk > 0 else max(anchor_hp // 5, 500))
        attributes = {
            "user_id": uid,
            "nickname": str(profile.get("user_name") or uid),
            "max_hp": max_hp,
            "current_hp": max_hp,
            "max_mp": max_mp,
            "current_mp": max_mp,
            "attack": attack,
            "exp": max(0, int(profile.get("exp") or 0)),
            "critical_rate": 0,
            "critical_damage": 1.5,
            "crit_resist": 0,
            "crit_damage_reduction": 0,
            "boss_damage_bonus": 0,
            "damage_reduction": 0,
            "armor_penetration": 0,
            "accuracy": 100,
            "dodge": 0,
            "speed": 10,
            "start_skills": [],
            "set_bonus_effects": [],
        }
        player = {"属性": attributes, "本命法宝": None, "宠物": None, "其他": {}}
        profile_meta = {"realm": main, "realm_index": max(1, realm_index), "realm_exp": int(realm_row.get("exp") or 10000),
                        "level": level}
        return player, main, profile_meta

    def _freeze_snapshot(self, uow, members: list[dict], seed: int, max_members: int) -> dict:
        players: dict[str, Any] = {}
        roles: dict[str, str] = {}
        states: dict[str, Any] = {}
        levels: dict[str, str] = {}
        profile_metas: dict[str, Any] = {}
        for index, member in enumerate(members):
            uid = str(member["user_id"])
            profile = self.repository.profile_safe(uow, uid)
            player, _main, meta = self._player_snapshot(profile or {"user_id": uid})
            players[uid] = player
            roles[uid] = ROLE_ROTATION[index % len(ROLE_ROTATION)]
            attr = player["属性"]
            states[uid] = {"hp": attr["max_hp"], "mp": attr["max_mp"],
                           "max_hp": attr["max_hp"], "max_mp": attr["max_mp"]}
            levels[uid] = meta["level"]
            profile_metas[uid] = meta
        enemies = self._enemies(profile_metas, seed)
        return {
            "players": players,
            "enemies": enemies,
            "roles": roles,
            "levels": levels,
            "member_states": states,
            "rules": dict(self._rules_snapshot(), max_members=max_members),
        }

    def _enemies(self, profile_metas: dict, seed: int) -> list[dict]:
        from ..dungeon.cooperative_source import CooperativeSource

        try:
            source = CooperativeSource(self.database, self.database, self.data_dir)
            return source.enemies(profile_metas, str(seed))
        except Exception as exc:
            logger.warning("sect expedition enemy catalog fallback: %s", type(exc).__name__)
            base = max((meta["realm_exp"] for meta in profile_metas.values()), default=10000)
            enemies = []
            for index, kind in enumerate(("common", "elite", "boss")):
                hp = max(100, int(base * (0.05 + 0.03 * index)))
                atk = max(10, int(base * (0.02 + 0.01 * index)))
                enemy = {
                    "name": f"远征守关者·{index + 1}",
                    "jj": "感气境",
                    "气血": hp,
                    "总血量": hp,
                    "真元": max(1000, base),
                    "攻击": atk,
                    "skills": [],
                    "monster_type": "boss" if kind == "boss" else "minion",
                }
                attr = {
                    "user_id": index, "nickname": enemy["name"], "max_hp": hp, "current_hp": hp,
                    "max_mp": max(1000, base), "current_mp": max(1000, base), "attack": atk, "exp": 2,
                    "critical_rate": 0, "critical_damage": 1.5, "crit_resist": 0, "crit_damage_reduction": 0,
                    "boss_damage_bonus": 0, "damage_reduction": 0, "armor_penetration": 0, "accuracy": 100,
                    "dodge": 0, "speed": 10, "start_skills": [], "set_bonus_effects": [],
                    "monster_type": enemy["monster_type"],
                }
                enemy["battle_data"] = {"属性": attr, "技能": {}, "增益": []}
                enemies.append(enemy)
            return enemies

    # ------------------------------------------------------------------ #
    # advance（事务外 spawn 子进程，事务内 CAS 提交并发奖）
    # ------------------------------------------------------------------ #
    def _make_plan(self, trial: dict, snapshot: dict, chapter: int, withdrawn: set[str]) -> dict:
        # 战斗按冻结快照成员与继承血量推进（离队者不改变战斗阵容，仅失去后续领奖资格）。
        stage_members = []
        for uid, player in snapshot["players"].items():
            state = dict(snapshot["member_states"][uid])
            stage_members.append({
                "user_id": uid,
                "role": snapshot["roles"].get(uid, "破阵"),
                "status": "joined",
                "state": state,
            })
        pseudo_trial = {
            "trial_id": trial["trial_id"],
            "rule_version": RULE_VERSION,
            "seed": trial["seed"],
            "stage": chapter,
            "snapshot": {"players": snapshot["players"], "enemies": snapshot["enemies"]},
        }
        plan = stage_plan(pseudo_trial, stage_members, _default_choice(chapter))
        validate_plan(plan)
        return plan

    def _advance(self, operation_id: str, trial_id, user_id) -> dict:
        if not operation_id or not str(operation_id).strip():
            reject("request_missing")
        actor = str(user_id) if user_id is not None else None
        payload = {"user_id": actor or "", "trial_id": str(trial_id or "")}
        digest = payload_digest(dict(action="advance", **payload))

        with self.repository.transaction() as uow:
            replay = self.repository.replay(uow, str(operation_id), digest)
            if replay is not None:
                replay.setdefault("action", "advance")
                replay.setdefault("text", replay.get("message", ""))
                return replay
            selected = self._resolve_trial(uow, trial_id, user_id=actor)
            trial = self.repository.trial(uow, selected)
            if trial is None:
                reject("trial_missing", selected)
            members = self.repository.members(uow, selected)
            if actor is not None:
                if str(trial["leader_id"]) != actor and not any(m["user_id"] == actor for m in members):
                    reject("not_member", actor)
            if trial["stage"] != STAGE_RUNNING:
                reject("phase_invalid", selected)
            result_doc = json.loads(trial["result_json"] or "{}")
            lease = result_doc.get("lease") or {}
            now = self.now()
            if float(lease.get("until", 0)) > now:
                reject("advancing", selected)
            snapshot = json.loads(trial["plan_json"])
            chapter = int(trial["chapter"])
            if chapter < 1 or chapter > int(trial["max_chapters"]):
                reject("phase_invalid", selected)
            plan = self._make_plan(trial, snapshot, chapter, {m["user_id"] for m in members if int(m["withdrawn"])})
            token = uuid4().hex
            result_doc["lease"] = {"token": token, "chapter": chapter, "until": now + LEASE_SECONDS}
            row = dict(trial, result_json=encode(result_doc), updated_at=now)
            self.repository.save_trial(uow, row, int(trial["version"]))

        key = (str(self.database), selected)
        with self._advancing_lock:
            if key in self._advancing:
                # 同实例并发第二路在写 lease 前一般已被拦截；双保险清理。
                self._clear_lease(selected, token)
                reject("advancing", selected)
            self._advancing.add(key)
        try:
            battle_result = self.battle()(plan)
            validate_result(plan, battle_result)
        except Exception as exc:
            self._clear_lease(selected, token)
            logger.warning("sect expedition battle deferred trial=%s chapter=%s: %s", selected, chapter, type(exc).__name__)
            return result("advance", False,
                          f"第{chapter}关战斗执行异常，远征仍在原关卡，可稍后重新发送「宗门远征 继续」。",
                          {"trial_id": selected, "stage": STAGE_RUNNING, "chapter": chapter},
                          reason="battle_failed", subject=str(type(exc).__name__))
        finally:
            with self._advancing_lock:
                self._advancing.discard(key)

        with self.repository.transaction() as uow:
            trial = self.repository.trial(uow, selected)
            if trial is None:
                reject("trial_missing", selected)
            result_doc = json.loads(trial["result_json"] or "{}")
            lease = result_doc.get("lease") or {}
            if trial["stage"] != STAGE_RUNNING or lease.get("token") != token or int(trial["chapter"]) != chapter:
                # 已被其它提交结算：返回当前状态而不重复发奖。
                replay_now = self.repository.replay(uow, str(operation_id), digest)
                if replay_now is not None:
                    return replay_now
                view = self._view(uow, selected)
                out = result("advance", True, "本关已由其他道友完成结算，未重复发奖。", view)
                out["replayed"] = True
                self.repository.receipt(uow, str(operation_id), digest, out, self.now())
                return out

            snapshot = json.loads(trial["plan_json"])
            member_states = snapshot.get("member_states", {})
            for uid, st in battle_result.get("states", {}).items():
                if uid in member_states:
                    member_states[uid]["hp"] = max(0, int(st["hp"]))
                    member_states[uid]["mp"] = max(0, int(st["mp"]))
            snapshot["member_states"] = member_states

            members = self.repository.members(uow, selected)
            rules = snapshot.get("rules", {})
            base_reward = int(rules.get("reward_stone_base", self.reward_stone_base))
            failure_base = int(rules.get("failure_stone_base", self.reward_stone_base // 5))
            granted: dict[str, dict] = {}
            now = self.now()

            chapters_log = result_doc.setdefault("chapters", {})
            won = int(battle_result["winner"]) == 0

            if won:
                reward_kind = "chapter"
                stone_each = base_reward
                exp_each = base_reward
            else:
                reward_kind = "failure_consolation"
                stone_each = failure_base
                exp_each = failure_base // 2

            for m in members:
                reward = m.get("reward") if isinstance(m.get("reward"), dict) else {}
                reward.setdefault("chapters", {})
                reward.setdefault("total", {"stone": 0, "exp": 0})
                eligible = (not int(m["withdrawn"])) and (m["user_id"] in plan["players"])
                if won:
                    key_c = str(chapter)
                    if eligible and key_c not in reward["chapters"]:
                        stone_bal = self.repository.stone_change(uow, m["user_id"], stone_each)
                        self.repository.exp_change(uow, m["user_id"], exp_each)
                        reward["chapters"][key_c] = {"stone": stone_each, "exp": exp_each, "kind": reward_kind}
                        reward["total"]["stone"] = int(reward["total"].get("stone", 0)) + stone_each
                        reward["total"]["exp"] = int(reward["total"].get("exp", 0)) + exp_each
                        granted[m["user_id"]] = {"stone": stone_each, "exp": exp_each, "stone_balance": stone_bal}
                    self.repository.save_member_reward(uow, selected, m, now)
                elif eligible:
                    # 失败保底：仅对尚未拿到保底的成员发放一次；已胜关卡奖励不动。
                    key_f = "failure"
                    if key_f not in reward:
                        stone_bal = self.repository.stone_change(uow, m["user_id"], stone_each)
                        self.repository.exp_change(uow, m["user_id"], exp_each)
                        reward[key_f] = {"stone": stone_each, "exp": exp_each, "kind": reward_kind}
                        reward["total"]["stone"] = int(reward["total"].get("stone", 0)) + stone_each
                        reward["total"]["exp"] = int(reward["total"].get("exp", 0)) + exp_each
                        granted[m["user_id"]] = {"stone": stone_each, "exp": exp_each, "stone_balance": stone_bal}
                    self.repository.save_member_reward(uow, selected, m, now)

            report_lines = [str(line) for line in battle_result.get("report", [])]
            header = (f"【{CHAPTER_NAMES.get(chapter, f'第{chapter}关')}】"
                      f"{'胜利' if won else '落败'}（{int(battle_result.get('rounds') or 0)}回合，用时 {int(battle_result.get('rounds') or 0)} 回合）")
            self.repository.append_report(uow, selected, chapter, "battle", [header, *report_lines], {
                "winner": int(battle_result["winner"]), "rounds": battle_result.get("rounds", 0),
                "plan_hash": battle_result.get("plan_hash", ""), "rewards": granted,
            }, now)

            chapters_log[str(chapter)] = {
                "winner": int(battle_result["winner"]),
                "rounds": int(battle_result.get("rounds") or 0),
                "plan_hash": str(battle_result.get("plan_hash", "")),
                "decision": plan.get("decision", ""),
                "rewards": granted,
            }
            result_doc.pop("lease", None)
            result_doc["member_states"] = snapshot["member_states"]

            row = dict(trial)
            row["plan_json"] = encode(snapshot)
            if won:
                if chapter >= int(trial["max_chapters"]):
                    row["stage"] = STAGE_SETTLED
                    row["chapter"] = chapter
                else:
                    row["stage"] = STAGE_RUNNING
                    row["chapter"] = chapter + 1
            else:
                row["stage"] = STAGE_FAILED
                row["chapter"] = chapter
            row["result_json"] = encode(result_doc)
            row["updated_at"] = now
            self.repository.save_trial(uow, row, int(trial["version"]))

            view = self._view(uow, selected)
            if won and row["stage"] == STAGE_SETTLED:
                msg = f"{CHAPTER_NAMES.get(chapter, '本关')}通关！宗门远征三关尽破，总计发放奖励 {len(granted)} 人，可发送「宗门远征 战报」查看详情。"
            elif won:
                msg = (f"{CHAPTER_NAMES.get(chapter, '本关')}获胜！已为未退出成员发放本关灵石与修为奖励，"
                       f"当前进度 {view['chapter']}/{view['max_chapters']}。发送「宗门远征 继续」挑战下一关。")
            else:
                msg = f"{CHAPTER_NAMES.get(chapter, '本关')}落败，远征结束；已获得的关卡奖励保留，并为未退出成员发放保底参与奖。"
            out = result("advance", True, msg, view)
            out["chapter_won"] = won
            out["granted_rewards"] = granted
            self.repository.receipt(uow, str(operation_id), digest, out, now)
            return out

    def _clear_lease(self, trial_id: str, token: str) -> None:
        try:
            with self.repository.transaction() as uow:
                trial = self.repository.trial(uow, trial_id)
                if trial is None:
                    return
                doc = json.loads(trial["result_json"] or "{}")
                lease = doc.get("lease") or {}
                if lease.get("token") == token:
                    doc.pop("lease", None)
                    row = dict(trial, result_json=encode(doc), updated_at=self.now())
                    self.repository.save_trial(uow, row, int(trial["version"]))
        except Exception:
            logger.exception("sect expedition clear lease failed: trial=%s", trial_id)

    # ------------------------------------------------------------------ #
    # status / report / render_text
    # ------------------------------------------------------------------ #
    def _view(self, uow, trial_id: str) -> dict:
        trial = self.repository.trial(uow, trial_id)
        if trial is None:
            reject("trial_missing", trial_id)
        members = self.repository.members(uow, trial_id)
        result_doc = json.loads(trial["result_json"] or "{}")
        snapshot = {}
        try:
            raw_plan = json.loads(trial["plan_json"] or "{}")
            if "players" in raw_plan:
                snapshot = {"member_count": len(raw_plan.get("players", {})),
                            "levels": raw_plan.get("levels", {})}
        except ValueError:
            pass
        member_views = []
        for m in members:
            reward = m.get("reward") if isinstance(m.get("reward"), dict) else {}
            member_views.append({
                "user_id": m["user_id"],
                "ready": bool(m["ready"]),
                "withdrawn": bool(m["withdrawn"]),
                "is_leader": m["user_id"] == trial["leader_id"],
                "reward": reward,
            })
        chapter_results = result_doc.get("chapters", {})
        last_chapter = max((int(k) for k in chapter_results), default=0)
        last_summary = chapter_results.get(str(last_chapter)) if last_chapter else None
        report_count_row = uow.query_one(
            "SELECT COUNT(*) AS count FROM sect_expedition_reports WHERE trial_id=?", (trial_id,)
        )
        return {
            "trial_id": trial["trial_id"],
            "sect_id": int(trial["sect_id"]),
            "sect_name": self.repository.sect_name(uow, int(trial["sect_id"])),
            "leader_id": trial["leader_id"],
            "stage": trial["stage"],
            "stage_label": STAGE_LABELS.get(trial["stage"], trial["stage"]),
            "chapter": int(trial["chapter"]),
            "max_chapters": int(trial["max_chapters"]),
            "version": int(trial["version"]),
            "scene": trial["scene"],
            "created_at": float(trial["created_at"]),
            "updated_at": float(trial["updated_at"]),
            "deadline": float(trial["deadline"]),
            "entry_stone": int(
                ((json.loads(trial["plan_json"] or "{}").get("rules") or {}).get("entry_stone", self.entry_stone))
            ),
            "rules": self._rules_snapshot(),
            "snapshot": snapshot,
            "members": member_views,
            "chapters": chapter_results,
            "chapter_results": chapter_results,
            "last_chapter_summary": last_summary,
            "report_count": int(report_count_row["count"]) if report_count_row else 0,
            "computing": bool((result_doc.get("lease") or {}).get("until", 0) > self.now()),
        }

    def _status_text(self, view: dict) -> str:
        lines = [
            f"【宗门远征】{view['stage_label']}（{view['trial_id'][:8]}）",
            f"关卡：{view['chapter']}/{view['max_chapters']}"
            f"（{CHAPTER_NAMES.get(view['chapter'], '远征')}）｜入場费 {view['entry_stone']} 灵石",
            f"成员（{len(view['members'])}人）：",
        ]
        for m in view["members"]:
            tags = []
            if m["is_leader"]:
                tags.append("队长")
            if m["withdrawn"]:
                tags.append("已退出后续奖励")
            total = (m["reward"] or {}).get("total", {})
            if total.get("stone"):
                tags.append(f"已领灵石{total['stone']}")
            suffix = f"（{'、'.join(tags)}）" if tags else ""
            lines.append(f"- {m['user_id']}{suffix}")
        last = view.get("last_chapter_summary")
        if last:
            lines.append(f"最近关卡结果：第{max((int(k) for k in view['chapters']), default=0)}关 "
                         f"{'胜利' if last['winner'] == 0 else '失败'}，已保存战报 {view['report_count']} 行。")
        return "\n".join(lines)

    def _status(self, user_id, trial_id) -> dict:
        with self.repository.transaction(read_only=True) as uow:
            selected = trial_id
            if not selected:
                selected = self.repository.current_for_user(uow, str(user_id)) if user_id is not None else None
                if not selected and user_id is not None:
                    profile = self.repository.profile_safe(uow, str(user_id))
                    if profile and int(profile.get("sect_id") or 0) > 0:
                        active = self.repository.active_sect_trial(uow, int(profile["sect_id"]))
                        if active is not None:
                            selected = active["trial_id"]
            if not selected:
                return result("status", False, "你当前没有参与任何宗门远征。", {}, reason="trial_missing", subject=str(user_id or ""))
            view = self._view(uow, selected)
        out = result("status", True, self._status_text(view), view)
        return out

    def _report(self, trial_id, page, user_id, page_size) -> dict:
        page_no = page_number(page)
        size = max(1, min(int(page_size), 50))
        with self.repository.transaction(read_only=True) as uow:
            selected = str(trial_id) if trial_id else (self.repository.current_for_user(uow, str(user_id)) if user_id is not None else None)
            if not selected:
                reject("trial_missing", str(user_id or ""))
            trial = self.repository.trial(uow, selected)
            if trial is None:
                reject("trial_missing", selected)
            total_row = uow.query_one(
                "SELECT COUNT(*) AS count FROM sect_expedition_reports WHERE trial_id=?", (selected,)
            )
            total = int(total_row["count"]) if total_row else 0
            if total == 0:
                reject("report_missing", selected)
            rows = uow.query_all(
                "SELECT chapter, row_index, content, result_json, created_at FROM sect_expedition_reports "
                "WHERE trial_id=? ORDER BY chapter, row_index LIMIT ? OFFSET ?",
                (selected, size, (page_no - 1) * size),
            )
            items = [{
                "chapter": int(r["chapter"]),
                "row_index": int(r["row_index"]),
                "content": r["content"],
                "created_at": float(r["created_at"]),
            } for r in rows]
        pages = max(1, (total + size - 1) // size)
        text = "\n".join(f"[第{i['chapter']}关] {i['content']}" for i in items)
        data = {
            "trial_id": selected, "page": page_no, "page_size": size, "pages": pages,
            "total": total, "items": items, "reports": items,
        }
        return result("report", True, f"【宗门远征战报】第 {page_no}/{pages} 页（共 {total} 行）\n{text}" if items
                      else f"第 {page_no} 页暂无战报记录（共 {pages} 页）。", data)

    @staticmethod
    def render_text(value: dict | None) -> str:
        if not isinstance(value, dict):
            return str(value or "")
        text = value.get("text") or value.get("message")
        return str(text) if text else encode(value.get("data", {}))

    def help(self) -> dict:
        out = result("help", True, f"{HELP_TEXT}\n当前配置：入场费 {self.entry_stone} 灵石/人，每关胜利灵石 {self.reward_stone_base}/人。", {})
        out["ok"] = True
        return out


# ---------------------------------------------------------------------- #
# 主代理适配器统一入口（模块级函数，内部懒加载默认 service）
# ---------------------------------------------------------------------- #
_DEFAULT_SERVICE: SectExpeditionService | None = None
_DEFAULT_SERVICE_LOCK = Lock()
_XIU_CONFIG: Any = None


def _xiu_config():
    global _XIU_CONFIG
    if _XIU_CONFIG is None:
        from ...infrastructure.config.main import XiuConfig

        _XIU_CONFIG = XiuConfig()
    return _XIU_CONFIG


def _expedition_enabled() -> bool:
    try:
        return bool(getattr(_xiu_config(), "sect_expedition_enabled", True))
    except Exception:
        return True


def default_service() -> SectExpeditionService:
    global _DEFAULT_SERVICE
    if _DEFAULT_SERVICE is None:
        with _DEFAULT_SERVICE_LOCK:
            if _DEFAULT_SERVICE is None:
                paths = get_paths()
                _DEFAULT_SERVICE = SectExpeditionService(
                    paths.game_db,
                    clock=None,
                    enabled=_expedition_enabled,
                    entry_stone=int(getattr(_xiu_config(), "sect_expedition_entry_stone", 0) or 0),
                    reward_stone_base=int(getattr(_xiu_config(), "sect_expedition_reward_stone_base", 5000) or 5000),
                )
    return _DEFAULT_SERVICE


def execute_sect_expedition(user_id: str, raw_args: str, operation_id: str, scene: str = "") -> dict:
    parsed = parse_expedition_command(raw_args)
    action = parsed["action"]
    args = parsed.get("args", {})
    svc = default_service()
    if action == "help":
        out = svc.help()
    elif action == "invalid":
        out = result("unknown", False, f"未识别的宗门远征子命令：{args.get('text', '')}。\n{HELP_TEXT}",
                     {}, reason="arguments_invalid", subject=str(args.get("text", "")))
    elif action == "start":
        out = svc.start(str(user_id), str(operation_id), scene=scene or "")
        if args.get("scene_note") and out.get("ok"):
            note = f"\n远征说明：{args['scene_note']}"
            out["message"] += note
            out["text"] = out["message"]
    elif action == "join":
        out = svc.join(str(user_id), str(operation_id), trial_id=args.get("trial_id"), scene=scene or "")
    elif action == "leave":
        out = svc.leave(str(user_id), str(operation_id))
    elif action == "launch":
        out = svc.launch(str(user_id), str(operation_id))
    elif action == "advance":
        out = svc.advance(str(operation_id), user_id=str(user_id))
    elif action == "status":
        out = svc.status(user_id=str(user_id), trial_id=args.get("trial_id"))
    elif action == "report":
        out = svc.report(trial_id=None, page=args.get("page", 1), user_id=str(user_id))
    else:
        out = result(action or "unknown", False, HELP_TEXT, {}, reason="arguments_invalid")
    text = svc.render_text(out) if out.get("ok") else str(out.get("message") or out.get("text") or "")
    return {
        "ok": bool(out.get("ok")),
        "reason": str(out.get("reason") or ""),
        "subject": str(out.get("subject") or ""),
        "message": str(out.get("message") or text),
        "text": text or str(out.get("message") or "宗门远征操作已处理。"),
        "data": out.get("data", {}),
        "action": out.get("action", action),
    }


__all__ = [
    "HELP_TEXT", "SectExpeditionService", "default_service", "execute_sect_expedition",
    "parse_expedition_command",
]
