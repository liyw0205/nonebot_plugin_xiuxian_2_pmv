import json
import fcntl
import logging
import sqlite3
import time
from datetime import datetime, timedelta, timezone
from threading import Lock
from uuid import uuid4
from pathlib import Path

from ...core.errors import DomainError
from ..daily.configuration import exact_integer
from ..daily.domain import encode
from .cooperative_domain import DEFAULT_CLEAR_STONE, DEFAULT_ENTRY_STONE, RULE_VERSION, ROLES, STAGES, TERMINAL, decision, eligible, reject, stage_plan, validate_plan, validate_result, window
from .cooperative_repository import CooperativeRepository


logger = logging.getLogger(__name__)
_execution_lock = Lock()


class CooperativeTrialApplication:
    def __init__(self, database, source, battle, *, clock=None, enabled=lambda: False, settings=lambda: {}):
        self.repository = CooperativeRepository(database)
        self.source, self.battle, self.clock = source, battle, clock
        self.enabled, self.settings = enabled, settings

    def now(self):
        return self.clock.now().timestamp() if self.clock else time.time()

    def rules(self):
        values = self.settings()
        return {"entry": exact_integer(values.get("cooperative_entry_stone", DEFAULT_ENTRY_STONE)),
                "reward": exact_integer(values.get("cooperative_clear_stone", DEFAULT_CLEAR_STONE)),
                "prepare_seconds": window(values.get("cooperative_prepare_seconds", 600)),
                "vote_seconds": window(values.get("cooperative_vote_seconds", 300))}

    @staticmethod
    def team_key(team):
        return {key: team[key] for key in ("user_id", "leader", "members", "max_members", "version")}

    def check_team(self, team, uid):
        if not team:
            reject("team_missing", uid)
        if team["leader"] != uid:
            reject("not_leader", uid)
        if not 2 <= len(team["members"]) <= min(4, team["max_members"]) or len(set(team["members"])) != len(team["members"]) or uid not in team["members"]:
            reject("member_count")

    @staticmethod
    def authorize(actor, scene, trial, members):
        member = next((m for m in members if m["user_id"] == actor.user_id), None)
        if member is None:
            reject("not_member", actor.user_id)
        if trial["namespace"] != actor.namespace or scene not in (trial["scene"], "private"):
            reject("scene_mismatch")
        return member

    def status(self, actor, scene, trial_id=None):
        with self.repository.transaction(read_only=True) as uow:
            trial_id = trial_id or self.repository.current(uow, actor.user_id)
            if not trial_id:
                return {"status": "entry", "enabled": self.enabled(), "rules": self.rules(), "now": self.now()}
            view = self.repository.view(uow, trial_id)
            self.authorize(actor, scene, view, view["members"])
            view["now"] = self.now()
            day = datetime.fromtimestamp(view["now"], timezone(timedelta(hours=8))).date().isoformat()
            view["daily_entries"] = {m["user_id"]: bool(uow.query_one("SELECT trial_id FROM cooperative_daily_entries WHERE user_id=? AND day_key=?", (m["user_id"], day))) for m in view["members"]}
            return view

    def mutate(self, actor, scene, operation, action, *, trial_id=None, version=None, value="", stage=None):
        if not operation:
            reject("request_missing")
        payload = {"namespace": actor.namespace, "user_id": actor.user_id, "scene": scene, "action": action,
                   "trial_id": trial_id, "version": version, "value": value, "stage": stage}
        repo = self.repository
        try:
            with repo.transaction() as uow:
                replay = repo.replay(uow, operation, payload)
                if replay:
                    return replay
                if action == "prepare":
                    if not self.enabled():
                        reject("disabled")
                    result = self._prepare(uow, actor, scene)
                else:
                    selected = trial_id or repo.current(uow, actor.user_id)
                    if not selected:
                        reject("trial_missing")
                    trial = repo.trial(uow, selected)
                    members = repo.members(uow, selected)
                    member = self.authorize(actor, scene, trial, members)
                    if version is not None and version != trial["version"]:
                        reject("version_changed")
                    if stage is not None and stage != trial["stage"]:
                        reject("version_changed")
                    if action in ("role", "ready", "unready", "enter"):
                        self._preparation(uow, trial, members, member, actor, action, value, operation)
                    elif action == "vote":
                        if trial["status"] != "voting":
                            reject("phase_invalid")
                        if self.now() >= trial["deadline"]:
                            reject("vote_expired")
                        if member not in eligible(members):
                            reject("inactive_member", actor.user_id)
                        if value not in STAGES[trial["stage"]][1]:
                            reject("vote_invalid")
                        repo.checked(uow, "INSERT INTO cooperative_votes VALUES(?,?,?,?,?) ON CONFLICT(trial_id,stage,user_id) DO UPDATE SET choice=excluded.choice,updated_at=excluded.updated_at",
                                     (selected, trial["stage"], actor.user_id, value, self.now()))
                        if uow.query_one("SELECT choice FROM cooperative_votes WHERE trial_id=? AND stage=? AND user_id=?", (selected, trial["stage"], actor.user_id))["choice"] != value:
                            reject("cooperative_projection_mismatch")
                        self._decide(uow, trial, members)
                    elif action == "withdraw":
                        self._withdraw(trial, members, member)
                    else:
                        reject("arguments_invalid")
                    repo.save(uow, trial, members)
                    result = {"status": trial["status"], "trial_id": selected, "version": trial["version"], "action": action}
                return repo.receipt(uow, operation, payload, dict(result, operation_id=operation, replayed=False))
        except sqlite3.IntegrityError as exc:
            if "cooperative_members.user_id" in str(exc) or "cooperative_trials.team_id" in str(exc):
                reject("active_trial")
            raise

    def _prepare(self, uow, actor, scene):
        repo = self.repository
        if scene == "private":
            reject("scene_mismatch")
        with self.source.lock():
            team = self.source.team(actor.user_id)
            self.check_team(team, actor.user_id)
            if str(team.get("group_id", "")) and scene != f"group:{team['group_id']}":
                reject("scene_mismatch")
            profiles = self.source.profiles(uow, team)
            rules = self.rules()
            trial_id = uuid4().hex
            snapshot = {"team": self.team_key(team), "rules": rules}
            repo.checked(uow, "INSERT INTO cooperative_trials(trial_id,team_id,namespace,scene,host_user_id,version,rule_version,status,stage,seed,snapshot_json,deadline,created_at) VALUES(?,?,?,?,?,0,?,'preparing',0,?,?,?,?)",
                         (trial_id, str(team["user_id"]), actor.namespace, scene, actor.user_id, RULE_VERSION, uuid4().hex, encode(snapshot), self.now() + rules["prepare_seconds"], self.now()))
            for order, uid in enumerate(team["members"]):
                repo.checked(uow, "INSERT INTO cooperative_members(trial_id,user_id,display_name,level,role,ready,status,joined_order,active,temporary_state_json) VALUES(?,?,?,?,'',0,'joined',?,1,'{}')",
                             (trial_id, uid, str(profiles[uid].get("user_name") or uid), str(profiles[uid].get("level", "")), order))
            if len(repo.members(uow, trial_id)) != len(team["members"]) or repo.trial(uow, trial_id)["snapshot"] != snapshot:
                reject("cooperative_projection_mismatch", trial_id)
        return {"status": "preparing", "trial_id": trial_id, "version": 0, "action": "prepare"}

    def _preparation(self, uow, trial, members, member, actor, action, value, operation):
        if trial["status"] not in ("preparing", "ready"):
            reject("phase_invalid")
        if self.now() >= trial["deadline"]:
            reject("prepare_expired")
        if member["status"] == "withdrawn":
            reject("inactive_member", actor.user_id)
        with self.source.lock():
            team = self.source.team(trial["snapshot"]["team"]["leader"])
            if not team or self.team_key(team) != trial["snapshot"]["team"] or any(m["status"] == "withdrawn" for m in members):
                reject("team_changed")
            if action == "role":
                if value not in ROLES:
                    reject("role_invalid")
                if member["ready"]:
                    reject("already_ready", actor.user_id)
                member["role"] = value
            elif action in ("ready", "unready"):
                if action == "ready" and not member["role"]:
                    reject("role_required", actor.user_id)
                member["ready"] = int(action == "ready")
            elif action == "enter":
                if not self.enabled():
                    reject("disabled")
                self.check_team(team, actor.user_id)
                if not all(m["ready"] for m in members):
                    reject("not_ready", next(m["user_id"] for m in members if not m["ready"]))
                if not any(m["role"] == "破阵" for m in members):
                    reject("breaker_required")
                snapshot = self.source.freeze(uow, team, trial["seed"])
                day = datetime.fromtimestamp(self.now(), timezone(timedelta(hours=8))).date().isoformat()
                for m in members:
                    uid = m["user_id"]
                    if uow.query_one("SELECT trial_id FROM cooperative_daily_entries WHERE user_id=? AND day_key=?", (uid, day)):
                        reject("daily_used", uid)
                    repo = self.repository
                    repo.stones(uow, uid, -trial["snapshot"]["rules"]["entry"])
                    repo.checked(uow, "INSERT INTO cooperative_daily_entries VALUES(?,?,?,?,?,'entered')",
                                 (uid, day, trial["trial_id"], operation, str(trial["snapshot"]["rules"]["entry"])))
                    if uow.query_one("SELECT trial_id FROM cooperative_daily_entries WHERE user_id=? AND day_key=?", (uid, day))["trial_id"] != trial["trial_id"]:
                        reject("cooperative_projection_mismatch", uid)
                    attributes = snapshot["players"][uid]["属性"]
                    m["state"] = {"hp": attributes["max_hp"], "mp": attributes["max_mp"], "max_hp": attributes["max_hp"], "max_mp": attributes["max_mp"]}
                    m["display_name"] = str(attributes["nickname"])
                    m["level"] = snapshot.get("levels", {}).get(uid, m["level"])
                    repo.checked(uow, "UPDATE cooperative_members SET display_name=?,level=? WHERE trial_id=? AND user_id=?", (m["display_name"], m["level"], trial["trial_id"], uid))
                trial["snapshot"].update(snapshot)
                trial.update(status="voting", stage=1, deadline=self.now() + trial["snapshot"]["rules"]["vote_seconds"])
                return
        trial["status"] = "ready" if all(m["ready"] for m in members) else "preparing"

    def _decide(self, uow, trial, members):
        voters = eligible(members)
        if not voters:
            trial["status"] = "aborted"
            return
        votes = {row["user_id"]: row["choice"] for row in uow.query_all("SELECT user_id,choice FROM cooperative_votes WHERE trial_id=? AND stage=?", (trial["trial_id"], trial["stage"]))}
        if self.now() < trial["deadline"] and not all(m["user_id"] in votes for m in voters):
            return
        choice = decision(trial["stage"], members, votes, trial["host_user_id"])
        plan = stage_plan(trial, members, choice)
        self.repository.checked(uow, "INSERT INTO cooperative_stage_results(trial_id,stage,plan_hash,decision,plan_json) VALUES(?,?,?,?,?)",
                                (trial["trial_id"], trial["stage"], plan["plan_hash"], choice, encode(plan)))
        saved = uow.query_one("SELECT plan_json FROM cooperative_stage_results WHERE trial_id=? AND stage=?", (trial["trial_id"], trial["stage"]))
        if saved is None or saved["plan_json"] != encode(plan):
            reject("cooperative_projection_mismatch", trial["trial_id"])
        trial.update(status="battling", deadline=self.now(), lease_token="", lease_until=0)

    @staticmethod
    def _host(trial, members):
        living = eligible(members)
        if not any(m["user_id"] == trial["host_user_id"] for m in living):
            trial["host_user_id"] = living[0]["user_id"] if living else ""

    def _withdraw(self, trial, members, member):
        if trial["status"] == "settling":
            reject("settling_fixed")
        if trial["status"] in TERMINAL or member["status"] == "withdrawn":
            reject("phase_invalid")
        if trial["status"] == "battling":
            member["pending_withdrawal"] = 1
            return
        member.update(status="withdrawn", ready=0, pending_withdrawal=0)
        if trial["stage"] == 0:
            if member["user_id"] == trial["snapshot"]["team"]["leader"]:
                trial["status"] = "aborted"
            else:
                trial["status"] = "preparing"
        else:
            self._host(trial, members)
            if not any(m["status"] != "withdrawn" for m in members):
                trial["status"] = "aborted"

    def report(self, actor, scene, trial_id=None, stage=None):
        view = self.status(actor, scene, trial_id)
        if view["status"] == "entry":
            reject("report_missing")
        if stage is not None and stage not in STAGES:
            reject("arguments_invalid")
        with self.repository.transaction(read_only=True) as uow:
            if stage is None:
                row = uow.query_one("SELECT stage,decision,result_json FROM cooperative_stage_results WHERE trial_id=? AND result_json IS NOT NULL ORDER BY stage DESC LIMIT 1", (view["trial_id"],))
            else:
                row = uow.query_one("SELECT stage,decision,result_json FROM cooperative_stage_results WHERE trial_id=? AND stage=? AND result_json IS NOT NULL", (view["trial_id"], stage))
            if not row:
                reject("report_missing")
            return dict(row, result=json.loads(row["result_json"]), trial_id=view["trial_id"])

    def advance(self, trial_id):
        if not _execution_lock.acquire(blocking=False):
            return False
        try:
            with Path(str(self.repository.database) + ".cooperative.lock").open("a+") as handle:
                try:
                    fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    return False
                return self._advance(trial_id)
        finally:
            _execution_lock.release()

    def _advance(self, trial_id):
        repo = self.repository
        with repo.transaction(timeout=0.25) as uow:
            trial, members = repo.trial(uow, trial_id), repo.members(uow, trial_id)
            if trial["status"] in TERMINAL:
                return False
            if trial["status"] in ("preparing", "ready"):
                if self.now() >= trial["deadline"]:
                    trial["status"] = "aborted"
                    repo.save(uow, trial, members)
                return True
            if trial["status"] == "voting":
                self._decide(uow, trial, members)
                repo.save(uow, trial, members)
            if trial["status"] == "settling":
                self._settle(uow, trial, members)
                return True
            if trial["status"] != "battling" or trial["lease_until"] > self.now():
                return False
            token = uuid4().hex
            # Longer than the killable battle worker's six-second budget.
            trial.update(lease_token=token, lease_until=self.now() + 30)
            repo.save(uow, trial, members)
            row = uow.query_one("SELECT plan_json FROM cooperative_stage_results WHERE trial_id=? AND stage=?", (trial_id, trial["stage"]))
            plan = json.loads(row["plan_json"])
        try:
            validate_plan(plan)
            result = self.battle(plan)
            validate_result(plan, result)
            with repo.transaction(timeout=0.25) as uow:
                trial, members = repo.trial(uow, trial_id), repo.members(uow, trial_id)
                if trial["status"] != "battling" or trial["lease_token"] != token or trial["lease_until"] <= self.now():
                    return False
                repo.checked(uow, "UPDATE cooperative_stage_results SET result_json=?,committed_at=? WHERE trial_id=? AND stage=? AND plan_hash=? AND result_json IS NULL",
                             (encode(result), self.now(), trial_id, plan["stage"], plan["plan_hash"]))
                if uow.query_one("SELECT result_json FROM cooperative_stage_results WHERE trial_id=? AND stage=?", (trial_id, plan["stage"]))["result_json"] != encode(result):
                    reject("cooperative_projection_mismatch", trial_id)
                for m in members:
                    if m["user_id"] in result["states"]:
                        m["state"].update(result["states"][m["user_id"]])
                    if m["pending_withdrawal"]:
                        m.update(status="withdrawn", ready=0, pending_withdrawal=0)
                living = eligible(members)
                healing = min(2, sum(m["role"] == "辅灵" for m in living)) * 500 if result["winner"] == 0 else 0
                for m in living:
                    state = m["state"]
                    state["hp"] = min(state["max_hp"], state["hp"] + state["max_hp"] * healing // 10000)
                self._host(trial, members)
                trial.update(lease_token="", lease_until=0, last_error="")
                if not any(m["status"] != "withdrawn" for m in members):
                    trial["status"] = "aborted"
                elif result["winner"] != 0 or not living:
                    trial["status"] = "failed"
                elif trial["stage"] == 3:
                    rewards = {m["user_id"]: trial["snapshot"]["rules"]["reward"] for m in members if m["status"] != "withdrawn"}
                    repo.checked(uow, "INSERT INTO cooperative_settlements(trial_id,reward_plan_json,status) VALUES(?,?,'prepared')", (trial_id, encode(rewards)))
                    if uow.query_one("SELECT reward_plan_json FROM cooperative_settlements WHERE trial_id=?", (trial_id,))["reward_plan_json"] != encode(rewards):
                        reject("cooperative_projection_mismatch", trial_id)
                    trial.update(status="settling", deadline=self.now())
                else:
                    trial.update(status="voting", stage=trial["stage"] + 1, deadline=self.now() + trial["snapshot"]["rules"]["vote_seconds"])
                repo.save(uow, trial, members)
            return True
        except Exception as exc:
            logger.exception("Cooperative stage retained for recovery: trial=%s stage=%s", trial_id, plan["stage"])
            with repo.transaction(timeout=0.25) as uow:
                trial, members = repo.trial(uow, trial_id), repo.members(uow, trial_id)
                if trial["status"] == "battling" and trial["lease_token"] == token:
                    trial.update(lease_token="", lease_until=0, deadline=self.now() + 60,
                                 last_error=encode({"reason": exc.code if isinstance(exc, DomainError) else type(exc).__name__, "reference": uuid4().hex[:12]}))
                    repo.save(uow, trial, members)
            raise

    def _settle(self, uow, trial, members):
        row = uow.query_one("SELECT * FROM cooperative_settlements WHERE trial_id=?", (trial["trial_id"],))
        rewards = json.loads(row["reward_plan_json"])
        balances = {uid: self.repository.stones(uow, uid, reward) for uid, reward in rewards.items()}
        result = {"rewards": rewards, "balances": balances}
        self.repository.checked(uow, "UPDATE cooperative_settlements SET status='completed',result_json=?,committed_at=? WHERE trial_id=? AND status='prepared'", (encode(result), self.now(), trial["trial_id"]))
        saved = uow.query_one("SELECT status,result_json FROM cooperative_settlements WHERE trial_id=?", (trial["trial_id"],))
        if saved != {"status": "completed", "result_json": encode(result)}:
            reject("cooperative_projection_mismatch", trial["trial_id"])
        trial["status"] = "cleared"
        self.repository.save(uow, trial, members)

    def recover(self):
        started = time.monotonic()
        with self.repository.transaction(read_only=True, timeout=0.25) as uow:
            rows = uow.query_all("SELECT trial_id FROM cooperative_trials WHERE status IN ('preparing','ready','voting','battling','settling') AND deadline<=? AND lease_until<=? ORDER BY deadline,created_at LIMIT 20", (self.now(), self.now()))
        processed = 0
        for row in rows:
            if time.monotonic() - started >= 2:
                break  # Leave eight seconds for the one killable stage worker.
            try:
                processed += int(self.advance(row["trial_id"]))
            except Exception:
                logger.exception("Cooperative recovery deferred: trial=%s", row["trial_id"])
        return {"processed": processed}
