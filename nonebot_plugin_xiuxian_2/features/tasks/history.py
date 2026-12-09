from __future__ import annotations

import json

from ...core.errors import DomainError
from ..daily.history_evidence import PROJECT_TASKS, evidence_digest, task_facts, validate_evidence


def _encode(value) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


class TaskHistoryRepository:
    @staticmethod
    def available(uow) -> bool:
        return uow.query_one(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='task_period_history'"
        ) is not None

    @staticmethod
    def load(uow, user_id: str, cycle: str, period: str):
        row = uow.query_one(
            "SELECT progress_json,claimed_json FROM task_period_history "
            "WHERE user_id=? AND cycle=? AND period=?", (user_id, cycle, period),
        )
        if row is None:
            return {}, []
        try:
            progress, claimed = json.loads(row["progress_json"]), json.loads(row["claimed_json"])
        except (ValueError, TypeError) as exc:
            raise DomainError("task_history_invalid", "stored task history is invalid",
                              {"reason": "task_history_invalid", "subject": cycle}) from exc
        if not isinstance(progress, dict) or not isinstance(claimed, list):
            raise DomainError("task_history_invalid", "stored task history has invalid types",
                              {"reason": "task_history_invalid", "subject": cycle})
        return progress, claimed

    @staticmethod
    def save(uow, user_id: str, cycle: str, period: str, progress: dict, claimed: list) -> None:
        values = (_encode(progress), _encode(claimed))
        changed = uow.execute(
            "INSERT INTO task_period_history(user_id,cycle,period,progress_json,claimed_json) "
            "VALUES(?,?,?,?,?) ON CONFLICT(user_id,cycle,period) DO UPDATE SET "
            "progress_json=excluded.progress_json,claimed_json=excluded.claimed_json,"
            "updated_at=CURRENT_TIMESTAMP", (user_id, cycle, period, *values),
        )
        saved = uow.query_one(
            "SELECT progress_json,claimed_json FROM task_period_history "
            "WHERE user_id=? AND cycle=? AND period=?", (user_id, cycle, period),
        )
        if changed.rowcount != 1 or saved is None or (saved["progress_json"], saved["claimed_json"]) != values:
            raise DomainError("task_history_write_rejected", "task history was not saved",
                              {"reason": "task_history_write_rejected", "subject": cycle})


class TaskEntitlements:
    @staticmethod
    def available(uow) -> bool:
        return uow.query_one(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='daily_task_entitlements'"
        ) is not None

    @staticmethod
    def get(uow, user_id: str, period: str, task_key: str):
        return uow.query_one(
            "SELECT mode,status,operation_id FROM daily_task_entitlements "
            "WHERE user_id=? AND period=? AND task_key=?", (user_id, period, task_key),
        )

    @staticmethod
    def reserve(uow, user_id: str, period: str, task_key: str, operation_id: str) -> None:
        changed = uow.execute(
            "INSERT INTO daily_task_entitlements(user_id,period,task_key,mode,status,operation_id) "
            "VALUES(?,?,?,'normal','reserved',?)", (user_id, period, task_key, operation_id),
        )
        saved = TaskEntitlements.get(uow, user_id, period, task_key)
        if changed.rowcount != 1 or saved is None or (
            saved["mode"], saved["status"], saved["operation_id"]
        ) != ("normal", "reserved", operation_id):
            raise DomainError("task_claim_reservation_write_rejected", "daily entitlement was not reserved",
                              {"reason": "task_claim_reservation_write_rejected", "subject": task_key})

    @staticmethod
    def finalize(uow, user_id: str, period: str, task_key: str, operation_id: str, result) -> None:
        existing = TaskEntitlements.get(uow, user_id, period, task_key)
        if existing is None:
            # A reservation created by the previous release may be resumed after migration.
            TaskEntitlements.reserve(uow, user_id, period, task_key, operation_id)
        changed = uow.execute(
            "UPDATE daily_task_entitlements SET status='applied',result_json=? "
            "WHERE user_id=? AND period=? AND task_key=? AND mode='normal' AND operation_id=?",
            (_encode(result), user_id, period, task_key, operation_id),
        )
        saved = uow.query_one(
            "SELECT mode,status,operation_id,result_json FROM daily_task_entitlements "
            "WHERE user_id=? AND period=? AND task_key=?", (user_id, period, task_key),
        )
        if changed.rowcount != 1 or saved is None or (
            saved["mode"], saved["status"], saved["operation_id"], saved["result_json"]
        ) != ("normal", "applied", operation_id, _encode(result)):
            raise DomainError("task_claim_reservation_write_rejected", "daily entitlement was not finalized",
                              {"reason": "task_claim_reservation_write_rejected", "subject": task_key})

    @staticmethod
    def release(uow, operation_id: str) -> None:
        uow.execute(
            "DELETE FROM daily_task_entitlements WHERE operation_id=? AND mode='normal' AND status='reserved'",
            (operation_id,),
        )
        if uow.query_one(
            "SELECT 1 FROM daily_task_entitlements WHERE operation_id=? AND mode='normal' AND status='reserved'",
            (operation_id,),
        ) is not None:
            raise DomainError("task_claim_reservation_write_rejected", "daily entitlement was not released",
                              {"reason": "task_claim_reservation_write_rejected", "subject": "reservation"})


class DailyTaskHistoryRepository:
    @staticmethod
    def _reject(reason, subject="source_evidence"):
        raise DomainError(reason, "daily history projection rejected", {"reason": reason, "subject": subject})

    @staticmethod
    def available(uow):
        return uow.query_one("SELECT 1 FROM sqlite_master WHERE type='table' AND name='daily_task_history'") is not None

    @staticmethod
    def load(uow, user_id, period):
        return uow.query_all("SELECT * FROM daily_task_history WHERE user_id=? AND period=? ORDER BY task_key",
                             (user_id, period))

    @staticmethod
    def _facts(uow, user_id, period, task_key, target):
        row = uow.query_one("SELECT progress_json,claimed_json FROM task_period_history "
                            "WHERE user_id=? AND cycle='daily' AND period=?", (user_id, period))
        if row is not None:
            return task_facts(row["progress_json"], row["claimed_json"], task_key, target)
        row = uow.query_one("SELECT daily_progress,daily_claimed FROM xiuxian_tasks "
                            "WHERE user_id=? AND daily_period=?", (user_id, period))
        if row is None:
            return None, None
        return task_facts(row["daily_progress"], row["daily_claimed"], task_key, target)

    @staticmethod
    def _maximum(*facts):
        known = [value for value in facts if value is not None]
        return max(known) if known else None

    def project(self, uow, evidence, *, user_id):
        value = validate_evidence(evidence)
        if value["user_id"] != str(user_id):
            self._reject("source_evidence_actor_mismatch", "actor")
        if not self.available(uow):
            self._reject("daily_history_unavailable")
        identity = (value["source_key"], value["source_operation_id"], value["user_id"])
        digest = evidence_digest(value)
        previous = uow.query_one("SELECT payload_digest FROM daily_history_projection_receipts "
                                 "WHERE source_key=? AND source_operation_id=? AND user_id=?", identity)
        if previous is not None:
            if previous["payload_digest"] != digest:
                self._reject("source_evidence_conflict")
            return False
        for project in value["projects"]:
            self._save_project(uow, value, project)
        expected = (value["period"], 1, digest, _encode(list(PROJECT_TASKS)), value["occurred_at"])
        changed = uow.execute("INSERT INTO daily_history_projection_receipts "
                              "(source_key,source_operation_id,user_id,period,schema_version,payload_digest,project_keys,applied_at) "
                              "VALUES(?,?,?,?,?,?,?,?)", (*identity, *expected))
        saved = uow.query_one("SELECT period,schema_version,payload_digest,project_keys,applied_at "
                              "FROM daily_history_projection_receipts WHERE source_key=? AND source_operation_id=? AND user_id=?",
                              identity)
        if changed.rowcount != 1 or saved is None or tuple(saved.values()) != expected:
            self._reject("daily_history_receipt_write_rejected")
        return True

    def _save_project(self, uow, evidence, project):
        identity = (evidence["user_id"], evidence["period"], project["task_key"])
        old = uow.query_one("SELECT * FROM daily_task_history WHERE user_id=? AND period=? AND task_key=?", identity)
        target = old["target"] if old else project["target"]
        fact_progress, fact_claimed = self._facts(uow, *identity, target)
        progress = self._maximum(old["progress"] if old else None,
                                 min(project["progress"], target) if project["progress"] is not None else None,
                                 fact_progress)
        claimed = self._maximum(old["claimed"] if old else None, project["claimed"], fact_claimed)
        current = dict(old) if old else {
            "rule_version": project["rule_version"], "snapshot_revision": 1,
            "eligibility": project["eligibility"], "eligibility_checked_at": project["checked_at"],
            "eligibility_reason": project["reason"], "eligibility_subject": project["subject"],
            "target": target, "normal_reward_json": _encode(project["normal_reward"]),
            "recovery_rule_json": _encode(project["recovery_rule"]), "last_event_at": evidence["occurred_at"],
        }
        ranks = {"unknown": 0, "false": 1, "true": 2}
        if (old and ranks[project["eligibility"]] > ranks[old["eligibility"]]):
            current.update(eligibility=project["eligibility"], eligibility_checked_at=project["checked_at"],
                           eligibility_reason=project["reason"], eligibility_subject=project["subject"])
        current.update(progress=progress, claimed=claimed)
        if old and any(current[key] != old[key] for key in ("eligibility", "progress", "claimed")):
            current["snapshot_revision"] += 1
        current["last_event_at"] = max(current["last_event_at"], evidence["occurred_at"])
        fields = ("rule_version", "snapshot_revision", "eligibility", "eligibility_checked_at",
                  "eligibility_reason", "eligibility_subject", "target", "progress", "claimed",
                  "normal_reward_json", "recovery_rule_json", "last_event_at")
        expected = tuple(current[key] for key in fields)
        if old and expected == tuple(old[key] for key in fields):
            return
        changed = uow.execute(
            "INSERT INTO daily_task_history(user_id,period,task_key," + ",".join(fields) + ") VALUES(" +
            ",".join("?" for _ in range(3 + len(fields))) + ") ON CONFLICT(user_id,period,task_key) DO UPDATE SET " +
            ",".join(f"{key}=excluded.{key}" for key in fields), (*identity, *expected))
        saved = uow.query_one("SELECT * FROM daily_task_history WHERE user_id=? AND period=? AND task_key=?", identity)
        if changed.rowcount != 1 or saved is None or tuple(saved[key] for key in fields) != expected:
            self._reject("daily_history_write_rejected", project["task_key"])
