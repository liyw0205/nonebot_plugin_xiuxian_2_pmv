from __future__ import annotations

import json
from pathlib import Path

from ...core.errors import DomainError
from ...infrastructure.database import DatabaseUnitOfWork
from ..tasks.history import DailyTaskHistoryRepository
from .domain import encode
from .history_evidence import PROJECT_TASKS
from .recovery_domain import RecoveryFailure, amount, reject, validate_plan


def require_saved(cursor, subject: str) -> None:
    if cursor.rowcount != 1:
        reject("daily_recovery_entitlement_write_rejected", subject)


class DailyRecoveryEntitlements:
    def __init__(self, database: str | Path) -> None:
        self.database = str(database)

    @staticmethod
    def _item(uow, user_id: str, period: str, project_key: str) -> dict:
        task_key = PROJECT_TASKS[project_key]
        identity = (user_id, period, task_key)
        row = uow.query_one("SELECT * FROM daily_task_history WHERE user_id=? AND period=? AND task_key=?", identity)
        if row is None:
            reject("daily_history_missing", task_key, project_key=project_key)
        if row["eligibility"] != "true":
            reject(row["eligibility_reason"] or "daily_eligibility_unknown",
                   row["eligibility_subject"] or task_key, project_key=project_key)
        entitlement = uow.query_one("SELECT * FROM daily_task_entitlements WHERE user_id=? AND period=? AND task_key=?", identity)
        if entitlement:
            reason = ("daily_task_already_recovered" if entitlement["mode"] == "recovery" and entitlement["status"] == "applied"
                      else "daily_recovery_in_progress" if entitlement["mode"] == "recovery"
                      else "daily_task_already_claimed" if entitlement["status"] == "applied"
                      else "daily_normal_claim_in_progress")
            reject(reason, task_key, project_key=project_key)
        if uow.query_one("SELECT 1 FROM task_reward_claim_reservations WHERE user_id=? AND cycle='daily' "
                         "AND period=? AND task_key=?", identity):
            reject("daily_normal_claim_in_progress", task_key, project_key=project_key)
        progress, claimed = DailyTaskHistoryRepository._facts(uow, *identity, row["target"])
        progress = DailyTaskHistoryRepository._maximum(row["progress"], progress)
        claimed = DailyTaskHistoryRepository._maximum(row["claimed"], claimed)
        if claimed == 1:
            reject("daily_task_already_claimed", task_key, project_key=project_key)
        if progress is not None and progress >= row["target"]:
            reject("daily_task_already_completed", task_key, project_key=project_key)
        if progress is None or claimed is None:
            reject("daily_task_state_unknown", task_key, project_key=project_key)
        try:
            rule = json.loads(row["recovery_rule_json"])
            cost = amount(rule["cost_text"])
            base = amount(rule["base_stone_text"])
            if type(rule["rate_bp"]) is not int or not 0 <= rule["rate_bp"] <= 10000 or not rule["version"]:
                raise ValueError("invalid historical recovery rule")
        except (KeyError, TypeError, ValueError) as exc:
            raise DomainError("daily_recovery_history_invalid", "invalid historical recovery rule",
                              {"reason": "daily_recovery_history_invalid", "subject": task_key}) from exc
        return dict(project_key=project_key, task_key=task_key, period=period,
                    rule_version=row["rule_version"], snapshot_revision=row["snapshot_revision"],
                    eligibility="true", progress=progress, claimed=claimed, target=row["target"],
                    recovery_rule=rule, cost_text=str(cost), reward_text=str(base * rule["rate_bp"] // 10000))

    def preview(self, user_id: str, period: str, project_keys: tuple[str, ...], *, all_projects: bool):
        items, failures = [], []
        with DatabaseUnitOfWork(self.database, read_only=True, require_exists=True) as uow:
            for key in project_keys:
                try:
                    items.append(self._item(uow, user_id, period, key))
                except DomainError as exc:
                    if not all_projects:
                        raise
                    failures.append(RecoveryFailure(key, str(exc.details.get("reason") or exc.code),
                                                    str(exc.details.get("subject") or PROJECT_TASKS[key]), exc.details))
        return items, tuple(failures)

    @staticmethod
    def _rows(uow, operation_id: str):
        return uow.query_all("SELECT * FROM daily_task_entitlements WHERE operation_id=?", (operation_id,))

    @classmethod
    def _verify(cls, uow, user_id: str, operation_id: str, plan: dict, *, states: set[str]) -> list[dict]:
        rows = cls._rows(uow, operation_id)
        expected = {(user_id, plan["period"], item["task_key"]) for item in plan["projects"]}
        if (len(rows) != len(expected) or {(r["user_id"], r["period"], r["task_key"]) for r in rows} != expected
                or any(row["mode"] != "recovery" or row["status"] not in states for row in rows)):
            reject("daily_recovery_entitlement_mismatch", "entitlement")
        return rows

    def reserve(self, user_id: str, operation_id: str, plan: dict) -> None:
        plan = validate_plan(plan)
        with DatabaseUnitOfWork(self.database, immediate=True, require_exists=True) as uow:
            if self._rows(uow, operation_id):
                self._verify(uow, user_id, operation_id, plan, states={"reserved", "applied"})
                return
            # Check every project before inserting any entitlement; normal claims
            # and delayed progress writers use the same player transaction lock.
            for item in plan["projects"]:
                current = self._item(uow, user_id, plan["period"], item["project_key"])
                if (current["rule_version"], current["recovery_rule"]) != (item["rule_version"], item["recovery_rule"]):
                    reject("daily_recovery_rule_changed", item["task_key"])
            for item in plan["projects"]:
                require_saved(uow.execute("INSERT INTO daily_task_entitlements(user_id,period,task_key,mode,status,operation_id) "
                                          "VALUES(?,?,?,'recovery','reserved',?)",
                                          (user_id, plan["period"], item["task_key"], operation_id)), item["task_key"])
            self._verify(uow, user_id, operation_id, plan, states={"reserved"})

    def verify(self, user_id: str, operation_id: str, plan: dict, *, applied=False) -> None:
        with DatabaseUnitOfWork(self.database, read_only=True, require_exists=True) as uow:
            self._verify(uow, user_id, operation_id, validate_plan(plan),
                         states={"applied"} if applied else {"reserved", "applied"})

    def finalize(self, user_id: str, operation_id: str, plan: dict, result: dict) -> None:
        plan = validate_plan(plan)
        encoded = encode(result)
        with DatabaseUnitOfWork(self.database, immediate=True, require_exists=True) as uow:
            rows = self._verify(uow, user_id, operation_id, plan, states={"reserved", "applied"})
            for row in rows:
                if row["status"] == "applied":
                    if row["result_json"] != encoded:
                        reject("daily_recovery_entitlement_mismatch", row["task_key"])
                    continue
                require_saved(uow.execute("UPDATE daily_task_entitlements SET status='applied',result_json=? "
                                          "WHERE user_id=? AND period=? AND task_key=? AND operation_id=? "
                                          "AND mode='recovery' AND status='reserved'",
                                          (encoded, user_id, plan["period"], row["task_key"], operation_id)), row["task_key"])
            saved = self._verify(uow, user_id, operation_id, plan, states={"applied"})
            if any(row["result_json"] != encoded for row in saved):
                reject("daily_recovery_entitlement_mismatch", "entitlement")

    def release(self, user_id: str, operation_id: str, plan: dict) -> None:
        plan = validate_plan(plan)
        with DatabaseUnitOfWork(self.database, immediate=True, require_exists=True) as uow:
            rows = self._rows(uow, operation_id)
            if not rows:
                return
            self._verify(uow, user_id, operation_id, plan, states={"reserved"})
            for row in rows:
                require_saved(uow.execute("DELETE FROM daily_task_entitlements WHERE user_id=? AND period=? AND task_key=? "
                                          "AND operation_id=? AND mode='recovery' AND status='reserved'",
                                          (user_id, plan["period"], row["task_key"], operation_id)), row["task_key"])
            if self._rows(uow, operation_id):
                reject("daily_recovery_entitlement_write_rejected", "entitlement")
