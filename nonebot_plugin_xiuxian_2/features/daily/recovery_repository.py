from __future__ import annotations

import json
from dataclasses import asdict
from datetime import datetime
from pathlib import Path
from typing import Callable

from ...core.errors import DomainError, OperationConflictError
from ...core.numeric import require_exact_integer
from ...core.result import OperationOutcome
from ...infrastructure.database import DatabaseUnitOfWork, OperationLedger
from ...infrastructure.database.ledger import request_hash
from .domain import DailyActor, encode
from .recovery_domain import (
    CONFIRM_ACTION, RECOVERY_ACTION, RecoveryFailure, RecoveryOperation, RecoveryPreview, amount, reject, validate_plan,
)
from .history_evidence import BUSINESS_ZONE


def require_write(cursor, subject: str) -> None:
    if cursor.rowcount != 1:
        reject("daily_recovery_receipt_write_rejected", subject)


class DailyRecoveryRepository:
    def __init__(self, database: str | Path, *, clock=None) -> None:
        self.database = str(database)
        self.ledger = OperationLedger(clock=clock)

    @staticmethod
    def _operation(row) -> RecoveryOperation:
        plan = validate_plan(json.loads(row["plan_json"]))
        if (plan["period"], plan["cost_text"], plan["reward_text"]) != (row["period"], row["cost_text"], row["reward_text"]):
            raise RuntimeError("recovery receipt differs from its frozen plan")
        return RecoveryOperation(row["operation_id"], DailyActor(row["namespace"], row["user_id"]),
                                 row["preview_token"], row["state"], plan, json.loads(row["result_json"]),
                                 row["reason"], row["subject"], row["last_error"], bool(row["release_pending"]),
                                 row["next_retry_at"], row["attempts"])

    @staticmethod
    def _preview(row) -> RecoveryPreview:
        plan = validate_plan(dict(period=row["period"], rules_fingerprint=row["rules_fingerprint"],
                                  projects=json.loads(row["projects_json"]), cost_text=row["cost_text"], reward_text=row["reward_text"]))
        return RecoveryPreview(DailyActor(row["namespace"], row["user_id"]), row["token"], row["period"],
                               row["state"], row["expires_at"], plan,
                               tuple(RecoveryFailure(**item) for item in json.loads(row["failures_json"])), row["operation_id"])

    @staticmethod
    def _identity(row, actor: DailyActor, request_id: str, token: str | None = None) -> None:
        if (row["namespace"], row["user_id"]) != (actor.namespace, actor.user_id) or (
                token is not None and row["preview_token"] != token):
            raise OperationConflictError(request_id, CONFIRM_ACTION)

    @staticmethod
    def _active(uow, user_id):
        return uow.query_one("SELECT * FROM daily_recovery_operations WHERE user_id=? "
                             "AND (state IN ('prepared','reserved','financial_applied') OR (state='rejected' AND release_pending=1))",
                             (user_id,))

    def active(self, actor: DailyActor) -> RecoveryOperation | None:
        with DatabaseUnitOfWork(self.database, read_only=True, require_exists=True) as uow:
            row = self._active(uow, actor.user_id)
            if row:
                self._identity(row, actor, row["operation_id"])
            return self._operation(row) if row else None

    def get(self, actor: DailyActor, operation_id: str) -> RecoveryOperation | None:
        with DatabaseUnitOfWork(self.database, read_only=True, require_exists=True) as uow:
            row = uow.query_one("SELECT * FROM daily_recovery_operations WHERE operation_id=?", (operation_id,))
            if row:
                self._identity(row, actor, operation_id)
            return self._operation(row) if row else None

    def current_preview(self, actor: DailyActor) -> RecoveryPreview | None:
        with DatabaseUnitOfWork(self.database, read_only=True, require_exists=True) as uow:
            row = uow.query_one("SELECT * FROM daily_recovery_previews WHERE user_id=? AND namespace=?",
                                 (actor.user_id, actor.namespace))
            return self._preview(row) if row else None

    def create_preview(self, actor: DailyActor, token: str, plan: dict, failures, now: int, expires_at: int) -> RecoveryPreview:
        plan = validate_plan(plan)
        with DatabaseUnitOfWork(self.database, immediate=True, require_exists=True) as uow:
            active = self._active(uow, actor.user_id)
            if active:
                reject("daily_recovery_in_progress", "actor", operation_id=active["operation_id"])
            current = uow.query_one("SELECT state FROM daily_recovery_previews WHERE user_id=?", (actor.user_id,))
            if current and current["state"] == "confirming":
                reject("daily_recovery_in_progress", "preview")
            if uow.query_one("SELECT 1 FROM daily_recovery_operations WHERE preview_token=?", (token,)):
                reject("daily_recovery_token_collision")
            values = (actor.user_id, actor.namespace, token, plan["period"], plan["rules_fingerprint"],
                      encode(plan["projects"]), plan["cost_text"], plan["reward_text"],
                      encode([asdict(item) for item in failures]), expires_at, now)
            require_write(uow.execute(
                "INSERT INTO daily_recovery_previews(user_id,namespace,token,period,rules_fingerprint,projects_json,"
                "cost_text,reward_text,failures_json,state,expires_at,created_at) VALUES(?,?,?,?,?,?,?,?,?,'available',?,?) "
                "ON CONFLICT(user_id) DO UPDATE SET namespace=excluded.namespace,token=excluded.token,period=excluded.period,"
                "rules_fingerprint=excluded.rules_fingerprint,projects_json=excluded.projects_json,cost_text=excluded.cost_text,"
                "reward_text=excluded.reward_text,failures_json=excluded.failures_json,state='available',operation_id='',"
                "expires_at=excluded.expires_at,created_at=excluded.created_at WHERE daily_recovery_previews.state<>'confirming'", values), "preview")
            saved = self._preview(uow.query_one("SELECT * FROM daily_recovery_previews WHERE user_id=?", (actor.user_id,)))
            if saved.actor != actor or saved.token != token or saved.plan != plan or saved.expires_at != expires_at or saved.state != "available":
                reject("daily_recovery_receipt_write_rejected", "preview")
            return saved

    def _save_request(self, uow, request_id, actor, token, operation_id, now):
        payload = dict(namespace=actor.namespace, user_id=actor.user_id, token=token)
        previous = self.ledger.begin(uow, request_id, CONFIRM_ACTION, payload)
        if previous:
            outcome = previous.outcome()
            if outcome is None or outcome.data != {"recovery_operation_id": operation_id}:
                raise OperationConflictError(request_id, CONFIRM_ACTION)
            return
        self.ledger.finish(uow, OperationOutcome.applied(request_id, CONFIRM_ACTION,
                           data={"recovery_operation_id": operation_id},
                           occurred_at=datetime.fromtimestamp(now, BUSINESS_ZONE).isoformat()))

    def bind(self, actor: DailyActor, request_id: str, token: str, *, now: int, period: str,
             rules_fingerprint: str | Callable[[], str], enabled: bool | Callable[[], bool]) -> RecoveryOperation:
        with DatabaseUnitOfWork(self.database, immediate=True, require_exists=True) as uow:
            alias = self.ledger.get(uow, request_id, CONFIRM_ACTION)
            payload = dict(namespace=actor.namespace, user_id=actor.user_id, token=token)
            if alias:
                if alias.request_hash != request_hash(payload):
                    raise OperationConflictError(request_id, CONFIRM_ACTION)
                outcome = alias.outcome()
                if not outcome or not outcome.ok:
                    raise RuntimeError("recovery confirmation request has no durable binding")
                row = uow.query_one("SELECT * FROM daily_recovery_operations WHERE operation_id=?",
                                     (outcome.data["recovery_operation_id"],))
                if row is None:
                    raise RuntimeError("bound recovery operation is missing")
                self._identity(row, actor, request_id, token)
                return self._operation(row)
            row = uow.query_one("SELECT * FROM daily_recovery_operations WHERE operation_id=?", (request_id,))
            if row:
                self._identity(row, actor, request_id, token)
            else:
                row = uow.query_one("SELECT * FROM daily_recovery_operations WHERE preview_token=?", (token,))
                if row:
                    self._identity(row, actor, request_id, token)
            if row:
                self._save_request(uow, request_id, actor, token, row["operation_id"], now)
                return self._operation(row)
            if (enabled() if callable(enabled) else enabled) is not True:
                reject("daily_recovery_disabled")
            preview = uow.query_one("SELECT * FROM daily_recovery_previews WHERE token=?", (token,))
            if preview is None:
                reject("daily_recovery_preview_replaced")
            if (preview["namespace"], preview["user_id"]) != (actor.namespace, actor.user_id):
                raise OperationConflictError(request_id, CONFIRM_ACTION)
            if preview["state"] != "available":
                reject("daily_recovery_preview_" + preview["state"])
            if preview["expires_at"] <= now:
                reject("daily_recovery_preview_expired")
            if preview["period"] != period:
                reject("daily_recovery_date_expired")
            if preview["rules_fingerprint"] != (rules_fingerprint() if callable(rules_fingerprint) else rules_fingerprint):
                reject("daily_recovery_config_changed")
            active = self._active(uow, actor.user_id)
            if active:
                reject("daily_recovery_in_progress", "actor", operation_id=active["operation_id"])
            plan = self._preview(preview).plan
            require_write(uow.execute("INSERT INTO daily_recovery_operations(operation_id,user_id,namespace,preview_token,period,"
                                      "plan_json,state,cost_text,reward_text,created_at,updated_at) VALUES(?,?,?,?,?,?,'prepared',?,?,?,?)",
                                      (request_id, actor.user_id, actor.namespace, token, period, encode(plan), plan["cost_text"],
                                       plan["reward_text"], now, now)), "operation")
            require_write(uow.execute("UPDATE daily_recovery_previews SET state='confirming',operation_id=? "
                                      "WHERE token=? AND state='available'", (request_id, token)), "preview")
            row = uow.query_one("SELECT * FROM daily_recovery_operations WHERE operation_id=?", (request_id,))
            saved = self._operation(row)
            current = uow.query_one("SELECT state,operation_id FROM daily_recovery_previews WHERE token=?", (token,))
            if saved.actor != actor or saved.plan != plan or saved.preview_token != token or saved.state != "prepared" or (
                    current is None or (current["state"], current["operation_id"]) != ("confirming", request_id)):
                reject("daily_recovery_receipt_write_rejected", "operation")
            self._save_request(uow, request_id, actor, token, request_id, now)
            return saved

    @staticmethod
    def _owned(uow, operation_id: str, lease: str, now: int):
        row = uow.query_one("SELECT * FROM daily_recovery_operations WHERE operation_id=?", (operation_id,))
        if row is None or row["lease_token"] != lease or row["lease_until"] <= now:
            reject("daily_recovery_lease_lost", "operation")
        return row

    @staticmethod
    def _update(uow, row, lease, now, assignments: dict):
        require_write(uow.execute("UPDATE daily_recovery_operations SET " + ",".join(f"{key}=?" for key in assignments) +
                                  ",updated_at=? WHERE operation_id=? AND state=? AND lease_token=? AND lease_until>?",
                                  (*assignments.values(), now, row["operation_id"], row["state"], lease, now)), "operation")
        saved = uow.query_one("SELECT * FROM daily_recovery_operations WHERE operation_id=?", (row["operation_id"],))
        if saved is None or any(saved[key] != value for key, value in assignments.items()):
            reject("daily_recovery_receipt_write_rejected", "operation")

    def acquire(self, operation_id: str, lease: str, now: int) -> bool:
        with DatabaseUnitOfWork(self.database, immediate=True, require_exists=True) as uow:
            changed = uow.execute("UPDATE daily_recovery_operations SET lease_token=?,lease_until=?,updated_at=? "
                                  "WHERE operation_id=? AND lease_until<=? AND (state IN ('prepared','reserved','financial_applied') "
                                  "OR (state='rejected' AND release_pending=1))", (lease, now + 30, now, operation_id, now))
            if changed.rowcount == 0:
                return False
            require_write(changed, "lease")
            row = uow.query_one("SELECT lease_token,lease_until FROM daily_recovery_operations WHERE operation_id=?", (operation_id,))
            if row is None or (row["lease_token"], row["lease_until"]) != (lease, now + 30):
                reject("daily_recovery_receipt_write_rejected", "lease")
            return True

    def reserve_entitlements(self, operation_id: str, lease: str, now: int, reserve) -> None:
        # Serialize worker handover with reservation. Player may commit before
        # game; a crash then leaves the original prepared plan for recovery.
        with DatabaseUnitOfWork(self.database, immediate=True, require_exists=True) as uow:
            row = self._owned(uow, operation_id, lease, now)
            if row["state"] != "prepared":
                reject("daily_recovery_stage_conflict", "operation")
            reserve(row["user_id"], operation_id, validate_plan(json.loads(row["plan_json"])))
            self._update(uow, row, lease, now, dict(state="reserved", last_error="", next_retry_at=0))

    def _reject(self, uow, row, lease, now, reason, subject, details=None):
        if row["state"] not in {"prepared", "reserved"} or self.ledger.get(uow, row["operation_id"], RECOVERY_ACTION):
            reject("daily_recovery_stage_conflict", "operation")
        result = {**(details or {}), "reason": reason, "subject": subject}
        self._update(uow, row, lease, now, dict(state="rejected", release_pending=1,
                     reason=reason, subject=subject, result_json=encode(result), last_error="", next_retry_at=0))

    def reject(self, operation_id: str, lease: str, now: int, error: DomainError) -> None:
        with DatabaseUnitOfWork(self.database, immediate=True, require_exists=True) as uow:
            row = self._owned(uow, operation_id, lease, now)
            self._reject(uow, row, lease, now, str(error.details.get("reason") or error.code),
                         str(error.details.get("subject") or "actor"), error.details)

    @staticmethod
    def _financial_payload(row):
        return dict(namespace=row["namespace"], user_id=row["user_id"], token=row["preview_token"],
                    plan=json.loads(row["plan_json"]))

    def _verify_financial(self, uow, row, result: dict) -> None:
        record = self.ledger.get(uow, row["operation_id"], RECOVERY_ACTION)
        outcome = record.outcome() if record else None
        plan = json.loads(row["plan_json"])
        if (record is None or record.request_hash != request_hash(self._financial_payload(row))
                or outcome is None or not outcome.ok or outcome.data != result
                or result.get("operation_id") != row["operation_id"] or result.get("period") != row["period"]
                or result.get("project_keys") != [item["project_key"] for item in plan["projects"]]
                or result.get("cost_text") != row["cost_text"] or result.get("reward_text") != row["reward_text"]
                or amount(result["after_stone_text"]) != amount(result["before_stone_text"]) - amount(row["cost_text"]) + amount(row["reward_text"])):
            reject("daily_recovery_financial_receipt_mismatch", "receipt")
        logs = uow.query_all("SELECT user_id,action,stone_delta,event_id FROM economy_log WHERE source='daily_recovery' AND trace_id=?",
                             (row["operation_id"],))
        expected = {(row["user_id"], direction, delta, f"daily-recovery:{row['operation_id']}:{direction}")
                    for direction, delta in (("cost", -amount(row["cost_text"])), ("reward", amount(row["reward_text"])))}
        actual = {(log["user_id"], log["action"], require_exact_integer(log["stone_delta"], field="stone_delta", subject="receipt"),
                   log["event_id"]) for log in logs}
        if len(logs) != 2 or actual != expected:
            reject("daily_recovery_financial_receipt_mismatch", "economy_log")

    def financial_result(self, actor: DailyActor, operation_id: str) -> dict:
        with DatabaseUnitOfWork(self.database, read_only=True, require_exists=True) as uow:
            row = uow.query_one("SELECT * FROM daily_recovery_operations WHERE operation_id=?", (operation_id,))
            if row is None:
                raise ValueError("recovery operation is missing")
            self._identity(row, actor, operation_id)
            result = json.loads(row["result_json"])
            self._verify_financial(uow, row, result)
            return result

    def apply_financial(self, operation_id: str, lease: str, now: int) -> None:
        with DatabaseUnitOfWork(self.database, immediate=True, require_exists=True) as uow:
            row = self._owned(uow, operation_id, lease, now)
            if row["state"] != "reserved":
                reject("daily_recovery_stage_conflict", "operation")
            receipt = self.ledger.get(uow, operation_id, RECOVERY_ACTION)
            if receipt:
                outcome = receipt.outcome()
                result = outcome.data if outcome else {}
                self._verify_financial(uow, row, result)
                self._update(uow, row, lease, now, dict(state="financial_applied", result_json=encode(result)))
                return
            users = uow.query_all("SELECT stone FROM user_xiuxian WHERE user_id=?", (row["user_id"],))
            if len(users) != 1:
                self._reject(uow, row, lease, now, "user_missing" if not users else "actor_profile_conflict", "actor")
                return
            try:
                before = require_exact_integer(users[0]["stone"], field="stone", subject="actor")
                if before < 0:
                    reject("stone_negative_balance", "actor")
            except DomainError as exc:
                self._reject(uow, row, lease, now, str(exc.details.get("reason") or exc.code),
                             str(exc.details.get("subject") or "actor"), exc.details)
                return
            cost, reward = amount(row["cost_text"]), amount(row["reward_text"])
            if before < cost:
                self._reject(uow, row, lease, now, "insufficient_stone", "actor",
                             dict(before_stone_text=str(before), cost_text=str(cost), missing_stone_text=str(cost - before)))
                return
            after = before - cost + reward
            plan = validate_plan(json.loads(row["plan_json"]))
            result = dict(operation_id=operation_id, period=row["period"], project_keys=[item["project_key"] for item in plan["projects"]],
                          before_stone_text=str(before), cost_text=str(cost), reward_text=str(reward), after_stone_text=str(after))
            self.ledger.begin(uow, operation_id, RECOVERY_ACTION, self._financial_payload(row))
            require_write(uow.execute("UPDATE user_xiuxian SET stone=xiuxian_int_store(?) WHERE user_id=?",
                                      (str(after), row["user_id"])), "stone")
            saved = uow.query_one("SELECT stone FROM user_xiuxian WHERE user_id=?", (row["user_id"],))
            if saved is None or require_exact_integer(saved["stone"], field="stone", subject="actor") != after:
                reject("daily_recovery_asset_write_rejected", "stone")
            occurred_at = datetime.fromtimestamp(now, BUSINESS_ZONE).isoformat()
            detail = encode(dict(period=row["period"], project_keys=result["project_keys"]))
            for direction, delta in (("cost", -cost), ("reward", reward)):
                require_write(uow.execute("INSERT INTO economy_log(user_id,source,action,stone_delta,detail,trace_id,event_id,created_at) "
                                          "VALUES(?,'daily_recovery',?,xiuxian_int_store(?),?,?,?,?)",
                                          (row["user_id"], direction, str(delta), detail, operation_id,
                                           f"daily-recovery:{operation_id}:{direction}", occurred_at)), "economy_log")
            self.ledger.finish(uow, OperationOutcome.applied(operation_id, RECOVERY_ACTION, data=result,
                               before={"stone": str(before)}, after={"stone": str(after)},
                               consumed={"stone": str(cost)}, granted={"stone": str(reward)},
                               audit_category="daily_recovery", occurred_at=occurred_at))
            self._verify_financial(uow, row, result)
            self._update(uow, row, lease, now, dict(state="financial_applied", result_json=encode(result), last_error="", next_retry_at=0))

    def complete(self, operation_id: str, lease: str, now: int) -> None:
        with DatabaseUnitOfWork(self.database, immediate=True, require_exists=True) as uow:
            row = self._owned(uow, operation_id, lease, now)
            if row["state"] != "financial_applied":
                reject("daily_recovery_stage_conflict", "operation")
            self._verify_financial(uow, row, json.loads(row["result_json"]))
            self._consume_preview(uow, row)
            self._update(uow, row, lease, now, dict(state="completed", last_error="", next_retry_at=0, lease_token="", lease_until=0))

    @staticmethod
    def _consume_preview(uow, row):
        preview = uow.query_one("SELECT state,operation_id FROM daily_recovery_previews WHERE token=?", (row["preview_token"],))
        if preview is None:
            return
        if (preview["state"], preview["operation_id"]) != ("confirming", row["operation_id"]):
            reject("daily_recovery_receipt_write_rejected", "preview")
        require_write(uow.execute("UPDATE daily_recovery_previews SET state='consumed' WHERE token=? AND state='confirming' AND operation_id=?",
                                  (row["preview_token"], row["operation_id"])), "preview")
        saved = uow.query_one("SELECT state FROM daily_recovery_previews WHERE token=?", (row["preview_token"],))
        if saved is None or saved["state"] != "consumed":
            reject("daily_recovery_receipt_write_rejected", "preview")

    def finish_release(self, operation_id: str, lease: str, now: int) -> None:
        with DatabaseUnitOfWork(self.database, immediate=True, require_exists=True) as uow:
            row = self._owned(uow, operation_id, lease, now)
            if row["state"] != "rejected" or not row["release_pending"] or self.ledger.get(uow, operation_id, RECOVERY_ACTION):
                reject("daily_recovery_stage_conflict", "operation")
            self._consume_preview(uow, row)
            self._update(uow, row, lease, now, dict(release_pending=0, last_error="", next_retry_at=0, lease_token="", lease_until=0))

    def retry(self, operation_id: str, lease: str, now: int, *, reason: str, subject: str, reference: str) -> None:
        with DatabaseUnitOfWork(self.database, immediate=True, require_exists=True) as uow:
            row = self._owned(uow, operation_id, lease, now)
            attempts = row["attempts"] + 1
            delay = (60, 300, 900)[min(attempts - 1, 2)]
            self._update(uow, row, lease, now, dict(attempts=attempts, next_retry_at=now + delay,
                         last_error=encode(dict(reason=reason, subject=subject, reference=reference)), lease_token="", lease_until=0))

    def release_lease(self, operation_id: str, lease: str, now: int) -> None:
        with DatabaseUnitOfWork(self.database, immediate=True, require_exists=True) as uow:
            uow.execute("UPDATE daily_recovery_operations SET lease_token='',lease_until=0 WHERE operation_id=? AND lease_token=?",
                        (operation_id, lease))

    def cancel(self, actor: DailyActor, token: str) -> RecoveryPreview | RecoveryOperation:
        with DatabaseUnitOfWork(self.database, immediate=True, require_exists=True) as uow:
            operation = uow.query_one("SELECT * FROM daily_recovery_operations WHERE preview_token=?", (token,))
            if operation:
                self._identity(operation, actor, operation["operation_id"], token)
                return self._operation(operation)
            row = uow.query_one("SELECT * FROM daily_recovery_previews WHERE user_id=? AND token=? AND namespace=?",
                                 (actor.user_id, token, actor.namespace))
            if row is None:
                reject("daily_recovery_preview_replaced")
            if row["state"] == "available":
                require_write(uow.execute("UPDATE daily_recovery_previews SET state='cancelled' WHERE user_id=? AND token=? AND state='available'",
                                          (actor.user_id, token)), "preview")
                row = uow.query_one("SELECT * FROM daily_recovery_previews WHERE user_id=?", (actor.user_id,))
                if row is None or row["state"] != "cancelled":
                    reject("daily_recovery_receipt_write_rejected", "preview")
            return self._preview(row)

    def pending(self, now: int, limit: int = 50, *, after: tuple[int, str] = (-1, "")):
        limit = max(1, min(int(limit), 50))
        with DatabaseUnitOfWork(self.database, read_only=True, require_exists=True) as uow:
            rows = uow.query_all("SELECT * FROM daily_recovery_operations WHERE (state IN ('prepared','reserved','financial_applied') "
                                 "OR (state='rejected' AND release_pending=1)) AND next_retry_at<=? AND lease_until<=? "
                                 "AND (next_retry_at,operation_id)>(?,?) ORDER BY next_retry_at,operation_id LIMIT ?",
                                 (now, now, *after, limit))
            return tuple(self._operation(row) for row in rows)

    def history(self, actor: DailyActor, page: int = 1):
        if type(page) is not int or not 1 <= page <= 10000:
            raise ValueError("recovery history page must be from 1 to 10000")
        with DatabaseUnitOfWork(self.database, read_only=True, require_exists=True) as uow:
            rows = uow.query_all("SELECT * FROM daily_recovery_operations WHERE user_id=? AND namespace=? "
                                 "ORDER BY updated_at DESC,operation_id LIMIT 5 OFFSET ?", (actor.user_id, actor.namespace, (page - 1) * 5))
            return tuple(self._operation(row) for row in rows)
