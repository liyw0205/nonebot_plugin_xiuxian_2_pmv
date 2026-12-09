from __future__ import annotations

import hashlib
import json
from dataclasses import asdict
from pathlib import Path
from typing import Sequence

from ...core.errors import ConflictError, DomainError, OperationConflictError
from ...infrastructure.database import DatabaseUnitOfWork
from .domain import ClaimBatch, ClaimStepResult, DailyActor, PrepareFailure, PreparedClaim, encode


def require_write(cursor, subject: str) -> None:
    if cursor.rowcount != 1:
        raise DomainError("daily_receipt_write_rejected", "daily receipt was not saved",
                          {"reason": "daily_receipt_write_rejected", "subject": subject})


class DailyClaimRepository:
    def __init__(self, database: str | Path) -> None:
        self.database = str(database)

    @staticmethod
    def _request(actor: DailyActor, scope: str) -> str:
        return encode({"namespace": actor.namespace, "user_id": actor.user_id, "scope": scope})

    @staticmethod
    def _load(uow, row) -> ClaimBatch:
        plan = json.loads(row["plan_json"])
        saved = uow.query_all(
            "SELECT * FROM daily_claim_steps WHERE operation_id=? ORDER BY ordinal",
            (row["operation_id"],),
        )
        if len(saved) != len(plan):
            raise RuntimeError("daily claim plan and receipts differ")
        steps = []
        for step, planned in zip(saved, plan):
            if (step["source_key"], step["instance_key"]) != (planned["source_key"], planned["instance_key"]):
                raise RuntimeError("daily claim receipt identity differs from plan")
            steps.append({**dict(step), "payload": planned["payload"], "result": json.loads(step["result_json"])})
        return ClaimBatch(str(row["operation_id"]), DailyActor(row["namespace"], row["user_id"]),
                          row["scope"], row["status"], tuple(steps),
                          tuple(PrepareFailure(**value) for value in json.loads(row["prepare_failures_json"])))

    def get(self, actor: DailyActor, operation_id: str, scope: str) -> ClaimBatch | None:
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            row = uow.query_one("SELECT * FROM daily_claim_batches WHERE operation_id=?", (operation_id,))
            if row is None:
                return None
            if row["request_json"] != self._request(actor, scope):
                raise OperationConflictError(operation_id, "daily.claim")
            return self._load(uow, row)

    def create(self, actor: DailyActor, operation_id: str, scope: str,
               plans: Sequence[PreparedClaim], now: float, *,
               prepare_failures: Sequence[PrepareFailure] = ()) -> ClaimBatch:
        if len(plans) > 128:
            raise ValueError("daily claim plan exceeds the instance limit")
        identities = {(plan.source_key, plan.instance_key) for plan in plans}
        if len(identities) != len(plans):
            raise ValueError("daily claim instances must be unique")
        if len({failure.source_key for failure in prepare_failures}) != len(prepare_failures):
            raise ValueError("preparation failures must have unique sources")
        if {failure.source_key for failure in prepare_failures} & {plan.source_key for plan in plans}:
            raise ValueError("a source cannot have both a failed preparation and prepared instances")
        request = self._request(actor, scope)
        failures_json = encode([asdict(failure) for failure in prepare_failures])
        plan_json = encode([dict(source_key=p.source_key, instance_key=p.instance_key,
                                 payload=dict(p.payload)) for p in plans])
        with DatabaseUnitOfWork(self.database, immediate=True) as uow:
            row = uow.query_one("SELECT * FROM daily_claim_batches WHERE operation_id=?", (operation_id,))
            if row is not None:
                if row["request_json"] != request:
                    raise OperationConflictError(operation_id, "daily.claim")
                return self._load(uow, row)
            running = uow.query_one(
                "SELECT operation_id FROM daily_claim_batches WHERE user_id=? "
                "AND status IN ('prepared','running','retryable')", (actor.user_id,),
            )
            if running is not None:
                raise ConflictError("已有领取计划尚未完成，请先查看领取记录。",
                                    reason="daily_claim_in_progress", subject="actor",
                                    operation_id=running["operation_id"])
            status = "prepared" if plans else "partial" if prepare_failures else "completed"
            require_write(uow.execute(
                "INSERT INTO daily_claim_batches(operation_id,namespace,user_id,scope,request_json,"
                "plan_json,status,created_at,updated_at,prepare_failures_json) VALUES(?,?,?,?,?,?,?,?,?,?)",
                (operation_id, actor.namespace, actor.user_id, scope, request, plan_json, status, now, now, failures_json),
            ), "batch")
            for ordinal, plan in enumerate(plans):
                child_id = "daily-child:" + hashlib.sha256(
                    encode([operation_id, plan.source_key, plan.instance_key]).encode()
                ).hexdigest()
                require_write(uow.execute(
                    "INSERT INTO daily_claim_steps(operation_id,source_key,instance_key,ordinal,"
                    "child_operation_id,updated_at) VALUES(?,?,?,?,?,?)",
                    (operation_id, plan.source_key, plan.instance_key, ordinal, child_id, now),
                ), plan.source_key)
            row = uow.query_one("SELECT * FROM daily_claim_batches WHERE operation_id=?", (operation_id,))
            if row is None or row["plan_json"] != plan_json or row["prepare_failures_json"] != failures_json:
                raise RuntimeError("daily claim plan was not persisted")
            return self._load(uow, row)

    def acquire(self, operation_id: str, token: str, now: float, lease_seconds: float) -> bool:
        with DatabaseUnitOfWork(self.database, immediate=True) as uow:
            return uow.execute(
                "UPDATE daily_claim_batches SET status='running',lease_token=?,lease_until=?,updated_at=? "
                "WHERE operation_id=? AND status IN ('prepared','running','retryable') AND lease_until<=?",
                (token, now + lease_seconds, now, operation_id, now),
            ).rowcount == 1

    def save_step(self, operation_id: str, token: str, child_id: str,
                  result: ClaimStepResult, now: float) -> bool:
        with DatabaseUnitOfWork(self.database, immediate=True) as uow:
            owned = uow.query_one(
                "SELECT 1 FROM daily_claim_batches WHERE operation_id=? AND lease_token=? AND status='running'",
                (operation_id, token),
            )
            if owned is None:
                return False
            encoded = encode(dict(result.data))
            require_write(uow.execute(
                "UPDATE daily_claim_steps SET status=?,result_json=?,reason=?,subject=?,"
                "attempts=attempts+1,updated_at=? WHERE operation_id=? AND child_operation_id=? "
                "AND status IN ('pending','retryable')",
                (result.status, encoded, result.reason, result.subject, now, operation_id, child_id),
            ), "step")
            saved = uow.query_one(
                "SELECT status,result_json,reason,subject FROM daily_claim_steps WHERE child_operation_id=?", (child_id,),
            )
            if saved is None or tuple(saved[field] for field in ("status", "result_json", "reason", "subject")) != (
                result.status, encoded, result.reason, result.subject
            ):
                raise RuntimeError("daily claim step result was not persisted")
            return True

    def release(self, operation_id: str, token: str, now: float) -> None:
        with DatabaseUnitOfWork(self.database, immediate=True) as uow:
            batch = uow.query_one(
                "SELECT prepare_failures_json FROM daily_claim_batches "
                "WHERE operation_id=? AND lease_token=? AND status='running'", (operation_id, token),
            )
            if batch is None:
                return
            states = {row["status"] for row in uow.query_all(
                "SELECT status FROM daily_claim_steps WHERE operation_id=?", (operation_id,),
            )}
            status = ("retryable" if states & {"pending", "retryable"} else
                      "partial" if "rejected" in states or json.loads(batch["prepare_failures_json"]) else "completed")
            uow.execute(
                "UPDATE daily_claim_batches SET status=?,lease_token='',lease_until=0,updated_at=? "
                "WHERE operation_id=? AND lease_token=? AND status='running'",
                (status, now, operation_id, token),
            )

    def pending(self, now: float, limit: int = 50) -> tuple[tuple[DailyActor, str, str], ...]:
        limit = max(1, min(int(limit), 50))
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            rows = uow.query_all(
                "SELECT namespace,user_id,operation_id,scope FROM daily_claim_batches "
                "WHERE status IN ('prepared','running','retryable') AND lease_until<=? "
                "ORDER BY updated_at,operation_id LIMIT ?", (now, limit),
            )
        return tuple((DailyActor(r["namespace"], r["user_id"]), r["operation_id"], r["scope"]) for r in rows)

    def history(self, actor: DailyActor, page: int = 1) -> tuple[ClaimBatch, ...]:
        if isinstance(page, bool) or not isinstance(page, int) or not 1 <= page <= 10000:
            raise ValueError("history page must be an integer from 1 to 10000")
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            rows = uow.query_all(
                "SELECT * FROM daily_claim_batches WHERE namespace=? AND user_id=? "
                "ORDER BY created_at DESC,operation_id LIMIT 5 OFFSET ?",
                (actor.namespace, actor.user_id, (page - 1) * 5),
            )
            return tuple(self._load(uow, row) for row in rows)
