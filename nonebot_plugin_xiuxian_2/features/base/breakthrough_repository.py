from __future__ import annotations
from dataclasses import replace as _reason_replace
from ...core.snapshot_reason import first_difference

import json
import math
from contextlib import nullcontext
from dataclasses import dataclass, replace
from datetime import datetime
from pathlib import Path
from typing import Any

from ...core.errors import DomainError
from ...core.numeric import as_int_like
from ...infrastructure.clock import SystemClock
from ...infrastructure.database import DatabaseUnitOfWork, OutboxStore


@dataclass(frozen=True)
class BaseDirectBreakthroughResult:
    status: str
    user_id: str
    outcome: str = ""
    from_level: str = ""
    to_level: str = ""
    exp_loss: int = 0
    message: str = ""
    effects_event_id: str = ""
    reason: str = ""
    subject: str = ""
    diagnostic_id: str = ""

    @property
    def applied(self) -> bool:
        return self.status == "applied"


class BaseDirectBreakthroughSqlRepository:
    OPERATION_TABLE = "direct_breakthrough_operations"
    PLAN_TABLE = "direct_breakthrough_plans"
    EVENT_TYPE = "base.direct_breakthrough.effects"
    PLAYER_COLUMNS = {
        "user_id", "level", "exp", "hp", "mp", "atk", "power",
        "level_up_rate", "level_up_cd",
    }

    def __init__(self, database: str | Path, *, clock: Any | None = None) -> None:
        self.database = Path(database)
        self.clock = clock or SystemClock()
        self.outbox = OutboxStore(clock=self.clock)

    def _read_result(self, uow, operation_id, user_id):
        row = uow.query_one(
            f"SELECT * FROM {self.OPERATION_TABLE} WHERE operation_id=?", (operation_id,),
        )
        if row is None:
            return None
        if str(row["user_id"]) != str(user_id):
            return self._result(
                "operation_conflict", user_id,
                reason="operation_conflict", subject="operation",
            )
        result = self._result(
            "duplicate", user_id, row["outcome"], row["from_level"], row["to_level"],
            as_int_like(row["exp_loss"]),
        )
        if not self._columns(uow, self.PLAN_TABLE):
            if str(row["outcome"]) == "rejected":
                return replace(result, reason="legacy_rejection", subject="operation")
            return result
        plan = uow.query_one(f"SELECT payload,effects_message FROM {self.PLAN_TABLE} WHERE operation_id=?", (operation_id,))
        if plan is None:
            # Old receipts do not prove whether their effects ran. Never backfill them.
            if str(row["outcome"]) == "rejected":
                return replace(result, reason="legacy_rejection", subject="operation")
            return result
        payload = json.loads(plan["payload"])
        if str(row["outcome"]) == "rejected":
            reason = payload.get("reason")
            subject = payload.get("subject")
            return replace(
                result,
                message=str(payload.get("message") or ""),
                reason=("legacy_rejection" if reason is None else str(reason)),
                subject=("operation" if subject is None else str(subject)),
            )
        return replace(result, message=payload["message"] + plan["effects_message"], effects_event_id=self.event_id(operation_id))

    def _persist_rejection(
        self, uow, operation_id: str, user_id: str, *, level: str,
        message: str, reason: str, subject: str,
    ) -> BaseDirectBreakthroughResult:
        rejection = {
            "status": "rejected", "message": message, "reason": reason, "subject": subject,
        }
        encoded = json.dumps(rejection, ensure_ascii=True, separators=(",", ":"))
        saved_operation = uow.execute(
            f"INSERT INTO {self.OPERATION_TABLE} "
            "(operation_id,user_id,outcome,from_level,to_level,exp_loss,payload) "
            "VALUES(?,?,?,?,?,?,?)",
            (operation_id, user_id, "rejected", level, level, "0", encoded),
        )
        saved_plan = uow.execute(
            f"INSERT INTO {self.PLAN_TABLE}(operation_id,payload) VALUES(?,?)",
            (operation_id, encoded),
        )
        if saved_operation.rowcount != 1 or saved_plan.rowcount != 1:
            raise DomainError(
                "breakthrough_write_rejected", "direct breakthrough rejection receipt was not saved",
                {"reason": "breakthrough_write_rejected", "subject": "operation"},
            )
        return replace(
            self._result("rejected", user_id, "rejected", level, level),
            message=message,
            reason=reason,
            subject=subject,
        )

    @staticmethod
    def event_id(operation_id):
        return f"direct-breakthrough:{operation_id}:effects"

    def get_result(self, operation_id: str, user_id: str):
        if not self.database.is_file():
            return None
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            if not self._schema_ready(uow):
                return None
            return self._read_result(uow, str(operation_id), str(user_id))

    def resolve(self, operation_id: str, user_id: str, *, expected: dict, plan_factory):
        operation_id, user_id = str(operation_id).strip(), str(user_id).strip()
        if not operation_id or not user_id:
            return self._result("invalid", user_id)
        if not self.database.is_file():
            return self._result("schema_missing", user_id)
        with DatabaseUnitOfWork(self.database, immediate=True) as uow:
            if not self._schema_ready(uow):
                return self._result("schema_missing", user_id)
            previous = self._read_result(uow, operation_id, user_id)
            if previous is not None:
                return previous
            if not {"operation_id", "payload", "effects_message"} <= self._columns(uow, self.PLAN_TABLE) or not {
                "event_id", "payload_json", "status", "attempts", "next_attempt_at",
                "aggregate_type", "aggregate_id", "event_type", "created_at", "updated_at",
            } <= self._columns(uow, "domain_outbox"):
                return self._result("schema_missing", user_id)
            if self.outbox.get(uow, self.event_id(operation_id)) is not None:
                raise DomainError(
                    "breakthrough_write_rejected", "orphan effects event already exists",
                    {"reason": "breakthrough_write_rejected", "subject": "domain_outbox"},
                )
            row = uow.query_one("SELECT * FROM user_xiuxian WHERE user_id=? ORDER BY rowid LIMIT 1", (user_id,))
            if row is None:
                return self._result("user_missing", user_id)
            if any(str(row[key] or "") != str(expected.get(key) or "") for key in ("level", "level_up_cd")) or any(
                as_int_like(row[key]) != as_int_like(expected.get(key))
                for key in ("exp", "hp", "mp", "level_up_rate")
            ):
                reason = first_difference(
                    tuple(str(row[k] or "") for k in ("level", "level_up_cd"))
                    + tuple(as_int_like(row[k]) for k in ("exp", "hp", "mp", "level_up_rate")),
                    tuple(str(expected.get(k) or "") for k in ("level", "level_up_cd"))
                    + tuple(as_int_like(expected.get(k)) for k in ("exp", "hp", "mp", "level_up_rate")),
                    (
                        "level_changed", "breakthrough_cooldown_changed", "exp_changed", "hp_changed",
                        "mp_changed", "breakthrough_rate_changed",
                    ),
                )
                self._persist_rejection(
                    uow,
                    operation_id,
                    user_id,
                    level=str(row["level"] or ""),
                    message="",
                    reason=reason,
                    subject="",
                )
                return _reason_replace(self._result("state_changed", user_id), reason=reason, subject="")
            occurred_at = self.clock.now().astimezone().replace(tzinfo=None).isoformat(sep=" ")
            # The factory is read-only: no effects escape a rolled-back random plan.
            plan = plan_factory(uow, dict(row), occurred_at)
            if "core" not in plan:
                level = str(row["level"] or "")
                return self._persist_rejection(
                    uow,
                    operation_id,
                    user_id,
                    level=level,
                    message=str(plan.get("message") or ""),
                    reason=str(plan.get("reason") or ""),
                    subject=str(plan.get("subject") or ""),
                )
            result = self.apply(operation_id, user_id, occurred_at=occurred_at, _uow=uow, **plan["core"])
            if not result.applied:
                return result
            payload = {
                **plan["effects"], "operation_id": operation_id, "user_id": user_id,
                "occurred_at": occurred_at, "message": str(plan["message"]),
            }
            saved_plan = uow.execute(
                f"INSERT INTO {self.PLAN_TABLE}(operation_id,payload) VALUES(?,?)",
                (operation_id, json.dumps(payload, ensure_ascii=True, separators=(",", ":"))),
            )
            if saved_plan.rowcount != 1:
                raise DomainError(
                    "breakthrough_write_rejected", "direct breakthrough plan was not saved",
                    {"reason": "breakthrough_write_rejected", "subject": "direct_breakthrough_plans"},
                )
            self.outbox.append(
                uow, event_id=self.event_id(operation_id), aggregate_type="base",
                aggregate_id=user_id, event_type=self.EVENT_TYPE, payload=payload,
            )
            event = self.outbox.get(uow, self.event_id(operation_id))
            try:
                saved_payload = json.loads(event["payload_json"]) if event is not None else None
            except (TypeError, ValueError):
                saved_payload = None
            if (event is None or event["status"] != "pending"
                    or event["aggregate_type"] != "base" or event["aggregate_id"] != user_id
                    or event["event_type"] != self.EVENT_TYPE
                    or saved_payload != payload):
                raise DomainError(
                    "breakthrough_write_rejected", "direct breakthrough effects event was not saved",
                    {"reason": "breakthrough_write_rejected", "subject": "domain_outbox"},
                )
            return replace(result, message=payload["message"], effects_event_id=self.event_id(operation_id))

    @staticmethod
    def _columns(uow: DatabaseUnitOfWork, table: str) -> set[str]:
        return {
            str(row["name"]).casefold()
            for row in uow.query_all(f'PRAGMA main.table_info("{table}")')
        }

    @classmethod
    def _schema_ready(cls, uow: DatabaseUnitOfWork) -> bool:
        table = uow.query_one(
            "SELECT 1 AS present FROM sqlite_master WHERE type='table' AND name=?",
            (cls.OPERATION_TABLE,),
        )
        return (
            table is not None
            and {
                "operation_id", "user_id", "outcome", "from_level", "to_level",
                "exp_loss", "payload",
            }.issubset(cls._columns(uow, cls.OPERATION_TABLE))
            and cls.PLAYER_COLUMNS.issubset(cls._columns(uow, "user_xiuxian"))
        )

    @staticmethod
    def _result(
        status: str,
        user_id: str,
        outcome: str = "",
        from_level: str = "",
        to_level: str = "",
        exp_loss: int = 0,
        *,
        reason: str = "",
        subject: str = "",
    ) -> BaseDirectBreakthroughResult:
        return BaseDirectBreakthroughResult(
            status, str(user_id), str(outcome), str(from_level), str(to_level), int(exp_loss),
            reason=reason, subject=subject,
        )

    def apply(
        self,
        operation_id: str,
        user_id: str,
        outcome: str,
        expected_level: str,
        target_level: str,
        expected_exp: int,
        expected_hp: int,
        expected_mp: int,
        expected_rate: int,
        *,
        exp_loss: int = 0,
        new_hp: int = 0,
        new_mp: int = 0,
        new_rate: int = 0,
        root_rate: float = 0.0,
        level_spend: float = 0.0,
        occurred_at: datetime | str | None = None,
        _uow: DatabaseUnitOfWork | None = None,
    ) -> BaseDirectBreakthroughResult:
        operation_id = str(operation_id).strip()
        user_id = str(user_id).strip()
        outcome = str(outcome).strip().casefold()
        expected_level, target_level = str(expected_level), str(target_level)
        if not operation_id or not user_id or outcome not in {"success", "failure"}:
            return self._result("invalid", user_id, outcome)
        try:
            expected_exp = int(expected_exp)
            expected_hp = int(expected_hp)
            expected_mp = int(expected_mp)
            expected_rate = int(expected_rate)
            exp_loss = max(int(exp_loss), 0)
            new_hp, new_mp, new_rate = int(new_hp), int(new_mp), int(new_rate)
            root_rate, level_spend = float(root_rate), float(level_spend)
        except (TypeError, ValueError, OverflowError):
            return self._result("invalid", user_id, outcome)
        if not math.isfinite(root_rate) or not math.isfinite(level_spend):
            return self._result("invalid", user_id, outcome)
        if outcome == "success" and (not target_level or root_rate <= 0 or level_spend <= 0):
            return self._result("invalid", user_id, outcome)

        payload = json.dumps(
            [
                user_id, outcome, expected_level, target_level, expected_exp,
                expected_hp, expected_mp, expected_rate, exp_loss, new_hp,
                new_mp, new_rate, root_rate, level_spend,
            ],
            ensure_ascii=True,
            separators=(",", ":"),
        )
        if not self.database.is_file():
            return self._result("schema_missing", user_id, outcome)

        with (nullcontext(_uow) if _uow is not None else DatabaseUnitOfWork(self.database, immediate=True)) as uow:
            if not self._schema_ready(uow):
                return self._result("schema_missing", user_id, outcome)
            previous = uow.query_one(
                f"SELECT user_id,outcome,from_level,to_level,exp_loss,payload "
                f"FROM {self.OPERATION_TABLE} WHERE operation_id=?",
                (operation_id,),
            )
            if previous is not None:
                if str(previous["user_id"]) != user_id:
                    return self._result("operation_conflict", user_id, outcome)
                old_payload = str(previous["payload"] or "")
                if old_payload and old_payload != payload:
                    return self._result("operation_conflict", user_id, outcome)
                return self._result(
                    "duplicate",
                    user_id,
                    str(previous["outcome"]),
                    str(previous["from_level"]),
                    str(previous["to_level"]),
                    as_int_like(previous["exp_loss"]),
                )

            event_time = occurred_at or self.clock.now().astimezone().replace(tzinfo=None)

            row = uow.query_one(
                "SELECT rowid AS _rowid,level,exp,hp,mp,level_up_rate "
                "FROM user_xiuxian WHERE user_id=? ORDER BY rowid ASC LIMIT 1",
                (user_id,),
            )
            if row is None:
                return self._result("user_missing", user_id, outcome)
            if (
                str(row["level"] or "") != expected_level
                or as_int_like(row["exp"]) != expected_exp
                or as_int_like(row["hp"]) != expected_hp
                or as_int_like(row["mp"]) != expected_mp
                or as_int_like(row["level_up_rate"]) != expected_rate
            ):
                current_level = str(row["level"] or "")
                return _reason_replace(self._result("state_changed", user_id, outcome, current_level, current_level), reason=first_difference((str(row["level"] or ""), *(as_int_like(row[k]) for k in ("exp","hp","mp","level_up_rate"))), (expected_level, expected_exp, expected_hp, expected_mp, expected_rate), ("level_changed","exp_changed","hp_changed","mp_changed","breakthrough_rate_changed")), subject="")

            occurred_value: Any = event_time
            if outcome == "failure":
                changed = uow.execute(
                    "UPDATE user_xiuxian SET "
                    "exp=xiuxian_int_nonneg(xiuxian_int_sub(COALESCE(exp,0),?,'exp','actor')),"
                    "hp=?,mp=?,level_up_rate=?,level_up_cd=? "
                    "WHERE rowid=? AND user_id=?",
                    (
                        str(exp_loss), str(new_hp), str(new_mp), str(new_rate), occurred_value,
                        row["_rowid"], user_id,
                    ),
                )
            else:
                changed = uow.execute(
                    "UPDATE user_xiuxian SET level=?,power=ROUND(exp*?*?,0),"
                    "level_up_cd=?,level_up_rate=0,hp=exp/2,mp=exp,atk=exp/10 "
                    "WHERE rowid=? AND user_id=?",
                    (
                        target_level, root_rate, level_spend, occurred_value,
                        row["_rowid"], user_id,
                    ),
                )
            if changed.rowcount != 1:
                return _reason_replace(self._result("state_changed", user_id, outcome), reason="breakthrough_write_rejected", subject="")

            saved_operation = uow.execute(
                f"INSERT INTO {self.OPERATION_TABLE} "
                "(operation_id,user_id,outcome,from_level,to_level,exp_loss,payload) "
                "VALUES(?,?,?,?,?,?,?)",
                (
                    operation_id, user_id, outcome, expected_level, target_level,
                    str(exp_loss), payload,
                ),
            )
            if saved_operation.rowcount != 1:
                raise DomainError(
                    "breakthrough_write_rejected", "direct breakthrough operation was not saved",
                    {"reason": "breakthrough_write_rejected", "subject": "operation"},
                )
            return self._result("applied", user_id, outcome, expected_level, target_level, exp_loss)


__all__ = ["BaseDirectBreakthroughResult", "BaseDirectBreakthroughSqlRepository"]
