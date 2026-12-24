from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping

from ...infrastructure.database import DatabaseUnitOfWork
from .write_verification import changed, verify


@dataclass(frozen=True)
class WorkRefreshResult:
    status: str
    remaining_count: int = 0
    offer: dict[str, Any] | None = None
    reason: str = ""
    subject: str = ""

    @property
    def succeeded(self) -> bool:
        return self.status in {"applied", "duplicate"}


class WorkRefreshSqlRepository:
    """Atomically consume a refresh and persist its fixed offer snapshot."""

    def __init__(self, database: str | Path) -> None:
        self.database = Path(database)

    @staticmethod
    def _schema_ready(uow: DatabaseUnitOfWork) -> bool:
        tables = {
            str(row["name"])
            for row in uow.query_all(
                "SELECT name FROM sqlite_master WHERE type='table' "
                "AND name IN ('work_refresh_operations','work_offer_snapshots')"
            )
        }
        return tables == {"work_refresh_operations", "work_offer_snapshots"}

    @staticmethod
    def _payload(user_id: str, force: bool) -> str:
        return json.dumps([user_id, force], ensure_ascii=True, separators=(",", ":"))

    @staticmethod
    def _payload_matches(stored: Any, expected: str) -> bool:
        try:
            return json.loads(str(stored)) == json.loads(expected)
        except (TypeError, ValueError):
            return False

    @staticmethod
    def _clean(value: Any) -> Any:
        if value is None:
            return None
        if isinstance(value, str) and value.strip().lower() in {"", "none", "null"}:
            return None
        return value

    @classmethod
    def _cooldown(cls, row: Mapping[str, Any], *, actual: bool) -> dict[str, Any]:
        if actual:
            return {
                "type": int(row.get("type") or 0),
                "create_time": cls._clean(row.get("create_time")),
                "scheduled_time": cls._clean(row.get("scheduled_time")),
            }
        return {
            "type": int(row.get("type", 0) or 0),
            "create_time": cls._clean(row.get("create_time")),
            "scheduled_time": cls._clean(row.get("scheduled_time")),
        }

    def get_result(self, operation_id: str) -> WorkRefreshResult | None:
        operation_id = str(operation_id).strip()
        if not operation_id:
            return None
        if not self.database.is_file():
            return WorkRefreshResult("schema_missing")
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            if not self._schema_ready(uow):
                return WorkRefreshResult("schema_missing")
            previous = uow.query_one(
                "SELECT remaining_count,offer_snapshot FROM work_refresh_operations "
                "WHERE operation_id=?",
                (operation_id,),
            )
            if previous is None:
                return None
            return WorkRefreshResult(
                "duplicate",
                int(previous["remaining_count"]),
                json.loads(str(previous["offer_snapshot"])),
            )

    def mark_offer_expired(
        self,
        user_id: str,
        expected_offer: Mapping[str, Any],
        updated_at: str,
    ) -> WorkRefreshResult:
        user_id = str(user_id)
        expected_offer = dict(expected_offer)
        if not self.database.is_file():
            return WorkRefreshResult("schema_missing")

        with DatabaseUnitOfWork(self.database, immediate=True) as uow:
            table = uow.query_one(
                "SELECT name FROM sqlite_master WHERE type='table' AND name='work_offer_snapshots'"
            )
            if table is None:
                return WorkRefreshResult("schema_missing")
            row = uow.query_one(
                "SELECT snapshot FROM work_offer_snapshots WHERE user_id=?", (user_id,)
            )
            if row is None:
                return WorkRefreshResult("missing")
            stored_snapshot = str(row["snapshot"])
            current = json.loads(stored_snapshot)
            if not isinstance(current, dict):
                raise ValueError("work offer snapshot must be an object")
            if current != expected_offer:
                return WorkRefreshResult("state_changed", offer=current, reason="work_offer_changed", subject="offer")
            if int(current.get("status", 1) or 0) != 1:
                return WorkRefreshResult("unchanged", offer=current)

            expired = {**current, "status": 0}
            cursor = uow.execute(
                "UPDATE work_offer_snapshots SET snapshot=?,updated_at=? "
                "WHERE user_id=? AND snapshot=?",
                (
                    json.dumps(expired, ensure_ascii=True, sort_keys=True),
                    str(updated_at),
                    user_id,
                    stored_snapshot,
                ),
            )
            changed(cursor, "refresh", "offer_snapshot")
            verify(uow, "work_offer_snapshots", "user_id", user_id,
                   dict(snapshot=json.dumps(expired, ensure_ascii=True, sort_keys=True), updated_at=str(updated_at)),
                   "refresh", "offer_snapshot")
            return WorkRefreshResult("applied", offer=expired)

    def refresh(
        self,
        operation_id: str,
        user_id: str,
        expected_count: int,
        expected_cd: Mapping[str, Any],
        expected_offer: Mapping[str, Any] | None,
        new_offer: Mapping[str, Any],
        force: bool = False,
    ) -> WorkRefreshResult:
        operation_id, user_id = str(operation_id).strip(), str(user_id)
        expected_count, force = int(expected_count), bool(force)
        expected_cd = dict(expected_cd or {})
        expected_offer = dict(expected_offer) if expected_offer else None
        new_offer = dict(new_offer)
        if not self.database.is_file():
            return WorkRefreshResult("schema_missing")

        payload = self._payload(user_id, force)
        offer_json = json.dumps(
            new_offer, ensure_ascii=True, sort_keys=True, separators=(",", ":"), default=str
        )
        with DatabaseUnitOfWork(self.database, immediate=True) as uow:
            if not self._schema_ready(uow):
                return WorkRefreshResult("schema_missing")

            previous = uow.query_one(
                "SELECT payload,remaining_count,offer_snapshot FROM work_refresh_operations "
                "WHERE operation_id=?",
                (operation_id,),
            )
            if previous is not None:
                if not self._payload_matches(previous["payload"], payload):
                    return WorkRefreshResult("operation_conflict", reason="operation_conflict", subject="receipt")
                return WorkRefreshResult(
                    "duplicate",
                    int(previous["remaining_count"]),
                    json.loads(str(previous["offer_snapshot"])),
                )

            user = uow.query_one(
                "SELECT COALESCE(work_num,0) AS work_num FROM user_xiuxian WHERE user_id=?",
                (user_id,),
            )
            cooldown = uow.query_one(
                "SELECT COALESCE(type,0) AS type,create_time,scheduled_time "
                "FROM user_cd WHERE user_id=?",
                (user_id,),
            )
            if user is None or cooldown is None:
                return WorkRefreshResult("user_missing", reason="user_missing", subject="actor")

            actual_cd = self._cooldown(cooldown, actual=True)
            normalized_cd = self._cooldown(expected_cd, actual=False)
            try:
                from ...core.numeric import as_int_like
                actual_count = as_int_like(user["work_num"] or 0)
            except (TypeError, ValueError, OverflowError):
                return WorkRefreshResult("state_changed", reason="work_refresh_count_invalid", subject="actor")
            if actual_count != expected_count:
                return WorkRefreshResult("state_changed", reason="work_refresh_count_changed", subject="actor")
            if actual_cd != normalized_cd or actual_cd["type"] != 0:
                return WorkRefreshResult("state_changed", reason="work_state_changed", subject="cooldown")

            stored = uow.query_one(
                "SELECT snapshot FROM work_offer_snapshots WHERE user_id=?", (user_id,)
            )
            stored_offer = json.loads(str(stored["snapshot"])) if stored else None
            if stored_offer is not None and stored_offer != expected_offer:
                return WorkRefreshResult("state_changed", reason="work_offer_changed", subject="offer")
            if not force and expected_offer and int(expected_offer.get("status", 1)) == 1:
                return WorkRefreshResult("offer_exists", reason="work_offer_exists", subject="offer")

            remaining = expected_count - 1
            cursor = uow.execute(
                "UPDATE user_xiuxian SET work_num=? WHERE user_id=? "
                "AND CAST(COALESCE(work_num,0) AS INTEGER)=?",
                (remaining, user_id, expected_count),
            )
            changed(cursor, "refresh", "count")

            changed(uow.execute(
                "INSERT INTO work_offer_snapshots(user_id,snapshot,updated_at) VALUES(?,?,?) "
                "ON CONFLICT(user_id) DO UPDATE SET snapshot=excluded.snapshot,"
                "updated_at=excluded.updated_at",
                (user_id, offer_json, str(new_offer.get("refresh_time", ""))),
            ), "refresh", "offer_snapshot")
            changed(uow.execute(
                "INSERT INTO work_refresh_operations "
                "(operation_id,payload,remaining_count,offer_snapshot) VALUES(?,?,?,?)",
                (operation_id, payload, remaining, offer_json),
            ), "refresh", "receipt")
            verify(uow, "user_xiuxian", "user_id", user_id, dict(work_num=remaining), "refresh", "count")
            verify(uow, "work_offer_snapshots", "user_id", user_id, dict(snapshot=offer_json), "refresh", "offer_snapshot")
            verify(uow, "work_refresh_operations", "operation_id", operation_id,
                   dict(payload=payload, remaining_count=remaining, offer_snapshot=offer_json), "refresh", "receipt")
            return WorkRefreshResult("applied", remaining, new_offer)


__all__ = ["WorkRefreshResult", "WorkRefreshSqlRepository"]
