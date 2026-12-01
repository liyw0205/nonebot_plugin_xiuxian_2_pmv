from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Mapping

from ...infrastructure.database import DatabaseUnitOfWork
from .write_verification import changed, reject, verify


@dataclass(frozen=True)
class WorkItemUseResult:
    status: str
    action: str | None = None
    item_remaining: int = 0
    result_snapshot: dict | None = None
    reason: str = ""
    subject: str = ""
    expected_work: dict | None = None

    @property
    def succeeded(self) -> bool:
        return self.status in {"applied", "duplicate"}


class WorkItemUseSqlRepository:
    """Atomically apply work-item effects and preserve their operation result."""

    def __init__(self, database: str | Path) -> None:
        self.database = str(database)

    def get_result(self, operation_id: str, user_id: str, item_id: int, action: str) -> WorkItemUseResult | None:
        if not Path(self.database).is_file():
            return None
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            if uow.query_one("SELECT name FROM sqlite_master WHERE type='table' AND name='work_item_use_operations'") is None:
                return None
            previous = uow.query_one("SELECT payload,action,item_remaining,result_snapshot FROM work_item_use_operations WHERE operation_id=?", (str(operation_id),))
            if previous is None:
                return None
            payload = json.loads(previous["payload"])
            if (not isinstance(payload, list) or len(payload) != 6 or payload[0] != str(user_id)
                    or payload[1] != int(item_id) or payload[3] != action or previous["action"] != action):
                return WorkItemUseResult("operation_conflict", reason="operation_conflict", subject="receipt")
            return WorkItemUseResult("duplicate", action, int(previous["item_remaining"]),
                                    json.loads(previous["result_snapshot"]), expected_work=dict(payload[4]))

    @staticmethod
    def _sync_active_snapshot(uow, user_id, expected, accelerated_at):
        if uow.query_one("SELECT name FROM sqlite_master WHERE type='table' AND name='work_active_snapshots'") is None:
            return None
        row = uow.query_one("SELECT snapshot FROM work_active_snapshots WHERE user_id=?", (user_id,))
        if row is None:
            return None
        snapshot = json.loads(row["snapshot"])
        if (not isinstance(snapshot, dict) or int(snapshot.get("status", 0)) != 2
                or str(snapshot.get("scheduled_time") or "") != str(expected.get("scheduled_time") or "")
                or str(snapshot.get("create_time") or "") not in {
                    str(expected.get("create_time") or ""), str(accelerated_at)}):
            reject("item", "active_snapshot")
        snapshot["create_time"] = str(accelerated_at)
        encoded = json.dumps(snapshot, ensure_ascii=True, sort_keys=True)
        changed(uow.execute("UPDATE work_active_snapshots SET snapshot=?,updated_at=? WHERE user_id=? AND snapshot=?",
                            (encoded, str(accelerated_at), user_id, row["snapshot"])), "item", "active_snapshot")
        return dict(snapshot=encoded, updated_at=str(accelerated_at))

    def resume_acceleration(self, operation_id: str, user_id: str, item_id: int) -> WorkItemUseResult:
        previous = self.get_result(operation_id, user_id, item_id, "accelerate")
        if previous is None:
            return WorkItemUseResult("operation_conflict", reason="operation_conflict", subject="receipt")
        if not previous.succeeded:
            return previous
        expected = previous.expected_work or {}
        accelerated_at = str(previous.result_snapshot["accelerated_at"])
        with DatabaseUnitOfWork(self.database, immediate=True) as uow:
            work = uow.query_one("SELECT type,create_time,scheduled_time FROM user_cd WHERE user_id=?", (user_id,))
            if (work is None or int(work["type"] or 0) != 2 or str(work["create_time"]) != accelerated_at
                    or str(work["scheduled_time"] or "") != str(expected.get("scheduled_time") or "")):
                return WorkItemUseResult("state_changed", reason="work_state_changed", subject="cooldown")
            inventory = uow.query_one("SELECT goods_num,bind_num FROM back WHERE user_id=? AND goods_id=?", (user_id, item_id))
            projection = self._sync_active_snapshot(uow, user_id, expected, accelerated_at)
            if projection is not None:
                verify(uow, "work_active_snapshots", "user_id", user_id, projection, "item", "active_snapshot")
            verify(uow, "user_cd", "user_id", user_id, dict(work), "item", "cooldown")
            if uow.query_one("SELECT goods_num,bind_num FROM back WHERE user_id=? AND goods_id=?", (user_id, item_id)) != inventory:
                reject("item", "inventory")
        return previous

    def accelerate(
        self,
        operation_id: str,
        user_id: str,
        item_id: int,
        expected_item_count: int,
        expected_work: Mapping[str, object],
        accelerated_at: str,
    ) -> WorkItemUseResult:
        return self._apply(
            operation_id,
            user_id,
            item_id,
            expected_item_count,
            "accelerate",
            dict(expected_work),
            {"accelerated_at": str(accelerated_at)},
        )

    def capture(
        self,
        operation_id: str,
        user_id: str,
        item_id: int,
        expected_item_count: int,
        expected_work_type: int,
        new_offer: Mapping[str, object],
        reward_multiplier: int | None = None,
    ) -> WorkItemUseResult:
        result: dict[str, object] = {"offer": dict(new_offer)}
        if reward_multiplier is not None:
            result["reward_multiplier"] = int(reward_multiplier)
        return self._apply(
            operation_id,
            user_id,
            item_id,
            expected_item_count,
            "capture",
            {"type": int(expected_work_type)},
            result,
        )

    def _apply(
        self,
        operation_id: str,
        user_id: str,
        item_id: int,
        expected_item_count: int,
        action: str,
        expected: Mapping[str, object],
        result: Mapping[str, object],
    ) -> WorkItemUseResult:
        operation_id = str(operation_id).strip()
        user_id = str(user_id)
        item_id = int(item_id)
        expected_item_count = int(expected_item_count)
        expected = dict(expected)
        result = dict(result)
        if action not in {"accelerate", "capture"}:
            raise ValueError("unsupported work item action")
        if not operation_id or expected_item_count <= 0:
            raise ValueError("valid operation and item snapshot are required")

        payload = json.dumps(
            [user_id, item_id, expected_item_count, action, expected, result],
            ensure_ascii=True,
            sort_keys=True,
            separators=(",", ":"),
            default=str,
        )
        result_json = json.dumps(result, ensure_ascii=True, sort_keys=True, separators=(",", ":"))

        with DatabaseUnitOfWork(self.database, immediate=True) as uow:
            previous = uow.query_one(
                "SELECT payload,action,item_remaining,result_snapshot "
                "FROM work_item_use_operations WHERE operation_id=?",
                (operation_id,),
            )
            if previous is not None:
                if not self._payload_matches(previous["payload"], payload, action):
                    return WorkItemUseResult("operation_conflict", reason="operation_conflict", subject="receipt")
                return WorkItemUseResult(
                    "duplicate",
                    str(previous["action"]),
                    int(previous["item_remaining"]),
                    json.loads(str(previous["result_snapshot"])),
                )

            item = uow.query_one(
                "SELECT COALESCE(goods_num,0) AS goods_num,COALESCE(bind_num,0) AS bind_num "
                "FROM back WHERE user_id=? AND goods_id=?",
                (user_id, item_id),
            )
            work = uow.query_one(
                "SELECT COALESCE(type,0) AS type,create_time,scheduled_time "
                "FROM user_cd WHERE user_id=?",
                (user_id,),
            )
            if work is None:
                return WorkItemUseResult("user_missing", reason="user_missing", subject="actor")
            if item is None or int(item["goods_num"] or 0) < 1:
                return WorkItemUseResult("item_missing", reason="item_missing", subject=f"item:{item_id}")
            if int(item["goods_num"]) != expected_item_count:
                return WorkItemUseResult("state_changed", reason="work_item_inventory_count_changed", subject=f"item:{item_id}")

            active_projection = None
            if action == "accelerate":
                actual_work = {
                    "type": int(work["type"]),
                    "create_time": str(work["create_time"]),
                    "scheduled_time": str(work["scheduled_time"]),
                }
                normalized_expected = {
                    "type": int(expected.get("type", 0)),
                    "create_time": str(expected.get("create_time")),
                    "scheduled_time": str(expected.get("scheduled_time")),
                }
                if actual_work != normalized_expected or actual_work["type"] != 2:
                    return WorkItemUseResult("state_changed", reason="work_state_changed", subject="cooldown")

                updated_work = uow.execute(
                    "UPDATE user_cd SET create_time=? WHERE user_id=? AND type=2 "
                    "AND create_time=? AND scheduled_time=?",
                    (
                        result["accelerated_at"],
                        user_id,
                        work["create_time"],
                        work["scheduled_time"],
                    ),
                )
                changed(updated_work, "item", "cooldown")
                active_projection = self._sync_active_snapshot(uow, user_id, expected, result["accelerated_at"])
            else:
                if int(work["type"]) != int(expected["type"]) or int(work["type"]) != 0:
                    return WorkItemUseResult("state_changed", reason="work_state_changed", subject="cooldown")
                offer = dict(result["offer"])
                changed(uow.execute(
                    "INSERT INTO work_offer_snapshots(user_id,snapshot,updated_at) VALUES(?,?,?) "
                    "ON CONFLICT(user_id) DO UPDATE SET snapshot=excluded.snapshot,updated_at=excluded.updated_at",
                    (
                        user_id,
                        json.dumps(offer, ensure_ascii=True, sort_keys=True),
                        str(offer.get("refresh_time", "")),
                    ),
                ), "item", "offer_snapshot")

            remaining = expected_item_count - 1
            bind_remaining = min(max(0, int(item["bind_num"] or 0) - 1), remaining)
            updated_item = uow.execute(
                "UPDATE back SET goods_num=?,bind_num=? "
                "WHERE user_id=? AND goods_id=? AND goods_num=?",
                (remaining, bind_remaining, user_id, item_id, expected_item_count),
            )
            changed(updated_item, "item", "inventory")

            changed(uow.execute(
                "INSERT INTO work_item_use_operations "
                "(operation_id,payload,action,item_remaining,result_snapshot) "
                "VALUES(?,?,?,?,?)",
                (operation_id, payload, action, remaining, result_json),
            ), "item", "receipt")
            saved_item = uow.query_one("SELECT goods_num,bind_num FROM back WHERE user_id=? AND goods_id=?", (user_id, item_id))
            if saved_item is None or any(saved_item[field] not in (value, str(value)) for field, value in (
                    ("goods_num", remaining), ("bind_num", bind_remaining))):
                reject("item", "inventory")
            if action == "accelerate":
                verify(uow, "user_cd", "user_id", user_id,
                       dict(type=2, create_time=result["accelerated_at"], scheduled_time=work["scheduled_time"]), "item", "cooldown")
                if active_projection is not None:
                    verify(uow, "work_active_snapshots", "user_id", user_id, active_projection, "item", "active_snapshot")
            else:
                verify(uow, "work_offer_snapshots", "user_id", user_id,
                       dict(snapshot=json.dumps(offer, ensure_ascii=True, sort_keys=True), updated_at=str(offer.get("refresh_time", ""))),
                       "item", "offer_snapshot")
            verify(uow, "work_item_use_operations", "operation_id", operation_id,
                   dict(payload=payload, action=action, item_remaining=remaining, result_snapshot=result_json), "item", "receipt")
            return WorkItemUseResult("applied", action, remaining, result)

    @staticmethod
    def _payload_matches(stored: object, expected: str, action: str) -> bool:
        if action != "capture":
            return str(stored) == expected
        try:
            previous = json.loads(str(stored))
            current = json.loads(expected)
        except (TypeError, ValueError):
            return False
        return isinstance(previous, list) and isinstance(current, list) and previous[:5] == current[:5]


__all__ = ["WorkItemUseResult", "WorkItemUseSqlRepository"]
