from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping

from ...infrastructure.clock import SystemClock
from ...infrastructure.database import DatabaseUnitOfWork
from ...core.errors import DomainError
from ...core.numeric import require_exact_integer
from .claim_support import claim_integer, claim_write_failed, decode_claim_request, grant_assets, receipt_values, require_claim_write, write_receipt


@dataclass(frozen=True)
class ActivityPassClaimResult:
    status: str
    rewards: tuple[tuple[int, str, str], ...] = ()
    reason: str = ""
    subject: str = ""
    message: str = ""

    @property
    def succeeded(self) -> bool:
        return self.status in {"applied", "duplicate"}


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=True, separators=(",", ":"))


class ActivityPassClaimRepository:
    """Grant pass rewards in game_db and retry the legacy claim projection."""

    def __init__(self, game_database: str | Path, activity_database: str | Path, *, clock: Any | None = None) -> None:
        self.game_database = str(game_database)
        self.activity_database = str(activity_database)
        self.clock = clock or SystemClock()

    @staticmethod
    def _assert_schema(uow: DatabaseUnitOfWork) -> None:
        required = {
            "activity_pass_reward_claim_operations": {
                "operation_id", "payload", "request_json", "result_json", "result_status", "status", "updated_at",
            },
            "activity_pass_reward_claim_reservations": {
                "activity_key", "user_id", "level", "operation_id",
            },
        }
        for table, columns in required.items():
            actual = {str(row["name"]) for row in uow.query_all(f"PRAGMA table_info({table})")}
            if not columns.issubset(actual):
                raise RuntimeError(f"activity_reward.006 schema_missing: {table}")

    def assert_schema_ready(self) -> None:
        with DatabaseUnitOfWork(self.game_database, read_only=True) as uow:
            self._assert_schema(uow)

    @staticmethod
    def _normalize(
        operation_id: str,
        user_id: str,
        activity_key: str,
        current_level: int,
        rewards: Any,
        max_goods_num: int,
    ) -> tuple[str, dict[str, Any]]:
        operation_id, user_id, activity_key = map(str, (operation_id, user_id, activity_key))
        current_level = claim_integer(current_level, "current_level")
        max_goods_num = claim_integer(max_goods_num, "max_goods_num")
        if not isinstance(rewards, (list, tuple)):
            raise DomainError("activity_reward_request_invalid", "战令奖励列表无效。", {"subject": "rewards"})
        stone = 0
        items: dict[int, dict[str, Any]] = {}
        levels = []
        seen = set()
        for raw in rewards:
            if not isinstance(raw, Mapping):
                raise DomainError("activity_reward_request_invalid", "战令奖励字段无效。", {"subject": "rewards"})
            level = claim_integer(raw.get("level"), "reward.level", 1)
            if level <= 0 or level in seen or level > current_level:
                raise ValueError("reward levels must be unique and claimable")
            seen.add(level)
            name = str(raw.get("name") or "等级奖励")
            reward_text = str(raw.get("reward") or "")
            reward_items = []
            for raw_item in raw.get("reward_items") or ():
                if not isinstance(raw_item, Mapping):
                    raise DomainError("activity_reward_request_invalid", "战令物品字段无效。", {"subject": "reward_items"})
                item = dict(raw_item)
                quantity = claim_integer(item.get("quantity", 0), "reward.quantity", 1)
                if quantity <= 0:
                    raise ValueError("reward quantity must be positive")
                if str(item.get("type")) == "stone":
                    stone += quantity
                    reward_items.append({"type": "stone", "quantity": quantity})
                    continue
                item_id = claim_integer(item.get("id", 0), "reward.id", 1)
                item_name = str(item.get("name") or "")
                item_type = str(item.get("type") or "")
                if item_type in {"辅修功法", "神通", "功法", "身法", "瞳术"}:
                    item_type = "技能"
                elif item_type in {"法器", "防具"}:
                    item_type = "装备"
                if item_id <= 0 or not item_name or not item_type:
                    raise ValueError("complete activity pass item rewards are required")
                metadata = (item_name, item_type)
                existing = items.get(item_id)
                if existing is not None and (existing["name"], existing["type"]) != metadata:
                    raise ValueError("conflicting reward metadata")
                if existing is None:
                    existing = {"id": item_id, "name": item_name, "type": item_type, "quantity": 0}
                    items[item_id] = existing
                existing["quantity"] += quantity
                reward_items.append({
                    "id": item_id, "name": item_name, "type": item_type, "quantity": quantity,
                })
            levels.append({
                "level": level, "name": name, "reward": reward_text, "reward_items": reward_items,
            })
        levels.sort(key=lambda row: row["level"])
        if not operation_id.strip() or not user_id.strip() or not activity_key or not levels or max_goods_num < 0:
            raise ValueError("valid activity pass claim is required")
        item_rows = [items[key] for key in sorted(items)]
        rewards_result = [[row["level"], row["name"], row["reward"]] for row in levels]
        payload = _json([
            user_id, activity_key, current_level, rewards_result, stone,
            [[item["id"], item["name"], item["type"], item["quantity"]] for item in item_rows],
            max_goods_num,
        ])
        request = {
            "user_id": user_id,
            "activity_key": activity_key,
            "current_level": current_level,
            "levels": levels,
            "stone": stone,
            "items": item_rows,
            "max_goods_num": max_goods_num,
            "rewards": rewards_result,
        }
        return payload, request

    @staticmethod
    def _decode(row: Mapping[str, Any], *, replay: bool = False) -> ActivityPassClaimResult:
        return ActivityPassClaimResult(*receipt_values(row, 3, replay=replay))

    def _read_request(self, row: Mapping[str, Any]) -> dict[str, Any]:
        return decode_claim_request(row, "pass", self._normalize)

    def get_result(
        self,
        operation_id: str,
        user_id: str | None = None,
        *,
        payload: str | None = None,
        request: Mapping[str, Any] | None = None,
    ) -> ActivityPassClaimResult | None:
        operation_id = str(operation_id).strip()
        if not operation_id:
            raise ValueError("operation_id is required")
        with DatabaseUnitOfWork(self.game_database, read_only=True) as uow:
            self._assert_schema(uow)
            row = uow.query_one(
                "SELECT payload,request_json,result_json,result_status,status "
                "FROM activity_pass_reward_claim_operations WHERE operation_id=?",
                (operation_id,),
            )
            if row is None:
                return None
            saved = self._read_request(row)
            if user_id is not None and str(saved["user_id"]) != str(user_id):
                return ActivityPassClaimResult("operation_conflict")
            if payload is not None and str(row["payload"]) != payload:
                return ActivityPassClaimResult("operation_conflict")
            if request is not None and saved != request:
                return ActivityPassClaimResult("operation_conflict")
            if row["status"] not in {"applied", "rejected"}:
                return None
            return self._decode(row, replay=True)

    def pending_status(self, operation_id: str, user_id: str | None = None) -> str | None:
        operation_id = str(operation_id).strip()
        if not operation_id:
            raise ValueError("operation_id is required")
        with DatabaseUnitOfWork(self.game_database, read_only=True) as uow:
            self._assert_schema(uow)
            row = uow.query_one(
                "SELECT payload,request_json,status FROM activity_pass_reward_claim_operations WHERE operation_id=?",
                (operation_id,),
            )
            if row is None:
                return None
            request = self._read_request(row)
            if user_id is not None and str(request["user_id"]) != str(user_id):
                return "operation_conflict"
            status = str(row["status"])
            return status if status in {"started", "granted"} else None

    def validate_claim(self, operation_id, user_id, activity_key, current_level, rewards, max_goods_num) -> str:
        return self._normalize(operation_id, user_id, activity_key, current_level, rewards, max_goods_num)[0]

    def prepare_operation(self, uow, operation_id, user_id, activity_key, current_level, rewards, max_goods_num):
        payload, request = self._normalize(
            operation_id, user_id, activity_key, current_level, rewards, max_goods_num
        )
        self._assert_schema(uow)
        operation_id = str(operation_id)
        operation = uow.query_one(
            "SELECT payload,request_json,result_json,result_status,status "
            "FROM activity_pass_reward_claim_operations WHERE operation_id=?",
            (operation_id,),
        )
        status = "started"
        if operation is not None:
            status = str(operation["status"])
            saved = self._read_request(operation)
            if str(operation["payload"]) != payload or saved != request:
                return ActivityPassClaimResult("operation_conflict"), False
            if status in {"started", "granted"}:
                saved = self._read_request(operation)
                if (str(saved["user_id"]), str(saved["activity_key"])) != (str(user_id), str(activity_key)):
                    return ActivityPassClaimResult("operation_conflict"), False
                request = saved
            elif str(operation["payload"]) != payload:
                return ActivityPassClaimResult("operation_conflict"), False
            else:
                return self._decode(operation, replay=True), False
            if status not in {"started", "granted"}:
                return self._decode(operation, replay=True), False
            if str(operation["payload"]) != payload and status not in {"started", "granted"}:
                return ActivityPassClaimResult("operation_conflict"), False
        else:
            require_claim_write(uow.execute(
                "INSERT INTO activity_pass_reward_claim_operations"
                "(operation_id,payload,request_json,result_json,result_status,status) "
                "VALUES(?,?,?,'[]','started','started')",
                (operation_id, payload, _json(request)),
            ), "operation")
            saved = uow.query_one("SELECT payload,request_json,status FROM activity_pass_reward_claim_operations WHERE operation_id=?", (operation_id,))
            if saved is None or saved["payload"] != payload or self._read_request(saved) != request or saved["status"] != "started":
                claim_write_failed("operation")
        for level in request["levels"] if status == "started" else ():
            identity = (request["activity_key"], request["user_id"], int(level["level"]))
            uow.execute(
                "INSERT OR IGNORE INTO activity_pass_reward_claim_reservations"
                "(activity_key,user_id,level,operation_id) VALUES(?,?,?,?)",
                (*identity, operation_id),
            )
            owner = uow.query_one(
                "SELECT operation_id FROM activity_pass_reward_claim_reservations "
                "WHERE activity_key=? AND user_id=? AND level=?",
                identity,
            )
            if owner is None or str(owner["operation_id"]) != operation_id:
                return self._reject(uow, operation_id, "claim_in_progress"), False
        return None, operation is None

    @staticmethod
    def _reject(uow, operation_id: str, status: str, *, reason="", subject="", message="") -> ActivityPassClaimResult:
        result = ActivityPassClaimResult(status, reason=reason or status, subject=subject, message=message)
        write_receipt(uow, "pass", operation_id, "started", "rejected", result)
        uow.execute(
            "DELETE FROM activity_pass_reward_claim_reservations WHERE operation_id=?",
            (operation_id,),
        )
        if uow.query_one("SELECT 1 AS present FROM activity_pass_reward_claim_reservations WHERE operation_id=?", (operation_id,)):
            claim_write_failed("reservation")
        return result

    def _legacy_claimable(self, request: Mapping[str, Any]) -> ActivityPassClaimResult | None:
        with DatabaseUnitOfWork(self.activity_database, read_only=True) as uow:
            balances = uow.query_all(
                "SELECT level FROM activity_pass_balance WHERE activity_key=? AND user_id=?",
                (request["activity_key"], request["user_id"]),
            )
            required = max(reward["level"] for reward in request["levels"])
            subject = f"pass:{required}"
            if not balances:
                return ActivityPassClaimResult("state_changed", reason="activity_pass_progress_missing", subject=subject, message="战令等级记录不存在。")
            if len(balances) != 1:
                raise DomainError("activity_pass_progress_duplicate", "战令等级记录重复。", {"subject": subject})
            level = require_exact_integer(balances[0]["level"] or 0, field="level", subject=subject)
            if level < required:
                return ActivityPassClaimResult("state_changed", reason="activity_pass_level_not_reached", subject=subject,
                                               message=f"战令奖励需要等级{required}，当前等级{level}。")
            for reward in request["levels"]:
                claimed = uow.query_one(
                    "SELECT 1 AS present FROM activity_pass_reward_claim "
                    "WHERE activity_key=? AND user_id=? AND level=?",
                    (request["activity_key"], request["user_id"], int(reward["level"])),
                )
                if claimed is not None:
                    return ActivityPassClaimResult("state_changed", reason="already_claimed", subject=f"pass:{reward['level']}",
                                                   message=f"战令{reward['level']}级奖励已领取。")
        return None

    def claim(
        self,
        operation_id: str,
        user_id: str,
        activity_key: str,
        current_level: int,
        rewards: Any,
        max_goods_num: int,
        *,
        newly_prepared: bool = False,
    ) -> ActivityPassClaimResult:
        operation_id = str(operation_id).strip()
        payload, request = self._normalize(
            operation_id, user_id, activity_key, current_level, rewards, max_goods_num
        )
        with DatabaseUnitOfWork(self.game_database, immediate=True) as uow:
            self._assert_schema(uow)
            operation = uow.query_one(
                "SELECT payload,request_json,result_json,result_status,status "
                "FROM activity_pass_reward_claim_operations WHERE operation_id=?",
                (operation_id,),
            )
            created = operation is None or newly_prepared
            if operation is not None and (str(operation["payload"]) != payload or self._read_request(operation) != request):
                return ActivityPassClaimResult("operation_conflict")
            if operation is None:
                require_claim_write(uow.execute(
                    "INSERT INTO activity_pass_reward_claim_operations"
                    "(operation_id,payload,request_json,result_json,result_status,status) "
                    "VALUES(?,?,?,'[]','started','started')",
                    (operation_id, payload, _json(request)),
                ), "operation")
                operation = uow.query_one(
                    "SELECT payload,request_json,result_json,result_status,status "
                    "FROM activity_pass_reward_claim_operations WHERE operation_id=?",
                    (operation_id,),
                )
            elif str(operation["status"]) in {"started", "granted"}:
                request = self._read_request(operation)
                payload = str(operation["payload"])
            elif str(operation["payload"]) != payload:
                return ActivityPassClaimResult("operation_conflict")
            elif str(operation["status"]) in {"applied", "rejected"}:
                return self._decode(operation, replay=True)
            status = str(operation["status"])
        if status == "started":
            refusal = self._legacy_claimable(request)
            if refusal is not None:
                with DatabaseUnitOfWork(self.game_database, immediate=True) as uow:
                    current = uow.query_one("SELECT result_json,result_status,status FROM activity_pass_reward_claim_operations WHERE operation_id=?", (operation_id,))
                    if current is not None and current["status"] != "started":
                        return self._decode(current, replay=True)
                    return self._reject(uow, operation_id, refusal.status, reason=refusal.reason, subject=refusal.subject, message=refusal.message)
            with DatabaseUnitOfWork(self.game_database, immediate=True) as uow:
                operation = uow.query_one(
                    "SELECT status FROM activity_pass_reward_claim_operations WHERE operation_id=?",
                    (operation_id,),
                )
                if operation is None:
                    raise RuntimeError("activity pass claim operation is missing")
                if operation["status"] == "started":
                    now = self.clock.now().isoformat()
                    assets = grant_assets(uow, request, now)
                    if isinstance(assets, tuple):
                        code, subject, message = assets
                        return self._reject(uow, operation_id, code, subject=subject, message=message)
                    result = ActivityPassClaimResult("applied", tuple(tuple(row) for row in request["rewards"]))
                    write_receipt(uow, "pass", operation_id, "started", "granted", result)
                    assets.verify(uow)
                    status = "granted"
                else:
                    status = str(operation["status"])

        if status == "granted":
            with DatabaseUnitOfWork(self.game_database, read_only=True) as uow:
                granted = uow.query_one("SELECT result_json,result_status,status FROM activity_pass_reward_claim_operations WHERE operation_id=?", (operation_id,))
                self._decode(granted)
            self._finalize_legacy_state(request)
            with DatabaseUnitOfWork(self.game_database, immediate=True) as uow:
                current = uow.query_one("SELECT result_json,result_status,status FROM activity_pass_reward_claim_operations WHERE operation_id=?", (operation_id,))
                result = self._decode(current)
                if current["status"] == "granted":
                    write_receipt(uow, "pass", operation_id, "granted", "applied", result)
        with DatabaseUnitOfWork(self.game_database, read_only=True) as uow:
            final = uow.query_one(
                "SELECT result_json,result_status,status FROM activity_pass_reward_claim_operations WHERE operation_id=?",
                (operation_id,),
            )
        if final is None:
            raise RuntimeError("activity pass claim operation disappeared")
        return self._decode(final, replay=not created and final["status"] == "applied")

    def reconcile(self, operation_id: str) -> ActivityPassClaimResult:
        with DatabaseUnitOfWork(self.game_database, read_only=True) as uow:
            self._assert_schema(uow)
            row = uow.query_one(
                "SELECT payload,request_json FROM activity_pass_reward_claim_operations WHERE operation_id=?",
                (str(operation_id),),
            )
        if row is None:
            raise RuntimeError("activity pass claim operation is missing")
        request = self._read_request(row)
        rewards = tuple(request["levels"])
        return self.claim(
            str(operation_id), request["user_id"], request["activity_key"],
            request["current_level"], rewards, request["max_goods_num"],
        )

    def _finalize_legacy_state(self, request: Mapping[str, Any]) -> None:
        now = self.clock.now().isoformat()
        levels = [int(row["level"]) for row in request["levels"]]
        with DatabaseUnitOfWork(self.activity_database, immediate=True) as uow:
            existing = uow.query_all(
                "SELECT level FROM activity_pass_reward_claim WHERE activity_key=? AND user_id=? "
                f"AND level IN ({','.join('?' for _ in levels)})",
                (request["activity_key"], request["user_id"], *levels),
            )
            existing_levels = {int(row["level"]) for row in existing}
            if existing_levels and existing_levels != set(levels):
                raise RuntimeError("activity pass claim projection is partially committed")
            for level in levels:
                if level in existing_levels:
                    continue
                require_claim_write(uow.execute(
                    "INSERT INTO activity_pass_reward_claim(activity_key,user_id,level,create_time) "
                    "VALUES(?,?,?,?)",
                    (request["activity_key"], request["user_id"], level, now),
                ), f"pass:{level}:projection")
            saved = uow.query_all("SELECT level FROM activity_pass_reward_claim WHERE activity_key=? AND user_id=? "
                                  f"AND level IN ({','.join('?' for _ in levels)})", (request["activity_key"], request["user_id"], *levels))
            if len(saved) != len(levels) or {row["level"] for row in saved} != set(levels):
                claim_write_failed("pass:projection")


__all__ = ["ActivityPassClaimRepository", "ActivityPassClaimResult"]
