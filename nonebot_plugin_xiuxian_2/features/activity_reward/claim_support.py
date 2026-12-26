"""Shared receipt and asset checks for activity reward transactions."""
from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, Mapping

from ...core.errors import DomainError, OperationConflictError
from ...core.numeric import bind_sqlite_param, require_exact_integer
from ...infrastructure.database import DatabaseUnitOfWork


def claim_integer(value: Any, field: str, minimum: int = 0) -> int:
    if isinstance(value, (bool, float)):
        raise DomainError("activity_reward_request_invalid", "奖励请求中的整数无效。", {"subject": field})
    number = require_exact_integer(value, field=field, subject=field)
    if number < minimum:
        raise DomainError("activity_reward_request_invalid", "奖励请求中的整数超出范围。", {"subject": field})
    return number


def require_claim_write(cursor: Any, subject: str) -> None:
    if cursor.rowcount != 1:
        claim_write_failed(subject)


def claim_write_failed(subject: str) -> None:
    raise DomainError("activity_reward_write_rejected", "活动奖励未能保存，请稍后查看本次领取结果。", {"subject": subject})


def receipt_json(result: Any) -> str:
    return json.dumps({
        "version": 1, "rewards": result.rewards, "reason": result.reason,
        "subject": result.subject, "message": result.message,
    }, ensure_ascii=True, separators=(",", ":"))


def receipt_values(row: Mapping[str, Any], width: int, *, replay: bool = False) -> tuple:
    try:
        saved = json.loads(str(row["result_json"]))
        status = str(row["result_status"])
        reason = subject = message = ""
        if isinstance(saved, list):
            rewards = saved
            reason = "legacy_rejection" if status == "state_changed" else ("" if status == "applied" else status)
        elif isinstance(saved, dict) and type(saved.get("version")) is int and saved["version"] == 1:
            rewards = saved["rewards"]
            reason, subject, message = (saved.get(key, "") for key in ("reason", "subject", "message"))
            if any(not isinstance(value, str) for value in (reason, subject, message)):
                raise ValueError("invalid result metadata")
        else:
            raise ValueError("invalid result version")
        if not isinstance(rewards, list) or any(not isinstance(item, list) or len(item) != width for item in rewards):
            raise ValueError("invalid reward rows")
        for reward in rewards:
            if any(not isinstance(value, str) for value in reward[-2:]):
                raise ValueError("invalid reward display")
            if width == 3:
                claim_integer(reward[0], "receipt.level", 1)
        state = str(row["status"])
        if ((state in {"granted", "applied"} and (status != "applied" or not rewards))
                or (state == "rejected" and (status in {"applied", "duplicate"} or rewards))
                or state not in {"granted", "applied", "rejected"}):
            raise ValueError("inconsistent result state")
        return ("duplicate" if replay and status == "applied" else status,
                tuple(tuple(item) for item in rewards), reason, subject, message)
    except (ValueError, KeyError, TypeError, DomainError) as exc:
        raise DomainError("activity_reward_receipt_unreadable", "活动奖励记录无法核对，请查看本次领取结果。", {"subject": "receipt"}) from exc


def decode_claim_request(row: Mapping[str, Any], kind: str, normalize: Any) -> dict[str, Any]:
    try:
        request = json.loads(str(row["request_json"]))
        if not isinstance(request, dict) or any(
            not isinstance(request.get(key), str) or not request[key].strip() for key in ("user_id", "activity_key")
        ):
            raise ValueError("invalid stored identity")
        if kind == "task":
            if request.get("legacy_import") is True and request.get("tasks") == []:
                payload = json.loads(str(row["payload"]))
                if (
                    not isinstance(payload, list)
                    or len(payload) != 6
                    or payload[0] != request["user_id"]
                    or payload[1] != request["activity_key"]
                    or not isinstance(payload[2], list)
                    or type(request.get("max_goods_num")) is not int
                    or request["max_goods_num"] < 0
                    or payload[5] != request["max_goods_num"]
                ):
                    raise ValueError("invalid legacy imported activity task request")
                return request
            tasks = [(task["key"], task["scope_type"], task["scope_key"], task["target"],
                      task["reward_text"], task["rewards"], task["name"]) for task in request["tasks"]]
            payload, expected = normalize("stored", request["user_id"], request["activity_key"],
                                          tasks, request["max_goods_num"])
        elif kind == "pass":
            payload, expected = normalize("stored", request["user_id"], request["activity_key"],
                                          request["current_level"], request["levels"], request["max_goods_num"])
        else:
            raise ValueError("unsupported claim kind")
        if expected != request or row["payload"] != payload:
            raise ValueError("stored request differs from its payload")
        return request
    except (ValueError, KeyError, TypeError, DomainError) as exc:
        raise DomainError("activity_reward_request_unreadable", "活动奖励原请求无法核对，请查询原领取记录。",
                          {"subject": "request"}) from exc


def write_receipt(uow: Any, kind: str, operation_id: str, previous: str, state: str, result: Any) -> None:
    if kind not in {"task", "pass"}:
        raise ValueError("unsupported claim kind")
    table = f"activity_{kind}_reward_claim_operations"
    payload = receipt_json(result)
    require_claim_write(uow.execute(
        f"UPDATE {table} SET status=?,result_status=?,result_json=?,updated_at=CURRENT_TIMESTAMP "
        "WHERE operation_id=? AND status=?",
        (state, result.status, payload, operation_id, previous),
    ), "operation")
    saved = uow.query_one(f"SELECT status,result_status,result_json FROM {table} WHERE operation_id=?", (operation_id,))
    if saved is None or (saved["status"], saved["result_status"], saved["result_json"]) != (state, result.status, payload):
        claim_write_failed("operation")


def boss_receipt_values(row: Mapping[str, Any], kind: str, *, replay: bool = False) -> tuple[str, dict[str, Any]]:
    try:
        data = json.loads(str(row["result_json"]))
        state, status = str(row["status"]), str(row["result_status"])
        if not isinstance(data, dict) or state not in {"granted", "applied", "rejected"}:
            raise ValueError("invalid boss result")
        if "version" in data and (type(data["version"]) is not int or data["version"] != 1):
            raise ValueError("unsupported boss result version")
        if any(not isinstance(data.get(key, ""), str) for key in ("reason", "subject")):
            raise ValueError("invalid boss result metadata")
        success = state in {"granted", "applied"}
        if (success and status != "applied") or (not success and status in {"", "started", "granted", "applied", "duplicate"}):
            raise ValueError("inconsistent boss result state")
        if kind == "boss_milestone":
            names = data.get("names", [])
            if (not isinstance(names, list) or any(not isinstance(name, str) or not name for name in names)
                    or (success and not names) or (not success and names)):
                raise ValueError("invalid boss milestone names")
        elif kind == "boss_rank":
            name, rank = data.get("name", ""), data.get("rank", 0)
            if (not isinstance(name, str) or type(rank) is not int or rank < 0
                    or (success and (not name or not rank)) or (not success and name)):
                raise ValueError("invalid boss rank result")
        else:
            raise ValueError("unsupported boss kind")
        return ("duplicate" if replay and status == "applied" else status), data
    except (ValueError, KeyError, TypeError) as exc:
        raise DomainError("activity_reward_receipt_unreadable", "活动奖励记录无法核对，请查看本次领取结果。",
                          {"subject": "receipt"}) from exc


def write_boss_receipt(uow: Any, kind: str, operation_id: str, previous: str,
                       state: str, status: str, payload: str) -> None:
    if kind not in {"boss_milestone", "boss_rank"}:
        raise ValueError("unsupported boss claim kind")
    table = f"activity_{kind}_claim_operations"
    changed = uow.execute(
        f"UPDATE {table} SET status=?,result_status=?,result_json=?,"
        "updated_at=CURRENT_TIMESTAMP WHERE operation_id=? AND status=?",
        (state, status, payload, operation_id, previous),
    )
    saved = uow.query_one(f"SELECT status,result_status,result_json FROM {table} WHERE operation_id=?", (operation_id,))
    if changed.rowcount != 1:
        if saved is None:
            raise DomainError("activity_reward_operation_missing", "找不到原来的活动领奖记录，无法保存本次结果。", {"subject": "operation"})
        if saved["status"] != previous:
            raise DomainError("activity_reward_operation_state_conflict", "原活动领奖记录状态已变化，无法保存本次结果。",
                              {"subject": "operation", "status": saved["status"]})
        claim_write_failed("operation")
    if saved is None or (saved["status"], saved["result_status"], saved["result_json"]) != (state, status, payload):
        claim_write_failed("operation")


def write_boss_rejection(uow: Any, kind: str, operation_id: str, status: str, payload: str) -> None:
    write_boss_receipt(uow, kind, operation_id, "started", "rejected", status, payload)
    table = f"activity_{kind}_claim_operations"
    reservation = table.replace("operations", "reservations")
    uow.execute(f"DELETE FROM {reservation} WHERE operation_id=?", (operation_id,))
    if uow.query_one(f"SELECT 1 AS present FROM {reservation} WHERE operation_id=?", (operation_id,)) is not None:
        claim_write_failed("reservation")


def confirm_boss_receipt(uow: Any, kind: str, operation_id: str) -> None:
    if kind not in {"boss_milestone", "boss_rank"}:
        raise ValueError("unsupported boss claim kind")
    row = uow.query_one(
        f"SELECT status,result_status,result_json FROM activity_{kind}_claim_operations WHERE operation_id=?",
        (operation_id,),
    )
    boss_receipt_values(row, kind)
    if row["status"] == "granted":
        write_boss_receipt(uow, kind, operation_id, "granted", "applied", row["result_status"], row["result_json"])
    elif row["status"] != "applied":
        raise DomainError("activity_reward_operation_state_conflict", "原活动领奖操作不在待确认阶段。",
                          {"subject": "operation", "status": row["status"]})


def verify_claim_ledger(uow: Any, kind: str, operation_id: str, record: Any) -> None:
    if record is None or record.outcome() is None:
        return
    tables = {
        "task": "activity_task_reward_claim_operations", "pass": "activity_pass_reward_claim_operations",
        "boss_milestone": "activity_boss_milestone_claim_operations", "boss_rank": "activity_boss_rank_claim_operations",
    }
    row = uow.query_one(f"SELECT status,result_status,result_json FROM {tables[kind]} WHERE operation_id=?", (operation_id,))
    if row is None or row["status"] not in {"granted", "applied", "rejected"}:
        raise DomainError("activity_reward_receipt_unreadable", "活动领取记录与结算结果不一致，请查看本次领取结果。",
                          {"subject": "receipt"})
    if kind in {"task", "pass"}:
        receipt_values(row, 2 if kind == "task" else 3)
    else:
        boss_receipt_values(row, kind)
    # A completed ledger cannot bypass the domain's pending projection or confirmation.


def reject_started_claim(application: Any, kind: str, operation_id: str, user_id: str, payload: str, error: DomainError) -> Any:
    tables = {
        "task": "activity_task_reward_claim_operations", "pass": "activity_pass_reward_claim_operations",
        "boss_milestone": "activity_boss_milestone_claim_operations", "boss_rank": "activity_boss_rank_claim_operations",
    }
    table = tables[kind]
    with DatabaseUnitOfWork(application.game_database, immediate=True) as uow:
        row = uow.query_one(f"SELECT payload,request_json,status FROM {table} WHERE operation_id=?", (operation_id,))
        if row is None or row["status"] != "started":
            return None
        request = (application.repository._read_request(row) if kind in {"task", "pass"}
                   else json.loads(row["request_json"]))
        if row["payload"] != payload or request["user_id"] != user_id:
            raise OperationConflictError(operation_id, application.action)
        identity = {"user_id": user_id, "activity_key": request["activity_key"]}
        previous = application.ledger.begin(uow, operation_id, application.action, identity)
        if previous is not None and previous.outcome() is not None:
            raise DomainError("activity_reward_receipt_unreadable", "领奖结果与领取记录不一致。", {"subject": "operation"})
        reason = error.details.get("reason", error.code)
        subject = error.details.get("subject", kind)
        if kind in {"task", "pass"}:
            result = application.repository._reject(uow, operation_id, reason, reason=reason, subject=subject, message=error.message)
        else:
            result = application.repository._reject(uow, operation_id, reason, subject=subject)
        saved = uow.query_one(f"SELECT status,result_json FROM {table} WHERE operation_id=?", (operation_id,))
        reservations = table.replace("operations", "reservations")
        if (saved is None or saved["status"] != "rejected"
                or json.loads(saved["result_json"]).get("reason") != reason
                or uow.query_one(f"SELECT 1 AS present FROM {reservations} WHERE operation_id=?", (operation_id,))):
            claim_write_failed("reservation")
        application.ledger.finish(uow, application._outcome(operation_id, result))
        return result


@dataclass(frozen=True)
class ClaimAssetEvidence:
    user_id: str
    stone: Any
    stone_changed: bool
    inventory: tuple[tuple[int, str, str, int, int | None], ...]

    def verify(self, uow: Any) -> None:
        users = uow.query_all("SELECT stone FROM user_xiuxian WHERE user_id=?", (self.user_id,))
        if len(users) != 1:
            claim_write_failed("stone")
        saved_stone = users[0]["stone"]
        if self.stone_changed:
            if require_exact_integer(saved_stone, field="stone", subject="actor") != self.stone:
                claim_write_failed("stone")
        elif type(saved_stone) is not type(self.stone) or saved_stone != self.stone:
            claim_write_failed("stone")
        for item_id, name, item_type, quantity, bound in self.inventory:
            subject = f"item:{item_id}"
            rows = uow.query_all("SELECT * FROM back WHERE user_id=? AND goods_id=?", (self.user_id, item_id))
            if (len(rows) != 1 or rows[0]["goods_name"] != name or rows[0]["goods_type"] != item_type
                    or require_exact_integer(rows[0]["goods_num"], field="goods_num", subject=subject) != quantity
                    or (bound is not None and require_exact_integer(rows[0]["bind_num"], field="bind_num", subject=subject) != bound)):
                claim_write_failed(subject)


def grant_assets(uow: Any, request: Mapping[str, Any], now: str) -> tuple[str, str, str] | ClaimAssetEvidence:
    """Preflight the whole batch before mutating; write failures roll back its UOW."""
    user_id = request["user_id"]
    users = uow.query_all("SELECT stone FROM user_xiuxian WHERE user_id=?", (user_id,))
    if not users:
        return "user_missing", "actor", "角色不存在。"
    if len(users) != 1:
        raise DomainError("activity_reward_actor_duplicate", "角色资产记录重复，请联系管理员核对。", {"subject": "actor"})
    delta = claim_integer(request["stone"], "stone")
    expected_stone = require_exact_integer(users[0]["stone"] or 0, field="stone", subject="actor") + delta if delta else None
    columns = {str(row["name"]) for row in uow.query_all("PRAGMA table_info(back)")}
    inventory = []
    for item in request["items"]:
        subject = f"item:{item['id']}"
        rows = uow.query_all("SELECT * FROM back WHERE user_id=? AND goods_id=?", (user_id, item["id"]))
        if len(rows) > 1:
            raise DomainError("activity_reward_inventory_duplicate", "奖励物品的背包记录重复。", {"subject": subject})
        existing = rows[0] if rows else None
        quantity = require_exact_integer((existing["goods_num"] or 0) if existing else 0, field="goods_num", subject=subject)
        bound = require_exact_integer((existing["bind_num"] or 0) if existing and "bind_num" in columns else 0,
                                      field="bind_num", subject=subject)
        added = claim_integer(item["quantity"], subject, 1)
        if quantity < 0 or bound < 0 or bound > quantity:
            raise DomainError("activity_reward_inventory_invalid", "奖励物品的背包数量无法核对。", {"subject": subject})
        if quantity + added > request["max_goods_num"]:
            return "inventory_full", subject, f"{item['name']}超过持有上限{request['max_goods_num']}。"
        inventory.append((item, existing, quantity + added, bound + added))
    if delta:
        require_claim_write(uow.execute(
            "UPDATE user_xiuxian SET stone=xiuxian_int_store(xiuxian_int_add(COALESCE(stone,0),?,'stone','actor')) WHERE user_id=?",
            (bind_sqlite_param(delta, exact=True), user_id),
        ), "stone")
        saved = uow.query_all("SELECT stone FROM user_xiuxian WHERE user_id=?", (user_id,))
        if len(saved) != 1 or require_exact_integer(saved[0]["stone"], field="stone", subject="actor") != expected_stone:
            claim_write_failed("stone")
    for item, existing, quantity, bound in inventory:
        values = {"goods_name": item["name"], "goods_type": item["type"],
                  "goods_num": bind_sqlite_param(quantity, exact=True)}
        if "bind_num" in columns:
            values["bind_num"] = bind_sqlite_param(bound, exact=True)
        for field in ("create_time", "update_time") if existing is None else ("update_time",):
            if field in columns:
                values[field] = now
        if existing is None:
            values = {"user_id": user_id, "goods_id": item["id"], **values}
            cursor = uow.execute(f"INSERT INTO back({','.join(values)}) VALUES({','.join('?' for _ in values)})", tuple(values.values()))
        else:
            cursor = uow.execute(f"UPDATE back SET {','.join(key+'=?' for key in values)} WHERE user_id=? AND goods_id=?",
                                 (*values.values(), user_id, item["id"]))
        subject = f"item:{item['id']}"
        require_claim_write(cursor, subject)
        saved = uow.query_all("SELECT * FROM back WHERE user_id=? AND goods_id=?", (user_id, item["id"]))
        if (len(saved) != 1 or saved[0]["goods_name"] != item["name"] or saved[0]["goods_type"] != item["type"]
                or require_exact_integer(saved[0]["goods_num"], field="goods_num", subject=subject) != quantity
                or ("bind_num" in columns and require_exact_integer(saved[0]["bind_num"], field="bind_num", subject=subject) != bound)):
            claim_write_failed(subject)
    return ClaimAssetEvidence(
        user_id, expected_stone if delta else users[0]["stone"], bool(delta),
        tuple((item["id"], item["name"], item["type"], quantity, bound if "bind_num" in columns else None)
              for item, _, quantity, bound in inventory),
    )
