from __future__ import annotations

import json
from typing import Any, Mapping

from ...core.errors import DomainError
from ...core.numeric import bind_sqlite_param, require_exact_integer
from ...infrastructure.database import DatabaseUnitOfWork
from .claim_domain import TaskClaimResult
from .history import TaskEntitlements, TaskHistoryRepository


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _decode(value: object, default: dict | list) -> dict | list:
    if value in (None, ""):
        return default
    try:
        decoded = json.loads(str(value))
    except (TypeError, ValueError, json.JSONDecodeError):
        return default
    return decoded if isinstance(decoded, type(default)) else default


def _reject(subject: str) -> None:
    reason = {
        "inventory": "task_claim_inventory_write_rejected",
        "progress": "task_claim_progress_write_rejected",
        "reservation": "task_claim_reservation_write_rejected",
    }.get(subject, "task_claim_receipt_write_rejected")
    raise DomainError(reason, "task reward projection was not saved", {"reason": reason, "subject": subject})


def _changed(cursor, subject: str) -> None:
    if cursor.rowcount != 1:
        _reject(subject)


def _verify(uow, table, key, expected, subject):
    row = uow.query_one(f"SELECT * FROM {table} WHERE operation_id=?", (key,))
    if row is None or any(row.get(field) != value for field, value in expected.items()):
        _reject(subject)


def rejected_claim_result(operation: Mapping[str, Any]) -> TaskClaimResult:
    data = _decode(operation["result_json"], {})
    return TaskClaimResult(str(operation["result_status"]), reason=str(data.get("reason") or "legacy_rejection"),
                           subject=str(data.get("subject") or "receipt"))


def normalize_claim_tasks(tasks: Any, cycles: tuple[str, ...]) -> tuple[dict, ...]:
    normalized = []
    seen = set()
    for raw in tasks:
        task = dict(raw)
        key = str(task.get("key", "")).strip()
        cycle = str(task.get("cycle", "")).strip()
        name = str(task.get("name", "")).strip()
        target = int(task.get("target", 0))
        rewards = dict(task.get("rewards") or {})
        unsupported = {
            reward_key
            for reward_key, value in rewards.items()
            if reward_key != "items" and int(value or 0) != 0
        }
        if unsupported:
            raise ValueError("unsupported task reward types: " + ",".join(sorted(unsupported)))
        items = []
        for raw_item in rewards.get("items", ()) or ():
            item = dict(raw_item)
            normalized_item = {
                "id": int(item.get("id", 0)),
                "name": str(item.get("name", "")).strip(),
                "type": str(item.get("type", "")).strip(),
                "amount": int(item.get("amount", 0)),
                "bind_flag": int(item.get("bind_flag", 1)),
            }
            if (
                normalized_item["id"] <= 0
                or not normalized_item["name"]
                or not normalized_item["type"]
                or normalized_item["amount"] <= 0
                or normalized_item["bind_flag"] not in {0, 1}
            ):
                raise ValueError("complete positive task item rewards are required")
            items.append(normalized_item)
        if not key or not name or cycle not in cycles or target <= 0 or (cycle, key) in seen:
            raise ValueError("valid unique task definitions are required")
        seen.add((cycle, key))
        normalized.append({"key": key, "cycle": cycle, "name": name, "target": target, "items": items})
    return tuple(normalized)


class TaskClaimGameRepository:
    """Owns durable checkpoints and item rewards in game_db."""

    @staticmethod
    def get(uow: DatabaseUnitOfWork, operation_id: str) -> Mapping[str, Any] | None:
        return uow.query_one(
            "SELECT * FROM task_reward_claim_operations WHERE operation_id = ?",
            (operation_id,),
        )

    @staticmethod
    def create(
        uow: DatabaseUnitOfWork,
        *,
        operation_id: str,
        payload: str,
        request_json: str,
        now: str,
    ) -> None:
        changed = uow.execute(
            "INSERT INTO task_reward_claim_operations"
            "(operation_id,payload,request_json,prepared_json,result_json,result_status,status,created_at,updated_at) "
            "VALUES(?,?,?,'{}','[]','started','started',?,?)",
            (operation_id, payload, request_json, now, now),
        )
        _changed(changed, "receipt")
        _verify(uow, "task_reward_claim_operations", operation_id,
                dict(payload=payload, request_json=request_json, prepared_json="{}", result_json="[]",
                     result_status="started", status="started"), "receipt")

    @staticmethod
    def save_prepared(
        uow: DatabaseUnitOfWork, operation_id: str, prepared: Mapping[str, Any], now: str
    ) -> None:
        changed = uow.execute(
            "UPDATE task_reward_claim_operations SET prepared_json=?,updated_at=? "
            "WHERE operation_id=? AND status='started'",
            (_json(dict(prepared)), now, operation_id),
        )
        _changed(changed, "receipt")
        _verify(uow, "task_reward_claim_operations", operation_id,
                dict(prepared_json=_json(dict(prepared)), status="started"), "receipt")

    @staticmethod
    def reject(
        uow: DatabaseUnitOfWork,
        operation_id: str,
        status: str,
        now: str,
        subject: str = "actor",
    ) -> None:
        result_json = _json(dict(reason=status, subject=subject))
        changed = uow.execute(
            "UPDATE task_reward_claim_operations SET status='rejected',result_status=?,"
            "result_json=?,updated_at=? WHERE operation_id=? AND status='started'",
            (status, result_json, now, operation_id),
        )
        _changed(changed, "receipt")
        _verify(uow, "task_reward_claim_operations", operation_id,
                dict(status="rejected", result_status=status, result_json=result_json), "receipt")

    @staticmethod
    def _store_item(
        uow: DatabaseUnitOfWork,
        user_id: str,
        item: Mapping[str, Any],
        max_goods_num: int,
        now: str,
        columns: set[str],
        row: Mapping[str, Any] | None,
    ) -> dict[str, Any]:
        previous = require_exact_integer(row["goods_num"] or 0, field="inventory", subject="actor") if row else 0
        final = previous + int(item["amount"])
        if final > max_goods_num:
            raise OverflowError("task reward inventory is full")
        old_bound = require_exact_integer(row["bind_num"] or 0, field="inventory", subject="actor") if row and "bind_num" in columns else 0
        bound_amount = int(item.get("bound_amount", int(item["amount"]) if int(item["bind_flag"]) else 0))
        expected = dict(goods_num=bind_sqlite_param(final, exact=True))
        if "bind_num" in columns:
            expected["bind_num"] = bind_sqlite_param(old_bound + bound_amount, exact=True)
        if row is None:
            names = ["user_id", "goods_id", "goods_name", "goods_type", "goods_num"]
            values: list[Any] = [user_id, item["id"], item["name"], item["type"], expected["goods_num"]]
            for field, value in (("create_time", now), ("update_time", now)):
                if field in columns:
                    names.append(field)
                    values.append(value)
            if "bind_num" in columns:
                names.append("bind_num")
                values.append(expected["bind_num"])
            changed = uow.execute(
                f"INSERT INTO back({','.join(names)}) VALUES({','.join('?' for _ in values)})",
                tuple(values),
            )
        else:
            assignments = "goods_name=?,goods_type=?,goods_num=?"
            values = [item["name"], item["type"], expected["goods_num"]]
            for field, value in (("update_time", now), ("bind_num", expected.get("bind_num"))):
                if field in columns:
                    assignments += f",{field}=?"
                    values.append(value)
            values.extend((user_id, item["id"], bind_sqlite_param(previous, exact=True)))
            changed = uow.execute(
                f"UPDATE back SET {assignments} WHERE user_id=? AND goods_id=? AND COALESCE(goods_num,0)=?",
                tuple(values),
            )
        _changed(changed, "inventory")
        return expected

    def grant(self, uow: DatabaseUnitOfWork, operation_id: str, now: str) -> TaskClaimResult:
        operation = self.get(uow, operation_id)
        if operation is None:
            raise RuntimeError("task reward operation is missing")
        status = str(operation["status"])
        if status in {"granted", "applied"}:
            tasks = tuple(_decode(operation["result_json"], []))
            return TaskClaimResult("granted", tasks)
        if status == "rejected":
            return rejected_claim_result(operation)
        prepared = _decode(operation["prepared_json"], {})
        if not isinstance(prepared, dict):
            raise RuntimeError("invalid prepared task reward operation")
        user_id = str(prepared["user_id"])
        if uow.query_one("SELECT 1 AS present FROM user_xiuxian WHERE user_id=?", (user_id,)) is None:
            self.reject(uow, operation_id, "user_missing", now)
            return TaskClaimResult("user_missing", reason="user_missing", subject="actor")
        tasks = tuple(prepared.get("tasks", ()))
        totals = tuple(prepared.get("totals", ()))
        max_goods_num = int(prepared["max_goods_num"])
        columns = {str(column["name"]) for column in uow.query_all("PRAGMA table_info(back)")}
        inventory = {}
        for item in totals:
            current = uow.query_one(
                "SELECT COALESCE(goods_num,0) AS goods_num" + (",COALESCE(bind_num,0) AS bind_num" if "bind_num" in columns else "") + " FROM back "
                "WHERE user_id=? AND goods_id=?",
                (user_id, int(item["id"])),
            )
            if (int(current["goods_num"]) if current else 0) + int(item["amount"]) > max_goods_num:
                subject = f"item:{item['id']}"
                self.reject(uow, operation_id, "inventory_full", now, subject)
                return TaskClaimResult("inventory_full", reason="inventory_full", subject=subject)
            inventory[int(item["id"])] = current
        expected_inventory = {}
        for item in totals:
            expected_inventory[int(item["id"])] = self._store_item(uow, user_id, item, max_goods_num, now, columns, inventory[int(item["id"])])
        if tasks:
            item_delta = [
                {key: value for key, value in item.items() if key != "bound_amount"}
                for item in totals
            ]
            audit = uow.execute(
                "INSERT INTO economy_log(user_id,source,action,item_delta,detail,trace_id,created_at) "
                "VALUES(?,'xiuxian_task','claim_task_reward',?,?,?,?)",
                (
                    user_id,
                    _json(item_delta),
                    _json({"tasks": [task["key"] for task in tasks]}),
                    operation_id,
                    now,
                ),
            )
            _changed(audit, "receipt")
        changed = uow.execute(
            "UPDATE task_reward_claim_operations SET status='granted',result_status='applied',"
            "result_json=?,updated_at=? WHERE operation_id=? AND status='started'",
            (_json(tasks), now, operation_id),
        )
        _changed(changed, "receipt")
        _verify(uow, "task_reward_claim_operations", operation_id,
                dict(status="granted", result_status="applied", result_json=_json(tasks)), "receipt")
        if tasks:
            saved_log = uow.query_one("SELECT user_id,item_delta,detail FROM economy_log WHERE id=?", (audit.lastrowid,))
            if saved_log != dict(user_id=user_id, item_delta=_json(item_delta), detail=_json({"tasks": [task["key"] for task in tasks]})):
                _reject("receipt")
        for item_id, expected in expected_inventory.items():
            saved = uow.query_one("SELECT * FROM back WHERE user_id=? AND goods_id=?", (user_id, item_id))
            if saved is None or any(require_exact_integer(saved[field], field="inventory", subject="actor") != require_exact_integer(value, field="inventory", subject="actor")
                                    for field, value in expected.items()):
                _reject("inventory")
        return TaskClaimResult("granted", tasks)

    @staticmethod
    def finalize(uow: DatabaseUnitOfWork, operation_id: str, now: str) -> None:
        operation = TaskClaimGameRepository.get(uow, operation_id)
        if operation is not None and operation["status"] == "applied":
            return
        changed = uow.execute(
            "UPDATE task_reward_claim_operations SET status='applied',updated_at=? "
            "WHERE operation_id=? AND status='granted'",
            (now, operation_id),
        )
        _changed(changed, "receipt")
        _verify(uow, "task_reward_claim_operations", operation_id, dict(status="applied"), "receipt")


class TaskClaimPlayerRepository:
    """Owns task progress reservations and claim receipts in player_db."""

    @staticmethod
    def has_operation(uow: DatabaseUnitOfWork, operation_id: str) -> bool:
        return uow.query_one(
            "SELECT 1 AS present FROM task_reward_claim_player_operations WHERE operation_id=?",
            (operation_id,),
        ) is not None

    @staticmethod
    def prepare(
        uow: DatabaseUnitOfWork,
        *,
        operation_id: str,
        payload: str,
        context: Mapping[str, Any],
    ) -> TaskClaimResult:
        previous = uow.query_one(
            "SELECT payload,prepared_json,status,result_status,result_json "
            "FROM task_reward_claim_player_operations WHERE operation_id=?",
            (operation_id,),
        )
        if previous is not None:
            if str(previous["payload"]) != payload:
                return TaskClaimResult("operation_conflict", reason="operation_conflict", subject="receipt")
            if previous["status"] == "rejected":
                return rejected_claim_result(previous)
            prepared = _decode(previous["prepared_json"], {})
            return TaskClaimResult(str(previous["status"]), tuple(prepared.get("tasks", ())))

        user_id = str(context["user_id"])
        cycles = tuple(str(cycle) for cycle in context["cycles"])
        periods = {str(key): str(value) for key, value in dict(context["periods"]).items()}
        task_defs = tuple(dict(task) for task in context["tasks"])
        fields = [
            f"{cycle}_{suffix}"
            for cycle in ("daily", "weekly")
            for suffix in ("period", "progress", "claimed")
        ]
        row = uow.query_one(
            "SELECT " + ",".join(fields) + " FROM xiuxian_tasks WHERE user_id=?",
            (user_id,),
        )
        if row is None:
            _changed(uow.execute("INSERT INTO xiuxian_tasks(user_id) VALUES(?)", (user_id,)), "progress")
            values = {field: None for field in fields}
        else:
            values = dict(row)
        eligible = []
        entitlements = TaskEntitlements.available(uow)
        for cycle in cycles:
            if str(values.get(f"{cycle}_period") or "") != periods[cycle]:
                progress, claimed = {}, []
            else:
                progress = _decode(values.get(f"{cycle}_progress"), {})
                claimed = _decode(values.get(f"{cycle}_claimed"), [])
            claimed_set = {str(key) for key in claimed}
            for task in task_defs:
                if (
                    task["cycle"] == cycle
                    and int(progress.get(task["key"], 0) or 0) >= int(task["target"])
                    and task["key"] not in claimed_set
                ):
                    if cycle == "daily" and entitlements:
                        entitlement = TaskEntitlements.get(uow, user_id, periods[cycle], task["key"])
                        if entitlement is not None:
                            if entitlement["status"] == "applied":
                                continue
                            if entitlement["operation_id"] != operation_id or entitlement["mode"] != "normal":
                                reason = "daily_recovery_in_progress" if entitlement["mode"] == "recovery" else "claim_in_progress"
                                return TaskClaimResult("claim_in_progress", reason=reason, subject=task["key"])
                    eligible.append(task)
                    claimed_set.add(task["key"])

        for task in eligible:
            reservation = uow.query_one(
                "SELECT operation_id FROM task_reward_claim_reservations "
                "WHERE user_id=? AND cycle=? AND period=? AND task_key=?",
                (user_id, task["cycle"], periods[task["cycle"]], task["key"]),
            )
            if reservation is not None and str(reservation["operation_id"]) != operation_id:
                return TaskClaimResult("claim_in_progress", reason="claim_in_progress", subject="actor")

        totals: dict[int, dict[str, Any]] = {}
        for task in eligible:
            for item in task["items"]:
                total = totals.get(int(item["id"]))
                if total is None:
                    total = dict(item)
                    total["bound_amount"] = int(item["amount"]) if int(item["bind_flag"]) else 0
                    totals[int(item["id"])] = total
                else:
                    if (total["name"], total["type"]) != (item["name"], item["type"]):
                        raise ValueError("conflicting task item metadata")
                    total["amount"] += int(item["amount"])
                    if int(item["bind_flag"]):
                        total["bound_amount"] += int(item["amount"])
        prepared = {
            "user_id": user_id,
            "cycles": list(cycles),
            "periods": periods,
            "tasks": [
                {"key": task["key"], "cycle": task["cycle"], "name": task["name"], "items": task["items"]}
                for task in eligible
            ],
            "totals": list(totals.values()),
            "max_goods_num": int(context["max_goods_num"]),
        }
        changed = uow.execute(
            "INSERT INTO task_reward_claim_player_operations"
            "(operation_id,user_id,payload,prepared_json,status,result_status,result_json) "
            "VALUES(?,?,?,?, 'reserved','started','[]')",
            (operation_id, user_id, payload, _json(prepared)),
        )
        _changed(changed, "receipt")
        for task in eligible:
            if task["cycle"] == "daily" and entitlements:
                if TaskEntitlements.get(uow, user_id, periods["daily"], task["key"]) is None:
                    TaskEntitlements.reserve(uow, user_id, periods["daily"], task["key"], operation_id)
            changed = uow.execute(
                "INSERT INTO task_reward_claim_reservations(user_id,cycle,period,task_key,operation_id) "
                "VALUES(?,?,?,?,?)",
                (user_id, task["cycle"], periods[task["cycle"]], task["key"], operation_id),
            )
            _changed(changed, "reservation")
        _verify(uow, "task_reward_claim_player_operations", operation_id,
                dict(user_id=user_id, payload=payload, prepared_json=_json(prepared), status="reserved"), "receipt")
        saved = uow.query_all("SELECT user_id,cycle,period,task_key FROM task_reward_claim_reservations WHERE operation_id=?", (operation_id,))
        if {(row["user_id"], row["cycle"], row["period"], row["task_key"]) for row in saved} != {
                (user_id, task["cycle"], periods[task["cycle"]], task["key"]) for task in eligible}:
            _reject("reservation")
        return TaskClaimResult("reserved", tuple(prepared["tasks"]))

    @staticmethod
    def finalize(uow: DatabaseUnitOfWork, operation_id: str) -> TaskClaimResult:
        operation = uow.query_one(
            "SELECT user_id,prepared_json,status,result_status,result_json "
            "FROM task_reward_claim_player_operations WHERE operation_id=?",
            (operation_id,),
        )
        if operation is None:
            raise RuntimeError("player task claim reservation is missing")
        if operation["status"] == "applied":
            return TaskClaimResult("applied", tuple(_decode(operation["result_json"], [])))
        if operation["status"] == "rejected":
            return rejected_claim_result(operation)
        prepared = _decode(operation["prepared_json"], {})
        user_id = str(operation["user_id"])
        row = uow.query_one(
            "SELECT daily_period,daily_claimed,weekly_period,weekly_claimed "
            "FROM xiuxian_tasks WHERE user_id=?",
            (user_id,),
        )
        expected = {}
        has_history = TaskHistoryRepository.available(uow)
        has_entitlements = TaskEntitlements.available(uow)
        for task in prepared["tasks"]:
            if task["cycle"] == "daily" and has_entitlements:
                TaskEntitlements.finalize(uow, user_id, prepared["periods"]["daily"], task["key"], operation_id, task)
        if row is not None:
            for cycle in prepared["cycles"]:
                if str(row.get(f"{cycle}_period") or "") != str(prepared["periods"][cycle]):
                    if has_history:
                        period = str(prepared["periods"][cycle])
                        progress, claimed = TaskHistoryRepository.load(uow, user_id, cycle, period)
                        for task in prepared["tasks"]:
                            if task["cycle"] == cycle and task["key"] not in claimed:
                                claimed.append(task["key"])
                        TaskHistoryRepository.save(uow, user_id, cycle, period, progress, claimed)
                    continue
                claimed = [str(key) for key in _decode(row.get(f"{cycle}_claimed"), [])]
                for task in prepared["tasks"]:
                    if task["cycle"] == cycle and task["key"] not in claimed:
                        claimed.append(task["key"])
                changed = uow.execute(
                    f"UPDATE xiuxian_tasks SET {cycle}_claimed=? WHERE user_id=?",
                    (_json(claimed), user_id),
                )
                _changed(changed, "progress")
                expected[f"{cycle}_claimed"] = _json(claimed)
        elif prepared["tasks"]:
            _reject("progress")
        uow.execute("DELETE FROM task_reward_claim_reservations WHERE operation_id=?", (operation_id,))
        changed = uow.execute(
            "UPDATE task_reward_claim_player_operations SET status='applied',result_status='applied',"
            "result_json=? WHERE operation_id=?",
            (_json(prepared["tasks"]), operation_id),
        )
        _changed(changed, "receipt")
        _verify(uow, "task_reward_claim_player_operations", operation_id,
                dict(status="applied", result_status="applied", result_json=_json(prepared["tasks"])), "receipt")
        saved = uow.query_one("SELECT * FROM xiuxian_tasks WHERE user_id=?", (user_id,))
        if expected and (saved is None or any(saved[field] != value for field, value in expected.items())):
            _reject("progress")
        if uow.query_one("SELECT 1 FROM task_reward_claim_reservations WHERE operation_id=?", (operation_id,)):
            _reject("reservation")
        return TaskClaimResult("applied", tuple(prepared["tasks"]))

    @staticmethod
    def reject(uow: DatabaseUnitOfWork, operation_id: str, status: str, *, reason: str = "", subject: str = "actor") -> None:
        operation = uow.query_one("SELECT status,result_status FROM task_reward_claim_player_operations WHERE operation_id=?", (operation_id,))
        if operation is not None and operation["status"] == "rejected" and operation["result_status"] == status:
            return
        uow.execute("DELETE FROM task_reward_claim_reservations WHERE operation_id=?", (operation_id,))
        if TaskEntitlements.available(uow):
            TaskEntitlements.release(uow, operation_id)
        result_json = _json(dict(reason=reason or status, subject=subject))
        changed = uow.execute(
            "UPDATE task_reward_claim_player_operations SET status='rejected',result_status=?,result_json=? "
            "WHERE operation_id=? AND status='reserved'",
            (status, result_json, operation_id),
        )
        _changed(changed, "receipt")
        _verify(uow, "task_reward_claim_player_operations", operation_id,
                dict(status="rejected", result_status=status, result_json=result_json), "receipt")
        if uow.query_one("SELECT 1 FROM task_reward_claim_reservations WHERE operation_id=?", (operation_id,)):
            _reject("reservation")
