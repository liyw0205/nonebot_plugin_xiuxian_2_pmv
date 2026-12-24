from __future__ import annotations

import json
import re
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any, Mapping
from ...core.numeric import as_int_like, bind_sqlite_param, require_exact_integer
from ...core.errors import DomainError

from ...infrastructure.database.attached_uow import AttachedDatabaseUnitOfWork
from ...infrastructure.database import DatabaseUnitOfWork
from ...infrastructure.clock import SystemClock


_NUMERIC_TEXT = re.compile(r"^[+-]?\d+$")


def _semantic_payload(value: Any) -> Any:
    if isinstance(value, (bytes, bytearray)):
        value = value.decode("utf-8", errors="replace")
    if isinstance(value, str):
        text = value.strip()
        if text[:1] in "[{":
            try:
                value = json.loads(text)
            except (TypeError, ValueError, json.JSONDecodeError):
                return text
        elif _NUMERIC_TEXT.fullmatch(text):
            try:
                return int(text)
            except ValueError:
                return text
    if isinstance(value, Mapping):
        return {str(key): _semantic_payload(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_semantic_payload(item) for item in value]
    return value


def operation_payload_matches(stored: Any, expected: Any) -> bool:
    """Compare old/new JSON payloads without depending on the legacy package."""
    return _semantic_payload(stored) == _semantic_payload(expected)


@dataclass(frozen=True)
class TrainingPurchaseResult:
    status: str
    quantity: int = 0
    cost: int = 0
    points: int = 0
    purchased: int = 0
    inventory: int = 0
    reason: str = ""
    subject: str = ""

    @property
    def succeeded(self) -> bool:
        return self.status in {"applied", "duplicate"}


def _as_date(value: Any) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value).strip())


def _normalize_weekly(value: Any, today: date) -> dict[str, int | str]:
    if isinstance(value, str):
        try:
            value = json.loads(value) if value else {}
        except (TypeError, ValueError, json.JSONDecodeError):
            value = {}
    if not isinstance(value, Mapping):
        value = {}
    try:
        reset = _as_date(value.get("_last_reset"))
    except (TypeError, ValueError):
        reset = None
    if reset is None or reset.isocalendar()[:2] != today.isocalendar()[:2]:
        return {"_last_reset": today.isoformat()}
    weekly: dict[str, int | str] = {"_last_reset": reset.isoformat()}
    for raw_key, raw_amount in value.items():
        key = str(raw_key)
        if key == "_last_reset":
            continue
        try:
            amount = int(raw_amount)
        except (TypeError, ValueError):
            continue
        if amount >= 0:
            weekly[key] = amount
    return weekly


class TrainingPurchaseSqlRepository:
    """Atomically exchange training points for one inventory item."""

    def __init__(
        self,
        game_database: str | Path,
        player_database: str | Path,
        *,
        clock: Any | None = None,
    ) -> None:
        self.game_database = str(game_database)
        self.player_database = str(player_database)
        self.clock = clock or SystemClock()

    def receipt(self, operation_id: str, user_id: str, identity: Mapping[str, Any]) -> dict[str, Any] | None:
        with DatabaseUnitOfWork(self.game_database, read_only=True) as uow:
            row = uow.query_one(
                "SELECT payload,quantity,cost,points,purchased,inventory "
                "FROM training_purchase_operations WHERE operation_id=?", (operation_id,),
            )
        if row is None:
            return None
        try:
            payload = json.loads(row["payload"])
            expected = (user_id, identity["item_id"], identity["item_name"], identity["item_type"])
            if not isinstance(payload, list) or len(payload) != 11 or tuple(map(str, payload[:4])) != tuple(map(str, expected)):
                raise ValueError("receipt owner or item mismatch")
            quantity, cost, points, purchased, inventory = (
                require_exact_integer(row[field], field="training_purchase", subject="receipt")
                for field in ("quantity", "cost", "points", "purchased", "inventory")
            )
            if (quantity != int(payload[4]) or not 0 < quantity <= int(identity["quantity"])
                    or cost != quantity * int(payload[5]) or points != int(payload[7]) - cost
                    or min(points, purchased - quantity, inventory - quantity) < 0
                    or tuple(map(str, (payload[5], payload[6], payload[9], payload[10]))) != tuple(map(str, (
                        identity["unit_cost"], identity["weekly_limit"], identity["max_goods_num"], identity["bind_flag"],
                    )))):
                raise ValueError("receipt amounts mismatch")
        except (ValueError, TypeError, IndexError, KeyError) as exc:
            raise DomainError("training_purchase_receipt_invalid", "training purchase receipt invalid",
                              {"reason": "training_purchase_receipt_invalid", "subject": "receipt"}) from exc
        return dict(status="applied", quantity=quantity, cost=cost, points=points, purchased=purchased, inventory=inventory)

    @staticmethod
    def _payload(
        user_id: str,
        item_id: int,
        item_name: str,
        item_type: str,
        quantity: int,
        unit_cost: int,
        weekly_limit: int,
        expected_points: int,
        weekly: Mapping[str, Any],
        max_goods_num: int,
        bind_flag: int,
    ) -> str:
        return json.dumps(
            [
                user_id,
                item_id,
                item_name,
                item_type,
                quantity,
                unit_cost,
                weekly_limit,
                expected_points,
                dict(weekly),
                max_goods_num,
                bind_flag,
            ],
            ensure_ascii=True,
            sort_keys=True,
            separators=(",", ":"),
        )

    @staticmethod
    def _result(
        status: str,
        quantity: int,
        unit_cost: int,
        *,
        points: int,
        purchased: int = 0,
        inventory: int = 0,
        reason: str = "",
        subject: str = "actor",
    ) -> TrainingPurchaseResult:
        succeeded = status in {"applied", "duplicate"}
        return TrainingPurchaseResult(
            status,
            quantity if succeeded else 0,
            quantity * unit_cost if succeeded else 0,
            int(points),
            int(purchased),
            int(inventory),
            "" if succeeded else reason or {
                "points_insufficient": "training_points_insufficient",
                "limit_reached": "training_weekly_limit_reached",
            }.get(status, status),
            "" if succeeded else subject,
        )

    def purchase(
        self,
        operation_id: str,
        user_id: str,
        item_id: int,
        item_name: str,
        item_type: str,
        quantity: int,
        unit_cost: int,
        weekly_limit: int,
        expected_points: int,
        expected_weekly_purchases: Any,
        max_goods_num: int,
        bind_flag: int = 1,
        today: Any = None,
    ) -> TrainingPurchaseResult:
        operation_id, user_id = str(operation_id).strip(), str(user_id).strip()
        item_id, quantity, unit_cost, weekly_limit = map(
            int, (item_id, quantity, unit_cost, weekly_limit)
        )
        expected_points, max_goods_num = map(int, (expected_points, max_goods_num))
        item_name, item_type = str(item_name), str(item_type)
        bind_flag = 1 if int(bind_flag) == 1 else 0
        if today is None:
            raw_weekly = expected_weekly_purchases
            if isinstance(raw_weekly, str):
                try:
                    raw_weekly = json.loads(raw_weekly) if raw_weekly else {}
                except (TypeError, ValueError, json.JSONDecodeError):
                    raw_weekly = {}
            today = raw_weekly.get("_last_reset") if isinstance(raw_weekly, Mapping) else None
        try:
            today = _as_date(today) if today is not None else self.clock.now().date()
        except (TypeError, ValueError):
            raise ValueError("today must be an ISO date") from None
        weekly = _normalize_weekly(expected_weekly_purchases, today)
        if (
            not operation_id
            or not item_name
            or item_id <= 0
            or quantity <= 0
            or unit_cost < 0
            or weekly_limit < 0
            or expected_points < 0
            or max_goods_num < 0
        ):
            raise ValueError("valid operation, item, quantity and purchase limits are required")
        payload = self._payload(
            user_id,
            item_id,
            item_name,
            item_type,
            quantity,
            unit_cost,
            weekly_limit,
            expected_points,
            weekly,
            max_goods_num,
            bind_flag,
        )

        with AttachedDatabaseUnitOfWork(
            self.game_database,
            attachments={"player_data": self.player_database},
            immediate=True,
        ) as uow:
            game_tables = {
                str(row["name"])
                for row in uow.query_all("SELECT name FROM sqlite_master WHERE type='table'")
            }
            player_tables = {
                str(row["name"])
                for row in uow.query_all(
                    "SELECT name FROM player_data.sqlite_master WHERE type='table'"
                )
            }
            if not {"user_xiuxian", "back", "training_purchase_operations"}.issubset(game_tables):
                return self._result("schema_missing", quantity, unit_cost, points=expected_points)
            if "training" not in player_tables:
                return self._result("schema_missing", quantity, unit_cost, points=expected_points)
            operation_columns = {
                str(row["name"])
                for row in uow.query_all("PRAGMA table_info(training_purchase_operations)")
            }
            required_operation_columns = {
                "operation_id", "payload", "quantity", "cost", "points", "purchased", "inventory"
            }
            if not required_operation_columns.issubset(operation_columns):
                return self._result("schema_missing", quantity, unit_cost, points=expected_points)
            previous = uow.query_one(
                "SELECT payload,quantity,cost,points,purchased,inventory "
                "FROM training_purchase_operations WHERE operation_id=?",
                (operation_id,),
            )
            if previous is not None:
                if not operation_payload_matches(previous["payload"], payload):
                    return self._result("state_changed", quantity, unit_cost, points=expected_points, reason="operation_conflict", subject="receipt")
                return TrainingPurchaseResult(
                    "duplicate",
                    int(previous["quantity"]),
                    int(previous["cost"]),
                    require_exact_integer(previous["points"], field="training_receipt_points", subject=user_id),
                    int(previous["purchased"]),
                    int(previous["inventory"]),
                )

            if uow.query_one("SELECT 1 FROM user_xiuxian WHERE user_id=?", (user_id,)) is None:
                return self._result("user_missing", quantity, unit_cost, points=expected_points)
            training_columns = {
                str(row["name"])
                for row in uow.query_all("PRAGMA player_data.table_info(training)")
            }
            if not {"points", "weekly_purchases"}.issubset(training_columns):
                return self._result("state_changed", quantity, unit_cost, points=expected_points, reason="schema_missing")
            training = uow.query_one(
                "SELECT COALESCE(points,0) AS points,COALESCE(weekly_purchases,'{}') AS weekly "
                "FROM player_data.training WHERE user_id=?",
                (user_id,),
            )
            if training is None:
                return self._result("state_changed", quantity, unit_cost, points=expected_points, reason="training_missing")
            current_weekly = _normalize_weekly(training["weekly"], today)
            current_points = require_exact_integer(training["points"], field="training_points", subject=user_id)
            # Weekly purchase limits matter (same-week purchase count for this item);
            # current_points balance may change from concurrent rewards — just check >= cost atomically.
            if current_weekly != weekly:
                return self._result("state_changed", quantity, unit_cost, points=current_points,
                                    reason="weekly_purchase_changed")
            purchased = int(current_weekly.get(str(item_id), 0))
            if purchased + quantity > weekly_limit:
                return self._result(
                    "limit_reached", quantity, unit_cost, points=current_points, purchased=purchased
                )
            cost = quantity * unit_cost
            if current_points < cost:
                return self._result(
                    "points_insufficient", quantity, unit_cost, points=current_points, purchased=purchased
                )

            back_columns = {
                str(row["name"]) for row in uow.query_all("PRAGMA table_info(back)")
            }
            inventory_select = "COALESCE(goods_num,0) AS goods_num"
            if "bind_num" in back_columns:
                inventory_select += ",COALESCE(bind_num,0) AS bind_num"
            inventory_row = uow.query_one(
                f"SELECT {inventory_select} FROM back WHERE user_id=? AND goods_id=?",
                (user_id, item_id),
            )
            inventory = int(inventory_row["goods_num"]) if inventory_row else 0
            previous_bind = int(inventory_row["bind_num"]) if inventory_row and "bind_num" in back_columns else 0
            if inventory + quantity > max_goods_num:
                return self._result(
                    "inventory_full", quantity, unit_cost, points=expected_points,
                    purchased=purchased, inventory=inventory,
                    subject=f"item:{item_id}",
                )
            points, purchased, inventory = current_points - cost, purchased + quantity, inventory + quantity
            weekly = dict(current_weekly)
            weekly[str(item_id)] = purchased
            weekly_json = json.dumps(weekly, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
            changed = uow.execute(
                "UPDATE player_data.training SET points=?,weekly_purchases=? "
                "WHERE user_id=? AND COALESCE(points,0) >= ?",
                (bind_sqlite_param(points, exact=True), weekly_json, user_id, bind_sqlite_param(cost, exact=True)),
            )
            if changed.rowcount != 1:
                raise DomainError(
                    "training_purchase_state_write_rejected",
                    "training purchase state write did not affect one row",
                    {"reason": "training_purchase_state_write_rejected", "subject": user_id},
                )
            saved = uow.query_one(
                "SELECT points,weekly_purchases FROM player_data.training WHERE user_id=?",
                (user_id,),
            )
            if saved is None:
                raise DomainError(
                    "training_points_projection_mismatch",
                    "training state disappeared after purchase",
                    {"reason": "training_points_projection_mismatch", "subject": user_id},
                )
            if require_exact_integer(saved["points"], field="training_points", subject=user_id) != points:
                raise DomainError(
                    "training_points_projection_mismatch",
                    "training points did not persist exactly",
                    {"reason": "training_points_projection_mismatch", "subject": user_id},
                )
            if _normalize_weekly(saved["weekly_purchases"], today) != weekly:
                raise DomainError(
                    "training_weekly_purchases_projection_mismatch",
                    "training weekly purchases did not persist exactly",
                    {"reason": "training_weekly_purchases_projection_mismatch", "subject": user_id},
                )

            timestamp = self.clock.now().isoformat(sep=" ", timespec="seconds")
            if inventory_row is None:
                fields = ["user_id", "goods_id", "goods_name", "goods_type", "goods_num"]
                values: list[Any] = [user_id, item_id, item_name, item_type, quantity]
                if "create_time" in back_columns:
                    fields.append("create_time")
                    values.append(timestamp)
                if "update_time" in back_columns:
                    fields.append("update_time")
                    values.append(timestamp)
                if "bind_num" in back_columns:
                    fields.append("bind_num")
                    values.append(quantity if bind_flag else 0)
                inserted = uow.execute(
                    f"INSERT INTO back({','.join(fields)}) VALUES({','.join('?' for _ in values)})",
                    tuple(values),
                )
                if inserted.rowcount != 1:
                    raise DomainError(
                        "training_inventory_write_rejected",
                        "training inventory insert did not affect one row",
                        {"reason": "training_inventory_write_rejected", "subject": user_id},
                    )
            else:
                assignments = "goods_num=goods_num+?"
                values = [quantity]
                if "goods_name" in back_columns:
                    assignments = "goods_name=?,goods_type=?," + assignments
                    values = [item_name, item_type, *values]
                if "bind_num" in back_columns and bind_flag:
                    assignments += ",bind_num=COALESCE(bind_num,0)+?"
                    values.append(quantity)
                if "update_time" in back_columns:
                    assignments += ",update_time=?"
                    values.append(timestamp)
                values.extend((user_id, item_id))
                updated = uow.execute(
                    f"UPDATE back SET {assignments} WHERE user_id=? AND goods_id=?",
                    tuple(values),
                )
                if updated.rowcount != 1:
                    raise DomainError(
                        "training_inventory_write_rejected",
                        "training inventory update did not affect one row",
                        {"reason": "training_inventory_write_rejected", "subject": user_id},
                    )

            saved_inventory = uow.query_one(
                f"SELECT {inventory_select} FROM back WHERE user_id=? AND goods_id=?",
                (user_id, item_id),
            )
            expected_bind = previous_bind + quantity if "bind_num" in back_columns and bind_flag else previous_bind
            if (
                saved_inventory is None
                or int(saved_inventory["goods_num"]) != inventory
                or ("bind_num" in back_columns and int(saved_inventory["bind_num"]) != expected_bind)
            ):
                raise DomainError(
                    "training_inventory_projection_mismatch",
                    "training inventory did not persist exactly",
                    {"reason": "training_inventory_projection_mismatch", "subject": user_id},
                )

            receipt = uow.execute(
                "INSERT INTO training_purchase_operations"
                "(operation_id,payload,quantity,cost,points,purchased,inventory) VALUES(?,?,?,xiuxian_int_store(?,'stone','actor'),xiuxian_int_store(?,'training_points','actor'),?,?)",
                (operation_id, payload, quantity, bind_sqlite_param(cost, exact=True), bind_sqlite_param(points, exact=True), purchased, inventory),
            )
            if receipt.rowcount != 1:
                raise DomainError(
                    "training_purchase_receipt_write_rejected",
                    "training purchase receipt insert did not affect one row",
                    {"reason": "training_purchase_receipt_write_rejected", "subject": user_id},
                )
            saved_receipt = uow.query_one(
                "SELECT payload,quantity,cost,points,purchased,inventory "
                "FROM training_purchase_operations WHERE operation_id=?",
                (operation_id,),
            )
            if (
                saved_receipt is None
                or not operation_payload_matches(saved_receipt["payload"], payload)
                or int(saved_receipt["quantity"]) != quantity
                or require_exact_integer(saved_receipt["cost"], field="training_receipt_cost", subject=user_id) != cost
                or require_exact_integer(saved_receipt["points"], field="training_receipt_points", subject=user_id) != points
                or int(saved_receipt["purchased"]) != purchased
                or int(saved_receipt["inventory"]) != inventory
            ):
                raise DomainError(
                    "training_purchase_receipt_projection_mismatch",
                    "training purchase receipt did not persist exactly",
                    {"reason": "training_purchase_receipt_projection_mismatch", "subject": user_id},
                )
            return TrainingPurchaseResult("applied", quantity, cost, points, purchased, inventory)


__all__ = ["TrainingPurchaseResult", "TrainingPurchaseSqlRepository"]
