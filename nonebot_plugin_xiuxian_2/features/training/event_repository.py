from __future__ import annotations

from ...core.numeric import as_int_like, require_exact_integer, bind_sqlite_param

from ...core.errors import DomainError
from ...core.player_reasons import reason_text
from ...core.snapshot_reason import first_difference

import json
from pathlib import Path
from typing import Any, Callable, Mapping

from ...infrastructure.database.attached_uow import AttachedDatabaseUnitOfWork
from ...infrastructure.database import DatabaseUnitOfWork


class TrainingEventSqlRepository:
    """Persist one frozen training event across the game and player databases."""

    _FIELDS = (
        "progress",
        "last_time",
        "points",
        "completed",
        "max_progress",
        "last_event",
        "weekly_purchases",
    )

    def __init__(self, game_database: str | Path, player_database: str | Path) -> None:
        self.game_database = str(game_database)
        self.player_database = str(player_database)

    @staticmethod
    def _reject(reason: str, subject: str = "actor") -> None:
        raise DomainError(reason, "training event projection rejected", {"reason": reason, "subject": subject})

    @staticmethod
    def _state_value(field: str, value: Any) -> str:
        if field == "points":
            return bind_sqlite_param(require_exact_integer(value, field="training_points", subject="actor"), exact=True)
        if field == "weekly_purchases":
            raw = value
            if isinstance(raw, str):
                try:
                    raw = json.loads(raw) if raw else {}
                except (TypeError, ValueError, json.JSONDecodeError):
                    raw = {}
            if not isinstance(raw, dict):
                raw = {}
            return json.dumps(raw, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        return str(value)

    @classmethod
    def _state_matches(cls, current: Mapping[str, Any], expected: Mapping[str, Any], fields=None) -> bool:
        for field in cls._FIELDS if fields is None else fields:
            actual = current.get(field)
            wanted = expected.get(field)
            if field == "weekly_purchases":
                try:
                    actual_value = json.loads(str(actual)) if actual not in (None, "") else {}
                except (TypeError, ValueError, json.JSONDecodeError):
                    actual_value = {}
                if actual_value == wanted:
                    continue
            elif field == "points":
                if require_exact_integer(actual, field="training_points", subject="actor") == require_exact_integer(wanted, field="training_points", subject="actor"):
                    continue
            elif field in {"progress", "completed", "max_progress"}:
                if require_exact_integer(actual, field=field, subject="actor") == require_exact_integer(wanted, field=field, subject="actor"):
                    continue
            elif str(actual) == str(wanted):
                continue
            return False
        return True

    @staticmethod
    def _payload(
        user_id: str,
        expected_state: Mapping[str, Any],
        state: Mapping[str, Any],
        expected_user: Mapping[str, Any],
        stone_delta: int,
        exp_delta: int,
        hp_delta: int,
        rewards: tuple[tuple[int, str, str, int], ...],
        max_goods_num: int,
    ) -> str:
        return json.dumps(
            [
                user_id,
                dict(expected_state),
                dict(state),
                dict(expected_user),
                stone_delta,
                exp_delta,
                hp_delta,
                rewards,
                max_goods_num,
            ],
            ensure_ascii=True,
            sort_keys=True,
            default=str,
        )

    @staticmethod
    def _duplicate(previous: Mapping[str, Any], user_id: str) -> dict[str, Any]:
        if str(previous.get("payload", "")) == "":
            return {"status": "operation_conflict", "message": ""}
        try:
            stored = json.loads(str(previous["payload"]))
            if str(stored[0]) != user_id or not isinstance(stored[2], dict):
                return {"status": "operation_conflict", "message": ""}
            fallback = str(stored[2].get("last_event", ""))
        except (IndexError, TypeError, ValueError, json.JSONDecodeError):
            return {"status": "operation_conflict", "message": ""}
        result_json = previous.get("result_json")
        if result_json:
            try:
                result = json.loads(str(result_json))
                if isinstance(result, dict) and result.get("message") is not None:
                    fallback = str(result.get("message", fallback))
            except (TypeError, ValueError, json.JSONDecodeError):
                pass
        return {"status": "duplicate", "message": fallback}

    @staticmethod
    def _plan_json(plan: Mapping[str, Any]) -> str:
        return json.dumps(
            dict(plan), ensure_ascii=True, sort_keys=True, default=str, separators=(",", ":")
        )

    def get_result(self, operation_id: str, user_id: str) -> dict[str, Any]:
        operation_id, user_id = str(operation_id).strip(), str(user_id).strip()
        if not operation_id or not user_id or not Path(self.game_database).is_file():
            return {"status": "schema_missing", "message": ""}
        with DatabaseUnitOfWork(self.game_database, read_only=True) as uow:
            tables = {
                str(row["name"]).casefold()
                for row in uow.query_all("SELECT name FROM sqlite_master WHERE type='table'")
            }
            if "training_event_operations" not in tables:
                return {"status": "schema_missing", "message": ""}
            columns = {
                str(row["name"]).casefold()
                for row in uow.query_all('PRAGMA table_info("training_event_operations")')
            }
            result_column = ",result_json" if "result_json" in columns else ""
            previous = uow.query_one(
                f"SELECT payload{result_column} FROM training_event_operations WHERE operation_id=?",
                (operation_id,),
            )
        return {"status": "missing", "message": ""} if previous is None else self._duplicate(previous, user_id)

    def get_plan(self, operation_id: str, user_id: str) -> dict[str, Any]:
        operation_id, user_id = str(operation_id).strip(), str(user_id).strip()
        if not operation_id or not user_id or not Path(self.game_database).is_file():
            return {"status": "schema_missing"}
        with DatabaseUnitOfWork(self.game_database, read_only=True) as uow:
            tables = {
                str(row["name"]).casefold()
                for row in uow.query_all("SELECT name FROM sqlite_master WHERE type='table'")
            }
            if "training_event_resolutions" not in tables:
                return {"status": "schema_missing"}
            row = uow.query_one(
                "SELECT user_id,plan_json FROM training_event_resolutions WHERE operation_id=?",
                (operation_id,),
            )
        if row is None:
            return {"status": "missing"}
        if str(row["user_id"]) != user_id:
            return {"status": "operation_conflict"}
        try:
            plan = json.loads(str(row["plan_json"]))
        except (TypeError, ValueError, json.JSONDecodeError):
            return {"status": "plan_invalid", "reason": "training_event_plan_invalid", "subject": "receipt"}
        return {"status": "frozen", "plan": plan} if isinstance(plan, dict) else {
            "status": "plan_invalid", "reason": "training_event_plan_invalid", "subject": "receipt",
        }

    def freeze_plan(
        self, operation_id: str, user_id: str, plan: Mapping[str, Any]
    ) -> dict[str, Any]:
        operation_id, user_id = str(operation_id).strip(), str(user_id).strip()
        if not operation_id or not user_id or not plan:
            raise ValueError("operation_id, user_id and a non-empty plan are required")
        if not Path(self.game_database).is_file():
            return {"status": "schema_missing"}
        with DatabaseUnitOfWork(self.game_database, immediate=True) as uow:
            tables = {
                str(row["name"]).casefold()
                for row in uow.query_all("SELECT name FROM sqlite_master WHERE type='table'")
            }
            if "training_event_resolutions" not in tables:
                return {"status": "schema_missing"}
            row = uow.query_one(
                "SELECT user_id,plan_json FROM training_event_resolutions WHERE operation_id=?",
                (operation_id,),
            )
            if row is None:
                plan_json = self._plan_json(plan)
                inserted = uow.execute(
                    "INSERT INTO training_event_resolutions(operation_id,user_id,plan_json) VALUES(?,?,?)",
                    (operation_id, user_id, plan_json),
                )
                row = uow.query_one(
                    "SELECT user_id,plan_json FROM training_event_resolutions WHERE operation_id=?",
                    (operation_id,),
                )
                if inserted.rowcount != 1 or row is None or str(row["user_id"]) != user_id or row["plan_json"] != plan_json:
                    self._reject("training_event_plan_write_rejected", "receipt")
        if str(row["user_id"]) != user_id:
            return {"status": "operation_conflict"}
        try:
            frozen = json.loads(str(row["plan_json"]))
        except (TypeError, ValueError, json.JSONDecodeError):
            return {"status": "plan_invalid", "reason": "training_event_plan_invalid", "subject": "receipt"}
        return {"status": "frozen", "plan": frozen} if isinstance(frozen, dict) else {
            "status": "plan_invalid", "reason": "training_event_plan_invalid", "subject": "receipt",
        }

    def apply_frozen(self, operation_id: str, user_id: str) -> dict[str, Any]:
        resolution = self.get_plan(operation_id, user_id)
        if resolution.get("status") != "frozen":
            if resolution.get("status") == "missing":
                result = self.get_result(operation_id, user_id)
                if result.get("status") != "missing":
                    return result
            return {**resolution, "message": ""}
        plan = resolution["plan"]
        required = {
            "expected_state", "state", "expected_user", "stone_delta", "exp_delta",
            "hp_delta", "items", "max_goods_num",
        }
        if not required.issubset(plan):
            return {"status": "plan_invalid", "reason": "training_event_plan_invalid", "subject": "receipt", "message": ""}
        return self.apply(
            operation_id=operation_id,
            user_id=user_id,
            expected_state=plan["expected_state"],
            state=plan["state"],
            expected_user=plan["expected_user"],
            stone_delta=plan["stone_delta"],
            exp_delta=plan["exp_delta"],
            hp_delta=plan["hp_delta"],
            items=plan["items"],
            max_goods_num=plan["max_goods_num"],
            _require_frozen_plan=True,
        )

    def resume_event(self, operation_id: str, user_id: str) -> dict[str, Any] | None:
        result = self.get_result(operation_id, user_id)
        if result["status"] != "missing":
            return result
        plan = self.get_plan(operation_id, user_id)
        if plan["status"] == "missing":
            return None
        if plan["status"] != "frozen":
            return {**plan, "message": ""}
        return self.apply_frozen(operation_id, user_id)

    def run_event(
        self,
        operation_id: str,
        user_id: str,
        plan_factory: Callable[[], Mapping[str, Any]],
    ) -> dict[str, Any]:
        resumed = self.resume_event(operation_id, user_id)
        if resumed is not None:
            return resumed
        plan = dict(plan_factory())
        plan_status = str(plan.pop("status", "ready"))
        if plan_status != "ready":
            return {**plan, "status": plan_status, "message": ""}
        frozen = self.freeze_plan(operation_id, user_id, plan)
        if frozen.get("status") != "frozen":
            return {**frozen, "message": ""}
        return self.apply_frozen(operation_id, user_id)

    @staticmethod
    def _inventory_columns(uow: AttachedDatabaseUnitOfWork) -> set[str]:
        return {str(row["name"]) for row in uow.query_all("PRAGMA table_info(back)")}

    @classmethod
    def _verify_item(cls, uow, user_id, item_id, expected, columns):
        saved = uow.query_one(
            "SELECT goods_num" + (",bind_num" if "bind_num" in columns else "")
            + " FROM back WHERE user_id=? AND goods_id=?", (user_id, item_id),
        )
        if (saved is None or require_exact_integer(saved["goods_num"], field="inventory", subject="actor") != expected[0]
                or ("bind_num" in columns and require_exact_integer(saved["bind_num"], field="inventory", subject="actor") != expected[1])):
            cls._reject("training_event_inventory_write_rejected", f"item:{item_id}")

    @classmethod
    def _apply_item(
        cls,
        uow: AttachedDatabaseUnitOfWork,
        *,
        user_id: str,
        item_id: int,
        name: str,
        item_type: str,
        amount: int,
        timestamp: str,
        columns: set[str],
    ) -> tuple[int, int]:
        row = uow.query_one(
            "SELECT COALESCE(goods_num,0) AS goods_num"
            + (",COALESCE(bind_num,0) AS bind_num" if "bind_num" in columns else "")
            + " FROM back WHERE user_id=? AND goods_id=?",
            (user_id, item_id),
        )
        current = require_exact_integer(row["goods_num"], field="inventory", subject="actor") if row else 0
        bound = require_exact_integer(row["bind_num"], field="inventory", subject="actor") if row and "bind_num" in columns else 0
        expected = (current + amount, bound + amount if amount > 0 else min(bound, current + amount))
        if amount > 0 and row is None:
            fields = ["user_id", "goods_id", "goods_name", "goods_type", "goods_num"]
            values: list[Any] = [user_id, item_id, name, item_type, amount]
            if "create_time" in columns:
                fields.append("create_time")
                values.append(timestamp)
            if "update_time" in columns:
                fields.append("update_time")
                values.append(timestamp)
            if "bind_num" in columns:
                fields.append("bind_num")
                values.append(amount)
            changed = uow.execute(
                f"INSERT INTO back({','.join(fields)}) VALUES({','.join('?' for _ in values)})",
                tuple(values),
            )
            if changed.rowcount != 1:
                cls._reject("training_event_inventory_write_rejected", f"item:{item_id}")
            cls._verify_item(uow, user_id, item_id, expected, columns)
            return expected
        if current + amount < 0:
            raise ValueError("item_missing")
        if "bind_num" in columns:
            assignment = "goods_num=?,bind_num=?"
            values = [bind_sqlite_param(value, exact=True) for value in expected]
        else:
            assignment = "goods_num=?"
            values = [bind_sqlite_param(expected[0], exact=True)]
        if "goods_name" in columns:
            assignment = "goods_name=?,goods_type=?," + assignment
            values = [name, item_type, *values]
        if "update_time" in columns:
            assignment += ",update_time=?"
            values.append(timestamp)
        values.extend((user_id, item_id))
        changed = uow.execute(
            f"UPDATE back SET {assignment} WHERE user_id=? AND goods_id=?",
            tuple(values),
        )
        if changed.rowcount != 1:
            cls._reject("training_event_inventory_write_rejected", f"item:{item_id}")
        cls._verify_item(uow, user_id, item_id, expected, columns)
        return expected

    def apply(
        self,
        *,
        operation_id: str,
        user_id: str,
        expected_state: Mapping[str, Any],
        state: Mapping[str, Any],
        expected_user: Mapping[str, Any],
        stone_delta: int = 0,
        exp_delta: int = 0,
        hp_delta: int = 0,
        items: Any = (),
        max_goods_num: int = 0,
        _require_frozen_plan: bool = False,
    ) -> dict[str, Any]:
        operation_id, user_id = str(operation_id).strip(), str(user_id).strip()
        if not operation_id or not user_id:
            raise ValueError("operation_id and user_id are required")
        expected_state, state, expected_user = dict(expected_state), dict(state), dict(expected_user)
        stone_delta, exp_delta, hp_delta, max_goods_num = map(
            int, (stone_delta, exp_delta, hp_delta, max_goods_num)
        )
        rewards = tuple(
            (
                int(item["id"]),
                str(item["name"]),
                str(item["type"]),
                int(item["amount"]),
            )
            for item in items
            if int(item["amount"]) != 0
        )
        payload = self._payload(
            user_id,
            expected_state,
            state,
            expected_user,
            stone_delta,
            exp_delta,
            hp_delta,
            rewards,
            max_goods_num,
        )
        timestamp = str(state.get("last_time") or "")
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
            required_game_tables = {"user_xiuxian", "back", "training_event_operations"}
            if _require_frozen_plan:
                required_game_tables.add("training_event_resolutions")
            if not required_game_tables.issubset(game_tables):
                return {"status": "schema_missing", "message": "训练事件 schema 尚未迁移。"}
            if not {"training", "statistics"}.issubset(player_tables):
                return {"status": "schema_missing", "message": "训练玩家 schema 尚未迁移。"}
            stats_columns = {
                str(row["name"])
                for row in uow.query_all("PRAGMA player_data.table_info(statistics)")
            }
            if "历练次数" not in stats_columns:
                return {"status": "schema_missing", "message": "训练统计 schema 尚未迁移。"}

            operation_columns = {
                str(row["name"])
                for row in uow.query_all("PRAGMA table_info(training_event_operations)")
            }
            result_column = ",result_json" if "result_json" in operation_columns else ""
            previous = uow.query_one(
                f"SELECT payload{result_column} FROM training_event_operations WHERE operation_id=?",
                (operation_id,),
            )
            if previous is not None:
                if str(previous["payload"]) != payload:
                    return {"status": "operation_conflict", "message": ""}
                return self._duplicate(previous, user_id)

            if _require_frozen_plan:
                frozen = uow.query_one(
                    "SELECT user_id,plan_json FROM training_event_resolutions WHERE operation_id=?",
                    (operation_id,),
                )
                if frozen is None or str(frozen["user_id"]) != user_id:
                    return {"status": "operation_conflict", "message": ""}
                try:
                    frozen_plan = json.loads(str(frozen["plan_json"]))
                except (TypeError, ValueError, json.JSONDecodeError):
                    return {"status": "plan_invalid", "reason": "training_event_plan_invalid", "subject": "receipt", "message": ""}
                expected_plan = {
                    "expected_state": expected_state,
                    "state": state,
                    "expected_user": expected_user,
                    "stone_delta": stone_delta,
                    "exp_delta": exp_delta,
                    "hp_delta": hp_delta,
                    "items": [
                        {"id": item_id, "name": name, "type": item_type, "amount": amount}
                        for item_id, name, item_type, amount in rewards
                    ],
                    "max_goods_num": max_goods_num,
                    "message": str(state.get("last_event", "")),
                }
                if self._plan_json(frozen_plan) != self._plan_json(expected_plan):
                    return {"status": "operation_conflict", "message": ""}

            user = uow.query_one(
                "SELECT stone,exp,hp,mp FROM user_xiuxian WHERE user_id=?",
                (user_id,),
            )
            wanted = tuple(as_int_like(expected_user.get(key)) for key in ("stone", "exp", "hp", "mp"))
            actual_user = (
                tuple(as_int_like(user[key]) for key in ("stone", "exp", "hp", "mp"))
                if user is not None
                else None
            )
            if actual_user != wanted:
                reason = "user_missing" if user is None else first_difference(actual_user, wanted, ("stone_changed", "exp_changed", "hp_changed", "mp_changed"))
                return {"status": "state_changed", "reason": reason, "subject": "actor", "message": reason_text(reason)}

            current = uow.query_one(
                "SELECT progress,last_time,points,completed,max_progress,last_event,weekly_purchases "
                "FROM player_data.training WHERE user_id=?",
                (user_id,),
            )
            if current is None or not self._state_matches(current, expected_state):
                reasons = ("training_progress_changed", "training_last_time_changed", "training_points_changed", "training_completed_changed", "training_max_progress_changed", "training_event_changed", "weekly_purchase_changed")
                reason = "training_missing" if current is None else next(reason for field, reason in zip(self._FIELDS, reasons) if not self._state_matches(current, expected_state, (field,)))
                return {"status": "state_changed", "reason": reason, "subject": "actor", "message": reason_text(reason)}

            columns = self._inventory_columns(uow)
            for item_id, _, _, amount in rewards:
                inventory = uow.query_one(
                    "SELECT COALESCE(goods_num,0) AS goods_num FROM back WHERE user_id=? AND goods_id=?",
                    (user_id, item_id),
                )
                count = int(inventory["goods_num"]) if inventory else 0
                if count + amount < 0:
                    return {"status": "item_missing", "reason": "item_missing", "subject": f"item:{item_id}", "message": "历练物品数量不足。"}
                if amount > 0 and count + amount > max_goods_num:
                    return {"status": "inventory_full", "reason": "inventory_full", "subject": f"item:{item_id}", "message": "背包容量不足。"}
            for total, reason in ((wanted[0] + stone_delta, "stone_insufficient"), (wanted[1] + exp_delta, "exp_insufficient"), (wanted[2] + hp_delta, "hp_insufficient")):
                if total < 0:
                    return {"status": "resource_missing", "reason": reason, "subject": "actor", "message": reason_text(reason)}

            assignments = ",".join(f'"{field}"=?' for field in self._FIELDS)
            changed = uow.execute(
                f"UPDATE player_data.training SET {assignments} WHERE user_id=?",
                tuple(self._state_value(field, state.get(field)) for field in self._FIELDS) + (user_id,),
            )
            if changed.rowcount != 1:
                self._reject("training_event_write_rejected")
            assets = uow.execute(
                "UPDATE user_xiuxian SET stone=xiuxian_int_store(xiuxian_int_add(COALESCE(stone,0),?,'stone','actor')),"
                "exp=xiuxian_int_store(xiuxian_int_add(COALESCE(exp,0),?,'exp','actor')),"
                "hp=xiuxian_int_store(xiuxian_int_add(COALESCE(hp,0),?,'hp','actor')) WHERE user_id=?",
                (bind_sqlite_param(stone_delta, exact=True), bind_sqlite_param(exp_delta, exact=True),
                 bind_sqlite_param(hp_delta, exact=True), user_id),
            )
            if assets.rowcount != 1:
                self._reject("training_player_write_rejected")
            expected_inventory = {}
            for item_id, name, item_type, amount in rewards:
                expected_inventory[item_id] = self._apply_item(
                    uow,
                    user_id=user_id,
                    item_id=item_id,
                    name=name,
                    item_type=item_type,
                    amount=amount,
                    timestamp=timestamp,
                    columns=columns,
                )
            old_stats = uow.query_one('SELECT "历练次数" FROM player_data.statistics WHERE user_id=?', (user_id,))
            count = require_exact_integer(old_stats["历练次数"] or 0, field="training_count", subject="actor") if old_stats else 0
            statistics = uow.execute(
                'INSERT INTO player_data.statistics(user_id,"历练次数") VALUES(?,1) '
                'ON CONFLICT(user_id) DO UPDATE SET "历练次数"='
                'xiuxian_int_store(xiuxian_int_add(COALESCE(player_data.statistics."历练次数",0),1,\'training_count\',\'actor\'))',
                (user_id,),
            )
            if statistics.rowcount != 1:
                self._reject("training_event_statistics_write_rejected", "player_statistics")
            message = str(state.get("last_event", ""))
            result_json = json.dumps({"status": "applied", "message": message}, ensure_ascii=False)
            if "result_json" in operation_columns:
                receipt = uow.execute(
                    "INSERT INTO training_event_operations(operation_id,payload,result_json) VALUES(?,?,?)",
                    (
                        operation_id,
                        payload,
                        result_json,
                    ),
                )
            else:
                # A pre-migration two-column table can still receive a
                # compatible payload; startup migration will add the richer
                # result projection on the next normal boot.
                receipt = uow.execute(
                    "INSERT INTO training_event_operations(operation_id,payload) VALUES(?,?)",
                    (operation_id, payload),
                )
            if receipt.rowcount != 1:
                self._reject("training_event_receipt_write_rejected", "receipt")
            if _require_frozen_plan:
                uow.execute(
                    "DELETE FROM training_event_resolutions WHERE operation_id=?",
                    (operation_id,),
                )
                if uow.query_one("SELECT 1 FROM training_event_resolutions WHERE operation_id=?", (operation_id,)):
                    self._reject("training_event_plan_cleanup_rejected", "receipt")
            saved_receipt = uow.query_one(
                f"SELECT payload{result_column} FROM training_event_operations WHERE operation_id=?", (operation_id,),
            )
            if (saved_receipt is None or saved_receipt["payload"] != payload
                    or ("result_json" in operation_columns and saved_receipt["result_json"] != result_json)):
                self._reject("training_event_receipt_write_rejected", "receipt")
            saved_state = uow.query_one(
                "SELECT progress,last_time,points,completed,max_progress,last_event,weekly_purchases "
                "FROM player_data.training WHERE user_id=?", (user_id,),
            )
            if saved_state is None or not self._state_matches(saved_state, state):
                self._reject("training_event_projection_mismatch")
            saved_user = uow.query_one("SELECT stone,exp,hp,mp FROM user_xiuxian WHERE user_id=?", (user_id,))
            expected_assets = tuple(value + delta for value, delta in zip(wanted, (stone_delta, exp_delta, hp_delta, 0)))
            if (saved_user is None or tuple(require_exact_integer(saved_user[key], field=key, subject="actor")
                    for key in ("stone", "exp", "hp")) != expected_assets[:3] or saved_user["mp"] != user["mp"]):
                self._reject("training_event_player_projection_mismatch")
            saved_stats = uow.query_one('SELECT "历练次数" FROM player_data.statistics WHERE user_id=?', (user_id,))
            if saved_stats is None or require_exact_integer(saved_stats["历练次数"], field="training_count", subject="actor") != count + 1:
                self._reject("training_event_statistics_write_rejected", "player_statistics")
            for item_id, expected in expected_inventory.items():
                self._verify_item(uow, user_id, item_id, expected, columns)
            return {"status": "applied", "message": message}


__all__ = ["TrainingEventSqlRepository"]
