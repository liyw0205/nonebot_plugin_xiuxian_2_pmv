from __future__ import annotations

from ...core.numeric import as_int_like, sqlite_int_compare
from ...core.errors import DomainError

from pathlib import Path
from typing import Any, Protocol

import json

from ...infrastructure.database import DatabaseUnitOfWork
from ...infrastructure.clock import SystemClock
from .team_repository import DungeonTeamRepository


class _DungeonExitWriteRejected(DomainError):
    def __init__(self, reason: str, user_id: str) -> None:
        super().__init__(reason, reason, {"subject": user_id})


DUNGEON_EXPLORE_WRITE_REJECTIONS = tuple(
    f"dungeon_explore_{step}_{failure}"
    for step in ("intent", "prepared", "resources", "inventory", "receipt")
    for failure in ("write_rejected", "projection_mismatch")
) + ("dungeon_progress_write_rejected", "dungeon_progress_projection_mismatch")


class DungeonRepository(Protocol):
    def purchase(self, *args: Any, **kwargs: Any) -> Any: ...
    def operation_result(self, *args: Any, **kwargs: Any) -> Any: ...
    def replay(self, *args: Any, **kwargs: Any) -> Any: ...
    def prepare(self, *args: Any, **kwargs: Any) -> Any: ...
    def prepare_intent(self, *args: Any, **kwargs: Any) -> Any: ...
    def prepare_resolution(self, *args: Any, **kwargs: Any) -> Any: ...
    def settle(self, *args: Any, **kwargs: Any) -> Any: ...
    def resolve_rejection(self, *args: Any, **kwargs: Any) -> Any: ...
    def operation_session_result(self, *args: Any, **kwargs: Any) -> Any: ...
    def session_transition(self, *args: Any, **kwargs: Any) -> Any: ...


class LegacyDungeonRepository:
    def __init__(self, game_database: str | Path, player_database: str | Path) -> None:
        self.game_database = str(game_database)
        self.player_database = str(player_database)

    def _purchase_service(self):
        from ...compatibility.legacy_dungeon_purchase import DungeonPurchaseService

        return DungeonPurchaseService(self.game_database)

    def _explore_service(self):
        from ...compatibility.legacy_dungeon_explore import DungeonExploreOperationService

        return DungeonExploreOperationService(self.game_database, self.player_database)

    def purchase(self, *args: Any, **kwargs: Any) -> Any:
        return self._purchase_service().purchase(*args, **kwargs)

    def operation_result(self, *args: Any, **kwargs: Any) -> Any:
        return self._purchase_service().operation_result(*args, **kwargs)

    def replay(self, *args: Any, **kwargs: Any) -> Any:
        return self._explore_service().replay(*args, **kwargs)

    def prepare(self, *args: Any, **kwargs: Any) -> Any:
        return self._explore_service().prepare(*args, **kwargs)

    def prepare_intent(self, *args: Any, **kwargs: Any) -> Any:
        return self._explore_service().prepare_intent(*args, **kwargs)

    def prepare_resolution(self, *args: Any, **kwargs: Any) -> Any:
        return self._explore_service().prepare_resolution(*args, **kwargs)

    def settle(self, *args: Any, **kwargs: Any) -> Any:
        return self._explore_service().settle(*args, **kwargs)

    def resolve_rejection(self, *args: Any, **kwargs: Any) -> Any:
        return self._explore_service().resolve_rejection(*args, **kwargs)

    def operation_session_result(self, operation_id: str, user_id: str, action: str) -> Any:
        from ...compatibility.legacy_dungeon_session import DungeonSessionService
        return DungeonSessionService(self.player_database).operation_result(operation_id, user_id, action)

    def session_transition(self, operation_id: str, user_id: str, expected: dict[str, Any], dungeon: dict[str, Any], action: str) -> Any:
        from ...compatibility.legacy_dungeon_session import DungeonSessionService
        service = DungeonSessionService(self.player_database)
        return getattr(service, action)(operation_id, user_id, expected, dungeon)


class DungeonPurchaseSqlRepository(LegacyDungeonRepository):
    REJECTIONS = {"stone_insufficient": "灵石不足，无法兑换。", "inventory_full": "背包中该物品数量已达上限。", "state_changed": "兑换未结算：数据刚被其他操作改动，请重试。", "user_missing": "未找到道友数据，兑换失败。"}

    def __init__(self, game_database: str | Path, player_database: str | Path, *, clock: Any = None) -> None:
        super().__init__(game_database, player_database)
        self.clock = clock or SystemClock()

    @staticmethod
    def _payload(user_id: str, item_id: int, quantity: int, bind_flag: int) -> str:
        return json.dumps([user_id, item_id, quantity, bind_flag], ensure_ascii=True, separators=(",", ":"))

    def operation_result(self, operation_id: str, user_id: str, item_id: int, quantity: int, bind_flag: int = 1) -> dict[str, Any] | None:
        payload = self._payload(str(user_id), int(item_id), int(quantity), int(bind_flag))
        with DatabaseUnitOfWork(self.game_database) as uow:
            row = uow.query_one("SELECT payload,result_status,quantity,cost,stone,inventory,response FROM dungeon_purchase_operations WHERE operation_id=?", (str(operation_id),))
        if row is None:
            return None
        if str(row["payload"]) != payload:
            return self._result("state_changed", int(quantity), 0, 0, 0, "", reason="operation_conflict")
        status = "duplicate" if str(row["result_status"]) == "applied" else str(row["result_status"])
        return {"status": status, "quantity": int(row["quantity"]), "cost": int(row["cost"]), "stone": as_int_like(row["stone"]), "inventory": int(row["inventory"]), "response": str(row["response"]), "reason": self._receipt_reason(status, row["response"])}

    def purchase(self, operation_id: str, user_id: str, item_id: int, item_name: str, item_type: str, quantity: int, unit_cost: int, expected_stone: int, max_goods: int, bind_flag: int = 1) -> dict[str, Any]:
        operation_id = str(operation_id).strip()
        user_id, item_name, item_type = str(user_id), str(item_name), str(item_type)
        item_id, quantity, unit_cost, expected_stone, max_goods, bind_flag = map(
            int, (item_id, quantity, unit_cost, expected_stone, max_goods, bind_flag)
        )
        payload = self._payload(user_id, item_id, quantity, bind_flag)
        cost = quantity * unit_cost
        with DatabaseUnitOfWork(self.game_database, immediate=True) as uow:
            old = uow.query_one(
                "SELECT payload,result_status,quantity,cost,stone,inventory,response "
                "FROM dungeon_purchase_operations WHERE operation_id=?",
                (operation_id,),
            )
            if old:
                if str(old["payload"]) != payload:
                    return self._result(
                        "state_changed", quantity, cost, 0, 0, item_name,
                        reason="operation_conflict",
                    )
                status = "duplicate" if str(old["result_status"]) == "applied" else str(old["result_status"])
                return {
                    "status": status,
                    "quantity": int(old["quantity"]),
                    "cost": int(old["cost"]),
                    "stone": as_int_like(old["stone"]),
                    "inventory": int(old["inventory"]),
                    "response": str(old["response"]),
                    "reason": self._receipt_reason(status, old["response"]),
                }

            user = uow.query_one(
                "SELECT COALESCE(stone,0) AS stone FROM user_xiuxian WHERE user_id=?",
                (user_id,),
            )
            if user is None:
                return self._record(
                    uow, operation_id, payload,
                    self._result("user_missing", quantity, cost, 0, 0, item_name),
                )
            stone = as_int_like(user["stone"])
            if stone != expected_stone:
                return self._record(
                    uow, operation_id, payload,
                    self._result("state_changed", quantity, cost, stone, 0, item_name, reason="stone_changed"),
                )
            if stone < cost:
                return self._record(
                    uow, operation_id, payload,
                    self._result("stone_insufficient", quantity, cost, stone, 0, item_name),
                )

            item = uow.query_one(
                "SELECT COALESCE(goods_num,0) AS goods_num,COALESCE(bind_num,0) AS bind_num "
                "FROM back WHERE user_id=? AND goods_id=?",
                (user_id, item_id),
            )
            inventory, bound = (
                (int(item["goods_num"]), int(item["bind_num"])) if item else (0, 0)
            )
            if inventory < 0 or bound < 0 or bound > inventory:
                return self._record(
                    uow, operation_id, payload,
                    self._result("state_changed", quantity, cost, stone, inventory, item_name, reason="inventory_invalid"),
                )
            if inventory + quantity > max_goods:
                return self._record(
                    uow, operation_id, payload,
                    self._result("inventory_full", quantity, cost, stone, inventory, item_name),
                )

            new_stone, new_inventory = stone - cost, inventory + quantity
            new_bound = bound + (quantity if bind_flag else 0)
            now = self.clock.now().isoformat()
            changed = uow.execute(
                "UPDATE user_xiuxian SET stone=xiuxian_int_store(?,'stone','actor') "
                "WHERE user_id=? AND xiuxian_int_cmp(COALESCE(stone,0),?,1,'stone','actor')=0",
                (new_stone, user_id, expected_stone),
            )
            saved_stone = uow.query_one(
                "SELECT stone FROM user_xiuxian WHERE user_id=?", (user_id,)
            )
            if (
                changed.rowcount != 1
                or saved_stone is None
                or as_int_like(saved_stone["stone"]) != new_stone
            ):
                self._raise_write_rejected(
                    "dungeon_purchase_stone_write_rejected", "actor"
                )

            inventory_write = uow.execute(
                "INSERT INTO back(user_id,goods_id,goods_name,goods_type,goods_num,create_time,update_time,bind_num) "
                "VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(user_id,goods_id) DO UPDATE SET "
                "goods_name=excluded.goods_name,goods_type=excluded.goods_type,"
                "goods_num=back.goods_num+excluded.goods_num,"
                "bind_num=COALESCE(back.bind_num,0)+excluded.bind_num,"
                "update_time=excluded.update_time",
                (user_id,item_id,item_name,item_type,quantity,now,now,quantity if bind_flag else 0),
            )
            saved_item = uow.query_one(
                "SELECT goods_name,goods_type,goods_num,bind_num FROM back "
                "WHERE user_id=? AND goods_id=?",
                (user_id, item_id),
            )
            if (
                inventory_write.rowcount != 1
                or saved_item is None
                or str(saved_item["goods_name"]) != item_name
                or str(saved_item["goods_type"]) != item_type
                or as_int_like(saved_item["goods_num"]) != new_inventory
                or as_int_like(saved_item["bind_num"]) != new_bound
            ):
                self._raise_write_rejected(
                    "dungeon_purchase_inventory_write_rejected", "inventory"
                )

            result = self._result(
                "applied", quantity, cost, new_stone, new_inventory, item_name
            )
            return self._record(uow, operation_id, payload, result)

    @staticmethod
    def _receipt_reason(status, response):
        if status != "state_changed":
            return ""
        from ...core.player_reasons import reason_text
        return next((code for code in ("stone_changed", "inventory_invalid") if reason_text(code) == str(response)), "legacy_rejection")

    def _result(self,status:str,quantity:int,cost:int,stone:int,inventory:int,item_name:str, *, reason:str="")->dict[str,Any]:
        response=f"成功兑换{item_name}×{quantity}，消耗{cost}灵石。" if status in {"applied","duplicate"} else self.REJECTIONS.get(status,"兑换失败。")
        from ...core.player_reasons import reason_text
        response = reason_text(reason) or response
        return {"status":status,"quantity":quantity,"cost":cost,"stone":stone,"inventory":inventory,"response":response,"reason":reason}

    @staticmethod
    def _raise_write_rejected(reason: str, subject: str) -> None:
        raise DomainError(
            reason,
            "dungeon purchase write did not persist the expected projection",
            {"reason": reason, "subject": subject},
        )

    @staticmethod
    def _record(uow:DatabaseUnitOfWork,operation_id:str,payload:str,result:dict[str,Any])->dict[str,Any]:
        inserted = uow.execute(
            "INSERT INTO dungeon_purchase_operations"
            "(operation_id,payload,result_status,quantity,cost,stone,inventory,response) "
            "VALUES(?,?,?,?,xiuxian_int_store(?,'stone','actor'),"
            "xiuxian_int_store(?,'stone','actor'),?,?)",
            (operation_id,payload,result["status"],result["quantity"],result["cost"],result["stone"],result["inventory"],result["response"]),
        )
        saved = uow.query_one(
            "SELECT payload,result_status,quantity,cost,stone,inventory,response "
            "FROM dungeon_purchase_operations WHERE operation_id=?",
            (operation_id,),
        )
        expected = (
            payload,
            str(result["status"]),
            int(result["quantity"]),
            int(result["cost"]),
            as_int_like(result["stone"]),
            int(result["inventory"]),
            str(result["response"]),
        )
        actual = None if saved is None else (
            str(saved["payload"]),
            str(saved["result_status"]),
            int(saved["quantity"]),
            int(saved["cost"]),
            as_int_like(saved["stone"]),
            int(saved["inventory"]),
            str(saved["response"]),
        )
        if inserted.rowcount != 1 or actual != expected:
            DungeonPurchaseSqlRepository._raise_write_rejected(
                "dungeon_purchase_receipt_write_rejected", "actor"
            )
        return result


class DungeonSessionSqlRepository(DungeonPurchaseSqlRepository):
    @staticmethod
    def _status_reason(current, expected):
        if not current:
            return "dungeon_record_missing"
        for key, value in expected.items():
            if current.get(key) != value:
                return {"dungeon_id":"dungeon_instance_changed", "dungeon_name":"dungeon_instance_changed", "dungeon_status":"dungeon_phase_changed", "current_layer":"dungeon_layer_changed", "total_layers":"dungeon_total_changed", "last_reset_date":"dungeon_reset_changed", "reset_generation":"dungeon_reset_changed", "reset_operation_id":"dungeon_reset_changed"}.get(key, "invalid_snapshot")
        return "invalid_snapshot"

    _STATUS_INTEGER_FIELDS = {"current_layer", "total_layers", "reset_generation"}
    _STATUS_FIELDS = (
        "dungeon_id", "dungeon_name", "dungeon_status", "current_layer",
        "total_layers", "last_reset_date", "reset_generation", "reset_operation_id",
    )
    _SESSION_COLUMNS = frozenset(
        {"operation_id", "payload", "result_status", "dungeon_status"}
    )
    _SESSION_STATUS_FIELDS = (
        "dungeon_id", "dungeon_status", "current_layer", "total_layers",
        "last_reset_date", "reset_generation", "reset_operation_id",
    )

    @staticmethod
    def _table_ready(
        uow: DatabaseUnitOfWork,
        table: str,
        required: set[str],
        schema: str = "main",
    ) -> bool:
        columns = {
            str(row["name"])
            for row in uow.query_all(f"PRAGMA {schema}.table_info({table})")
        }
        return required <= columns

    @staticmethod
    def _columns(uow: DatabaseUnitOfWork, table: str, schema: str = "main") -> set[str]:
        """Return a table's columns without creating or altering its schema."""
        return {
            str(row["name"])
            for row in uow.query_all(f"PRAGMA {schema}.table_info({table})")
        }

    @classmethod
    def _session_status_ready(cls, uow: DatabaseUnitOfWork) -> bool:
        return {"user_id", *cls._SESSION_STATUS_FIELDS} <= cls._columns(
            uow, "player_dungeon_status"
        )

    @classmethod
    def _settlement_schema_ready(cls, uow: DatabaseUnitOfWork) -> bool:
        return all(
            cls._table_ready(uow, table, columns, schema)
            for schema, table, columns in (
                (
                    "main",
                    "dungeon_explore_operations",
                    {
                        "operation_id",
                        "request_identity",
                        "phase",
                        "prepared_json",
                        "result_status",
                        "result_json",
                        "current_layer",
                        "dungeon_status",
                    },
                ),
                ("main", "user_xiuxian", {"user_id", "hp", "mp", "stone", "exp"}),
                ("main", "user_cd", {"user_id", "type"}),
                (
                    "main",
                    "back",
                    {
                        "user_id",
                        "goods_id",
                        "goods_name",
                        "goods_type",
                        "goods_num",
                        "create_time",
                        "update_time",
                        "bind_num",
                    },
                ),
                ("player_data", "player_dungeon_status", {"user_id", *cls._STATUS_FIELDS}),
                ("player_data", "teams", {"user_id", "leader", "members"}),
            )
        )

    @staticmethod
    def _explore_columns(uow: DatabaseUnitOfWork) -> set[str]:
        return {
            str(row["name"])
            for row in uow.query_all("PRAGMA table_info(dungeon_explore_operations)")
        }

    @staticmethod
    def _explore_write_rejected(reason: str, subject: str) -> None:
        raise DomainError(reason, reason, {"reason": reason, "subject": subject})

    @classmethod
    def _write_explore_record(cls, uow, operation_id, user_id, values, step, *, original=None):
        columns = cls._explore_columns(uow)
        previous = original if original is not None else uow.query_one(
            "SELECT * FROM dungeon_explore_operations WHERE operation_id=?", (operation_id,)
        )
        values = dict(values)
        stamp = SystemClock().now().strftime("%Y-%m-%d %H:%M:%S")
        if "updated_at" in columns:
            values["updated_at"] = stamp
        if previous is None:
            values["operation_id"] = operation_id
            if "created_at" in columns:
                values["created_at"] = stamp
            names = list(values)
            written = uow.execute(
                "INSERT INTO dungeon_explore_operations(" + ",".join(names) + ") VALUES(" + ",".join("?" for _ in names) + ")",
                tuple(values[name] for name in names),
            )
        else:
            written = uow.execute(
                "UPDATE dungeon_explore_operations SET " + ",".join(name + "=?" for name in values)
                + " WHERE operation_id=? AND phase=?",
                (*values.values(), operation_id, previous["phase"]),
            )
        if written.rowcount != 1:
            cls._explore_write_rejected(f"dungeon_explore_{step}_write_rejected", user_id)
        actual = uow.query_one("SELECT * FROM dungeon_explore_operations WHERE operation_id=?", (operation_id,))
        expected = {**(previous or {}), **values}
        if actual is None or any(actual.get(name) != value for name, value in expected.items()):
            cls._explore_write_rejected(f"dungeon_explore_{step}_projection_mismatch", user_id)

    @staticmethod
    def _schema_missing(phase: str = "") -> dict[str, Any]:
        return {
            "status": "schema_missing",
            "phase": phase,
            "result_status": "schema_missing",
            "response": {},
            "plan": {},
            "current_layer": 0,
            "dungeon_status": "",
        }

    def prepare(self, operation_id: str, user_id: str, plan: dict[str, Any]) -> dict[str, Any]:
        operation_id,user_id=str(operation_id).strip(),str(user_id);plan=dict(plan)
        if not operation_id or not plan: raise ValueError("operation and plan required")
        identity=json.dumps({"action":"explore","user_id":user_id},ensure_ascii=True,sort_keys=True);prepared=json.dumps(plan,ensure_ascii=True,sort_keys=True,separators=(",",":"))
        if not Path(self.game_database).is_file():
            return self._schema_missing()
        with DatabaseUnitOfWork(self.game_database,immediate=True) as uow:
            if not self._table_ready(
                uow,
                "dungeon_explore_operations",
                {
                    "operation_id",
                    "request_identity",
                    "phase",
                    "prepared_json",
                    "result_status",
                    "result_json",
                    "current_layer",
                    "dungeon_status",
                },
            ):
                return self._schema_missing()
            existing=self._explore_row(uow,operation_id)
            if existing:return self._explore_result(existing,identity)
            columns = self._explore_columns(uow)
            if "intent_json" in columns:
                return {
                    "status": "invalid_phase",
                    "phase": "",
                    "result_status": "intent_required",
                    "response": {},
                    "plan": {},
                    "current_layer": 0,
                    "dungeon_status": "",
                }
            uow.execute("INSERT INTO dungeon_explore_operations(operation_id,request_identity,phase,prepared_json,result_status,result_json,current_layer,dungeon_status) VALUES(?,?,'prepared',?,'','{}',0,'')", (operation_id, identity, prepared))
        return {"status":"prepared","phase":"prepared","result_status":"","response":{},"plan":plan,"current_layer":0,"dungeon_status":""}

    def prepare_intent(self, operation_id: str, user_id: str, intent: dict[str, Any]) -> dict[str, Any]:
        operation_id, user_id = str(operation_id).strip(), str(user_id)
        if not operation_id or not isinstance(intent, dict) or not intent:
            raise ValueError("operation and intent required")
        identity = json.dumps({"action": "explore", "user_id": user_id}, ensure_ascii=True, sort_keys=True)
        intent_json = json.dumps(intent, ensure_ascii=True, sort_keys=True, separators=(",", ":"))
        if not Path(self.game_database).is_file():
            return self._schema_missing()
        with DatabaseUnitOfWork(self.game_database, immediate=True) as uow:
            columns = self._explore_columns(uow)
            required = {"operation_id", "request_identity", "phase", "prepared_json", "result_status", "result_json", "current_layer", "dungeon_status", "intent_json", "updated_at"}
            if not required <= columns:
                return self._schema_missing()
            existing = self._explore_row(uow, operation_id)
            if existing:
                return self._explore_result(existing, identity)
            self._write_explore_record(uow, operation_id, user_id, {
                "request_identity": identity, "phase": "intent", "prepared_json": "{}", "intent_json": intent_json,
                "result_status": "", "result_json": "{}", "current_layer": 0, "dungeon_status": "",
            }, "intent")
        return {"status": "intent", "phase": "intent", "result_status": "", "response": {}, "intent": intent, "plan": {}, "current_layer": 0, "dungeon_status": ""}

    def prepare_resolution(self, operation_id: str, user_id: str, plan: dict[str, Any]) -> dict[str, Any]:
        operation_id, user_id = str(operation_id).strip(), str(user_id)
        if not operation_id or not isinstance(plan, dict) or not plan:
            raise ValueError("operation and plan required")
        identity = json.dumps({"action": "explore", "user_id": user_id}, ensure_ascii=True, sort_keys=True)
        prepared = json.dumps(plan, ensure_ascii=True, sort_keys=True, separators=(",", ":"))
        if not Path(self.game_database).is_file():
            return self._schema_missing()
        with DatabaseUnitOfWork(self.game_database, immediate=True) as uow:
            columns = self._explore_columns(uow)
            if not {
                "operation_id",
                "request_identity",
                "phase",
                "prepared_json",
                "result_status",
                "result_json",
                "current_layer",
                "dungeon_status",
                "intent_json",
                "updated_at",
            } <= columns:
                return self._schema_missing()
            existing = self._explore_row(uow, operation_id)
            if existing is None:
                return {"status": "missing", "phase": "", "result_status": "", "response": {}, "plan": {}, "current_layer": 0, "dungeon_status": ""}
            if str(existing["request_identity"]) != identity:
                return {"status": "operation_conflict", "phase": "", "result_status": "", "response": {}, "plan": {}, "current_layer": 0, "dungeon_status": ""}
            phase = str(existing["phase"] or "")
            if phase == "completed":
                return self._explore_result(existing, identity)
            if phase != "intent":
                return self._explore_result(existing, identity)
            self._write_explore_record(uow, operation_id, user_id, {"phase": "prepared", "prepared_json": prepared}, "prepared")
        return {"status": "prepared", "phase": "prepared", "result_status": "", "response": {}, "plan": plan, "current_layer": 0, "dungeon_status": ""}

    def resolve_rejection(self, operation_id: str, user_id: str, result_status: str, response: dict[str, Any], max_goods_num: int, current_layer: int = 0, dungeon_status: str = "") -> dict[str, Any]:
        operation_id = str(operation_id).strip()
        identity = json.dumps(
            {"action": "explore", "user_id": str(user_id)},
            ensure_ascii=True,
            sort_keys=True,
        )
        response_json = json.dumps(
            dict(response), ensure_ascii=True, sort_keys=True, separators=(",", ":")
        )
        if not operation_id or not Path(self.game_database).is_file():
            return self._schema_missing()
        with DatabaseUnitOfWork(self.game_database,immediate=True) as uow:
            columns = self._explore_columns(uow)
            # A rejection must not create a row before the durable intent
            # column is installed; migration must remain able to retry it.
            if not {
                "operation_id",
                "request_identity",
                "phase",
                "prepared_json",
                "result_status",
                "result_json",
                "current_layer",
                "dungeon_status",
            } <= columns:
                return self._schema_missing()
            existing=self._explore_row(uow,operation_id)
            if existing:
                if str(existing["request_identity"]) != identity:
                    return self._explore_result(existing, identity)
                if str(existing["phase"] or "") == "intent":
                    if not {"intent_json", "updated_at"} <= columns:
                        return self._schema_missing()
                    self._write_explore_record(uow, operation_id, str(user_id), {
                        "phase": "completed", "result_status": str(result_status), "result_json": response_json,
                        "current_layer": int(current_layer), "dungeon_status": str(dungeon_status),
                    }, "receipt")
                    return {"status": "applied", "phase": "completed", "result_status": str(result_status), "response": dict(response), "plan": {}, "intent": {}, "current_layer": int(current_layer), "dungeon_status": str(dungeon_status)}
                return self._explore_result(existing,identity)
            if not {"intent_json", "updated_at"} <= columns:
                return self._schema_missing()
            self._write_explore_record(uow, operation_id, str(user_id), {
                "request_identity": identity, "phase": "completed", "prepared_json": "{}", "intent_json": "{}",
                "result_status": str(result_status), "result_json": response_json,
                "current_layer": int(current_layer), "dungeon_status": str(dungeon_status),
            }, "receipt")
        return {"status":"applied","phase":"completed","result_status":str(result_status),"response":dict(response),"plan":{},"current_layer":int(current_layer),"dungeon_status":str(dungeon_status)}

    @staticmethod
    def _explore_row(uow: DatabaseUnitOfWork, operation_id: str):
        columns = DungeonSessionSqlRepository._explore_columns(uow)
        intent = "intent_json" if "intent_json" in columns else "'' AS intent_json"
        return uow.query_one(f"SELECT request_identity,phase,prepared_json,{intent},result_status,result_json,current_layer,dungeon_status FROM dungeon_explore_operations WHERE operation_id=?", (operation_id,))

    @staticmethod
    def _explore_result(row: Any, identity: str) -> dict[str, Any]:
        if str(row["request_identity"])!=identity:return {"status":"operation_conflict","phase":"","result_status":"","response":{},"plan":{},"current_layer":0,"dungeon_status":""}
        def load(value):
            try:return json.loads(str(value or "{}"))
            except (TypeError,ValueError):return {}
        phase = str(row["phase"] or "")
        plan = load(row["prepared_json"])
        intent = load(row["intent_json"])
        return {"status": "duplicate" if phase == "completed" else phase, "phase": phase, "result_status": str(row["result_status"] or ""), "response": load(row["result_json"]), "plan": plan, "intent": intent, "current_layer": int(row["current_layer"] or 0), "dungeon_status": str(row["dungeon_status"] or "")}

    @classmethod
    def _normalize_status(cls, value: dict[str, Any]) -> dict[str, Any]:
        return {
            key: int(raw or 0) if key in cls._STATUS_INTEGER_FIELDS else str(raw or "")
            for key, raw in value.items()
            if key in cls._STATUS_FIELDS
        }

    @staticmethod
    def _members(value: Any) -> list[str]:
        return DungeonTeamRepository._members(value)

    @classmethod
    def _current_team(cls, uow: DatabaseUnitOfWork, user_id: str) -> dict[str, Any] | None:
        table = uow.query_one("SELECT 1 AS present FROM player_data.sqlite_master WHERE type='table' AND name='teams'")
        if table is None:
            return None
        columns = {str(row["name"]) for row in uow.query_all("PRAGMA player_data.table_info(teams)")}
        selected = ["user_id", "leader", "members"]
        if "version" in columns:
            selected.append("version")
        if not {"user_id", "leader", "members"} <= columns:
            return None
        if DungeonTeamRepository._member_index_ready(uow, "player_data"):
            lookup = (
                "SELECT team_id FROM player_data.dungeon_team_members "
                "WHERE member_id=? ORDER BY team_id LIMIT 1"
            )
        else:
            lookup = (
                "SELECT t.user_id FROM player_data.teams AS t "
                "JOIN json_each(CASE WHEN json_valid(t.members) "
                "AND json_type(t.members)='array' THEN t.members ELSE '[]' END) AS m "
                "WHERE m.type IN ('text','integer') AND CAST(m.value AS TEXT)=? "
                "ORDER BY t.user_id LIMIT 1"
            )
        row = uow.query_one(
            "SELECT " + ",".join(selected) + " FROM player_data.teams "
            "WHERE user_id=(" + lookup + ")",
            (str(user_id),),
        )
        # A legacy leader omitted from members still blocks solo settlement.
        if row is None:
            row = uow.query_one(
                "SELECT " + ",".join(selected) + " FROM player_data.teams "
                "WHERE leader=? ORDER BY user_id LIMIT 1",
                (str(user_id),),
            )
        if row is None:
            return None
        result = {"team_id": str(row["user_id"]), "leader": str(row["leader"]), "members": cls._members(row["members"])}
        if "version" in columns:
            result["version"] = int(row["version"] or 0)
        return result

    @classmethod
    def _explore_conflict(cls, uow: DatabaseUnitOfWork, operation_id: str, status: str, plan: dict[str, Any], reason: str = "", subject: str = "") -> dict[str, Any]:
        expected = plan.get("expected_status") if isinstance(plan.get("expected_status"), dict) else {}
        from ...core.player_reasons import reason_text
        response = {"battle_messages": [], "reason": reason or status, "subject": subject, "message": "副本探索：" + (reason_text(reason or status) or "探索计划记录不完整，请联系管理员核对该请求。")}
        if status == "team_changed":
            response["message"] = "探索未结算：队伍已解散或成员变动，请重新组队发起。"
        elif status == "user_missing":
            response["message"] = "探索未结算：队伍成员数据已不存在，请重新发起探索。"
        elif status == "inventory_full":
            response["message"] = "背包中该物品数量已达上限，本次探索未结算。"
        row = uow.query_one("SELECT request_identity FROM dungeon_explore_operations WHERE operation_id=?", (operation_id,))
        actor = str(json.loads(row["request_identity"])["user_id"])
        cls._write_explore_record(uow, operation_id, actor, {
            "phase": "completed", "result_status": status, "result_json": json.dumps(response, ensure_ascii=True, sort_keys=True),
            "current_layer": int(expected.get("current_layer", 0) or 0), "dungeon_status": str(expected.get("dungeon_status", "") or ""),
        }, "receipt")
        return {"status": "applied", "phase": "completed", "result_status": status, "response": response, "plan": None, "current_layer": int(expected.get("current_layer", 0) or 0), "dungeon_status": str(expected.get("dungeon_status", "") or "")}

    def settle(self, operation_id: str, user_id: str, max_goods_num: int) -> dict[str, Any]:
        operation_id, user_id = str(operation_id).strip(), str(user_id)
        max_goods_num = int(max_goods_num)
        if not operation_id or max_goods_num < 0:
            raise ValueError("valid operation and inventory limit are required")
        identity = json.dumps({"action": "explore", "user_id": user_id}, ensure_ascii=True, sort_keys=True)
        if not Path(self.game_database).is_file():
            return self._schema_missing()
        with DatabaseUnitOfWork(self.game_database, immediate=True) as uow:
            if not self._table_ready(
                uow,
                "dungeon_explore_operations",
                {
                    "operation_id",
                    "request_identity",
                    "phase",
                    "prepared_json",
                    "result_status",
                    "result_json",
                    "current_layer",
                    "dungeon_status",
                },
            ):
                return self._schema_missing()
            row = self._explore_row(uow, operation_id)
            if row is None:
                return {"status": "missing", "phase": "", "result_status": "", "response": {}, "plan": {}, "current_layer": 0, "dungeon_status": ""}
            if str(row["request_identity"]) != identity:
                return {"status": "operation_conflict", "phase": "", "result_status": "", "response": {}, "plan": {}, "current_layer": 0, "dungeon_status": ""}
            if str(row["phase"]) == "completed":
                return self._explore_result(row, identity)
            if str(row["phase"]) != "prepared":
                return {"status": "invalid_phase", "phase": str(row["phase"]), "result_status": "", "response": {}, "plan": {}, "current_layer": 0, "dungeon_status": ""}
            original_record = uow.query_one("SELECT * FROM dungeon_explore_operations WHERE operation_id=?", (operation_id,))
            if not Path(self.player_database).is_file():
                return self._schema_missing("prepared")
            uow.attach_database(self.player_database, "player_data")
            if not self._settlement_schema_ready(uow):
                return self._schema_missing("prepared")
            plan = json.loads(str(row["prepared_json"] or "{}"))
            if not isinstance(plan, dict) or not isinstance(plan.get("members"), list) or not plan["members"]:
                return {"status": "invalid_plan", "phase": "prepared", "result_status": "", "response": {}, "plan": plan if isinstance(plan, dict) else {}, "current_layer": 0, "dungeon_status": ""}
            expected_status = self._normalize_status(plan.get("expected_status", {}))
            status_columns = {str(item["name"]) for item in uow.query_all("PRAGMA player_data.table_info(player_dungeon_status)")}
            required = set(self._STATUS_FIELDS) & status_columns
            if not expected_status or not required.issubset(expected_status) or any(key not in status_columns for key in expected_status):
                return self._explore_conflict(uow, operation_id, "state_changed", plan, "invalid_snapshot")
            selected = list(expected_status)
            status_row = uow.query_one("SELECT * FROM player_data.player_dungeon_status WHERE user_id=?", (user_id,))
            current_status = self._normalize_status({key: status_row[key] for key in selected} if status_row else {})
            if current_status != expected_status:
                return self._explore_conflict(uow, operation_id, "state_changed", plan, self._status_reason(current_status, expected_status), user_id)
            expected_team = plan.get("team")
            current_team = self._current_team(uow, user_id)
            if expected_team is None:
                team_matches = current_team is None
            else:
                normalized_team = {"team_id": str(expected_team.get("team_id", "")), "leader": str(expected_team.get("leader", "")), "members": self._members(expected_team.get("members", []))}
                if "version" in expected_team:
                    normalized_team["version"] = int(expected_team.get("version", 0) or 0)
                team_matches = current_team == normalized_team
            if not team_matches:
                return self._explore_conflict(uow, operation_id, "team_changed", plan)
            inventory_rows = {}
            resource_rows = {}
            seen: set[str] = set()
            for member in plan["members"]:
                member_id = str(member.get("user_id", ""))
                if not member_id or member_id in seen:
                    return {"status": "invalid_plan", "phase": "prepared", "result_status": "", "response": {}, "plan": plan, "current_layer": 0, "dungeon_status": ""}
                seen.add(member_id)
                expected = member.get("expected", {})
                user = uow.query_one("SELECT * FROM user_xiuxian WHERE user_id=?", (member_id,))
                if user is None:
                    return self._explore_conflict(uow, operation_id, "user_missing", plan)
                resource_rows[member_id] = user
                current_resources = {key: int(user[key] or 0) for key in ("hp", "mp", "stone", "exp")}
                expected_resources = {key: int(expected.get(key, 0) or 0) for key in current_resources}
                final_hp, final_mp = int(member.get("final_hp", expected_resources["hp"])), int(member.get("final_mp", expected_resources["mp"]))
                if final_hp < 1 or final_mp < 0:
                    return {"status": "invalid_plan", "phase": "prepared", "result_status": "", "response": {}, "plan": plan, "current_layer": 0, "dungeon_status": ""}
                cd = uow.query_one("SELECT COALESCE(type,0) AS type FROM user_cd WHERE user_id=? ORDER BY rowid DESC LIMIT 1", (member_id,))
                if current_resources != expected_resources or int(cd["type"] if cd else 0) != int(expected.get("cd_type", 0) or 0):
                    reason = next((key + "_changed" for key in current_resources if current_resources[key] != expected_resources[key]), "activity_type_changed")
                    return self._explore_conflict(uow, operation_id, "state_changed", plan, reason, member_id)
                for item in member.get("items", []):
                    item_id, amount = int(item.get("id", 0)), int(item.get("amount", 0))
                    if item_id <= 0 or amount <= 0:
                        return {"status": "invalid_plan", "phase": "prepared", "result_status": "", "response": {}, "plan": plan, "current_layer": 0, "dungeon_status": ""}
                    inventory = uow.query_one("SELECT * FROM back WHERE user_id=? AND goods_id=?", (member_id, item_id))
                    goods_num, bind_num = (int(inventory["goods_num"] or 0), int(inventory["bind_num"] or 0)) if inventory else (0, 0)
                    if goods_num < 0 or bind_num < 0 or bind_num > goods_num or goods_num != int(item.get("expected_num", 0) or 0) or bind_num != int(item.get("expected_bind_num", 0) or 0):
                        reason = "inventory_invalid" if goods_num < 0 or bind_num < 0 or bind_num > goods_num else "item_changed" if goods_num != int(item.get("expected_num", 0) or 0) else "bound_count_changed"
                        return self._explore_conflict(uow, operation_id, "state_changed", plan, reason, member_id)
                    if goods_num + amount > max_goods_num:
                        return self._explore_conflict(uow, operation_id, "inventory_full", plan)
                    inventory_rows[(member_id, item_id)] = inventory

            projections = []

            def check(sql, params, expected, reason, subject, integers=()):
                actual = uow.query_one(sql, params)
                if actual is None or any(
                    sqlite_int_compare(actual.get(key), value, strict=True) != 0 if key in integers
                    else actual.get(key) != value for key, value in expected.items()
                ):
                    self._explore_write_rejected(reason, subject)

            now = SystemClock().now().isoformat()
            for member in plan["members"]:
                member_id = str(member["user_id"])
                expected_user = {**resource_rows[member_id],
                                 "hp": int(member.get("final_hp", member["expected"]["hp"])),
                                 "mp": int(member.get("final_mp", member["expected"]["mp"])),
                                 "stone": as_int_like(member['expected']['stone']) + as_int_like(member.get("stone_delta", 0)),
                                 "exp": as_int_like(member['expected']['exp']) + as_int_like(member.get("exp_delta", 0))}
                written = uow.execute("UPDATE user_xiuxian SET hp=?,mp=?,stone=xiuxian_int_store(xiuxian_int_add(COALESCE(stone,0),?,'stone','actor')),exp=COALESCE(exp,0)+? WHERE user_id=?", (expected_user["hp"], expected_user["mp"], as_int_like(member.get("stone_delta", 0)), as_int_like(member.get("exp_delta", 0)), member_id))
                if written.rowcount != 1:
                    self._explore_write_rejected("dungeon_explore_resources_write_rejected", member_id)
                projection = ("SELECT * FROM user_xiuxian WHERE user_id=?", (member_id,), expected_user,
                              "dungeon_explore_resources_projection_mismatch", member_id, ("hp", "mp", "stone", "exp"))
                check(*projection)
                projections.append(projection)
                for item in member.get("items", []):
                    item_id, amount = int(item["id"]), int(item["amount"])
                    inventory = inventory_rows[(member_id, item_id)]
                    expected_item = {**(inventory or {"user_id": member_id, "goods_id": item_id, "goods_name": str(item["name"]),
                                                     "goods_type": str(item["type"]), "create_time": now}),
                                     "goods_num": int((inventory or {}).get("goods_num") or 0) + amount,
                                     "bind_num": int((inventory or {}).get("bind_num") or 0) + amount, "update_time": now}
                    subject = f"{member_id}:{item_id}"
                    written = uow.execute("INSERT INTO back(user_id,goods_id,goods_name,goods_type,goods_num,create_time,update_time,bind_num) VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(user_id,goods_id) DO UPDATE SET goods_num=back.goods_num+excluded.goods_num,bind_num=COALESCE(back.bind_num,0)+excluded.bind_num,update_time=excluded.update_time", (member_id, item_id, str(item["name"]), str(item["type"]), amount, now, now, amount))
                    if written.rowcount != 1:
                        self._explore_write_rejected("dungeon_explore_inventory_write_rejected", subject)
                    projection = ("SELECT * FROM back WHERE user_id=? AND goods_id=?", (member_id, item_id), expected_item,
                                  "dungeon_explore_inventory_projection_mismatch", subject, ("goods_num", "bind_num"))
                    check(*projection)
                    # Keep only the final projection if a compatible plan grants the same item twice.
                    projections = [entry for entry in projections if entry[:2] != projection[:2]]
                    projections.append(projection)
                    inventory_rows[(member_id, item_id)] = expected_item
            current_layer = int(expected_status.get("current_layer", 0))
            total_layers = int(expected_status.get("total_layers", current_layer))
            final_layer = total_layers if bool(plan.get("complete")) else min(current_layer + 1, total_layers) if bool(plan.get("advance")) else current_layer
            final_status = "completed" if final_layer >= total_layers else "exploring"
            where = " AND ".join(f"{column}=?" for column in selected)
            updated = uow.execute("UPDATE player_data.player_dungeon_status SET current_layer=?,dungeon_status=? WHERE user_id=? AND " + where, (final_layer, final_status, user_id, *(expected_status[column] for column in selected)))
            if updated.rowcount != 1:
                self._explore_write_rejected("dungeon_progress_write_rejected", user_id)
            projection = ("SELECT * FROM player_data.player_dungeon_status WHERE user_id=?", (user_id,),
                          {**status_row, "current_layer": final_layer, "dungeon_status": final_status},
                          "dungeon_progress_projection_mismatch", user_id)
            check(*projection)
            projections.append(projection)
            response = plan.get("response", {}) if isinstance(plan.get("response"), dict) else {}
            self._write_explore_record(uow, operation_id, user_id, {
                "phase": "completed", "result_status": "applied", "result_json": json.dumps(response, ensure_ascii=True, sort_keys=True),
                "current_layer": final_layer, "dungeon_status": final_status,
            }, "receipt", original=original_record)
            if final_status == "completed":
                from ..growth.sources import append_source

                for member in plan["members"]:
                    append_source(uow, operation_id=operation_id, user_id=str(member["user_id"]), event_key="dungeon_clear",
                                  amount=1, occurred_at=now)
            # Later writes and receipt triggers must not invalidate earlier member/item/progress writes.
            for projection in projections:
                check(*projection)
            return {"status": "applied", "phase": "completed", "result_status": "applied", "response": response, "plan": None, "current_layer": final_layer, "dungeon_status": final_status}

    def replay(self, operation_id: str, user_id: str) -> dict[str, Any]:
        identity = json.dumps({"action":"explore","user_id":str(user_id)}, ensure_ascii=True, sort_keys=True)
        if not Path(self.game_database).is_file():
            return {"status":"missing","phase":"","result_status":"","response":{},"plan":{},"current_layer":0,"dungeon_status":""}
        with DatabaseUnitOfWork(self.game_database, read_only=True) as uow:
            if not {
                "operation_id",
                "request_identity",
                "phase",
                "prepared_json",
                "result_status",
                "result_json",
                "current_layer",
                "dungeon_status",
            } <= self._explore_columns(uow):
                return self._schema_missing()
            row = self._explore_row(uow, str(operation_id))
        if row is None: return {"status":"missing","phase":"","result_status":"","response":{},"plan":{},"current_layer":0,"dungeon_status":""}
        return self._explore_result(row, identity)
    def operation_session_result(self, operation_id: str, user_id: str, action: str) -> dict[str, Any] | None:
        operation_id, user_id, action = str(operation_id).strip(), str(user_id), str(action)
        if not operation_id or action not in {"enter", "exit"}:
            raise ValueError("valid operation is required")
        if not Path(self.player_database).is_file():
            return {"status": "schema_missing", "dungeon_status": ""}
        with DatabaseUnitOfWork(self.player_database, read_only=True) as uow:
            if not self._table_ready(uow, "dungeon_session_operations", self._SESSION_COLUMNS):
                return {"status": "schema_missing", "dungeon_status": ""}
            row = uow.query_one(
                "SELECT payload,result_status,dungeon_status "
                "FROM dungeon_session_operations WHERE operation_id=?",
                (operation_id,),
            )
            if row is None and not self._session_status_ready(uow):
                return {"status": "schema_missing", "dungeon_status": ""}
        if row is None:
            return None
        try:
            payload = json.loads(str(row["payload"]))
        except (TypeError, ValueError, json.JSONDecodeError):
            return {"status": "state_changed", "dungeon_status": str(row["dungeon_status"]), "reason":"receipt_corrupt"}
        if (
            not isinstance(payload, dict)
            or str(payload.get("user_id", "")) != user_id
            or str(payload.get("action", "")) != action
        ):
            return {"status": "state_changed", "dungeon_status": str(row["dungeon_status"]), "reason":"operation_conflict"}
        status = str(row["result_status"])
        return {
            "status": "duplicate" if status == "applied" else status,
            "dungeon_status": str(row["dungeon_status"]),
            "reason": payload.get("_rejection_reason", "") or ("legacy_rejection" if status == "state_changed" else ""),
            **({"subject": payload["_rejection_subject"]} if "_rejection_subject" in payload else {}),
        }

    def session_transition(self, operation_id: str, user_id: str, expected: dict[str, Any], dungeon: dict[str, Any], action: str) -> dict[str, Any]:
        operation_id,user_id,action=str(operation_id).strip(),str(user_id),str(action);expected=dict(expected);dungeon=dict(dungeon)
        if not operation_id or action not in {"enter","exit"}: raise ValueError("valid operation required")
        payload=json.dumps({"user_id":user_id,"dungeon":dungeon,"action":action},ensure_ascii=True,sort_keys=True)
        if not Path(self.player_database).is_file():
            return {"status": "schema_missing", "dungeon_status": ""}
        with DatabaseUnitOfWork(self.player_database, read_only=True) as uow:
            if not self._table_ready(uow, "dungeon_session_operations", self._SESSION_COLUMNS):
                return {"status": "schema_missing", "dungeon_status": ""}
            old = uow.query_one(
                "SELECT payload,result_status,dungeon_status FROM dungeon_session_operations WHERE operation_id=?",
                (operation_id,),
            )
            if old:
                status = str(old["result_status"])
                return self._session_replay(old, payload)
            if not self._session_status_ready(uow):
                return {"status": "schema_missing", "dungeon_status": ""}
        if action == "exit":
            return self._exit_transition(operation_id, user_id, expected, dungeon, payload)
        with DatabaseUnitOfWork(self.player_database,immediate=True) as uow:
            if not self._table_ready(uow, "dungeon_session_operations", self._SESSION_COLUMNS):
                return {"status": "schema_missing", "dungeon_status": ""}
            old=uow.query_one("SELECT payload,result_status,dungeon_status FROM dungeon_session_operations WHERE operation_id=?",(operation_id,))
            if old:
                return self._session_replay(old, payload)
            if not self._session_status_ready(uow):
                return {"status": "schema_missing", "dungeon_status": ""}
            columns = self._SESSION_STATUS_FIELDS
            row=uow.query_one("SELECT " + ",".join(columns) + " FROM player_dungeon_status WHERE user_id=?",(user_id,))
            if row is None:return self._record_session(uow,operation_id,payload,"state_changed","", "dungeon_record_missing")
            current={k:(int(row[k] or 0) if k in {"current_layer","total_layers","reset_generation"} else str(row[k] or "")) for k in row.keys()}
            normalized={k:(int(expected.get(k,0) or 0) if k in {"current_layer","total_layers","reset_generation"} else str(expected.get(k,"") or "")) for k in current}
            if not set(columns) <= expected.keys():
                return self._record_session(uow,operation_id,payload,"state_changed",current["dungeon_status"], "invalid_snapshot")
            if current != normalized:
                return self._record_session(uow,operation_id,payload,"state_changed",current["dungeon_status"], self._status_reason(current, normalized))
            if current["dungeon_id"]!=str(dungeon.get("dungeon_id","")) or current["last_reset_date"]!=str(dungeon.get("date","")):
                return self._record_session(uow,operation_id,payload,"state_changed",current["dungeon_status"], "dungeon_instance_changed" if current["dungeon_id"]!=str(dungeon.get("dungeon_id","")) else "dungeon_reset_changed")
            if current["dungeon_status"]=="completed":return self._record_session(uow,operation_id,payload,"completed","completed")
            if action=="exit" and current["dungeon_status"]!="exploring":return self._record_session(uow,operation_id,payload,"not_exploring",current["dungeon_status"])
            new_status="exploring" if action=="enter" else "exited";uow.execute("UPDATE player_dungeon_status SET dungeon_status=? WHERE user_id=?",(new_status,user_id));return self._record_session(uow,operation_id,payload,"applied",new_status)

    def _exit_transition(self, operation_id, user_id, expected, dungeon, payload):
        try:
            with DatabaseUnitOfWork(self.player_database, immediate=True) as uow:
                if not self._table_ready(uow, "dungeon_session_operations", self._SESSION_COLUMNS):
                    return {"status": "schema_missing", "dungeon_status": ""}
                old = uow.query_one(
                    "SELECT payload,result_status,dungeon_status FROM dungeon_session_operations WHERE operation_id=?",
                    (operation_id,),
                )
                if old:
                    return self._session_replay(old, payload)
                if not self._session_status_ready(uow):
                    return {"status": "schema_missing", "dungeon_status": ""}
                state_sql = "SELECT * FROM player_dungeon_status WHERE user_id=?"
                final_state = uow.query_one(state_sql, (user_id,))

                def check_state():
                    if uow.query_one(state_sql, (user_id,)) != final_state:
                        raise _DungeonExitWriteRejected("dungeon_exit_state_projection_mismatch", user_id)

                def record(status, dungeon_status, reason=""):
                    data = json.loads(payload)
                    if reason:
                        data.update(_rejection_reason=reason, _rejection_subject=user_id)
                    stored_payload = json.dumps(data, ensure_ascii=True, sort_keys=True)
                    receipt = {"payload": stored_payload, "result_status": status, "dungeon_status": dungeon_status}
                    cursor = uow.execute(
                        "INSERT INTO dungeon_session_operations(operation_id,payload,result_status,dungeon_status) VALUES(?,?,?,?)",
                        (operation_id, stored_payload, status, dungeon_status),
                    )
                    if cursor.rowcount != 1:
                        raise _DungeonExitWriteRejected("dungeon_exit_receipt_write_rejected", user_id)
                    if uow.query_one(
                        "SELECT payload,result_status,dungeon_status FROM dungeon_session_operations WHERE operation_id=?",
                        (operation_id,),
                    ) != receipt:
                        raise _DungeonExitWriteRejected("dungeon_exit_receipt_projection_mismatch", user_id)
                    # Receipt triggers can also change the state written earlier in this transaction.
                    check_state()
                    return {"status": status, "dungeon_status": dungeon_status, "reason": reason,
                            **({"subject": user_id} if reason else {})}

                if final_state is None:
                    return record("state_changed", "", "dungeon_record_missing")
                current = {key: int(final_state[key] or 0) if key in self._STATUS_INTEGER_FIELDS else str(final_state[key] or "")
                           for key in self._SESSION_STATUS_FIELDS}
                phase = current["dungeon_status"]
                if not set(self._SESSION_STATUS_FIELDS) <= expected.keys():
                    return record("state_changed", phase, "invalid_snapshot")
                normalized = {key: int(expected[key] or 0) if key in self._STATUS_INTEGER_FIELDS else str(expected[key] or "")
                              for key in self._SESSION_STATUS_FIELDS}
                if current != normalized:
                    return record("state_changed", phase, self._status_reason(current, normalized))
                if current["dungeon_id"] != str(dungeon.get("dungeon_id", "")):
                    return record("state_changed", phase, "dungeon_instance_changed")
                if current["last_reset_date"] != str(dungeon.get("date", "")):
                    return record("state_changed", phase, "dungeon_reset_changed")
                if phase == "completed":
                    return record("completed", phase)
                if phase != "exploring":
                    return record("not_exploring", phase)
                cursor = uow.execute("UPDATE player_dungeon_status SET dungeon_status='exited' WHERE user_id=?", (user_id,))
                if cursor.rowcount != 1:
                    raise _DungeonExitWriteRejected("dungeon_exit_state_write_rejected", user_id)
                final_state = {**final_state, "dungeon_status": "exited"}
                check_state()
                return record("applied", "exited")
        except _DungeonExitWriteRejected as exc:
            return {"status": "failed", "dungeon_status": "", "reason": exc.code, "subject": user_id}

    @staticmethod
    def _record_session(uow:DatabaseUnitOfWork,operation_id:str,payload:str,status:str,dungeon_status:str,reason:str="")->dict[str,Any]:
        if reason:
            data = json.loads(payload)
            data["_rejection_reason"] = reason
            payload = json.dumps(data, ensure_ascii=True, sort_keys=True)
        uow.execute("INSERT INTO dungeon_session_operations(operation_id,payload,result_status,dungeon_status) VALUES(?,?,?,?)",(operation_id,payload,status,dungeon_status));return {"status":status,"dungeon_status":dungeon_status,"reason":reason}

    @staticmethod
    def _session_replay(row, payload):
        try:
            stored = json.loads(str(row["payload"]))
            reason = stored.pop("_rejection_reason", "")
            subject = stored.pop("_rejection_subject", None)
            matches = stored == json.loads(payload)
        except (TypeError, ValueError):
            return {"status":"state_changed", "dungeon_status":str(row["dungeon_status"]), "reason":"receipt_corrupt"}
        status = str(row["result_status"])
        return {"status":"state_changed" if not matches else "duplicate" if status == "applied" else status,
                "dungeon_status":str(row["dungeon_status"]), "reason":"operation_conflict" if not matches else reason or ("legacy_rejection" if status == "state_changed" else ""),
                **({"subject": subject} if matches and subject is not None else {})}


__all__ = ["DungeonPurchaseSqlRepository", "DungeonRepository", "DungeonSessionSqlRepository", "LegacyDungeonRepository"]
