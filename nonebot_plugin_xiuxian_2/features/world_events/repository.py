from __future__ import annotations

from ...core.numeric import as_int_like

import json
from pathlib import Path
from typing import Any, Mapping, Protocol, Sequence

from ...core.errors import DomainError
from ...infrastructure.database import DatabaseUnitOfWork
from .domain import WorldEventClaimResult


class _ClaimWriteRejected(DomainError):
    pass


def _changed(cursor, stage: str, subject: str) -> None:
    if cursor.rowcount != 1:
        _reject_write(stage, subject)


def _reject_write(stage: str, subject: str) -> None:
    reason = f"demon_claim_{stage}_write_rejected"
    raise _ClaimWriteRejected(reason, "demon claim projection was not saved", {"reason": reason, "subject": subject})


class WorldEventClaimRepository(Protocol):
    def get_result(self, operation_id: str) -> WorldEventClaimResult | None: ...

    def claim(self, operation_id: str, event_key: str, event_id: str, user_id: str, expected_claimed: Mapping[str, Any], stone: int, exp: int, items: Sequence[Mapping[str, Any]], max_goods_num: int, *, max_exp: int | None = None) -> Any: ...


class WorldEventClaimSqlRepository:
    def __init__(self, game_database: str | Path, player_database: str | Path) -> None:
        self.game_database = str(game_database)
        self.player_database = str(player_database)

    @staticmethod
    def _result(status: str, stone: int = 0, exp: int = 0, *, reason: str = "", subject: str = "") -> WorldEventClaimResult:
        return WorldEventClaimResult(status, int(stone), int(exp), reason, subject)

    @staticmethod
    def _sqlite_integer(value: int) -> int | str:
        value = int(value)
        return value if -(2**63) <= value <= 2**63 - 1 else str(value)

    @staticmethod
    def _integer(value: Any) -> int:
        try:
            return as_int_like(value)
        except (TypeError, ValueError, OverflowError):
            return 0

    def get_result(self, operation_id: str) -> WorldEventClaimResult | None:
        operation_id = str(operation_id).strip()
        if not operation_id:
            return None
        with DatabaseUnitOfWork(self.game_database) as uow:
            row = uow.query_one(
                "SELECT stone,exp FROM demon_claim_operations WHERE operation_id=?",
                (operation_id,),
            )
        return self._result("duplicate", self._integer(row["stone"]), self._integer(row["exp"])) if row else None

    def claim(self, operation_id: str, event_key: str, event_id: str, user_id: str, expected_claimed: Mapping[str, Any], stone: int, exp: int, items: Sequence[Mapping[str, Any]], max_goods_num: int, *, max_exp: int | None = None) -> WorldEventClaimResult:
        try:
            return self._claim(operation_id, event_key, event_id, user_id, expected_claimed, stone, exp, items, max_goods_num, max_exp=max_exp)
        except _ClaimWriteRejected as exc:
            # Normalize only after the ATTACH transaction has fully rolled back.
            return self._result("write_rejected", reason=exc.details["reason"], subject=exc.details["subject"])

    def _claim(self, operation_id: str, event_key: str, event_id: str, user_id: str, expected_claimed: Mapping[str, Any], stone: int, exp: int, items: Sequence[Mapping[str, Any]], max_goods_num: int, *, max_exp: int | None = None) -> WorldEventClaimResult:
        operation_id, event_key, event_id, user_id = map(str, (operation_id, event_key, event_id, user_id))
        stone, exp, max_goods_num = max(0, int(stone)), max(0, int(exp)), int(max_goods_num)
        stone_param = self._sqlite_integer(stone)
        rewards = tuple((int(item["id"]), str(item.get("name", "")), str(item.get("type", item.get("item_type", ""))), int(item["amount"])) for item in items if int(item.get("amount", 0)) > 0)
        payload = json.dumps([event_key, event_id, user_id], ensure_ascii=True, separators=(",", ":"))
        with DatabaseUnitOfWork(self.game_database, immediate=True) as uow:
            uow.attach_database(self.player_database, "player_data")
            previous = uow.query_one("SELECT payload,stone,exp FROM demon_claim_operations WHERE operation_id=?", (operation_id,))
            if previous is not None:
                if str(previous["payload"]) != payload:
                    return self._result("state_changed", reason="operation_conflict", subject="receipt")
                return self._result("duplicate", self._integer(previous["stone"]), self._integer(previous["exp"]))
            user = uow.query_one("SELECT COALESCE(exp,0) AS exp FROM user_xiuxian WHERE user_id=?", (user_id,))
            if user is None:
                return self._result("user_missing", reason="user_missing", subject="actor")
            applied_exp = exp
            if max_exp is not None:
                # 与悬赏令/宗门任务/历练同一规则：单次奖励不得把修为推过本境上限。
                headroom = max(0, int(max_exp) - self._integer(user["exp"]))
                applied_exp = max(0, min(exp, headroom))
            exp_param = self._sqlite_integer(applied_exp)
            row = uow.query_one("SELECT event_id,claimed FROM player_data.world_event_state WHERE user_id=?", (event_key,))
            if row is None or str(row["event_id"]) != event_id:
                return self._result("state_changed", reason="demon_claim_event_changed", subject="event")
            try:
                current = json.loads(str(row["claimed"] or "{}"))
            except (TypeError, ValueError, json.JSONDecodeError):
                return self._result("state_changed", reason="demon_claim_claimed_invalid", subject="event")
            if not isinstance(current, dict):
                return self._result("state_changed", reason="demon_claim_claimed_invalid", subject="event")
            if current != dict(expected_claimed):
                return self._result("state_changed", reason="demon_claim_claimed_changed", subject="event")
            if current.get(user_id):
                return self._result("already_claimed", reason="already_claimed", subject="actor")
            expected_inventory = {}
            for item_id, name, item_type, amount in rewards:
                if item_id not in expected_inventory:
                    inventory = uow.query_one("SELECT goods_name,goods_type,COALESCE(goods_num,0) AS goods_num,COALESCE(bind_num,0) AS bind_num FROM back WHERE user_id=? AND goods_id=?", (user_id, item_id))
                    expected_inventory[item_id] = dict(inventory) if inventory else dict(goods_name=name, goods_type=item_type, goods_num=0, bind_num=0)
                expected = expected_inventory[item_id]
                expected["goods_num"] = int(expected["goods_num"]) + amount
                expected["bind_num"] = int(expected["bind_num"]) + amount
                if expected["goods_num"] > max_goods_num:
                    return self._result("inventory_full", reason="inventory_full", subject=f"item:{item_id}")
            expected_assets = uow.query_one(
                "SELECT xiuxian_int_store(xiuxian_int_add(COALESCE(stone,0),?,'stone','actor')) AS stone, "
                "CAST(COALESCE(exp,0) AS REAL)+CAST(? AS REAL) AS exp, "
                "xiuxian_int_store(?,'stone','actor') AS receipt_stone, CAST(? AS NUMERIC) AS receipt_exp "
                "FROM user_xiuxian WHERE user_id=?",
                (stone_param, exp_param, stone_param, exp_param, user_id),
            )
            stat = uow.query_one('SELECT COALESCE("魔修入侵领奖",0) AS claims FROM player_data.statistics WHERE user_id=?', (user_id,))
            expected_stat = int(stat["claims"]) + 1 if stat else 1
            current[user_id] = True
            _changed(uow.execute("UPDATE player_data.world_event_state SET claimed=? WHERE user_id=?", (json.dumps(current, ensure_ascii=False), event_key)), "claimed", "event")
            if stat is None:
                _changed(uow.execute(
                    'INSERT INTO player_data.statistics(user_id,"魔修入侵领奖") VALUES(?,1)',
                    (user_id,),
                ), "statistics", "statistics")
            else:
                _changed(uow.execute(
                    'UPDATE player_data.statistics SET "魔修入侵领奖"=COALESCE("魔修入侵领奖",0)+1 WHERE user_id=?',
                    (user_id,),
                ), "statistics", "statistics")
            _changed(uow.execute("UPDATE user_xiuxian SET stone=xiuxian_int_store(xiuxian_int_add(COALESCE(stone,0),?,'stone','actor')), exp=CAST(COALESCE(exp,0) AS REAL)+CAST(? AS REAL) WHERE user_id=?", (stone_param, exp_param, user_id)), "assets", "actor")
            for item_id, name, item_type, amount in rewards:
                _changed(uow.execute("INSERT INTO back(user_id,goods_id,goods_name,goods_type,goods_num,create_time,update_time,bind_num) VALUES(?,?,?,?,?,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,?) ON CONFLICT(user_id,goods_id) DO UPDATE SET goods_num=COALESCE(back.goods_num,0)+excluded.goods_num,bind_num=COALESCE(back.bind_num,0)+excluded.goods_num,update_time=excluded.update_time", (user_id, item_id, name, item_type, amount, amount)), "inventory", f"item:{item_id}")
            _changed(uow.execute("INSERT INTO demon_claim_operations(operation_id,payload,stone,exp) VALUES(?,?,xiuxian_int_store(?,'stone','actor'),?)", (operation_id, payload, stone_param, exp_param)), "receipt", "receipt")
            # Late triggers can rewrite an earlier successful statement.
            saved_state = uow.query_one("SELECT event_id,claimed FROM player_data.world_event_state WHERE user_id=?", (event_key,))
            try:
                saved_claimed = json.loads(saved_state["claimed"]) if saved_state else None
            except (TypeError, ValueError):
                saved_claimed = None
            if saved_state is None or saved_state["event_id"] != event_id or saved_claimed != current:
                _reject_write("claimed", "event")
            saved_stat = uow.query_one('SELECT "魔修入侵领奖" AS claims FROM player_data.statistics WHERE user_id=?', (user_id,))
            if saved_stat is None or saved_stat["claims"] != expected_stat:
                _reject_write("statistics", "statistics")
            saved_assets = uow.query_one("SELECT stone,exp FROM user_xiuxian WHERE user_id=?", (user_id,))
            if saved_assets is None or any(saved_assets[field] != expected_assets[field] for field in ("stone", "exp")):
                _reject_write("assets", "actor")
            for item_id, expected in expected_inventory.items():
                saved = uow.query_one("SELECT goods_name,goods_type,goods_num,bind_num FROM back WHERE user_id=? AND goods_id=?", (user_id, item_id))
                if saved is None or any(saved[field] != value for field, value in expected.items()):
                    _reject_write("inventory", f"item:{item_id}")
            receipt = uow.query_one("SELECT payload,stone,exp FROM demon_claim_operations WHERE operation_id=?", (operation_id,))
            if receipt is None or receipt["payload"] != payload or receipt["stone"] != expected_assets["receipt_stone"] or receipt["exp"] != expected_assets["receipt_exp"]:
                _reject_write("receipt", "receipt")
            return self._result("applied", stone, applied_exp)


class LegacyWorldEventClaimRepository:
    """Lazy adapter around the existing ATTACH DATABASE transaction."""

    def __init__(self, game_database: str | Path, player_database: str | Path) -> None:
        self.game_database = str(game_database)
        self.player_database = str(player_database)

    def get_result(self, operation_id: str) -> WorldEventClaimResult | None:
        from ...compatibility.legacy_demon_claim import DemonClaimService

        result = DemonClaimService(self.game_database, self.player_database).get_result(operation_id)
        return WorldEventClaimResult(result.status, result.stone, result.exp) if result else None

    def claim(self, operation_id: str, event_key: str, event_id: str, user_id: str, expected_claimed: Mapping[str, Any], stone: int, exp: int, items: Sequence[Mapping[str, Any]], max_goods_num: int, *, max_exp: int | None = None) -> Any:
        from ...compatibility.legacy_demon_claim import DemonClaimService
        return DemonClaimService(self.game_database, self.player_database).claim(operation_id, event_key, event_id, user_id, expected_claimed, stone, exp, items, max_goods_num)


__all__ = ["LegacyWorldEventClaimRepository", "WorldEventClaimRepository", "WorldEventClaimSqlRepository"]
