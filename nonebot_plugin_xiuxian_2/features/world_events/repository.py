from __future__ import annotations

from ...core.numeric import bind_sqlite_param, require_exact_integer

import json
from pathlib import Path
from typing import Any, Mapping, Protocol, Sequence

from ...core.errors import DomainError
from ...infrastructure.database import DatabaseUnitOfWork
from .domain import WorldEventClaimResult
from .reward_rules import has_user_claimed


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

    @classmethod
    def _receipt_result(cls, row: Mapping[str, Any]) -> WorldEventClaimResult:
        values = {}
        for field in ("stone", "exp"):
            value = require_exact_integer(row[field], field=f"demon_claim_receipt_{field}", subject="receipt")
            if row[field] is None or value < 0:
                reason = f"demon_claim_receipt_{field}_invalid_numeric_value"
                raise DomainError("currency_precision_unavailable", "invalid demon claim receipt", {"reason": reason, "subject": "receipt"})
            values[field] = value
        return cls._result("duplicate", **values)

    def get_result(self, operation_id: str) -> WorldEventClaimResult | None:
        operation_id = str(operation_id).strip()
        if not operation_id:
            return None
        with DatabaseUnitOfWork(self.game_database, read_only=True) as uow:
            row = uow.query_one(
                "SELECT stone,exp FROM demon_claim_operations WHERE operation_id=?",
                (operation_id,),
            )
        return self._receipt_result(row) if row else None

    def claim(self, operation_id: str, event_key: str, event_id: str, user_id: str, expected_claimed: Mapping[str, Any], stone: int, exp: int, items: Sequence[Mapping[str, Any]], max_goods_num: int, *, max_exp: int | None = None) -> WorldEventClaimResult:
        try:
            return self._claim(operation_id, event_key, event_id, user_id, expected_claimed, stone, exp, items, max_goods_num, max_exp=max_exp)
        except _ClaimWriteRejected as exc:
            # Normalize only after the ATTACH transaction has fully rolled back.
            return self._result("write_rejected", reason=exc.details["reason"], subject=exc.details["subject"])

    def _claim(self, operation_id: str, event_key: str, event_id: str, user_id: str, expected_claimed: Mapping[str, Any], stone: int, exp: int, items: Sequence[Mapping[str, Any]], max_goods_num: int, *, max_exp: int | None = None) -> WorldEventClaimResult:
        operation_id, event_key, event_id, user_id = map(str, (operation_id, event_key, event_id, user_id))
        stone, exp, max_goods_num = max(0, int(stone)), max(0, int(exp)), int(max_goods_num)
        stone_param = bind_sqlite_param(stone, exact=True)
        rewards = tuple((int(item["id"]), str(item.get("name", "")), str(item.get("type", item.get("item_type", ""))), int(item["amount"])) for item in items if int(item.get("amount", 0)) > 0)
        payload = json.dumps([event_key, event_id, user_id], ensure_ascii=True, separators=(",", ":"))
        with DatabaseUnitOfWork(self.game_database, immediate=True) as uow:
            uow.attach_database(self.player_database, "player_data")
            previous = uow.query_one("SELECT payload,stone,exp FROM demon_claim_operations WHERE operation_id=?", (operation_id,))
            if previous is not None:
                if str(previous["payload"]) != payload:
                    return self._result("state_changed", reason="operation_conflict", subject="receipt")
                return self._receipt_result(previous)
            instance_table = uow.query_one(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='demon_reward_claim_instances'"
            )
            if instance_table is not None and uow.query_one(
                    "SELECT 1 FROM demon_reward_claim_instances WHERE event_key=? AND event_id=? AND user_id=?",
                    (event_key, event_id, user_id)) is not None:
                return self._result("already_claimed", reason="already_claimed", subject="actor")
            user = uow.query_one("SELECT stone,exp FROM user_xiuxian WHERE user_id=?", (user_id,))
            if user is None:
                return self._result("user_missing", reason="user_missing", subject="actor")
            applied_exp = exp
            if exp:
                current_exp = require_exact_integer(user["exp"], field="exp", subject="actor")
                if max_exp is not None:
                    headroom = max(0, int(max_exp) - current_exp)
                    applied_exp = min(exp, headroom)
            exp_param = bind_sqlite_param(applied_exp, exact=True)
            row = uow.query_one("SELECT event_id,claimed FROM player_data.world_event_state WHERE user_id=?", (event_key,))
            if row is None or str(row["event_id"]) != event_id:
                return self._result("state_changed", reason="demon_claim_event_changed", subject="event")
            try:
                current = json.loads(str(row["claimed"] or "{}"))
            except (TypeError, ValueError, json.JSONDecodeError):
                return self._result("state_changed", reason="demon_claim_claimed_invalid", subject="event")
            if not isinstance(current, dict):
                return self._result("state_changed", reason="demon_claim_claimed_invalid", subject="event")
            if has_user_claimed(current, user_id):
                return self._result("already_claimed", reason="already_claimed", subject="actor")
            if has_user_claimed(expected_claimed, user_id):
                return self._result("state_changed", reason="demon_claim_claimed_changed", subject="event")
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
            deltas = {"stone": stone, "exp": applied_exp}
            expected_assets = {
                field: require_exact_integer(user[field], field=field, subject="actor") + delta
                for field, delta in deltas.items() if delta
            }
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
            # Leave zero-reward columns untouched, including their legacy storage type.
            if expected_assets:
                assignments = ",".join(f"{field}=?" for field in expected_assets)
                params = tuple(bind_sqlite_param(value, exact=True) for value in expected_assets.values())
                _changed(uow.execute(f"UPDATE user_xiuxian SET {assignments} WHERE user_id=?", (*params, user_id)), "assets", "actor")
            for item_id, name, item_type, amount in rewards:
                _changed(uow.execute("INSERT INTO back(user_id,goods_id,goods_name,goods_type,goods_num,create_time,update_time,bind_num) VALUES(?,?,?,?,?,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,?) ON CONFLICT(user_id,goods_id) DO UPDATE SET goods_num=COALESCE(back.goods_num,0)+excluded.goods_num,bind_num=COALESCE(back.bind_num,0)+excluded.goods_num,update_time=excluded.update_time", (user_id, item_id, name, item_type, amount, amount)), "inventory", f"item:{item_id}")
            _changed(uow.execute("INSERT INTO demon_claim_operations(operation_id,payload,stone,exp) VALUES(?,?,?,?)", (operation_id, payload, stone_param, exp_param)), "receipt", "receipt")
            if instance_table is not None:
                _changed(uow.execute(
                    "INSERT INTO demon_reward_claim_instances(event_key,event_id,user_id,operation_id) VALUES(?,?,?,?)",
                    (event_key, event_id, user_id, operation_id),
                ), "instance", "receipt")
                saved_instance = uow.query_one(
                    "SELECT operation_id FROM demon_reward_claim_instances WHERE event_key=? AND event_id=? AND user_id=?",
                    (event_key, event_id, user_id),
                )
                if saved_instance is None or saved_instance["operation_id"] != operation_id:
                    _reject_write("instance", "receipt")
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
            if saved_assets is None:
                _reject_write("assets", "actor")
            for field, delta in deltas.items():
                if delta:
                    try:
                        saved = require_exact_integer(saved_assets[field], field=field, subject="actor")
                    except DomainError:
                        _reject_write("assets", "actor")
                    if saved != expected_assets[field]:
                        _reject_write("assets", "actor")
                elif type(saved_assets[field]) is not type(user[field]) or saved_assets[field] != user[field]:
                    _reject_write("assets", "actor")
            for item_id, expected in expected_inventory.items():
                saved = uow.query_one("SELECT goods_name,goods_type,goods_num,bind_num FROM back WHERE user_id=? AND goods_id=?", (user_id, item_id))
                if saved is None or any(saved[field] != value for field, value in expected.items()):
                    _reject_write("inventory", f"item:{item_id}")
            receipt = uow.query_one("SELECT payload,stone,exp FROM demon_claim_operations WHERE operation_id=?", (operation_id,))
            if receipt is None or receipt["payload"] != payload:
                _reject_write("receipt", "receipt")
            try:
                saved_receipt = self._receipt_result(receipt)
            except DomainError:
                _reject_write("receipt", "receipt")
            if (saved_receipt.stone, saved_receipt.exp) != (stone, applied_exp):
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
        return DemonClaimService(self.game_database, self.player_database).claim(
            operation_id, event_key, event_id, user_id, expected_claimed,
            stone, exp, items, max_goods_num, max_exp=max_exp,
        )


__all__ = ["LegacyWorldEventClaimRepository", "WorldEventClaimRepository", "WorldEventClaimSqlRepository"]
