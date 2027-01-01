from __future__ import annotations

from ...core.numeric import as_int_like
from pathlib import Path
import json
from datetime import date, datetime
from typing import Any, Callable, Protocol, Sequence

from ...infrastructure.clock import SystemClock
from ...infrastructure.database import DatabaseUnitOfWork
from ...core.snapshot_reason import first_difference
from .domain import plan_rejection, read_combat_plan


class CombatSettlementRepository(Protocol):
    def settle(self, operation_id: str, user_id: str, expected_daily: dict[str, Any], snapshot: str,
               daily_limit: int, stone: int, items: tuple[dict[str, Any], ...], max_goods_num: int,
               *, final_vitals: dict[str, Any] | None = None) -> Any: ...


class DaoBattleRepository(Protocol):
    def settle(self, operation_id: str, challenger_id: str, target_id: str, expected_position: dict[str, Any], challenger_won: bool) -> Any: ...
    def get_record(self, user_id: str) -> dict[str, int]: ...


class _CombatSettlementWriteRejected(Exception):
    def __init__(self, reason: str, subject: str) -> None:
        self.reason, self.subject = reason, subject
        super().__init__(reason)


class DaoBattleWriteRejected(_CombatSettlementWriteRejected):
    def result(self) -> dict[str, Any]:
        return {"status": "state_changed", "reason": self.reason, "subject": self.subject}


def totals_from_rewards(rewards: Sequence[tuple[int, str, str, int]]) -> dict[int, int]:
    totals: dict[int, int] = {}
    for item_id, _name, _item_type, amount in rewards:
        totals[item_id] = totals.get(item_id, 0) + amount
    return totals


def _verify_settlement_write(
    uow: DatabaseUnitOfWork,
    statement: str,
    params: tuple[Any, ...],
    reason_prefix: str,
    subject: str,
    rejection_type: type[_CombatSettlementWriteRejected] = _CombatSettlementWriteRejected,
) -> None:
    if uow.execute(statement, params).rowcount != 1:
        raise rejection_type(f"{reason_prefix}_write_rejected", subject)


class CombatSettlementSqlRepository:
    def __init__(self, game_database: str | Path, player_database: str | Path, *, clock: Any | None = None) -> None:
        self.game_database = str(game_database)
        self.player_database = str(player_database)
        self.clock = clock or SystemClock()

    def settle(self, operation_id: str, user_id: str, expected_daily: dict[str, Any], snapshot: str, daily_limit: int, stone: int, items: tuple[dict[str, Any], ...], max_goods_num: int, *, final_vitals: dict[str, Any] | None = None) -> dict[str, Any]:
        operation_id, user_id, snapshot = str(operation_id).strip(), str(user_id), str(snapshot)
        plan = read_combat_plan(snapshot)
        reason = plan_rejection(user_id, plan, final_vitals)
        if reason:
            return {"status": "state_changed", "reason": reason, "subject": "actor"}
        vitals = {
            str(uid): (max(1, int(v["hp"])), max(1, int(v["mp"])), v.get("expected_hp"), v.get("expected_mp"))
            for uid, v in dict(final_vitals or {}).items()
        }
        expected = {str(key): str(value) for key, value in dict(expected_daily).items()}
        daily_limit, stone, max_goods_num = int(daily_limit), int(stone), int(max_goods_num)
        rewards = tuple((int(item["id"]), str(item["name"]), str(item["type"]), int(item["amount"])) for item in items if int(item["amount"]) > 0)
        if not operation_id or not snapshot or min(daily_limit, stone, max_goods_num) < 0 or not expected.get("date"):
            raise ValueError("valid operation, daily state and combat snapshot are required")
        frozen = plan.get("status") == "planned"
        if frozen and (
            operation_id != f"map-combat-settle:{plan.get('task_id')}"
            or not plan.get("task_id") or str(plan.get("stone")) != str(stone)
            or plan.get("items") != list(items) or not isinstance(plan.get("daily"), dict)
            or any(str(plan["daily"].get(key, 0)) != expected.get(key, "0")
                   for key in ("date", "combat_count", "resource_total_count"))
        ):
            return {"status": "state_changed", "reason": "combat_snapshot_changed", "subject": "snapshot"}
        fields = [user_id, expected, snapshot, daily_limit, stone, rewards, max_goods_num]
        legacy_payload = json.dumps(fields, ensure_ascii=True, sort_keys=True)
        payload = json.dumps([*fields, final_vitals], ensure_ascii=True, sort_keys=True) if vitals else legacy_payload
        with DatabaseUnitOfWork(self.game_database, immediate=True) as uow:
            uow.attach_database(self.player_database, "player_data")
            previous = uow.query_one("SELECT payload,stone,rewards FROM map_combat_settlement_operations WHERE operation_id=?", (operation_id,))
            if previous:
                if str(previous["payload"]) not in (payload, legacy_payload):
                    return {"status": "state_changed", "reason": "operation_conflict", "subject": "actor", "stone": 0, "rewards": ()}
                try:
                    old_rewards = tuple(tuple(map(int, value)) for value in json.loads(str(previous["rewards"])))
                except (TypeError, ValueError, json.JSONDecodeError):
                    return {"status": "state_changed", "reason": "map_combat_settlement_receipt_invalid", "subject": "receipt", "stone": 0, "rewards": ()}
                if as_int_like(previous["stone"]) != stone or old_rewards != tuple(sorted((item_id, amount) for item_id, amount in totals_from_rewards(rewards).items())):
                    return {"status": "state_changed", "reason": "map_combat_settlement_receipt_invalid", "subject": "receipt", "stone": 0, "rewards": ()}
                return {"status": "duplicate", "stone": as_int_like(previous["stone"]), "rewards": old_rewards}
            columns = "hp,mp" if vitals else "user_id"
            user_row = uow.query_one(f"SELECT {columns} FROM user_xiuxian WHERE user_id=?", (user_id,))
            if user_row is None:
                return {"status": "user_missing", "reason": "user_missing", "subject": "actor", "stone": 0, "rewards": ()}
            for uid, (_hp, _mp, exp_hp, exp_mp) in vitals.items():
                target_row = user_row if uid == user_id else uow.query_one("SELECT hp,mp FROM user_xiuxian WHERE user_id=?", (uid,))
                if target_row is None:
                    return {"status": "user_missing", "reason": "user_missing", "subject": "actor", "stone": 0, "rewards": ()}
                if exp_hp is not None and int(target_row["hp"]) != int(exp_hp):
                    return {"status": "state_changed", "reason": "hp_changed", "subject": "actor", "stone": 0, "rewards": ()}
                if exp_mp is not None and int(target_row["mp"]) != int(exp_mp):
                    return {"status": "state_changed", "reason": "mp_changed", "subject": "actor", "stone": 0, "rewards": ()}
            daily = uow.query_one("SELECT date,combat_count,resource_total_count FROM player_data.map_daily_limit WHERE user_id=?", (user_id,))
            stored = uow.query_one("SELECT snapshot FROM player_data.map_combat_settlement WHERE user_id=?", (user_id,))
            if stored is None or str(stored["snapshot"] or "") != snapshot:
                reason = "combat_snapshot_missing" if stored is None else "combat_snapshot_changed"
                return {"status": "state_changed", "reason": reason, "subject": "snapshot"}
            if daily is None:
                return {"status": "state_changed", "reason": "combat_daily_missing", "subject": "actor"}
            actual = (str(daily["date"]), str(daily["combat_count"]), str(daily["resource_total_count"]))
            wanted = (expected["date"], expected.get("combat_count", "0"), expected.get("resource_total_count", "0"))
            # Start already checked the cap and charged stamina. A frozen reward belongs
            # to that day, so a rollover must never consume the next day's counters.
            try:
                rollover = frozen and date.fromisoformat(actual[0]) > date.fromisoformat(wanted[0])
            except ValueError:
                rollover = False
            if not rollover and actual != wanted and (not frozen or actual[0] != wanted[0]):
                reason = first_difference(actual, wanted, ("combat_date_changed", "combat_count_changed", "combat_resource_count_changed"))
                return {"status": "state_changed", "reason": reason, "subject": "actor"}
            if not rollover and int(daily["combat_count"] or 0) >= daily_limit:
                return {"status": "limit_reached", "reason": "limit_reached", "subject": "actor", "stone": 0, "rewards": ()}
            totals: dict[int, int] = {}
            metadata: dict[int, tuple[str, str]] = {}
            for item_id, name, item_type, amount in rewards:
                totals[item_id] = totals.get(item_id, 0) + amount
                metadata[item_id] = (name, item_type)
            inventory_before: dict[int, tuple[int, int, str, str] | None] = {}
            for item_id, amount in totals.items():
                row = uow.query_one("SELECT goods_num,bind_num,goods_name,goods_type FROM back WHERE user_id=? AND goods_id=?", (user_id, item_id))
                inventory_before[item_id] = None if row is None else (
                    int(row["goods_num"] or 0), int(row["bind_num"] or 0),
                    str(row["goods_name"]), str(row["goods_type"]),
                )
                if (inventory_before[item_id][0] if row else 0) + amount > max_goods_num:
                    return {"status": "inventory_full", "reason": "inventory_full", "subject": "actor", "stone": 0, "rewards": ()}
            compact = tuple(sorted(totals.items()))
            try:
                with uow.savepoint("map_combat_settlement"):
                    if not rollover:
                        _verify_settlement_write(
                            uow,
                            "UPDATE player_data.map_daily_limit SET combat_count=COALESCE(combat_count,0)+1,resource_total_count=COALESCE(resource_total_count,0)+1 WHERE user_id=?",
                            (user_id,),
                            "map_combat_settlement_daily", "daily_limit",
                        )
                    _verify_settlement_write(
                        uow,
                        "UPDATE player_data.map_combat_settlement SET snapshot=? WHERE user_id=?",
                        ("", user_id),
                        "map_combat_settlement_snapshot", "snapshot",
                    )
                    if stone:
                        _verify_settlement_write(
                            uow,
                            "UPDATE user_xiuxian SET stone=xiuxian_int_store(xiuxian_int_add(COALESCE(stone,0),?,'stone','actor')) WHERE user_id=?",
                            (stone, user_id),
                            "map_combat_settlement_stone", "stone",
                        )
                    for uid, (target_hp, target_mp, exp_hp, exp_mp) in vitals.items():
                        stmt = "UPDATE user_xiuxian SET hp=?,mp=? WHERE user_id=?"
                        params: tuple[Any, ...] = (target_hp, target_mp, uid)
                        if exp_hp is not None and exp_mp is not None:
                            stmt += " AND hp=? AND mp=?"
                            params = (target_hp, target_mp, uid, int(exp_hp), int(exp_mp))
                        changed = uow.execute(stmt, params)
                        if changed.rowcount != 1:
                            raise _CombatSettlementWriteRejected("map_combat_settlement_vitals_write_rejected", "actor")
                    now = self.clock.now()
                    for item_id, amount in totals.items():
                        name, item_type = metadata[item_id]
                        _verify_settlement_write(
                            uow,
                            "INSERT INTO back (user_id,goods_id,goods_name,goods_type,goods_num,create_time,update_time,bind_num) VALUES (?,?,?,?,?,?,?,?) ON CONFLICT(user_id,goods_id) DO UPDATE SET goods_num=back.goods_num+excluded.goods_num,bind_num=COALESCE(back.bind_num,0)+excluded.bind_num,update_time=excluded.update_time",
                            (user_id, item_id, name, item_type, amount, now, now, amount),
                            "map_combat_settlement_inventory", f"goods:{item_id}",
                        )
                    compact_json = json.dumps(compact)
                    _verify_settlement_write(
                        uow,
                        "INSERT INTO map_combat_settlement_operations(operation_id,payload,stone,rewards) VALUES(?,?,xiuxian_int_store(?,'stone','actor'),?)",
                        (operation_id, payload, stone, compact_json),
                        "map_combat_settlement_receipt", "receipt",
                    )
            except _CombatSettlementWriteRejected as exc:
                return {"status": "state_changed", "reason": exc.reason, "subject": exc.subject, "stone": 0, "rewards": ()}
            return {"status": "applied", "stone": stone, "rewards": compact}


class DaoBattleSqlRepository:
    def __init__(self, player_database: str | Path, game_database: str | Path) -> None:
        self.player_database = str(player_database)
        self.game_database = str(game_database)

    def settle(self, operation_id: str, challenger_id: str, target_id: str, expected_position: dict[str, Any], challenger_won: bool) -> dict[str, Any]:
        try:
            with DatabaseUnitOfWork(self.player_database, immediate=True) as uow:
                return self.settle_in(uow, operation_id, challenger_id, target_id, expected_position, challenger_won)
        except DaoBattleWriteRejected as exc:
            return exc.result()

    def settle_in(self, uow: DatabaseUnitOfWork, operation_id: str, challenger_id: str, target_id: str, expected_position: dict[str, Any], challenger_won: bool) -> dict[str, Any]:
        operation_id = str(operation_id).strip()
        challenger_id, target_id = str(challenger_id), str(target_id)
        position = {key: str(dict(expected_position)[key]) for key in ("realm", "heaven", "node_id")}
        if not operation_id or not challenger_id or challenger_id == target_id:
            raise ValueError("valid operation and distinct players are required")
        payload = json.dumps([challenger_id, target_id, position, bool(challenger_won)], ensure_ascii=True, sort_keys=True)
        previous = uow.query_one("SELECT payload FROM map_dao_battle_operations WHERE operation_id=?", (operation_id,))
        if previous:
            return (
                {"status": "duplicate"}
                if str(previous["payload"]) == payload
                else {"status": "state_changed", "reason": "operation_conflict", "subject": "actor"}
            )
        uow.attach_database(self.game_database, "game_data")
        users = uow.query_all("SELECT user_id FROM game_data.user_xiuxian WHERE user_id IN (?,?)", (challenger_id, target_id))
        present = {str(row["user_id"]) for row in users}
        if present != {challenger_id, target_id}:
            return {
                "status": "user_missing",
                "reason": "user_missing",
                "subject": "challenger" if challenger_id not in present else "target",
            }
        rows = uow.query_all("SELECT user_id,realm,heaven,node_id FROM map_status WHERE user_id IN (?,?)", (challenger_id, target_id))
        current = {str(row["user_id"]): (str(row["realm"]), str(row["heaven"]), str(row["node_id"])) for row in rows}
        expected = (position["realm"], position["heaven"], position["node_id"])
        if current.get(challenger_id) != expected or current.get(target_id) != expected:
            return {"status": "position_changed", "reason": "position_changed", "subject": "challenger" if current.get(challenger_id) != expected else "target"}
        record_sql = "SELECT total,win,lose FROM dao_record WHERE user_id=?"
        for subject, uid, won in (("challenger", challenger_id, challenger_won), ("target", target_id, not challenger_won)):
            row = uow.query_one(record_sql, (uid,))
            before = tuple(row.values()) if row is not None else (0, 0, 0)
            if any(type(value) is not int or value < 0 for value in before):
                raise DaoBattleWriteRejected("map_dao_battle_record_invalid", subject)
        for subject, uid, won in (("challenger", challenger_id, challenger_won), ("target", target_id, not challenger_won)):
            _verify_settlement_write(
                uow,
                "INSERT INTO dao_record(user_id,total,win,lose) VALUES(?,?,?,?) "
                "ON CONFLICT(user_id) DO UPDATE SET total=dao_record.total+1,win=dao_record.win+excluded.win,lose=dao_record.lose+excluded.lose",
                (uid, 1, int(won), int(not won)),
                "map_dao_battle_record", subject, DaoBattleWriteRejected,
            )
        _verify_settlement_write(
            uow, "INSERT INTO map_dao_battle_operations(operation_id,payload) VALUES(?,?)",
            (operation_id, payload), "map_dao_battle_receipt", "receipt", DaoBattleWriteRejected,
        )
        return {"status": "applied"}

    def get_record(self, user_id: str) -> dict[str, int]:
        with DatabaseUnitOfWork(self.player_database) as uow:
            row = uow.query_one(
                "SELECT total, win, lose FROM dao_record WHERE user_id=?", (str(user_id),)
            )
        if row is None:
            return {"total": 0, "win": 0, "lose": 0}
        return {"total": int(row["total"] or 0), "win": int(row["win"] or 0), "lose": int(row["lose"] or 0)}


class LegacyCombatSettlementRepository:
    """Lazy adapter around the historical attached-database transaction."""

    def __init__(self, game_database: str | Path, player_database: str | Path) -> None:
        self.game_database = str(game_database)
        self.player_database = str(player_database)

    def settle(self, operation_id: str, user_id: str, expected_daily: dict[str, Any], snapshot: str,
               daily_limit: int, stone: int, items: tuple[dict[str, Any], ...], max_goods_num: int) -> Any:
        try:
            from ...compatibility.legacy_map_transactions import MapCombatSettlementService
        except (ImportError, RuntimeError, ValueError):
            return {"status": "not_ready", "stone": 0, "rewards": ()}
        return MapCombatSettlementService(self.game_database, self.player_database).settle(
            operation_id,
            user_id,
            expected_daily,
            snapshot,
            daily_limit,
            stone,
            items,
            max_goods_num,
        )


__all__ = ["CombatSettlementRepository", "CombatSettlementSqlRepository", "DaoBattleRepository", "DaoBattleSqlRepository", "LegacyCombatSettlementRepository"]
