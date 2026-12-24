from __future__ import annotations
from ...core.numeric import as_int_like
from dataclasses import replace as _reason_replace
from ...core.snapshot_reason import first_difference
from ...core.errors import DomainError

import json
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from threading import RLock
from typing import Any, Mapping

from ...infrastructure.clock import SystemClock
from ...infrastructure.database import DatabaseUnitOfWork


@dataclass(frozen=True)
class WorldBossBattleSettlementResult:
    status: str
    boss_hp: int = 0
    stamina: int = 0
    battle_count: int = 0
    stone: int = 0
    exp: int = 0
    integral: int = 0
    activity_lines: tuple[str, ...] = ()
    reason: str = ""
    subject: str = ""

    @property
    def succeeded(self) -> bool:
        return self.status in {"applied", "duplicate"}

    def __getitem__(self, key: str) -> Any:
        """Keep the historical mapping-style replay API readable during cutover."""
        return getattr(self, key)


@dataclass(frozen=True)
class WorldBossDailyLimitSnapshot:
    battle_count: int = 0
    integral: int = 0
    stone: int = 0


class WorldBossBattleSettlementSqlRepository:
    """Feature-owned world-boss settlement across game/player/activity DBs."""

    def __init__(
        self,
        game_database: str | Path,
        player_database: str | Path,
        activity_database: str | Path | None = None,
        *,
        clock=None,
        lock: RLock | None = None,
    ) -> None:
        self.game_database = str(game_database)
        self.player_database = str(player_database)
        self.activity_database = str(activity_database) if activity_database else None
        self.clock = clock or SystemClock()
        self.lock = lock or RLock()

    def battle_checked_at_snapshot(self, user_id: str) -> str:
        with DatabaseUnitOfWork(self.game_database, read_only=True) as uow:
            row = uow.query_one('SELECT last_check_info_time FROM user_cd WHERE user_id=?', (str(user_id),))
        return str(row['last_check_info_time'] or '') if row else ''

    @staticmethod
    def _integer(value: Any) -> int:
        try:
            return as_int_like(value or 0)
        except (TypeError, ValueError, OverflowError):
            return 0

    def daily_limit_snapshot(self, user_id: str) -> WorldBossDailyLimitSnapshot:
        user_id = str(user_id).strip()
        if not user_id or not Path(self.player_database).is_file():
            return WorldBossDailyLimitSnapshot()

        fields = {
            "battle_count": "boss_battle_count",
            "integral": "boss_integral",
            "stone": "boss_stone",
        }
        with self.lock, DatabaseUnitOfWork(self.player_database, read_only=True) as uow:
            columns = {
                str(row["name"]).casefold()
                for row in uow.query_all('PRAGMA table_info("boss")')
            }
            if "user_id" not in columns:
                return WorldBossDailyLimitSnapshot()
            selected = [
                f'"{column}" AS "{name}"'
                for name, column in fields.items()
                if column in columns
            ]
            if not selected:
                return WorldBossDailyLimitSnapshot()
            row = uow.query_one(
                f'SELECT {", ".join(selected)} FROM "boss" WHERE user_id=? LIMIT 1',
                (user_id,),
            )
        if row is None:
            return WorldBossDailyLimitSnapshot()
        return WorldBossDailyLimitSnapshot(
            self._integer(row.get("battle_count")),
            self._integer(row.get("integral")),
            self._integer(row.get("stone")),
        )

    @staticmethod
    def _json(value: Any) -> str:
        return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))

    @staticmethod
    def _loads(value: Any, default: Any) -> Any:
        if isinstance(value, type(default)):
            return value
        try:
            parsed = json.loads(value or "")
        except (TypeError, ValueError):
            return default
        return parsed if isinstance(parsed, type(default)) else default

    @staticmethod
    def _result(
        status: str,
        *,
        expected_stamina: int,
        expected_battle_count: int,
        expected_stone: int,
        expected_exp: int,
        expected_integral: int,
        boss_hp: int = 0,
        stamina: int | None = None,
        battle_count: int | None = None,
        stone: int | None = None,
        exp: int | None = None,
        integral: int | None = None,
        activity_lines: tuple[str, ...] = (),
        reason: str = "",
        subject: str = "",
    ) -> WorldBossBattleSettlementResult:
        return WorldBossBattleSettlementResult(
            status,
            int(boss_hp),
            int(expected_stamina if stamina is None else stamina),
            int(expected_battle_count if battle_count is None else battle_count),
            as_int_like(expected_stone if stone is None else stone),
            as_int_like(expected_exp if exp is None else exp),
            as_int_like(expected_integral if integral is None else integral),
            tuple(activity_lines),
            str(reason),
            str(subject),
        )

    @staticmethod
    def _write_rejected(stage: str, subject: str) -> DomainError:
        code = f"boss_battle_{stage}_write_rejected"
        return DomainError(
            code,
            f"world boss battle {stage} write did not persist exactly",
            {"reason": code, "subject": str(subject)},
        )

    @staticmethod
    def _row_matches(row: Mapping[str, Any] | None, expected: Mapping[str, Any]) -> bool:
        if row is None:
            return False
        for key, value in expected.items():
            actual = row.get(key)
            if isinstance(value, int) and not isinstance(value, bool):
                try:
                    actual = as_int_like(actual)
                except (TypeError, ValueError, OverflowError):
                    return False
            if actual != value:
                return False
        return True

    def _verify_write(
        self,
        uow: DatabaseUnitOfWork,
        checks: list[tuple[str, str, str, tuple[Any, ...], dict[str, Any]]],
        *,
        stage: str,
        subject: str,
        changed: Any,
        sql: str,
        params: tuple[Any, ...],
        expected: dict[str, Any],
        required: bool = True,
        remember: bool = True,
    ) -> Mapping[str, Any]:
        row = uow.query_one(sql, params)
        if ((required and changed.rowcount != 1) or not self._row_matches(row, expected)):
            raise self._write_rejected(stage, subject)
        if remember:
            checks.append((stage, str(subject), sql, params, expected))
        return row

    def _verify_final_writes(
        self,
        uow: DatabaseUnitOfWork,
        checks: list[tuple[str, str, str, tuple[Any, ...], dict[str, Any]]],
    ) -> None:
        for stage, subject, sql, params, expected in checks:
            if not self._row_matches(uow.query_one(sql, params), expected):
                raise self._write_rejected(stage, subject)

    def settlement_result(self, operation_id: str) -> WorldBossBattleSettlementResult | None:
        operation_id = str(operation_id).strip()
        if not operation_id:
            return None
        try:
            with self.lock, DatabaseUnitOfWork(self.game_database, read_only=True) as uow:
                row = uow.query_one(
                    "SELECT boss_hp,stamina,battle_count,stone,exp,integral,activity_lines "
                    "FROM world_boss_battle_operations WHERE operation_id=?",
                    (operation_id,),
                )
        except Exception as exc:
            if "no such table" in str(exc).lower():
                return None
            raise
        if row is None:
            return None
        lines = self._loads(row.get("activity_lines"), [])
        return WorldBossBattleSettlementResult(
            "duplicate",
            int(row["boss_hp"] or 0),
            int(row["stamina"] or 0),
            int(row["battle_count"] or 0),
            as_int_like(row["stone"] or 0),
            as_int_like(row["exp"] or 0),
            as_int_like(row["integral"]),
            tuple(str(line) for line in lines),
        )

    def settlement_payload(self, operation_id: str) -> dict[str, Any] | None:
        operation_id = str(operation_id).strip()
        if not operation_id:
            return None
        try:
            with self.lock, DatabaseUnitOfWork(self.game_database, read_only=True) as uow:
                row = uow.query_one(
                    "SELECT payload FROM world_boss_battle_operations WHERE operation_id=?",
                    (operation_id,),
                )
        except Exception as exc:
            if "no such table" in str(exc).lower():
                return None
            raise
        if row is None:
            return None
        payload = self._loads(row.get("payload"), {})
        return payload if isinstance(payload, dict) else None

    def _increment_stat(
        self,
        uow: DatabaseUnitOfWork,
        user_id: str,
        field: str,
        checks: list[tuple[str, str, str, tuple[Any, ...], dict[str, Any]]],
    ) -> int:
        quoted = '"' + field.replace('"', '""') + '"'
        sql = f"SELECT COALESCE({quoted},0) AS value FROM player_data.statistics WHERE user_id=?"
        previous = uow.query_one(sql, (user_id,))
        try:
            expected = as_int_like(previous["value"] if previous else 0) + 1
        except (TypeError, ValueError, OverflowError):
            raise self._write_rejected("statistics", user_id)
        changed = uow.execute(
            f"INSERT INTO player_data.statistics(user_id,{quoted}) VALUES (?,1) "
            f"ON CONFLICT(user_id) DO UPDATE SET {quoted}=COALESCE({quoted},0)+1",
            (user_id,),
        )

        self._verify_write(
            uow, checks, stage="statistics", subject=user_id, changed=changed,
            sql=sql, params=(user_id,), expected={"value": expected},
        )
        return expected

    def _record_tasks(
        self,
        uow: DatabaseUnitOfWork,
        user_id: str,
        daily_period: str,
        weekly_period: str,
        checks: list[tuple[str, str, str, tuple[Any, ...], dict[str, Any]]],
    ) -> dict[str, Any]:
        columns = (
            "daily_period", "daily_progress", "daily_claimed",
            "weekly_period", "weekly_progress", "weekly_claimed",
        )
        row = uow.query_one(
            f"SELECT {','.join(columns)} FROM player_data.xiuxian_tasks WHERE user_id=?",
            (user_id,),
        )
        values = [row.get(column) for column in columns] if row else ["", "{}", "[]", "", "{}", "[]"]
        for prefix, period, target in (("daily", daily_period, 1), ("weekly", weekly_period, 150)):
            offset = 0 if prefix == "daily" else 3
            progress = self._loads(values[offset + 1], {}) if str(values[offset] or "") == period else {}
            claimed = self._loads(values[offset + 2], []) if str(values[offset] or "") == period else []
            key = "daily_boss" if prefix == "daily" else "weekly_boss"
            progress[key] = min(target, int(progress.get(key, 0) or 0) + 1)
            values[offset:offset + 3] = [period, self._json(progress), self._json(claimed)]
        params = (user_id, *values)
        changed = uow.execute(
            "INSERT INTO player_data.xiuxian_tasks(user_id,daily_period,daily_progress,daily_claimed,"
            "weekly_period,weekly_progress,weekly_claimed) VALUES (?,?,?,?,?,?,?) "
            "ON CONFLICT(user_id) DO UPDATE SET daily_period=excluded.daily_period,"
            "daily_progress=excluded.daily_progress,daily_claimed=excluded.daily_claimed,"
            "weekly_period=excluded.weekly_period,weekly_progress=excluded.weekly_progress,"
            "weekly_claimed=excluded.weekly_claimed",
            params,
        )
        expected = dict(zip(columns, values))
        sql = f"SELECT {','.join(columns)} FROM player_data.xiuxian_tasks WHERE user_id=?"
        self._verify_write(
            uow, checks, stage="tasks", subject=user_id, changed=changed,
            sql=sql, params=(user_id,), expected=expected,
        )
        return expected

    def _apply_activity_damage(
        self,
        uow: DatabaseUnitOfWork,
        user_id: str,
        raw_damage: int,
        activities: list[Mapping[str, Any]],
        prefix: str,
        checks: list[tuple[str, str, str, tuple[Any, ...], dict[str, Any]]],
    ) -> list[str]:
        if not activities:
            return []
        sqlite_max = 2**63 - 1
        stamp = self.clock.now().strftime("%Y-%m-%d %H:%M:%S")
        today = self.clock.now().strftime("%Y-%m-%d")
        state_table = f"{prefix}activity_boss_state"
        damage_table = f"{prefix}activity_boss_damage"
        fight_table = f"{prefix}activity_boss_fight_log"
        milestone_table = f"{prefix}activity_boss_milestone"
        lines: list[str] = []

        def safe_int(value: Any, default: int = 0) -> int:
            try:
                number = as_int_like(value, default)
            except (TypeError, ValueError):
                number = int(default)
            return min(sqlite_max, max(0, number))

        for activity in activities:
            key = str(activity["key"])
            limit = max(1, int(activity.get("daily_fight_limit", 3)))
            used = uow.query_one(
                f"SELECT COUNT(*) AS count FROM {fight_table} WHERE activity_key=? AND user_id=? "
                "AND fight_date=? AND source IN ('coop','world_boss')",
                (key, user_id, today),
            )["count"]
            if int(used) >= limit:
                continue
            max_hp = max(1, safe_int(activity.get("max_hp"), 1))
            row = uow.query_one(f"SELECT hp_left,max_hp FROM {state_table} WHERE activity_key=?", (key,))
            hp_left = max_hp if row is None else max(0, safe_int(row["hp_left"]))
            if row is None:
                changed = uow.execute(
                    f"INSERT INTO {state_table}(activity_key,hp_left,max_hp,update_time) VALUES (?,?,?,?)",
                    (key, max_hp, max_hp, stamp),
                )
                self._verify_write(
                    uow, checks, stage="activity_state", subject=user_id, changed=changed,
                    sql=f"SELECT hp_left,max_hp,update_time FROM {state_table} WHERE activity_key=?",
                    params=(key,), expected={"hp_left": max_hp, "max_hp": max_hp, "update_time": stamp},
                    remember=False,
                )
            multiplier = max(0.0, float(activity.get("multiplier", 1.0)))
            cap = max(1, safe_int(max_hp * float(activity.get("hit_hp_cap_ratio", 0.01)), 1))
            scaled = max(1, safe_int(raw_damage * multiplier, 1))
            damage = min(scaled, cap, hp_left, sqlite_max)
            if damage <= 0:
                continue
            new_hp = max(0, hp_left - damage)
            changed = uow.execute(
                f"UPDATE {state_table} SET hp_left=?,max_hp=?,update_time=? WHERE activity_key=? AND hp_left=?",
                (new_hp, max_hp, stamp, key, hp_left),
            )
            self._verify_write(
                uow, checks, stage="activity_state", subject=user_id, changed=changed,
                sql=f"SELECT hp_left,max_hp,update_time FROM {state_table} WHERE activity_key=?",
                params=(key,), expected={"hp_left": new_hp, "max_hp": max_hp, "update_time": stamp},
            )

            prior_damage = uow.query_one(
                f"SELECT total_damage FROM {damage_table} WHERE activity_key=? AND user_id=?",
                (key, user_id),
            )
            prior_total = 0 if prior_damage is None else safe_int(prior_damage["total_damage"])
            expected_total = min(sqlite_max, prior_total + damage)
            changed = uow.execute(
                f"INSERT INTO {damage_table}(activity_key,user_id,total_damage,update_time) VALUES (?,?,?,?) "
                "ON CONFLICT(activity_key,user_id) DO UPDATE SET "
                "total_damage=MIN(?,COALESCE(activity_boss_damage.total_damage,0)+excluded.total_damage),"
                "update_time=excluded.update_time",
                (key, user_id, damage, stamp, sqlite_max),
            )
            log_changed = uow.execute(
                f"INSERT INTO {fight_table}(activity_key,user_id,damage,fight_date,source,create_time) "
                "VALUES (?,?,?,?,'world_boss',?)",
                (key, user_id, damage, today, stamp),
            )
            self._verify_write(
                uow, checks, stage="activity_damage", subject=user_id, changed=changed,
                sql=f"SELECT total_damage,update_time FROM {damage_table} WHERE activity_key=? AND user_id=?",
                params=(key, user_id), expected={"total_damage": expected_total, "update_time": stamp},
            )
            log_row = uow.query_one(
                f"SELECT activity_key,user_id,damage,fight_date,source,create_time FROM {fight_table} "
                "WHERE id=?",
                (log_changed.lastrowid,),
            )
            self._verify_write(
                uow, checks, stage="activity_log", subject=user_id, changed=log_changed,
                sql=f"SELECT activity_key,user_id,damage,fight_date,source,create_time FROM {fight_table} WHERE id=?",
                params=(log_changed.lastrowid,), expected={
                    "activity_key": key, "user_id": user_id, "damage": damage,
                    "fight_date": today, "source": "world_boss", "create_time": stamp,
                },
            )
            percent_left = 100.0 * new_hp / max_hp
            for milestone in activity.get("server_milestones", []):
                threshold = float(milestone.get("hp_percent", 0))
                if percent_left <= threshold:
                    milestone_key = str(milestone.get("key") or f"p{threshold}")
                    previous_milestone = uow.query_one(
                        f"SELECT unlocked_time FROM {milestone_table} WHERE activity_key=? AND milestone_key=?",
                        (key, milestone_key),
                    )
                    unlocked_time = str(previous_milestone["unlocked_time"] or "") if previous_milestone else stamp
                    changed = uow.execute(
                        f"INSERT OR IGNORE INTO {milestone_table}(activity_key,milestone_key,unlocked_time) "
                        "VALUES (?,?,?)",
                        (key, milestone_key, stamp),
                    )
                    self._verify_write(
                        uow, checks, stage="activity_milestone", subject=user_id, changed=changed,
                        sql=f"SELECT milestone_key,unlocked_time FROM {milestone_table} "
                        "WHERE activity_key=? AND milestone_key=?",
                        params=(key, milestone_key),
                        expected={"milestone_key": milestone_key, "unlocked_time": unlocked_time},
                        required=previous_milestone is None,
                    )
            lines.append(f"活动首领·{activity.get('boss_name', '活动首领')} 计入伤害 {damage}，剩余 {new_hp}/{max_hp}")
        return lines

    def settle(self, *, operation_id: str, user_id: str, expected_bosses: list[dict], settled_bosses: list[dict], boss_index: int, expected_stamina: int, stamina_cost: int, expected_hp: int, expected_mp: int, final_hp: int, final_mp: int, expected_exp: int, exp_reward: int, expected_stone: int, stone_reward: int, expected_daily_stone: int, expected_daily_integral: int, expected_total_integral: int, integral_reward: int, expected_battle_count: int, battle_limit: int, expected_checked_at: str, checked_at: str, item: dict | None, max_goods_num: int, actual_damage: int, killed: bool, daily_period: str, weekly_period: str, activity_bosses: list[dict] | None = None) -> WorldBossBattleSettlementResult:
        operation_id = str(operation_id).strip()
        user_id = str(user_id)
        boss_index = int(boss_index)
        item = dict(item or {})
        activity_bosses = list(activity_bosses or [])
        if not operation_id or not user_id or not (0 <= boss_index < len(expected_bosses)):
            raise ValueError("valid operation and boss index are required")
        payload = self._json({
            "user_id": user_id,
            "boss_index": boss_index,
            "stamina_cost": int(stamina_cost),
            "battle_limit": int(battle_limit),
            "expected_checked_at": str(expected_checked_at or ""),
            "checked_at": str(checked_at),
            "max_goods_num": int(max_goods_num),
            "daily_period": str(daily_period),
            "weekly_period": str(weekly_period),
        })
        with self.lock, DatabaseUnitOfWork(self.game_database, immediate=True) as uow:
            uow.attach_database(self.player_database, "player_data")
            activity_prefix = ""
            if activity_bosses and self.activity_database and Path(self.activity_database).resolve() != Path(self.game_database).resolve():
                uow.attach_database(self.activity_database, "activity")
                activity_prefix = "activity."
            previous = uow.query_one(
                    "SELECT payload,boss_hp,stamina,battle_count,stone,exp,integral,activity_lines "
                    "FROM world_boss_battle_operations WHERE operation_id=?",
                    (operation_id,),
                )
            if previous is not None:
                previous_payload = self._loads(previous["payload"], {})
                legacy_payload = self._loads(payload, {})
                legacy_payload.pop("expected_checked_at", None)
                legacy_payload.pop("checked_at", None)
                if previous_payload not in (self._loads(payload, {}), legacy_payload):
                    return _reason_replace(self._result("state_changed", expected_stamina=expected_stamina, expected_battle_count=expected_battle_count, expected_stone=expected_stone, expected_exp=expected_exp, expected_integral=expected_total_integral), reason="operation_conflict", subject="")
                lines = self._loads(previous["activity_lines"], [])
                return self._result("duplicate", expected_stamina=expected_stamina, expected_battle_count=expected_battle_count, expected_stone=expected_stone, expected_exp=expected_exp, expected_integral=expected_total_integral, boss_hp=previous["boss_hp"], stamina=previous["stamina"], battle_count=previous["battle_count"], stone=previous["stone"], exp=previous["exp"], integral=previous["integral"], activity_lines=tuple(lines))

            state = uow.query_one("SELECT bosses FROM player_data.world_boss_state WHERE state_key='global'")
            expected_state_payload = None if state is None else str(state["bosses"])
            if state is not None and self._loads(state["bosses"], []) != expected_bosses:
                return self._result("boss_changed", expected_stamina=expected_stamina, expected_battle_count=expected_battle_count, expected_stone=expected_stone, expected_exp=expected_exp, expected_integral=expected_total_integral)

            user = uow.query_one("SELECT COALESCE(user_stamina,0) AS stamina,COALESCE(hp,0) AS hp,COALESCE(mp,0) AS mp,COALESCE(exp,0) AS exp,COALESCE(stone,0) AS stone FROM user_xiuxian WHERE user_id=?", (user_id,))
            cooldown = uow.query_one("SELECT COALESCE(last_check_info_time,'') AS checked_at FROM user_cd WHERE user_id=?", (user_id,))
            if user is None or cooldown is None:
                return self._result("user_missing", expected_stamina=expected_stamina, expected_battle_count=expected_battle_count, expected_stone=expected_stone, expected_exp=expected_exp, expected_integral=expected_total_integral)
            # Stamina/HP/Mp changes matter because BOSS battle computes damage from current combat state,
            # but stone/exp are rewards (not costs) — changing stones/exp during battle must NOT block settlement.
            if (int(user["stamina"]), as_int_like(user["hp"]), as_int_like(user["mp"])) != (int(expected_stamina), int(expected_hp), int(expected_mp)) or str(cooldown["checked_at"]) != str(expected_checked_at or ""):
                return _reason_replace(self._result("state_changed", expected_stamina=expected_stamina, expected_battle_count=expected_battle_count, expected_stone=expected_stone, expected_exp=expected_exp, expected_integral=expected_total_integral), reason=first_difference((int(user["stamina"]),as_int_like(user["hp"]),as_int_like(user["mp"]),str(cooldown["checked_at"])), (int(expected_stamina),int(expected_hp),int(expected_mp),str(expected_checked_at or "")), ("stamina_changed","hp_changed","mp_changed","boss_checked_at_changed")), subject="")
            if expected_stamina < stamina_cost:
                return self._result("stamina_insufficient", expected_stamina=expected_stamina, expected_battle_count=expected_battle_count, expected_stone=expected_stone, expected_exp=expected_exp, expected_integral=expected_total_integral)
            if expected_hp <= expected_exp / 10:
                return self._result("hp_insufficient", expected_stamina=expected_stamina, expected_battle_count=expected_battle_count, expected_stone=expected_stone, expected_exp=expected_exp, expected_integral=expected_total_integral)

            daily = uow.query_one("SELECT COALESCE(boss_stone,0) AS stone,COALESCE(boss_integral,0) AS integral,COALESCE(boss_battle_count,0) AS count FROM player_data.boss WHERE user_id=?", (user_id,))
            total = uow.query_one("SELECT COALESCE(integral,0) AS integral FROM player_data.boss_limit WHERE user_id=?", (user_id,))
            actual_daily = (0, 0, 0) if daily is None else (as_int_like(daily["stone"]), as_int_like(daily["integral"]), as_int_like(daily["count"]))
            actual_total = 0 if total is None else as_int_like(total["integral"])
            if actual_daily != (int(expected_daily_stone), int(expected_daily_integral), int(expected_battle_count)) or actual_total != int(expected_total_integral):
                return _reason_replace(self._result("state_changed", expected_stamina=expected_stamina, expected_battle_count=expected_battle_count, expected_stone=expected_stone, expected_exp=expected_exp, expected_integral=expected_total_integral), reason=first_difference((*actual_daily,actual_total), (int(expected_daily_stone),int(expected_daily_integral),int(expected_battle_count),int(expected_total_integral)), ("boss_daily_stone_changed","boss_daily_integral_changed","boss_daily_count_changed","boss_integral_changed")), subject="")
            if expected_battle_count >= battle_limit:
                return self._result("limit_reached", expected_stamina=expected_stamina, expected_battle_count=expected_battle_count, expected_stone=expected_stone, expected_exp=expected_exp, expected_integral=expected_total_integral)

            quantity = max(0, int(item.get("quantity", 0) or 0))
            item_id = int(item.get("id", 0) or 0)
            inventory_columns = {str(row["name"]) for row in uow.query_all("PRAGMA table_info(back)")}
            current = None
            if quantity:
                fields = ["COALESCE(goods_num,0) AS goods_num"]
                if "bind_num" in inventory_columns:
                    fields.append("COALESCE(bind_num,0) AS bind_num")
                current = uow.query_one(
                    f"SELECT {','.join(fields)} FROM back WHERE user_id=? AND goods_id=?",
                    (user_id, item_id),
                )
                if (int(current["goods_num"]) if current else 0) + quantity > int(max_goods_num):
                    return self._result("inventory_full", expected_stamina=expected_stamina, expected_battle_count=expected_battle_count, expected_stone=expected_stone, expected_exp=expected_exp, expected_integral=expected_total_integral)

            checks: list[tuple[str, str, str, tuple[Any, ...], dict[str, Any]]] = []
            stamina = int(expected_stamina) - int(stamina_cost)
            exp = int(expected_exp) + int(exp_reward)
            count = int(expected_battle_count) + 1
            integral = int(expected_total_integral) + int(integral_reward)
            player_sql = "SELECT user_stamina,hp,mp,exp,stone FROM user_xiuxian WHERE user_id=?"
            changed = uow.execute(
                "UPDATE user_xiuxian SET user_stamina=?,hp=?,mp=?,"
                "exp=xiuxian_int_store(xiuxian_int_add(COALESCE(exp,0),?,'exp','actor')),"
                "stone=xiuxian_int_store(xiuxian_int_add(COALESCE(stone,0),?,'stone','actor'),'stone','actor') "
                "WHERE user_id=? AND user_stamina=? AND xiuxian_int_cmp(hp,?)=0 AND xiuxian_int_cmp(mp,?)=0",
                (stamina, max(1, int(final_hp)), max(1, int(final_mp)), exp_reward, stone_reward,
                 user_id, expected_stamina, expected_hp, expected_mp),
            )
            # Read actual post-write exp/stone to keep subsequent reward computation consistent
            row_after_player = uow.query_one(player_sql, (user_id,))
            stone = as_int_like(row_after_player["stone"])
            exp = as_int_like(row_after_player["exp"])
            player_expected = {
                "user_stamina": stamina, "hp": max(1, int(final_hp)), "mp": max(1, int(final_mp)),
                "exp": exp, "stone": stone,
            }
            self._verify_write(
                uow, checks, stage="stamina", subject=user_id, changed=changed,
                sql=player_sql, params=(user_id,), expected=player_expected,
            )
            changed = uow.execute(
                "UPDATE user_cd SET last_check_info_time=? WHERE user_id=? AND COALESCE(last_check_info_time,'')=?",
                (str(checked_at), user_id, str(expected_checked_at)),
            )
            self._verify_write(
                uow, checks, stage="cooldown", subject=user_id, changed=changed,
                sql="SELECT last_check_info_time AS checked_at FROM user_cd WHERE user_id=?",
                params=(user_id,), expected={"checked_at": str(checked_at)},
            )
            daily_expected = {
                "boss_stone": int(expected_daily_stone) + int(stone_reward),
                "boss_integral": int(expected_daily_integral) + int(integral_reward),
                "boss_battle_count": count,
            }
            daily_sql = (
                "SELECT boss_stone,boss_integral,boss_battle_count FROM player_data.boss WHERE user_id=?"
            )
            if daily is None:
                changed = uow.execute(
                    "INSERT INTO player_data.boss(user_id,boss_stone,boss_integral,boss_battle_count) "
                    "VALUES (?,?,?,?)",
                    (user_id, daily_expected["boss_stone"], daily_expected["boss_integral"], count),
                )
            else:
                changed = uow.execute(
                    "UPDATE player_data.boss SET boss_stone=?,boss_integral=?,boss_battle_count=? "
                    "WHERE user_id=? AND xiuxian_int_cmp(COALESCE(boss_stone,0),?)=0 "
                    "AND xiuxian_int_cmp(COALESCE(boss_integral,0),?)=0 "
                    "AND xiuxian_int_cmp(COALESCE(boss_battle_count,0),?)=0",
                    (daily_expected["boss_stone"], daily_expected["boss_integral"], count,
                     user_id, expected_daily_stone, expected_daily_integral, expected_battle_count),
                )
            self._verify_write(
                uow, checks, stage="daily", subject=user_id, changed=changed,
                sql=daily_sql, params=(user_id,), expected=daily_expected,
            )
            total_expected = {"integral": integral}
            total_sql = "SELECT integral FROM player_data.boss_limit WHERE user_id=?"
            if total is None:
                changed = uow.execute(
                    "INSERT INTO player_data.boss_limit(user_id,integral) "
                    "VALUES (?,xiuxian_int_store(?,'boss_integral','actor'))",
                    (user_id, integral),
                )
            else:
                changed = uow.execute(
                    "UPDATE player_data.boss_limit SET integral=xiuxian_int_store(?,'boss_integral','actor') "
                    "WHERE user_id=? AND xiuxian_int_cmp(COALESCE(integral,0),?,1,'boss_integral','actor')=0",
                    (integral, user_id, expected_total_integral),
                )
            self._verify_write(
                uow, checks, stage="integral", subject=user_id, changed=changed,
                sql=total_sql, params=(user_id,), expected=total_expected,
            )
            if quantity:
                stamp = self.clock.now().strftime("%Y-%m-%d %H:%M:%S")
                bind = quantity if bool(item.get("bind")) else 0
                item_name = str(item.get("name", ""))
                item_type = str(item.get("type", ""))
                if "bind_num" in inventory_columns:
                    changed = uow.execute(
                        "INSERT INTO back(user_id,goods_id,goods_name,goods_type,goods_num,create_time,update_time,bind_num) "
                        "VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(user_id,goods_id) DO UPDATE SET "
                        "goods_num=back.goods_num+excluded.goods_num,"
                        "bind_num=COALESCE(back.bind_num,0)+excluded.bind_num,update_time=excluded.update_time",
                        (user_id, item_id, item_name, item_type, quantity, stamp, stamp, bind),
                    )
                else:
                    changed = uow.execute(
                        "INSERT INTO back(user_id,goods_id,goods_name,goods_type,goods_num,create_time,update_time) "
                        "VALUES(?,?,?,?,?,?,?) ON CONFLICT(user_id,goods_id) DO UPDATE SET "
                        "goods_num=back.goods_num+excluded.goods_num,update_time=excluded.update_time",
                        (user_id, item_id, item_name, item_type, quantity, stamp, stamp),
                    )
                expected_inventory = {
                    "goods_num": (0 if current is None else int(current["goods_num"])) + quantity,
                    "update_time": stamp,
                }
                if current is None:
                    expected_inventory.update({"goods_name": item_name, "goods_type": item_type, "create_time": stamp})
                if "bind_num" in inventory_columns:
                    expected_inventory["bind_num"] = (0 if current is None else int(current["bind_num"])) + bind
                selected_inventory = ["goods_num", "goods_name", "goods_type", "create_time", "update_time"]
                if "bind_num" in inventory_columns:
                    selected_inventory.append("bind_num")
                self._verify_write(
                    uow, checks, stage="inventory", subject=user_id, changed=changed,
                    sql=f"SELECT {','.join(selected_inventory)} FROM back WHERE user_id=? AND goods_id=?",
                    params=(user_id, item_id), expected=expected_inventory,
                )
            if expected_state_payload is None:
                changed = uow.execute(
                    "INSERT INTO player_data.world_boss_state(state_key,bosses,updated_at) VALUES ('global',?,?)",
                    (self._json(settled_bosses), str(checked_at)),
                )
            else:
                changed = uow.execute(
                    "UPDATE player_data.world_boss_state SET bosses=?,updated_at=? "
                    "WHERE state_key='global' AND bosses=?",
                    (self._json(settled_bosses), str(checked_at), expected_state_payload),
                )
            self._verify_write(
                uow, checks, stage="state", subject=user_id, changed=changed,
                sql="SELECT bosses,updated_at FROM player_data.world_boss_state WHERE state_key='global'",
                params=(), expected={"bosses": self._json(settled_bosses), "updated_at": str(checked_at)},
            )
            self._increment_stat(uow, user_id, "讨伐世界BOSS", checks)
            if killed:
                self._increment_stat(uow, user_id, "击败世界BOSS", checks)
            self._record_tasks(uow, user_id, str(daily_period), str(weekly_period), checks)
            lines = self._apply_activity_damage(
                uow, user_id, int(actual_damage), activity_bosses, activity_prefix, checks
            ) if activity_bosses and self.activity_database else []
            boss_hp = int(settled_bosses[boss_index].get("气血", 0)) if 0 <= boss_index < len(settled_bosses) else 0
            receipt_expected = {
                "payload": payload, "boss_hp": boss_hp, "stamina": stamina, "battle_count": count,
                "stone": stone, "exp": exp, "integral": integral, "activity_lines": self._json(lines),
            }
            receipt_sql = (
                "SELECT payload,boss_hp,stamina,battle_count,stone,exp,integral,activity_lines "
                "FROM world_boss_battle_operations WHERE operation_id=?"
            )
            changed = uow.execute(
                "INSERT INTO world_boss_battle_operations(operation_id,payload,boss_hp,stamina,battle_count,"
                "stone,exp,integral,activity_lines) VALUES(?,?,?,?,?,xiuxian_int_store(?,'stone','actor'),?,"
                "xiuxian_int_store(?,'boss_integral','actor'),?)",
                (operation_id, payload, boss_hp, stamina, count, stone, exp, integral, self._json(lines)),
            )
            self._verify_write(
                uow, checks, stage="receipt", subject=user_id, changed=changed,
                sql=receipt_sql, params=(operation_id,), expected=receipt_expected,
            )
            from ..growth.sources import append_source

            append_source(uow, operation_id=operation_id, user_id=user_id, event_key="boss_attack",
                          amount=1, occurred_at=self.clock.now())
            self._verify_final_writes(uow, checks)
            return self._result("applied", expected_stamina=expected_stamina, expected_battle_count=expected_battle_count, expected_stone=expected_stone, expected_exp=expected_exp, expected_integral=expected_total_integral, boss_hp=boss_hp, stamina=stamina, battle_count=count, stone=stone, exp=exp, integral=integral, activity_lines=tuple(lines))


__all__ = ["WorldBossBattleSettlementResult", "WorldBossBattleSettlementSqlRepository"]
