from __future__ import annotations

from ...core.numeric import as_int_like
import json
from datetime import datetime
from pathlib import Path

from ...infrastructure.clock import SystemClock
from ...infrastructure.database import DatabaseUnitOfWork
from .domain import require_cultivation_write


class NormalTrainingCompleteResult:
    def __init__(self, status: str, kind: str = "", create_time: str = "", exp_gain: int = 0, stone_gain: int = 0, hp_gain: int = 0, mp_gain: int = 0, reason: str = "", subject: str = "actor") -> None:
        self.status, self.kind, self.create_time = status, kind, create_time
        self.exp_gain, self.stone_gain, self.hp_gain, self.mp_gain = exp_gain, stone_gain, hp_gain, mp_gain
        self.reason = reason
        self.subject = subject


class NormalTrainingCompleteSqlRepository:
    _GAME_COLUMNS = {
        "normal_training_operations": {
            "operation_id", "user_id", "payload", "kind", "create_time",
            "scheduled_time", "status", "result_json",
        },
        "user_xiuxian": {"user_id", "exp", "stone", "hp", "mp", "atk", "power"},
        "user_cd": {"user_id", "type", "create_time", "scheduled_time"},
    }
    _STAT_COLUMNS = {
        "cultivation": ("修炼次数", "修炼修为"),
        "mining": ("凡人挖矿次数", "灵石获取"),
    }

    def __init__(self, game_database: str | Path, player_database: str | Path) -> None:
        self.game_database, self.player_database = str(game_database), str(player_database)

    @staticmethod
    def _columns(uow: DatabaseUnitOfWork, table: str, schema: str = "main") -> set[str]:
        return {
            str(row["name"])
            for row in uow.query_all(f"PRAGMA {schema}.table_info({table})")
        }

    def complete(self, operation_id: str, task_period: str, user_id: str | None = None, now: datetime | None = None) -> NormalTrainingCompleteResult:
        if not operation_id or not task_period:
            raise ValueError("operation and task period are required")
        if not Path(self.game_database).is_file():
            return NormalTrainingCompleteResult("schema_missing")
        with DatabaseUnitOfWork(self.game_database, immediate=True) as uow:
            return self.complete_in_uow(uow, operation_id, task_period, user_id, now)

    def complete_in_uow(
        self,
        uow: DatabaseUnitOfWork,
        operation_id: str,
        task_period: str,
        user_id: str | None,
        now: datetime | None = None,
    ) -> NormalTrainingCompleteResult:
        if not operation_id or not task_period:
            raise ValueError("operation and task period are required")
        for table, required in self._GAME_COLUMNS.items():
            if not required <= self._columns(uow, table):
                return NormalTrainingCompleteResult("schema_missing")
        row = uow.query_one(
            "SELECT user_id,payload,kind,create_time,scheduled_time,status,result_json "
            "FROM normal_training_operations WHERE operation_id=?",
            (operation_id,),
        )
        if row is None:
            return NormalTrainingCompleteResult("operation_missing")
        saved_user_id = str(row["user_id"])
        kind = str(row["kind"])
        create_time = str(row["create_time"])
        if (user_id is not None and str(user_id) != saved_user_id) or kind not in self._STAT_COLUMNS:
            return NormalTrainingCompleteResult("operation_conflict", kind, create_time)
        if str(row["status"]) == "applied":
            saved = json.loads(str(row["result_json"] or "{}"))
            return NormalTrainingCompleteResult("duplicate", kind, create_time, **saved)
        if str(row["status"]) != "pending":
            return NormalTrainingCompleteResult("state_changed", kind, create_time, reason="training_resolved")
        scheduled_time = str(row["scheduled_time"] or "")
        if not scheduled_time:
            return NormalTrainingCompleteResult(
                "state_changed", kind, create_time,
                reason="training_schedule_missing", subject=operation_id,
            )
        try:
            scheduled_at = datetime.fromisoformat(scheduled_time)
        except ValueError:
            return NormalTrainingCompleteResult(
                "state_changed", kind, create_time,
                reason="training_schedule_invalid", subject=operation_id,
            )
        from ...infrastructure.clock_parsing import business_now, to_business_naive
        current = to_business_naive(now) if now is not None else business_now()
        if scheduled_at.tzinfo is not None:
            scheduled_at = scheduled_at.astimezone().replace(tzinfo=None)
        if current < scheduled_at:
            return NormalTrainingCompleteResult(
                "not_due", kind, create_time,
                reason="training_not_due", subject=operation_id,
            )
        values = json.loads(str(row["payload"]))
        expected_exp, expected_stone, reward, exp_cap = map(int, values[2:6])
        multiplier = float(values[6])
        user = uow.query_one(
            "SELECT COALESCE(exp,0) AS exp,COALESCE(stone,0) AS stone,"
            "COALESCE(hp,0) AS hp,COALESCE(mp,0) AS mp "
            "FROM user_xiuxian WHERE user_id=?",
            (saved_user_id,),
        )
        cd = uow.query_one(
            "SELECT type,create_time,scheduled_time FROM user_cd WHERE user_id=?", (saved_user_id,)
        )
        if user is None or cd is None:
            return NormalTrainingCompleteResult("user_missing", kind, create_time)
        # Training rewards settle against the player's CURRENT exp/hp/mp/stone at completion time.
        # Earning/spending stones or gaining exp during the training window (e.g. sign-in, rift rewards)
        # must NOT reject the completed session.  Only the session identity (cd.type==5, same start
        # time & scheduled_time) is checked to prevent duplicate settlement or settling someone else's session.
        # Compare timestamps by parsed datetime value so '...:00' vs '...:00.000000' or tz formats never mismatch
        def _same_ts(left: Any, right: Any) -> bool:
            a, b = str(left or "").strip(), str(right or "").strip()
            if a == b:
                return True
            try:
                da = datetime.fromisoformat(a)
                db = datetime.fromisoformat(b)
                if (da.tzinfo is None) != (db.tzinfo is None):
                    da = da.replace(tzinfo=None)
                    db = db.replace(tzinfo=None)
                return da == db
            except (TypeError, ValueError):
                return False
        schedule_matches = _same_ts(cd["scheduled_time"], scheduled_time)
        start_matches = _same_ts(cd["create_time"], create_time)
        if int(cd["type"] or 0) != 5 or not start_matches or not schedule_matches:
            return NormalTrainingCompleteResult(
                "state_changed", kind, create_time,
                reason="activity_type_changed" if int(cd["type"] or 0) != 5 else "training_schedule_changed" if not schedule_matches else "training_start_changed",
            )
        current_exp_for_cap = as_int_like(user["exp"])
        if not Path(self.player_database).is_file():
            return NormalTrainingCompleteResult("schema_missing", kind, create_time)
        uow.attach_database(self.player_database, "player_data")
        stat_columns = self._columns(uow, "statistics", "player_data")
        if not {"user_id", *self._STAT_COLUMNS[kind]} <= stat_columns:
            return NormalTrainingCompleteResult("schema_missing", kind, create_time)
        if kind == "cultivation":
            task_columns = self._columns(uow, "xiuxian_tasks", "player_data")
            if not {"user_id", "weekly_period", "weekly_progress"} <= task_columns:
                return NormalTrainingCompleteResult("schema_missing", kind, create_time)

        exp_gain = min(reward, max(0, exp_cap - current_exp_for_cap)) if kind == "cultivation" else 0
        stone_gain = reward if kind == "mining" else 0
        hp_gain = mp_gain = 0
        if kind == "cultivation":
            current_hp = as_int_like(user["hp"])
            current_mp = as_int_like(user["mp"])
            hp_gain = max(0, current_exp_for_cap // 10) if exp_gain > 0 else 0
            mp_gain = max(0, current_exp_for_cap // 20) if exp_gain > 0 else 0
            # Cap hp/mp growth relative to post-training exp (same convention as original)
            new_exp = current_exp_for_cap + exp_gain
            hp_gain = max(0, min(new_exp // 2, current_hp + hp_gain) - current_hp)
            mp_gain = max(0, min(new_exp, current_mp + mp_gain) - current_mp)
            changed = uow.execute(
                "UPDATE user_xiuxian SET "
                "exp=xiuxian_int_store(xiuxian_int_add(COALESCE(exp,0),?,'exp','actor')),"
                "hp=?,mp=?,atk=?,power=ROUND(?*?,0) "
                "WHERE user_id=?",
                (exp_gain, current_hp + hp_gain, current_mp + mp_gain,
                 current_exp_for_cap // 10, new_exp, multiplier, saved_user_id),
            )
        else:
            changed = uow.execute(
                "UPDATE user_xiuxian SET stone=xiuxian_int_store(xiuxian_int_add(COALESCE(stone,0),?,'stone','actor')) "
                "WHERE user_id=?",
                (stone_gain, saved_user_id),
            )
        require_cultivation_write(changed, "normal_training_reward_write_rejected")

        stat_amounts = (
            ("修炼次数", 1), ("修炼修为", exp_gain)
        ) if kind == "cultivation" else (("凡人挖矿次数", 1), ("灵石获取", stone_gain))
        self._increment_statistics(uow, saved_user_id, stat_amounts)
        if kind == "cultivation":
            self._increment_weekly_task(uow, saved_user_id, task_period)

        # Compare create_time in Python-normalized form (or string prefix match) so format variants still clear CD
        cleared = uow.execute(
            "UPDATE user_cd SET type=0,create_time=0,scheduled_time=NULL "
            "WHERE user_id=? AND type=5 AND (CAST(create_time AS TEXT)=? OR substr(CAST(create_time AS TEXT),1,19)=substr(?,1,19))",
            (saved_user_id, create_time, create_time),
        )
        require_cultivation_write(cleared, "normal_training_finish_write_rejected")
        saved = {
            "exp_gain": exp_gain, "stone_gain": stone_gain,
            "hp_gain": hp_gain, "mp_gain": mp_gain,
        }
        changed = uow.execute(
            "UPDATE normal_training_operations SET status='applied',result_json=? "
            "WHERE operation_id=? AND status='pending'",
            (json.dumps(saved, separators=(",", ":")), operation_id),
        )
        require_cultivation_write(changed, "normal_training_receipt_write_rejected")
        if kind == "cultivation" and len(values) > 7:
            from ..growth.sources import append_source
            from datetime import timedelta

            seconds = int(values[7])
            append_source(uow, operation_id=operation_id, user_id=saved_user_id, event_key="cultivation_minute",
                          amount=max(0, seconds // 60), occurred_at=datetime.fromisoformat(create_time) + timedelta(seconds=seconds))
        return NormalTrainingCompleteResult("applied", kind, create_time, **saved)

    @staticmethod
    def _increment_statistics(
        uow: DatabaseUnitOfWork, user_id: str, amounts: tuple[tuple[str, int], ...]
    ) -> None:
        fields = tuple(field for field, _ in amounts)
        assignments = ",".join(f'"{field}"=COALESCE("{field}",0)+?' for field in fields)
        exists = uow.query_one("SELECT 1 FROM player_data.statistics WHERE user_id=?", (user_id,))
        changed = uow.execute(
            f"UPDATE player_data.statistics SET {assignments} WHERE user_id=?",
            tuple(amount for _, amount in amounts) + (user_id,),
        )
        if exists is None:
            names = ",".join(f'"{field}"' for field in fields)
            placeholders = ",".join("?" for _ in range(len(fields) + 1))
            changed = uow.execute(
                f"INSERT INTO player_data.statistics(user_id,{names}) VALUES({placeholders})",
                (user_id,) + tuple(amount for _, amount in amounts),
            )
        require_cultivation_write(changed, "normal_training_statistics_write_rejected")

    @staticmethod
    def _increment_weekly_task(uow: DatabaseUnitOfWork, user_id: str, task_period: str) -> None:
        row = uow.query_one(
            "SELECT weekly_period,weekly_progress FROM player_data.xiuxian_tasks WHERE user_id=?",
            (user_id,),
        )
        progress = {}
        if row is not None and str(row["weekly_period"] or "") == task_period:
            try:
                progress = json.loads(str(row["weekly_progress"] or "{}"))
            except (TypeError, ValueError):
                progress = {}
        progress["weekly_out_closing"] = min(
            7200, int(progress.get("weekly_out_closing", 0) or 0) + 1
        )
        encoded = json.dumps(progress, ensure_ascii=False, separators=(",", ":"))
        changed = uow.execute(
            "UPDATE player_data.xiuxian_tasks SET weekly_period=?,weekly_progress=? WHERE user_id=?",
            (task_period, encoded, user_id),
        )
        if row is None:
            changed = uow.execute(
                "INSERT INTO player_data.xiuxian_tasks(user_id,weekly_period,weekly_progress) VALUES(?,?,?)",
                (user_id, task_period, encoded),
            )
        require_cultivation_write(changed, "normal_training_task_write_rejected")


__all__ = ["NormalTrainingCompleteSqlRepository", "NormalTrainingCompleteResult"]
