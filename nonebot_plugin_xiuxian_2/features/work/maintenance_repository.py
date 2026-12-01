from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any

from ...infrastructure.database import DatabaseUnitOfWork
from .write_verification import changed, reject, verify


@dataclass(frozen=True)
class WorkDailyRefreshResetResult:
    status: str
    business_date: str
    task_status: str = ""
    reset_count: int = 0
    total: int = 0
    completed: int = 0
    changed: int = 0
    reason: str = ""
    subject: str = ""

    @property
    def succeeded(self) -> bool:
        return self.status in {"applied", "duplicate"}


class WorkDailyRefreshResetRepository:
    def __init__(self, database: str | Path, *, clock: Any | None = None) -> None:
        self.database = str(database)
        self.clock = clock

    @staticmethod
    def _date(value: Any) -> str:
        if isinstance(value, datetime):
            value = value.date()
        if isinstance(value, date):
            return value.isoformat()
        return date.fromisoformat(str(value).strip()).isoformat()

    @staticmethod
    def _result(uow: DatabaseUnitOfWork, business_date: str, status: str) -> WorkDailyRefreshResetResult:
        row = uow.query_one(
            "SELECT reset_count,total,completed,changed,status "
            "FROM work_daily_refresh_reset_operations WHERE business_date=?",
            (business_date,),
        )
        if row is None:
            return WorkDailyRefreshResetResult(status, business_date)
        return WorkDailyRefreshResetResult(
            status, business_date, str(row["status"]), int(row["reset_count"]),
            int(row["total"]), int(row["completed"]), int(row["changed"]),
            "work_daily_reset_config_conflict" if status == "operation_conflict" else "",
            "reset_count" if status == "operation_conflict" else "",
        )

    @staticmethod
    def _verify_chunk(uow, business_date, reset_count, updated_at):
        invalid_player = uow.query_one(
            "SELECT 1 FROM temp.work_daily_reset_chunk c WHERE "
            "(SELECT COUNT(*) FROM user_xiuxian u WHERE u.user_id=c.user_id)<>c.row_count "
            "OR EXISTS(SELECT 1 FROM user_xiuxian u WHERE u.user_id=c.user_id AND u.work_num IS NOT ?) LIMIT 1",
            (reset_count,),
        )
        if invalid_player is not None:
            reject("daily_reset", "players")
        invalid_target = uow.query_one(
            "SELECT 1 FROM temp.work_daily_reset_chunk c LEFT JOIN work_daily_refresh_reset_targets t "
            "ON t.business_date=? AND t.user_id=c.user_id WHERE t.user_id IS NULL "
            "OR t.status IS NOT CASE WHEN c.row_count>0 THEN 'applied' ELSE 'skipped' END "
            "OR t.previous_count IS NOT CASE WHEN c.row_count>0 THEN c.previous_count ELSE NULL END "
            "OR t.final_count IS NOT CASE WHEN c.row_count>0 THEN ? ELSE NULL END "
            "OR t.updated_at IS NOT ? LIMIT 1",
            (business_date, reset_count, updated_at),
        )
        if invalid_target is not None:
            reject("daily_reset", "targets")

    def reset(
        self,
        business_date: Any,
        reset_count: int,
        *,
        chunk_size: int = 500,
        updated_at: str | None = None,
    ) -> WorkDailyRefreshResetResult:
        business_date = self._date(business_date)
        reset_count, chunk_size = int(reset_count), max(1, int(chunk_size))
        if updated_at is None:
            if self.clock is None:
                raise ValueError("updated_at or clock is required")
            updated_at = self.clock.now().strftime("%Y-%m-%d %H:%M:%S")
        updated_at = str(updated_at)
        if reset_count < 0:
            raise ValueError("reset count must not be negative")
        with DatabaseUnitOfWork(self.database, immediate=True) as uow:
            operation = uow.query_one(
                "SELECT * FROM work_daily_refresh_reset_operations WHERE business_date=?",
                (business_date,),
            )
            if operation is None:
                total = int(uow.query_one(
                    "SELECT COUNT(*) AS n FROM (SELECT DISTINCT user_id FROM user_xiuxian)"
                )["n"])
                operation = dict(business_date=business_date, reset_count=reset_count, total=total,
                                 completed=0, changed=0, status="running" if total else "completed",
                                 created_at=updated_at, updated_at=updated_at)
                changed(uow.execute(
                    "INSERT INTO work_daily_refresh_reset_operations "
                    "(business_date,reset_count,total,status,created_at,updated_at) VALUES(?,?,?,?,?,?)",
                    (business_date, reset_count, total, operation["status"], updated_at, updated_at),
                ), "daily_reset", "operation")
                frozen = uow.execute(
                    "INSERT INTO work_daily_refresh_reset_targets(business_date,user_id,updated_at) "
                    "SELECT ?,COALESCE(CAST(user_id AS TEXT),'None'),? FROM user_xiuxian GROUP BY user_id",
                    (business_date, updated_at),
                )
                saved = uow.query_one(
                    "SELECT COUNT(*) AS n FROM work_daily_refresh_reset_targets WHERE business_date=? "
                    "AND status='pending' AND previous_count IS NULL AND final_count IS NULL AND updated_at=?",
                    (business_date, updated_at),
                )
                if frozen.rowcount != total or int(saved["n"]) != total:
                    reject("daily_reset", "targets")
                verify(uow, "work_daily_refresh_reset_operations", "business_date", business_date,
                       operation, "daily_reset", "operation")
                if not total:
                    return self._result(uow, business_date, "applied")
            else:
                if int(operation["reset_count"]) != reset_count:
                    return self._result(uow, business_date, "operation_conflict")
                if str(operation["status"]) == "completed":
                    return self._result(uow, business_date, "duplicate")

            # Keep only one chunk in SQLite; no full-player Python projection or daily progress scan.
            uow.execute(
                "CREATE TEMP TABLE IF NOT EXISTS work_daily_reset_chunk("
                "user_id TEXT PRIMARY KEY,row_count INTEGER,previous_count INTEGER,is_changed INTEGER)"
            )
            uow.execute("DELETE FROM temp.work_daily_reset_chunk")
            uow.execute(
                "INSERT INTO temp.work_daily_reset_chunk "
                "SELECT t.user_id,COUNT(u.user_id),MIN(COALESCE(u.work_num,0)),"
                "CASE WHEN COUNT(u.user_id)>0 AND (MIN(COALESCE(u.work_num,0))<>? "
                "OR MAX(COALESCE(u.work_num,0))<>?) THEN 1 ELSE 0 END "
                "FROM (SELECT user_id FROM work_daily_refresh_reset_targets "
                "WHERE business_date=? AND status='pending' ORDER BY user_id LIMIT ?) t "
                "LEFT JOIN user_xiuxian u ON u.user_id=t.user_id GROUP BY t.user_id",
                (reset_count, reset_count, business_date, chunk_size),
            )
            chunk = uow.query_one(
                "SELECT COUNT(*) AS total,COALESCE(SUM(row_count),0) AS rows,"
                "COALESCE(SUM(is_changed),0) AS changed FROM temp.work_daily_reset_chunk"
            )
            completed = int(operation["completed"]) + int(chunk["total"])
            if not chunk["total"] or completed > int(operation["total"]):
                reject("daily_reset", "targets")
            updated = uow.execute(
                "UPDATE user_xiuxian SET work_num=? WHERE user_id IN ("
                "SELECT user_id FROM temp.work_daily_reset_chunk WHERE row_count>0)", (reset_count,),
            )
            if updated.rowcount != int(chunk["rows"]):
                reject("daily_reset", "players")
            targets = uow.execute(
                "UPDATE work_daily_refresh_reset_targets SET "
                "status=CASE WHEN (SELECT row_count FROM temp.work_daily_reset_chunk c "
                "WHERE c.user_id=work_daily_refresh_reset_targets.user_id)>0 THEN 'applied' ELSE 'skipped' END,"
                "previous_count=(SELECT CASE WHEN row_count>0 THEN previous_count ELSE NULL END "
                "FROM temp.work_daily_reset_chunk c WHERE c.user_id=work_daily_refresh_reset_targets.user_id),"
                "final_count=CASE WHEN (SELECT row_count FROM temp.work_daily_reset_chunk c "
                "WHERE c.user_id=work_daily_refresh_reset_targets.user_id)>0 THEN ? ELSE NULL END,updated_at=? "
                "WHERE business_date=? AND status='pending' AND user_id IN (SELECT user_id FROM temp.work_daily_reset_chunk)",
                (reset_count, updated_at, business_date),
            )
            if targets.rowcount != int(chunk["total"]):
                reject("daily_reset", "targets")
            final = dict(operation, completed=completed, changed=int(operation["changed"]) + int(chunk["changed"]),
                         status="completed" if completed == int(operation["total"]) else "running", updated_at=updated_at)
            changed(uow.execute(
                "UPDATE work_daily_refresh_reset_operations SET completed=?,changed=?,status=?,updated_at=? "
                "WHERE business_date=? AND completed=? AND changed=? AND status='running'",
                (completed, final["changed"], final["status"], updated_at, business_date,
                 operation["completed"], operation["changed"]),
            ), "daily_reset", "operation")
            self._verify_chunk(uow, business_date, reset_count, updated_at)
            verify(uow, "work_daily_refresh_reset_operations", "business_date", business_date,
                   final, "daily_reset", "operation")
            return self._result(uow, business_date, "applied")


__all__ = ["WorkDailyRefreshResetRepository", "WorkDailyRefreshResetResult"]
