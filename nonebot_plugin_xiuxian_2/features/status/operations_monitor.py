"""首页「运行监控」运维指标的只读汇总。

所有采集均为只读：
- 指令、战斗、QQ 限流与数据库锁等待来自进程内 ``battle_metrics.snapshot()``；
- 数据库体积通过 ``context.database.path(key)`` 定位后读取文件 ``stat``；
- 备份时间读取 ``context.paths.backups`` 下最新文件/备份目录的 ``mtime``；
- 待恢复任务与 Outbox 积压通过 SQLite ``mode=ro`` + ``PRAGMA query_only`` 查询，
  不建库、不建表、不写入，任何缺失或异常都记录到 ``missing`` 而不编造数值。
"""
from __future__ import annotations

from contextlib import contextmanager
from ...infrastructure.database import DatabaseUnitOfWork
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping

from ...infrastructure.clock_parsing import BUSINESS_TZ, business_now
from ...infrastructure.observability import battle_metrics


DB_SIZE_KEYS = ("game_db", "player_db", "trade_db", "impart_db")
BATTLE_STAGES = ("queue", "read", "compute", "settle", "send")
DEFAULT_WINDOW_SECONDS = 300
DEFAULT_OVERDUE_SECONDS = 300
_SQLITE_TIMEOUT_SECONDS = 2.0


def _reference_timestamp(now: Any = None) -> float:
    """把 ``now``（Unix 秒或 datetime）转换为 Unix 秒时间戳。"""
    if isinstance(now, datetime):
        return business_now(now).replace(tzinfo=BUSINESS_TZ).timestamp()
    if isinstance(now, (int, float)) and not isinstance(now, bool):
        return float(now)
    return business_now().replace(tzinfo=BUSINESS_TZ).timestamp()


def _empty_stage(missing: bool = True) -> dict[str, Any]:
    return {
        "count": 0 if missing else 0,
        "failures": 0 if missing else 0,
        "success_rate": None,
        "p50_ms": None,
        "p95_ms": None,
        "sample_count": 0 if missing else None,
        "truncated": False if missing else None,
        "missing": missing,
    }


def _stage_summary(stages: Mapping[str, Any], stage: str, missing_paths: list[str], path: str) -> dict[str, Any]:
    row = stages.get(stage)
    if not isinstance(row, Mapping):
        missing_paths.append(path)
        return _empty_stage(True)
    missing = bool(row.get("missing")) or not row.get("count")
    summary = {
        "count": row.get("count") if not missing else 0,
        "failures": row.get("failures") if not missing else 0,
        "success_rate": row.get("success_rate") if not missing else None,
        "p50_ms": row.get("p50_ms") if not missing else None,
        "p95_ms": row.get("p95_ms") if not missing else None,
        "sample_count": row.get("sample_count"),
        "truncated": row.get("truncated"),
        "missing": missing,
    }
    if missing:
        missing_paths.append(path)
    return summary


def _database_path(context: Any, key: str) -> Path | None:
    database = getattr(context, "database", None)
    if database is None or not hasattr(database, "path"):
        return None
    value = database.path(key)
    return Path(value) if value is not None else None


def _collect_db_sizes(context: Any, missing_paths: list[str]) -> dict[str, int | None]:
    sizes: dict[str, int | None] = {}
    for key in DB_SIZE_KEYS:
        try:
            path = _database_path(context, key)
            sizes[key] = int(path.stat().st_size) if path is not None and path.is_file() else None
        except Exception:
            sizes[key] = None
        if sizes[key] is None:
            missing_paths.append(f"db_size_bytes.{key}")
    return sizes


def _backup_directory(context: Any) -> Path | None:
    paths = getattr(context, "paths", None)
    backups = None
    if paths is not None:
        backups = paths.get("backups") if isinstance(paths, Mapping) else getattr(paths, "backups", None)
    return Path(backups) if backups else None


def _collect_backup_latest_at(context: Any, missing_paths: list[str]) -> float | None:
    latest: float | None = None
    try:
        root = _backup_directory(context)
        if root is None or not root.is_dir():
            latest = None
        else:
            candidates: list[Path] = []
            for entry in root.iterdir():
                # 跳过隐藏文件、临时文件和符号链接，避免越界或读到半成品。
                if entry.name.startswith(".") or entry.is_symlink():
                    continue
                if entry.is_file() or entry.name != "db_backup":
                    candidates.append(entry)
                if entry.is_dir() and entry.name == "db_backup":
                    for child in entry.iterdir():
                        if not child.name.startswith(".") and not child.is_symlink() and child.is_file():
                            candidates.append(child)
            for item in candidates[:2000]:
                try:
                    mtime = item.stat(follow_symlinks=False).st_mtime
                except Exception:
                    continue
                if latest is None or mtime > latest:
                    latest = mtime
    except Exception:
        latest = None
    if latest is None:
        missing_paths.append("backup_latest_at")
    return latest


class _CursorResult:
    def __init__(self, rows):
        self._rows = [tuple(r.values()) for r in rows]

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchall(self):
        return list(self._rows)


class _UowReader:
    def __init__(self, uow):
        self._uow = uow

    def execute(self, sql, params=()):
        return _CursorResult(self._uow.query_all(sql, tuple(params or ())))


@contextmanager
def _open_readonly(path: Path):
    with DatabaseUnitOfWork(path, read_only=True, timeout=_SQLITE_TIMEOUT_SECONDS) as uow:
        uow.execute("PRAGMA query_only = ON")
        yield _UowReader(uow)


def _table_exists(reader, table: str) -> bool:
    return reader.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?", (table,)).fetchone() is not None


def _parse_timestamp(value: Any) -> float | None:
    if value is None:
        return None
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return float(value)
    text = str(value).strip()
    if not text:
        return None
    try:
        parsed = datetime.fromisoformat(text[:-1] + "+00:00" if text.endswith("Z") else text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        # operation_ledger / domain_outbox 的 ISO 时间由 SystemClock（UTC）写入。
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.timestamp()


def _missing_pending(overdue_seconds: int) -> dict[str, Any]:
    return {
        "started": None,
        "needs_reconcile": None,
        "failed": None,
        "total": None,
        "overdue": None,
        "overdue_seconds": overdue_seconds,
        "missing": True,
    }


def _collect_pending_tasks(path: Path | None, now_ts: float, overdue_seconds: int, missing_paths: list[str]) -> dict[str, Any]:
    result = _missing_pending(overdue_seconds)
    if path is not None and path.is_file():
        try:
            with _open_readonly(path) as connection:
                if _table_exists(connection, "operation_ledger"):
                    counts = dict(
                        connection.execute(
                            "SELECT status, COUNT(*) FROM operation_ledger "
                            "WHERE status IN ('started', 'needs_reconcile', 'failed') GROUP BY status"
                        ).fetchall()
                    )
                    started = int(counts.get("started", 0))
                    needs_reconcile = int(counts.get("needs_reconcile", 0))
                    failed = int(counts.get("failed", 0))
                    rows = connection.execute(
                        "SELECT created_at, updated_at FROM operation_ledger "
                        "WHERE status IN ('started', 'needs_reconcile') ORDER BY updated_at LIMIT 10000"
                    ).fetchall()
                    overdue = 0
                    for created_at, updated_at in rows:
                        ts = _parse_timestamp(updated_at) or _parse_timestamp(created_at)
                        if ts is not None and now_ts - ts > overdue_seconds:
                            overdue += 1
                    result = {
                        "started": started,
                        "needs_reconcile": needs_reconcile,
                        "failed": failed,
                        "total": started + needs_reconcile,
                        "overdue": overdue,
                        "overdue_seconds": overdue_seconds,
                        "missing": False,
                    }
        except Exception:
            result = _missing_pending(overdue_seconds)
    if result["missing"]:
        missing_paths.append("pending_tasks")
    return result


def _missing_backlog() -> dict[str, Any]:
    return {
        "pending": None,
        "ready": None,
        "dead": None,
        "total": None,
        "missing": True,
    }


def _collect_database_backlog(path: Path | None, missing_paths: list[str]) -> dict[str, Any]:
    result = _missing_backlog()
    if path is not None and path.is_file():
        try:
            with _open_readonly(path) as connection:
                if _table_exists(connection, "domain_outbox"):
                    now_iso = datetime.now(timezone.utc).isoformat()
                    pending, ready = connection.execute(
                        "SELECT COUNT(*), SUM(CASE WHEN next_attempt_at IS NULL OR next_attempt_at <= ? THEN 1 ELSE 0 END) "
                        "FROM domain_outbox WHERE status = 'pending'",
                        (now_iso,),
                    ).fetchone()
                    dead_row = connection.execute(
                        "SELECT COUNT(*) FROM domain_outbox WHERE status = 'dead'"
                    ).fetchone()
                    pending_count = int(pending or 0)
                    dead_count = int(dead_row[0] or 0) if dead_row else 0
                    result = {
                        "pending": pending_count,
                        "ready": int(ready or 0),
                        "dead": dead_count,
                        "total": pending_count + dead_count,
                        "missing": False,
                    }
        except Exception:
            result = _missing_backlog()
    if result["missing"]:
        missing_paths.append("database_backlog")
    return result


def collect_monitoring(context: Any, now: Any = None) -> dict[str, Any]:
    """同步采集首页运维监控指标。

    参数:
        context: ``RuntimeContext``（需含 ``database``、``paths``）。
        now: 可选参考时刻（Unix 秒或 ``datetime``），用于计算任务超期与采样时间。

    返回:
        包含 ``sampled_at``、``window_seconds``、``missing``（字符串列表）、
        ``command``、``battle``（queue/read/compute/settle/send 各阶段）、
        ``qq_rate_limit``、``db_size_bytes``、``db_lock_wait``、
        ``backup_latest_at``、``pending_tasks``、``database_backlog`` 的字典。
        所有 ``*_ms`` 字段单位为毫秒，``sampled_at`` / ``backup_latest_at`` 为 Unix 秒。
    """
    missing_paths: list[str] = []
    now_ts = _reference_timestamp(now)
    stages: Mapping[str, Any] = {}
    window_seconds = DEFAULT_WINDOW_SECONDS
    sample_start = None
    sample_end = None
    sampled_at: float = now_ts
    snapshot_failed = False
    try:
        snapshot = battle_metrics.snapshot()
        if isinstance(snapshot, Mapping):
            raw_stages = snapshot.get("stages")
            stages = raw_stages if isinstance(raw_stages, Mapping) else {}
            if isinstance(snapshot.get("window_seconds"), (int, float)):
                window_seconds = int(snapshot["window_seconds"])
            sample_start = snapshot.get("sample_start")
            sample_end = snapshot.get("sample_end")
            if isinstance(snapshot.get("sampled_at"), (int, float)) and now is None:
                sampled_at = float(snapshot["sampled_at"])
    except Exception:
        snapshot_failed = True

    if snapshot_failed:
        stages = {}
        sample_start = None
        sample_end = None

    command = _stage_summary(stages, "command", missing_paths, "command")
    battle = {
        stage: _stage_summary(stages, stage, missing_paths, f"battle.{stage}")
        for stage in BATTLE_STAGES
    }
    qq_rate_limit = _stage_summary(stages, "qq_rate_limit", missing_paths, "qq_rate_limit")
    db_lock_wait = _stage_summary(stages, "db_lock_wait", missing_paths, "db_lock_wait")

    db_size_bytes = _collect_db_sizes(context, missing_paths)
    backup_latest_at = _collect_backup_latest_at(context, missing_paths)

    game_db_path: Path | None = None
    try:
        game_db_path = _database_path(context, "game_db")
        if game_db_path is not None:
            game_db_path = game_db_path if game_db_path.is_file() else None
    except Exception:
        game_db_path = None

    overdue_seconds = DEFAULT_OVERDUE_SECONDS
    pending_tasks = _collect_pending_tasks(game_db_path, now_ts, overdue_seconds, missing_paths)
    database_backlog = _collect_database_backlog(game_db_path, missing_paths)

    return {
        "sampled_at": sampled_at,
        "sample_start": sample_start,
        "sample_end": sample_end,
        "window_seconds": window_seconds,
        "missing": missing_paths,
        "command": command,
        "battle": battle,
        "qq_rate_limit": qq_rate_limit,
        "db_size_bytes": db_size_bytes,
        "db_lock_wait": db_lock_wait,
        "backup_latest_at": backup_latest_at,
        "pending_tasks": pending_tasks,
        "database_backlog": database_backlog,
    }


__all__ = ["collect_monitoring"]
