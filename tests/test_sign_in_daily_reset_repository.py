from __future__ import annotations

import sqlite3
import ast
import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import Mock, patch
from pathlib import Path

import pytest

from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, OperationLedger
from nonebot_plugin_xiuxian_2.features.sign_in.application import SignInApplication
from nonebot_plugin_xiuxian_2.features.sign_in.daily_reset_repository import SignInDailyResetSqlRepository


def _ready_database(path: Path) -> Path:
    with DatabaseUnitOfWork(path, immediate=True) as uow:
        uow.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY,is_sign INTEGER)")
        uow.execute("INSERT INTO user_xiuxian VALUES('signed',1),('clear',0),('legacy-null',NULL)")
        OperationLedger().ensure_schema(uow)
    return path


def test_daily_reset_is_atomic_and_same_day_replay_preserves_new_signs(tmp_path: Path) -> None:
    database = _ready_database(tmp_path / "game.db")
    application = SignInApplication(database)

    first = application.reset_daily_flags("2026-10-03")
    with DatabaseUnitOfWork(database, immediate=True) as uow:
        uow.execute("UPDATE user_xiuxian SET is_sign=1 WHERE user_id='signed'")
    replay = application.reset_daily_flags("2026-10-03")
    next_day = application.reset_daily_flags("2026-10-04")

    assert (first.status, first.reset_count) == ("applied", 2)
    assert (replay.status, replay.reset_count) == ("duplicate", 2)
    assert (next_day.status, next_day.reset_count) == ("applied", 1)
    with DatabaseUnitOfWork(database, read_only=True) as uow:
        assert uow.query_one("SELECT is_sign FROM user_xiuxian WHERE user_id='signed'")["is_sign"] == 0
        assert uow.query_one("SELECT COUNT(*) AS count FROM operation_audit")["count"] == 2


def test_daily_reset_conflict_and_missing_schema_fail_closed(tmp_path: Path) -> None:
    database = _ready_database(tmp_path / "game.db")
    repository = SignInDailyResetSqlRepository(database)
    repository.reset("daily-reset", "2026-10-03")

    conflict = repository.reset("daily-reset", "2026-10-04")
    assert conflict.status == "operation_conflict"

    missing = tmp_path / "missing-ledger.db"
    with DatabaseUnitOfWork(missing, immediate=True) as uow:
        uow.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY,is_sign INTEGER)")
        uow.execute("INSERT INTO user_xiuxian VALUES('signed',1)")
    result = SignInDailyResetSqlRepository(missing).reset("daily-reset", "2026-10-03")
    assert result.status == "schema_missing"
    with DatabaseUnitOfWork(missing, read_only=True) as uow:
        assert uow.query_one("SELECT is_sign FROM user_xiuxian")["is_sign"] == 1
        assert uow.query_one(
            "SELECT 1 AS present FROM sqlite_master WHERE type='table' AND name='operation_ledger'"
        ) is None


def test_daily_reset_rolls_back_flag_and_ledger_when_audit_write_fails(tmp_path: Path) -> None:
    database = _ready_database(tmp_path / "game.db")
    with DatabaseUnitOfWork(database, immediate=True) as uow:
        uow.execute(
            "CREATE TRIGGER fail_sign_reset_audit BEFORE INSERT ON operation_audit "
            "BEGIN SELECT RAISE(ABORT,'audit failed'); END"
        )

    with pytest.raises(sqlite3.IntegrityError, match="audit failed"):
        SignInDailyResetSqlRepository(database).reset("daily-reset", "2026-10-03")

    with DatabaseUnitOfWork(database, read_only=True) as uow:
        assert uow.query_one("SELECT is_sign FROM user_xiuxian WHERE user_id='signed'")["is_sign"] == 1
        assert uow.query_one("SELECT COUNT(*) AS count FROM operation_ledger")["count"] == 0
        assert uow.query_one("SELECT COUNT(*) AS count FROM operation_audit")["count"] == 0


def test_query_indexes_preserve_legacy_flags_and_today_receipt_protection(tmp_path: Path) -> None:
    from nonebot_plugin_xiuxian_2.features.sign_in.migrations import (
        apply_sign_in_daily, apply_sign_in_query_indexes, apply_sign_in_statistics,
    )
    from nonebot_plugin_xiuxian_2.plugin import build_migrations

    assert next(item for item in build_migrations() if item.version == "sign_in.006").apply is apply_sign_in_query_indexes
    database = _ready_database(tmp_path / "game.db")
    with DatabaseUnitOfWork(database) as uow:
        apply_sign_in_daily(uow)
        apply_sign_in_statistics(uow)
        uow.execute("INSERT INTO user_xiuxian VALUES('negative',-1),('other',2)")
        uow.execute("INSERT INTO sign_in_daily(user_id,business_date,stone,operation_id) VALUES('signed','2026-11-13',1,'today')")
        uow.executemany("INSERT INTO user_xiuxian VALUES(?,0)", [(f"idle-{i}",) for i in range(500)])
        original = uow.query_all("SELECT * FROM user_xiuxian ORDER BY user_id")
        apply_sign_in_query_indexes(uow)
        apply_sign_in_query_indexes(uow)
        assert uow.query_all("SELECT * FROM user_xiuxian ORDER BY user_id") == original
        details = " ".join(row["detail"] for row in uow.query_all(
            "EXPLAIN QUERY PLAN SELECT COUNT(*) FROM user_xiuxian WHERE is_sign IS NOT 0"))
        assert "sign_in_flagged_rows" in details
        details = " ".join(row["detail"] for row in uow.query_all(
            "EXPLAIN QUERY PLAN SELECT MAX(created_at) FROM sign_in_statistics_events WHERE user_id=? AND event_key=?", ("signed", "sign")))
        assert "sign_in_statistics_user_events" in details
    repository = SignInDailyResetSqlRepository(database)
    result = repository.reset("indexed-reset", "2026-11-13")
    assert (result.status, result.reset_count, result.protected_count) == ("applied", 3, 1)
    assert repository.reset("indexed-reset", "2026-11-13").status == "duplicate"
    with DatabaseUnitOfWork(database) as uow:
        assert uow.query_all("SELECT user_id FROM user_xiuxian WHERE is_sign IS NOT 0") == [{"user_id": "signed"}]
        assert uow.query_one("SELECT COUNT(*) AS count FROM user_xiuxian")["count"] == 505


def test_indexed_reset_ignored_row_rolls_back_every_flag_and_ledger(tmp_path: Path) -> None:
    from nonebot_plugin_xiuxian_2.features.sign_in.migrations import apply_sign_in_query_indexes, apply_sign_in_statistics

    database = _ready_database(tmp_path / "game.db")
    with DatabaseUnitOfWork(database) as uow:
        apply_sign_in_statistics(uow)
        apply_sign_in_query_indexes(uow)
        original = uow.query_all("SELECT * FROM user_xiuxian ORDER BY user_id")
        uow.execute("CREATE TRIGGER refuse_reset BEFORE UPDATE ON user_xiuxian "
                    "WHEN OLD.user_id='legacy-null' BEGIN SELECT RAISE(IGNORE); END")
    with pytest.raises(RuntimeError, match="reset target changed"):
        SignInDailyResetSqlRepository(database).reset("indexed-reset", "2026-11-13")
    with DatabaseUnitOfWork(database) as uow:
        assert uow.query_all("SELECT * FROM user_xiuxian ORDER BY user_id") == original
        assert not uow.query_all("SELECT * FROM operation_ledger")
        assert not uow.query_all("SELECT * FROM operation_audit")


def test_actual_scheduler_entry_resets_once_for_business_date(tmp_path: Path) -> None:
    from nonebot_plugin_xiuxian_2 import paths

    database = _ready_database(tmp_path / "game.db")
    source = Path(__file__).resolve().parents[1] / "nonebot_plugin_xiuxian_2/features/scheduler/presentation/scheduler_commands.py"
    selected = {"_scheduler_business_date", "_daily_sign_reset", "_run_job", "daily_reset_sign"}
    functions = [node for node in ast.parse(source.read_text()).body
                 if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in selected]
    assert len(functions) == len(selected)
    for function in functions:
        function.decorator_list = []
    namespace = {"__package__": "nonebot_plugin_xiuxian_2.features.scheduler.presentation",
                 "scheduler": SimpleNamespace(timezone=timezone.utc), "logger": Mock()}
    exec(compile(ast.Module(body=functions, type_ignores=[]), str(source), "exec"), namespace)
    with patch.object(paths, "get_paths", return_value=SimpleNamespace(game_db=database)), patch("datetime.datetime") as clock:
        clock.now.return_value = datetime(2026, 11, 13, tzinfo=timezone.utc)
        asyncio.run(namespace["daily_reset_sign"]())
        with DatabaseUnitOfWork(database) as uow:
            assert uow.query_one("SELECT COUNT(*) AS count FROM user_xiuxian WHERE is_sign IS NOT 0")["count"] == 0
            uow.execute("UPDATE user_xiuxian SET is_sign=1 WHERE user_id='signed'")
        asyncio.run(namespace["daily_reset_sign"]())
    with DatabaseUnitOfWork(database) as uow:
        assert uow.query_one("SELECT is_sign FROM user_xiuxian WHERE user_id='signed'")["is_sign"] == 1
