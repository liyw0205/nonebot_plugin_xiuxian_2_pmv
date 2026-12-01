from __future__ import annotations

import sqlite3
from pathlib import Path
import ast
import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, OperationLedger
from nonebot_plugin_xiuxian_2.features.beg.application import BegApplication
from nonebot_plugin_xiuxian_2.features.beg.daily_reset_repository import BegDailyResetSqlRepository


def _ready_database(path: Path) -> Path:
    with DatabaseUnitOfWork(path, immediate=True) as uow:
        uow.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY,is_beg INTEGER)")
        uow.execute("INSERT INTO user_xiuxian VALUES('claimed',1),('clear',0),('legacy-null',NULL)")
        OperationLedger().ensure_schema(uow)
    return path


def test_daily_reset_is_atomic_and_same_day_replay_preserves_new_claims(tmp_path: Path) -> None:
    database = _ready_database(tmp_path / "game.db")
    application = BegApplication(database)

    first = application.reset_daily_claim_flag("2026-10-03")
    with DatabaseUnitOfWork(database, immediate=True) as uow:
        uow.execute("UPDATE user_xiuxian SET is_beg=1 WHERE user_id='claimed'")
    replay = application.reset_daily_claim_flag("2026-10-03")
    next_day = application.reset_daily_claim_flag("2026-10-04")

    assert (first.status, first.reset_count) == ("applied", 2)
    assert (replay.status, replay.reset_count) == ("duplicate", 2)
    assert (next_day.status, next_day.reset_count) == ("applied", 1)
    with DatabaseUnitOfWork(database, read_only=True) as uow:
        assert uow.query_one("SELECT is_beg FROM user_xiuxian WHERE user_id='claimed'")["is_beg"] == 0
        assert uow.query_one("SELECT COUNT(*) AS count FROM operation_audit")["count"] == 2


def test_daily_reset_conflict_and_missing_schema_fail_closed(tmp_path: Path) -> None:
    database = _ready_database(tmp_path / "game.db")
    repository = BegDailyResetSqlRepository(database)
    repository.reset("daily-reset", "2026-10-03")

    conflict = repository.reset("daily-reset", "2026-10-04")
    assert conflict.status == "operation_conflict"

    missing = tmp_path / "missing-ledger.db"
    with DatabaseUnitOfWork(missing, immediate=True) as uow:
        uow.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY,is_beg INTEGER)")
        uow.execute("INSERT INTO user_xiuxian VALUES('claimed',1)")
    result = BegDailyResetSqlRepository(missing).reset("daily-reset", "2026-10-03")
    assert result.status == "schema_missing"
    with DatabaseUnitOfWork(missing, read_only=True) as uow:
        assert uow.query_one("SELECT is_beg FROM user_xiuxian")["is_beg"] == 1
        assert uow.query_one(
            "SELECT 1 AS present FROM sqlite_master WHERE type='table' AND name='operation_ledger'"
        ) is None


def test_daily_reset_rolls_back_flag_and_ledger_when_audit_write_fails(tmp_path: Path) -> None:
    database = _ready_database(tmp_path / "game.db")
    with DatabaseUnitOfWork(database, immediate=True) as uow:
        uow.execute(
            "CREATE TRIGGER fail_beg_reset_audit BEFORE INSERT ON operation_audit "
            "BEGIN SELECT RAISE(ABORT,'audit failed'); END"
        )

    with pytest.raises(sqlite3.IntegrityError, match="audit failed"):
        BegDailyResetSqlRepository(database).reset("daily-reset", "2026-10-03")

    with DatabaseUnitOfWork(database, read_only=True) as uow:
        assert uow.query_one("SELECT is_beg FROM user_xiuxian WHERE user_id='claimed'")["is_beg"] == 1
        assert uow.query_one("SELECT COUNT(*) AS count FROM operation_ledger")["count"] == 0
        assert uow.query_one("SELECT COUNT(*) AS count FROM operation_audit")["count"] == 0


def test_claimed_flag_partial_index_preserves_legacy_null_and_nonzero_reset(tmp_path: Path) -> None:
    from nonebot_plugin_xiuxian_2.features.beg.migrations import apply_beg_claimed_flag_index
    from nonebot_plugin_xiuxian_2.plugin import build_migrations

    migration = next(item for item in build_migrations() if item.version == "beg.002")
    assert migration.apply is apply_beg_claimed_flag_index
    database = _ready_database(tmp_path / "game.db")
    with DatabaseUnitOfWork(database) as uow:
        uow.execute("INSERT INTO user_xiuxian VALUES('negative',-1),('other-nonzero',2)")
        uow.executemany("INSERT INTO user_xiuxian VALUES(?,0)", [(f"idle-{i}",) for i in range(500)])
        before = uow.query_all("SELECT * FROM user_xiuxian ORDER BY user_id")
        apply_beg_claimed_flag_index(uow)
        apply_beg_claimed_flag_index(uow)
        assert uow.query_all("SELECT * FROM user_xiuxian ORDER BY user_id") == before
        for query in ("SELECT COUNT(*) FROM user_xiuxian WHERE is_beg IS NOT 0",
                      "UPDATE user_xiuxian SET is_beg=0 WHERE is_beg IS NOT 0"):
            details = " ".join(row["detail"] for row in uow.query_all("EXPLAIN QUERY PLAN " + query))
            assert "beg_claimed_flag_rows" in details
            assert "SCAN user_xiuxian" not in details or "USING" in details
    result = BegDailyResetSqlRepository(database).reset("indexed-reset", "2026-11-13")
    assert (result.status, result.reset_count) == ("applied", 4)
    with DatabaseUnitOfWork(database, read_only=True) as uow:
        assert uow.query_one("SELECT COUNT(*) AS count FROM user_xiuxian WHERE is_beg IS NOT 0")["count"] == 0
        assert uow.query_one("SELECT COUNT(*) AS count FROM user_xiuxian")["count"] == 505
    with DatabaseUnitOfWork(database) as uow:
        uow.execute("UPDATE user_xiuxian SET is_beg=1 WHERE user_id='clear'")
    replay = BegDailyResetSqlRepository(database).reset("indexed-reset", "2026-11-13")
    assert replay.status == "duplicate" and replay.reset_count == 4
    with DatabaseUnitOfWork(database, read_only=True) as uow:
        assert uow.query_one("SELECT is_beg FROM user_xiuxian WHERE user_id='clear'")["is_beg"] == 1


def test_indexed_reset_ignored_row_rolls_back_all_rows_and_receipts(tmp_path: Path) -> None:
    from nonebot_plugin_xiuxian_2.features.beg.migrations import apply_beg_claimed_flag_index

    database = _ready_database(tmp_path / "game.db")
    with DatabaseUnitOfWork(database) as uow:
        apply_beg_claimed_flag_index(uow)
        before = uow.query_all("SELECT * FROM user_xiuxian ORDER BY user_id")
        uow.execute("CREATE TRIGGER refuse_reset BEFORE UPDATE ON user_xiuxian "
                    "WHEN OLD.user_id='legacy-null' BEGIN SELECT RAISE(IGNORE); END")
    with pytest.raises(RuntimeError, match="reset target changed"):
        BegDailyResetSqlRepository(database).reset("indexed-reset", "2026-11-13")
    with DatabaseUnitOfWork(database) as uow:
        assert uow.query_all("SELECT * FROM user_xiuxian ORDER BY user_id") == before
        assert uow.query_one("SELECT COUNT(*) AS count FROM operation_ledger")["count"] == 0
        assert uow.query_one("SELECT COUNT(*) AS count FROM operation_audit")["count"] == 0
        uow.execute("DROP TRIGGER refuse_reset")
    assert BegDailyResetSqlRepository(database).reset("indexed-reset", "2026-11-13").reset_count == 2


def test_actual_scheduler_entry_uses_atomic_reset_and_same_business_day_replay(tmp_path: Path) -> None:
    from nonebot_plugin_xiuxian_2.features.beg.migrations import apply_beg_claimed_flag_index
    from nonebot_plugin_xiuxian_2 import paths

    database = _ready_database(tmp_path / "game.db")
    with DatabaseUnitOfWork(database) as uow:
        apply_beg_claimed_flag_index(uow)
    source = Path(__file__).resolve().parents[1] / "nonebot_plugin_xiuxian_2/features/scheduler/presentation/scheduler_commands.py"
    selected = {"_scheduler_business_date", "_daily_beg_reset", "_run_job", "daily_reset_beg"}
    functions = [node for node in ast.parse(source.read_text()).body
                 if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in selected]
    assert len(functions) == len(selected)
    for function in functions:
        function.decorator_list = []
    namespace = {"__package__": "nonebot_plugin_xiuxian_2.features.scheduler.presentation",
                 "scheduler": SimpleNamespace(timezone=timezone.utc), "logger": Mock()}
    exec(compile(ast.Module(body=functions, type_ignores=[]), str(source), "exec"), namespace)
    with patch.object(paths, "get_paths", return_value=SimpleNamespace(game_db=database)), \
            patch("datetime.datetime") as clock:
        clock.now.return_value = datetime(2026, 11, 13, tzinfo=timezone.utc)
        asyncio.run(namespace["daily_reset_beg"]())
        with DatabaseUnitOfWork(database) as uow:
            assert uow.query_one("SELECT COUNT(*) AS count FROM user_xiuxian WHERE is_beg IS NOT 0")["count"] == 0
            uow.execute("UPDATE user_xiuxian SET is_beg=1 WHERE user_id='claimed'")
        asyncio.run(namespace["daily_reset_beg"]())
    with DatabaseUnitOfWork(database, read_only=True) as uow:
        assert uow.query_one("SELECT is_beg FROM user_xiuxian WHERE user_id='claimed'")["is_beg"] == 1
        assert uow.query_one("SELECT COUNT(*) AS count FROM operation_ledger")["count"] == 1
