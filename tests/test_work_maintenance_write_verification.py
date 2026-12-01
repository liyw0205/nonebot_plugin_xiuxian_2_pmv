import sqlite3

import pytest

from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.features.work.maintenance_repository import WorkDailyRefreshResetRepository
from nonebot_plugin_xiuxian_2.features.work.migrations import apply_work_daily_pending_index, apply_work_daily_refresh_reset
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


@pytest.fixture
def maintenance(tmp_path):
    database = tmp_path / "work.db"
    with DatabaseUnitOfWork(database) as uow:
        uow.execute("CREATE TABLE user_xiuxian(user_id TEXT,work_num INTEGER)")
        uow.execute("CREATE INDEX fixture_user_id ON user_xiuxian(user_id)")
        uow.executemany("INSERT INTO user_xiuxian VALUES(?,?)", (("a", 1), ("a", None), ("b", 0), ("c", 5)))
        apply_work_daily_refresh_reset(uow)
    return database


def snapshot(database):
    with sqlite3.connect(database) as conn:
        return {table: conn.execute(f"SELECT * FROM {table} ORDER BY rowid").fetchall() for table in (
            "user_xiuxian", "work_daily_refresh_reset_operations", "work_daily_refresh_reset_targets")}


def reset(database):
    return WorkDailyRefreshResetRepository(database).reset("2026-12-02", 5, chunk_size=2, updated_at="fixture")


@pytest.mark.parametrize("table,event,stage", [
    ("work_daily_refresh_reset_operations", "INSERT", "operation"),
    ("work_daily_refresh_reset_targets", "INSERT", "targets"),
    ("user_xiuxian", "UPDATE", "players"),
    ("work_daily_refresh_reset_targets", "UPDATE", "targets"),
    ("work_daily_refresh_reset_operations", "UPDATE", "operation"),
])
def test_daily_ignore_rolls_back_entire_chunk_and_same_date_recovers(maintenance, table, event, stage):
    before = snapshot(maintenance)
    with sqlite3.connect(maintenance) as conn:
        conn.execute(f"CREATE TRIGGER refuse_daily BEFORE {event} ON {table} BEGIN SELECT RAISE(IGNORE); END")
    with pytest.raises(DomainError) as error:
        reset(maintenance)
    assert error.value.code == f"work_daily_reset_{stage}_write_rejected"
    assert error.value.details == dict(reason=error.value.code, subject=stage)
    assert snapshot(maintenance) == before
    with sqlite3.connect(maintenance) as conn:
        conn.execute("DROP TRIGGER refuse_daily")
    resumed = reset(maintenance)
    assert (resumed.total, resumed.completed, resumed.changed, resumed.task_status) == (3, 2, 2, "running")
    finished = reset(maintenance)
    assert (finished.completed, finished.changed, finished.task_status) == (3, 2, "completed")
    assert reset(maintenance).status == "duplicate"


@pytest.mark.parametrize("body,stage", [
    ("UPDATE user_xiuxian SET work_num=0 WHERE user_id='a';", "players"),
    ("UPDATE work_daily_refresh_reset_targets SET status='pending' WHERE user_id='a';", "targets"),
    ("UPDATE work_daily_refresh_reset_operations SET changed=999;", "operation"),
])
def test_daily_final_operation_trigger_cannot_rewrite_prior_chunk_projections(maintenance, body, stage):
    before = snapshot(maintenance)
    with sqlite3.connect(maintenance) as conn:
        conn.execute(f"CREATE TRIGGER rewrite_daily AFTER UPDATE ON work_daily_refresh_reset_operations BEGIN {body} END")
    with pytest.raises(DomainError) as error:
        reset(maintenance)
    assert error.value.code == f"work_daily_reset_{stage}_write_rejected"
    assert snapshot(maintenance) == before


def test_pending_index_preserves_running_checkpoint_and_resume(maintenance):
    first = reset(maintenance)
    before = snapshot(maintenance)
    with DatabaseUnitOfWork(maintenance) as uow:
        apply_work_daily_pending_index(uow)
        apply_work_daily_pending_index(uow)
        plan = uow.query_all(
            "EXPLAIN QUERY PLAN SELECT user_id FROM work_daily_refresh_reset_targets "
            "WHERE business_date=? AND status='pending' ORDER BY user_id LIMIT 2", ("2026-12-02",),
        )
        count_plan = uow.query_all(
            "EXPLAIN QUERY PLAN SELECT COUNT(*),SUM(CASE WHEN work_num IS NOT 5 THEN 1 ELSE 0 END) FROM user_xiuxian"
        )
    assert "idx_work_daily_reset_pending" in str(plan) and snapshot(maintenance) == before
    assert "COVERING INDEX idx_work_refresh_count" in str(count_plan)
    resumed = reset(maintenance)
    assert (first.completed, resumed.completed, resumed.changed, resumed.task_status) == (2, 3, 2, "completed")
