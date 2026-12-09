from __future__ import annotations

import json
import sqlite3

import pytest

from nonebot_plugin_xiuxian_2.features.tasks.application import TaskProgressApplication
from nonebot_plugin_xiuxian_2.features.tasks.history import TaskHistoryRepository
from nonebot_plugin_xiuxian_2.features.tasks.migrations import apply_task_claim_player, apply_task_history, apply_task_progress
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


@pytest.fixture
def history(tmp_path):
    db = tmp_path / "player.db"
    with DatabaseUnitOfWork(db, immediate=True) as uow:
        apply_task_progress(uow)
        apply_task_claim_player(uow)
        apply_task_history(uow)
    return db, TaskProgressApplication(db)


def task(amount=1):
    return {"key": "daily_work", "cycle": "daily", "name": "悬赏", "target": 3, "amount": amount}


def test_rollover_keeps_old_progress_and_late_event_does_not_reset_today(history):
    db, app = history
    app.record("yesterday", "u", (("work", 1),), {"daily": "2026-12-08"}, [task()])
    app.record("today", "u", (("work", 1),), {"daily": "2026-12-09"}, [task()])
    app.record("late", "u", (("work", 1),), {"daily": "2026-12-08"}, [task()])
    today = app.read_states("u", {"daily": "2026-12-09"})
    yesterday = app.read_states("u", {"daily": "2026-12-08"})
    assert today["daily"][0] == {"daily_work": 1}
    assert yesterday["daily"][0] == {"daily_work": 2}
    assert app.record("late", "u", (("work", 1),), {"daily": "2026-12-09"}, [task()]).status == "duplicate"
    with sqlite3.connect(db) as conn:
        assert conn.execute("SELECT daily_period FROM xiuxian_tasks WHERE user_id='u'").fetchone()[0] == "2026-12-09"


def test_writable_normalization_archives_before_overwriting_and_never_regresses(history):
    db, app = history
    app.record("one", "u", (("work", 1),), {"daily": "2026-12-08"}, [task()])
    app.get_states("u", {"daily": "2026-12-09"})
    assert app.get_states("u", {"daily": "2026-12-08"})["daily"][0] == {"daily_work": 1}
    with sqlite3.connect(db) as conn:
        assert conn.execute("SELECT daily_period FROM xiuxian_tasks WHERE user_id='u'").fetchone()[0] == "2026-12-09"


def test_reading_status_creates_no_current_or_history_rows(history):
    db, app = history
    assert app.read_states("new", {"daily": "2026-12-09"})["daily"][0] == {}
    with sqlite3.connect(db) as conn:
        assert conn.execute("SELECT COUNT(*) FROM xiuxian_tasks").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM task_period_history").fetchone()[0] == 0


def test_direct_attached_writer_archives_old_period_and_claimed_state(history, tmp_path):
    db, app = history
    app.record("one", "u", (("work", 1),), {"daily": "2026-12-08"}, [task()])
    with sqlite3.connect(tmp_path / "game.db") as conn:
        conn.execute("ATTACH DATABASE ? AS player_data", (str(db),))
        conn.execute("UPDATE player_data.xiuxian_tasks SET daily_claimed='[\"daily_work\"]' WHERE user_id='u'")
        conn.execute("UPDATE player_data.xiuxian_tasks SET daily_period='2026-12-09',daily_progress='{}',daily_claimed='[]' WHERE user_id='u'")
    with DatabaseUnitOfWork(db, read_only=True) as uow:
        progress, claimed = TaskHistoryRepository.load(uow, "u", "daily", "2026-12-08")
    assert progress == {"daily_work": 1}
    assert claimed == ["daily_work"]


def test_history_trigger_and_main_update_share_rollback(history):
    db, app = history
    app.record("one", "u", (("work", 1),), {"daily": "2026-12-08"}, [task()])
    with pytest.raises(RuntimeError):
        with DatabaseUnitOfWork(db, immediate=True) as uow:
            uow.execute("UPDATE xiuxian_tasks SET daily_period='2026-12-09' WHERE user_id='u'")
            raise RuntimeError("abort")
    with DatabaseUnitOfWork(db, read_only=True) as uow:
        assert uow.query_one("SELECT daily_period FROM xiuxian_tasks WHERE user_id='u'")["daily_period"] == "2026-12-08"
        assert uow.query_one("SELECT 1 FROM task_period_history WHERE period='2026-12-09'") is None


def test_migration_repeated_and_pending_old_reservation_keeps_exclusive_right(history):
    db, _ = history
    with DatabaseUnitOfWork(db, immediate=True) as uow:
        uow.execute("INSERT INTO task_reward_claim_reservations(user_id,cycle,period,task_key,operation_id) "
                    "VALUES('u','daily','2026-12-08','daily_work','old-operation')")
        apply_task_history(uow)
        row = uow.query_one("SELECT * FROM daily_task_entitlements WHERE user_id='u'")
        assert (row["mode"], row["status"], row["operation_id"]) == ("normal", "reserved", "old-operation")
