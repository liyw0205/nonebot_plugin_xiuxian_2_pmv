from __future__ import annotations

import json
import sqlite3

import pytest

from . import test_tasks_task_claim_application as task_fixture
from nonebot_plugin_xiuxian_2.features.daily.application import DailyClaimApplication
from nonebot_plugin_xiuxian_2.features.daily.domain import DailyActor
from nonebot_plugin_xiuxian_2.features.daily.migrations import apply_daily_claims, apply_daily_prepare_failures
from nonebot_plugin_xiuxian_2.features.daily.repository import DailyClaimRepository
from nonebot_plugin_xiuxian_2.features.daily.task_source import TaskClaimSource
from nonebot_plugin_xiuxian_2.features.tasks.migrations import apply_task_history
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.core.player_reasons import reason_text


@pytest.fixture
def task_claims():
    case = task_fixture.TaskClaimApplicationTest(methodName="runTest")
    case.setUp()
    with DatabaseUnitOfWork(case.game, immediate=True) as uow:
        apply_daily_claims(uow)
        apply_daily_prepare_failures(uow)
    with DatabaseUnitOfWork(case.player, immediate=True) as uow:
        apply_task_history(uow)
    source = TaskClaimSource(case.app, case.tasks,
                             lambda: {"daily": "2026-09-27", "weekly": "2026-W39"}, lambda: 10)
    repo = DailyClaimRepository(case.game)
    app = DailyClaimApplication(repo, {"tasks": source})
    try:
        yield case, source, repo, app, DailyActor("test-bot", "u")
    finally:
        case.tearDown()


def test_aggregated_tasks_and_manual_claim_share_reward_reservations(task_claims):
    case, _, _, app, actor = task_claims
    result = app.claim(actor, "daily-parent")
    assert result.status == "completed"
    assert case.claim("manual").tasks == ()
    assert case.claim("manual").status == "duplicate"
    assert (case.quantity(10), case.quantity(11)) == (3, 1)
    with sqlite3.connect(case.player) as conn:
        assert conn.execute("SELECT COUNT(*) FROM daily_task_entitlements WHERE status='applied'").fetchone()[0] == 2


def test_manual_claim_before_parent_execution_is_already_claimed(task_claims):
    case, source, repo, app, actor = task_claims
    repo.create(actor, "parent", "all", source.prepare(actor), 100)
    case.claim("manual")
    result, _ = app.resume(actor, "parent", "all")
    assert result.steps[0]["status"] == "already_claimed"
    assert (case.quantity(10), case.quantity(11)) == (3, 1)


def test_later_completed_task_is_not_added_to_frozen_plan(task_claims):
    case, source, repo, app, actor = task_claims
    with sqlite3.connect(case.player) as conn:
        conn.execute("UPDATE xiuxian_tasks SET daily_progress=?", (json.dumps({"d1": 1, "d2": 0}),))
    repo.create(actor, "parent", "all", source.prepare(actor), 100)
    with sqlite3.connect(case.player) as conn:
        conn.execute("UPDATE xiuxian_tasks SET daily_progress=?", (json.dumps({"d1": 1, "d2": 2}),))
    app.resume(actor, "parent", "all")
    assert case.quantity(10) == 1
    assert case.claimed("daily") == ["d1"]
    assert case.claim("manual").status == "applied"
    assert case.quantity(10) == 3


def test_source_commit_before_confirmation_recovers_without_double_reward(task_claims):
    case, _, _, app, actor = task_claims
    with sqlite3.connect(case.player) as conn:
        conn.execute("CREATE TRIGGER fail_confirmation BEFORE UPDATE OF daily_claimed ON xiuxian_tasks "
                     "BEGIN SELECT RAISE(ABORT,'confirmation failed'); END")
    result = app.claim(actor, "parent")
    assert result.status == "retryable"
    assert case.quantity(10) == 3
    with sqlite3.connect(case.player) as conn:
        conn.execute("DROP TRIGGER fail_confirmation")
    assert app.claim(actor, "parent").status == "completed"
    assert case.quantity(10) == 3
    assert case.claimed("daily") == ["d1", "d2"]


def test_recovered_task_cannot_obtain_normal_reward_even_if_progress_completed(task_claims):
    case, _, _, _, _ = task_claims
    with sqlite3.connect(case.player) as conn:
        conn.execute("INSERT INTO daily_task_entitlements(user_id,period,task_key,mode,status,operation_id) "
                     "VALUES('u','2026-09-27','d1','recovery','applied','recovered')")
    result = case.claim("manual", cycle="daily")
    assert [task["key"] for task in result.tasks] == ["d2"]
    assert case.quantity(10) == 2


def test_cross_day_confirmation_updates_old_history_not_today_claims(task_claims):
    case, _, _, _, _ = task_claims
    with sqlite3.connect(case.player) as conn:
        conn.execute("CREATE TRIGGER fail_confirmation BEFORE UPDATE OF daily_claimed ON xiuxian_tasks "
                     "BEGIN SELECT RAISE(ABORT,'confirmation failed'); END")
    with pytest.raises(sqlite3.IntegrityError):
        case.claim("old-claim", cycle="daily")
    with sqlite3.connect(case.player) as conn:
        conn.execute("DROP TRIGGER fail_confirmation")
        conn.execute("UPDATE xiuxian_tasks SET daily_period='2026-09-28',daily_progress='{}',daily_claimed='[]'")
    assert case.claim("old-claim", cycle="daily").status == "applied"
    assert case.claimed("daily") == []
    with sqlite3.connect(case.player) as conn:
        row = conn.execute("SELECT claimed_json FROM task_period_history WHERE user_id='u' AND cycle='daily' AND period='2026-09-27'").fetchone()
        assert json.loads(row[0]) == ["d1", "d2"]
    assert case.quantity(10) == 3


@pytest.mark.parametrize("phase", ["reserve", "finalize", "release"])
def test_entitlement_write_mismatch_never_leaves_a_false_success(task_claims, phase):
    case, _, _, _, _ = task_claims
    with sqlite3.connect(case.player) as conn:
        if phase == "reserve":
            conn.execute("CREATE TRIGGER corrupt_entitlement AFTER INSERT ON daily_task_entitlements "
                         "BEGIN UPDATE daily_task_entitlements SET operation_id='wrong' WHERE user_id=NEW.user_id; END")
        elif phase == "finalize":
            conn.execute("CREATE TRIGGER corrupt_entitlement AFTER UPDATE ON daily_task_entitlements "
                         "BEGIN UPDATE daily_task_entitlements SET result_json='{}' WHERE user_id=NEW.user_id; END")
        else:
            conn.execute("CREATE TRIGGER keep_entitlement BEFORE DELETE ON daily_task_entitlements "
                         "BEGIN SELECT RAISE(IGNORE); END")
    with pytest.raises(DomainError) as exc:
        case.claim("failed", cycle="daily", max_goods_num=1 if phase == "release" else 10)
    assert exc.value.code == "task_claim_reservation_write_rejected"
    assert reason_text(exc.value.code)
    assert case.claimed("daily") == []
    assert case.quantity(10) == (3 if phase == "finalize" else 0)
    with sqlite3.connect(case.player) as conn:
        rows = conn.execute("SELECT status,operation_id FROM daily_task_entitlements ORDER BY task_key").fetchall()
        if phase == "reserve":
            assert rows == []
        else:
            assert rows == [("reserved", "failed"), ("reserved", "failed")]


@pytest.mark.parametrize("corruption", ["missing-table", "bad-json", "wrong-json-type"])
def test_task_source_read_error_is_not_presented_as_no_rewards(task_claims, corruption):
    case, source, _, _, actor = task_claims
    with sqlite3.connect(case.player) as conn:
        if corruption == "missing-table":
            conn.execute("DROP TABLE xiuxian_tasks")
        else:
            conn.execute("UPDATE xiuxian_tasks SET daily_progress=?", ("not-json" if corruption == "bad-json" else "[]",))
    with pytest.raises(sqlite3.OperationalError if corruption == "missing-table" else DomainError):
        source.prepare(actor)
