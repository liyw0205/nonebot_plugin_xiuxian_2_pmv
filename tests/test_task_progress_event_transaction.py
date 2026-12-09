from __future__ import annotations

import ast
import json
import sqlite3
from pathlib import Path

import nonebot
import pytest

nonebot.init()

from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.features.tasks.migrations import apply_task_progress
from nonebot_plugin_xiuxian_2.features.tasks.progress import TasksProgressRepository
from nonebot_plugin_xiuxian_2.features.tasks.application import TaskProgressApplication
from nonebot_plugin_xiuxian_2.features.tasks.task_data import (
    record_task_progress_event_strict,
    task_manager,
)
from nonebot_plugin_xiuxian_2.features.tasks.transaction_service import TaskProgressEventService


PERIODS = {"daily": "2026-07-14", "weekly": "2026-W29"}
TASKS = (
    {
        "key": "daily_sign",
        "cycle": "daily",
        "name": "今日问道",
        "target": 1,
        "amount": 1,
    },
    {
        "key": "weekly_sign",
        "cycle": "weekly",
        "name": "七日勤修",
        "target": 2,
        "amount": 1,
    },
)


def read_state(database: Path):
    with sqlite3.connect(database) as conn:
        row = conn.execute(
            "SELECT daily_period,daily_progress,daily_claimed,"
            "weekly_period,weekly_progress,weekly_claimed "
            "FROM xiuxian_tasks WHERE user_id='u'"
        ).fetchone()
    return (
        row[0],
        json.loads(row[1]),
        json.loads(row[2]),
        row[3],
        json.loads(row[4]),
        json.loads(row[5]),
    )


def new_service(database: Path):
    with DatabaseUnitOfWork(database, immediate=True) as uow:
        apply_task_progress(uow)
    return TasksProgressRepository(database)


@pytest.mark.parametrize("field,value", [
    ("daily_progress", "broken"), ("daily_progress", "[]"),
    ("daily_claimed", "broken"), ("daily_claimed", "{}"),
])
def test_event_does_not_overwrite_corrupt_current_task_state(tmp_path, field, value):
    database = tmp_path / "player.db"
    service = new_service(database)
    with DatabaseUnitOfWork(database, immediate=True) as uow:
        uow.execute("INSERT INTO xiuxian_tasks(user_id,daily_period,daily_progress,daily_claimed,"
                    "weekly_period,weekly_progress,weekly_claimed) VALUES('u',?,'{}','[]',?,'{}','[]')",
                    (PERIODS["daily"], PERIODS["weekly"]))
        uow.execute(f"UPDATE xiuxian_tasks SET {field}=? WHERE user_id='u'", (value,))
        before = uow.query_one("SELECT * FROM xiuxian_tasks WHERE user_id='u'")
    with pytest.raises(DomainError) as failure:
        service.record("invalid-state", "u", (("sign_in", 1),), PERIODS, TASKS)
    assert failure.value.code == "task_history_invalid"
    with DatabaseUnitOfWork(database, read_only=True) as uow:
        assert uow.query_one("SELECT * FROM xiuxian_tasks WHERE user_id='u'") == before
        assert uow.query_one("SELECT COUNT(*) AS n FROM task_progress_event_operations")["n"] == 0


def test_event_updates_all_mappings_and_cycles_in_one_operation(tmp_path: Path) -> None:
    database = tmp_path / "player.db"
    service = new_service(database)
    tasks = (
        {
            "key": "daily_close",
            "cycle": "daily",
            "name": "闭关归元",
            "target": 3,
            "amount": 3,
        },
        {
            "key": "weekly_training",
            "cycle": "weekly",
            "name": "道心不辍",
            "target": 5,
            "amount": 5,
        },
        {
            "key": "weekly_other",
            "cycle": "weekly",
            "name": "并行周常",
            "target": 2,
            "amount": 2,
        },
    )

    result = service.record(
        "event-1",
        "u",
        (("out_closing", 3), ("cultivation_time", 2)),
        PERIODS,
        tasks,
    )

    assert result.status == "applied"
    assert result.completed == ("闭关归元", "道心不辍", "并行周常")
    state = read_state(database)
    assert state == (
        "2026-07-14",
        {"daily_close": 3},
        [],
        "2026-W29",
        {"weekly_other": 2, "weekly_training": 5},
        [],
    )


def test_replay_returns_first_completion_and_conflict_does_not_mutate(tmp_path: Path) -> None:
    database = tmp_path / "player.db"
    service = new_service(database)

    first = service.record("same", "u", (("sign_in", 1),), PERIODS, TASKS)
    duplicate = service.record(
        "same",
        "u",
        (("sign_in", 1),),
        {"daily": "2099-01-01", "weekly": "2099-W01"},
        (
            {**TASKS[0], "name": "配置已变化", "target": 99},
            {**TASKS[1], "target": 99},
        ),
    )
    conflict = service.record(
        "same", "u", (("sign_in", 2),), PERIODS, TASKS
    )

    assert (first.status, duplicate.status, conflict.status) == (
        "applied",
        "duplicate",
        "operation_conflict",
    )
    assert first.completed == duplicate.completed == ("今日问道",)
    assert read_state(database)[1:5:3] == (
        {"daily_sign": 1},
        {"weekly_sign": 1},
    )
    with sqlite3.connect(database) as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM task_progress_event_operations"
        ).fetchone()[0] == 1


def test_new_event_can_finish_task_but_replay_cannot_increment_twice(tmp_path: Path) -> None:
    database = tmp_path / "player.db"
    service = new_service(database)

    service.record("first", "u", (("sign_in", 1),), PERIODS, TASKS)
    second = service.record("second", "u", (("sign_in", 1),), PERIODS, TASKS)
    replay = service.record("second", "u", (("sign_in", 1),), PERIODS, TASKS)

    assert second.completed == replay.completed == ("七日勤修",)
    assert read_state(database)[4] == {"weekly_sign": 2}


def test_period_rollover_resets_progress_and_claimed_together(tmp_path: Path) -> None:
    database = tmp_path / "player.db"
    service = new_service(database)
    service.get_states("u", PERIODS)
    with sqlite3.connect(database) as conn:
        conn.execute(
            "UPDATE xiuxian_tasks SET daily_progress=?,daily_claimed=?,"
            "weekly_progress=?,weekly_claimed=? WHERE user_id='u'",
            (
                json.dumps({"old_daily": 8}),
                json.dumps(["old_daily"]),
                json.dumps({"old_weekly": 9}),
                json.dumps(["old_weekly"]),
            ),
        )
        conn.commit()

    states = service.get_states(
        "u", {"daily": "2026-07-15", "weekly": "2026-W30"}
    )

    assert states == {
        "daily": ({}, [], "2026-07-15"),
        "weekly": ({}, [], "2026-W30"),
    }
    assert read_state(database) == (
        "2026-07-15",
        {},
        [],
        "2026-W30",
        {},
        [],
    )


def test_closing_task_projection_uses_frozen_occurrence_period(tmp_path: Path) -> None:
    database = tmp_path / "player.db"
    with DatabaseUnitOfWork(database, immediate=True) as uow:
        apply_task_progress(uow)
    previous = task_manager.progress_application
    task_manager.progress_application = TaskProgressApplication(database)
    try:
        record_task_progress_event_strict(
            "u",
            (("out_closing", 45),),
            operation_id="task-progress:closing-1",
            occurred_at="2026-01-05T10:00:00+08:00",
        )
        with sqlite3.connect(database) as conn:
            row = conn.execute(
                "SELECT daily_period,weekly_period FROM xiuxian_tasks WHERE user_id='u'"
            ).fetchone()
        assert row == ("2026-01-05", "2026-W02")
    finally:
        task_manager.progress_application = previous


def test_operation_insert_failure_rolls_back_both_cycle_updates(tmp_path: Path) -> None:
    database = tmp_path / "player.db"
    service = new_service(database)
    service.get_states("u", PERIODS)
    with sqlite3.connect(database) as conn:
        conn.execute(
            "UPDATE xiuxian_tasks SET daily_progress=?,weekly_progress=? "
            "WHERE user_id='u'",
            (json.dumps({"before_daily": 4}), json.dumps({"before_weekly": 5})),
        )
        conn.execute(
            "CREATE TRIGGER fail_task_progress_operation BEFORE INSERT ON "
            "task_progress_event_operations BEGIN SELECT RAISE(ABORT,'failed'); END"
        )
        conn.commit()

    with pytest.raises(sqlite3.IntegrityError, match="failed"):
        service.record(
            "failed",
            "u",
            (("sign_in", 1),),
            {"daily": "2026-07-15", "weekly": "2026-W30"},
            TASKS,
        )

    assert read_state(database) == (
        "2026-07-14",
        {"before_daily": 4},
        [],
        "2026-W29",
        {"before_weekly": 5},
        [],
    )


def test_event_without_matching_task_still_gets_an_idempotency_record(tmp_path: Path) -> None:
    database = tmp_path / "player.db"
    service = new_service(database)

    first = service.record("unknown", "u", (("unknown", 1),), {}, ())
    duplicate = service.record("unknown", "u", (("unknown", 1),), {}, ())

    assert (first.status, duplicate.status) == ("applied", "duplicate")
    assert first.completed == duplicate.completed == ()


def test_task_manager_event_path_uses_feature_application(tmp_path: Path) -> None:
    assert TaskProgressEventService is TasksProgressRepository
    database = tmp_path / "player.db"
    with DatabaseUnitOfWork(database, immediate=True) as uow:
        apply_task_progress(uow)
    previous_application = task_manager.progress_application
    task_manager.progress_application = TaskProgressApplication(database)
    try:
        result = task_manager.record_progress_event("u", (("work", 1),), "work-op")
    finally:
        task_manager.progress_application = previous_application

    assert result.status == "applied"
    states = TasksProgressRepository(database).get_states(
        "u",
        {
            "daily": task_manager._period_key("daily"),
            "weekly": task_manager._period_key("weekly"),
        },
    )
    assert states["daily"][0] == {"daily_work": 1}
    assert states["weekly"][0] == {"weekly_work": 1}


def test_legacy_transaction_module_reexports_compatibility_identity() -> None:
    from nonebot_plugin_xiuxian_2.compatibility.legacy_task_transactions import (
        LegacyTaskProgressEventService as CompatibilityService,
    )
    from nonebot_plugin_xiuxian_2.features.tasks.transaction_service import (
        LegacyTaskProgressEventService as LegacyService,
    )

    assert LegacyService is CompatibilityService
    assert TaskProgressEventService is TasksProgressRepository


def test_production_entries_use_batched_idempotent_task_events() -> None:
    root = (Path(__file__).parents[1]) / 'nonebot_plugin_xiuxian_2'
    task_source = ((Path(__file__).parents[1]) / 'nonebot_plugin_xiuxian_2/features/tasks/task_data.py').read_text(encoding="utf-8")
    event_source = ((Path(__file__).parents[1]) / 'nonebot_plugin_xiuxian_2/features/world_events/game_events.py').read_text(encoding="utf-8")
    base_source = ((Path(__file__).parents[1]) / 'nonebot_plugin_xiuxian_2/features/base/presentation/base_commands.py').read_text(encoding="utf-8")
    buff_source = ((Path(__file__).parents[1]) / 'nonebot_plugin_xiuxian_2/features/buff/presentation/buff_commands.py').read_text(encoding="utf-8")
    impart_source = ((Path(__file__).parents[1]) / 'nonebot_plugin_xiuxian_2/features/impart_pk/presentation/impart_pk_commands.py').read_text(encoding="utf-8")
    work_source = ((Path(__file__).parents[1]) / 'nonebot_plugin_xiuxian_2/features/work/presentation/work_commands.py').read_text(encoding="utf-8")
    work_effects_source = (root / "features/work/effects.py").read_text(encoding="utf-8")
    pet_source = ((Path(__file__).parents[1]) / 'nonebot_plugin_xiuxian_2/features/pet/presentation/pet_commands.py').read_text(encoding="utf-8")
    closing_effects_source = (root / "compatibility/buff_closing_effects.py").read_text(encoding="utf-8")
    task_repository_source = (root / "features/sign_in/tasks.py").read_text(encoding="utf-8")
    task_effects_source = (root / "features/sign_in/task_effects.py").read_text(encoding="utf-8")
    progress_repository_source = (root / "features/tasks/progress.py").read_text(encoding="utf-8")

    assert "TaskProgressApplication(get_paths().player_db)" in task_source
    assert "TaskProgressEventService(" not in task_source
    assert "update_or_write_data" not in task_source
    assert "record_task_progress_event(user_id, updates, operation_id)" in event_source
    assert "completed.extend(record_task_progress(" not in event_source
    assert "self.repository.record(user_id=str(user_id), operation_id=str(operation_id), occurred_at=now)" in task_effects_source
    assert "ON CONFLICT(operation_id) DO NOTHING" in task_repository_source
    assert "task_progress_event_operations" in progress_repository_source
    assert "CREATE TABLE" not in progress_repository_source
    assert "record_task_progress" not in base_source
    for source in (impart_source, work_effects_source):
        assert "operation_id=f\"task-progress:" in source
    assert "record_task_progress" not in work_source
    assert 'operation_id=f"task-progress:{operation_id}"' in closing_effects_source
    assert "def _grant_pet_travel_rewards" not in pet_source
    travel_handler = pet_source[pet_source.index("@pet_travel_claim.handle"):]
    assert "claim_outcome = pet_application.claim_travel(" in travel_handler
    assert "operation_id=operation_id," in travel_handler
    assert "safe_record_game_event(" not in travel_handler
    pet_application = (root / "features/pet/application.py").read_text(encoding="utf-8")
    pet_repository = (root / "features/pet/repository.py").read_text(encoding="utf-8")
    assert "PetTravelClaimSqlRepository(self.game_database, self.player_database" in pet_application
    tree = ast.parse(pet_repository)
    owner = next(node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == "PetTravelClaimSqlRepository")
    method = next(node for node in owner.body if isinstance(node, ast.FunctionDef) and node.name == "claim")
    claim = ast.get_source_segment(pet_repository, method)
    assert "self.outbox.append(" in claim
    assert 'event_type="game_event.projection"' in claim
    assert '"event_key": "pet_travel_claim"' in claim
    assert '"trace_id": operation_id' in claim
