from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

import pytest

from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from nonebot_plugin_xiuxian_2.plugin import build_migrations, migrations_for_database
from nonebot_plugin_xiuxian_2.features.training.migrations import apply_training_event_player, apply_training_reset_operations
from nonebot_plugin_xiuxian_2.features.training.reset_repository import TrainingResetSqlRepository


class FixedClock:
    def now(self) -> datetime:
        return datetime(2026, 9, 27, 12, 34, 56, tzinfo=timezone.utc)


def _databases(tmp_path: Path) -> tuple[Path, Path]:
    game, player = tmp_path / "game.db", tmp_path / "player.db"
    with DatabaseUnitOfWork(game) as uow:
        uow.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY)")
        uow.executemany(
            "INSERT INTO user_xiuxian VALUES (?)", (("u1",), ("u2",), ("u3",))
        )
        apply_training_reset_operations(uow)
    with DatabaseUnitOfWork(player) as uow:
        apply_training_event_player(uow)
        uow.executemany(
            "INSERT INTO training(user_id,progress,last_time,points,completed,max_progress,last_event,weekly_purchases) "
            "VALUES(?,?,?,?,?,?,?,?)",
            (
                ("u1", 8, "2026-09-26 01:00:00", 91, 4, 12, "旧事件", '{"1":2}'),
                ("u2", 0, None, 0, 0, 0, "", '{"_last_reset":"2026-09-27"}'),
            ),
        )
    return game, player


def _repo(tmp_path: Path) -> tuple[TrainingResetSqlRepository, Path, Path]:
    game, player = _databases(tmp_path)
    return TrainingResetSqlRepository(game, player, clock=FixedClock()), game, player


def test_reset_freezes_targets_and_resumes_in_chunks(tmp_path: Path) -> None:
    repo, game, player = _repo(tmp_path)
    first = repo.reset("reset-1", "admin", chunk_size=1)
    assert (first.status, first.task_status, first.reset_date, first.total, first.completed) == (
        "applied", "running", "2026-09-27", 3, 1
    )

    with sqlite3.connect(game) as connection:
        connection.execute("INSERT INTO user_xiuxian VALUES ('u4')")
    with sqlite3.connect(player) as connection:
        connection.execute("INSERT INTO training(user_id,progress) VALUES ('u4', 9)")

    done = repo.reset("reset-1", "admin", chunk_size=10)
    assert (done.task_status, done.total, done.completed, done.changed, done.skipped) == (
        "completed", 3, 3, 1, 1
    )
    assert repo.reset("reset-1", "admin").status == "duplicate"
    assert repo.reset("reset-1", "other").status == "operation_conflict"
    with sqlite3.connect(player) as connection:
        assert connection.execute(
            "SELECT progress,last_time,points,completed,max_progress,last_event,weekly_purchases "
            "FROM training WHERE user_id='u1'"
        ).fetchone() == (0, None, 0, 0, 0, "", '{"_last_reset":"2026-09-27"}')


def test_reset_skips_deleted_frozen_users(tmp_path: Path) -> None:
    repo, game, player = _repo(tmp_path)
    repo.reset("deleted", "admin", chunk_size=1)
    with sqlite3.connect(game) as connection:
        connection.execute("DELETE FROM user_xiuxian WHERE user_id='u2'")
    with sqlite3.connect(player) as connection:
        before = connection.execute(
            "SELECT progress,weekly_purchases FROM training WHERE user_id='u2'"
        ).fetchone()
    result = repo.reset("deleted", "admin", chunk_size=10)
    assert (result.task_status, result.completed, result.skipped) == ("completed", 3, 2)
    with sqlite3.connect(player) as connection:
        assert connection.execute(
            "SELECT progress,weekly_purchases FROM training WHERE user_id='u2'"
        ).fetchone() == before


def test_failed_target_update_rolls_back_and_resumes(tmp_path: Path) -> None:
    repo, game, player = _repo(tmp_path)
    repo.reset("resume", "admin", chunk_size=1)
    with sqlite3.connect(game) as connection:
        connection.execute(
            "CREATE TRIGGER fail_reset BEFORE UPDATE OF status ON admin_training_reset_targets "
            "WHEN NEW.user_id='u2' AND NEW.status='applied' "
            "BEGIN SELECT RAISE(ABORT,'failed'); END"
        )
    with pytest.raises(sqlite3.IntegrityError, match="failed"):
        repo.reset("resume", "admin", chunk_size=1)
    with sqlite3.connect(player) as connection:
        assert connection.execute(
            "SELECT progress FROM training WHERE user_id='u2'"
        ).fetchone()[0] == 0
    with sqlite3.connect(game) as connection:
        assert connection.execute(
            "SELECT status FROM admin_training_reset_targets WHERE operation_id='resume' AND user_id='u2'"
        ).fetchone()[0] == "pending"
        connection.execute("DROP TRIGGER fail_reset")
    assert repo.reset("resume", "admin", chunk_size=10).task_status == "completed"


def test_missing_schema_does_not_create_reset_tables(tmp_path: Path) -> None:
    game, player = tmp_path / "game.db", tmp_path / "player.db"
    with DatabaseUnitOfWork(game) as uow:
        uow.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY)")
    with DatabaseUnitOfWork(player) as uow:
        uow.execute("CREATE TABLE training(user_id TEXT PRIMARY KEY)")
    result = TrainingResetSqlRepository(game, player, clock=FixedClock()).reset("missing", "admin")
    assert result.status == "schema_missing"
    with sqlite3.connect(game) as connection:
        assert connection.execute(
            "SELECT name FROM sqlite_master WHERE name='admin_training_reset_operations'"
        ).fetchone() is None


def test_reset_migration_backfills_legacy_columns_and_is_game_only(tmp_path: Path) -> None:
    game = tmp_path / "game.db"
    with DatabaseUnitOfWork(game) as uow:
        uow.execute("CREATE TABLE admin_training_reset_operations(operation_id TEXT PRIMARY KEY,payload TEXT NOT NULL)")
        uow.execute("CREATE TABLE admin_training_reset_targets(operation_id TEXT,user_id TEXT)")
        apply_training_reset_operations(uow)
        operation_columns = {
            str(row["name"])
            for row in uow.query_all("PRAGMA table_info(admin_training_reset_operations)")
        }
        target_columns = {
            str(row["name"])
            for row in uow.query_all("PRAGMA table_info(admin_training_reset_targets)")
        }
    assert {"reset_date", "total", "completed", "changed", "skipped", "status", "updated_at"}.issubset(operation_columns)
    assert {"status", "previous_state", "updated_at"}.issubset(target_columns)
    migrations = build_migrations()
    assert [m.version for m in migrations_for_database(migrations, "game_db") if m.version.startswith("training.")] == [
        "training.001", "training.003", "training.004", "training.005", "training.008"
    ]
    assert [m.version for m in migrations_for_database(migrations, "player_db") if m.version.startswith("training.")] == [
        "training.002", "training.006", "training.007", "training.009"
    ]


@pytest.mark.parametrize("trigger,reason,subject", [
    ("CREATE TRIGGER refuse BEFORE INSERT ON admin_training_reset_operations BEGIN SELECT RAISE(IGNORE); END",
     "training_reset_freeze_operation_write_rejected", "freeze"),
    ("CREATE TRIGGER refuse AFTER INSERT ON admin_training_reset_operations BEGIN "
     "UPDATE admin_training_reset_operations SET total=99 WHERE operation_id=NEW.operation_id; END",
     "training_reset_freeze_operation_write_rejected", "freeze"),
    ("CREATE TRIGGER refuse BEFORE INSERT ON admin_training_reset_targets WHEN NEW.user_id='u2' "
     "BEGIN SELECT RAISE(IGNORE); END", "training_reset_freeze_target_write_rejected", "u2"),
    ("CREATE TRIGGER refuse AFTER INSERT ON admin_training_reset_targets WHEN NEW.user_id='u2' "
     "BEGIN UPDATE admin_training_reset_targets SET status='applied' WHERE user_id='u1'; END",
     "training_reset_freeze_target_write_rejected", "u1"),
    ("CREATE TRIGGER refuse AFTER INSERT ON admin_training_reset_targets WHEN NEW.user_id='u2' "
     "BEGIN INSERT INTO admin_training_reset_targets(operation_id,user_id,updated_at) "
     "VALUES(NEW.operation_id,'unexpected',NEW.updated_at); END",
     "training_reset_freeze_target_write_rejected", "freeze"),
])
def test_freeze_rejection_rolls_back_both_databases_and_recovers(tmp_path, trigger, reason, subject):
    from nonebot_plugin_xiuxian_2.core.errors import DomainError
    repo, game, player = _repo(tmp_path)
    with sqlite3.connect(game) as db:
        db.execute(trigger)
    def contents(path):
        with sqlite3.connect(path) as db:
            return list(db.iterdump())
    before = [contents(path) for path in (game, player)]
    with pytest.raises(DomainError) as error:
        repo.reset('freeze', 'admin', chunk_size=1)
    assert error.value.details == {'reason': reason, 'subject': subject}
    assert [contents(path) for path in (game, player)] == before
    with sqlite3.connect(game) as db:
        db.execute('DROP TRIGGER refuse')
    result = repo.reset('freeze', 'admin', chunk_size=10)
    assert (result.task_status, result.total, result.completed, result.changed, result.skipped) == (
        'completed', 3, 3, 1, 1)
    assert repo.reset('freeze', 'admin').status == 'duplicate'


def test_freeze_keeps_pretrigger_roster_and_avoids_python_population_list(tmp_path, monkeypatch):
    repo, game, player = _repo(tmp_path)
    with sqlite3.connect(game) as db:
        db.execute("CREATE TRIGGER change_users AFTER INSERT ON admin_training_reset_operations "
                   "BEGIN DELETE FROM user_xiuxian WHERE user_id='u2'; "
                   "INSERT INTO user_xiuxian VALUES('later'); END")
    original = DatabaseUnitOfWork.query_all
    def bounded(db, sql, params=()):
        assert 'SELECT DISTINCT user_id FROM user_xiuxian' not in sql
        return original(db, sql, params)
    monkeypatch.setattr(DatabaseUnitOfWork, 'query_all', bounded)
    first = repo.reset('frozen', 'admin', chunk_size=1)
    assert (first.total, first.completed) == (3, 1)
    done = TrainingResetSqlRepository(game, player, clock=FixedClock()).reset('frozen', 'admin')
    assert (done.total, done.completed, done.skipped) == (3, 3, 2)
    with sqlite3.connect(game) as db:
        assert db.execute("SELECT user_id FROM admin_training_reset_targets ORDER BY user_id").fetchall() == [
            ('u1',), ('u2',), ('u3',)]


def test_freeze_empty_and_duplicate_legacy_user_rows_keep_original_identity(tmp_path):
    repo, game, _ = _repo(tmp_path)
    with sqlite3.connect(game) as db:
        db.executescript("DROP TABLE user_xiuxian; CREATE TABLE user_xiuxian(user_id TEXT); "
                         "INSERT INTO user_xiuxian VALUES('u1'),('u1'),('u2');")
    result = repo.reset('duplicates', 'admin')
    assert (result.total, result.completed, result.changed) == (2, 2, 1)
    with sqlite3.connect(game) as db:
        db.execute('DELETE FROM user_xiuxian')
    empty = repo.reset('empty', 'admin')
    assert (empty.task_status, empty.total, empty.completed) == ('completed', 0, 0)
    assert repo.reset('empty', 'admin').status == 'duplicate'
