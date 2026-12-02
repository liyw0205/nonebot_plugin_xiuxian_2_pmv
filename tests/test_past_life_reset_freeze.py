import json
import sqlite3
from unittest.mock import patch

import pytest

from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.features.past_life.reset_repository import PastLifeResetSqlRepository
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from tests.past_life_fixtures import migrate_pair


def seeded(tmp_path):
    game, player = tmp_path / "game.db", tmp_path / "player.db"
    migrate_pair(game, player)
    with DatabaseUnitOfWork(game) as db:
        db.execute("CREATE TABLE marker(value INTEGER)")
        db.execute("INSERT INTO marker VALUES(0)")
    with DatabaseUnitOfWork(player) as db:
        db.executemany(
            "INSERT INTO past_life(user_id,state,stage,revision,total_runs,best_ending,best_score,"
            "achievement_points,endings_log,history,event_snapshots) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
            [(user, 2, 4, revision, 3, "ending", 88, 9, '[{"score":88}]', '[{"stage":3}]', '[{"event":"x"}]')
             for user, revision in (("u", 5), ("v", 8))],
        )
    return PastLifeResetSqlRepository(game, player), game, player


def rows(path, sql):
    with DatabaseUnitOfWork(path, read_only=True) as db:
        return db.query_all(sql)


@pytest.mark.parametrize("target,body,subject", [
    ("operations", "SELECT RAISE(IGNORE);", "freeze"),
    ("operations", "UPDATE past_life_reset_operations SET total=99 WHERE operation_id=NEW.operation_id;", "freeze"),
    ("targets", "SELECT RAISE(IGNORE);", "u"),
    ("targets", "UPDATE past_life_reset_targets SET expected_json='{}' WHERE user_id=NEW.user_id;", "u"),
    ("targets", "UPDATE past_life_reset_targets SET final_json='{}' WHERE user_id=NEW.user_id;", "u"),
    ("targets", "UPDATE past_life_reset_targets SET status='applied' WHERE user_id=NEW.user_id;", "u"),
    ("targets", "UPDATE past_life_reset_targets SET ordinal=99 WHERE user_id=NEW.user_id;", "u"),
    ("targets", "UPDATE past_life_reset_targets SET error_text='changed',updated_at='changed' WHERE user_id=NEW.user_id;", "u"),
    ("targets", "INSERT OR IGNORE INTO past_life_reset_targets(operation_id,ordinal,user_id,expected_json,final_json,updated_at) "
     "VALUES(NEW.operation_id,999,'extra','{}','{}','');", "freeze"),
    ("targets", "UPDATE past_life_reset_operations SET applied=99 WHERE operation_id=NEW.operation_id;", "freeze"),
])
def test_freeze_refusal_rolls_back_and_same_operation_recovers(tmp_path, target, body, subject):
    repo, game, player = seeded(tmp_path)
    before = rows(player, "SELECT * FROM past_life ORDER BY user_id")
    table = "past_life_reset_" + target
    timing = "BEFORE" if body == "SELECT RAISE(IGNORE);" else "AFTER"
    with DatabaseUnitOfWork(game) as db:
        db.execute(f"CREATE TRIGGER refuse {timing} INSERT ON {table} BEGIN "
                   "UPDATE marker SET value=value+1; " + body + " END")
    kind = "operation" if target == "operations" or "SET applied=99" in body else "target"
    reason = f"past_life_reset_freeze_{kind}_write_rejected"
    with pytest.raises(DomainError) as failure:
        repo.reset_all_create("freeze")
    assert failure.value.details == {"reason": reason, "subject": subject}
    assert rows(game, "SELECT value FROM marker") == [{"value": 0}]
    assert rows(game, "SELECT * FROM past_life_reset_operations") == []
    assert rows(game, "SELECT * FROM past_life_reset_targets") == []
    assert rows(player, "SELECT * FROM past_life ORDER BY user_id") == before
    with DatabaseUnitOfWork(game) as db:
        db.execute("DROP TRIGGER refuse")
    restored = PastLifeResetSqlRepository(game, player)
    assert restored.reset_all_create("freeze").total == 2
    assert restored.reset_all_batch("freeze", batch_size=1).processed == 1
    assert restored.reset_all_batch("freeze").complete
    assert restored.reset_all_create("freeze").status == "duplicate"
    assert rows(game, "SELECT value FROM marker") == [{"value": 0}]


@pytest.mark.parametrize("clear", [False, True])
def test_streamed_snapshot_precedes_persistent_writes_and_preserves_mode(tmp_path, clear):
    repo, game, player = seeded(tmp_path)
    insert = repo._insert_operation

    def changed_source(db, columns, values):
        insert(db, columns, values)
        db.execute("UPDATE player_data.past_life SET revision=99 WHERE user_id='v'")
        db.execute("INSERT INTO player_data.past_life(user_id,state,revision) VALUES('later',2,1)")

    original_all = DatabaseUnitOfWork.query_all

    def bounded(db, sql, params=()):
        assert "FROM player_data.past_life ORDER BY user_id" not in sql
        return original_all(db, sql, params)

    with DatabaseUnitOfWork.connection_scope(), patch.object(repo, "_insert_operation", changed_source), \
            patch.object(DatabaseUnitOfWork, "query_all", bounded):
        assert repo.reset_all_create("freeze", clear).total == 2
    targets = rows(game, "SELECT user_id,expected_json,final_json FROM past_life_reset_targets ORDER BY ordinal")
    assert [row["user_id"] for row in targets] == ["u", "v"]
    assert [json.loads(row["expected_json"])["revision"] for row in targets] == [5, 8]
    for row in targets:
        expected, final = json.loads(row["expected_json"]), json.loads(row["final_json"])
        assert final["revision"] == expected["revision"] + 1
        assert final["history"] == final["event_snapshots"] == []
        assert final["best_score"] == (0 if clear else 88)
        assert final["total_runs"] == (0 if clear else 3)
        assert final["endings_log"] == ([] if clear else [{"score": 88}])
    result = repo.reset_all_batch("freeze")
    assert (result.applied, result.conflicted, result.missing) == (1, 1, 0)
    after = rows(player, "SELECT user_id,revision,state,best_score FROM past_life ORDER BY user_id")
    assert after == [dict(user_id="later", revision=1, state=2, best_score=None),
                     dict(user_id="u", revision=6, state=0, best_score=0 if clear else 88),
                     dict(user_id="v", revision=99, state=2, best_score=88)]


def test_empty_freeze_can_repeat_on_scoped_connection(tmp_path):
    repo, game, player = seeded(tmp_path)
    with DatabaseUnitOfWork(player) as db:
        db.execute("DELETE FROM past_life")
    with DatabaseUnitOfWork.connection_scope():
        for operation in ("empty1", "empty2"):
            result = repo.reset_all_create(operation)
            assert result.total == 0 and result.complete
    assert len(rows(game, "SELECT * FROM past_life_reset_operations")) == 2


def test_aborted_freeze_leaves_no_receipt_or_player_changes(tmp_path):
    repo, game, player = seeded(tmp_path)
    before = rows(player, "SELECT * FROM past_life ORDER BY user_id")
    with DatabaseUnitOfWork(game) as db:
        db.execute("CREATE TRIGGER refuse BEFORE INSERT ON past_life_reset_targets "
                   "BEGIN UPDATE marker SET value=1; SELECT RAISE(ABORT,'fixture refusal'); END")
    with pytest.raises(sqlite3.IntegrityError, match="fixture refusal"):
        repo.reset_all_create("freeze")
    assert rows(game, "SELECT value FROM marker") == [{"value": 0}]
    assert rows(game, "SELECT * FROM past_life_reset_operations") == []
    assert rows(player, "SELECT * FROM past_life ORDER BY user_id") == before
