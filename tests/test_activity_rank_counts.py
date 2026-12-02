"""Live point standings retain the pre-optimization SQL's exact decisions."""
from unittest.mock import patch

import pytest

from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.core.numeric import as_int_like
from nonebot_plugin_xiuxian_2.features.activity.migrations import (
    apply_activity_pass_rank_index,
    apply_activity_state_schema,
)
from nonebot_plugin_xiuxian_2.features.activity.read_model_repository import ActivityReadModelSqlRepository
from nonebot_plugin_xiuxian_2.infrastructure.cache.shared_read_cache import process_read_cache
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


ORIGINAL_COUNTS = (
    "WITH eligible AS (SELECT user_id,total_points,points FROM activity_point_balance "
    "WHERE activity_key=? AND xiuxian_int_cmp(total_points,0,1,'activity_points','actor')>0) "
    "SELECT COUNT(*) AS total,COUNT(CASE WHEN "
    "xiuxian_int_cmp(total_points,?,1,'activity_points','actor')>0 "
    "OR (xiuxian_int_cmp(total_points,?,1,'activity_points','actor')=0 "
    "AND xiuxian_int_cmp(points,?,1,'activity_points','actor')>0) "
    "OR (xiuxian_int_cmp(total_points,?,1,'activity_points','actor')=0 "
    "AND xiuxian_int_cmp(points,?,1,'activity_points','actor')=0 AND user_id<?) "
    "THEN 1 END) AS better FROM eligible"
)


def original_standing(path, uid):
    with DatabaseUnitOfWork(path, read_only=True) as db:
        mine = db.query_one("SELECT total_points,points FROM activity_point_balance WHERE activity_key='event' AND user_id=?", (uid,))
        value = max(0, as_int_like((mine or {}).get("total_points")))
        tie = max(0, as_int_like((mine or {}).get("points")))
        counts = db.query_one(ORIGINAL_COUNTS, ("event", value, value, tie, value, tie, uid))
    return (counts["better"] + 1 if value > 0 else 0), counts["total"], value


@pytest.fixture
def balances(tmp_path):
    path = tmp_path / "game.db"
    with DatabaseUnitOfWork(path) as db:
        # Nullable legacy columns and mixed affinities are intentional.
        db.execute("CREATE TABLE activity_point_balance(activity_key TEXT,user_id TEXT,total_points,points,PRIMARY KEY(activity_key,user_id))")
        db.executemany("INSERT INTO activity_point_balance VALUES('event',?,?,?)", [
            ("a", str(10**45 + 1).encode(), b"100"),
            ("b", str(10**45).encode(), b"101"),
            ("c", str(10**45).encode(), b"100"),
            ("d", str(10**45).encode(), b"100"),
            ("e", "1e20", "1e10"), ("f", 100, -1), ("g", 100, None),
            ("h", 100, 0), ("i", 0, 0), ("j", -5, -5), ("k", None, None),
        ])
        db.execute("INSERT INTO activity_point_balance VALUES('other','a','broken','broken')")
    return path


@pytest.mark.parametrize("uid", ["a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "missing"])
def test_live_counts_match_original_sql_without_writes(balances, uid):
    repository = ActivityReadModelSqlRepository(balances)
    before = balances.read_bytes()
    expected = original_standing(balances, uid)
    assert repository.board_standing("points", "event", uid) == expected
    assert repository.board_position("points", "event", uid) == (expected[0], expected[2])
    assert repository.board_standing("points", "event", "") == (0, expected[1], 0)
    assert balances.read_bytes() == before


@pytest.mark.parametrize("total,tie,rejected", [(99, "broken", False), (101, "broken", False),
    (100, "broken", True), (100, 1e29, True), ("broken", 0, True), (1e29, 0, True)])
def test_only_tied_points_are_validated_and_reason_survives(tmp_path, total, tie, rejected):
    path = tmp_path / "game.db"
    with DatabaseUnitOfWork(path) as db:
        db.execute("CREATE TABLE activity_point_balance(activity_key TEXT,user_id TEXT,total_points,points,PRIMARY KEY(activity_key,user_id))")
        db.executemany("INSERT INTO activity_point_balance VALUES('event',?,?,?)", [("me", 100, 10), ("rival", total, tie)])
    repository = ActivityReadModelSqlRepository(path)
    if rejected:
        with pytest.raises(DomainError) as old:
            original_standing(path, "me")
        for call in (repository.board_standing, repository.board_position):
            with pytest.raises(DomainError) as new:
                call("points", "event", "me")
            assert new.value.details == old.value.details
            assert new.value.details["subject"] == "actor"
    else:
        expected = original_standing(path, "me")
        assert repository.board_standing("points", "event", "me") == expected
        assert repository.board_position("points", "event", "me") == (expected[0], expected[2])


def test_pass_index_preserves_order_live_standing_and_public_snapshot(tmp_path):
    path = tmp_path / "game.db"
    repository = ActivityReadModelSqlRepository(path)
    with DatabaseUnitOfWork(path) as db:
        apply_activity_state_schema(db)
        db.executemany("INSERT INTO activity_pass_balance(activity_key,user_id,level,total_exp) VALUES('event',?,?,?)",
                       [("a", 10, 100), ("b", 10, 100), ("c", 10, 101), ("d", 9, 1000), ("e", 0, 1000)])
        db.execute("INSERT INTO activity_pass_balance(activity_key,user_id,level,total_exp) VALUES('other','z',100,10000)")
    rows = repository.board_rank("pass", "event", 20)
    assert [row["user_id"] for row in rows] == ["c", "a", "b", "d"]
    with DatabaseUnitOfWork(path) as db:
        state = db.query_all("SELECT * FROM activity_pass_balance ORDER BY activity_key,user_id")
        apply_activity_pass_rank_index(db)
        apply_activity_pass_rank_index(db)
        assert db.query_all("SELECT * FROM activity_pass_balance ORDER BY activity_key,user_id") == state
    process_read_cache.invalidate_snapshot_database(path)
    original = DatabaseUnitOfWork.query_all
    plans = []

    def observed(db, sql, params=()):
        if "b.level AS value" in sql:
            plans.extend(row["detail"] for row in db.execute("EXPLAIN QUERY PLAN " + sql, params))
        return original(db, sql, params)

    with patch.object(DatabaseUnitOfWork, "query_all", observed):
        assert repository.board_rank("pass", "event", 20) == rows
    assert any("idx_activity_pass_rank" in plan for plan in plans), plans
    assert not any("TEMP B-TREE" in plan for plan in plans), plans
    with DatabaseUnitOfWork(path) as db:
        db.execute("UPDATE activity_pass_balance SET level=20 WHERE user_id='b'")
    assert repository.board_rank("pass", "event", 20) == rows
    assert repository.board_standing("pass", "event", "b") == (1, 4, 20)
    assert repository.board_position("pass", "event", "b") == (1, 20)


def test_pass_migration_is_additive_game_only_and_transactional(tmp_path):
    from nonebot_plugin_xiuxian_2.plugin import build_migrations, migrations_for_database

    migrations = build_migrations()
    assert "activity_state.006" in {m.version for m in migrations_for_database(migrations, "game_db")}
    for owner in ("player_db", "trade_db"):
        assert "activity_state.006" not in {m.version for m in migrations_for_database(migrations, owner)}
    path = tmp_path / "abort.db"
    with DatabaseUnitOfWork(path) as db:
        apply_activity_state_schema(db)
    with pytest.raises(RuntimeError):
        with DatabaseUnitOfWork(path) as db:
            apply_activity_pass_rank_index(db)
            raise RuntimeError("abort")
    with DatabaseUnitOfWork(path) as db:
        assert not db.query_all("SELECT name FROM sqlite_master WHERE name='idx_activity_pass_rank'")
