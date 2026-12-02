"""Exact legacy JSON numeric ordering and bounded public past-life ranking."""
from contextlib import contextmanager
import json
import math
import random
import sqlite3
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from nonebot_plugin_xiuxian_2.core.numeric import register_numeric_functions, sqlite_positive_json_number_key
from nonebot_plugin_xiuxian_2.features.past_life.migrations import apply_past_life_rank_index
from nonebot_plugin_xiuxian_2.features.past_life.past_life_limit import PastLifeLimit
from nonebot_plugin_xiuxian_2.infrastructure.cache.shared_read_cache import process_read_cache
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


def decoded(value):
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except (json.JSONDecodeError, TypeError):
            pass
    return value


def test_json_number_key_matches_python_mixed_numeric_comparisons():
    rng = random.Random(36001)
    values = [True, False, None, "true", "false", '"100"', "[]", "{}", b"999", "bad", "NaN", "-Infinity",
              0, -1, "Infinity", float("inf"), "1e999", 10**45, str(10**45 + 1), "1e45", "1.0000000000000002",
              1, 1.0, "1", "1.0", "0.5", "5e-324", 5e-324, 2**53, 2**53 + 1, float(2**53),
              2**1024, str(2**1024 - 1)]
    values += [rng.randrange(1, 10**rng.randrange(1, 80)) for _ in range(150)]
    values += [math.ldexp(rng.random() + .5, rng.randrange(-1070, 1023)) for _ in range(150)]
    expected = [value for value in values if isinstance(decoded(value), (int, float)) and decoded(value) > 0]
    expected.sort(key=decoded)
    actual = [value for value in values if sqlite_positive_json_number_key(value) is not None]
    actual.sort(key=sqlite_positive_json_number_key)
    assert actual == expected
    for left, right in zip(actual, actual[1:]):
        assert (sqlite_positive_json_number_key(left) == sqlite_positive_json_number_key(right)) == (decoded(left) == decoded(right))


@contextmanager
def reader(player, game):
    process_read_cache.clear()
    try:
        with patch("nonebot_plugin_xiuxian_2.features.past_life.past_life_limit.get_paths",
                   return_value=SimpleNamespace(player_db=player, game_db=game)):
            yield PastLifeLimit()
    finally:
        process_read_cache.clear()


@pytest.fixture
def pair(tmp_path):
    player, game = tmp_path / "player.db", tmp_path / "game.db"
    values = ["Infinity", str(10**45 + 1), str(10**45), "1e45", 2**53 + 1, 2**53, 1.5, 1, "true", "1.0",
              "bad", "false", "NaN", '"100"', None, "-1", b"12345", ".2", "0.25"]
    with sqlite3.connect(player) as db:
        db.execute("CREATE TABLE past_life(user_id TEXT,best_score,best_ending TEXT)")
        for index, value in enumerate(values):
            db.execute("INSERT INTO past_life VALUES(?,?,?)", (f"u{index}", value, json.dumps(f"ending-{index}")))
        db.execute("INSERT INTO past_life VALUES('duplicate',2,'first-ending')")
        db.execute("INSERT INTO past_life VALUES('duplicate',2,'last-ending')")
    with sqlite3.connect(game) as db:
        db.execute("CREATE TABLE user_xiuxian(user_id TEXT,user_name TEXT)")
        db.executemany("INSERT INTO user_xiuxian VALUES(?,?)", ((f"u{index}", f"name-{index}") for index in range(1, len(values))))
        db.execute("INSERT INTO user_xiuxian VALUES('duplicate','first-name')")
        db.execute("INSERT INTO user_xiuxian VALUES('duplicate','last-name')")
    return player, game


def original_rank(player, game, limit):
    with sqlite3.connect(player) as db:
        source = [(str(user), decoded(value)) for user, value in db.execute("SELECT user_id,best_score FROM past_life")]
        endings = {}
        for user, value in db.execute("SELECT user_id,best_ending FROM past_life ORDER BY rowid ASC"):
            endings.setdefault(str(user), decoded(value))
    with sqlite3.connect(game) as db:
        names = {}
        for user, name in db.execute("SELECT user_id,user_name FROM user_xiuxian ORDER BY rowid ASC"):
            names.setdefault(str(user), name)
    source = [row for row in source if isinstance(row[1], (int, float)) and row[1] > 0]
    source.sort(key=lambda row: row[1], reverse=True)
    ordered = source[:limit]
    return {"has_scores": bool(ordered), "rows": [(index, names[user], value, endings[user])
            for index, (user, value) in enumerate(ordered, 1) if user in names]}


@pytest.mark.parametrize("limit", [1, 2, 5, 30])
@pytest.mark.parametrize("indexed", [False, True])
def test_public_rank_matches_the_original_full_sort_with_every_legacy_type(pair, limit, indexed):
    player, game = pair
    expected = original_rank(player, game, limit)
    if indexed:
        with DatabaseUnitOfWork(player) as db:
            before = tuple(tuple(row) for row in db.execute("SELECT rowid,* FROM past_life"))
            apply_past_life_rank_index(db)
            apply_past_life_rank_index(db)
            assert tuple(tuple(row) for row in db.execute("SELECT rowid,* FROM past_life")) == before
    with reader(player, game) as app:
        assert app.public_rank_snapshot(limit) == expected


def test_index_bounds_rows_preserves_hot_cache_and_explicit_refresh(pair):
    player, game = pair
    with DatabaseUnitOfWork(player) as db:
        apply_past_life_rank_index(db)
    queries = []
    original = DatabaseUnitOfWork.query_all

    def observed(db, sql, params=()):
        rows = original(db, sql, params)
        if "xiuxian_positive_json_number_key" in sql:
            plan = [row["detail"] for row in db.execute("EXPLAIN QUERY PLAN " + sql, params)]
            assert any("past_life_positive_score_order_idx" in step for step in plan), plan
            assert not any("TEMP B-TREE" in step for step in plan), plan
            assert len(rows) <= 5
            queries.append(sql)
        return rows

    with reader(player, game) as app, patch.object(DatabaseUnitOfWork, "query_all", observed):
        first = app.public_rank_snapshot(5)
        assert len(queries) == 1
        with DatabaseUnitOfWork(player) as db:
            db.execute("UPDATE past_life SET best_score=? WHERE user_id='u1'", ('1e999',))
        assert app.public_rank_snapshot(5) == first and len(queries) == 1
        process_read_cache.invalidate_snapshot_database(player)
        assert app.public_rank_snapshot(5) == original_rank(player, game, 5)
        assert len(queries) == 2


@pytest.mark.parametrize("ddl", ["CREATE TABLE past_life(user_id TEXT PRIMARY KEY,best_score) WITHOUT ROWID",
                                 "CREATE TABLE past_life(user_id TEXT,best_score,rowid INTEGER)"])
def test_unusual_legacy_table_keeps_original_scan_order(tmp_path, ddl):
    player, game = tmp_path / "p.db", tmp_path / "g.db"
    with sqlite3.connect(player) as db:
        db.execute(ddl)
        for actor in ("z", "a", "b"):
            db.execute("INSERT INTO past_life(user_id,best_score) VALUES(?,10)", (actor,))
        order = [row[0] for row in db.execute("SELECT user_id FROM past_life")]
    with sqlite3.connect(game) as db:
        db.execute("CREATE TABLE user_xiuxian(user_id TEXT,user_name TEXT)")
        db.executemany("INSERT INTO user_xiuxian VALUES(?,?)", ((user, user) for user in order))
    with reader(player, game) as app:
        assert [row[1] for row in app.public_rank_snapshot()["rows"]] == order


def test_past_life_score_index_is_player_only_and_schema_rollback_is_atomic(tmp_path):
    from nonebot_plugin_xiuxian_2.plugin import build_migrations, migrations_for_database

    migrations = build_migrations()
    assert "past_life.004" in {item.version for item in migrations_for_database(migrations, "player_db")}
    assert "past_life.004" not in {item.version for item in migrations_for_database(migrations, "game_db")}
    path = tmp_path / "p.db"
    with pytest.raises(RuntimeError):
        with DatabaseUnitOfWork(path) as db:
            apply_past_life_rank_index(db)
            raise RuntimeError("abort")
    with DatabaseUnitOfWork(path) as db:
        assert not db.query_all("SELECT name FROM sqlite_master WHERE type IN ('table','index')")


def test_registered_number_key_can_index_an_existing_sqlite_connection():
    with sqlite3.connect(":memory:") as db:
        register_numeric_functions(db)
        assert db.execute("SELECT xiuxian_positive_json_number_key(?)", (str(10**45),)).fetchone()[0] == sqlite_positive_json_number_key(10**45)
