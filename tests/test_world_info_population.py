"""World population preserves known-realm counts and display cache behavior."""
import queue
import threading
from unittest.mock import patch

import pytest

from nonebot_plugin_xiuxian_2.infrastructure.config.main import convert_rank
from nonebot_plugin_xiuxian_2.infrastructure.database import backend
from nonebot_plugin_xiuxian_2.infrastructure.database.game_storage import XiuxianDateManage


@pytest.fixture
def population_reader(tmp_path):
    path = tmp_path / "game.db"
    writer = backend.connect(path)
    writer.execute("CREATE TABLE user_xiuxian(user_id TEXT,level TEXT,stone TEXT)")
    writer.commit()
    manager = object.__new__(XiuxianDateManage)
    manager.database_path = path
    manager.conn = None
    manager._conn_lock = threading.RLock()
    manager._read_cache = {}
    manager._read_cache_lock = threading.RLock()
    manager._read_cache_ttl = 2
    manager._fast_conn_pool = queue.LifoQueue()
    manager._fast_conn_lock = threading.Lock()
    manager._fast_conn_count = 1
    manager._fast_conn_max = 1
    reader = backend.connect_readonly(path)
    manager._fast_conn_pool.put(reader)
    statements = []
    reader._raw.set_trace_callback(statements.append)
    try:
        yield manager, writer, reader, statements
    finally:
        manager.close()
        writer.close()


def test_population_matches_individual_counts_and_excludes_unknown_realms(population_reader):
    manager, writer, reader, statements = population_reader
    _, levels = convert_rank("江湖好手")
    values = [(str(i // 2), level, str(10**45 + i)) for i, level in enumerate(levels)]
    values.extend([
        ("duplicate", levels[0], "1"), ("duplicate", levels[0], "-1"),
        ("unknown", "fixture-unknown", "0"), ("empty", "", "0"), ("null", None, "0"),
        ("spaced", levels[0] + " ", "0"), ("blob", levels[0].encode(), "0"),
    ])
    writer.executemany("INSERT INTO user_xiuxian VALUES(%s,%s,%s)", values)
    writer.commit()
    expected = {level: manager.get_user_count_by_level(level) for level in levels}
    statements.clear()
    before = list(writer.execute("SELECT rowid,* FROM user_xiuxian ORDER BY rowid"))
    assert manager.get_user_counts_by_level() == expected
    assert len(statements) == 1 and "GROUP BY level" in statements[0]
    assert list(expected) == levels and sum(expected.values()) == len(levels) + 2
    assert list(writer.execute("SELECT rowid,* FROM user_xiuxian ORDER BY rowid")) == before
    assert not reader.in_transaction


def test_population_empty_table_returns_all_zero_realms(population_reader):
    manager, _, _, statements = population_reader
    _, levels = convert_rank("江湖好手")
    assert manager.get_user_counts_by_level() == dict.fromkeys(levels, 0)
    assert len(statements) == 1


def test_population_cache_expires_at_ten_seconds_and_returns_independent_values(population_reader):
    manager, writer, _, statements = population_reader
    _, levels = convert_rank("江湖好手")
    with patch("nonebot_plugin_xiuxian_2.infrastructure.database.game_storage.time.monotonic", return_value=100):
        counts = manager.get_user_counts_by_level()
    counts[levels[0]] = 999
    writer.execute("INSERT INTO user_xiuxian VALUES('new',%s,'1')", (levels[0],))
    writer.commit()
    with patch("nonebot_plugin_xiuxian_2.infrastructure.database.game_storage.time.monotonic", return_value=109.99):
        assert manager.get_user_counts_by_level()[levels[0]] == 0
    assert len(statements) == 1
    with patch("nonebot_plugin_xiuxian_2.infrastructure.database.game_storage.time.monotonic", return_value=110):
        assert manager.get_user_counts_by_level()[levels[0]] == 1
    assert len(statements) == 2
    writer.execute("UPDATE user_xiuxian SET level=%s", (levels[-1],))
    writer.commit()
    manager._clear_read_cache()
    current = manager.get_user_counts_by_level()
    assert current[levels[0]] == 0 and current[levels[-1]] == 1


def test_population_read_failure_propagates_without_caching_a_zero_result(population_reader):
    import sqlite3

    manager, writer, reader, _ = population_reader
    reader._raw.set_authorizer(lambda action, *_: sqlite3.SQLITE_DENY
                               if action == sqlite3.SQLITE_READ else sqlite3.SQLITE_OK)
    with pytest.raises(sqlite3.DatabaseError):
        manager.get_user_counts_by_level()
    assert not manager._read_cache and manager._fast_conn_pool.empty()
    _, levels = convert_rank("江湖好手")
    writer.execute("INSERT INTO user_xiuxian VALUES('new',%s,'1')", (levels[0],))
    writer.commit()
    assert manager.get_user_counts_by_level()[levels[0]] == 1
