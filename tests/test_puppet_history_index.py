"""Personal harvest summaries preserve live results and receipt history."""
import json
from datetime import datetime, timezone
from unittest.mock import patch

import pytest

from nonebot_plugin_xiuxian_2.features.puppet.field_view import PuppetFieldApplication
from nonebot_plugin_xiuxian_2.features.puppet.migrations import (
    apply_puppet_harvest_history_index,
    apply_puppet_operations,
)
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


@pytest.fixture
def history(tmp_path):
    path = tmp_path / "game.db"
    with DatabaseUnitOfWork(path) as db:
        apply_puppet_operations(db)
        rows = [("z-first", "me", "{}", '[{"name":"first","quantity":2}]', 2**62, "2026-12-02 00:00:00"),
                ("a-last", "me", "{}", '[{"name":"latest","quantity":3}]', 2**62, "2026-12-02 00:00:00"),
                ("cutoff", "me", "{}", "[]", 5, "2026-11-26 00:00:00"),
                ("old", "me", "{}", "[]", 1000, "2026-11-25 23:59:59"),
                ("future", "future", "{}", "[]", 17, "2026-12-04 00:00:00"),
                ("bad", "dirty", "{}", "malformed-json", 19, "2026-12-02 00:00:00")]
        rows += [(f"other-{i}", "other", "{}", "[]", 100, "2026-12-02 00:00:00") for i in range(200)]
        db.executemany("INSERT INTO puppet_harvest_operations VALUES(?,?,?,?,?,?)", rows)
    return path


def recent(path, user):
    app = PuppetFieldApplication(path, path)
    with DatabaseUnitOfWork(path, read_only=True) as db:
        return app._recent(db, user, datetime(2026, 12, 3, tzinfo=timezone.utc))


@pytest.mark.parametrize("user", ["me", "other", "future", "dirty", "missing"])
def test_index_matches_unindexed_results_and_keeps_all_receipts(history, user):
    expected = recent(history, user)
    with DatabaseUnitOfWork(history) as db:
        rows = db.query_all("SELECT rowid,* FROM puppet_harvest_operations ORDER BY rowid")
        apply_puppet_harvest_history_index(db)
        apply_puppet_harvest_history_index(db)
        assert db.query_all("SELECT rowid,* FROM puppet_harvest_operations ORDER BY rowid") == rows
    original_bytes = history.read_bytes()
    assert recent(history, user) == expected
    assert history.read_bytes() == original_bytes
    if user == "me":
        assert (expected.count, expected.stone_cost, expected.rewards) == (3, 2**63 + 5, (("latest", 3),))


def test_both_queries_use_identity_time_index_and_latest_stays_live(history):
    with DatabaseUnitOfWork(history) as db:
        apply_puppet_harvest_history_index(db)
    original = DatabaseUnitOfWork.query_one
    plans = []

    def observed(db, sql, params=()):
        if "FROM puppet_harvest_operations " in sql:
            plans.append([row["detail"] for row in db.execute("EXPLAIN QUERY PLAN " + sql, params)])
        return original(db, sql, params)

    with patch.object(DatabaseUnitOfWork, "query_one", observed):
        assert recent(history, "me").rewards == (("latest", 3),)
    assert len(plans) == 2
    assert all(any("SEARCH" in detail and "idx_puppet_harvest_user_created" in detail for detail in plan) for plan in plans)
    assert not any("TEMP B-TREE" in detail for plan in plans for detail in plan)
    with DatabaseUnitOfWork(history) as db:
        db.execute("INSERT INTO puppet_harvest_operations VALUES('new','me','{}',?,7,'2026-12-02 00:00:00')",
                   (json.dumps([dict(name="live", quantity=4)]),))
    result = recent(history, "me")
    assert (result.count, result.stone_cost, result.rewards) == (4, 2**63 + 12, (("live", 4),))


def test_history_index_migration_is_game_only_and_rolls_back(history):
    from nonebot_plugin_xiuxian_2.plugin import build_migrations, migrations_for_database

    migrations = build_migrations()
    assert "puppet.004" in {m.version for m in migrations_for_database(migrations, "game_db")}
    for owner in ("player_db", "trade_db", "impart_db", "message_db"):
        assert "puppet.004" not in {m.version for m in migrations_for_database(migrations, owner)}
    with pytest.raises(RuntimeError):
        with DatabaseUnitOfWork(history) as db:
            apply_puppet_harvest_history_index(db)
            raise RuntimeError("abort")
    with DatabaseUnitOfWork(history) as db:
        assert not db.query_all("SELECT name FROM sqlite_master WHERE name='idx_puppet_harvest_user_created'")
