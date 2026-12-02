"""Startup indexes keep personal receipt order, details and live updates."""
import json
from unittest.mock import patch

import pytest

from nonebot_plugin_xiuxian_2.features.activity.claim_receipt_view import render_claim_receipts
from nonebot_plugin_xiuxian_2.features.activity.read_model_repository import ActivityReadModelSqlRepository
from nonebot_plugin_xiuxian_2.features.activity_reward.migrations import (
    apply_activity_claim_all,
    apply_activity_claim_history_index,
)
from nonebot_plugin_xiuxian_2.features.arena.honor_settlement_view import render_honor_settlements
from nonebot_plugin_xiuxian_2.features.arena.migrations import (
    apply_arena_season_history_index,
    apply_arena_season_reward,
)
from nonebot_plugin_xiuxian_2.features.arena.season_reward_repository import ArenaSeasonRewardRepository
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


@pytest.fixture
def history(tmp_path):
    path = tmp_path / "game.db"
    with DatabaseUnitOfWork(path) as db:
        apply_activity_claim_all(db)
        apply_arena_season_reward(db)
        receipts = [
            ("z-first", "me", "completed", '{"ok":true,"text":"first"}', "2026-12-01", "2026-12-02"),
            ("a-last", "me", "pending", '{"ok":false,"text":"last"}', "2026-12-02", None),
            ("old", "me", "completed", "bad-json", "2026-12-01", "2026-12-01"),
            ("other", "other", "completed", "{}", "2026-12-03", "2026-12-03"),
        ]
        db.executemany("INSERT INTO activity_claim_all_operations VALUES(?,?,?,?,?,?)", receipts)
        for i, user in enumerate(("me", "me", "other")):
            date = f"2026-12-{i + 1:02}"
            payload = json.dumps([user, date, 2000, "gold", 1, 0, 0, 2**62, 3])
            db.execute("INSERT INTO arena_season_reward_operations VALUES(?,?,?,?,?,?,?,?)",
                       (str(i), payload, date, user, 2**62 + 3, 2**62 + 4, 2**62 + 5, date))
    return path


def read(path, source, user="me", limit=5):
    if source == "activity":
        values = ActivityReadModelSqlRepository(path).recent_claim_receipts(user, limit)
        return values, render_claim_receipts(values)
    values = ArenaSeasonRewardRepository(path, path).recent_settlements(user, limit)
    return values, render_honor_settlements(values)


@pytest.mark.parametrize("source", ["activity", "arena"])
@pytest.mark.parametrize("user,limit", [("me", 5), ("other", 1), ("missing", 5), ("me", 0)])
def test_indexes_preserve_full_receipts_rendering_and_read_only_contract(history, source, user, limit):
    expected = read(history, source, user, limit)
    with DatabaseUnitOfWork(history) as db:
        tables = ("activity_claim_all_operations", "activity_claim_all_steps", "arena_season_reward_operations")
        before = {table: db.query_all(f"SELECT rowid,* FROM {table} ORDER BY rowid") for table in tables}
        for migration in (apply_activity_claim_history_index, apply_arena_season_history_index):
            migration(db)
            migration(db)
        assert {table: db.query_all(f"SELECT rowid,* FROM {table} ORDER BY rowid") for table in tables} == before
    unchanged = history.read_bytes()
    assert read(history, source, user, limit) == expected
    assert history.read_bytes() == unchanged
    if user == "me" and limit:
        if source == "activity":
            assert (expected[0][0].text, expected[0][0].status) == ("last", "处理中")
        else:
            assert expected[0][0].total_honor == 2**62 + 3
            assert (expected[0][0].base_honor, expected[0][0].ranking_bonus) == (2**62, 3)


@pytest.mark.parametrize("source,index", [
    ("activity", "idx_activity_claim_user_updated"),
    ("arena", "idx_arena_season_reward_user_season"),
])
def test_identity_order_search_avoids_sort_and_receipts_remain_live(history, source, index):
    with DatabaseUnitOfWork(history) as db:
        apply_activity_claim_history_index(db)
        apply_arena_season_history_index(db)
    original = DatabaseUnitOfWork.query_all
    plans = []

    def observed(db, sql, params=()):
        if "WHERE user_id=? " in sql:
            plans.append([row["detail"] for row in db.execute("EXPLAIN QUERY PLAN " + sql, params)])
        return original(db, sql, params)

    with patch.object(DatabaseUnitOfWork, "query_all", observed):
        read(history, source)
    assert len(plans) == 1
    assert any("SEARCH" in detail and index in detail for detail in plans[0])
    assert not any("TEMP B-TREE" in detail for detail in plans[0])
    with DatabaseUnitOfWork(history) as db:
        db.execute("UPDATE activity_claim_all_operations SET updated_at='2026-12-04',result_json=? WHERE operation_id='old'",
                   ('{"ok":true,"text":"retry-completed"}',))
        db.execute("INSERT INTO arena_season_reward_operations VALUES('new','[]','2026-12-04','me',7,8,9,'2026-12-04')")
    values, _ = read(history, source)
    if source == "activity":
        assert (values[0].text, values[0].status) == ("retry-completed", "已领取")
    else:
        assert (values[0].season_key, values[0].total_honor, values[0].details_available) == ("2026-12-04", 7, False)


def test_new_history_migrations_are_game_only_and_transactional(history):
    from nonebot_plugin_xiuxian_2.plugin import build_migrations, migrations_for_database

    migrations = build_migrations()
    versions = {"activity_reward.012", "arena.013"}
    assert versions <= {m.version for m in migrations_for_database(migrations, "game_db")}
    for owner in ("player_db", "trade_db", "impart_db", "message_db"):
        assert not versions & {m.version for m in migrations_for_database(migrations, owner)}
    with pytest.raises(RuntimeError):
        with DatabaseUnitOfWork(history) as db:
            apply_activity_claim_history_index(db)
            apply_arena_season_history_index(db)
            raise RuntimeError("abort")
    with DatabaseUnitOfWork(history) as db:
        assert not db.query_all("SELECT name FROM sqlite_master WHERE name IN (?,?)",
                                ("idx_activity_claim_user_updated", "idx_arena_season_reward_user_season"))
