"""JSON history indexes preserve legacy parsing and bounded fallback results."""
from datetime import datetime
import json
from unittest.mock import patch

import pytest

from nonebot_plugin_xiuxian_2.features.dongfu.harvest_history import (
    DongfuHarvestHistoryApplication, format_dongfu_harvest_history,
)
from nonebot_plugin_xiuxian_2.features.dongfu.migrations import apply_dongfu_history_index, apply_dongfu_operations
from nonebot_plugin_xiuxian_2.features.tower.history import TowerHistoryApplication, format_tower_history
from nonebot_plugin_xiuxian_2.features.tower.migrations import apply_tower_history_indexes, apply_tower_settlement
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


class Clock:
    def now(self):
        return datetime(2026, 12, 3)


def add(db, actor, suffix, stamp="2026-12-02 12:00:00"):
    db.execute("INSERT INTO tower_settlement_operations VALUES(?,?,?,?)",
               (suffix, json.dumps([actor, 7, 2]),
                json.dumps({"score": 10**45, "stone": 20, "exp": 30, "rewards": []}), stamp))
    db.execute("INSERT INTO dongfu_harvest_operations VALUES(?,?,?,?)",
               (suffix, json.dumps([actor, [], [1], [[1, "herb", "herb", 10**45]], []]), "[]", stamp))


@pytest.fixture
def database(tmp_path):
    path = tmp_path / "game.db"
    with DatabaseUnitOfWork(path) as db:
        apply_tower_settlement(db)
        apply_dongfu_operations(db)
        add(db, "900001", "own-first")
        add(db, "900001", "own-second")
        add(db, 900001, "numeric-owner")
        add(db, "other", "other")
        add(db, "900001", "boundary", "2026-11-26 00:00:00")
        add(db, "900001", "expired", "2026-11-25 23:59:59")
        add(db, "900001", "iso", "2026-12-02T12:00:00+00:00")
    return path


def results(path):
    tower = TowerHistoryApplication(path, clock=Clock()).summary("900001")
    dongfu = DongfuHarvestHistoryApplication(path, clock=Clock()).summary("900001")
    return tower, format_tower_history(tower), dongfu, format_dongfu_harvest_history(dongfu)


@pytest.mark.parametrize("corrupt_stamp", [None, "2026-12-02 12:00:00", "2020-01-01 00:00:00"])
def test_indexed_histories_preserve_full_results_and_corrupt_json_fallback(database, corrupt_stamp):
    if corrupt_stamp:
        with DatabaseUnitOfWork(database) as db:
            db.execute("INSERT INTO tower_settlement_operations VALUES('corrupt','not-json','{}',?)", (corrupt_stamp,))
            db.execute("INSERT INTO dongfu_harvest_operations VALUES('corrupt','not-json','[]',?)", (corrupt_stamp,))
    before = results(database)
    assert before[0]["total"] == (5 if corrupt_stamp else 4)
    assert before[2]["total"] == 4
    assert before[0]["total_score"] == before[0]["total"] * 10**45
    with DatabaseUnitOfWork(database) as db:
        receipts = tuple(db.connection.iterdump())
        for migrate in (apply_tower_history_indexes, apply_dongfu_history_index):
            migrate(db)
            migrate(db)
        assert tuple(line for line in db.connection.iterdump() if not line.startswith("CREATE INDEX ")) == receipts
    assert results(database) == before


def test_corrupt_tower_history_keeps_the_original_2000_row_fallback_limit(database):
    with DatabaseUnitOfWork(database) as db:
        for index in range(2001):
            add(db, "other", f"latest-{index}", "2026-12-02 23:00:00")
        db.execute("INSERT INTO tower_settlement_operations VALUES('corrupt','bad','{}','2020-01-01')")
    before = results(database)
    assert before[0]["total"] == 1 and before[2]["ok"]
    assert before[0]["recent"][0]["created_at"] == "2026-12-02T12:00:00"
    with DatabaseUnitOfWork(database) as db:
        apply_tower_history_indexes(db)
        apply_dongfu_history_index(db)
    assert results(database) == before


def test_valid_json_uses_owner_seek_and_invalid_json_uses_its_partial_index(database):
    with DatabaseUnitOfWork(database) as db:
        apply_tower_history_indexes(db)
        apply_dongfu_history_index(db)
    plans = []
    original_all, original_one = DatabaseUnitOfWork.query_all, DatabaseUnitOfWork.query_one

    def observe(original):
        def query(db, sql, params=()):
            if "FROM tower_settlement_operations" in sql or "FROM dongfu_harvest_operations" in sql:
                plans.append([row["detail"] for row in db.execute("EXPLAIN QUERY PLAN " + sql, params)])
            return original(db, sql, params)
        return query

    with patch.object(DatabaseUnitOfWork, "query_all", observe(original_all)), \
            patch.object(DatabaseUnitOfWork, "query_one", observe(original_one)):
        assert results(database)[0]["ok"]
    assert len(plans) == 3
    assert "tower_history_invalid_payload_idx" in " ".join(plans[0])
    for plan in plans[1:]:
        assert any("SEARCH" in step and "USING INDEX" in step for step in plan), plan
        assert not any("TEMP B-TREE" in step for step in plan), plan


@pytest.mark.parametrize("replacement", ["missing", "wrong_predicate"])
@pytest.mark.parametrize("index", ["tower_history_owner_created_idx", "tower_history_invalid_payload_idx"])
def test_missing_or_incompatible_tower_indexes_fall_back_to_the_original_query(database, replacement, index):
    expected = results(database)
    with DatabaseUnitOfWork(database) as db:
        apply_tower_history_indexes(db)
        db.execute(f"DROP INDEX {index}")
        if replacement == "wrong_predicate":
            db.execute(f"CREATE INDEX {index} ON tower_settlement_operations(operation_id) WHERE operation_id='never'")
    assert results(database) == expected


def test_json_query_failure_keeps_the_python_parser_fallback(database):
    app = TowerHistoryApplication(database, clock=Clock())
    with DatabaseUnitOfWork(database) as db:
        apply_tower_history_indexes(db)

        def unavailable(*args):
            raise ValueError("JSON1 unavailable")

        db.connection.create_function("json_extract", 2, unavailable, deterministic=True)
        rows = app._rows(db, "900001", "2026-11-26 00:00:00")
        assert len(rows) == 5
        assert all(str(json.loads(row["payload"])[0]) == "900001" for row in rows)


def test_json_history_migrations_are_game_only():
    from nonebot_plugin_xiuxian_2.plugin import build_migrations, migrations_for_database

    versions = {"tower.006", "dongfu.006"}
    migrations = build_migrations()
    assert versions <= {item.version for item in migrations_for_database(migrations, "game_db")}
    assert not versions & {item.version for item in migrations_for_database(migrations, "player_db")}
