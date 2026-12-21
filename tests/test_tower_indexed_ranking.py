from dataclasses import asdict
from unittest.mock import patch

import pytest

from nonebot_plugin_xiuxian_2.core.numeric import as_int_like
from nonebot_plugin_xiuxian_2.features.base.indexed_ranking import TOWER_ORDER_INDEXES, TOWER_RANK_INDEXES
from nonebot_plugin_xiuxian_2.features.base.ranking_position import PersonalRank
from nonebot_plugin_xiuxian_2.features.tower.migrations import apply_tower_exact_rank_indexes
from nonebot_plugin_xiuxian_2.features.tower.state_repository import TowerStateRepository
from nonebot_plugin_xiuxian_2.infrastructure.cache.shared_read_cache import process_read_cache
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from nonebot_plugin_xiuxian_2.plugin import build_migrations, migrations_for_database


def legacy(db, field, actor):
    top = db.query_all(
        f'SELECT user_id,COALESCE("{field}",0) AS value FROM tower '
        f'ORDER BY xiuxian_int_text(COALESCE("{field}",0)) COLLATE xiuxian_integer DESC,user_id ASC LIMIT 50')
    row = db.query_one(
        f'WITH target AS (SELECT COALESCE((SELECT "{field}" FROM tower '
        "WHERE user_id=? ORDER BY rowid ASC LIMIT 1),0) AS value) "
        "SELECT target.value AS value,"
        f'COUNT(CASE WHEN xiuxian_int_cmp(COALESCE(t."{field}",0),0)>0 THEN 1 END) AS total,'
        f'COUNT(CASE WHEN target.value>0 AND xiuxian_int_cmp(COALESCE(t."{field}",0),target.value)>0 '
        "THEN 1 END) AS better FROM tower AS t CROSS JOIN target", (actor,))
    value = as_int_like(row["value"])
    rank = PersonalRank(row["better"]+1, row["total"], value) if value > 0 else PersonalRank(0, row["total"], 0)
    return [(str(row["user_id"]), as_int_like(row["value"])) for row in top], rank


@pytest.fixture
def database(tmp_path):
    process_read_cache.clear()
    path = tmp_path / "player.db"
    with DatabaseUnitOfWork(path) as db:
        db.execute("CREATE TABLE tower(user_id,current_floor,score)")
        values = [("huge", str(10**45+1).encode("ascii")), ("tie-b", 1000), ("tie-a", "1e3"),
                  ("real", 19.99), ("decimal", "19.99"), ("zero", 0), ("negative", -5),
                  ("null", None), ("bad", "bad"), ("invalid-bytes", b"\xff"), ("nan", "NaN"),
                  ("infinite", "Infinity"), ("control", "\x1c3000"), ("duplicate", 9), ("duplicate", 99),
                  (None, 1000), (b"bytes", 888)]
        db.executemany("INSERT INTO tower VALUES(?,?,?)", ((actor, value, value) for actor, value in values))
    yield path
    process_read_cache.clear()


@pytest.mark.parametrize("field", ["current_floor", "score"])
def test_indexes_match_legacy_order_and_rank_for_legacy_rows(database, field):
    actors = ("huge", "tie-a", "tie-b", "real", "decimal", "zero", "negative", "null", "bad", "nan",
              "infinite", "invalid-bytes", "control", "duplicate", "missing", "bytes")
    with DatabaseUnitOfWork(database) as db:
        expected = {actor: legacy(db, field, actor) for actor in actors}
        apply_tower_exact_rank_indexes(db)
    repo = TowerStateRepository(database)
    for actor in actors:
        top, rank = expected[actor]
        assert repo.ranking(field) == top
        assert repo.rank_of(actor, field) == rank, (actor, asdict(rank))
    assert repo.rank_of("tie-a", field) == repo.rank_of("tie-b", field)
    assert repo.rank_of("duplicate", field).value == 9


@pytest.mark.parametrize("field", ["current_floor", "score"])
def test_indexed_plans_and_live_rank_do_not_cache_player_values(database, field):
    with DatabaseUnitOfWork(database) as db:
        apply_tower_exact_rank_indexes(db)
    repo = TowerStateRepository(database)
    snapshot, before = repo.ranking_snapshot_with_rank("tie-a", field)
    with DatabaseUnitOfWork(database) as db:
        db.execute(f'UPDATE tower SET "{field}"=? WHERE user_id=?', (b"999999999999999999999999999999999999999999999999999", "tie-a"))
    cached, after = repo.ranking_snapshot_with_rank("tie-a", field)
    assert cached == snapshot and after.rank == 1 and after.value > before.value
    with DatabaseUnitOfWork(database, read_only=True) as db:
        spec = TOWER_RANK_INDEXES[field]
        plans = db.query_all(f"EXPLAIN QUERY PLAN SELECT COUNT(*) FROM tower WHERE {spec.key}>xiuxian_int_sort_key_compact(0)")
        order = TOWER_ORDER_INDEXES[field]
        top = db.query_all(f"EXPLAIN QUERY PLAN SELECT user_id FROM tower ORDER BY {order.key} DESC,user_id ASC LIMIT 50")
    assert any("SEARCH" in row["detail"] and spec.name in row["detail"] for row in plans)
    assert any(order.name in row["detail"] for row in top)
    assert not any("TEMP B-TREE" in row["detail"] for row in top)


@pytest.mark.parametrize("field", ["current_floor", "score"])
def test_missing_and_fake_indexes_use_original_live_sql(database, field):
    repo = TowerStateRepository(database)
    with DatabaseUnitOfWork(database) as db:
        expected = legacy(db, field, "real")
    assert (repo.ranking(field), repo.rank_of("real", field)) == expected
    with DatabaseUnitOfWork(database) as db:
        apply_tower_exact_rank_indexes(db)
        for spec in (TOWER_RANK_INDEXES[field], TOWER_ORDER_INDEXES[field]):
            db.execute(f'DROP INDEX "{spec.name}"')
            db.execute(f'CREATE INDEX "{spec.name}" ON tower("{field}")')
    with patch("nonebot_plugin_xiuxian_2.features.tower.state_repository.indexed_personal_rank",
               side_effect=AssertionError("fake index accepted")):
        assert (repo.ranking(field), repo.rank_of("real", field)) == expected


def test_new_migration_is_player_only_idempotent_and_retains_old_checksums(database):
    migrations = build_migrations()
    assert "tower.005" in {m.version for m in migrations_for_database(migrations, "player_db")}
    assert "tower.005" not in {m.version for m in migrations_for_database(migrations, "game_db")}
    old = {m.version: m.checksum for m in migrations if m.version.startswith("tower.") and m.version not in {"tower.005", "tower.006"}}
    assert old == {
        "tower.001": "8468a203894418c5f20d1118f92eb9796ace4b317c2df3c3e4c2a623f05920f3",
        "tower.002": "d90b2e4776b7a5a9a474ee42eaf3679c82fee50702bb447bb9721325bf7d6572",
        "tower.003": "5cdbeeeca31d4ccb581c3962a02733601c3c9c6c8e1c15c2fef778378c0724e1",
        "tower.004": "211b323ad971d3a452c1fb08e63d8ee19f4e70545f46696a7a28cbd8c7e4cd9e",
    }
    with DatabaseUnitOfWork(database) as db:
        before = db.query_all("SELECT * FROM tower ORDER BY rowid")
        apply_tower_exact_rank_indexes(db)
        apply_tower_exact_rank_indexes(db)
        assert before == db.query_all("SELECT user_id,current_floor,score FROM tower ORDER BY rowid")
    assert old == {m.version: m.checksum for m in build_migrations() if m.version in old}
