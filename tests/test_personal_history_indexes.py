from datetime import datetime
import json

import pytest

from nonebot_plugin_xiuxian_2.features.arena import migrations as arena
from nonebot_plugin_xiuxian_2.features.arena.match_history import ArenaMatchHistoryApplication
from nonebot_plugin_xiuxian_2.features.dungeon import migrations as dungeon
from nonebot_plugin_xiuxian_2.features.dungeon.explore_history import DungeonExploreHistoryApplication
from nonebot_plugin_xiuxian_2.features.sect import migrations as sect
from nonebot_plugin_xiuxian_2.features.sect.task_history import SectTaskHistoryApplication
from nonebot_plugin_xiuxian_2.features.tianti_training import migrations as tianti
from nonebot_plugin_xiuxian_2.features.tianti_training.bath_history import TiantiBathHistoryApplication
from nonebot_plugin_xiuxian_2.features.tianti_training.progress_history import TiantiProgressHistoryApplication
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


BASE_MIGRATIONS = (dungeon.apply_dungeon_explore, sect.apply_sect_task_settlement_operations,
                   arena.apply_arena_settlement, tianti.apply_tianti_breakthrough_operations,
                   tianti.apply_tianti_qiaoxue_operations, tianti.apply_tianti_training_operations,
                   tianti.apply_tianti_medicine_bath_operations)
INDEX_MIGRATIONS = (dungeon.apply_dungeon_history_index, sect.apply_sect_task_history_index,
                    arena.apply_arena_match_history_index, tianti.apply_tianti_player_history_indexes,
                    tianti.apply_tianti_game_history_indexes)


class Clock:
    def now(self):
        return datetime(2026, 12, 3)


@pytest.fixture
def database(tmp_path):
    path = tmp_path / "receipts.db"
    with DatabaseUnitOfWork(path) as db:
        for migrate in BASE_MIGRATIONS:
            migrate(db)
        tables = db.query_all("SELECT name FROM sqlite_master WHERE type='table'")
        for table in tables:
            name = table["name"]
            columns = db.query_all(f'PRAGMA table_info("{name}")')
            for index, stamp in enumerate(("2026-12-02 12:00:00", "2026-12-02 12:00:00",
                                           "2026-11-26 00:00:00", "2026-11-25 23:59:59",
                                           "2026-12-02T12:00:00+00:00", "bad-time", "now")):
                for actor in ("actor", "other"):
                    values = {column["name"]: 1 if "INT" in column["type"] else "fixture" for column in columns}
                    identity = json.dumps({"action": "explore", "user_id": actor}, ensure_ascii=True, sort_keys=True)
                    overrides = dict(operation_id=f"{actor}-{index}", user_id=actor, challenger_id=actor,
                                     request_identity=identity, phase="completed", result_status="applied",
                                     created_at=stamp, updated_at=stamp, dungeon_status="completed",
                                     payload=json.dumps({"outcome": "win", "opponent_id": "rival"}),
                                     qiaoxue_json=json.dumps({"name": f"aperture-{index}"}), request_json="{}",
                                     result_json=json.dumps({"status": "applied", "message": f"run-{index}",
                                                             "battle_messages": ["battle"], "score_delta": 3,
                                                             "consumed": [{"name": f"herb-{index}", "amount": 2}]}))
                    values.update({key: value for key, value in overrides.items() if key in values})
                    db.execute(f'INSERT INTO "{name}"({",".join(values)}) VALUES({",".join("?" for _ in values)})', tuple(values.values()))
    return path


def reader(kind, database):
    classes = {"dungeon": DungeonExploreHistoryApplication, "arena": ArenaMatchHistoryApplication,
               "sect": SectTaskHistoryApplication, "bath": TiantiBathHistoryApplication}
    if kind == "progress":
        return TiantiProgressHistoryApplication(database, database, clock=Clock())
    return classes[kind](database, clock=Clock())


@pytest.mark.parametrize("kind", ["dungeon", "arena", "sect", "bath", "progress"])
def test_history_indexes_preserve_full_results_and_receipts(database, kind):
    app = reader(kind, database)
    expected = {actor: app.summary(actor) for actor in ("actor", "other", "missing")}
    assert expected["actor"]["ok"] and not expected["missing"]["ok"]
    with DatabaseUnitOfWork(database) as db:
        before = tuple(db.connection.iterdump())
        for migrate in INDEX_MIGRATIONS:
            migrate(db)
            migrate(db)
        after = tuple(line for line in db.connection.iterdump() if not line.startswith("CREATE INDEX "))
        assert before == after
    for actor, result in expected.items():
        assert app.summary(actor) == result


def test_new_history_migrations_use_the_actual_receipt_database():
    from nonebot_plugin_xiuxian_2.plugin import build_migrations, migrations_for_database

    migrations = build_migrations()
    game = {migration.version for migration in migrations_for_database(migrations, "game_db")}
    player = {migration.version for migration in migrations_for_database(migrations, "player_db")}
    expected_game = {"arena.012", "dungeon.011", "sect.022", "tianti_training.010"}
    assert expected_game <= game and not expected_game & player
    assert "tianti_training.009" in player and "tianti_training.009" not in game


def test_history_index_migrations_create_no_receipts_in_the_other_database(tmp_path):
    from nonebot_plugin_xiuxian_2.plugin import build_migrations, migrations_for_database

    expected = {
        "game_db": {"dungeon_explore_operations", "sect_task_settlement_operations",
                    "arena_challenge_settlement_operations", "tianti_stone_training_operations",
                    "tianti_medicine_bath_operations"},
        "player_db": {"tianti_breakthrough_operations", "tianti_qiaoxue_operations"},
    }
    versions = {"arena.012", "dungeon.011", "sect.022", "tianti_training.009", "tianti_training.010"}
    for owner, tables in expected.items():
        with DatabaseUnitOfWork(tmp_path / owner) as db:
            for migration in migrations_for_database(build_migrations(), owner):
                if migration.version in versions:
                    migration.apply(db)
            actual = {row["name"] for row in db.query_all("SELECT name FROM sqlite_master WHERE type='table'")}
            assert actual == tables
            indexes = db.query_all("SELECT tbl_name FROM sqlite_master WHERE type='index' AND sql IS NOT NULL")
            assert {row["tbl_name"] for row in indexes} == tables


def test_real_history_reads_seek_only_the_actor_range(database):
    with DatabaseUnitOfWork(database) as db:
        for migrate in INDEX_MIGRATIONS:
            migrate(db)
    original = DatabaseUnitOfWork.query_all
    plans = []

    def observed(db, sql, params=()):
        if "FROM " in sql and "operations " in sql:
            plans.append([row["detail"] for row in db.execute("EXPLAIN QUERY PLAN " + sql, params)])
        return original(db, sql, params)

    from unittest.mock import patch
    with patch.object(DatabaseUnitOfWork, "query_all", observed):
        for kind in ("dungeon", "arena", "sect", "bath", "progress"):
            assert reader(kind, database).summary("actor")["ok"]
    assert len(plans) == 7
    for plan in plans:
        assert any("SEARCH" in step and "USING INDEX" in step for step in plan), plan
        if not any("dungeon_explore" in step for step in plan):
            assert not any("TEMP B-TREE" in step for step in plan), plan
