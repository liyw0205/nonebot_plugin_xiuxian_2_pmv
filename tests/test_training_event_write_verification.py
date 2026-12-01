"""Silent trigger rejection must roll back every event settlement projection."""

import sqlite3

import pytest

from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.core.numeric import bind_sqlite_param, require_exact_integer
from nonebot_plugin_xiuxian_2.features.training.event_repository import TrainingEventSqlRepository
from nonebot_plugin_xiuxian_2.features.training.migrations import apply_training_history_index, apply_training_display_indexes
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from tests.test_training_event_repository import _databases, _request


def state(game, player):
    result = []
    for database, tables in ((game, ("user_xiuxian", "back", "training_event_operations")),
                             (player, ("training", "statistics"))):
        with sqlite3.connect(database) as connection:
            result.extend((table, connection.execute(f'SELECT * FROM "{table}"').fetchall()) for table in tables)
    return result


@pytest.mark.parametrize("database,table,event,body,reason", (
    ("player", "training", "BEFORE UPDATE", "SELECT RAISE(IGNORE);", "training_event_write_rejected"),
    ("player", "training", "AFTER UPDATE", "UPDATE training SET progress=9;", "training_event_projection_mismatch"),
    ("game", "user_xiuxian", "BEFORE UPDATE", "SELECT RAISE(IGNORE);", "training_player_write_rejected"),
    ("game", "user_xiuxian", "AFTER UPDATE", "UPDATE user_xiuxian SET stone=1;", "training_event_player_projection_mismatch"),
    ("game", "back", "BEFORE INSERT", "SELECT RAISE(IGNORE);", "training_event_inventory_write_rejected"),
    ("game", "back", "AFTER INSERT", "UPDATE back SET goods_num=9;", "training_event_inventory_write_rejected"),
    ("player", "statistics", "BEFORE INSERT", "SELECT RAISE(IGNORE);", "training_event_statistics_write_rejected"),
    ("player", "statistics", "AFTER INSERT", 'UPDATE statistics SET "历练次数"=9;', "training_event_statistics_write_rejected"),
    ("game", "training_event_operations", "BEFORE INSERT", "SELECT RAISE(IGNORE);", "training_event_receipt_write_rejected"),
    ("game", "training_event_operations", "AFTER INSERT", "UPDATE training_event_operations SET payload='[]';", "training_event_receipt_write_rejected"),
))
def test_rejected_event_rolls_back_and_original_request_recovers(tmp_path, database, table, event, body, reason):
    game, player = _databases(tmp_path)
    repository = TrainingEventSqlRepository(game, player)
    request = _request(repository)
    baseline = state(game, player)
    target = game if database == "game" else player
    with DatabaseUnitOfWork(target) as uow:
        uow.execute(f'CREATE TRIGGER reject_event {event} ON "{table}" BEGIN {body} END')
    with pytest.raises(DomainError) as failure:
        repository.apply(**request)
    assert failure.value.details["reason"] == reason
    assert failure.value.details["subject"]
    assert state(game, player) == baseline
    with DatabaseUnitOfWork(target) as uow:
        uow.execute("DROP TRIGGER reject_event")
    assert repository.apply(**request)["status"] == "applied"
    final = state(game, player)
    assert repository.apply(**request)["status"] == "duplicate"
    assert state(game, player) == final


@pytest.mark.parametrize("legacy", (False, True))
def test_history_index_accepts_bad_json_and_partial_old_schema(tmp_path, legacy):
    database = tmp_path / "history.db"
    with DatabaseUnitOfWork(database) as uow:
        if legacy:
            uow.execute("CREATE TABLE training_event_operations(operation_id TEXT PRIMARY KEY,payload TEXT)")
        apply_training_history_index(uow)
        uow.execute("INSERT INTO training_event_operations(operation_id,payload) VALUES('bad','not-json')")
        apply_training_history_index(uow)
        assert uow.query_one("SELECT payload FROM training_event_operations WHERE operation_id='bad'")["payload"] == "not-json"
        plan = uow.query_all("EXPLAIN QUERY PLAN SELECT payload FROM training_event_operations "
            "WHERE json_valid(payload) AND json_extract(payload,'$[0]')=? AND created_at>=? "
            "ORDER BY created_at DESC,rowid DESC", ("u", "2026-01-01"))
        assert any("training_event_owner_created_idx" in row["detail"] for row in plan)


@pytest.mark.parametrize("trigger", (
    "AFTER UPDATE ON back BEGIN UPDATE back SET bind_num=0; END",
    "AFTER INSERT ON training_event_operations BEGIN UPDATE back SET bind_num=0; END",
))
def test_existing_and_late_inventory_binding_rewrite_rolls_back(tmp_path, trigger):
    game, player = _databases(tmp_path)
    repository = TrainingEventSqlRepository(game, player)
    with DatabaseUnitOfWork(game) as uow:
        uow.execute("INSERT INTO back(user_id,goods_id,goods_num,bind_num) VALUES('u',7,5,2)")
        uow.execute("CREATE TRIGGER rewrite_binding " + trigger)
    before = state(game, player)
    with pytest.raises(DomainError) as failure:
        repository.apply(**_request(repository))
    assert failure.value.details == {"reason": "training_event_inventory_write_rejected", "subject": "item:7"}
    assert state(game, player) == before


def frozen_request(repository):
    request = _request(repository)
    request.pop("user_id")
    request.pop("operation_id")
    return {**request, "exp_delta": 0, "hp_delta": 0, "message": "new"}


@pytest.mark.parametrize("body", (
    "BEFORE INSERT ON training_event_resolutions BEGIN SELECT RAISE(IGNORE); END",
    "AFTER INSERT ON training_event_resolutions BEGIN UPDATE training_event_resolutions SET plan_json='{}'; END",
))
def test_frozen_plan_rejection_is_specific_and_rolls_back(tmp_path, body):
    game, player = _databases(tmp_path)
    repository = TrainingEventSqlRepository(game, player)
    with DatabaseUnitOfWork(game) as uow:
        uow.execute("CREATE TRIGGER reject_plan " + body)
    before = state(game, player)
    with pytest.raises(DomainError) as failure:
        repository.freeze_plan("op", "u", frozen_request(repository))
    assert failure.value.details["reason"] == "training_event_plan_write_rejected"
    with DatabaseUnitOfWork(game) as uow:
        assert uow.query_one("SELECT COUNT(*) AS n FROM training_event_resolutions")["n"] == 0
        uow.execute("DROP TRIGGER reject_plan")
    assert state(game, player) == before
    assert repository.run_event("op", "u", lambda: frozen_request(repository))["status"] == "applied"


@pytest.mark.parametrize("body,reason", (
    ("SELECT RAISE(IGNORE);", "training_event_plan_cleanup_rejected"),
    ("UPDATE training_event_operations SET payload='[]';", "training_event_receipt_write_rejected"),
))
def test_plan_cleanup_rejection_or_late_rewrite_rolls_back_and_resumes(tmp_path, body, reason):
    game, player = _databases(tmp_path)
    repository = TrainingEventSqlRepository(game, player)
    repository.freeze_plan("op", "u", frozen_request(repository))
    before = state(game, player)
    with DatabaseUnitOfWork(game) as uow:
        uow.execute(f"CREATE TRIGGER reject_cleanup BEFORE DELETE ON training_event_resolutions BEGIN {body} END")
    with pytest.raises(DomainError) as failure:
        repository.apply_frozen("op", "u")
    assert failure.value.details["reason"] == reason
    assert state(game, player) == before
    assert repository.get_plan("op", "u")["status"] == "frozen"
    with DatabaseUnitOfWork(game) as uow:
        uow.execute("DROP TRIGGER reject_cleanup")
    assert repository.resume_event("op", "u")["status"] == "applied"
    assert repository.get_plan("op", "u")["status"] == "missing"


def test_large_exact_event_assets_and_legacy_fractional_mp(tmp_path):
    game, player = _databases(tmp_path)
    repository = TrainingEventSqlRepository(game, player)
    amount = 10**30 + 7
    with DatabaseUnitOfWork(game) as uow:
        uow.execute("UPDATE user_xiuxian SET stone=?,exp=?,hp=?,mp=3.5", (bind_sqlite_param(amount, exact=True),) * 3)
    request = _request(repository)
    request.update(expected_user={"stone": amount, "exp": amount, "hp": amount, "mp": 3.5},
                   stone_delta=11, exp_delta=13, hp_delta=-17)
    assert repository.apply(**request)["status"] == "applied"
    with DatabaseUnitOfWork(game, read_only=True) as uow:
        actual = uow.query_one("SELECT stone,exp,hp,mp FROM user_xiuxian")
        assert tuple(require_exact_integer(actual[field], field=field, subject="actor") for field in ("stone", "exp", "hp")) == (
            amount + 11, amount + 13, amount - 17,
        )
        assert actual["mp"] == 3.5


def test_public_order_indexes_preserve_large_values_ties_and_legacy_rows(tmp_path):
    from nonebot_plugin_xiuxian_2.features.training.leaderboard_repository import TrainingLeaderboardSqlRepository

    game, player = _databases(tmp_path)
    values = (100, 100, 10**60 + 1, 10**60 + 2, "1e3", "19.99", "not-a-number", "NaN", -2, None)
    with DatabaseUnitOfWork(game) as uow:
        uow.executemany("INSERT INTO user_xiuxian(user_id,user_name) VALUES(?,?)", ((str(i), str(i)) for i in range(len(values))))
    with DatabaseUnitOfWork(player) as uow:
        # A partial legacy table can have duplicate owners; public order keeps each row.
        uow.execute("DROP TABLE training")
        uow.execute("CREATE TABLE training(user_id TEXT,points,completed)")
        uow.executemany("INSERT INTO training(user_id,points,completed) VALUES(?,?,?)",
                        ((str(i), bind_sqlite_param(value, exact=True) if isinstance(value, int) else value,
                          bind_sqlite_param(value, exact=True) if isinstance(value, int) else value) for i, value in enumerate(values)))
        uow.execute("INSERT INTO training VALUES('0',100,100)")
    repository = TrainingLeaderboardSqlRepository(game, player)
    before = {field: repository.top(field) for field in ("points", "completed")}
    with DatabaseUnitOfWork(player) as uow:
        apply_training_display_indexes(uow)
        apply_training_display_indexes(uow)
        for field in before:
            plan = uow.query_all("EXPLAIN QUERY PLAN SELECT rowid FROM training "
                                f'ORDER BY xiuxian_int_text(COALESCE("{field}",0)) COLLATE xiuxian_integer DESC,rowid ASC LIMIT 50')
            assert any(f"training_{field}_display_idx" in row["detail"] for row in plan)
            assert all("TEMP B-TREE" not in row["detail"] for row in plan)
    assert {field: repository.top(field) for field in before} == before
