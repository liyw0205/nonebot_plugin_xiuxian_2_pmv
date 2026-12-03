import sqlite3
from concurrent.futures import ThreadPoolExecutor

import pytest

from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.features.title import eligibility as module
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from nonebot_plugin_xiuxian_2.infrastructure.database.uow import ReadOnlyConnectionOwner


SIGN = "\u4fee\u4ed9\u7b7e\u5230"
FLOOR = "\u901a\u5929\u5854\u6700\u9ad8\u5c42"


def seed_game(path, name="first"):
    with DatabaseUnitOfWork(path) as uow:
        uow.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY,user_name TEXT,power INTEGER,stone INTEGER)")
        uow.execute("INSERT INTO user_xiuxian VALUES('u',?,20,100)", (name,))


def seed_player(path, count=9):
    with DatabaseUnitOfWork(path) as uow:
        uow.execute(f'CREATE TABLE statistics(user_id TEXT PRIMARY KEY,"{SIGN}" TEXT)')
        uow.execute("INSERT INTO statistics VALUES('u',?)", (str(count),))
        uow.execute("CREATE TABLE tower(user_id TEXT PRIMARY KEY,max_floor INTEGER)")
        uow.execute("INSERT INTO tower VALUES('u',8)")


@pytest.fixture
def reader(tmp_path, monkeypatch):
    game, player = tmp_path / "game.db", tmp_path / "player.db"
    seed_game(game)
    seed_player(player)
    owners = [ReadOnlyConnectionOwner(), ReadOnlyConnectionOwner()]
    monkeypatch.setattr(module, "LIVE_PROJECTION_READ_OWNER", owners[0])
    monkeypatch.setattr(module, "PLAYER_PROJECTION_READ_OWNER", owners[1])
    yield game, player, module.TitleEligibilitySqlRepository(game, player), owners
    for owner in owners:
        owner.close()


def read(reader, keys=(SIGN, FLOOR)):
    return reader[2].read_snapshot(user_id="u", statistics_user_id="u", condition_keys=keys)


def track_readers(monkeypatch):
    connections = []
    enter = DatabaseUnitOfWork.__enter__

    def observed(uow):
        result = enter(uow)
        if uow.read_only:
            connections.append(uow.connection)
        return result

    monkeypatch.setattr(DatabaseUnitOfWork, "__enter__", observed)
    return connections


def assert_closed(connections):
    assert connections
    for connection in connections:
        with pytest.raises(sqlite3.ProgrammingError, match="closed"):
            connection.execute("SELECT 1")


def test_repeated_snapshots_reuse_only_idle_query_only_connections(reader, monkeypatch):
    connections = track_readers(monkeypatch)
    first = read(reader)
    second = read(reader)
    assert first == second
    assert len(connections) == 4 and connections[:2] == connections[2:]
    for connection in connections:
        assert not connection.in_transaction
        assert connection.execute("PRAGMA query_only").fetchone()[0] == 1
    for owner in reader[3]:
        owner.close()
    assert_closed(connections)


def test_next_snapshot_reads_committed_fields_and_new_statistics_columns(reader):
    first = read(reader)
    with DatabaseUnitOfWork(reader[0]) as uow:
        uow.execute("UPDATE user_xiuxian SET user_name='updated',power=99")
    with DatabaseUnitOfWork(reader[1]) as uow:
        uow.execute(f'UPDATE statistics SET "{SIGN}"=30')
        uow.execute('ALTER TABLE statistics ADD COLUMN "new-counter" TEXT')
        uow.execute('UPDATE statistics SET "new-counter"=7')
        uow.execute("UPDATE tower SET max_floor=12")
    second = read(reader, (SIGN, FLOOR, "new-counter"))
    assert first.profile["user_name"] == "first" and first.statistics == {SIGN: 9}
    assert second.profile["user_name"] == "updated" and second.profile["power"] == 99
    assert second.statistics == {SIGN: 30, "new-counter": 7} and second.tower == {"max_floor": 12}


@pytest.mark.parametrize("source", ("game", "player"))
def test_replaced_database_is_not_read_from_previous_idle_connection(reader, tmp_path, source):
    first = read(reader)
    replacement = tmp_path / "replacement.db"
    if source == "game":
        seed_game(replacement, "replacement")
    else:
        seed_player(replacement, 30)
    replacement.replace(reader[0 if source == "game" else 1])
    updated = read(reader)
    if source == "game":
        assert updated.profile["user_name"] == "replacement" and first.profile["user_name"] == "first"
    else:
        assert updated.statistics == {SIGN: 30} and first.statistics == {SIGN: 9}


@pytest.mark.parametrize("source", ("game", "player"))
def test_missing_database_after_warm_read_is_not_recreated_and_recovers(reader, source):
    read(reader)
    path = reader[0 if source == "game" else 1]
    path.unlink()
    missing = read(reader)
    assert not path.exists()
    if source == "game":
        assert missing.profile is None
        seed_game(path, "recovered")
        assert read(reader).profile["user_name"] == "recovered"
    else:
        assert missing.statistics == {} and missing.tower == {}
        seed_player(path, 30)
        assert read(reader).statistics == {SIGN: 30}


def test_explicit_scope_keeps_its_own_connection_lifetime(reader, monkeypatch):
    connections = track_readers(monkeypatch)
    with DatabaseUnitOfWork.connection_scope():
        assert read(reader) == read(reader)
        assert connections[:2] == connections[2:]
        assert all(owner._idle is None for owner in reader[3])
    assert_closed(connections)


def test_worker_thread_falls_back_to_independent_closed_connections(reader, monkeypatch):
    connections = track_readers(monkeypatch)
    with ThreadPoolExecutor(max_workers=1) as pool:
        first, second = pool.submit(read, reader).result(), pool.submit(read, reader).result()
        pool.submit(assert_closed, connections).result()
    assert first == second
    assert len(set(connections)) == 4
    assert all(owner._idle is None for owner in reader[3])


def test_precision_rejection_and_recovery_are_not_hidden_by_reader_reuse(reader):
    read(reader)
    with DatabaseUnitOfWork(reader[0]) as uow:
        uow.execute("UPDATE user_xiuxian SET stone=?", (1e20,))
        assert uow.query_one("SELECT typeof(stone) AS storage FROM user_xiuxian")["storage"] == "real"
    with pytest.raises(DomainError) as caught:
        read(reader)
    assert caught.value.details["reason"] == "stone_precision_lost_real"
    assert caught.value.details["subject"] == "actor"
    with DatabaseUnitOfWork(reader[0]) as uow:
        uow.execute("UPDATE user_xiuxian SET stone=100")
    assert read(reader).profile["stone"] == 100
