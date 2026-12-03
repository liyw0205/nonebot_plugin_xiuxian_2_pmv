import sqlite3

import pytest

from nonebot_plugin_xiuxian_2.features.logs.message_repository import MessageLogsRepository
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from nonebot_plugin_xiuxian_2.infrastructure.database.message_store import (
    apply_message_log_indexes,
    apply_message_store_schema,
    apply_qq_reply_indexes,
)
from nonebot_plugin_xiuxian_2.infrastructure.database.migrations import Migration, MigrationRunner


def _insert(uow, user_id="u1", **values):
    row = dict(user_id=user_id, direction="recv", scene="group", adapter="QQ",
               username="", nickname="", content="needle", created_at="2026-12-03 10:00:00")
    row.update(values)
    cursor = uow.execute(
        f"INSERT INTO messages({','.join(row)}) VALUES({','.join('?' for _ in row)})",
        tuple(row.values()),
    )
    return cursor.lastrowid


def _database(tmp_path):
    database = tmp_path / "message.db"
    with DatabaseUnitOfWork(database) as uow:
        apply_message_store_schema(uow)
    return database


def _history(repository, **values):
    options = dict(scene="ALL", direction="ALL", keyword="", adapter="",
                   start="", end="", page=1, page_size=50)
    return repository.user_messages("u1", **(options | values))


@pytest.mark.parametrize("scene", ["group", "private", "channel_group", "channel_private"])
def test_linked_history_preserves_duplicate_and_cross_scope_reply_semantics(tmp_path, scene):
    database = _database(tmp_path)
    with DatabaseUnitOfWork(database) as uow:
        received = _insert(uow, scene=scene, message_id="shared")
        duplicate = _insert(uow, scene=scene, message_id="shared", created_at="2026-12-03 09:00:00")
        direct = _insert(uow, direction="send", scene=scene, source_message_id="shared")
        linked = _insert(uow, "bot", direction="send", scene=scene, source_message_id="shared")
        other_scope = _insert(uow, "other-bot", direction="send", scene="private" if scene != "private" else "group",
                              adapter="OneBot V11", source_message_id="shared")
        _insert(uow, "other", message_id="shared")
        _insert(uow, "bot", direction="send", source_message_id="unrelated")
        _insert(uow, "bot", source_message_id="shared")
        _insert(uow, "bot", direction="send", source_message_id="")
        _insert(uow, "bot", direction="send", source_message_id=None)
    repository = MessageLogsRepository(tmp_path / "absent.db", database)
    expected = {received, duplicate, direct, linked, other_scope}
    before = _history(repository)
    assert before["total"] == len(expected)
    assert {row["id"] for row in before["rows"]} == expected
    filtered = _history(repository, scene=scene, direction="send", adapter="QQ", keyword="needle",
                        start="2026-12-03T10:00:00", end="2026-12-03T10:00:00")
    assert {row["id"] for row in filtered["rows"]} == {direct, linked}
    with DatabaseUnitOfWork(database) as uow:
        apply_message_log_indexes(uow)
    assert _history(repository) == before
    assert _history(repository, scene=scene, direction="send", adapter="QQ", keyword="needle",
                    start="2026-12-03T10:00:00", end="2026-12-03T10:00:00") == filtered
    assert [row["id"] for row in _history(repository, page=2, page_size=2)["rows"]] == [
        row["id"] for row in before["rows"][2:4]
    ]


def test_summary_deduplicates_per_user_and_keeps_profile_and_name_priority(tmp_path):
    database = _database(tmp_path)
    with DatabaseUnitOfWork(database) as uow:
        _insert(uow, message_id="same", username="Group name", created_at="2026-12-03 10:00:03")
        _insert(uow, message_id="same", username="Older", created_at="2026-12-03 09:00:00")
        _insert(uow, direction="send", source_message_id="same")
        _insert(uow, "bot", direction="send", source_message_id="same")
        _insert(uow, "u2", message_id="same", username="U2")
        _insert(uow, scene="private", username="Private name", message_id=None,
                adapter="OneBot V11", bot_id="latest", avatar="latest-avatar", created_at="2026-12-04")
        _insert(uow, "", message_id="")
        _insert(uow, None, message_id=None)
    repository = MessageLogsRepository(tmp_path / "absent.db", database)
    bases = [{"user_id": "u1"}, {"user_id": "u2"}, {"user_id": "u1", "user_name": "Game name"}, {"user_id": "missing"}]
    before = repository.enrich_users(bases)
    assert [(row["recv_count"], row["send_count"]) for row in before] == [(3, 2), (1, 2), (3, 2), (0, 0)]
    assert before[0]["title"] == "Group name"
    assert before[0]["bot_id"] == "latest" and before[0]["avatar"] == "latest-avatar"
    assert before[2]["title"] == "Game name"
    candidates = repository.message_user_candidates("", 40)
    searched = repository.message_user_candidates("Group", 40)
    assert {row["user_id"] for row in candidates} == {"u1", "u2", "bot"}
    assert [row["user_id"] for row in searched] == ["u1"]
    with DatabaseUnitOfWork(database) as uow:
        apply_message_log_indexes(uow)
    assert repository.enrich_users(bases) == before
    assert repository.message_user_candidates("", 40) == candidates
    assert repository.message_user_candidates("Group", 40) == searched
    with DatabaseUnitOfWork(database) as uow:
        uow.execute("INSERT INTO user_nicknames(user_id,username,first_seen_at,last_seen_at) VALUES('u1','Cached','now','now')")
        _insert(uow, "bot", direction="send", source_message_id="same")
    live = repository.enrich_users(bases)
    assert live[0]["title"] == "Cached" and live[0]["send_count"] == 3


def test_log_migration_preserves_history_and_prior_checksums(tmp_path):
    database = tmp_path / "message.db"
    old = [Migration("message.001", "message_store_schema", apply_message_store_schema),
           Migration("message.002", "qq_reply_candidate_indexes", apply_qq_reply_indexes)]
    added = Migration("message.003", "message_log_user_indexes", apply_message_log_indexes)
    with DatabaseUnitOfWork(database) as uow:
        MigrationRunner(old).apply(uow)
        _insert(uow, message_id="history", reply_used_count=4)
        migrations = uow.query_all("SELECT * FROM schema_migrations ORDER BY version")
        rows = uow.query_all("SELECT * FROM messages ORDER BY id")
    with DatabaseUnitOfWork(database) as uow:
        assert MigrationRunner(old + [added]).apply(uow) == ["message.003"]
        assert MigrationRunner(old + [added]).apply(uow) == []
        assert uow.query_all("SELECT * FROM schema_migrations WHERE version!='message.003' ORDER BY version") == migrations
        assert uow.query_all("SELECT * FROM messages ORDER BY id") == rows
        indexes = {row["name"] for row in uow.query_all("PRAGMA index_list(messages)")}
        assert {"idx_messages_user_summary", "idx_messages_sent_source"} <= indexes


def test_log_migration_rolls_back_first_index_when_second_cannot_apply(tmp_path):
    database = tmp_path / "broken.db"
    with sqlite3.connect(database) as connection:
        connection.execute("CREATE TABLE messages(user_id TEXT,direction TEXT,created_at TEXT,message_id TEXT)")
    with pytest.raises(sqlite3.OperationalError):
        with DatabaseUnitOfWork(database) as uow:
            apply_message_log_indexes(uow)
    with sqlite3.connect(database) as connection:
        assert connection.execute("SELECT name FROM sqlite_master WHERE type='index'").fetchall() == []
