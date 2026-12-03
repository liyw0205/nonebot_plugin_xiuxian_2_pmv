from datetime import datetime
import sqlite3
from unittest.mock import patch

import pytest

from nonebot_plugin_xiuxian_2.features.logs.message_reply_repository import MessageReplyRepository
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from nonebot_plugin_xiuxian_2.infrastructure.database.message_store import (
    apply_message_store_schema,
    apply_qq_reply_indexes,
)
from nonebot_plugin_xiuxian_2.infrastructure.database.migrations import Migration, MigrationRunner


NOW = datetime(2026, 12, 3, 12)
SCENES = ("group", "private", "channel_group", "channel_private")


def _create(database):
    with DatabaseUnitOfWork(database) as uow:
        apply_message_store_schema(uow)


def _insert(database, *, scene="group", target="hot", **values):
    row = dict(adapter="QQ", direction="recv", scene=scene, message_id="same",
               reference_id="reference", group_id=target, user_id=target,
               reply_used_count=0, created_at="2026-12-03 11:58:00", content="unchanged")
    row.update(values)
    with DatabaseUnitOfWork(database) as uow:
        uow.execute(
            f"INSERT INTO messages({','.join(row)}) VALUES({','.join('?' for _ in row)})",
            tuple(row.values()),
        )


def _results(repository, scene):
    return (
        repository.get_latest_reply_candidates_for_qq(scene, "hot", limit=100),
        repository.get_specific_reply_candidate_for_qq(scene=scene, target_id="hot", message_id="same"),
        repository.get_specific_reference_candidate_for_qq(scene=scene, target_id="hot", reference_id="reference"),
    )


@pytest.mark.parametrize("scene", SCENES)
def test_partial_indexes_preserve_complete_results_and_live_eligibility(tmp_path, scene):
    database = tmp_path / "message.db"
    _create(database)
    for count in (None, -1, 0, 4, 5, "6", "bad", b"0"):
        _insert(database, scene=scene, reply_used_count=count)
    for values in (
        {"adapter": "OneBot V11"}, {"direction": "send"}, {"target": "other"},
        {"scene": "other"}, {"message_id": None}, {"message_id": ""},
        {"created_at": "2026-12-03 10:59:59"}, {"created_at": "2026-12-03 11:56:00"},
    ):
        _insert(database, **({"scene": scene} | values))
    repository = MessageReplyRepository(database, now=lambda: NOW)
    before = _results(repository, scene)
    with DatabaseUnitOfWork(database, read_only=True) as uow:
        rows = uow.query_all("SELECT * FROM messages ORDER BY id")
    with DatabaseUnitOfWork(database) as uow:
        apply_qq_reply_indexes(uow)
        apply_qq_reply_indexes(uow)
    assert _results(repository, scene) == before
    with DatabaseUnitOfWork(database, read_only=True) as uow:
        assert uow.query_all("SELECT * FROM messages ORDER BY id") == rows

    # Index membership must follow writes immediately, including NULL counts.
    with DatabaseUnitOfWork(database) as uow:
        uow.execute("UPDATE messages SET reply_used_count=5")
    assert _results(repository, scene)[:2] == ([], None)
    assert _results(repository, scene)[2] == before[2] | {"reply_used_count": 5}
    with DatabaseUnitOfWork(database) as uow:
        uow.execute("UPDATE messages SET reply_used_count=NULL WHERE id=?", (before[1]["id"],))
    assert repository.get_specific_reply_candidate_for_qq(
        scene=scene, target_id="hot", message_id="same"
    )["id"] == before[1]["id"]


@pytest.mark.parametrize("scene", SCENES)
def test_candidate_searches_use_ordered_eligible_indexes(tmp_path, scene):
    database = tmp_path / "message.db"
    _create(database)
    _insert(database, scene=scene)
    with DatabaseUnitOfWork(database) as uow:
        apply_qq_reply_indexes(uow)
    plans = []
    original_execute = DatabaseUnitOfWork.execute

    def observe(uow, sql, params=()):
        if sql.startswith("SELECT * FROM messages"):
            plans.append([dict(row)["detail"] for row in original_execute(uow, "EXPLAIN QUERY PLAN " + sql, params)])
        return original_execute(uow, sql, params)

    repository = MessageReplyRepository(database, now=lambda: NOW)
    with patch.object(DatabaseUnitOfWork, "execute", observe):
        assert repository.get_latest_reply_candidates_for_qq(scene, "hot")
        assert repository.get_specific_reply_candidate_for_qq(scene=scene, target_id="hot", message_id="same")
    scope = "group" if scene in ("group", "channel_group") else "private"
    for plan, suffix in zip(plans, ("time", "id")):
        assert any(f"idx_messages_qq_{scope}_reply_{suffix}" in step and "SEARCH" in step for step in plan)
        assert not any("TEMP B-TREE" in step for step in plan)


def test_message_upgrade_preserves_history_rows_and_original_checksum(tmp_path):
    database = tmp_path / "message.db"
    old = Migration("message.001", "message_store_schema", apply_message_store_schema)
    added = Migration("message.002", "qq_reply_candidate_indexes", apply_qq_reply_indexes)
    with DatabaseUnitOfWork(database) as uow:
        assert MigrationRunner([old]).apply(uow) == ["message.001"]
        recorded = uow.query_one("SELECT * FROM schema_migrations WHERE version='message.001'")
    _insert(database)
    with DatabaseUnitOfWork(database) as uow:
        assert MigrationRunner([old, added]).apply(uow) == ["message.002"]
        assert MigrationRunner([old, added]).apply(uow) == []
        assert uow.query_one("SELECT * FROM schema_migrations WHERE version='message.001'") == recorded
        assert uow.query_one("SELECT COUNT(*) AS n FROM messages")["n"] == 1


def test_index_upgrade_rolls_back_partial_ddl_on_incompatible_schema(tmp_path):
    database = tmp_path / "message.db"
    with sqlite3.connect(database) as connection:
        connection.execute("CREATE TABLE messages(id INTEGER PRIMARY KEY,adapter TEXT,direction TEXT,scene TEXT,group_id TEXT,message_id TEXT,created_at TEXT,reply_used_count NUMERIC)")
    with pytest.raises(sqlite3.OperationalError):
        with DatabaseUnitOfWork(database) as uow:
            apply_qq_reply_indexes(uow)
    with sqlite3.connect(database) as connection:
        assert connection.execute("SELECT name FROM sqlite_master WHERE type='index'").fetchall() == []


@pytest.mark.parametrize("scene", SCENES)
def test_latest_invalid_timestamp_still_rejects_specific_without_falling_back(tmp_path, scene):
    database = tmp_path / "message.db"
    _create(database)
    _insert(database, scene=scene)
    _insert(database, scene=scene, created_at="invalid timestamp")
    with DatabaseUnitOfWork(database) as uow:
        apply_qq_reply_indexes(uow)
    repository = MessageReplyRepository(database, now=lambda: NOW)
    assert repository.get_specific_reply_candidate_for_qq(scene=scene, target_id="hot", message_id="same") is None


@pytest.mark.parametrize("scene", SCENES)
def test_send_application_uses_real_indexed_candidates_and_quote_scope(tmp_path, scene):
    from tests.test_messages_send_application import _application, _send, TransportFake

    database = tmp_path / "message.db"
    _create(database)
    _insert(database, scene=scene, message_id="older", reference_id="old-ref")
    _insert(database, scene=scene, message_id="newer", reference_id="new-ref")
    _insert(database, scene=scene, message_id="used-up", reply_used_count=5, created_at="2026-12-03 11:59:00")
    _insert(database, scene=scene, target="other", message_id="foreign", reference_id="foreign-ref")
    with DatabaseUnitOfWork(database) as uow:
        apply_qq_reply_indexes(uow)
    repository = MessageReplyRepository(database, now=lambda: NOW)
    transport = TransportFake([RuntimeError("first candidate rejected")])
    application, _, _, _ = _application(repository=repository, transport=transport)
    request = dict(adapter="QQ", scene=scene, target_id="hot", content="reply")
    result = _send(application, request | {"quote_reference_id": "old-ref"}).to_dict()
    assert result["success"] is True
    assert result["source_message_id"] == "older"
    assert result["quote_reference_id"] == "old-ref"
    assert [item.source_message_id for _, item in transport.requests] == ["newer", "older"]

    result = _send(application, request | {"active_send": True, "reply_message_id": "newer"}).to_dict()
    assert result["success"] is True and result["source_message_id"] == "newer"
    sent = len(transport.requests)
    assert _send(application, request | {"quote_reference_id": "foreign-ref"}).to_dict()["success"] is False
    with DatabaseUnitOfWork(database) as uow:
        uow.execute("UPDATE messages SET reply_used_count=5 WHERE message_id='newer'")
    assert _send(application, request | {"reply_message_id": "newer"}).to_dict()["success"] is False
    assert len(transport.requests) == sent
