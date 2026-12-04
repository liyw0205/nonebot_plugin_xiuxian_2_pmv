"""A material job reuses handles, not transactions or cross-job state."""
import ast
import asyncio
from pathlib import Path
import sqlite3
from unittest.mock import patch

import pytest

from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from nonebot_plugin_xiuxian_2.infrastructure.database import uow as database_module
from tests.test_sect_material_recovery import sect, snapshot, state


def seed_more_sects(database):
    with DatabaseUnitOfWork(database) as uow:
        uow.execute("INSERT INTO sects VALUES(2,'second',100,20,1,0)")
        uow.execute("INSERT INTO sects VALUES(3,'third',80,30,1,0)")


def capture_connections():
    connections = []
    events = []
    original = sqlite3.connect

    class Connection(sqlite3.Connection):
        def execute(self, sql, *args, **kwargs):
            if sql in {"BEGIN", "BEGIN IMMEDIATE"}:
                events.append((id(self), sql))
            return super().execute(sql, *args, **kwargs)

        def commit(self):
            value = super().commit()
            events.append((id(self), "commit"))
            assert not self.in_transaction
            return value

        def rollback(self):
            value = super().rollback()
            events.append((id(self), "rollback"))
            assert not self.in_transaction
            return value

    def connect(*args, **kwargs):
        connection = original(*args, **kwargs, factory=Connection)
        connections.append(connection)
        return connection

    return connect, connections, events


def assert_closed(connections):
    for connection in connections:
        with pytest.raises(sqlite3.ProgrammingError, match="closed"):
            connection.execute("SELECT 1")


def test_one_reader_writer_per_job_and_separate_commits(state):
    seed_more_sects(state.database)
    connect, connections, events = capture_connections()
    with patch.object(database_module.sqlite3, "connect", connect):
        asyncio.run(sect.materialsupdate_())
    assert len(connections) == 2
    writers = {identity for identity, event in events if event == "BEGIN IMMEDIATE"}
    assert len(writers) == 1
    writer, = writers
    assert [event for identity, event in events if identity == writer] == ["BEGIN IMMEDIATE", "commit"] * 3
    assert_closed(connections)
    before = snapshot(state)
    with patch.object(database_module.sqlite3, "connect", connect):
        asyncio.run(sect.materialsupdate_())
    assert len(connections) == 4
    assert_closed(connections)
    assert snapshot(state) == before


def test_mid_job_rejection_closes_handles_and_preserves_prior_commit(state):
    seed_more_sects(state.database)
    with DatabaseUnitOfWork(state.database) as uow:
        uow.execute("CREATE TRIGGER refuse_second BEFORE UPDATE ON sects WHEN NEW.sect_id=2 "
                    "BEGIN UPDATE user_xiuxian SET power=0; SELECT RAISE(IGNORE); END")
    connect, connections, events = capture_connections()
    with patch.object(database_module.sqlite3, "connect", connect), pytest.raises(
        RuntimeError, match="sect_material_state_write_rejected subject=2"
    ):
        asyncio.run(sect.materialsupdate_())
    assert len(connections) == 2
    assert_closed(connections)
    assert sum(event == "rollback" for _, event in events) == 1
    failed = snapshot(state)
    assert [int(row["sect_materials"]) for row in failed[0]] == [290, 20, 30]
    assert failed[1][0]["power"] == 300
    assert len(failed[2]) == 1
    with DatabaseUnitOfWork(state.database) as uow:
        uow.execute("DROP TRIGGER refuse_second")
    asyncio.run(sect.materialsupdate_())
    recovered = snapshot(state)
    assert [int(row["sect_materials"]) for row in recovered[0]] == [290, 220, 190]
    assert len(recovered[2]) == 3


def test_cancellation_between_targets_closes_scope_without_undoing_prior_commit(state):
    seed_more_sects(state.database)
    original = state.app.grant_scheduled_materials

    def grant(*args, **kwargs):
        if kwargs["sect_id"] == 2:
            raise asyncio.CancelledError()
        return original(*args, **kwargs)

    connect, connections, _ = capture_connections()
    with patch.object(state.app, "grant_scheduled_materials", side_effect=grant), \
            patch.object(database_module.sqlite3, "connect", connect), pytest.raises(asyncio.CancelledError):
        asyncio.run(sect.materialsupdate_())
    assert len(connections) == 2
    assert_closed(connections)
    after = snapshot(state)
    assert [int(row["sect_materials"]) for row in after[0]] == [290, 20, 30]
    assert len(after[2]) == 1


def test_connection_scope_contains_no_await():
    path = Path(sect.__file__)
    function = next(node for node in ast.parse(path.read_text()).body
                    if isinstance(node, ast.AsyncFunctionDef) and node.name == "materialsupdate_")
    scope, = [node for node in ast.walk(function) if isinstance(node, ast.With)]
    assert not any(isinstance(node, ast.Await) for node in ast.walk(scope))
