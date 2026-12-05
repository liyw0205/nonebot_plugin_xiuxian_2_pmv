import json
import sqlite3
from copy import deepcopy
from dataclasses import asdict

import pytest

from nonebot_plugin_xiuxian_2.features.world_events.application import DemonEventLifecycleApplication
from nonebot_plugin_xiuxian_2.features.world_events.event_state import read_event_state
from nonebot_plugin_xiuxian_2.features.world_events.migrations import (
    apply_world_events_lifecycle,
    apply_world_events_player,
)
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from nonebot_plugin_xiuxian_2.plugin import build_migrations, migrations_for_database


STATE_FIELDS = (
    "active", "status", "event_id", "event_type", "name", "period", "manual",
    "bosses", "participants", "claimed", "started_at", "ends_at", "last_result",
)
JSON_FIELDS = {"bosses", "participants", "claimed"}


def idle_state():
    state = {
        field: {} if field in JSON_FIELDS else 0 if field in {"active", "manual"} else ""
        for field in STATE_FIELDS
    }
    state["status"] = "idle"
    return state


def active_state(event_id="event-1", manual=0):
    state = idle_state()
    state.update({
        "active": 1,
        "status": "active",
        "event_id": event_id,
        "event_type": "demon_invasion",
        "name": "魔修入侵",
        "period": "2026-07-14",
        "manual": manual,
        "bosses": {"练气境": {"wave": 1}},
        "started_at": "18:00",
        "ends_at": "22:00",
    })
    return state


def apply_schema(path, state=None):
    with DatabaseUnitOfWork(path, immediate=True) as uow:
        apply_world_events_player(uow)
        apply_world_events_lifecycle(uow)
        if state is not None:
            columns = ",".join(f'"{field}"' for field in STATE_FIELDS)
            values = [
                json.dumps(state[field], ensure_ascii=False) if field in JSON_FIELDS else state[field]
                for field in STATE_FIELDS
            ]
            uow.execute(
                f"INSERT INTO world_event_state(user_id,{columns}) VALUES(?,{','.join('?' for _ in STATE_FIELDS)})",
                ("global", *values),
            )


def test_lifecycle_application_applies_replays_and_rejects_payload_conflicts(tmp_path):
    db = tmp_path / "player.db"
    expected, target = idle_state(), active_state()
    apply_schema(db, expected)
    app = DemonEventLifecycleApplication(db)

    first = app.transition("start-day", "global", "auto_start", expected, target)
    replay = app.replay("start-day")
    same_request = app.transition("start-day", "global", "auto_start", expected, target)
    conflict = app.transition("start-day", "global", "auto_start", expected, active_state("other"))

    assert first.status == "applied" and first.state == target
    assert replay == first
    assert same_request == first
    assert conflict.status == "operation_conflict"
    with DatabaseUnitOfWork(db, read_only=True) as uow:
        row = uow.query_one("SELECT status,event_id,bosses FROM world_event_state WHERE user_id=?", ("global",))
        assert (row["status"], row["event_id"], json.loads(row["bosses"])) == (
            "active", "event-1", target["bosses"]
        )


def test_lifecycle_application_can_start_from_an_unpersisted_idle_snapshot(tmp_path):
    db = tmp_path / "player.db"
    expected, target = idle_state(), active_state()
    apply_schema(db)

    result = DemonEventLifecycleApplication(db).transition(
        "first-start", "global", "auto_start", expected, target
    )

    assert result.status == "applied" and result.state == target
    with DatabaseUnitOfWork(db, read_only=True) as uow:
        assert uow.query_one("SELECT COUNT(*) AS n FROM world_event_state")["n"] == 1


@pytest.mark.parametrize("action", ("auto_finish", "manual_finish"))
def test_finish_receipt_preserves_nested_state_without_copying_it(tmp_path, action, monkeypatch):
    from nonebot_plugin_xiuxian_2.features.world_events import lifecycle_repository

    db = tmp_path / "player.db"
    expected = active_state()
    expected["participants"] = {"actor": {"damage": 10**30, "notes": [None, True, {"wave": 1}]}}
    expected["claimed"] = {"previous": True}
    target = dict(deepcopy(expected), active=0, status="finished", last_result="finished")
    original_target = deepcopy(target)
    apply_schema(db, expected)
    app = DemonEventLifecycleApplication(db)

    def unexpected_copy(result):
        raise AssertionError("receipt serialization must not recursively copy event state")

    monkeypatch.setattr(lifecycle_repository, "asdict", unexpected_copy)
    first = app.transition(action, "global", action, expected, target)
    assert first.status == "applied" and first.state == target == original_target
    assert app.transition(action, "global", action, expected, target) == first
    assert app.replay(action) == first
    with DatabaseUnitOfWork(db, read_only=True) as uow:
        receipt = uow.query_one("SELECT result_json FROM demon_event_lifecycle_operations WHERE operation_id=?", (action,))
        assert receipt["result_json"] == json.dumps(asdict(first), ensure_ascii=False, sort_keys=True)
        assert read_event_state(uow, "global") == original_target
    first.state["participants"]["actor"]["notes"].append("caller-only")
    assert app.replay(action).state == original_target


@pytest.mark.parametrize("manual", (0, 1))
def test_auto_rollover_recovers_previous_active_period_atomically(tmp_path, manual):
    db = tmp_path / "player.db"
    expected = active_state(manual=manual)
    apply_schema(db, expected)
    target = dict(
        active_state("demon_invasion:2026-07-15"), period="2026-07-15",
        started_at="2026-07-15 18:00:00", ends_at="2026-07-15 22:00:00",
    )
    app = DemonEventLifecycleApplication(db)
    with DatabaseUnitOfWork(db) as uow:
        uow.execute(
            "CREATE TRIGGER reject_rollover BEFORE INSERT ON demon_event_lifecycle_operations "
            "BEGIN SELECT RAISE(ABORT, 'isolated rollover receipt failure'); END"
        )
    with pytest.raises(Exception, match="isolated rollover receipt failure"):
        app.transition("new-day", "global", "auto_start", expected, target)
    with DatabaseUnitOfWork(db, read_only=True) as uow:
        assert read_event_state(uow, "global") == expected
        assert uow.query_one("SELECT COUNT(*) AS n FROM demon_event_lifecycle_operations")["n"] == 0
    with DatabaseUnitOfWork(db) as uow:
        uow.execute("DROP TRIGGER reject_rollover")
    result = app.transition("new-day", "global", "auto_start", expected, target)
    assert result.status == "applied" and result.state == target
    assert app.transition("new-day", "global", "auto_start", expected, target) == result
    with DatabaseUnitOfWork(db, read_only=True) as uow:
        assert read_event_state(uow, "global") == target
        assert uow.query_one("SELECT COUNT(*) AS n FROM demon_event_lifecycle_operations")["n"] == 1
        assert uow.query_all("PRAGMA integrity_check") == [{"integrity_check": "ok"}]


@pytest.mark.parametrize(
    ("action", "period", "event_type", "manual"),
    (
        ("auto_start", "2026-07-14", "demon_invasion", 0),
        ("auto_start", "2026-07-13", "demon_invasion", 0),
        ("auto_start", "invalid", "demon_invasion", 0),
        ("auto_start", "2026-07-15", "spirit_vein", 0),
        ("auto_start", "2026-07-15", "demon_invasion", 1),
        ("manual_start", "2026-07-15", "demon_invasion", 1),
    ),
)
def test_auto_rollover_does_not_weaken_same_period_or_manual_start_guards(tmp_path, action, period, event_type, manual):
    db = tmp_path / "player.db"
    expected = active_state()
    apply_schema(db, expected)
    target = dict(active_state(f"demon_invasion:{period}", manual), period=period, event_type=event_type)
    app = DemonEventLifecycleApplication(db)
    result = app.transition("rejected-rollover", "global", action, expected, target)
    assert result.status == "invalid_transition"
    with DatabaseUnitOfWork(db, read_only=True) as uow:
        assert read_event_state(uow, "global") == expected
        assert uow.query_one("SELECT COUNT(*) AS n FROM demon_event_lifecycle_operations")["n"] == 0


def test_lifecycle_application_preserves_manual_finish_snapshot_and_rejects_stale_state(tmp_path):
    db = tmp_path / "player.db"
    expected = active_state(manual=1)
    target = dict(expected, active=0, status="finished", last_result="manual finish")
    apply_schema(db, expected)
    app = DemonEventLifecycleApplication(db)

    result = app.transition("finish-1", "global", "manual_finish", expected, target)
    stale = app.transition(
        "finish-old", "global", "auto_finish", active_state("old-event"), dict(target, event_id="old-event")
    )

    assert result.status == "applied"
    assert result.state["bosses"] == expected["bosses"]
    assert stale.status == "state_changed"


def test_lifecycle_application_rolls_back_state_when_operation_write_fails(tmp_path):
    db = tmp_path / "player.db"
    expected, target = idle_state(), active_state()
    apply_schema(db, expected)
    with DatabaseUnitOfWork(db) as uow:
        uow.execute(
            "CREATE TRIGGER reject_lifecycle BEFORE INSERT ON demon_event_lifecycle_operations "
            "BEGIN SELECT RAISE(ABORT, 'reject lifecycle'); END"
        )

    with pytest.raises(sqlite3.IntegrityError, match="reject lifecycle"):
        DemonEventLifecycleApplication(db).transition(
            "start", "global", "manual_start", expected, target
        )

    with DatabaseUnitOfWork(db, read_only=True) as uow:
        state = uow.query_one("SELECT status,event_id FROM world_event_state WHERE user_id=?", ("global",))
        assert (state["status"], state["event_id"]) == ("idle", "")
        assert uow.query_one("SELECT COUNT(*) AS n FROM demon_event_lifecycle_operations")["n"] == 0


def test_lifecycle_verification_failure_rolls_back_state_and_operation(tmp_path):
    db = tmp_path / "player.db"
    expected, target = idle_state(), active_state()
    apply_schema(db, expected)
    with DatabaseUnitOfWork(db) as uow:
        uow.execute(
            "CREATE TRIGGER tamper_lifecycle_state AFTER UPDATE ON world_event_state "
            "BEGIN UPDATE world_event_state SET status='tampered' WHERE user_id=NEW.user_id; END"
        )

    with pytest.raises(RuntimeError, match="state verification failed"):
        DemonEventLifecycleApplication(db).transition(
            "start-verify", "global", "manual_start", expected, target
        )

    with DatabaseUnitOfWork(db, read_only=True) as uow:
        row = uow.query_one("SELECT status,event_id FROM world_event_state WHERE user_id=?", ("global",))
        assert (row["status"], row["event_id"]) == ("idle", "")
        assert uow.query_one("SELECT COUNT(*) AS n FROM demon_event_lifecycle_operations")["n"] == 0


def test_lifecycle_missing_migration_is_rejected_without_request_ddl(tmp_path):
    db = tmp_path / "player.db"
    expected, target = idle_state(), active_state()
    with DatabaseUnitOfWork(db, immediate=True) as uow:
        apply_world_events_player(uow)
        columns = ",".join(f'"{field}"' for field in STATE_FIELDS)
        values = [
            json.dumps(expected[field], ensure_ascii=False) if field in JSON_FIELDS else expected[field]
            for field in STATE_FIELDS
        ]
        uow.execute(
            f"INSERT INTO world_event_state(user_id,{columns}) VALUES(?,{','.join('?' for _ in STATE_FIELDS)})",
            ("global", *values),
        )

    before = sqlite3.connect(db)
    existing_tables = {
        row[0] for row in before.execute("SELECT name FROM sqlite_master WHERE type='table'")
    }
    before.close()
    result = DemonEventLifecycleApplication(db).transition(
        "start", "global", "manual_start", expected, target
    )
    after = sqlite3.connect(db)
    current_tables = {row[0] for row in after.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    after.close()

    assert result.status == "schema_missing"
    assert current_tables == existing_tables


def test_lifecycle_migration_preserves_existing_operations_and_routes_to_player_only(tmp_path):
    db = tmp_path / "player.db"
    with DatabaseUnitOfWork(db, immediate=True) as uow:
        apply_world_events_player(uow)
        uow.execute(
            "CREATE TABLE demon_event_lifecycle_operations ("
            "operation_id TEXT PRIMARY KEY,payload TEXT NOT NULL,result_json TEXT NOT NULL,created_at TEXT NOT NULL)"
        )
        uow.execute(
            "INSERT INTO demon_event_lifecycle_operations VALUES(?,?,?,?)",
            ("old-op", "payload", '{"status":"applied","action":"auto_start","state":null}', "old-time"),
        )
        apply_world_events_lifecycle(uow)

    with DatabaseUnitOfWork(db, read_only=True) as uow:
        row = uow.query_one(
            "SELECT payload,result_json,created_at FROM demon_event_lifecycle_operations WHERE operation_id=?",
            ("old-op",),
        )
        assert row == {
            "payload": "payload",
            "result_json": '{"status":"applied","action":"auto_start","state":null}',
            "created_at": "old-time",
        }

    migrations = build_migrations()
    game_versions = {item.version for item in migrations_for_database(migrations, "game_db")}
    player_versions = {item.version for item in migrations_for_database(migrations, "player_db")}
    assert "world_events.004" not in game_versions
    assert "world_events.004" in player_versions
