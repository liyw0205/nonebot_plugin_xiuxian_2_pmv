from __future__ import annotations

import json
import sqlite3

import nonebot
import pytest

from nonebot_plugin_xiuxian_2.adapters.web.app import create_app
from nonebot_plugin_xiuxian_2.bootstrap import build_runtime_context
from nonebot_plugin_xiuxian_2.features.world_events.migrations import (
    apply_world_events_claim,
    apply_world_events_claim_statistics,
    apply_world_events_player,
)
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, OperationLedger


def _web_client(context):
    try:
        nonebot.get_driver()
    except ValueError:
        nonebot.init()
    return create_app(context=context).test_client()


def test_real_web_route_uses_feature_owned_claim_repository(tmp_path):
    context = build_runtime_context(data_dir=tmp_path)
    game = context.database.path("game_db")
    player = context.database.path("player_db")
    with DatabaseUnitOfWork(game, immediate=True) as uow:
        uow.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY,stone INTEGER,exp INTEGER)")
        uow.execute("INSERT INTO user_xiuxian VALUES('u',10,20)")
        uow.execute(
            "CREATE TABLE back(user_id TEXT,goods_id INTEGER,goods_name TEXT,goods_type TEXT,"
            "goods_num INTEGER,create_time TEXT,update_time TEXT,bind_num INTEGER,"
            "UNIQUE(user_id,goods_id))"
        )
        apply_world_events_claim(uow)
        OperationLedger().ensure_schema(uow)
    with DatabaseUnitOfWork(player, immediate=True) as uow:
        apply_world_events_player(uow)
        apply_world_events_claim_statistics(uow)
        uow.execute(
            "INSERT INTO world_event_state(user_id,event_id,claimed) VALUES(?,?,?)",
            ("global", "event-1", "{}"),
        )

    client = _web_client(context)
    csrf = client.get("/api/v1/csrf").get_json()["data"]["token"]
    response = client.post(
        "/api/v1/world-events/demon/claim",
        headers={"Idempotency-Key": "web-claim-1", "X-CSRF-Token": csrf},
        json={
            "event_key": "global",
            "event_id": "event-1",
            "user_id": "u",
            "expected_claimed": {},
            "stone": 3,
            "exp": 5,
            "items": [],
            "max_goods_num": 20,
        },
    )

    assert response.status_code == 200
    assert response.get_json()["data"]["data"]["status"] == "applied"
    with sqlite3.connect(game) as conn:
        assert conn.execute("SELECT stone,exp FROM user_xiuxian WHERE user_id='u'").fetchone() == (13, 25)
        assert conn.execute("SELECT COUNT(*) FROM demon_claim_operations").fetchone()[0] == 1
    with sqlite3.connect(player) as conn:
        assert json.loads(conn.execute("SELECT claimed FROM world_event_state WHERE user_id='global'").fetchone()[0]) == {"u": True}
        assert conn.execute('SELECT "魔修入侵领奖" FROM statistics WHERE user_id=\'u\'').fetchone() == (1,)


@pytest.mark.parametrize(
    "database,trigger,reason,subject",
    [
        (
            "player",
            "BEFORE UPDATE ON world_event_state BEGIN SELECT RAISE(IGNORE); END",
            "demon_claim_claimed_write_rejected",
            "event",
        ),
        (
            "game",
            "BEFORE INSERT ON back BEGIN SELECT RAISE(IGNORE); END",
            "demon_claim_inventory_write_rejected",
            "item:7",
        ),
    ],
)
def test_real_web_route_replays_write_rejection_without_partial_claim(
    tmp_path, database, trigger, reason, subject
):
    context = build_runtime_context(data_dir=tmp_path)
    game = context.database.path("game_db")
    player = context.database.path("player_db")
    with DatabaseUnitOfWork(game, immediate=True) as uow:
        uow.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY,stone INTEGER,exp INTEGER)")
        uow.execute("INSERT INTO user_xiuxian VALUES('u',10,20)")
        uow.execute(
            "CREATE TABLE back(user_id TEXT,goods_id INTEGER,goods_name TEXT,goods_type TEXT,"
            "goods_num INTEGER,create_time TEXT,update_time TEXT,bind_num INTEGER,"
            "UNIQUE(user_id,goods_id))"
        )
        apply_world_events_claim(uow)
        OperationLedger().ensure_schema(uow)
    with DatabaseUnitOfWork(player) as uow:
        apply_world_events_player(uow)
        apply_world_events_claim_statistics(uow)
        uow.execute(
            "INSERT INTO world_event_state(user_id,event_id,claimed) VALUES(?,?,?)",
            ("global", "event-1", "{}"),
        )

    target = player if database == "player" else game
    with DatabaseUnitOfWork(target) as uow:
        uow.execute("CREATE TRIGGER refuse_claim " + trigger)

    client = _web_client(context)
    csrf = client.get("/api/v1/csrf").get_json()["data"]["token"]
    payload = {
        "event_key": "global",
        "event_id": "event-1",
        "user_id": "u",
        "expected_claimed": {},
        "stone": 3,
        "exp": 5,
        "items": [dict(id=7, name="灵签", type="特殊物品", amount=2)],
        "max_goods_num": 20,
    }

    def request(operation_id):
        return client.post(
            "/api/v1/world-events/demon/claim",
            headers={"Idempotency-Key": operation_id, "X-CSRF-Token": csrf},
            json=payload,
        )

    first = request("web-claim-refused")
    assert first.status_code == 409
    result = first.get_json()["data"]
    assert result["code"] == reason
    assert (result["data"]["status"], result["data"]["reason"], result["data"]["subject"]) == (
        "write_rejected",
        reason,
        subject,
    )
    replay = request("web-claim-refused")
    replay_result = replay.get_json()["data"]
    assert replay.status_code == 409 and replay_result["replayed"]
    assert {key: value for key, value in replay_result.items() if key != "replayed"} == {
        key: value for key, value in result.items() if key != "replayed"
    }
    with sqlite3.connect(game) as conn:
        assert conn.execute("SELECT stone,exp FROM user_xiuxian WHERE user_id='u'").fetchone() == (10, 20)
        assert conn.execute("SELECT COUNT(*) FROM demon_claim_operations").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM back").fetchone()[0] == 0
    with sqlite3.connect(player) as conn:
        assert json.loads(conn.execute("SELECT claimed FROM world_event_state WHERE user_id='global'").fetchone()[0]) == {}
        assert conn.execute('SELECT "魔修入侵领奖" FROM statistics WHERE user_id=\'u\'').fetchone() is None

    with DatabaseUnitOfWork(target) as uow:
        uow.execute("DROP TRIGGER refuse_claim")
    success = request("web-claim-retry")
    assert success.status_code == 200
    assert success.get_json()["data"]["data"]["status"] == "applied"
    with sqlite3.connect(game) as conn:
        assert conn.execute("SELECT stone,exp FROM user_xiuxian WHERE user_id='u'").fetchone() == (13, 25)
        assert conn.execute("SELECT goods_num,bind_num FROM back WHERE user_id='u' AND goods_id=7").fetchone() == (2, 2)
