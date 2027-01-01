from __future__ import annotations

import json
import sqlite3
from types import SimpleNamespace

import pytest

from nonebot_plugin_xiuxian_2.core.errors import ValidationError
from nonebot_plugin_xiuxian_2.features.arena.application import ArenaApplication
from nonebot_plugin_xiuxian_2.features.buff.application import BuffApplication
from nonebot_plugin_xiuxian_2.features.combat_settlement.application import CombatSettlementApplication
from nonebot_plugin_xiuxian_2.features.tower.application import TowerApplication
from nonebot_plugin_xiuxian_2.features.world_events.attack_application import DemonAttackApplication
from nonebot_plugin_xiuxian_2.features.world_events.domain import DemonAttackSettlementResult
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, OperationLedger
from nonebot_plugin_xiuxian_2.infrastructure.observability import battle_metrics as metrics


@pytest.fixture(autouse=True)
def clock(monkeypatch):
    now = [1000.0]
    monkeypatch.setattr(metrics, "monotonic", lambda: now[0])
    monkeypatch.setattr(metrics, "_metrics", metrics.BattleMetrics())
    return now


def test_only_immediate_begin_is_timed_including_reused_connection(tmp_path, clock):
    path = tmp_path / "game.db"
    with DatabaseUnitOfWork(path):
        pass
    with DatabaseUnitOfWork(path, immediate=True, read_only=True):
        pass
    assert metrics.snapshot()["stages"]["db_lock_wait"]["missing"]

    def trace(sql):
        if sql == "BEGIN IMMEDIATE":
            clock[0] += 0.125

    with DatabaseUnitOfWork.connection_scope():
        with DatabaseUnitOfWork(path, immediate=True) as first:
            connection = first.connection
            connection.set_trace_callback(trace)
            clock[0] += 2
        with DatabaseUnitOfWork(path, immediate=True) as second:
            assert second.connection is connection
            clock[0] += 3
    row = metrics.snapshot()["stages"]["db_lock_wait"]
    assert row["count"] == 2 and row["failures"] == 0
    assert (row["p50_ms"], row["p95_ms"]) == (0, 125)


def test_locked_begin_counts_once_and_preserves_sqlite_error(tmp_path):
    path = tmp_path / "game.db"
    with DatabaseUnitOfWork(path, immediate=True):
        with pytest.raises(sqlite3.OperationalError) as caught:
            with DatabaseUnitOfWork(path, immediate=True, timeout=0):
                pytest.fail("second writer unexpectedly acquired the lock")
    assert caught.value.sqlite_errorcode & 255 == sqlite3.SQLITE_BUSY
    row = metrics.snapshot()["stages"]["db_lock_wait"]
    assert row["count"] == 2 and row["errors"] == {"db_locked": 1}


def test_tower_counts_calls_once_across_transactions_and_receipt_replay(tmp_path, clock):
    path = tmp_path / "game.db"
    with DatabaseUnitOfWork(path) as uow:
        OperationLedger().ensure_schema(uow)

    def settle(*args, **kwargs):
        clock[0] += 0.25
        return {"status": "applied", "score": 1, "floor": 1}

    repo = SimpleNamespace(settle=settle, settlement_result=lambda operation_id: None)
    tower = TowerApplication(path, tmp_path / "player.db", repository=repo)
    request = dict(operation_id="private-op", user_id="private-player", floor=1,
                   expected_tower={"current_floor": 0, "max_floor": 0, "score": 0},
                   score=1, stone=0, exp=0, items=[], max_goods_num=10)
    assert tower.settle(**request).status == "applied"
    assert tower.settle(**request).status == "replayed"
    assert tower.settlement_result(operation_id="private-op") is None
    report = metrics.snapshot()
    row = report["stages"]["settle"]
    assert row["count"] == 2 and row["failures"] == 0
    assert (row["p50_ms"], row["p95_ms"]) == (0, 250)
    assert report["stages"]["db_lock_wait"]["count"] == 3
    assert "private" not in json.dumps(report)


def test_map_rejection_and_invalid_duels_preserve_reasons_and_exceptions(tmp_path):
    paths = tmp_path / "game.db", tmp_path / "player.db"
    combat = CombatSettlementApplication(*paths)
    result = combat.settle(operation_id="op", user_id="actor", expected_daily={},
                           snapshot='{"status":"planned"}', daily_limit=1, stone=0,
                           items=[], max_goods_num=10)
    assert result.data["reason"] == "combat_status_invalid"
    with pytest.raises(ValidationError):
        combat.settle_dao_battle(operation_id="op", challenger_id="a", target_id="a",
                                 expected_position={}, challenger_won=True)
    with pytest.raises(ValidationError):
        BuffApplication(*paths).pvp_settle(operation_id="op", user_id="a")
    stages = metrics.snapshot()["stages"]
    assert stages["settle"]["count"] == 3
    assert stages["settle"]["errors"] == {"rejected": 3}
    assert stages["db_lock_wait"]["missing"]


def test_arena_failed_receipt_is_distinct_from_rejection(tmp_path):
    path = tmp_path / "game.db"
    with DatabaseUnitOfWork(path) as uow:
        OperationLedger().ensure_schema(uow)
    repo = SimpleNamespace(settle=lambda *args: {
        "status": "state_changed", "reason": "arena_settlement_receipt_write_rejected",
    })
    arena = ArenaApplication(path, tmp_path / "player.db", repository=repo)
    result = arena.settle(
        operation_id="op", challenger_id="a", opponent_id=None, outcome="no_match",
        challenge_cap=1, stamina_cost=0, challenged_at="2027-01-01 12:00:00",
        expected_challenger_arena={}, expected_opponent_arena=None,
        expected_challenger_player={}, expected_opponent_player=None,
        final_challenger_hp=1, final_challenger_mp=0, final_opponent_hp=None,
        final_opponent_mp=None, win_points=1, lose_points=0, no_match_points=0,
    )
    assert result.status == "failed"
    row = metrics.snapshot()["stages"]["settle"]
    assert row["count"] == 1 and row["errors"] == {"error": 1}


def test_demon_attack_classifies_raw_results_and_propagates_exception(tmp_path):
    duplicate = DemonAttackSettlementResult("duplicate")
    rejection = DemonAttackSettlementResult("state_changed", reason="private-reason")
    failure = TimeoutError("private-detail")
    results = iter((duplicate, rejection))

    def settle(**kwargs):
        result = next(results, None)
        if result is None:
            raise failure
        return result

    app = DemonAttackApplication(tmp_path / "player.db", repository=SimpleNamespace(settle=settle))
    request = dict(operation_id="private-op", user_id="private-player", event_key="private-key",
                   user_name="private-name", realm="realm", total_damage=1, expected_event={},
                   expected_boss={}, expected_participants={}, attack_limit=1, real_hp_multiplier=1,
                   max_damage_ratio=1, max_pursuit_ratio=1)
    assert app.settle(**request) is duplicate
    assert app.settle(**request) is rejection
    with pytest.raises(TimeoutError) as caught:
        app.settle(**request)
    assert caught.value is failure
    report = metrics.snapshot()
    row = report["stages"]["settle"]
    assert row["count"] == 3 and row["errors"] == {"rejected": 1, "timeout": 1}
    assert "private" not in json.dumps(report)
