"""Indexed authoritative ledgers keep exact amounts and dissolution contracts."""
import json
from unittest.mock import patch

import pytest

from nonebot_plugin_xiuxian_2.features.buff.mentor_dissolution_repository import (
    MentorDissolutionService,
)
from nonebot_plugin_xiuxian_2.features.buff.migrations import apply_mentor_ledger_pair_indexes
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from nonebot_plugin_xiuxian_2.infrastructure.database.number_binding import bind_sqlite_param


LEDGERS = (
    ("mentor_transmission_operations", "reward_exp", "authoritative_gained"),
    ("mentor_dissolution_operations", "gained_exp", "settled_gained"),
)


def insert(uow, table, column, operation, payload, amount):
    charge = ",charge" if column == "gained_exp" else ""
    value = ",0" if charge else ""
    uow.execute(
        f"INSERT INTO {table}(operation_id,payload,{column}{charge}) VALUES(?,?,?{value})",
        (operation, payload, amount),
    )


@pytest.mark.parametrize("table,column,method", LEDGERS)
def test_index_is_live_bounded_and_preserves_every_pair_and_amount(tmp_path, table, column, method):
    database = tmp_path / "game.db"
    huge = 10**40 + 1
    payloads = [
        (json.dumps(["m", "a"]), 17),
        (json.dumps(["m", "a", "extra"]), "1e2"),
        (json.dumps(["m", "a"]), bind_sqlite_param(huge, exact=True)),
        (json.dumps(["m", "a"]), -7),
        (json.dumps(["m", "a"]), "bad"),
        (json.dumps(["m", "a"]), b"101"),
        (json.dumps(["a", "m"]), 9999),
        (json.dumps(["m", "other"]), 9999),
        (json.dumps([1, "a"]), 9999),
        (json.dumps([True, "a"]), 9999),
        (json.dumps([None, "a"]), 9999),
        (json.dumps({"0": "m", "1": "a"}), 9999),
        (json.dumps("m"), 9999),
        ("not-json", 9999),
        ("[", 9999),
        (json.dumps(["m", "a"]), 1e29),
    ]
    with DatabaseUnitOfWork(database) as uow:
        apply_mentor_ledger_pair_indexes(uow)
        for i, (payload, amount) in enumerate(payloads):
            insert(uow, table, column, f"edge-{i}", payload, amount)
        for i in range(1024):
            insert(uow, table, column, f"other-{i}", json.dumps([f"m-{i}", f"a-{i}"]), 1)
        before = uow.query_all(f"SELECT * FROM {table} ORDER BY operation_id")
        apply_mentor_ledger_pair_indexes(uow)
        assert uow.query_all(f"SELECT * FROM {table} ORDER BY operation_id") == before
        query = f"SELECT {column} FROM {table} WHERE json_valid(payload) AND json_extract(payload, '$[0]') = ? AND json_extract(payload, '$[1]') = ?"
        plan = str(uow.query_all("EXPLAIN QUERY PLAN " + query, ("m", "a")))
        assert f"{table}_pair_idx" in plan and "SEARCH" in plan and "SCAN" not in plan
        original = uow.query_all(query.replace(f"FROM {table} ", f"FROM {table} NOT INDEXED "), ("m", "a"))
        assert sorted(map(repr, uow.query_all(query, ("m", "a")))) == sorted(map(repr, original))
        expected = huge + 218 + int(1e29)
        assert getattr(MentorDissolutionService, method)(uow, "m", "a") == expected
        uow.execute(f"UPDATE {table} SET payload=? WHERE operation_id='edge-0'", (json.dumps(["m", "b"]),))
        assert getattr(MentorDissolutionService, method)(uow, "m", "a") == expected - 17
        uow.execute(f"DELETE FROM {table} WHERE operation_id='edge-1'")
        assert getattr(MentorDissolutionService, method)(uow, "m", "a") == expected - 117
        assert uow.query_one("PRAGMA integrity_check") == {"integrity_check": "ok"}


def test_startup_owns_game_only_and_rolls_back_empty_and_partial_schema(tmp_path):
    from nonebot_plugin_xiuxian_2.plugin import build_migrations, migrations_for_database

    catalog = build_migrations()
    for owner in ("game_db", "player_db", "trade_db", "impart_db", "message_db"):
        assert ("buff.019" in {item.version for item in migrations_for_database(catalog, owner)}) == (owner == "game_db")
    database = tmp_path / "game.db"
    with pytest.raises(RuntimeError, match="abort"):
        with DatabaseUnitOfWork(database) as uow:
            apply_mentor_ledger_pair_indexes(uow)
            raise RuntimeError("abort")
    with DatabaseUnitOfWork(database) as uow:
        assert uow.query_all("SELECT name FROM sqlite_master") == []
        uow.execute("CREATE TABLE mentor_transmission_operations(operation_id TEXT PRIMARY KEY,payload TEXT,reward_exp)")
        insert(uow, LEDGERS[0][0], LEDGERS[0][1], "old", "broken", "1e29")
        apply_mentor_ledger_pair_indexes(uow)
        assert uow.query_one("SELECT payload,reward_exp FROM mentor_transmission_operations") == {"payload": "broken", "reward_exp": "1e29"}
        assert len(uow.query_all("SELECT name FROM sqlite_master WHERE type='index' AND name LIKE '%_pair_idx'")) == 2


def test_unexpected_capability_probe_failure_is_not_silently_applied(tmp_path):
    database = tmp_path / "game.db"
    with pytest.raises(RuntimeError, match="database unavailable"):
        with DatabaseUnitOfWork(database) as uow:
            with patch.object(uow, "query_one", side_effect=RuntimeError("database unavailable")):
                apply_mentor_ledger_pair_indexes(uow)
    with DatabaseUnitOfWork(database) as uow:
        assert uow.query_all("SELECT name FROM sqlite_master") == []


@pytest.mark.parametrize("table,column,method", LEDGERS)
def test_missing_json1_keeps_bounded_legacy_fallback_and_unavailable_rejection(tmp_path, table, column, method):
    with DatabaseUnitOfWork(tmp_path / "game.db") as uow:
        query_one = uow.query_one

        def no_json1(sql, params=()):
            if "json_valid" in sql:
                raise RuntimeError("no such function: json_valid")
            return query_one(sql, params)

        with patch.object(uow, "query_one", no_json1):
            apply_mentor_ledger_pair_indexes(uow)
        assert uow.query_all("SELECT name FROM sqlite_master WHERE name LIKE '%_pair_idx'") == []
        insert(uow, table, column, "valid", json.dumps(["m", "a"]), 50)
        insert(uow, table, column, "bad", "broken", 999)
        query_all = uow.query_all

        def fallback(sql, params=()):
            if "json_valid" in sql:
                raise RuntimeError("no such function: json_valid")
            if "LIMIT" in sql:
                assert params == (5000,), (sql, params)
            return query_all(sql, params)

        with patch.object(uow, "query_all", fallback):
            assert getattr(MentorDissolutionService, method)(uow, "m", "a") == 50
        uow.execute(f"DROP TABLE {table}")
        assert getattr(MentorDissolutionService, method)(uow, "m", "a") is None


@pytest.mark.parametrize("contract_name", [
    "test_settlement_charges_120_percent_of_pair_receipts",
    "test_statistics_and_history_are_written",
    "test_only_this_pairs_receipts_count",
    "test_insufficient_cultivation_keeps_relation_and_assets",
    "test_replay_returns_duplicate_with_first_charge",
    "test_conflicting_payload_is_rejected",
    "test_level_drift_is_state_changed",
    "test_farming_is_not_profitable_across_a_full_cycle",
])
def test_indexed_settlement_preserves_existing_asset_and_replay_contracts(contract_name):
    from tests.test_mentor_dissolution import DissolutionSettlementTests

    case = DissolutionSettlementTests()
    case.setUp()
    try:
        with DatabaseUnitOfWork(case.game) as uow:
            apply_mentor_ledger_pair_indexes(uow)
        getattr(case, contract_name)()
    finally:
        case.doCleanups()


@pytest.mark.parametrize("action", ["leave", "expel"])
def test_indexed_receipt_failure_rolls_back_charge_relation_history_and_statistics(action):
    from tests.test_mentor_dissolution import DissolutionSettlementTests

    case = DissolutionSettlementTests()
    case.setUp()
    try:
        with DatabaseUnitOfWork(case.game) as uow:
            apply_mentor_ledger_pair_indexes(uow)
            uow.execute("CREATE TRIGGER refuse_receipt BEFORE INSERT ON mentor_dissolution_operations BEGIN SELECT RAISE(ABORT,'receipt refused'); END")
        case._transmit(1000)
        def snapshots():
            result = []
            for path in (case.game, case.player):
                with DatabaseUnitOfWork(path, read_only=True) as uow:
                    result.append(tuple(uow.connection.iterdump()))
            return result
        before = snapshots()
        with pytest.raises(Exception, match="receipt refused"):
            case.call(action=action)
        assert snapshots() == before
    finally:
        case.doCleanups()


@pytest.mark.parametrize("contract_name", [
    "test_atomic_idempotency_conflict",
    "test_snapshot_and_rollback",
    "test_reward_write_rejection_preserves_apprentice_and_rolls_back",
])
def test_indexed_transmission_writer_keeps_rewards_receipts_and_rejections(contract_name):
    from tests.test_mentor_transmission_transaction import Tests

    case = Tests()
    case.setUp()
    try:
        with DatabaseUnitOfWork(case.g) as uow:
            apply_mentor_ledger_pair_indexes(uow)
        getattr(case, contract_name)()
    finally:
        case.tearDown()
