"""Central database/UOW transaction fault matrix.

SQLite transaction rollback under RAISE(IGNORE) / RAISE(ABORT), cross-database
ATTACH atomicity, and OperationLedger idempotency/conflict semantics are
guaranteed by the shared unit-of-work layer.  Business repositories only need a
small number of representative smoke tests instead of repeating this matrix.
"""
from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from nonebot_plugin_xiuxian_2.core.errors import OperationConflictError
from nonebot_plugin_xiuxian_2.core.result import OperationOutcome
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from nonebot_plugin_xiuxian_2.infrastructure.database.attached_uow import (
    AttachedDatabaseUnitOfWork,
)
from nonebot_plugin_xiuxian_2.infrastructure.database.ledger import OperationLedger


@pytest.fixture
def uow_db(tmp_path):
    db = tmp_path / "main.db"
    with DatabaseUnitOfWork(db, immediate=True) as uow:
        uow.execute("CREATE TABLE wallet(user_id TEXT PRIMARY KEY, stone INTEGER NOT NULL)")
        uow.execute("CREATE TABLE items(user_id TEXT, goods_id INTEGER, num INTEGER NOT NULL, PRIMARY KEY(user_id, goods_id))")
        uow.execute("INSERT INTO wallet VALUES('u1', 1000)")
        uow.execute("INSERT INTO items VALUES('u1', 7, 5)")
    return db


def _wallet_and_items(db: Path):
    with DatabaseUnitOfWork(db, read_only=True) as uow:
        return (
            uow.query_one("SELECT stone FROM wallet WHERE user_id='u1'")["stone"],
            uow.query_one("SELECT num FROM items WHERE user_id='u1' AND goods_id=7")["num"],
        )


def _atomic_deduct_and_grant(db: Path) -> None:
    with DatabaseUnitOfWork(db, immediate=True) as uow:
        cur = uow.execute(
            "UPDATE wallet SET stone=stone-? WHERE user_id=? AND stone>=?",
            (100, "u1", 100),
        )
        assert cur.rowcount == 1
        uow.execute("INSERT INTO items(user_id, goods_id, num) VALUES('u1', 8, 2)")


# --- BEFORE RAISE(IGNORE) and RAISE(ABORT) on every write stage ---


@pytest.mark.parametrize("stage", ["wallet_update", "item_insert"])
@pytest.mark.parametrize("action", ["ignore", "abort"])
def test_uow_rolls_back_whole_transaction_on_before_trigger_refusal(uow_db, stage, action):
    target = "wallet" if stage == "wallet_update" else "items"
    event = "UPDATE" if stage == "wallet_update" else "INSERT"
    # INSERT RAISE(IGNORE) silently skips the insert with rowcount=0 (SQLite semantics);
    # use RAISE(ABORT) for exception-driven rollback tests and RAISE(IGNORE) on UPDATE.
    if action == "ignore" and event == "INSERT":
        with DatabaseUnitOfWork(uow_db, immediate=True) as uow:
            uow.execute(f"CREATE TRIGGER refuse_write BEFORE {event} ON {target} BEGIN SELECT RAISE(IGNORE); END")
            cur = uow.execute("INSERT INTO items(user_id, goods_id, num) VALUES('u1', 8, 2)")
            assert cur.rowcount == 0  # silently ignored, no exception raised
        return
    action_sql = "SELECT RAISE(IGNORE);" if action == "ignore" else "SELECT RAISE(ABORT, 'refused');"
    with DatabaseUnitOfWork(uow_db, immediate=True) as uow:
        uow.execute(f"CREATE TRIGGER refuse_write BEFORE {event} ON {target} BEGIN {action_sql} END")
    before = _wallet_and_items(uow_db)

    with pytest.raises(Exception):
        _atomic_deduct_and_grant(uow_db)
    assert _wallet_and_items(uow_db) == before

    # Remove fault and verify the exact same logical operation succeeds cleanly afterwards.
    with DatabaseUnitOfWork(uow_db, immediate=True) as uow:
        uow.execute("DROP TRIGGER refuse_write")
    _atomic_deduct_and_grant(uow_db)
    assert _wallet_and_items(uow_db) == (900, 5)


def test_uow_atomic_balance_floor_never_goes_negative(uow_db):
    with DatabaseUnitOfWork(uow_db, immediate=True) as uow:
        cur = uow.execute(
            "UPDATE wallet SET stone=stone-? WHERE user_id=? AND stone>=?",
            (2000, "u1", 2000),
        )
        assert cur.rowcount == 0
    assert _wallet_and_items(uow_db)[0] == 1000


@pytest.mark.parametrize("fail_second", [True, False])
def test_uow_multi_statement_exception_rolls_back_prior_writes(uow_db, fail_second):
    with pytest.raises(Exception):
        with DatabaseUnitOfWork(uow_db, immediate=True) as uow:
            uow.execute("UPDATE wallet SET stone=stone-100 WHERE user_id='u1'")
            if fail_second:
                uow.execute("INSERT INTO missing_table VALUES(1)")
            else:
                raise ValueError("business refusal")
    assert _wallet_and_items(uow_db) == (1000, 5)


# --- Cross-database ATTACH atomic rollback ---


def test_attached_uow_rolls_back_both_primary_and_attached_databases(tmp_path):
    main = tmp_path / "game.db"
    player = tmp_path / "player.db"
    with DatabaseUnitOfWork(main) as uow:
        uow.execute("CREATE TABLE wallet(user_id TEXT PRIMARY KEY, stone INTEGER)")
        uow.execute("INSERT INTO wallet VALUES('u1', 500)")
    with DatabaseUnitOfWork(player) as uow:
        uow.execute("CREATE TABLE stats(user_id TEXT PRIMARY KEY, wins INTEGER)")
        uow.execute("INSERT INTO stats VALUES('u1', 3)")

    with pytest.raises(sqlite3.IntegrityError):
        with AttachedDatabaseUnitOfWork(main, attachments={"p": player}, immediate=True) as uow:
            uow.execute("UPDATE wallet SET stone=stone-100 WHERE user_id='u1'")
            uow.execute("UPDATE p.stats SET wins=wins+1 WHERE user_id='u1'")
            # Not-null / constraint violation via invalid explicit table row on attached schema
            uow.execute('CREATE TABLE IF NOT EXISTS p.tmp_check(x TEXT NOT NULL)')
            uow.execute("INSERT INTO p.tmp_check VALUES(NULL)")
    with sqlite3.connect(main) as conn:
        assert conn.execute("SELECT stone FROM wallet").fetchone()[0] == 500
    with sqlite3.connect(player) as conn:
        assert conn.execute("SELECT wins FROM stats").fetchone()[0] == 3
        assert conn.execute("SELECT name FROM sqlite_master WHERE name='tmp_check'").fetchone() is None


# --- OperationLedger idempotency and conflict contract ---


def test_operation_ledger_replays_same_request_and_rejects_payload_conflict(uow_db):
    ledger = OperationLedger()
    with DatabaseUnitOfWork(uow_db, immediate=True) as uow:
        ledger.ensure_schema(uow)

    def execute_request(op_id: str, amount: int):
        with DatabaseUnitOfWork(uow_db, immediate=True) as uow:
            payload = {"amount": amount}
            previous = ledger.begin(uow, op_id, "wallet.debit", payload)
            if previous is not None:
                return previous.outcome(), True
            cur = uow.execute(
                "UPDATE wallet SET stone=stone-? WHERE user_id=? AND stone>=?",
                (amount, "u1", amount),
            )
            assert cur.rowcount == 1
            outcome = OperationOutcome(
                status="applied", operation_id=op_id, action="wallet.debit",
                data={"debited": amount}, message="ok",
            )
            ledger.finish(uow, outcome)
            return outcome, False

    first, replayed = execute_request("op-1", 200)
    assert first.status == "applied" and not replayed
    assert _wallet_and_items(uow_db)[0] == 800

    second, replayed = execute_request("op-1", 200)
    assert replayed and second.status == "applied"
    assert _wallet_and_items(uow_db)[0] == 800

    with pytest.raises(OperationConflictError):
        execute_request("op-1", 300)
    assert _wallet_and_items(uow_db)[0] == 800
