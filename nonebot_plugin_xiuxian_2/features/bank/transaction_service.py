from __future__ import annotations

import json
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from threading import RLock
from ...infrastructure.database import backend as db_backend
from ...infrastructure.database.number_binding import as_int_like, number_count
from ...compatibility.legacy_bank_upgrade_interest import (
    BankInterestResult,
    BankInterestService,
    BankUpgradeResult,
    BankUpgradeService,
)

@dataclass(frozen=True)
class BankDepositResult:
    status: str
    deposited: int = 0
    interest: int = 0
    wallet_stone: int = 0
    saved_stone: int = 0
    saved_at: str = ""

    @property
    def succeeded(self) -> bool:
        return self.status in {"applied", "duplicate"}

class BankDepositService:
    """Settle principal, interest and bank account state in one transaction."""

    def __init__(self, game_database: str | Path, player_database: str | Path, lock: RLock | None = None) -> None:
        self._game_database = Path(game_database)
        self._player_database = Path(player_database)
        self._lock = lock or RLock()

    @staticmethod
    def _payload(user_id, amount) -> str:
        # Request identity only — balances/interest/settled_at are concurrency checks or outcomes.
        return json.dumps([str(user_id), as_int_like(amount)], ensure_ascii=True, separators=(",", ":"))

    def get_result(self, operation_id: str) -> BankDepositResult | None:
        operation_id = str(operation_id).strip()
        if not operation_id:
            return None
        with self._lock, db_backend.connection(self._game_database, row_factory=None) as conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS bank_deposit_operations ("
                "operation_id TEXT PRIMARY KEY, payload TEXT NOT NULL, deposited INTEGER NOT NULL, "
                "interest INTEGER NOT NULL, wallet_stone INTEGER NOT NULL, saved_stone INTEGER NOT NULL, "
                "saved_at TEXT NOT NULL, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)"
            )
            previous = conn.execute(
                "SELECT payload, deposited, interest, wallet_stone, saved_stone, saved_at "
                "FROM bank_deposit_operations WHERE operation_id=%s",
                (operation_id,),
            ).fetchone()
            if previous is None:
                return None
            return BankDepositResult("duplicate", *map(int, previous[1:5]), str(previous[5]))

    def deposit(
        self,
        operation_id,
        user_id,
        amount,
        expected_saved_stone,
        expected_saved_at,
        bank_level,
        interest,
        settled_at,
        save_limit,
    ) -> BankDepositResult:
        operation_id = str(operation_id).strip()
        user_id = str(user_id)
        amount = as_int_like(amount)
        expected_saved_stone = int(expected_saved_stone)
        expected_saved_at = str(expected_saved_at)
        bank_level = str(bank_level)
        interest = int(interest)
        settled_at = str(settled_at)
        save_limit = int(save_limit)
        if not operation_id or amount <= 0 or interest < 0 or save_limit < 0 or not settled_at:
            raise ValueError("valid operation, amount, interest, limit and settlement time are required")

        payload = self._payload(user_id, amount)

        def result(status, deposited=0, wallet_stone=0, saved_stone=expected_saved_stone, interest_out=0, saved_at=settled_at):
            return BankDepositResult(
                status,
                deposited,
                interest_out if deposited else 0,
                wallet_stone,
                saved_stone,
                saved_at,
            )

        with self._lock, db_backend.connection(self._game_database, row_factory=None) as conn:
            attached = False
            try:
                conn.execute("ATTACH DATABASE %s AS player_data", (str(self._player_database),))
                attached = True
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    "CREATE TABLE IF NOT EXISTS bank_deposit_operations ("
                    "operation_id TEXT PRIMARY KEY, payload TEXT NOT NULL, deposited INTEGER NOT NULL, "
                    "interest INTEGER NOT NULL, wallet_stone INTEGER NOT NULL, saved_stone INTEGER NOT NULL, "
                    "saved_at TEXT NOT NULL, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)"
                )
                previous = conn.execute(
                    "SELECT payload, deposited, interest, wallet_stone, saved_stone, saved_at "
                    "FROM bank_deposit_operations WHERE operation_id=%s",
                    (operation_id,),
                ).fetchone()
                if previous is not None:
                    conn.rollback()
                    if str(previous[0]) != payload:
                        return result("state_changed")
                    return BankDepositResult("duplicate", *map(int, previous[1:5]), str(previous[5]))

                user = conn.execute(
                    "SELECT COALESCE(stone, 0) FROM user_xiuxian WHERE user_id=%s", (user_id,)
                ).fetchone()
                if user is None:
                    conn.rollback()
                    return result("user_missing")
                if as_int_like(user[0]) < amount:
                    conn.rollback()
                    return result("stone_insufficient", wallet_stone=as_int_like(user[0]))
                if expected_saved_stone + amount > save_limit:
                    conn.rollback()
                    return result("limit_exceeded", wallet_stone=as_int_like(user[0]))

                table = conn.execute(
                    "SELECT 1 FROM player_data.sqlite_master WHERE type='table' AND name=%s", ("bankinfo",)
                ).fetchone()
                if table is None:
                    conn.execute(
                        "CREATE TABLE player_data.bankinfo (user_id TEXT PRIMARY KEY, savestone INTEGER, savetime TEXT, banklevel TEXT)"
                    )
                columns = {
                    str(column[1]) for column in conn.execute("PRAGMA player_data.table_info(bankinfo)").fetchall()
                }
                for field, data_type in (("savestone", "INTEGER"), ("savetime", "TEXT"), ("banklevel", "TEXT")):
                    if field not in columns:
                        conn.execute(
                            f"ALTER TABLE player_data.bankinfo ADD COLUMN {db_backend.quote_ident(field)} {data_type}"
                        )
                account = conn.execute(
                    "SELECT COALESCE(savestone, 0), savetime, banklevel FROM player_data.bankinfo WHERE user_id=%s",
                    (user_id,),
                ).fetchone()
                if account is None:
                    conn.execute(
                        "INSERT INTO player_data.bankinfo (user_id, savestone, savetime, banklevel) VALUES(%s,xiuxian_int_store(%s,'saved_stone','actor'),%s,%s)",
                        (user_id, expected_saved_stone, expected_saved_at, bank_level),
                    )
                    account = (expected_saved_stone, expected_saved_at, bank_level)
                if (as_int_like(account[0]), str(account[1]), str(account[2])) != (
                    expected_saved_stone, expected_saved_at, bank_level
                ):
                    conn.rollback()
                    return result("state_changed", wallet_stone=as_int_like(user[0]))

                wallet_stone = as_int_like(user[0]) - amount + interest
                charged = conn.execute(
                    "UPDATE user_xiuxian SET stone=xiuxian_int_store(xiuxian_int_add(xiuxian_int_sub(COALESCE(stone,0),%s,'stone','actor'),%s,'stone','actor')) WHERE user_id=%s AND xiuxian_int_cmp(stone,%s,1,'stone','actor')>=0",
                    (amount, interest, user_id, amount),
                )
                saved_stone = expected_saved_stone + amount
                updated = conn.execute(
                    "UPDATE player_data.bankinfo SET savestone=xiuxian_int_store(%s,'saved_stone','actor'), savetime=%s WHERE user_id=%s "
                    "AND xiuxian_int_cmp(COALESCE(savestone, 0),%s,1,'saved_stone','actor')=0 AND savetime=%s AND banklevel=%s",
                    (saved_stone, settled_at, user_id, expected_saved_stone, expected_saved_at, bank_level),
                )
                if charged.rowcount != 1 or updated.rowcount != 1:
                    conn.rollback()
                    return result("state_changed", wallet_stone=as_int_like(user[0]))
                conn.execute(
                    "INSERT INTO bank_deposit_operations VALUES (%s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP)",
                    (operation_id, payload, amount, interest, wallet_stone, saved_stone, settled_at),
                )
                conn.commit()
                return BankDepositResult("applied", amount, interest, wallet_stone, saved_stone, settled_at)
            except Exception:
                conn.rollback()
                raise
            finally:
                if attached:
                    conn.execute("DETACH DATABASE player_data")

@dataclass(frozen=True)
class BankWithdrawalResult:
    status: str
    withdrawn: int = 0
    interest: int = 0
    wallet_stone: int = 0
    saved_stone: int = 0
    saved_at: str = ""

    @property
    def succeeded(self) -> bool:
        return self.status in {"applied", "duplicate"}

class BankWithdrawalService:
    """Settle withdrawal, interest and bank account state in one transaction."""

    def __init__(self, game_database: str | Path, player_database: str | Path, lock: RLock | None = None) -> None:
        self._game_database = Path(game_database)
        self._player_database = Path(player_database)
        self._lock = lock or RLock()

    @staticmethod
    def _payload(user_id, amount) -> str:
        return json.dumps([str(user_id), as_int_like(amount)], ensure_ascii=True, separators=(",", ":"))

    def get_result(self, operation_id: str) -> BankWithdrawalResult | None:
        operation_id = str(operation_id).strip()
        if not operation_id:
            return None
        with self._lock, db_backend.connection(self._game_database, row_factory=None) as conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS bank_withdrawal_operations ("
                "operation_id TEXT PRIMARY KEY, payload TEXT NOT NULL, withdrawn INTEGER NOT NULL, "
                "interest INTEGER NOT NULL, wallet_stone INTEGER NOT NULL, saved_stone INTEGER NOT NULL, "
                "saved_at TEXT NOT NULL, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)"
            )
            previous = conn.execute(
                "SELECT payload, withdrawn, interest, wallet_stone, saved_stone, saved_at "
                "FROM bank_withdrawal_operations WHERE operation_id=%s",
                (operation_id,),
            ).fetchone()
            if previous is None:
                return None
            return BankWithdrawalResult("duplicate", *map(int, previous[1:5]), str(previous[5]))

    def withdraw(
        self,
        operation_id,
        user_id,
        amount,
        expected_saved_stone,
        expected_saved_at,
        bank_level,
        interest,
        settled_at,
    ) -> BankWithdrawalResult:
        operation_id = str(operation_id).strip()
        user_id = str(user_id)
        amount = as_int_like(amount)
        expected_saved_stone = int(expected_saved_stone)
        expected_saved_at = str(expected_saved_at)
        bank_level = str(bank_level)
        interest = int(interest)
        settled_at = str(settled_at)
        if not operation_id or amount <= 0 or interest < 0 or not settled_at:
            raise ValueError("valid operation, amount, interest and settlement time are required")

        payload = self._payload(user_id, amount)

        def result(status, withdrawn=0, wallet_stone=0, saved_stone=expected_saved_stone):
            return BankWithdrawalResult(
                status, withdrawn, interest if withdrawn else 0, wallet_stone, saved_stone, settled_at
            )

        with self._lock, db_backend.connection(self._game_database, row_factory=None) as conn:
            attached = False
            try:
                conn.execute("ATTACH DATABASE %s AS player_data", (str(self._player_database),))
                attached = True
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    "CREATE TABLE IF NOT EXISTS bank_withdrawal_operations ("
                    "operation_id TEXT PRIMARY KEY, payload TEXT NOT NULL, withdrawn INTEGER NOT NULL, "
                    "interest INTEGER NOT NULL, wallet_stone INTEGER NOT NULL, saved_stone INTEGER NOT NULL, "
                    "saved_at TEXT NOT NULL, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)"
                )
                previous = conn.execute(
                    "SELECT payload, withdrawn, interest, wallet_stone, saved_stone, saved_at "
                    "FROM bank_withdrawal_operations WHERE operation_id=%s",
                    (operation_id,),
                ).fetchone()
                if previous is not None:
                    conn.rollback()
                    if str(previous[0]) != payload:
                        return result("state_changed")
                    return BankWithdrawalResult("duplicate", *map(int, previous[1:5]), str(previous[5]))

                user = conn.execute(
                    "SELECT COALESCE(stone, 0) FROM user_xiuxian WHERE user_id=%s", (user_id,)
                ).fetchone()
                if user is None:
                    conn.rollback()
                    return result("user_missing")
                table = conn.execute(
                    "SELECT 1 FROM player_data.sqlite_master WHERE type='table' AND name=%s", ("bankinfo",)
                ).fetchone()
                if table is None:
                    conn.rollback()
                    return result("state_changed", wallet_stone=as_int_like(user[0]))
                columns = {
                    str(column[1]) for column in conn.execute("PRAGMA player_data.table_info(bankinfo)").fetchall()
                }
                if not {"savestone", "savetime", "banklevel"}.issubset(columns):
                    conn.rollback()
                    return result("state_changed", wallet_stone=as_int_like(user[0]))
                account = conn.execute(
                    "SELECT COALESCE(savestone, 0), savetime, banklevel FROM player_data.bankinfo WHERE user_id=%s",
                    (user_id,),
                ).fetchone()
                if account is None or (as_int_like(account[0]), str(account[1]), str(account[2])) != (
                    expected_saved_stone, expected_saved_at, bank_level
                ):
                    conn.rollback()
                    return result("state_changed", wallet_stone=as_int_like(user[0]))
                if expected_saved_stone < amount:
                    conn.rollback()
                    return result("saved_stone_insufficient", wallet_stone=as_int_like(user[0]))

                wallet_stone = as_int_like(user[0]) + amount + interest
                credited = conn.execute(
                    "UPDATE user_xiuxian SET stone=xiuxian_int_store(xiuxian_int_add(xiuxian_int_add(COALESCE(stone,0),%s,'stone','actor'),%s,'stone','actor')) WHERE user_id=%s",
                    (amount, interest, user_id),
                )
                saved_stone = expected_saved_stone - amount
                updated = conn.execute(
                    "UPDATE player_data.bankinfo SET savestone=xiuxian_int_store(%s,'saved_stone','actor'), savetime=%s WHERE user_id=%s "
                    "AND xiuxian_int_cmp(COALESCE(savestone, 0),%s,1,'saved_stone','actor')=0 AND savetime=%s AND banklevel=%s",
                    (saved_stone, settled_at, user_id, expected_saved_stone, expected_saved_at, bank_level),
                )
                if credited.rowcount != 1 or updated.rowcount != 1:
                    conn.rollback()
                    return result("state_changed", wallet_stone=as_int_like(user[0]))
                conn.execute(
                    "INSERT INTO bank_withdrawal_operations VALUES (%s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP)",
                    (operation_id, payload, amount, interest, wallet_stone, saved_stone, settled_at),
                )
                conn.commit()
                return BankWithdrawalResult("applied", amount, interest, wallet_stone, saved_stone, settled_at)
            except Exception:
                conn.rollback()
                raise
            finally:
                if attached:
                    conn.execute("DETACH DATABASE player_data")

__all__ = [
    "BankDepositResult",
    "BankDepositService",
    "BankWithdrawalResult",
    "BankWithdrawalService",
    "BankUpgradeResult",
    "BankUpgradeService",
    "BankInterestResult",
    "BankInterestService",
]
