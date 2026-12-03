from __future__ import annotations

from ...infrastructure.database import DatabaseUnitOfWork
from ...infrastructure.database.economy import ECONOMY_LOG_DDL
from ...infrastructure.database.economy_operations import ECONOMY_OPERATIONS_DDL


# The composition root owns execution; this tuple records the feature's
# startup migration without creating a second migration runner.
MIGRATIONS = ("economy_ledger.001", "economy_ledger.002", "economy_ledger.003", "economy_ledger.004")


def apply_economy_ledger_user_name_index(uow: DatabaseUnitOfWork) -> None:
    """Match the ledger's historical text-cast identity join exactly."""
    columns = {
        str(row["name"]).casefold()
        for row in uow.query_all('PRAGMA table_info("user_xiuxian")')
    }
    if {"user_id", "user_name"}.issubset(columns):
        uow.execute(
            "CREATE INDEX IF NOT EXISTS idx_user_xiuxian_ledger_identity "
            "ON user_xiuxian(CAST(user_id AS TEXT))"
        )


def apply_economy_ledger_read_indexes(uow: DatabaseUnitOfWork) -> None:
    table = uow.query_one(
        "SELECT 1 AS present FROM sqlite_master WHERE type='table' AND name='economy_log'"
    )
    if table is None:
        return

    columns = {
        str(row["name"]).casefold()
        for row in uow.query_all('PRAGMA table_info("economy_log")')
    }
    indexes = (
        (
            {"created_at"},
            "CREATE INDEX IF NOT EXISTS idx_economy_log_created_at "
            "ON economy_log(created_at)",
        ),
        (
            {"source", "action", "created_at"},
            "CREATE INDEX IF NOT EXISTS idx_economy_log_source_action_time "
            "ON economy_log(source, action, created_at)",
        ),
        (
            {"user_id", "source", "created_at"},
            "CREATE INDEX IF NOT EXISTS idx_economy_log_user_source_time "
            "ON economy_log(user_id, source, created_at)",
        ),
        (
            {"trace_id"},
            "CREATE INDEX IF NOT EXISTS idx_economy_log_trace_id "
            "ON economy_log(trace_id)",
        ),
        (
            {"stone_delta"},
            "CREATE INDEX IF NOT EXISTS idx_economy_log_stone_delta "
            "ON economy_log(stone_delta)",
        ),
    )
    for required_columns, statement in indexes:
        if required_columns.issubset(columns):
            uow.execute(statement)


def apply_economy_log_schema(uow: DatabaseUnitOfWork) -> None:
    """Create the canonical shared `economy_log` shape and its indexes.

    `log_economy_change()` used to create and repeatedly patch this table on the
    write path.  The startup migration owns it now; request paths only verify.
    """
    for statement in ECONOMY_LOG_DDL:
        uow.execute(statement)


def apply_economy_operations(uow: DatabaseUnitOfWork) -> None:
    """Create the game-owned transfer idempotency receipt table.

    `EconomyRepository.transfer_stones` used to create it on every call.  The
    startup migration owns it now; historical lazy-built receipts survive
    because the statement is `IF NOT EXISTS`.
    """
    for statement in ECONOMY_OPERATIONS_DDL:
        uow.execute(statement)


__all__ = [
    "MIGRATIONS",
    "apply_economy_ledger_read_indexes",
    "apply_economy_log_schema",
    "apply_economy_operations",
    "apply_economy_ledger_user_name_index",
]
