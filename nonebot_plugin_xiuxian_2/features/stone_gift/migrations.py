from __future__ import annotations

from ...infrastructure.database import DatabaseUnitOfWork
from .schema import LIMITS_DDL, OPERATIONS_DDL


def apply_stone_gift(uow: DatabaseUnitOfWork) -> None:
    for statement in OPERATIONS_DDL:
        uow.execute(statement)


def apply_stone_gift_limits(uow: DatabaseUnitOfWork) -> None:
    for statement in LIMITS_DDL:
        uow.execute(statement)


def apply_stone_gift_history_indexes(uow: DatabaseUnitOfWork) -> None:
    """Seek a player's timestamp-ordered history without scanning other gifts."""
    columns = {
        row["name"].casefold()
        for row in uow.query_all('PRAGMA table_info("stone_gift_operations")')
    }
    if {"sender_id", "recipient_id", "created_at"}.issubset(columns):
        uow.execute(
            "CREATE INDEX IF NOT EXISTS idx_stone_gift_history_sender "
            "ON stone_gift_operations(sender_id,created_at)"
        )
        uow.execute(
            "CREATE INDEX IF NOT EXISTS idx_stone_gift_history_recipient "
            "ON stone_gift_operations(recipient_id,created_at)"
        )


__all__ = ["apply_stone_gift", "apply_stone_gift_limits", "apply_stone_gift_history_indexes"]
