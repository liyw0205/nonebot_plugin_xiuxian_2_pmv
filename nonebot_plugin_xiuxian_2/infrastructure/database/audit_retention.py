"""Batched retention cleanup for the append-only ``operation_audit`` table."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path

from .uow import DatabaseUnitOfWork

DEFAULT_RETENTION_DAYS = 30
DEFAULT_MAX_ROWS_PER_RUN = 20000
DEFAULT_BATCH_SIZE = 500


def prune_operation_audit(
    database: str | Path,
    *,
    retention_days: int = DEFAULT_RETENTION_DAYS,
    max_rows: int = DEFAULT_MAX_ROWS_PER_RUN,
    batch_size: int = DEFAULT_BATCH_SIZE,
    now: datetime | None = None,
) -> dict[str, int]:
    """Delete oldest ``operation_audit`` rows older than ``retention_days``.

    Each batch commits its own short transaction and deletes by primary key
    ``audit_id`` ranges, so a large audit backlog never holds one long write lock.
    ``operation_ledger`` idempotency receipts are intentionally never touched.
    """
    retention_days = max(0, int(retention_days))
    max_rows = max(0, int(max_rows))
    batch_size = max(1, min(int(batch_size), 10000))
    if max_rows == 0:
        return {"deleted": 0, "batches": 0}

    path = Path(database)
    if not path.is_file():
        return {"deleted": 0, "batches": 0}

    current = now or datetime.now(timezone.utc)
    if current.tzinfo is None:
        current = current.replace(tzinfo=timezone.utc)
    cutoff = (current.astimezone(timezone.utc) - timedelta(days=retention_days)).isoformat()

    with DatabaseUnitOfWork(path, read_only=True) as uow:
        present = uow.query_one(
            "SELECT 1 AS ok FROM sqlite_master WHERE type='table' AND name='operation_audit'"
        )
        if present is None:
            return {"deleted": 0, "batches": 0}

    deleted = 0
    batches = 0
    while deleted < max_rows:
        limit = min(batch_size, max_rows - deleted)
        with DatabaseUnitOfWork(path, immediate=True) as uow:
            rows = uow.query_all(
                "SELECT audit_id FROM operation_audit WHERE occurred_at < ? "
                "ORDER BY audit_id ASC LIMIT ?",
                (cutoff, limit),
            )
            if not rows:
                break
            ids = [int(row["audit_id"]) for row in rows]
            placeholders = ",".join("?" for _ in ids)
            cursor = uow.execute(
                f"DELETE FROM operation_audit WHERE audit_id IN ({placeholders})",
                tuple(ids),
            )
            count = int(cursor.rowcount or 0)
        deleted += count
        batches += 1
        if count == 0 or len(ids) < limit:
            break
    return {"deleted": deleted, "batches": batches}


__all__ = [
    "DEFAULT_BATCH_SIZE",
    "DEFAULT_MAX_ROWS_PER_RUN",
    "DEFAULT_RETENTION_DAYS",
    "prune_operation_audit",
]
