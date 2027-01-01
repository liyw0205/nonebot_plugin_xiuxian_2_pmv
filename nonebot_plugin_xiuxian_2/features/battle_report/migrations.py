"""New-only migrations for persisted battle reports (player_db)."""

from __future__ import annotations

import json

from ...infrastructure.database import DatabaseUnitOfWork, Migration


def apply_battle_reports(uow: DatabaseUnitOfWork) -> None:
    uow.execute(
        "CREATE TABLE IF NOT EXISTS battle_reports ("
        "report_id TEXT PRIMARY KEY,"
        "owner_user_id TEXT NOT NULL,"
        "gameplay TEXT NOT NULL,"
        "title TEXT NOT NULL DEFAULT '',"
        "outcome TEXT NOT NULL DEFAULT '',"
        "summary_json TEXT NOT NULL DEFAULT '{}',"
        "stats_json TEXT NOT NULL DEFAULT '{}',"
        "node_count INTEGER NOT NULL DEFAULT 0,"
        "stored_count INTEGER NOT NULL DEFAULT 0,"
        "round_count INTEGER NOT NULL DEFAULT 0,"
        "truncated INTEGER NOT NULL DEFAULT 0,"
        "occurred_at TEXT NOT NULL DEFAULT '',"
        "created_at REAL NOT NULL,"
        "expires_at REAL NOT NULL"
        ")"
    )
    uow.execute(
        "CREATE TABLE IF NOT EXISTS battle_report_nodes ("
        "report_id TEXT NOT NULL,"
        "seq INTEGER NOT NULL,"
        "round INTEGER NOT NULL DEFAULT 0,"
        "speaker TEXT NOT NULL DEFAULT '',"
        "uin TEXT NOT NULL DEFAULT '',"
        "kind TEXT NOT NULL DEFAULT 'text',"
        "content TEXT NOT NULL DEFAULT '',"
        "PRIMARY KEY (report_id, seq)"
        ")"
    )
    uow.execute(
        "CREATE TABLE IF NOT EXISTS battle_report_participants ("
        "report_id TEXT NOT NULL,"
        "user_id TEXT NOT NULL,"
        "role TEXT NOT NULL DEFAULT 'participant',"
        "created_at REAL NOT NULL,"
        "PRIMARY KEY (report_id, user_id)"
        ")"
    )
    uow.execute(
        "CREATE TABLE IF NOT EXISTS battle_report_operations ("
        "operation_id TEXT PRIMARY KEY,"
        "payload TEXT NOT NULL,"
        "result_json TEXT NOT NULL,"
        "created_at REAL NOT NULL"
        ")"
    )


def apply_battle_report_read_indexes(uow: DatabaseUnitOfWork) -> None:
    uow.execute(
        "CREATE INDEX IF NOT EXISTS idx_battle_reports_owner_gameplay_created "
        "ON battle_reports(owner_user_id, gameplay, created_at DESC)"
    )
    uow.execute(
        "CREATE INDEX IF NOT EXISTS idx_battle_reports_owner_created "
        "ON battle_reports(owner_user_id, created_at DESC)"
    )
    uow.execute("CREATE INDEX IF NOT EXISTS idx_battle_reports_expires ON battle_reports(expires_at)")
    uow.execute(
        "CREATE INDEX IF NOT EXISTS idx_battle_report_participants_user "
        "ON battle_report_participants(user_id, report_id)"
    )
    uow.execute(
        "CREATE INDEX IF NOT EXISTS idx_battle_report_nodes_report_round "
        "ON battle_report_nodes(report_id, round)"
    )


def apply_battle_report_receipts(uow: DatabaseUnitOfWork) -> None:
    if 'report_id' not in {row['name'] for row in uow.query_all('PRAGMA table_info(battle_report_operations)')}:
        uow.execute('ALTER TABLE battle_report_operations ADD COLUMN report_id TEXT')
    for row in uow.query_all('SELECT operation_id, result_json FROM battle_report_operations WHERE report_id IS NULL'):
        try:
            data = json.loads(row['result_json'])
        except (TypeError, ValueError):
            continue  # Unknown legacy receipt: preserve for manual reconciliation.
        if not isinstance(data, dict) or not isinstance(data.get('report_id'), str):
            continue
        if not uow.query_one('SELECT 1 FROM battle_reports WHERE report_id=?', (data['report_id'],)):
            if uow.execute('DELETE FROM battle_report_operations WHERE operation_id=?', (row['operation_id'],)).rowcount != 1:
                raise RuntimeError('orphan report receipt removal failed')
            continue
        compact = json.dumps({'report_id': data['report_id'], 'pruned': data.get('pruned', 0)})
        uow.execute('UPDATE battle_report_operations SET report_id=?,result_json=? WHERE operation_id=?',
                    (data['report_id'], compact, row['operation_id']))
        if not uow.query_one('SELECT 1 FROM battle_report_operations WHERE operation_id=? AND report_id=? AND result_json=?',
                             (row['operation_id'], data['report_id'], compact)):
            raise RuntimeError('report receipt backfill failed')
    uow.execute('CREATE INDEX IF NOT EXISTS idx_battle_report_receipt_report ON battle_report_operations(report_id)')


MIGRATIONS = (
    Migration("battle_report.001", "battle_report_tables", apply_battle_reports),
    Migration("battle_report.002", "battle_report_read_indexes", apply_battle_report_read_indexes),
    Migration("battle_report.003", "battle_report_receipts", apply_battle_report_receipts),
)

__all__ = [
    "apply_battle_reports",
    "apply_battle_report_read_indexes",
    "apply_battle_report_receipts",
    "MIGRATIONS",
]
