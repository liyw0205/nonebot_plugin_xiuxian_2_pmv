"""New-only migrations for persisted battle reports (player_db)."""

from __future__ import annotations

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


MIGRATIONS = (
    Migration("battle_report.001", "battle_report_tables", apply_battle_reports),
    Migration("battle_report.002", "battle_report_read_indexes", apply_battle_report_read_indexes),
)

__all__ = [
    "apply_battle_reports",
    "apply_battle_report_read_indexes",
    "MIGRATIONS",
]
