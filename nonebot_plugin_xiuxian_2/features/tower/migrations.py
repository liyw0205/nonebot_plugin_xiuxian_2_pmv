from ...infrastructure.database import DatabaseUnitOfWork
from ..base.indexed_ranking import TOWER_ORDER_INDEXES, TOWER_RANK_INDEXES


def apply_tower(uow: DatabaseUnitOfWork) -> None:
    uow.execute("CREATE TABLE IF NOT EXISTS tower_feature_migrations (version TEXT PRIMARY KEY)")
    uow.execute("INSERT OR IGNORE INTO tower_feature_migrations(version) VALUES ('tower.001')")


def apply_tower_purchase(uow: DatabaseUnitOfWork) -> None:
    uow.execute("CREATE TABLE IF NOT EXISTS tower_purchase_operations(operation_id TEXT PRIMARY KEY,payload TEXT NOT NULL,quantity INTEGER NOT NULL,cost INTEGER NOT NULL,score INTEGER NOT NULL,purchased INTEGER NOT NULL,inventory INTEGER NOT NULL,created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)")


def apply_tower_settlement(uow: DatabaseUnitOfWork) -> None:
    uow.execute("CREATE TABLE IF NOT EXISTS tower_settlement_operations(operation_id TEXT PRIMARY KEY,payload TEXT NOT NULL,result_json TEXT NOT NULL,created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)")


def apply_tower_state(uow: DatabaseUnitOfWork) -> None:
    uow.execute(
        "CREATE TABLE IF NOT EXISTS tower ("
        "user_id TEXT PRIMARY KEY,current_floor INTEGER DEFAULT 0,max_floor INTEGER DEFAULT 0,"
        "score INTEGER DEFAULT 0,weekly_purchases TEXT DEFAULT NULL)"
    )
    columns = {str(row[1]) for row in uow.execute("PRAGMA table_info(tower)").fetchall()}
    for name, definition in {
        "current_floor": "INTEGER DEFAULT 0",
        "max_floor": "INTEGER DEFAULT 0",
        "score": "INTEGER DEFAULT 0",
        "weekly_purchases": "TEXT DEFAULT NULL",
    }.items():
        if name not in columns:
            uow.execute(f'ALTER TABLE tower ADD COLUMN "{name}" {definition}')
    uow.execute(
        "CREATE TABLE IF NOT EXISTS tower_state_operations ("
        "operation_id TEXT PRIMARY KEY,user_id TEXT NOT NULL,kind TEXT NOT NULL,"
        "period_key TEXT NOT NULL,snapshot TEXT NOT NULL,"
        "created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)"
    )


def apply_tower_exact_rank_indexes(uow: DatabaseUnitOfWork) -> None:
    apply_tower_state(uow)
    for field in TOWER_RANK_INDEXES:
        uow.execute(TOWER_RANK_INDEXES[field].create_sql)
        uow.execute(TOWER_ORDER_INDEXES[field].create_sql)


def apply_tower_history_indexes(uow: DatabaseUnitOfWork) -> None:
    apply_tower_settlement(uow)
    uow.execute(
        "CREATE INDEX IF NOT EXISTS tower_history_owner_created_idx "
        "ON tower_settlement_operations(json_extract(payload, '$[0]'),created_at) "
        "WHERE json_valid(payload)"
    )
    uow.execute(
        "CREATE INDEX IF NOT EXISTS tower_history_invalid_payload_idx "
        "ON tower_settlement_operations(operation_id) WHERE NOT json_valid(payload)"
    )


__all__ = ["apply_tower", "apply_tower_purchase", "apply_tower_settlement", "apply_tower_state", "apply_tower_exact_rank_indexes", "apply_tower_history_indexes"]
