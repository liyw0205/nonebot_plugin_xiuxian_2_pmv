from ...infrastructure.database import DatabaseUnitOfWork
from .operation_schema import (
    BLESSED_SPOT_OPERATION_DDL,
    STONE_TRAINING_OPERATION_DDL,
)


def apply_buff(uow: DatabaseUnitOfWork) -> None:
    uow.execute("CREATE TABLE IF NOT EXISTS buff_feature_migrations (version TEXT PRIMARY KEY)")
    uow.execute("INSERT OR IGNORE INTO buff_feature_migrations(version) VALUES ('buff.001')")


def apply_partner_token_operations(uow: DatabaseUnitOfWork) -> None:
    uow.execute(
        "CREATE TABLE IF NOT EXISTS partner_token_operations("
        "operation_id TEXT PRIMARY KEY,payload TEXT NOT NULL,used_tokens INTEGER NOT NULL,"
        "used_count INTEGER NOT NULL,item_remaining INTEGER NOT NULL,"
        "created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)"
    )


def apply_partner_token_usage(uow: DatabaseUnitOfWork) -> None:
    uow.execute(
        "CREATE TABLE IF NOT EXISTS partner_two_exp_usage("
        "user_id TEXT PRIMARY KEY,used_count INTEGER NOT NULL DEFAULT 0,"
        "updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)"
    )


def apply_partner_cultivation_operations(uow: DatabaseUnitOfWork) -> None:
    uow.execute(
        "CREATE TABLE IF NOT EXISTS partner_cultivation_operations("
        "operation_id TEXT PRIMARY KEY,payload TEXT NOT NULL,exp_1 INTEGER NOT NULL,"
        "exp_2 INTEGER NOT NULL,used_count INTEGER NOT NULL,affection_1 INTEGER NOT NULL,"
        "affection_2 INTEGER NOT NULL,created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)"
    )


def apply_partner_cultivation_player_schema(uow: DatabaseUnitOfWork) -> None:
    uow.execute("CREATE TABLE IF NOT EXISTS partner(user_id TEXT PRIMARY KEY)")
    partner_columns = {
        str(row["name"]) for row in uow.query_all("PRAGMA table_info(partner)")
    }
    for name, data_type in (
        ("partner_id", "TEXT"),
        ("bind_time", "TEXT"),
        ("affection", "INTEGER DEFAULT 0"),
    ):
        if name not in partner_columns:
            uow.execute(f'ALTER TABLE partner ADD COLUMN "{name}" {data_type}')

    uow.execute("CREATE TABLE IF NOT EXISTS status(user_id TEXT PRIMARY KEY)")
    status_columns = {
        str(row["name"]) for row in uow.query_all("PRAGMA table_info(status)")
    }
    if "two_exp_protect" not in status_columns:
        uow.execute("ALTER TABLE status ADD COLUMN two_exp_protect TEXT")

    uow.execute("CREATE TABLE IF NOT EXISTS statistics(user_id TEXT PRIMARY KEY)")
    statistics_columns = {
        str(row["name"]) for row in uow.query_all("PRAGMA table_info(statistics)")
    }
    if "双修次数" not in statistics_columns:
        uow.execute('ALTER TABLE statistics ADD COLUMN "双修次数" INTEGER DEFAULT 0')

    uow.execute(
        "CREATE TABLE IF NOT EXISTS partner_cultivation_invites("
        "invite_id TEXT PRIMARY KEY,inviter_id TEXT NOT NULL,target_id TEXT NOT NULL,"
        "count INTEGER NOT NULL,status TEXT NOT NULL,created_at REAL NOT NULL,"
        "expires_at REAL NOT NULL,resolved_at REAL)"
    )
    uow.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS partner_invite_pending_inviter "
        "ON partner_cultivation_invites(inviter_id) WHERE status='pending'"
    )
    uow.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS partner_invite_pending_target "
        "ON partner_cultivation_invites(target_id) WHERE status='pending'"
    )


def apply_normal_pvp_operations(uow: DatabaseUnitOfWork) -> None:
    uow.execute(
        "CREATE TABLE IF NOT EXISTS normal_pvp_operations("
        "operation_id TEXT PRIMARY KEY,payload TEXT NOT NULL,result_json TEXT NOT NULL,"
        "created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)"
    )


def apply_normal_pvp_player_statistics(uow: DatabaseUnitOfWork) -> None:
    uow.execute("CREATE TABLE IF NOT EXISTS statistics(user_id TEXT PRIMARY KEY)")
    columns = {str(row["name"]) for row in uow.query_all("PRAGMA table_info(statistics)")}
    for name in ("切磋胜利", "切磋失败"):
        if name not in columns:
            uow.execute(f'ALTER TABLE statistics ADD COLUMN "{name}" INTEGER DEFAULT 0')


def apply_closing_settlement_game(uow: DatabaseUnitOfWork) -> None:
    uow.execute(
        "CREATE TABLE IF NOT EXISTS closing_settlement_operations("
        "operation_id TEXT PRIMARY KEY,payload TEXT NOT NULL,result_json TEXT NOT NULL,"
        "created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)"
    )
    columns = {str(row["name"]) for row in uow.query_all("PRAGMA table_info(closing_settlement_operations)")}
    additions = {
        "exp_time": "INTEGER NOT NULL DEFAULT 0",
        "effects_event_id": "TEXT",
        "occurred_at": "TEXT",
    }
    for field, definition in additions.items():
        if field not in columns:
            uow.execute(f'ALTER TABLE closing_settlement_operations ADD COLUMN "{field}" {definition}')


def apply_closing_effects_player(uow: DatabaseUnitOfWork) -> None:
    uow.execute("CREATE TABLE IF NOT EXISTS statistics(user_id TEXT PRIMARY KEY)")
    columns = {str(row["name"]) for row in uow.query_all("PRAGMA table_info(statistics)")}
    for name in ("闭关时长", "闭关修为", "闭关灵石消耗"):
        if name not in columns:
            uow.execute(f'ALTER TABLE statistics ADD COLUMN "{name}" INTEGER DEFAULT 0')
    uow.execute(
        "CREATE TABLE IF NOT EXISTS closing_statistics_events("
        "event_id TEXT NOT NULL,event_key TEXT NOT NULL,user_id TEXT NOT NULL,"
        "increment INTEGER NOT NULL,created_at TEXT NOT NULL,PRIMARY KEY(event_id,event_key))"
    )


def apply_normal_training_game(uow: DatabaseUnitOfWork) -> None:
    uow.execute(
        "CREATE TABLE IF NOT EXISTS normal_training_operations("
        "operation_id TEXT PRIMARY KEY,user_id TEXT NOT NULL,payload TEXT NOT NULL,"
        "kind TEXT NOT NULL,create_time TEXT NOT NULL,scheduled_time TEXT NOT NULL,"
        "status TEXT NOT NULL,result_json TEXT,created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)"
    )


def apply_normal_training_player(uow: DatabaseUnitOfWork) -> None:
    uow.execute("CREATE TABLE IF NOT EXISTS statistics(user_id TEXT PRIMARY KEY)")
    columns = {str(row["name"]) for row in uow.query_all("PRAGMA table_info(statistics)")}
    for name in ("修炼次数", "修炼修为", "凡人挖矿次数", "灵石获取"):
        if name not in columns:
            uow.execute(f'ALTER TABLE statistics ADD COLUMN "{name}" INTEGER DEFAULT 0')


def apply_closing_enter_game(uow: DatabaseUnitOfWork) -> None:
    """Install the game-owned receipt for normal ``闭关`` entry."""
    uow.execute(
        "CREATE TABLE IF NOT EXISTS closing_enter_operations("
        "operation_id TEXT PRIMARY KEY,payload TEXT NOT NULL,result_json TEXT NOT NULL,"
        "created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)"
    )
    rows = uow.query_all('PRAGMA table_info("closing_enter_operations")')
    columns = {str(row["name"]).casefold() for row in rows}
    if (
        not {"operation_id", "payload", "result_json"}.issubset(columns)
        or not any(
            str(row["name"]).casefold() == "operation_id"
            and int(row["pk"] or 0) == 1
            for row in rows
        )
    ):
        raise RuntimeError("closing_enter_operations has an unsupported schema")


def apply_closing_enter_player(uow: DatabaseUnitOfWork) -> None:
    """Install the player-owned normal ``闭关`` entry statistic."""
    uow.execute("CREATE TABLE IF NOT EXISTS statistics(user_id TEXT PRIMARY KEY)")
    rows = uow.query_all('PRAGMA table_info("statistics")')
    columns = {str(row["name"]).casefold() for row in rows}
    if not any(
        str(row["name"]).casefold() == "user_id" and int(row["pk"] or 0) == 1
        for row in rows
    ):
        raise RuntimeError("statistics has an unsupported schema")
    if "闭关次数" not in columns:
        uow.execute('ALTER TABLE statistics ADD COLUMN "闭关次数" INTEGER DEFAULT 0')


def apply_blessed_spot_operations(uow: DatabaseUnitOfWork) -> None:
    """Create the game-owned 洞天福地 operation receipt table.

    The two feature repositories used to create it on every write.  `buff.014`
    owns it now; pre-existing lazy-built tables keep their receipt rows because
    the statement is `IF NOT EXISTS`.
    """
    for statement in BLESSED_SPOT_OPERATION_DDL:
        uow.execute(statement)


def apply_stone_training_operations(uow: DatabaseUnitOfWork) -> None:
    """Create the game-owned 灵石修炼 operation receipt table."""
    for statement in STONE_TRAINING_OPERATION_DDL:
        uow.execute(statement)


def apply_mentor_dissolution_operations(uow: DatabaseUnitOfWork) -> None:
    """Create the game-owned 师徒解除清算 receipt table (request paths never DDL)."""
    uow.execute(
        "CREATE TABLE IF NOT EXISTS mentor_dissolution_operations ("
        "operation_id TEXT PRIMARY KEY, payload TEXT NOT NULL, "
        "gained_exp INTEGER NOT NULL, charge INTEGER NOT NULL, "
        "created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)"
    )


def apply_mentor_dissolution_player_schema(uow: DatabaseUnitOfWork) -> None:
    """Add the player-owned 师徒清退修为 statistic (request paths never DDL)."""
    columns = {
        str(row["name"]).casefold()
        for row in uow.query_all('PRAGMA table_info("statistics")')
    }
    if not columns:
        return
    if "师徒清退修为" not in columns:
        uow.execute('ALTER TABLE statistics ADD COLUMN "师徒清退修为" INTEGER DEFAULT 0')


def apply_partner_rank_index(uow: DatabaseUnitOfWork) -> None:
    apply_partner_cultivation_player_schema(uow)
    uow.execute(
        "CREATE INDEX IF NOT EXISTS partner_affection_order_idx "
        "ON partner(xiuxian_integer_field_sort_key(affection) DESC)"
    )


def apply_mentor_ledger_pair_indexes(uow: DatabaseUnitOfWork) -> None:
    """Index both authoritative ledgers without changing pair/amount semantics."""
    uow.execute(
        "CREATE TABLE IF NOT EXISTS mentor_transmission_operations ("
        "operation_id TEXT PRIMARY KEY,payload TEXT NOT NULL,reward_exp INTEGER NOT NULL,"
        "created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)"
    )
    apply_mentor_dissolution_operations(uow)
    try:
        available = uow.query_one("SELECT json_valid('[]') AS available")
    except Exception as exc:
        if "no such function: json_valid" not in str(exc).lower():
            raise
        # Older SQLite keeps the repository's bounded, fail-closed fallback.
        return
    if not available or available["available"] != 1:
        return
    for table in ("mentor_transmission_operations", "mentor_dissolution_operations"):
        uow.execute(
            f"CREATE INDEX IF NOT EXISTS {table}_pair_idx ON {table} "
            "(json_extract(payload, '$[0]'),json_extract(payload, '$[1]')) "
            "WHERE json_valid(payload)"
        )


__all__ = [
    "apply_mentor_ledger_pair_indexes",
    "apply_partner_rank_index",
    "apply_buff",
    "apply_blessed_spot_operations",
    "apply_mentor_dissolution_operations",
    "apply_mentor_dissolution_player_schema",
    "apply_stone_training_operations",
    "apply_partner_token_operations",
    "apply_partner_token_usage",
    "apply_partner_cultivation_operations",
    "apply_partner_cultivation_player_schema",
    "apply_normal_pvp_operations",
    "apply_normal_pvp_player_statistics",
    "apply_closing_settlement_game",
    "apply_closing_effects_player",
    "apply_normal_training_game",
    "apply_normal_training_player",
    "apply_closing_enter_game",
    "apply_closing_enter_player",
]
