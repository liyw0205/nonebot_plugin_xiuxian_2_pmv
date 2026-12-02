from ...infrastructure.database import DatabaseUnitOfWork


def apply_sect(uow: DatabaseUnitOfWork) -> None:
    uow.execute("CREATE TABLE IF NOT EXISTS sect_feature_migrations (version TEXT PRIMARY KEY)")
    uow.execute("INSERT OR IGNORE INTO sect_feature_migrations(version) VALUES ('sect.001')")


def apply_sect_rename(uow: DatabaseUnitOfWork) -> None:
    uow.execute("CREATE TABLE IF NOT EXISTS sect_rename_operations(operation_id TEXT PRIMARY KEY,payload TEXT NOT NULL,previous_name TEXT NOT NULL,new_name TEXT NOT NULL,created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)")


def apply_sect_join(uow: DatabaseUnitOfWork) -> None:
    uow.execute("CREATE TABLE IF NOT EXISTS sect_member_join_operations(operation_id TEXT PRIMARY KEY,user_id TEXT NOT NULL,sect_id INTEGER NOT NULL,member_count INTEGER NOT NULL,member_limit INTEGER NOT NULL,created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)")


def apply_sect_removal(uow: DatabaseUnitOfWork) -> None:
    uow.execute("CREATE TABLE IF NOT EXISTS sect_member_removal_operations(operation_id TEXT PRIMARY KEY,operation_type TEXT NOT NULL,actor_id TEXT NOT NULL,target_id TEXT NOT NULL,sect_id INTEGER,sect_name TEXT NOT NULL,actor_name TEXT NOT NULL,target_name TEXT NOT NULL,actor_position INTEGER,target_position INTEGER,created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)")


def apply_sect_position(uow: DatabaseUnitOfWork) -> None:
    uow.execute("CREATE TABLE IF NOT EXISTS sect_position_change_operations(operation_id TEXT PRIMARY KEY,actor_id TEXT NOT NULL,target_id TEXT NOT NULL,sect_id INTEGER NOT NULL,actor_name TEXT NOT NULL,target_name TEXT NOT NULL,old_position INTEGER NOT NULL,new_position INTEGER NOT NULL,created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)")


def apply_sect_donation(uow: DatabaseUnitOfWork) -> None:
    uow.execute("CREATE TABLE IF NOT EXISTS sect_donation_operations(operation_id TEXT PRIMARY KEY,user_id TEXT NOT NULL,sect_id INTEGER NOT NULL,stone INTEGER NOT NULL,materials INTEGER NOT NULL,created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)")


def apply_sect_shop(uow: DatabaseUnitOfWork) -> None:
    uow.execute("CREATE TABLE IF NOT EXISTS sect_shop_weekly_purchases(user_id TEXT NOT NULL,week_key TEXT NOT NULL,item_id INTEGER NOT NULL,quantity INTEGER NOT NULL,PRIMARY KEY(user_id,week_key,item_id))")
    uow.execute("CREATE TABLE IF NOT EXISTS sect_shop_purchase_operations(operation_id TEXT PRIMARY KEY,payload TEXT NOT NULL,quantity INTEGER NOT NULL,cost INTEGER NOT NULL,contribution INTEGER NOT NULL,materials INTEGER NOT NULL,purchased INTEGER NOT NULL,created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)")


def apply_sect_mainbuff(uow: DatabaseUnitOfWork) -> None:
    uow.execute("CREATE TABLE IF NOT EXISTS sect_mainbuff_learn_operations(operation_id TEXT PRIMARY KEY,user_id TEXT NOT NULL,sect_id INTEGER NOT NULL,buff_id INTEGER NOT NULL,materials_cost INTEGER NOT NULL,materials_left INTEGER NOT NULL,created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)")


def apply_sect_secbuff(uow: DatabaseUnitOfWork) -> None:
    uow.execute("CREATE TABLE IF NOT EXISTS sect_secbuff_learn_operations(operation_id TEXT PRIMARY KEY,user_id TEXT NOT NULL,sect_id INTEGER NOT NULL,buff_id INTEGER NOT NULL,materials_cost INTEGER NOT NULL,materials_left INTEGER NOT NULL,created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)")


def apply_sect_elixir(uow: DatabaseUnitOfWork) -> None:
    uow.execute("CREATE TABLE IF NOT EXISTS sect_elixir_claim_operations(operation_id TEXT PRIMARY KEY,payload TEXT NOT NULL,rewards TEXT NOT NULL,created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)")


def apply_sect_weekly(uow: DatabaseUnitOfWork) -> None:
    uow.execute(
        "CREATE TABLE IF NOT EXISTS sect_weekly_goal("
        "sect_id INTEGER NOT NULL,week_key TEXT NOT NULL,goal_key TEXT NOT NULL,"
        "progress INTEGER NOT NULL DEFAULT 0,target INTEGER NOT NULL,"
        "participants TEXT NOT NULL DEFAULT '{}',claimed_users TEXT NOT NULL DEFAULT '[]',"
        "updated_at TEXT NOT NULL DEFAULT '',PRIMARY KEY(sect_id,week_key,goal_key))"
    )
    columns = {str(row["name"]) for row in uow.query_all("PRAGMA table_info(sect_weekly_goal)")}
    additions = {
        "participants": "TEXT NOT NULL DEFAULT '{}'",
        "claimed_users": "TEXT NOT NULL DEFAULT '[]'",
        "updated_at": "TEXT NOT NULL DEFAULT ''",
    }
    for field, definition in additions.items():
        if field not in columns:
            uow.execute(f'ALTER TABLE sect_weekly_goal ADD COLUMN "{field}" {definition}')
    uow.execute(
        "CREATE INDEX IF NOT EXISTS idx_sect_weekly_goal_week "
        "ON sect_weekly_goal(week_key,goal_key,progress)"
    )
    uow.execute(
        "CREATE TABLE IF NOT EXISTS sect_weekly_reward_operations("
        "operation_id TEXT PRIMARY KEY,payload TEXT NOT NULL,result_json TEXT NOT NULL,"
        "created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)"
    )


def apply_sect_weekly_player(uow: DatabaseUnitOfWork) -> None:
    uow.execute("CREATE TABLE IF NOT EXISTS boss_limit(user_id TEXT PRIMARY KEY,integral INTEGER DEFAULT 0)")
    columns = {str(row["name"]) for row in uow.query_all("PRAGMA table_info(boss_limit)")}
    if "integral" not in columns:
        uow.execute("ALTER TABLE boss_limit ADD COLUMN integral INTEGER DEFAULT 0")


def apply_sect_manual_disband(uow: DatabaseUnitOfWork) -> None:
    uow.execute(
        "CREATE TABLE IF NOT EXISTS sect_disband_operations("
        "operation_id TEXT PRIMARY KEY,actor_id TEXT NOT NULL,sect_id INTEGER NOT NULL,"
        "sect_name TEXT NOT NULL DEFAULT '',member_count INTEGER NOT NULL DEFAULT 0,"
        "created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)"
    )


def apply_sect_fairyland_upgrade(uow: DatabaseUnitOfWork) -> None:
    uow.execute(
        "CREATE TABLE IF NOT EXISTS sect_fairyland_operations("
        "operation_id TEXT PRIMARY KEY,actor_id TEXT NOT NULL,sect_id INTEGER NOT NULL,"
        "from_level INTEGER NOT NULL,to_level INTEGER NOT NULL,stone_cost INTEGER NOT NULL,"
        "materials_cost INTEGER NOT NULL,created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)"
    )


def apply_sect_scheduled_materials(uow: DatabaseUnitOfWork) -> None:
    uow.execute(
        "CREATE TABLE IF NOT EXISTS sect_scheduled_material_grants("
        "grant_key TEXT NOT NULL,sect_id INTEGER NOT NULL,materials INTEGER NOT NULL,"
        "combat_power INTEGER NOT NULL,created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,"
        "PRIMARY KEY(grant_key,sect_id))"
    )


def apply_sect_task_state(uow: DatabaseUnitOfWork) -> None:
    uow.execute(
        "CREATE TABLE IF NOT EXISTS sect_task_state("
        "user_id TEXT NOT NULL,sect_id INTEGER NOT NULL,task_key TEXT NOT NULL,"
        "task_data TEXT NOT NULL,period TEXT NOT NULL,status TEXT NOT NULL DEFAULT 'accepted',"
        "progress INTEGER NOT NULL DEFAULT 0,target INTEGER NOT NULL DEFAULT 1,"
        "accepted_at TEXT NOT NULL,updated_at TEXT NOT NULL,completed_at TEXT,"
        "PRIMARY KEY(user_id,period))"
    )
    uow.execute(
        "CREATE INDEX IF NOT EXISTS idx_sect_task_state_sect_period "
        "ON sect_task_state(sect_id,period,status)"
    )


def apply_sect_task_claim_operations(uow: DatabaseUnitOfWork) -> None:
    uow.execute(
        "CREATE TABLE IF NOT EXISTS sect_task_claim_operations("
        "operation_id TEXT PRIMARY KEY,user_id TEXT NOT NULL,sect_id INTEGER NOT NULL,"
        "period TEXT NOT NULL,task_key TEXT NOT NULL,task_data TEXT NOT NULL,"
        "created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)"
    )


def apply_sect_task_settlement_operations(uow: DatabaseUnitOfWork) -> None:
    uow.execute(
        "CREATE TABLE IF NOT EXISTS sect_task_settlement_operations("
        "operation_id TEXT PRIMARY KEY,user_id TEXT NOT NULL,sect_id INTEGER NOT NULL,"
        "period TEXT NOT NULL,cost_type TEXT NOT NULL,cost INTEGER NOT NULL,"
        "exp_reward INTEGER NOT NULL,sect_reward INTEGER NOT NULL,"
        "materials_reward INTEGER NOT NULL,created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)"
    )


def apply_sect_task_weekly_event_status(uow: DatabaseUnitOfWork) -> None:
    columns = {
        str(row["name"])
        for row in uow.query_all("PRAGMA table_info(sect_task_settlement_operations)")
    }
    if not columns:
        raise RuntimeError("sect_task_settlement_operations schema is not ready")
    if "weekly_event_status" not in columns:
        uow.execute(
            "ALTER TABLE sect_task_settlement_operations "
            "ADD COLUMN weekly_event_status TEXT NOT NULL DEFAULT 'legacy'"
        )


_SECT_OPERATION_DDL = (
    "CREATE TABLE IF NOT EXISTS sect_buff_search_operations("
    "operation_id TEXT PRIMARY KEY,actor_id TEXT NOT NULL,sect_id INTEGER NOT NULL,"
    "buff_type TEXT NOT NULL,previous_value TEXT NOT NULL,new_value TEXT NOT NULL,"
    "stone_cost INTEGER NOT NULL,materials_cost INTEGER NOT NULL,"
    "created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)",
    "CREATE TABLE IF NOT EXISTS sect_close_mountain_operations("
    "operation_id TEXT PRIMARY KEY,actor_id TEXT NOT NULL,sect_id INTEGER NOT NULL,"
    "created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)",
    "CREATE TABLE IF NOT EXISTS sect_creation_operations("
    "operation_id TEXT PRIMARY KEY,user_id TEXT NOT NULL,sect_id INTEGER NOT NULL,"
    "sect_name TEXT NOT NULL,stone_cost INTEGER NOT NULL,"
    "created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)",
    "CREATE TABLE IF NOT EXISTS sect_daily_reset_operations("
    "business_date TEXT PRIMARY KEY,payload TEXT NOT NULL,user_count INTEGER NOT NULL,"
    "outcomes TEXT NOT NULL,created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)",
    "CREATE TABLE IF NOT EXISTS sect_inactive_disband_operations("
    "operation_id TEXT PRIMARY KEY,payload TEXT NOT NULL,sect_id INTEGER NOT NULL,"
    "sect_name TEXT NOT NULL,reason TEXT NOT NULL,member_count INTEGER NOT NULL,"
    "created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)",
    "CREATE TABLE IF NOT EXISTS sect_elixir_room_operations("
    "operation_id TEXT PRIMARY KEY,actor_id TEXT NOT NULL,sect_id INTEGER NOT NULL,"
    "from_level INTEGER NOT NULL,to_level INTEGER NOT NULL,stone_cost INTEGER NOT NULL,"
    "scale_cost INTEGER NOT NULL,created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)",
    "CREATE TABLE IF NOT EXISTS sect_open_join_operations("
    "operation_id TEXT PRIMARY KEY,actor_id TEXT NOT NULL,sect_id INTEGER NOT NULL,"
    "created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)",
    "CREATE TABLE IF NOT EXISTS sect_close_join_operations("
    "operation_id TEXT PRIMARY KEY,actor_id TEXT NOT NULL,sect_id INTEGER NOT NULL,"
    "created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)",
    "CREATE TABLE IF NOT EXISTS sect_name_refresh_operations("
    "operation_id TEXT PRIMARY KEY,user_id TEXT NOT NULL,stone_cost INTEGER NOT NULL,"
    "created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)",
    "CREATE TABLE IF NOT EXISTS sect_owner_inherit_operations("
    "operation_id TEXT PRIMARY KEY,actor_id TEXT NOT NULL,sect_id INTEGER NOT NULL,"
    "created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)",
    "CREATE TABLE IF NOT EXISTS sect_operations("
    "operation_id TEXT PRIMARY KEY,operation_type TEXT NOT NULL,actor_id TEXT NOT NULL,"
    "target_id TEXT NOT NULL,sect_id INTEGER NOT NULL,"
    "created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)",
    "CREATE TABLE IF NOT EXISTS sect_practice_operations("
    "operation_id TEXT PRIMARY KEY,user_id TEXT NOT NULL,sect_id INTEGER NOT NULL,"
    "practice_type TEXT NOT NULL,from_level INTEGER NOT NULL,to_level INTEGER NOT NULL,"
    "stone_cost INTEGER NOT NULL,materials_cost INTEGER NOT NULL,"
    "created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)",
)


def apply_sect_operations(uow: DatabaseUnitOfWork) -> None:
    """Create the sect receipt ledgers in the game database (idempotent)."""
    for statement in _SECT_OPERATION_DDL:
        uow.execute(statement)


def apply_sect_member_index(uow: DatabaseUnitOfWork) -> None:
    """Seek one sect's current members without scanning every player."""
    columns = {row["name"].casefold() for row in uow.query_all('PRAGMA table_info("user_xiuxian")')}
    if "sect_id" in columns:
        uow.execute("CREATE INDEX IF NOT EXISTS idx_sect_member_user_sect ON user_xiuxian(sect_id)")


def apply_sect_task_history_index(uow: DatabaseUnitOfWork) -> None:
    apply_sect_task_settlement_operations(uow)
    uow.execute(
        "CREATE INDEX IF NOT EXISTS idx_sect_task_history_user_time "
        "ON sect_task_settlement_operations(user_id,created_at)"
    )


__all__ = [
    "apply_sect",
    "apply_sect_rename",
    "apply_sect_join",
    "apply_sect_removal",
    "apply_sect_position",
    "apply_sect_donation",
    "apply_sect_shop",
    "apply_sect_mainbuff",
    "apply_sect_secbuff",
    "apply_sect_elixir",
    "apply_sect_weekly",
    "apply_sect_weekly_player",
    "apply_sect_manual_disband",
    "apply_sect_fairyland_upgrade",
    "apply_sect_scheduled_materials",
    "apply_sect_task_state",
    "apply_sect_task_claim_operations",
    "apply_sect_task_settlement_operations",
    "apply_sect_task_weekly_event_status",
    "apply_sect_operations",
    "apply_sect_member_index",
    "apply_sect_task_history_index",
]
