from ...infrastructure.database import DatabaseUnitOfWork


def _add_missing_columns(
    uow: DatabaseUnitOfWork, table: str, definitions: dict[str, str]
) -> None:
    columns = {str(row["name"]) for row in uow.query_all(f"PRAGMA table_info({table})")}
    for name, definition in definitions.items():
        if name not in columns:
            uow.execute(f'ALTER TABLE "{table}" ADD COLUMN "{name}" {definition}')


def apply_dungeon(uow: DatabaseUnitOfWork) -> None:
    uow.execute("CREATE TABLE IF NOT EXISTS dungeon_feature_migrations (version TEXT PRIMARY KEY)")
    uow.execute("INSERT OR IGNORE INTO dungeon_feature_migrations(version) VALUES ('dungeon.001')")


def apply_dungeon_purchase(uow: DatabaseUnitOfWork) -> None:
    uow.execute("CREATE TABLE IF NOT EXISTS dungeon_purchase_operations(operation_id TEXT PRIMARY KEY,payload TEXT NOT NULL,result_status TEXT NOT NULL DEFAULT 'applied',quantity INTEGER NOT NULL DEFAULT 0,cost INTEGER NOT NULL DEFAULT 0,stone INTEGER NOT NULL DEFAULT 0,inventory INTEGER NOT NULL DEFAULT 0,response TEXT NOT NULL DEFAULT '',created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)")


def apply_dungeon_session(uow: DatabaseUnitOfWork) -> None:
    uow.execute("CREATE TABLE IF NOT EXISTS dungeon_session_operations(operation_id TEXT PRIMARY KEY,payload TEXT NOT NULL,result_status TEXT NOT NULL,dungeon_status TEXT NOT NULL,created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)")


def apply_dungeon_explore(uow: DatabaseUnitOfWork) -> None:
    uow.execute("CREATE TABLE IF NOT EXISTS dungeon_explore_operations(operation_id TEXT PRIMARY KEY,request_identity TEXT NOT NULL,phase TEXT NOT NULL,prepared_json TEXT NOT NULL DEFAULT '{}',result_status TEXT NOT NULL DEFAULT '',result_json TEXT NOT NULL DEFAULT '{}',current_layer INTEGER NOT NULL DEFAULT 0,dungeon_status TEXT NOT NULL DEFAULT '',created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)")


def apply_dungeon_explore_resolution_intent(uow: DatabaseUnitOfWork) -> None:
    """Add the durable pre-resolution input snapshot without touching rows."""
    uow.execute(
        "CREATE TABLE IF NOT EXISTS dungeon_explore_operations("
        "operation_id TEXT PRIMARY KEY,request_identity TEXT NOT NULL,"
        "phase TEXT NOT NULL,prepared_json TEXT NOT NULL DEFAULT '{}',"
        "intent_json TEXT NOT NULL DEFAULT '{}',result_status TEXT NOT NULL DEFAULT '',"
        "result_json TEXT NOT NULL DEFAULT '{}',current_layer INTEGER NOT NULL DEFAULT 0,"
        "dungeon_status TEXT NOT NULL DEFAULT '',created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,"
        "updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)"
    )
    _add_missing_columns(
        uow,
        "dungeon_explore_operations",
        {"intent_json": "TEXT NOT NULL DEFAULT '{}'"},
    )


def apply_dungeon_team(uow: DatabaseUnitOfWork) -> None:
    apply_dungeon_team_schema(uow)
    uow.execute("CREATE TABLE IF NOT EXISTS dungeon_team_operations(operation_id TEXT PRIMARY KEY,payload TEXT NOT NULL,result_status TEXT NOT NULL,team_id TEXT NOT NULL,result_json TEXT NOT NULL DEFAULT '',action TEXT NOT NULL DEFAULT '',created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)")
    uow.execute("CREATE TABLE IF NOT EXISTS dungeon_team_invites(invite_id TEXT PRIMARY KEY,team_id TEXT NOT NULL,inviter_id TEXT NOT NULL,invitee_id TEXT NOT NULL,group_id TEXT NOT NULL,expires_at REAL NOT NULL,consumed_at TIMESTAMP DEFAULT NULL,status TEXT NOT NULL DEFAULT 'pending',created_at REAL NOT NULL DEFAULT 0,resolved_operation_id TEXT DEFAULT NULL)")
    uow.execute("CREATE INDEX IF NOT EXISTS idx_dungeon_team_invites_pending ON dungeon_team_invites(invitee_id,status,expires_at)")
    uow.execute("CREATE TABLE IF NOT EXISTS team_cd(user_id TEXT PRIMARY KEY,join_cd_until TEXT DEFAULT '',had_first_join INTEGER DEFAULT 0)")


def apply_dungeon_team_schema(uow: DatabaseUnitOfWork) -> None:
    """Prepare the player-owned team projection and all durable receipts."""
    uow.execute("CREATE TABLE IF NOT EXISTS teams(user_id TEXT PRIMARY KEY)")
    _add_missing_columns(
        uow,
        "teams",
        {
            "team_id": "TEXT DEFAULT NULL",
            "team_name": "TEXT DEFAULT NULL",
            "group_id": "TEXT DEFAULT NULL",
            "leader": "TEXT DEFAULT NULL",
            "members": "TEXT DEFAULT NULL",
            "create_time": "TEXT DEFAULT NULL",
            "max_members": "INTEGER DEFAULT 4",
            "description": "TEXT DEFAULT NULL",
            "version": "INTEGER NOT NULL DEFAULT 0",
        },
    )
    uow.execute(
        "CREATE TABLE IF NOT EXISTS dungeon_team_operations("
        "operation_id TEXT PRIMARY KEY,payload TEXT NOT NULL DEFAULT '',"
        "result_status TEXT NOT NULL DEFAULT '',team_id TEXT NOT NULL DEFAULT '',"
        "result_json TEXT NOT NULL DEFAULT '{}',action TEXT NOT NULL DEFAULT '',"
        "created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)"
    )
    _add_missing_columns(
        uow,
        "dungeon_team_operations",
        {
            "payload": "TEXT NOT NULL DEFAULT ''",
            "result_status": "TEXT NOT NULL DEFAULT ''",
            "team_id": "TEXT NOT NULL DEFAULT ''",
            "result_json": "TEXT NOT NULL DEFAULT '{}'",
            "action": "TEXT NOT NULL DEFAULT ''",
            "created_at": "TIMESTAMP DEFAULT CURRENT_TIMESTAMP",
        },
    )
    uow.execute(
        "CREATE TABLE IF NOT EXISTS dungeon_team_invites("
        "invite_id TEXT PRIMARY KEY,team_id TEXT NOT NULL DEFAULT '',"
        "inviter_id TEXT NOT NULL DEFAULT '',invitee_id TEXT NOT NULL DEFAULT '',"
        "group_id TEXT NOT NULL DEFAULT '',expires_at REAL NOT NULL DEFAULT 0,"
        "consumed_at TIMESTAMP DEFAULT NULL,status TEXT NOT NULL DEFAULT 'pending',"
        "created_at REAL NOT NULL DEFAULT 0,resolved_operation_id TEXT DEFAULT NULL)"
    )
    _add_missing_columns(
        uow,
        "dungeon_team_invites",
        {
            "team_id": "TEXT NOT NULL DEFAULT ''",
            "inviter_id": "TEXT NOT NULL DEFAULT ''",
            "invitee_id": "TEXT NOT NULL DEFAULT ''",
            "group_id": "TEXT NOT NULL DEFAULT ''",
            "expires_at": "REAL NOT NULL DEFAULT 0",
            "consumed_at": "TIMESTAMP DEFAULT NULL",
            "status": "TEXT NOT NULL DEFAULT 'pending'",
            "created_at": "REAL NOT NULL DEFAULT 0",
            "resolved_operation_id": "TEXT DEFAULT NULL",
        },
    )
    uow.execute(
        "CREATE INDEX IF NOT EXISTS idx_dungeon_team_invites_pending "
        "ON dungeon_team_invites(invitee_id,status,expires_at)"
    )
    uow.execute(
        "CREATE TABLE IF NOT EXISTS team_cd("
        "user_id TEXT PRIMARY KEY,join_cd_until TEXT DEFAULT '',"
        "had_first_join INTEGER DEFAULT 0)"
    )
    _add_missing_columns(
        uow,
        "team_cd",
        {"join_cd_until": "TEXT DEFAULT ''", "had_first_join": "INTEGER DEFAULT 0"},
    )
    uow.execute(
        "CREATE TABLE IF NOT EXISTS dungeon_team_exit_operations("
        "operation_id TEXT PRIMARY KEY,payload TEXT NOT NULL DEFAULT '',"
        "result_json TEXT NOT NULL DEFAULT '{}',"
        "created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)"
    )
    _add_missing_columns(
        uow,
        "dungeon_team_exit_operations",
        {
            "payload": "TEXT NOT NULL DEFAULT ''",
            "result_json": "TEXT NOT NULL DEFAULT '{}'",
            "created_at": "TIMESTAMP DEFAULT CURRENT_TIMESTAMP",
        },
    )


def apply_dungeon_team_members_index(uow: DatabaseUnitOfWork) -> None:
    """Build the bounded member lookup projection for legacy JSON teams."""
    uow.execute(
        "CREATE TABLE IF NOT EXISTS dungeon_team_members("
        "team_id TEXT NOT NULL,member_id TEXT NOT NULL,version INTEGER NOT NULL DEFAULT 0,"
        "PRIMARY KEY(team_id,member_id))"
    )
    uow.execute(
        "CREATE INDEX IF NOT EXISTS dungeon_team_members_member_idx "
        "ON dungeon_team_members(member_id,team_id)"
    )
    columns = {str(row["name"]) for row in uow.query_all("PRAGMA table_info(teams)")}
    if "leader" in columns:
        uow.execute("CREATE INDEX IF NOT EXISTS dungeon_teams_leader_idx ON teams(leader,user_id)")
    # The projection is derived state. Rebuilding it makes a retried migration
    # repair rows left behind by a previous partial backfill.
    uow.execute("DELETE FROM dungeon_team_members")
    # SQLite expands each legacy JSON member directly into the projection; no
    # Python-side team roster is materialized during startup migration.
    uow.execute(
        "INSERT OR IGNORE INTO dungeon_team_members(team_id,member_id,version) "
        "SELECT CAST(t.user_id AS TEXT),CAST(j.value AS TEXT),"
        "MAX(COALESCE(CAST(t.version AS INTEGER),0),0) "
        "FROM teams AS t "
        "JOIN json_each(CASE WHEN json_valid(t.members) "
        "AND json_type(t.members)='array' THEN t.members ELSE '[]' END) AS j "
        "WHERE j.type IN ('text','integer') AND trim(CAST(j.value AS TEXT))<>''"
    )


def apply_dungeon_team_invite_expiry(uow: DatabaseUnitOfWork) -> None:
    """Prepare bounded pending scans and minimal notification routing."""
    _add_missing_columns(
        uow,
        "dungeon_team_invites",
        {
            "bot_id": "TEXT NOT NULL DEFAULT ''",
            "source_message_id": "TEXT NOT NULL DEFAULT ''",
            "notification_scene": "TEXT NOT NULL DEFAULT ''",
        },
    )
    uow.execute(
        "CREATE INDEX IF NOT EXISTS dungeon_team_invites_expiry_idx "
        "ON dungeon_team_invites(expires_at,invite_id) "
        "WHERE status='pending' AND consumed_at IS NULL"
    )


def apply_dungeon_explore_player_schema(uow: DatabaseUnitOfWork) -> None:
    """Prepare player-owned dungeon state before exploration requests run."""
    uow.execute(
        "CREATE TABLE IF NOT EXISTS dungeon_global_state("
        "user_id TEXT PRIMARY KEY,dungeon_id TEXT,dungeon_name TEXT,date TEXT)"
    )
    _add_missing_columns(
        uow,
        "dungeon_global_state",
        {
            "dungeon_id": "TEXT DEFAULT NULL",
            "dungeon_name": "TEXT DEFAULT NULL",
            "date": "TEXT DEFAULT NULL",
            "total_layers": "INTEGER NOT NULL DEFAULT 0",
            "dungeon_type": "TEXT NOT NULL DEFAULT 'explore'",
            "description": "TEXT NOT NULL DEFAULT ''",
            "reset_generation": "INTEGER NOT NULL DEFAULT 0",
            "reset_operation_id": "TEXT NOT NULL DEFAULT ''",
        },
    )
    uow.execute(
        "CREATE TABLE IF NOT EXISTS player_dungeon_status("
        "user_id TEXT PRIMARY KEY,dungeon_id TEXT,dungeon_name TEXT,"
        "dungeon_status TEXT,current_layer INTEGER,total_layers INTEGER,"
        "last_reset_date TEXT)"
    )
    _add_missing_columns(
        uow,
        "player_dungeon_status",
        {
            "dungeon_id": "TEXT DEFAULT NULL",
            "dungeon_name": "TEXT DEFAULT NULL",
            "dungeon_status": "TEXT DEFAULT 'not_started'",
            "current_layer": "INTEGER DEFAULT 0",
            "total_layers": "INTEGER DEFAULT 0",
            "last_reset_date": "TEXT DEFAULT NULL",
            "reset_generation": "INTEGER NOT NULL DEFAULT 0",
            "reset_operation_id": "TEXT NOT NULL DEFAULT ''",
        },
    )
    uow.execute(
        "CREATE TABLE IF NOT EXISTS dungeon_reset_operations("
        "operation_id TEXT PRIMARY KEY,business_date TEXT NOT NULL,"
        "generation INTEGER NOT NULL,source TEXT NOT NULL,"
        "dungeon_snapshot TEXT NOT NULL,result_json TEXT NOT NULL,"
        "status TEXT NOT NULL,created_at TEXT NOT NULL,updated_at TEXT NOT NULL)"
    )
    _add_missing_columns(
        uow,
        "dungeon_reset_operations",
        {
            "business_date": "TEXT NOT NULL DEFAULT ''",
            "generation": "INTEGER NOT NULL DEFAULT 0",
            "source": "TEXT NOT NULL DEFAULT 'legacy'",
            "dungeon_snapshot": "TEXT NOT NULL DEFAULT '{}'",
            "result_json": "TEXT NOT NULL DEFAULT '{}'",
            "status": "TEXT NOT NULL DEFAULT 'completed'",
            "created_at": "TEXT NOT NULL DEFAULT ''",
            "updated_at": "TEXT NOT NULL DEFAULT ''",
        },
    )
    uow.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS dungeon_reset_operation_id_uq "
        "ON dungeon_reset_operations(operation_id)"
    )
    uow.execute(
        "CREATE INDEX IF NOT EXISTS dungeon_reset_business_date_idx "
        "ON dungeon_reset_operations(business_date,generation)"
    )


def apply_dungeon_history_index(uow: DatabaseUnitOfWork) -> None:
    apply_dungeon_explore(uow)
    uow.execute(
        "CREATE INDEX IF NOT EXISTS idx_dungeon_explore_history_actor "
        "ON dungeon_explore_operations(request_identity,phase,result_status)"
    )


__all__ = [
    "apply_dungeon",
    "apply_dungeon_explore",
    "apply_dungeon_explore_resolution_intent",
    "apply_dungeon_history_index",
    "apply_dungeon_purchase",
    "apply_dungeon_session",
    "apply_dungeon_team",
    "apply_dungeon_team_schema",
    "apply_dungeon_team_members_index",
    "apply_dungeon_explore_player_schema",
]
