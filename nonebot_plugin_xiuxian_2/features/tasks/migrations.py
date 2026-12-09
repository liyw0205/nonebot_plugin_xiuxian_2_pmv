from ...infrastructure.database import DatabaseUnitOfWork


def apply_tasks(uow: DatabaseUnitOfWork) -> None:
    uow.execute("CREATE TABLE IF NOT EXISTS tasks_feature_migrations (version TEXT PRIMARY KEY)")
    uow.execute("INSERT OR IGNORE INTO tasks_feature_migrations(version) VALUES ('legacy.tasks.001')")


def apply_task_progress(uow: DatabaseUnitOfWork) -> None:
    uow.execute("CREATE TABLE IF NOT EXISTS xiuxian_tasks(user_id TEXT PRIMARY KEY)")
    columns = {
        str(row["name"])
        for row in uow.query_all("PRAGMA table_info(xiuxian_tasks)")
    }
    for cycle in ("daily", "weekly"):
        for suffix in ("period", "progress", "claimed"):
            field = f"{cycle}_{suffix}"
            if field not in columns:
                uow.execute(f'ALTER TABLE xiuxian_tasks ADD COLUMN "{field}" TEXT')
    uow.execute(
        "CREATE TABLE IF NOT EXISTS task_progress_event_operations("
        "operation_id TEXT PRIMARY KEY,payload TEXT NOT NULL,result_json TEXT NOT NULL,"
        "created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)"
    )


def apply_task_claim(uow: DatabaseUnitOfWork) -> None:
    uow.execute(
        "CREATE TABLE IF NOT EXISTS task_reward_claim_operations("
        "operation_id TEXT PRIMARY KEY,payload TEXT NOT NULL,result_json TEXT NOT NULL,"
        "created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)"
    )
    uow.execute(
        "CREATE TABLE IF NOT EXISTS economy_log("
        "id INTEGER PRIMARY KEY AUTOINCREMENT,user_id TEXT,sect_id INTEGER,"
        "source TEXT NOT NULL,action TEXT NOT NULL,"
        "stone_delta INTEGER NOT NULL DEFAULT 0,exp_delta INTEGER NOT NULL DEFAULT 0,"
        "sect_contribution_delta INTEGER NOT NULL DEFAULT 0,"
        "sect_scale_delta INTEGER NOT NULL DEFAULT 0,"
        "sect_materials_delta INTEGER NOT NULL DEFAULT 0,"
        "item_delta TEXT NOT NULL DEFAULT '[]',detail TEXT NOT NULL DEFAULT '{}',"
        "trace_id TEXT,created_at TEXT NOT NULL)"
    )
    columns = {
        str(row["name"])
        for row in uow.query_all("PRAGMA table_info(economy_log)")
    }
    definitions = {
        "user_id": "TEXT",
        "sect_id": "INTEGER",
        "source": "TEXT NOT NULL DEFAULT ''",
        "action": "TEXT NOT NULL DEFAULT ''",
        "stone_delta": "INTEGER NOT NULL DEFAULT 0",
        "exp_delta": "INTEGER NOT NULL DEFAULT 0",
        "sect_contribution_delta": "INTEGER NOT NULL DEFAULT 0",
        "sect_scale_delta": "INTEGER NOT NULL DEFAULT 0",
        "sect_materials_delta": "INTEGER NOT NULL DEFAULT 0",
        "item_delta": "TEXT NOT NULL DEFAULT '[]'",
        "detail": "TEXT NOT NULL DEFAULT '{}'",
        "trace_id": "TEXT",
        "created_at": "TEXT NOT NULL DEFAULT ''",
    }
    for field, definition in definitions.items():
        if field not in columns:
            uow.execute(f'ALTER TABLE economy_log ADD COLUMN "{field}" {definition}')


def apply_task_claim_recovery(uow: DatabaseUnitOfWork) -> None:
    columns = {
        str(row["name"])
        for row in uow.query_all("PRAGMA table_info(task_reward_claim_operations)")
    }
    additions = {
        "request_json": "TEXT NOT NULL DEFAULT '{}'",
        "prepared_json": "TEXT NOT NULL DEFAULT '{}'",
        "result_status": "TEXT NOT NULL DEFAULT 'applied'",
        "status": "TEXT NOT NULL DEFAULT 'applied'",
        "updated_at": "TEXT NOT NULL DEFAULT ''",
    }
    for field, definition in additions.items():
        if field not in columns:
            uow.execute(
                f'ALTER TABLE task_reward_claim_operations ADD COLUMN "{field}" {definition}'
            )


def apply_task_claim_player(uow: DatabaseUnitOfWork) -> None:
    uow.execute(
        "CREATE TABLE IF NOT EXISTS task_reward_claim_player_operations("
        "operation_id TEXT PRIMARY KEY,user_id TEXT NOT NULL,payload TEXT NOT NULL,"
        "prepared_json TEXT NOT NULL,status TEXT NOT NULL,result_status TEXT NOT NULL,"
        "result_json TEXT NOT NULL,created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,"
        "updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)"
    )
    uow.execute(
        "CREATE TABLE IF NOT EXISTS task_reward_claim_reservations("
        "user_id TEXT NOT NULL,cycle TEXT NOT NULL,period TEXT NOT NULL,task_key TEXT NOT NULL,"
        "operation_id TEXT NOT NULL,created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,"
        "PRIMARY KEY(user_id,cycle,period,task_key),UNIQUE(operation_id,cycle,task_key))"
    )
    uow.execute(
        "CREATE INDEX IF NOT EXISTS idx_task_reward_claim_reservations_operation "
        "ON task_reward_claim_reservations(operation_id)"
    )


def apply_task_history(uow: DatabaseUnitOfWork) -> None:
    uow.execute(
        "CREATE TABLE IF NOT EXISTS task_period_history("
        "user_id TEXT NOT NULL,cycle TEXT NOT NULL CHECK(cycle IN ('daily','weekly')),"
        "period TEXT NOT NULL,progress_json TEXT NOT NULL,claimed_json TEXT NOT NULL,"
        "updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,PRIMARY KEY(user_id,cycle,period))"
    )
    uow.execute(
        "CREATE TABLE IF NOT EXISTS daily_task_entitlements("
        "user_id TEXT NOT NULL,period TEXT NOT NULL,task_key TEXT NOT NULL,"
        "mode TEXT NOT NULL CHECK(mode IN ('normal','recovery')),"
        "status TEXT NOT NULL CHECK(status IN ('reserved','applied')),operation_id TEXT NOT NULL,"
        "result_json TEXT NOT NULL DEFAULT '{}' CHECK(json_valid(result_json)),"
        "PRIMARY KEY(user_id,period,task_key))"
    )
    uow.execute(
        "CREATE INDEX IF NOT EXISTS idx_daily_entitlement_operation "
        "ON daily_task_entitlements(operation_id)"
    )
    uow.execute(
        "INSERT OR IGNORE INTO daily_task_entitlements(user_id,period,task_key,mode,status,operation_id) "
        "SELECT user_id,period,task_key,'normal','reserved',operation_id "
        "FROM task_reward_claim_reservations WHERE cycle='daily'"
    )
    # Capture every writer, including attached-database BOSS settlement and old claim recovery.
    for cycle in ("daily", "weekly"):
        for action, moment, reference in (("insert", "AFTER", "NEW"), ("old", "BEFORE", "OLD"), ("new", "AFTER", "NEW")):
            event = "INSERT" if action == "insert" else f"UPDATE OF {cycle}_period,{cycle}_progress,{cycle}_claimed"
            uow.execute(
                f"CREATE TRIGGER IF NOT EXISTS task_history_{cycle}_{action} {moment} {event} ON xiuxian_tasks "
                f"WHEN COALESCE({reference}.{cycle}_period,'')<>'' BEGIN "
                "INSERT INTO task_period_history(user_id,cycle,period,progress_json,claimed_json) "
                f"VALUES({reference}.user_id,'{cycle}',{reference}.{cycle}_period,"
                f"COALESCE({reference}.{cycle}_progress,'{{}}'),COALESCE({reference}.{cycle}_claimed,'[]')) "
                "ON CONFLICT(user_id,cycle,period) DO UPDATE SET progress_json=excluded.progress_json,"
                "claimed_json=excluded.claimed_json,updated_at=CURRENT_TIMESTAMP; END"
            )


def apply_daily_task_evidence(uow: DatabaseUnitOfWork) -> None:
    uow.execute(
        "CREATE TABLE IF NOT EXISTS daily_task_history("
        "user_id TEXT NOT NULL,period TEXT NOT NULL,task_key TEXT NOT NULL "
        "CHECK(task_key IN ('daily_work','daily_sect_task_complete','daily_map_mission_complete')),"
        "rule_version TEXT NOT NULL,snapshot_revision INTEGER NOT NULL CHECK(snapshot_revision>=1),"
        "eligibility TEXT NOT NULL CHECK(eligibility IN ('unknown','false','true')),"
        "eligibility_checked_at TEXT NOT NULL,eligibility_reason TEXT NOT NULL,eligibility_subject TEXT NOT NULL,"
        "target INTEGER NOT NULL CHECK(target>=1),progress INTEGER CHECK(progress>=0 AND progress<=target),"
        "claimed INTEGER CHECK(claimed IN (0,1)),"
        "normal_reward_json TEXT NOT NULL CHECK(json_valid(normal_reward_json)),"
        "recovery_rule_json TEXT NOT NULL CHECK(json_valid(recovery_rule_json)),"
        "last_event_at TEXT NOT NULL,PRIMARY KEY(user_id,period,task_key))"
    )
    uow.execute("CREATE INDEX IF NOT EXISTS idx_daily_history_period ON daily_task_history(period,user_id)")
    uow.execute(
        "CREATE TABLE IF NOT EXISTS daily_history_projection_receipts("
        "source_key TEXT NOT NULL,source_operation_id TEXT NOT NULL,user_id TEXT NOT NULL,"
        "period TEXT NOT NULL,schema_version INTEGER NOT NULL CHECK(schema_version=1),"
        "payload_digest TEXT NOT NULL,project_keys TEXT NOT NULL CHECK(json_valid(project_keys)),"
        "applied_at TEXT NOT NULL,PRIMARY KEY(source_key,source_operation_id,user_id))"
    )
    # The existing period archive captures direct and attached writers. Keep
    # factual progress in step with it without inventing historical eligibility.
    for task_key in ("daily_work", "daily_sect_task_complete", "daily_map_mission_complete"):
        raw_progress = f"json_extract(NEW.progress_json,'$.{task_key}')"
        fact_progress = (
            "CASE WHEN json_valid(NEW.progress_json) THEN CASE "
            "WHEN json_type(NEW.progress_json)='object' AND "
            f"(json_type(NEW.progress_json,'$.{task_key}') IS NULL OR "
            f"json_type(NEW.progress_json,'$.{task_key}')='integer') AND COALESCE({raw_progress},0)>=0 "
            f"THEN MIN(target,COALESCE({raw_progress},0)) END END"
        )
        fact_claimed = (
            "CASE WHEN json_valid(NEW.claimed_json) THEN CASE "
            "WHEN json_type(NEW.claimed_json)='array' AND NOT EXISTS("
            "SELECT 1 FROM json_each(NEW.claimed_json) WHERE type<>'text') "
            f"THEN EXISTS(SELECT 1 FROM json_each(NEW.claimed_json) WHERE value='{task_key}') END END"
        )
        progress = f"CASE WHEN ({fact_progress}) IS NULL THEN progress ELSE MAX(COALESCE(progress,0),({fact_progress})) END"
        claimed = f"CASE WHEN ({fact_claimed}) IS NULL THEN claimed ELSE MAX(COALESCE(claimed,0),({fact_claimed})) END"
        for action in ("INSERT", "UPDATE"):
            uow.execute(
                f"CREATE TRIGGER IF NOT EXISTS daily_evidence_{task_key}_{action.lower()} "
                f"AFTER {action} ON task_period_history WHEN NEW.cycle='daily' BEGIN "
                f"UPDATE daily_task_history SET progress=({progress}),claimed=({claimed}),"
                "snapshot_revision=snapshot_revision+1 "
                f"WHERE user_id=NEW.user_id AND period=NEW.period AND task_key='{task_key}' "
                f"AND (progress IS NOT ({progress}) OR claimed IS NOT ({claimed})); END"
            )


__all__ = [
    "apply_tasks",
    "apply_task_progress",
    "apply_task_claim",
    "apply_task_claim_recovery",
    "apply_task_claim_player",
    "apply_task_history",
    "apply_daily_task_evidence",
]
