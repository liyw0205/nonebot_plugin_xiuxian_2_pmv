from ...infrastructure.database import DatabaseUnitOfWork


def apply_daily_claims(uow: DatabaseUnitOfWork) -> None:
    uow.execute(
        "CREATE TABLE IF NOT EXISTS daily_claim_batches("
        "operation_id TEXT PRIMARY KEY,namespace TEXT NOT NULL,user_id TEXT NOT NULL,"
        "scope TEXT NOT NULL,request_json TEXT NOT NULL CHECK(json_valid(request_json)),"
        "plan_json TEXT NOT NULL CHECK(json_valid(plan_json)),"
        "status TEXT NOT NULL CHECK(status IN ('prepared','running','completed','partial','retryable')),"
        "lease_token TEXT NOT NULL DEFAULT '',lease_until REAL NOT NULL DEFAULT 0,"
        "created_at REAL NOT NULL,updated_at REAL NOT NULL)"
    )
    uow.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_daily_claim_active_actor "
        "ON daily_claim_batches(user_id) WHERE status IN ('prepared','running','retryable')"
    )
    uow.execute(
        "CREATE INDEX IF NOT EXISTS idx_daily_claim_recovery "
        "ON daily_claim_batches(status,lease_until,updated_at)"
    )
    uow.execute(
        "CREATE INDEX IF NOT EXISTS idx_daily_claim_history "
        "ON daily_claim_batches(namespace,user_id,created_at DESC,operation_id)"
    )
    uow.execute(
        "CREATE TABLE IF NOT EXISTS daily_claim_steps("
        "operation_id TEXT NOT NULL REFERENCES daily_claim_batches(operation_id),"
        "source_key TEXT NOT NULL,instance_key TEXT NOT NULL,ordinal INTEGER NOT NULL,"
        "child_operation_id TEXT NOT NULL UNIQUE,"
        "status TEXT NOT NULL DEFAULT 'pending' "
        "CHECK(status IN ('pending','applied','already_claimed','rejected','retryable')),"
        "result_json TEXT NOT NULL DEFAULT '{}' CHECK(json_valid(result_json)),"
        "reason TEXT NOT NULL DEFAULT '',subject TEXT NOT NULL DEFAULT '',"
        "attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts>=0),updated_at REAL NOT NULL,"
        "PRIMARY KEY(operation_id,source_key,instance_key),UNIQUE(operation_id,ordinal))"
    )


def apply_daily_prepare_failures(uow: DatabaseUnitOfWork) -> None:
    columns = {row["name"] for row in uow.query_all("PRAGMA table_info(daily_claim_batches)")}
    if "prepare_failures_json" not in columns:
        uow.execute(
            "ALTER TABLE daily_claim_batches ADD COLUMN prepare_failures_json TEXT NOT NULL "
            "DEFAULT '[]' CHECK(json_valid(prepare_failures_json))"
        )


def apply_daily_recovery(uow: DatabaseUnitOfWork) -> None:
    def money(name):
        return (f"{name} TEXT NOT NULL CHECK(length({name}) BETWEEN 1 AND 1024 AND "
                f"{name} NOT GLOB '*[^0-9]*' AND ({name}='0' OR substr({name},1,1)<>'0'))")

    uow.execute(
        "CREATE TABLE IF NOT EXISTS daily_recovery_previews("
        "user_id TEXT PRIMARY KEY,namespace TEXT NOT NULL,token TEXT NOT NULL UNIQUE "
        "CHECK(length(token)=32 AND token NOT GLOB '*[^0-9a-f]*'),period TEXT NOT NULL,"
        "rules_fingerprint TEXT NOT NULL,projects_json TEXT NOT NULL CHECK(json_valid(projects_json)),"
        + money("cost_text") + "," + money("reward_text") + ","
        "failures_json TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(failures_json)),"
        "state TEXT NOT NULL CHECK(state IN ('available','confirming','consumed','cancelled')),"
        "operation_id TEXT NOT NULL DEFAULT '',expires_at INTEGER NOT NULL,created_at INTEGER NOT NULL)"
    )
    uow.execute("CREATE INDEX IF NOT EXISTS idx_daily_recovery_preview_expiry ON daily_recovery_previews(expires_at)")
    uow.execute(
        "CREATE TABLE IF NOT EXISTS daily_recovery_operations("
        "operation_id TEXT PRIMARY KEY,user_id TEXT NOT NULL,namespace TEXT NOT NULL,preview_token TEXT NOT NULL UNIQUE,"
        "period TEXT NOT NULL,plan_json TEXT NOT NULL CHECK(json_valid(plan_json)),"
        "state TEXT NOT NULL CHECK(state IN ('prepared','reserved','financial_applied','completed','rejected')),"
        + money("cost_text") + "," + money("reward_text") + ","
        "result_json TEXT NOT NULL DEFAULT '{}' CHECK(json_valid(result_json)),"
        "reason TEXT NOT NULL DEFAULT '',subject TEXT NOT NULL DEFAULT '',last_error TEXT NOT NULL DEFAULT '',"
        "release_pending INTEGER NOT NULL DEFAULT 0 CHECK(release_pending IN (0,1) AND (release_pending=0 OR state='rejected')),"
        "lease_token TEXT NOT NULL DEFAULT '',lease_until INTEGER NOT NULL DEFAULT 0,"
        "next_retry_at INTEGER NOT NULL DEFAULT 0,attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts>=0),"
        "created_at INTEGER NOT NULL,updated_at INTEGER NOT NULL)"
    )
    uow.execute("CREATE UNIQUE INDEX IF NOT EXISTS idx_daily_recovery_active_actor ON daily_recovery_operations(user_id) "
                "WHERE state IN ('prepared','reserved','financial_applied') OR (state='rejected' AND release_pending=1)")
    uow.execute("CREATE INDEX IF NOT EXISTS idx_daily_recovery_pending ON daily_recovery_operations(next_retry_at,operation_id) "
                "WHERE state IN ('prepared','reserved','financial_applied') OR (state='rejected' AND release_pending=1)")
    uow.execute("CREATE INDEX IF NOT EXISTS idx_daily_recovery_history "
                "ON daily_recovery_operations(user_id,namespace,updated_at DESC,operation_id)")
