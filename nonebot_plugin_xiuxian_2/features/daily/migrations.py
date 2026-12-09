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
