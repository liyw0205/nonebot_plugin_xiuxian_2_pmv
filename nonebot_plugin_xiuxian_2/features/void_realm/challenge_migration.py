"""Daily challenge ownership, eligibility and compact terminal summaries."""

from ...infrastructure.database import Migration


def apply_challenge_schema(unit):
    statements = (
        "CREATE TABLE IF NOT EXISTS void_realm_challenges("
        "namespace TEXT NOT NULL,day_key TEXT NOT NULL,challenge_id TEXT NOT NULL UNIQUE,"
        "challenge_version TEXT NOT NULL,seed TEXT NOT NULL CHECK(length(seed)>0),identity TEXT NOT NULL,"
        "content_version TEXT NOT NULL,rules_version TEXT NOT NULL,map_profile TEXT NOT NULL,"
        "initial_json TEXT NOT NULL CHECK(json_valid(initial_json)),start_at INTEGER NOT NULL,"
        "close_at INTEGER NOT NULL,finish_deadline INTEGER NOT NULL,definition_hash TEXT NOT NULL,"
        "CHECK(start_at<close_at AND close_at<=finish_deadline),PRIMARY KEY(namespace,day_key))",
        "CREATE TABLE IF NOT EXISTS void_realm_challenge_entries("
        "owner TEXT NOT NULL,day_key TEXT NOT NULL,run_id TEXT NOT NULL UNIQUE,challenge_id TEXT NOT NULL,"
        "difficulty TEXT NOT NULL CHECK(difficulty IN ('normal','hard')),"
        "status TEXT NOT NULL CHECK(status IN ('active','clear','defeated','finished_with_skips','abandoned','expired')),"
        "finish_deadline INTEGER NOT NULL,started_at INTEGER NOT NULL,finished_at INTEGER,"
        "CHECK(started_at<finish_deadline),CHECK((status='active' AND finished_at IS NULL) OR (status<>'active' AND finished_at IS NOT NULL)),PRIMARY KEY(owner,day_key))",
        "CREATE INDEX IF NOT EXISTS void_daily_expiration ON void_realm_challenge_entries(status,finish_deadline,run_id)",
        "CREATE TABLE IF NOT EXISTS void_realm_challenge_results("
        "run_id TEXT PRIMARY KEY,owner TEXT NOT NULL,namespace TEXT NOT NULL,day_key TEXT NOT NULL,"
        "challenge_id TEXT NOT NULL,difficulty TEXT NOT NULL CHECK(difficulty IN ('normal','hard')),"
        "score INTEGER CHECK(score IS NULL OR score>=0),full_clear INTEGER NOT NULL CHECK(full_clear IN (0,1)),"
        "eligible_score INTEGER NOT NULL CHECK(eligible_score IN (0,1)),resolved_nodes INTEGER NOT NULL CHECK(resolved_nodes BETWEEN 0 AND 30),"
        "result TEXT NOT NULL CHECK(result IN ('clear','finished_with_skips','abandoned','expired','loss','draw','mutual_death','erosion_loss')),"
        "content_version TEXT NOT NULL,rules_version TEXT NOT NULL,map_profile TEXT NOT NULL,"
        "challenge_version TEXT NOT NULL,finished_at INTEGER NOT NULL,"
        "CHECK(eligible_score=0 OR (score IS NOT NULL AND result IN ('clear','loss','draw','mutual_death','erosion_loss'))),"
        "CHECK(full_clear=0 OR (result='clear' AND resolved_nodes=30)),UNIQUE(owner,day_key))",
        "CREATE INDEX IF NOT EXISTS void_daily_ranking ON void_realm_challenge_results(namespace,day_key,difficulty,eligible_score,score DESC,owner)",
        "CREATE INDEX IF NOT EXISTS void_daily_weekly ON void_realm_challenge_results(owner,day_key,full_clear)",
    )
    for statement in statements:
        unit.execute(statement)


MIGRATION = Migration("feature.void_realm.004", "Void realm daily challenge definitions and results", apply_challenge_schema)
