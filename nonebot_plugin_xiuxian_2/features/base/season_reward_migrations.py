from .season_reward_domain import SOURCE_MONTH_SQL


def apply_season_rewards_game(uow):
    statements = (
        "CREATE TABLE IF NOT EXISTS season_participation_days(user_id TEXT NOT NULL,period_key TEXT NOT NULL,"
        "rank_type TEXT NOT NULL,day_key TEXT NOT NULL,first_event_id TEXT NOT NULL,occurred_at TEXT NOT NULL,"
        "PRIMARY KEY(user_id,period_key,rank_type,day_key))",
        "CREATE TABLE IF NOT EXISTS season_reward_cycles(period_key TEXT PRIMARY KEY,state TEXT NOT NULL,"
        "rules_json TEXT NOT NULL,snapshot_id TEXT NOT NULL,cursor_json TEXT NOT NULL DEFAULT '{}',"
        "freeze_at REAL,sealed_at REAL,expire_at REAL,failure_reason TEXT NOT NULL DEFAULT '',"
        "retry_count INTEGER NOT NULL DEFAULT 0,next_attempt_at REAL NOT NULL DEFAULT 0)",
        "CREATE INDEX IF NOT EXISTS season_cycles_pending ON season_reward_cycles(state,period_key)",
        "CREATE TABLE IF NOT EXISTS season_rank_snapshots(snapshot_id TEXT NOT NULL,rank_type TEXT NOT NULL,"
        "user_id TEXT NOT NULL,score_text TEXT NOT NULL,rank INTEGER NOT NULL,active_days INTEGER NOT NULL,"
        "eligible INTEGER NOT NULL,reward_key TEXT NOT NULL,PRIMARY KEY(snapshot_id,rank_type,user_id))",
        "CREATE INDEX IF NOT EXISTS season_snapshot_rank ON season_rank_snapshots(snapshot_id,rank_type,rank,user_id)",
        "CREATE TABLE IF NOT EXISTS season_late_events(event_id TEXT PRIMARY KEY,period_key TEXT NOT NULL,"
        "rank_type TEXT NOT NULL,user_id TEXT NOT NULL,payload_json TEXT NOT NULL,applied_to_history INTEGER NOT NULL DEFAULT 0)",
        "CREATE INDEX IF NOT EXISTS season_late_pending ON season_late_events(applied_to_history,period_key)",
        "CREATE TABLE IF NOT EXISTS season_reward_claims(user_id TEXT NOT NULL,period_key TEXT NOT NULL,"
        "rank_type TEXT NOT NULL,operation_id TEXT NOT NULL UNIQUE,snapshot_id TEXT NOT NULL,reward_key TEXT NOT NULL,"
        "rank INTEGER NOT NULL,status TEXT NOT NULL,result_json TEXT,claimed_at REAL,"
        "PRIMARY KEY(user_id,period_key,rank_type))",
        "CREATE INDEX IF NOT EXISTS season_claim_history ON season_reward_claims(user_id,period_key DESC,rank_type)",
        "CREATE INDEX IF NOT EXISTS season_claim_pending ON season_reward_claims(status,operation_id)",
        "CREATE TABLE IF NOT EXISTS season_reward_requests(operation_id TEXT PRIMARY KEY,period_key TEXT NOT NULL)",
        "CREATE INDEX IF NOT EXISTS season_reward_source_order ON season_rank("
        "period_key,rank_type,xiuxian_int_sort_key_compact(score) DESC,user_id) "
        "WHERE mode='monthly' AND sect_id=0 AND user_id<>''",
        f"CREATE INDEX IF NOT EXISTS season_outbox_month ON domain_outbox(event_type,status,({SOURCE_MONTH_SQL}))",
    )
    for sql in statements:
        uow.execute(sql)


def apply_season_rewards_player(uow):
    uow.execute("CREATE TABLE IF NOT EXISTS season_title_sources(user_id TEXT NOT NULL,period_key TEXT NOT NULL,"
                "rank_type TEXT NOT NULL,operation_id TEXT NOT NULL,title_id TEXT NOT NULL,snapshot_id TEXT NOT NULL,"
                "applied_at REAL NOT NULL,PRIMARY KEY(user_id,period_key,rank_type))")
