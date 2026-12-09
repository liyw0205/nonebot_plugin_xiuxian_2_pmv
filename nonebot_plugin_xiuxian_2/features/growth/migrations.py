from ...infrastructure.database import OperationLedger, OutboxStore


def apply_growth_player(unit):
    unit.execute("CREATE TABLE IF NOT EXISTS growth_profiles(user_id TEXT PRIMARY KEY,namespace TEXT NOT NULL,"
                 "initialize_operation_id TEXT NOT NULL,initialized_at TEXT NOT NULL,definition_version TEXT NOT NULL,"
                 "history_state_json TEXT NOT NULL,source_watermarks_json TEXT NOT NULL)")
    unit.execute("CREATE TABLE IF NOT EXISTS growth_progress(user_id TEXT NOT NULL,goal_key TEXT NOT NULL,"
                 "amount INTEGER NOT NULL CHECK(amount>=0 AND amount<=30),completed_at TEXT,source_event_id TEXT,"
                 "PRIMARY KEY(user_id,goal_key))")
    unit.execute("CREATE TABLE IF NOT EXISTS growth_events(user_id TEXT NOT NULL,source_operation_id TEXT NOT NULL,"
                 "goal_key TEXT NOT NULL,source_event_id TEXT NOT NULL,amount INTEGER NOT NULL CHECK(amount>0 AND amount<=30),"
                 "occurred_at TEXT NOT NULL,PRIMARY KEY(user_id,source_operation_id,goal_key))")
    OperationLedger().ensure_schema(unit)


def apply_growth_game(unit):
    OperationLedger().ensure_schema(unit)
    OutboxStore().ensure_schema(unit)
    unit.execute("CREATE TABLE IF NOT EXISTS growth_claims(user_id TEXT NOT NULL,goal_key TEXT NOT NULL,"
                 "operation_id TEXT NOT NULL UNIQUE,definition_version TEXT NOT NULL,reward_json TEXT NOT NULL,"
                 "status TEXT NOT NULL CHECK(status='applied'),result_json TEXT NOT NULL,claimed_at TEXT NOT NULL,"
                 "PRIMARY KEY(user_id,goal_key))")
    unit.execute("CREATE TABLE IF NOT EXISTS growth_claim_plans(operation_id TEXT PRIMARY KEY,namespace TEXT NOT NULL,"
                 "user_id TEXT NOT NULL,goal_key TEXT NOT NULL,definition_version TEXT NOT NULL,reward_text TEXT NOT NULL)")
    # This is a small reference queue, not a second copy of gameplay payloads.
    unit.execute("CREATE TABLE IF NOT EXISTS growth_source_events(sequence INTEGER PRIMARY KEY AUTOINCREMENT,"
                 "event_id TEXT NOT NULL UNIQUE,user_id TEXT NOT NULL,status TEXT NOT NULL DEFAULT 'pending' "
                 "CHECK(status IN ('pending','done','invalid')),retry_at REAL NOT NULL DEFAULT 0,last_error TEXT NOT NULL DEFAULT '')")
    unit.execute("CREATE INDEX IF NOT EXISTS idx_growth_sources_pending ON growth_source_events(status,retry_at,sequence)")
    unit.execute("CREATE INDEX IF NOT EXISTS idx_growth_sources_user ON growth_source_events(user_id,sequence)")
    unit.execute("CREATE TRIGGER IF NOT EXISTS growth_original_sources AFTER INSERT ON domain_outbox "
                 "WHEN NEW.event_type IN ('sign_in.effects','buff.closing.effects','growth.projection') "
                 "OR (NEW.event_type='game_event.projection' AND json_valid(NEW.payload_json) AND "
                 "json_extract(NEW.payload_json,'$.event_key') IN ('sign_in','work_complete','boss_attack',"
                 "'map_mission_complete','sect_task_complete','dungeon_clear','cultivation_minute',"
                 "'out_closing_minute','xu_out_closing_minute')) "
                 "BEGIN INSERT INTO growth_source_events(event_id,user_id) VALUES(NEW.event_id,NEW.aggregate_id); END")
