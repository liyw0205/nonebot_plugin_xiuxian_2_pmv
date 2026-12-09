from ...infrastructure.database import DatabaseUnitOfWork


def apply_cooperative_trials(uow: DatabaseUnitOfWork):
    uow.execute("""CREATE TABLE IF NOT EXISTS cooperative_trials(
        trial_id TEXT PRIMARY KEY, team_id TEXT NOT NULL, namespace TEXT NOT NULL, scene TEXT NOT NULL,
        host_user_id TEXT NOT NULL, version INTEGER NOT NULL CHECK(version>=0), rule_version INTEGER NOT NULL,
        status TEXT NOT NULL CHECK(status IN ('preparing','ready','voting','battling','settling','cleared','failed','aborted')),
        stage INTEGER NOT NULL CHECK(stage BETWEEN 0 AND 3), seed TEXT NOT NULL,
        snapshot_json TEXT NOT NULL CHECK(json_valid(snapshot_json)), deadline REAL NOT NULL,
        lease_token TEXT NOT NULL DEFAULT '', lease_until REAL NOT NULL DEFAULT 0,
        last_error TEXT NOT NULL DEFAULT '', created_at REAL NOT NULL)""")
    uow.execute("CREATE UNIQUE INDEX IF NOT EXISTS cooperative_team_active ON cooperative_trials(team_id) WHERE status NOT IN ('cleared','failed','aborted')")
    uow.execute("CREATE INDEX IF NOT EXISTS cooperative_due ON cooperative_trials(status,deadline)")
    uow.execute("""CREATE TABLE IF NOT EXISTS cooperative_members(
        trial_id TEXT NOT NULL REFERENCES cooperative_trials(trial_id), user_id TEXT NOT NULL,
        display_name TEXT NOT NULL, level TEXT NOT NULL, role TEXT NOT NULL CHECK(role IN ('','破阵','护持','辅灵')),
        ready INTEGER NOT NULL CHECK(ready IN (0,1)), status TEXT NOT NULL CHECK(status IN ('joined','withdrawn')),
        joined_order INTEGER NOT NULL CHECK(joined_order>=0), active INTEGER NOT NULL CHECK(active IN (0,1)),
        pending_withdrawal INTEGER NOT NULL DEFAULT 0 CHECK(pending_withdrawal IN (0,1)),
        temporary_state_json TEXT NOT NULL CHECK(json_valid(temporary_state_json)), PRIMARY KEY(trial_id,user_id))""")
    uow.execute("CREATE UNIQUE INDEX IF NOT EXISTS cooperative_user_active ON cooperative_members(user_id) WHERE active=1")
    uow.execute("CREATE INDEX IF NOT EXISTS cooperative_user_history ON cooperative_members(user_id,trial_id)")
    uow.execute("""CREATE TABLE IF NOT EXISTS cooperative_votes(
        trial_id TEXT NOT NULL REFERENCES cooperative_trials(trial_id), stage INTEGER NOT NULL CHECK(stage BETWEEN 1 AND 3),
        user_id TEXT NOT NULL, choice TEXT NOT NULL, updated_at REAL NOT NULL, PRIMARY KEY(trial_id,stage,user_id))""")
    uow.execute("""CREATE TABLE IF NOT EXISTS cooperative_daily_entries(
        user_id TEXT NOT NULL, day_key TEXT NOT NULL, trial_id TEXT NOT NULL REFERENCES cooperative_trials(trial_id),
        entry_operation TEXT NOT NULL, cost TEXT NOT NULL, status TEXT NOT NULL CHECK(status='entered'), PRIMARY KEY(user_id,day_key))""")
    uow.execute("""CREATE TABLE IF NOT EXISTS cooperative_stage_results(
        trial_id TEXT NOT NULL REFERENCES cooperative_trials(trial_id), stage INTEGER NOT NULL CHECK(stage BETWEEN 1 AND 3),
        plan_hash TEXT NOT NULL, decision TEXT NOT NULL, plan_json TEXT NOT NULL CHECK(json_valid(plan_json)),
        result_json TEXT CHECK(result_json IS NULL OR json_valid(result_json)), committed_at REAL,
        PRIMARY KEY(trial_id,stage))""")
    uow.execute("""CREATE TABLE IF NOT EXISTS cooperative_settlements(
        trial_id TEXT PRIMARY KEY REFERENCES cooperative_trials(trial_id), reward_plan_json TEXT NOT NULL CHECK(json_valid(reward_plan_json)),
        status TEXT NOT NULL CHECK(status IN ('prepared','completed')), result_json TEXT CHECK(result_json IS NULL OR json_valid(result_json)), committed_at REAL)""")
    uow.execute("""CREATE TABLE IF NOT EXISTS cooperative_operations(
        operation_id TEXT PRIMARY KEY, payload TEXT NOT NULL CHECK(json_valid(payload)),
        result_json TEXT NOT NULL CHECK(json_valid(result_json)))""")
