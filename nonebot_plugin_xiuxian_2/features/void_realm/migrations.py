"""Startup migration for isolated gameplay tables in the game database."""

from ...infrastructure.database import Migration


def apply_schema(uow):
    statements = (
        "CREATE TABLE IF NOT EXISTS void_realm_runs (run_id TEXT PRIMARY KEY, owner TEXT NOT NULL, version INTEGER NOT NULL CHECK(version>0), state_json TEXT NOT NULL CHECK(json_valid(state_json)), created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL)",
        "CREATE UNIQUE INDEX IF NOT EXISTS void_realm_one_active_run ON void_realm_runs(owner) WHERE json_extract(state_json,'$.phase')<>'terminal'",
        "CREATE INDEX IF NOT EXISTS void_realm_owner_records ON void_realm_runs(owner,updated_at DESC)",
        "CREATE TABLE IF NOT EXISTS void_realm_catalog (owner TEXT NOT NULL, kind TEXT NOT NULL, definition TEXT NOT NULL, rank INTEGER NOT NULL CHECK(rank BETWEEN 1 AND 5), first_run TEXT NOT NULL, first_operation TEXT NOT NULL, highest_operation TEXT NOT NULL, PRIMARY KEY(owner,kind,definition))",
        "CREATE TABLE IF NOT EXISTS void_realm_operations (owner TEXT NOT NULL, operation TEXT NOT NULL, request_hash TEXT NOT NULL, request_json TEXT NOT NULL CHECK(json_valid(request_json)), result_json TEXT NOT NULL CHECK(json_valid(result_json)), created_at INTEGER NOT NULL, PRIMARY KEY(owner,operation))",
        "CREATE TABLE IF NOT EXISTS void_realm_profiles (owner TEXT PRIMARY KEY, display_title TEXT NOT NULL DEFAULT '')",
        "CREATE TABLE IF NOT EXISTS void_realm_builds (owner TEXT PRIMARY KEY, version INTEGER NOT NULL CHECK(version>0), build_json TEXT NOT NULL CHECK(json_valid(build_json)))",
        "CREATE TABLE IF NOT EXISTS void_realm_invites (invite_id TEXT PRIMARY KEY, inviter TEXT NOT NULL, target TEXT NOT NULL, version INTEGER NOT NULL CHECK(version>0), expires_at INTEGER NOT NULL, state_json TEXT NOT NULL CHECK(json_valid(state_json)))",
        "CREATE INDEX IF NOT EXISTS void_realm_incoming_invites ON void_realm_invites(target,expires_at)",
        "CREATE TABLE IF NOT EXISTS void_realm_matches (match_id TEXT PRIMARY KEY, version INTEGER NOT NULL CHECK(version>0), state_json TEXT NOT NULL CHECK(json_valid(state_json)), updated_at INTEGER NOT NULL)",
        "CREATE TABLE IF NOT EXISTS void_realm_pvp_active (owner TEXT PRIMARY KEY, match_id TEXT NOT NULL REFERENCES void_realm_matches(match_id))",
    )
    for statement in statements:
        uow.execute(statement)


MIGRATION = Migration("feature.void_realm.001", "Void realm independent runs and catalog", apply_schema)
