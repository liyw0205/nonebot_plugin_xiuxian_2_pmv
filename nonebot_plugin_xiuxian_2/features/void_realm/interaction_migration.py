"""Add bounded pending confirmations without changing the original migration."""

from ...infrastructure.database import Migration


def apply_interaction_schema(uow):
    uow.execute("CREATE TABLE IF NOT EXISTS void_realm_previews (owner TEXT PRIMARY KEY, scene TEXT NOT NULL, context_json TEXT NOT NULL CHECK(json_valid(context_json)), expires_at INTEGER NOT NULL)")
    uow.execute("CREATE INDEX IF NOT EXISTS void_realm_preview_expiry ON void_realm_previews(expires_at)")


MIGRATION = Migration("feature.void_realm.002", "Void realm pending confirmations", apply_interaction_schema)
