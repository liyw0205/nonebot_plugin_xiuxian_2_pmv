"""Indexes for live owner lists and versioned realm score partitions."""

from ...infrastructure.database import Migration


def apply_read_indexes(uow):
    pending = "json_extract(state_json,'$.phase') IN ('invited','accepted')"
    finished = "json_extract(state_json,'$.result')<>''"
    for role in ("inviter", "target"):
        uow.execute(f"CREATE INDEX IF NOT EXISTS void_realm_pending_{role} ON void_realm_invites({role},expires_at DESC) WHERE {pending}")
    for side in (0, 1):
        uow.execute(f"CREATE INDEX IF NOT EXISTS void_realm_finished_owner_{side} ON void_realm_matches(json_extract(state_json,'$.owners[{side}]'),updated_at DESC,match_id) WHERE {finished}")
    dimensions = ("content_version", "rules_version", "map_profile", "difficulty", "identity", "risk_stages")
    keys = ",".join(f"json_extract(state_json,'$.summary.{key}')" for key in dimensions)
    uow.execute("CREATE INDEX IF NOT EXISTS void_realm_score_partition ON void_realm_runs(" + keys +
                ",owner,CAST(json_extract(state_json,'$.summary.score') AS INTEGER)) "
                "WHERE json_extract(state_json,'$.phase')='terminal' AND json_extract(state_json,'$.summary.score') IS NOT NULL")


MIGRATION = Migration("feature.void_realm.003", "Void realm live read indexes", apply_read_indexes)
