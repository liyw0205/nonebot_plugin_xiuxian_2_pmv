"""Activity reward sources for the skin system.

Skin unlocks are granted through ``SkinApplication.grant_skin`` so activity
callers share the same idempotent unlock ledger as admin gifts.  The built-in
activity source rewards players who finish seven successful festival sign-ins;
``activity_sign_log`` lives in ``game_db`` while unlocks live in ``player_db``,
so we only read the settled activity sign-in count and never write activity
tables from the skin slice.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from ...infrastructure.database import DatabaseUnitOfWork
from ...paths import get_paths


ACTIVITY_SIGN_IN_SKIN_ID = 31006
ACTIVITY_SIGN_IN_TARGET = 7


def activity_sign_in_days(database: str | Path, user_id: str) -> int:
    """Count settled activity sign-in days for one player."""
    path = Path(database)
    if not path.is_file():
        return 0
    with DatabaseUnitOfWork(path, read_only=True) as uow:
        exists = uow.query_one(
            "SELECT 1 AS present FROM sqlite_master WHERE type='table' AND name='activity_sign_log'"
        )
        if exists is None:
            return 0
        row = uow.query_one(
            "SELECT COUNT(*) AS total FROM activity_sign_log "
            "WHERE user_id=? AND reward_status='success'",
            (str(user_id),),
        )
    return int((row or {}).get("total") or 0)


def sync_activity_rewards(
    application: Any,
    user_id: str,
    *,
    game_database: str | Path | None = None,
) -> tuple[int, ...]:
    """Grant the sign-in milestone skin once it has been earned."""
    user_id = str(user_id).strip()
    if not user_id:
        return ()
    path = get_paths().game_db if game_database is None else game_database
    if activity_sign_in_days(path, user_id) < ACTIVITY_SIGN_IN_TARGET:
        return ()
    state = application.get_state(user_id)
    if state.get("schema_missing") or ACTIVITY_SIGN_IN_SKIN_ID in state.get("owned", ()):
        return ()
    result = application.grant_skin(
        operation_id=f"skin-activity-signin7:{user_id}:{ACTIVITY_SIGN_IN_SKIN_ID}",
        user_id=user_id,
        skin_ref=ACTIVITY_SIGN_IN_SKIN_ID,
        source="activity:sign_in_7",
    )
    if result.status in {"applied", "already_owned", "duplicate"}:
        return (ACTIVITY_SIGN_IN_SKIN_ID,)
    return ()


__all__ = [
    "ACTIVITY_SIGN_IN_SKIN_ID",
    "ACTIVITY_SIGN_IN_TARGET",
    "activity_sign_in_days",
    "sync_activity_rewards",
]
