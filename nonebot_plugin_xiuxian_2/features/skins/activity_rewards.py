"""Activity and collection reward sources for the skin system.

All grants go through ``SkinApplication.grant_skin`` or the repository unlock
helper with deterministic operation IDs so repeated syncs never duplicate
unlocks.  Activity sign-in counts are read-only from ``game_db``; theme
collection unlocks only need the player's already-owned skins in ``player_db``.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from ...infrastructure.database import DatabaseUnitOfWork
from ...paths import get_paths
from .data import load_skins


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
    """Grant sign-in milestone skins (7 days by default, configurable in JSON)."""
    user_id = str(user_id).strip()
    if not user_id:
        return ()
    path = get_paths().game_db if game_database is None else game_database
    days = activity_sign_in_days(path, user_id)
    if days < ACTIVITY_SIGN_IN_TARGET:
        return ()
    state = application.get_state(user_id)
    if state.get("schema_missing"):
        return ()
    owned = set(state.get("owned", ()))
    granted: list[int] = []
    for skin in application.catalog():
        target = skin.activity_sign_in_days or (
            ACTIVITY_SIGN_IN_TARGET if skin.id == ACTIVITY_SIGN_IN_SKIN_ID else 0
        )
        if target <= 0 or days < target or skin.id in owned:
            continue
        result = application.grant_skin(
            operation_id=f"skin-activity-signin{target}:{user_id}:{skin.id}",
            user_id=user_id,
            skin_ref=skin.id,
            source=f"activity:sign_in_{target}",
        )
        if result.status in {"applied", "already_owned", "duplicate"}:
            granted.append(skin.id)
    return tuple(granted)


def sync_collection_rewards(application: Any, user_id: str) -> tuple[int, ...]:
    """Grant theme skins once every declared ``members`` single skin is owned."""
    user_id = str(user_id).strip()
    if not user_id:
        return ()
    catalog = application.catalog()
    by_id = {skin.id: skin for skin in catalog}
    state = application.get_state(user_id)
    if state.get("schema_missing"):
        return ()
    owned = set(state.get("owned", ()))
    granted: list[int] = []
    for skin in catalog:
        if skin.kind != "theme" or not skin.members or skin.id in owned:
            continue
        if not all(member in by_id and member in owned for member in skin.members):
            continue
        result = application.grant_skin(
            operation_id=f"skin-collection:{user_id}:{skin.id}",
            user_id=user_id,
            skin_ref=skin.id,
            source=f"collection:{skin.series or skin.name}",
        )
        if result.status in {"applied", "already_owned", "duplicate"}:
            granted.append(skin.id)
            owned.add(skin.id)
    return tuple(granted)


__all__ = [
    "ACTIVITY_SIGN_IN_SKIN_ID",
    "ACTIVITY_SIGN_IN_TARGET",
    "activity_sign_in_days",
    "sync_activity_rewards",
    "sync_collection_rewards",
]
