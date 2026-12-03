from __future__ import annotations

from pathlib import Path
from typing import Callable

from ...infrastructure.database import DatabaseUnitOfWork


class DufangSharingPreferencesSqlRepository:
    def __init__(self, player_database: str | Path) -> None:
        self.player_database = Path(player_database)

    @staticmethod
    def _schema_ready(uow: DatabaseUnitOfWork) -> bool:
        columns = {
            str(row[1]).casefold()
            for row in uow.execute('PRAGMA table_info("dufang_sharing_preferences")').fetchall()
        }
        return {"user_id", "enabled_at"}.issubset(columns)

    def enabled(self, user_id: str) -> bool | None:
        user_id = str(user_id).strip()
        if not user_id or not self.player_database.is_file():
            return None
        with DatabaseUnitOfWork(self.player_database, read_only=True) as uow:
            if not self._schema_ready(uow):
                return None
            row = uow.query_one(
                "SELECT 1 AS enabled FROM dufang_sharing_preferences WHERE user_id=?",
                (user_id,),
            )
        return row is not None

    def enabled_users(self, excluding_user_id: str = "") -> tuple[str, ...] | None:
        if not self.player_database.is_file():
            return None
        excluded = str(excluding_user_id).strip()
        with DatabaseUnitOfWork(self.player_database, read_only=True) as uow:
            if not self._schema_ready(uow):
                return None
            rows = uow.query_all(
                "SELECT user_id FROM dufang_sharing_preferences "
                "WHERE user_id<>? ORDER BY user_id",
                (excluded,),
            )
        return tuple(str(row["user_id"]) for row in rows)

    def sample_enabled_users(
        self, excluding_user_id: str, count: int, *, sample: Callable[[range, int], list[int]],
    ) -> list[str] | None:
        if not self.player_database.is_file():
            return None
        excluded = str(excluding_user_id)
        with DatabaseUnitOfWork(self.player_database, read_only=True) as uow:
            if not self._schema_ready(uow):
                return None
            predicate = "FROM dufang_sharing_preferences WHERE user_id<>'' AND user_id<>?"
            total = int(uow.query_one("SELECT COUNT(*) AS total " + predicate, (excluded,))["total"])
            if not total:
                return []
            # Sampling positions preserves the legacy sorted-list draw and RNG state.
            offsets = sample(range(total), min(count, total))
            return [
                str(uow.query_one(
                    "SELECT user_id " + predicate + " ORDER BY user_id LIMIT 1 OFFSET ?",
                    (excluded, offset),
                )["user_id"])
                for offset in offsets
            ]

    def set_enabled(self, user_id: str, enabled: bool, updated_at: str) -> bool | None:
        user_id, updated_at = str(user_id).strip(), str(updated_at).strip()
        if not user_id or not updated_at or not self.player_database.is_file():
            return None
        with DatabaseUnitOfWork(self.player_database, immediate=True) as uow:
            if not self._schema_ready(uow):
                return None
            if enabled:
                changed = uow.execute(
                    "INSERT OR IGNORE INTO dufang_sharing_preferences(user_id,enabled_at) VALUES(?,?)",
                    (user_id, updated_at),
                ).rowcount
            else:
                changed = uow.execute(
                    "DELETE FROM dufang_sharing_preferences WHERE user_id=?",
                    (user_id,),
                ).rowcount
        return changed == 1


__all__ = ["DufangSharingPreferencesSqlRepository"]
