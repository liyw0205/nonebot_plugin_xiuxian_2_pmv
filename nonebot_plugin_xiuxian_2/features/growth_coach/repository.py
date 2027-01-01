"""Read-only queries used by the growth coach."""

from pathlib import Path

from ...infrastructure.database import DatabaseUnitOfWork


class GrowthCoachReadRepository:
    def __init__(self, game_database: str | Path, player_database: str | Path) -> None:
        self.game_database = Path(game_database)
        self.player_database = Path(player_database)

    def read_profile(self, user_id: str) -> dict | None:
        with DatabaseUnitOfWork(self.game_database, read_only=True) as uow:
            uow.execute("PRAGMA query_only=ON")
            tables = {r["name"] for r in uow.query_all("SELECT name FROM sqlite_master WHERE type='table'")}
            if "user_xiuxian" not in tables:
                return None
            row = uow.query_one("SELECT * FROM user_xiuxian WHERE user_id=?", (str(user_id),))
            return dict(row) if row else None


__all__ = ["GrowthCoachReadRepository"]
