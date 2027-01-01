"""Application boundary for the growth coach."""

from ...paths import get_paths
from .repository import GrowthCoachReadRepository
from .service import GrowthCoachService, advise_for_user


class GrowthCoachApplication:
    def __init__(self, game_database=None, player_database=None) -> None:
        paths = get_paths()
        self.repository = GrowthCoachReadRepository(
            game_database or paths.game_db, player_database or paths.player_db
        )
        self.service = GrowthCoachService(
            game_database or paths.game_db, player_database or paths.player_db
        )

    def advise(self, user_id: str) -> dict:
        return self.service.advise(user_id)

    def run(self, user_id: str) -> dict:
        return advise_for_user(user_id)


__all__ = ["GrowthCoachApplication"]
