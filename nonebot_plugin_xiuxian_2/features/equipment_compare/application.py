"""Application boundary for read-only equipment attribute comparison."""

from ...paths import get_paths
from .repository import EquipmentCompareReadRepository
from .service import EquipmentCompareService, compare_for_user


class EquipmentCompareApplication:
    def __init__(self, game_database=None) -> None:
        self.repository = EquipmentCompareReadRepository(game_database or get_paths().game_db)
        self.service = EquipmentCompareService()

    def compare(self, user_id: str, item_a: str, item_b: str | None = None) -> dict:
        return self.service.compare_items(user_id, item_a, item_b)

    def run(self, user_id: str, raw_args: str = "") -> dict:
        return compare_for_user(user_id, raw_args)


__all__ = ["EquipmentCompareApplication"]
