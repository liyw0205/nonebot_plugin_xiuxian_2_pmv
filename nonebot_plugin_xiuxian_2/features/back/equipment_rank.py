from __future__ import annotations


REINCARNATION_ROOT_TYPES = frozenset(
    {"轮回道果", "真·轮回道果", "永恒道果", "命运道果"}
)


def required_equipment_rank(item_rank: int, root_type: str, added_ranks: int) -> int:
    """Return the legacy numeric realm threshold for an equipment item."""
    rank = 23 if int(item_rank) == -5 else int(item_rank)
    rank += int(added_ranks)
    if str(root_type) in REINCARNATION_ROOT_TYPES:
        rank = max(1, rank + 3)
    return rank


__all__ = ["REINCARNATION_ROOT_TYPES", "required_equipment_rank"]
