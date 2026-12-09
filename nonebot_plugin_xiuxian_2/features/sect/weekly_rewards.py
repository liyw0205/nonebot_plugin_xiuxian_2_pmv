from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from typing import Any


def prepare_weekly_claim_goals(
    goals: Iterable[Mapping[str, Any]], item_reader: Callable[[int], Mapping[str, Any] | None],
) -> list[dict[str, Any]]:
    prepared = []
    for goal in goals:
        reward = dict(goal["rewards"])
        reward_items = []
        for item in reward.get("items", []) or []:
            item_id = int(item.get("id") or item.get("goods_id"))
            item_info = item_reader(item_id)
            if not item_info:
                raise ValueError(f"sect weekly reward item is missing: {item_id}")
            reward_items.append({**item, "id": item_id, "name": item_info["name"], "type": item_info["type"]})
        reward["items"] = reward_items
        prepared.append({**goal, "rewards": reward})
    return prepared
