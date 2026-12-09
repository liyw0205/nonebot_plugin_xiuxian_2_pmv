from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from copy import deepcopy
from typing import Any

from .definitions import TaskDefinition


def build_task_claim_snapshots(
    definitions: Iterable[TaskDefinition], cycles: Iterable[str],
    item_reader: Callable[[int], Mapping[str, Any] | None],
) -> list[dict[str, Any]]:
    definitions = tuple(definitions)
    snapshots = []
    for cycle in cycles:
        for task in definitions:
            if task.cycle != cycle:
                continue
            rewards = deepcopy(task.rewards)
            items = []
            for reward in rewards.get("items", []) or []:
                item_id = int(reward.get("id", 0))
                item_info = item_reader(item_id)
                if not item_info:
                    raise ValueError(f"任务奖励物品不存在：{item_id}")
                items.append({
                    "id": item_id, "name": item_info["name"], "type": item_info["type"],
                    "amount": int(reward.get("amount", 1) or 1),
                    "bind_flag": int(reward.get("bind_flag", 1)),
                })
            rewards["items"] = items
            snapshots.append({
                "key": task.key, "cycle": task.cycle, "name": task.name,
                "target": task.target, "rewards": rewards,
            })
    return snapshots
