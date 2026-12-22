"""Task definition updates and periods without runtime managers."""

from __future__ import annotations

from datetime import datetime
from zoneinfo import ZoneInfo

from .definitions import TASKS_BY_CYCLE


def normalize_progress_events(events) -> tuple[tuple[str, int], ...]:
    normalized = []
    seen = set()
    for raw_key, raw_amount in events:
        key = str(raw_key).strip()
        amount = max(0, int(raw_amount))
        if not key or amount <= 0 or key in seen:
            continue
        seen.add(key)
        normalized.append((key, amount))
    return tuple(normalized)


def build_task_progress_updates(events) -> tuple[dict, ...]:
    updates = []
    for cycle in ("daily", "weekly"):
        for task in TASKS_BY_CYCLE[cycle]:
            amount = sum(amount for key, amount in events if key in task.events)
            if amount > 0:
                updates.append({"key": task.key, "cycle": task.cycle, "name": task.name,
                                "target": task.target, "amount": amount})
    return tuple(updates)


def task_progress_periods(tasks, occurred_at: str) -> dict[str, str]:
    moment = datetime.fromisoformat(occurred_at).astimezone(ZoneInfo("Asia/Shanghai"))
    return {
        cycle: moment.strftime("%G-W%V") if cycle == "weekly" else moment.strftime("%Y-%m-%d")
        for cycle in dict.fromkeys(task["cycle"] for task in tasks)
    }
