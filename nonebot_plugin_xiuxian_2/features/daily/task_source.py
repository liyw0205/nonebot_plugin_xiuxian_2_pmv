from __future__ import annotations

import hashlib
from typing import Callable, Mapping, Sequence

from ..tasks.application import TaskClaimApplication, TaskProgressApplication
from .domain import ClaimStepResult, DailyActor, PreparedClaim, encode


class TaskClaimSource:
    def __init__(self, application: TaskClaimApplication,
                 definitions: Callable[[], Sequence[dict]],
                 periods: Callable[[], Mapping[str, str]],
                 max_goods_num: Callable[[], int]) -> None:
        self.application = application
        self.progress = TaskProgressApplication(application.player_database)
        self.definitions = definitions
        self.periods = periods
        self.max_goods_num = max_goods_num

    def prepare(self, actor: DailyActor) -> tuple[PreparedClaim, ...]:
        periods = dict(self.periods())
        states = self.progress.read_states(actor.user_id, periods, strict=True)
        tasks = [dict(task) for task in self.definitions() if task["cycle"] in states
                 and int(states[task["cycle"]][0].get(task["key"], 0)) >= int(task["target"])
                 and task["key"] not in states[task["cycle"]][1]]
        if not tasks:
            return ()
        identity = {"periods": periods, "tasks": sorted((task["cycle"], task["key"]) for task in tasks)}
        instance = hashlib.sha256(encode(identity).encode()).hexdigest()
        return (PreparedClaim("tasks", instance, {
            "periods": periods, "tasks": tasks, "max_goods_num": self.max_goods_num(),
        }),)

    def claim(self, actor: DailyActor, operation_id: str, payload: Mapping) -> ClaimStepResult:
        result = self.application.claim_rewards(
            operation_id=operation_id, user_id=actor.user_id, cycle=None,
            periods=payload["periods"], tasks=payload["tasks"], max_goods_num=payload["max_goods_num"],
        )
        if result.succeeded:
            return ClaimStepResult("applied" if result.tasks else "already_claimed", {"tasks": list(result.tasks)})
        if result.status == "claim_in_progress":
            return ClaimStepResult("retryable", reason=result.reason or result.status, subject=result.subject or "tasks")
        return ClaimStepResult("rejected", reason=result.reason or result.status, subject=result.subject or "tasks")
