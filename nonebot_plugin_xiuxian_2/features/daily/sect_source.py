from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Mapping, Sequence

from ...core.errors import DomainError
from ...core.numeric import require_exact_integer
from ..sect.application import SectApplication
from ..sect.weekly_rewards import prepare_weekly_claim_goals
from .domain import ClaimStepResult, DailyActor, PreparedClaim, encode


class SectWeeklyClaimSource:
    def __init__(self, application: SectApplication, definitions: Callable[[], Sequence[dict]],
                 week_key: Callable[[], str], item_reader: Callable, max_goods_num: Callable[[], int]) -> None:
        self.application = application
        self.definitions = definitions
        self.week_key = week_key
        self.item_reader = item_reader
        self.max_goods_num = max_goods_num

    def prepare(self, actor: DailyActor) -> tuple[PreparedClaim, ...]:
        profile = self.application.get_user_profile(actor.user_id)
        if profile is None:
            raise DomainError("user_missing", "player profile is missing", {"subject": actor.user_id})
        sect_id = profile.get("sect_id")
        if not sect_id:
            return ()
        week = self.week_key()
        rows = {row["goal_key"]: row for row in self.application.read_weekly_goal_rows(sect_id, week)}
        plans = []
        for goal in self.definitions():
            row = rows.get(goal["key"])
            if row is None:
                continue
            claimed = json.loads(row["claimed_users"])
            if not isinstance(claimed, list) or any(not isinstance(value, (str, int)) or isinstance(value, bool) for value in claimed):
                raise ValueError("sect weekly claimed users are unreadable")
            progress = require_exact_integer(row["progress"], field="progress", subject=goal["key"])
            target = require_exact_integer(row["target"], field="target", subject=goal["key"])
            if target != goal["target"] or target <= 0 or progress < 0:
                raise DomainError("sect_weekly_definition_changed", "weekly goal definition differs", {"subject": goal["key"]})
            if actor.user_id in {str(value) for value in claimed} or progress < target:
                continue
            prepared = prepare_weekly_claim_goals([goal], self.item_reader)
            instance = hashlib.sha256(encode([str(sect_id), week, goal["key"]]).encode()).hexdigest()
            plans.append(PreparedClaim("sect_weekly", instance, {
                "sect_id": int(sect_id), "week_key": week, "goals": prepared,
                "max_goods_num": self.max_goods_num(),
            }))
        return tuple(plans)

    def claim(self, actor: DailyActor, operation_id: str, payload: Mapping) -> ClaimStepResult:
        outcome = self.application.claim_weekly(operation_id=operation_id, user_id=actor.user_id, **payload)
        data = outcome.data or {}
        status = data.get("status", outcome.code)
        if outcome.ok:
            return ClaimStepResult("applied", data)
        if status == "already_claimed":
            return ClaimStepResult("already_claimed", data)
        retryable = status in {"schema_missing", "write_rejected"}
        return ClaimStepResult("retryable" if retryable else "rejected", data,
                               str(data.get("reason") or status),
                               str(data.get("subject") or payload["goals"][0]["key"]))
