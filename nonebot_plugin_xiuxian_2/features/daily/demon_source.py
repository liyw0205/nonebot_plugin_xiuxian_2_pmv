from __future__ import annotations

import hashlib

from ...core.errors import DomainError
from ..world_events.reward_plans import DemonRewardPlans, UNAVAILABLE_REASONS
from .domain import ClaimStepResult, PreparedClaim, encode


class DemonRewardClaimSource:
    def __init__(self, application, max_goods_num, *, plans=None) -> None:
        self.application = application
        self.max_goods_num = max_goods_num
        self.plans = plans or DemonRewardPlans(application.game_database, application.player_database)

    def prepare(self, actor) -> tuple[PreparedClaim, ...]:
        try:
            plan = self.plans.prepare(actor.user_id)
        except DomainError as exc:
            if exc.code in UNAVAILABLE_REASONS:
                return ()
            raise
        identity = hashlib.sha256(encode([plan["event_key"], plan["event_id"], actor.user_id]).encode()).hexdigest()
        return (PreparedClaim("demon_reward", identity, {**plan["request"], "max_goods_num": self.max_goods_num()}),)

    def claim(self, actor, operation_id, payload) -> ClaimStepResult:
        outcome = self.application.claim(operation_id=operation_id, user_id=actor.user_id, **payload)
        data = outcome.data or {}
        if outcome.ok:
            return ClaimStepResult("applied", data)
        status = data.get("status", outcome.code)
        return ClaimStepResult("already_claimed" if status == "already_claimed" else "rejected",
                               data, str(data.get("reason") or status), str(data.get("subject") or "actor"))
