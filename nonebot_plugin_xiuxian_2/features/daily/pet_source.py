from __future__ import annotations

from collections.abc import Callable, Mapping

from ..pet.application import PetApplication
from ..pet.travel_rewards import travel_identity
from .domain import ClaimStepResult, DailyActor, PreparedClaim


class PetTravelClaimSource:
    def __init__(self, application: PetApplication, max_goods_num: Callable[[], int], *, plans=None) -> None:
        self.application = application
        self.max_goods_num = max_goods_num
        self.plans = plans

    def prepare(self, actor: DailyActor) -> tuple[PreparedClaim, ...]:
        plan = (self.plans.prepare(actor.user_id) if self.plans is not None
                else self.application.prepare_travel_reward(actor.user_id))
        if plan is None:
            return ()
        return (PreparedClaim("pet_travel", travel_identity(plan["travel"]), {
            "expected_travel": plan["travel"], "stone": plan["stone"], "exp": plan["exp"],
            "items": plan["items"], "max_goods_num": self.max_goods_num(),
        }),)

    def claim(self, actor: DailyActor, operation_id: str, payload: Mapping) -> ClaimStepResult:
        outcome = self.application.claim_travel(operation_id=operation_id, user_id=actor.user_id, **payload)
        data = outcome.data or {}
        status = data.get("status", outcome.code)
        if outcome.ok:
            return ClaimStepResult("applied", data)
        if status == "already_claimed":
            return ClaimStepResult("already_claimed", data)
        return ClaimStepResult("retryable" if status in {"schema_missing", "write_rejected"} else "rejected",
                               data, str(data.get("reason") or status),
                               str(data.get("subject") or payload["expected_travel"]["pet_uid"]))
