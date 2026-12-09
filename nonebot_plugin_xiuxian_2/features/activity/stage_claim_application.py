"""Claim a fixed stage reward with its assets and receipt in one transaction."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Callable

from ...infrastructure.clock import SystemClock
from ...core.errors import DomainError
from .fixed_claims import ActivityFixedClaims
from .fixed_claim_repository import refuse
from .stage import claimable_stage_rows, stage_timeline, stage_window_bounds
from .stage_claim_repository import ActivityStageClaimRepository
from .stage_participation import ActivityStageParticipationRepository
from .activity_rules import activity_business_now


class ActivityStageClaimApplication:
    """Deliver configured stage rewards once per player per ended stage."""

    action = "activity.stage.claim"

    def __init__(
        self,
        database: str | Path,
        *,
        clock: Any | None = None,
        config_loader: Callable[[], dict[str, Any]] | None = None,
        claim_repository: ActivityStageClaimRepository | None = None,
        participation_repository: ActivityStageParticipationRepository | None = None,
        reward_parser: Callable | None = None,
        max_goods_num: int | None = None,
    ) -> None:
        self.database = Path(database)
        self.clock = clock or SystemClock()
        self.config_loader = config_loader
        self.claims = claim_repository or ActivityStageClaimRepository(database)
        self.participation = (
            participation_repository
            or ActivityStageParticipationRepository(database)
        )
        self.fixed = ActivityFixedClaims(database, kind="stage", reward_parser=reward_parser, max_goods_num=max_goods_num)

    def _config(self) -> dict[str, Any]:
        if self.config_loader is not None:
            return self.config_loader()
        from .presentation.activity_config import load_config

        return load_config()

    _result = staticmethod(ActivityFixedClaims.result)

    def claim(self, user_id: str, *, query: str = "", detailed_result: bool = False, operation_id: str = ""):
        try:
            return self._claim(user_id, query=query, detailed_result=detailed_result, operation_id=operation_id)
        except DomainError as exc:
            if exc.code.startswith("activity_fixed_") or exc.code == "currency_precision_unavailable":
                raise
            return self._result(False, exc.message, exc.details.get("reason", exc.code), detailed_result, exc.details.get("subject", "actor"))

    def _claim(
        self,
        user_id: str,
        *,
        query: str = "",
        detailed_result: bool = False,
        operation_id: str = "",
    ):
        from .activity_utils import _clean_text

        uid = str(user_id)
        target = _clean_text(query)
        now = activity_business_now(self.clock)
        if operation_id and self.fixed.repository.request(operation_id, uid, "stage", target) is not None:
            return self.fixed.settle(operation_id, uid, target, self._validate, now, detailed_result)
        plans = self._prepare_plans(uid, target, now)
        operation_id = self.fixed.operation_id(operation_id)
        self.fixed.repository.prepare(operation_id, uid, "stage", target, plans)
        return self.fixed.settle(operation_id, uid, target, self._validate, now, detailed_result)

    def prepare_instances(self, user_id: str, *, config=None, now=None) -> tuple[dict, ...]:
        uid = str(user_id)
        now = now if now is not None else activity_business_now(self.clock)
        try:
            plans = self._prepare_plans(uid, "", now, config=config)
        except DomainError as exc:
            if exc.code in {"activity_unavailable", "claim_stage_closed", "no_ended_stage_rewards",
                            "stage_rewards_unconfigured", "stage_not_participant", "stage_rewards_claimed"}:
                return ()
            raise
        return self.fixed.repository.freeze_plans(uid, "stage", plans)

    def claim_instance(self, user_id: str, *, operation_id: str, frozen_plan: dict) -> dict:
        return self.fixed.claim_instance(
            str(user_id), operation_id, frozen_plan, self._validate,
            activity_business_now(self.clock),
        )

    def _prepare_plans(self, uid, target, now, *, config=None):
        from .presentation.activity_config import _activity_config_key, _runtime_feature_refusal, activity_state

        config = self._config() if config is None else config
        ok, reason = activity_state(config, at_time=now)
        if not ok:
            refuse("activity_unavailable", reason or "活动未开放")
        refusal = _runtime_feature_refusal(config, "claim", "活动领奖", at_time=now)
        if refusal:
            refuse("claim_stage_closed", refusal)

        timeline = stage_timeline(config, now)
        ended = timeline["ended"]
        if not ended:
            refuse("no_ended_stage_rewards", "当前没有已结束的活动阶段")

        activity_key = _activity_config_key(config)
        windows = [(stage["key"], *stage_window_bounds(stage)) for stage in ended]
        participated = self.participation.participated_stages(uid, activity_key, windows)
        claimed = self.claims.claimed_stages(uid, activity_key)
        rows = claimable_stage_rows(config, now, participated, claimed)

        if target:
            rows = [
                row
                for row in rows
                if target in row["key"] or target in row["name"]
            ]
            if not rows:
                refuse("stage_target_missing", f"没有可领取的阶段奖励：{target}")

        if not rows:
            if not any(stage["reward_rows"] for stage in ended):
                refuse("stage_rewards_unconfigured", "已结束阶段没有配置奖励")
            if not participated:
                refuse("stage_not_participant", "你在已结束阶段没有参与记录")
            refuse("stage_rewards_claimed", "阶段奖励已领取")

        plans = []
        windows_by_key = {key: (start, end) for key, start, end in windows}
        for row in rows:
            plans.append(self.fixed.plan(
                activity_key=activity_key, keys=[row["key"]], label=row["name"],
                reward_rows=[item["reward"] for item in row["rewards"]],
                evidence={"user_id": uid, "window": windows_by_key[row["key"]]},
            ))
        return plans

    def _validate(self, uow, plan):
        from .presentation.activity_config import _activity_config_key, _runtime_feature_refusal, activity_state

        config = self._config()
        now = activity_business_now(self.clock)
        ok, reason = activity_state(config, at_time=now)
        if not ok:
            refuse("activity_unavailable", reason or "活动未开放")
        if _activity_config_key(config) != plan["activity_key"]:
            refuse("activity_instance_expired", "原活动已换期，不能领取旧活动尚未结算的奖励。")
        refusal = _runtime_feature_refusal(config, "claim", "活动领奖", at_time=now)
        if refusal:
            refuse("claim_stage_closed", refusal)
        stage_key = plan["keys"][0]
        if stage_key not in {s["key"] for s in stage_timeline(config, now)["ended"]}:
            refuse("stage_no_longer_ended", "原活动阶段尚未结束或已移除，不能领取该阶段奖励。")
        if not self.participation.participated_stages_in_uow(
            uow, plan["evidence"]["user_id"], plan["activity_key"],
            [(stage_key, *plan["evidence"]["window"])],
        ):
            refuse("stage_not_participant", "你在该活动阶段没有可核对的参与记录。")


__all__ = ["ActivityStageClaimApplication"]
