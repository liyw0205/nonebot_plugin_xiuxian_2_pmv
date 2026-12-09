"""Claim a fixed rank tier with its assets and receipt in one transaction."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Callable

from ...infrastructure.clock import SystemClock
from ...core.errors import DomainError
from .fixed_claims import ActivityFixedClaims
from .fixed_claim_repository import refuse
from .rank import board_by_query, board_labels, rewards_for_board, tier_for_position
from .rank_claim_repository import ActivityRankClaimRepository
from .read_model_repository import ActivityReadModelSqlRepository
from .activity_rules import activity_business_now


class ActivityRankClaimApplication:
    """Deliver configured rank rewards once per player per board tier."""

    action = "activity.rank.claim"

    def __init__(
        self,
        database: str | Path,
        *,
        clock: Any | None = None,
        config_loader: Callable[[], dict[str, Any]] | None = None,
        claim_repository: ActivityRankClaimRepository | None = None,
        read_model_repository: ActivityReadModelSqlRepository | None = None,
        reward_parser: Callable | None = None,
        max_goods_num: int | None = None,
    ) -> None:
        self.database = Path(database)
        self.clock = clock or SystemClock()
        self.config_loader = config_loader
        self.claims = claim_repository or ActivityRankClaimRepository(database)
        self.read_model = (
            read_model_repository or ActivityReadModelSqlRepository(database)
        )
        self.fixed = ActivityFixedClaims(database, kind="rank", reward_parser=reward_parser, max_goods_num=max_goods_num)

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
        if operation_id and self.fixed.repository.request(operation_id, uid, "rank", target) is not None:
            return self.fixed.settle(operation_id, uid, target, self._validate, now, detailed_result)
        plans = self._prepare_plans(uid, target, now)
        operation_id = self.fixed.operation_id(operation_id)
        self.fixed.repository.prepare(operation_id, uid, "rank", target, plans)
        return self.fixed.settle(operation_id, uid, target, self._validate, now, detailed_result)

    def prepare_instances(self, user_id: str, *, config=None, now=None) -> tuple[dict, ...]:
        uid = str(user_id)
        now = now if now is not None else activity_business_now(self.clock)
        try:
            plans = self._prepare_plans(uid, "", now, config=config)
        except DomainError as exc:
            if exc.code in {"activity_unavailable", "claim_stage_closed", "rank_rewards_unconfigured",
                            "rank_rewards_claimed", "rank_not_reached", "rank_unranked",
                            "rank_tier_missing", "no_rank_rewards"}:
                return ()
            raise
        return self.fixed.repository.freeze_plans(uid, "rank", plans)

    def claim_instance(self, user_id: str, *, operation_id: str, frozen_plan: dict) -> dict:
        return self.fixed.claim_instance(
            str(user_id), operation_id, frozen_plan, self._validate,
            activity_business_now(self.clock),
        )

    def _prepare_plans(self, uid, target, now, *, config=None):
        from .presentation.activity_config import (
            _activity_config_key, _runtime_feature_refusal, activity_rank_config, activity_state,
        )

        config = self._config() if config is None else config
        ok, reason = activity_state(config, at_time=now)
        if not ok:
            refuse("activity_unavailable", reason or "活动未开放")
        refusal = _runtime_feature_refusal(config, "claim", "活动领奖", at_time=now)
        if refusal:
            refuse("claim_stage_closed", refusal)

        rank_config = activity_rank_config(config)
        boards = rank_config["boards"]
        rewards = rank_config["rewards"]
        if not rewards:
            refuse("rank_rewards_unconfigured", "当前活动未配置排行奖励")

        if target:
            board = board_by_query(boards, target)
            if board is None:
                refuse("rank_board_missing", f"未找到榜单【{target}】\n可用榜单：{board_labels(boards)}")
            boards = [board]

        activity_key = _activity_config_key(config)
        claimed = self.claims.claimed_tiers(uid, activity_key)
        plans = []
        already: list[str] = []
        not_reached: list[str] = []
        unranked: list[str] = []
        without_tier: list[str] = []
        for board in boards:
            label = str(
                board.get("label") or board.get("key") or board.get("source") or ""
            )
            tiers = rewards_for_board(rewards, board)
            if not tiers:
                without_tier.append(label)
                continue
            position, _value = self.read_model.board_position(
                str(board.get("source") or ""), activity_key, uid
            )
            tier = tier_for_position(tiers, position)
            if tier is None:
                if position <= 0:
                    unranked.append(label)
                else:
                    not_reached.append(label)
                continue
            board_key = str(board.get("key") or board.get("source") or "")
            tier_key = str(tier.get("key") or "")
            if (board_key, tier_key) in claimed:
                already.append(f"{label}｜{tier.get('name')}")
                continue
            reward_text = str(tier.get("reward") or "")
            plans.append(self.fixed.plan(
                activity_key=activity_key, keys=[board_key, tier_key], label=f"{label}｜{tier.get('name')}",
                reward_rows=[reward_text],
                evidence={"user_id": uid, "source": board["source"], "position": position,
                          "tiers": tiers},
            ))

        if not plans:
            if already:
                refuse("rank_rewards_claimed", "排行奖励已领取：" + "、".join(already))
            if not_reached:
                refuse("rank_not_reached", "未达到排行奖励名次：" + "、".join(not_reached))
            if unranked:
                refuse("rank_unranked", "你尚未上榜，无法领取排行奖励：" + "、".join(unranked))
            if without_tier:
                refuse("rank_tier_missing", "该榜单未配置排行奖励：" + "、".join(without_tier))
            refuse("no_rank_rewards", "没有可领取的排行奖励")

        return plans

    def _validate(self, uow, plan):
        from .presentation.activity_config import _activity_config_key, _runtime_feature_refusal, activity_state, activity_rank_config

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
        board = board_by_query(activity_rank_config(config)["boards"], plan["keys"][0])
        if board is None or board["source"] != plan["evidence"]["source"]:
            refuse("rank_board_missing", "原排行奖励对应的榜单已关闭或已更换统计来源。")
        position, _ = self.read_model.board_position_in_uow(
            uow, plan["evidence"]["source"], plan["activity_key"], plan["evidence"]["user_id"],
        )
        tier = tier_for_position(plan["evidence"]["tiers"], position)
        if tier is None or tier["key"] != plan["keys"][1]:
            refuse("rank_tier_no_longer_eligible", f"当前名次为{position if position else '未上榜'}，不再符合原排行奖励档位，请重新查看排行榜。")


__all__ = ["ActivityRankClaimApplication"]
