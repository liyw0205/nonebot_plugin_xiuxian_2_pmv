"""Dispatch frozen activity instances through their existing claim applications."""

from __future__ import annotations

import hashlib
from copy import deepcopy

from ...core.errors import DomainError, OperationConflictError
from ...core.numeric import require_exact_integer
from ...infrastructure.clock import SystemClock
from ...infrastructure.database import DatabaseUnitOfWork
from ..activity.claim_candidates import read_claim_candidates, validate_claim_config
from ..activity.fixed_claim_repository import refuse
from ..activity.rank_claim_application import ActivityRankClaimApplication
from ..activity.stage_claim_application import ActivityStageClaimApplication
from ..activity.fixed_claim_repository import ActivityFixedClaimRepository
from ..activity.activity_rules import activity_business_now, iter_gameplay_activity_rows
from ..activity.presentation.activity_config import _activity_config_key, activity_runtime_state, activity_state
from ..activity_reward.task_claim_application import ActivityTaskClaimApplication
from ..activity_reward.pass_claim_application import ActivityPassClaimApplication
from ..activity_reward.boss_milestone_claim_application import ActivityBossMilestoneClaimApplication
from ..activity_reward.boss_rank_claim_application import ActivityBossRankClaimApplication
from ..activity_reward.claim_support import reject_started_claim
from .domain import ClaimStepResult, PreparedClaim, encode


OPERATION_TABLES = {
    "task": "activity_task_reward_claim_operations",
    "pass": "activity_pass_reward_claim_operations",
    "boss_milestone": "activity_boss_milestone_claim_operations",
    "boss_rank": "activity_boss_rank_claim_operations",
}


class ActivityClaimSource:
    def __init__(self, database, *, clock=None, config_loader=None, reward_parser=None, max_goods_num=None):
        self.database = database
        self.plans = ActivityFixedClaimRepository(database)
        self.clock = clock or SystemClock()
        self.config_loader = config_loader
        self.reward_parser = reward_parser
        self.max_goods_num = max_goods_num
        self.applications = {
            "task": ActivityTaskClaimApplication(database, database, clock=self.clock),
            "pass": ActivityPassClaimApplication(database, database, clock=self.clock),
            "boss_milestone": ActivityBossMilestoneClaimApplication(database, database, clock=self.clock),
            "boss_rank": ActivityBossRankClaimApplication(database, database, clock=self.clock),
            "stage": ActivityStageClaimApplication(
                database, clock=self.clock, config_loader=self._config,
                reward_parser=self._parse_rewards, max_goods_num=max_goods_num,
            ),
            "rank": ActivityRankClaimApplication(
                database, clock=self.clock, config_loader=self._config,
                reward_parser=self._parse_rewards, max_goods_num=max_goods_num,
            ),
        }

    def _config(self):
        if self.config_loader is not None:
            config = self.config_loader()
        else:
            from ..activity.presentation.activity_config import read_config_state
            config = read_config_state(strict=True).config
        validate_claim_config(config)
        return deepcopy(config)

    def _limit(self):
        value = self.max_goods_num
        if callable(value):
            value = value()
        if value is None:
            from ...infrastructure.config.main import XiuConfig
            value = XiuConfig().max_goods_num
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            refuse("activity_reward_limit_invalid", "背包数量上限配置异常。", "reward")
        return value

    def _parse_rewards(self, text):
        parser = self.reward_parser
        if parser is None:
            from ..compensation.presentation.common import get_item_list
            parser = get_item_list
        try:
            rows = deepcopy(parser(text))
            if not rows:
                raise ValueError("empty reward")
            for row in rows:
                if isinstance(row["quantity"], bool):
                    raise ValueError("boolean quantity")
                row["quantity"] = require_exact_integer(row["quantity"], field="reward_quantity", subject="reward")
                if row["quantity"] <= 0 or not row["type"]:
                    raise ValueError("invalid reward quantity or type")
                if row["type"] != "stone":
                    row["id"] = require_exact_integer(row["id"], field="item_id", subject="reward")
                    if row["id"] <= 0 or not isinstance(row["name"], str) or not row["name"]:
                        raise ValueError("invalid item reward")
            return rows
        except (ValueError, TypeError, KeyError):
            refuse("activity_reward_config_invalid", "活动奖励配置无法解析，请联系管理员核对。", "reward")

    def prepare(self, actor):
        config = self._config()
        now = activity_business_now(self.clock)
        runtime = activity_runtime_state(config, at_time=now)
        if not runtime["ok"] or "claim" not in runtime["features"]:
            return ()
        payloads = read_claim_candidates(
            self.database, actor.user_id, config, now, self._parse_rewards, self._limit(),
        )
        for kind in ("stage", "rank"):
            for plan in self.applications[kind].prepare_instances(actor.user_id, config=config, now=now):
                payloads.append(plan)
        config_key = _activity_config_key(config)
        by_kind = {kind: [] for kind in self.applications}
        for payload in payloads:
            kind = payload["kind"]
            plan = deepcopy(payload)
            plan.pop("parent_activity_key", None)
            plan.setdefault("label", f"活动奖励 {payload['keys']}")
            by_kind[kind].append(plan)
        payloads = []
        for kind, plans in by_kind.items():
            if not plans:
                continue
            for plan in self.plans.freeze_plans(actor.user_id, kind, plans):
                payloads.append({"plan": plan, "parent_activity_key": config_key})

        claims = []
        seen = set()
        for frozen in payloads:
            payload = frozen["plan"]
            identity = [payload["kind"], payload["activity_key"], payload["keys"]]
            instance = hashlib.sha256(encode(identity).encode()).hexdigest()
            if instance in seen:
                refuse("activity_claim_config_invalid", "活动奖励实例重复，请联系管理员核对配置。", "activity")
            seen.add(instance)
            claims.append(PreparedClaim("activity", instance, frozen))
        return tuple(claims)

    def _check_gate(self, payload):
        config = self._config()
        now = activity_business_now(self.clock)
        if _activity_config_key(config) != payload["parent_activity_key"]:
            refuse("activity_instance_expired", "原活动已换期，尚未结算的旧奖励不能改领新活动奖励。")
        runtime = activity_runtime_state(config, at_time=now)
        if not runtime["ok"]:
            refuse("activity_unavailable", runtime.get("reason") or "活动未开放")
        if "claim" not in runtime["features"]:
            refuse("claim_stage_closed", "当前活动阶段未开放领奖。")
        if payload["kind"].startswith("boss_"):
            boss = next((row for _, key, kind, row in iter_gameplay_activity_rows(config)
                         if kind == "activity_boss" and key == payload["activity_key"]), None)
            if boss is not None:
                from ..activity.activity_boss import normalize_activity_boss

                boss = normalize_activity_boss(boss, 1, payload["activity_key"])
            if boss is None or not activity_state(boss, at_time=now)[0]:
                refuse("activity_boss_unavailable", "原首领活动已关闭或移除。")

    def _legacy_claimed(self, actor, payload):
        kind, keys = payload["kind"], payload["keys"]
        if kind == "task":
            table, where = "activity_task_progress", "scope_type=? AND scope_key=? AND task_key=? AND claimed=1"
        elif kind == "pass":
            table, where = "activity_pass_reward_claim", "level=?"
        elif kind == "boss_milestone":
            table, where = "activity_boss_milestone_claim", "milestone_key=?"
        else:
            table, where = "activity_boss_rank_claim", "tier_key=?"
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            return uow.query_one(
                f"SELECT 1 AS present FROM {table} WHERE activity_key=? AND user_id=? AND {where}",
                (payload["activity_key"], actor.user_id, *keys),
            ) is not None

    @staticmethod
    def _operation_payload(application, operation_id, actor, payload):
        request, limit = payload["request"], payload["max_goods_num"]
        if payload["kind"] == "task":
            normalized, _ = application.repository._normalize(
                operation_id, actor.user_id, payload["activity_key"], request["tasks"], limit,
            )
            return normalized
        if payload["kind"] == "pass":
            return application.repository.validate_claim(
                operation_id, actor.user_id, payload["activity_key"], request["current_level"],
                request["rewards"], limit,
            )
        _, normalized = application.repository.validate_claim(
            operation_id, actor.user_id, payload["activity_key"],
            request["milestones"] if payload["kind"] == "boss_milestone" else request["tiers"],
            limit,
        )
        return normalized

    def claim(self, actor, operation_id, payload):
        frozen_plan = payload.get("plan")
        if not isinstance(frozen_plan, dict):
            return ClaimStepResult("rejected", reason="activity_claim_plan_invalid", subject="request")
        kind = frozen_plan.get("kind")
        if (frozen_plan.get("evidence", {}).get("user_id") != actor.user_id
                or kind not in self.applications):
            return ClaimStepResult("rejected", reason="activity_claim_identity_invalid", subject="actor")
        application = self.applications[kind]
        try:
            saved_plan = self.plans.saved_plan(
                actor.user_id, frozen_plan["activity_key"], kind, frozen_plan["keys"],
            )
            if saved_plan is None:
                return ClaimStepResult("retryable", reason="activity_claim_plan_missing", subject="activity")
            if saved_plan != frozen_plan:
                return ClaimStepResult("rejected", reason="activity_claim_plan_conflict", subject="activity")
            if kind in {"stage", "rank"}:
                result = application.claim_instance(
                    actor.user_id, operation_id=operation_id, frozen_plan=frozen_plan,
                )
                return ClaimStepResult(result["status"], result, result.get("reason", ""), result.get("subject", ""))
            payload = {**frozen_plan, "parent_activity_key": payload["parent_activity_key"]}
            expected_request = self._operation_payload(application, operation_id, actor, payload)
            with DatabaseUnitOfWork(self.database, read_only=True) as uow:
                saved = uow.query_one(
                    f"SELECT payload,status FROM {OPERATION_TABLES[kind]} WHERE operation_id=?", (operation_id,),
                )
            if saved is not None and saved["payload"] != expected_request:
                return ClaimStepResult("rejected", reason="operation_conflict", subject="request")
            if saved is None:
                if self._legacy_claimed(actor, payload):
                    return ClaimStepResult("already_claimed")
                self._check_gate(payload)
            elif saved["status"] == "started":
                try:
                    self._check_gate(payload)
                except DomainError as exc:
                    result = reject_started_claim(application, kind, operation_id, actor.user_id, expected_request, exc)
                    if result is not None:
                        return ClaimStepResult("rejected", {"message": exc.message}, result.reason, result.subject)
            elif saved["status"] not in {"granted", "applied", "rejected"}:
                return ClaimStepResult("retryable", reason="activity_claim_state_unknown", subject="operation")
            request = payload["request"]
            if kind == "task":
                result = application.claim(operation_id, actor.user_id, payload["activity_key"],
                                           request["tasks"], payload["max_goods_num"])
            elif kind == "pass":
                result = application.claim(operation_id, actor.user_id, payload["activity_key"],
                                           request["current_level"], request["rewards"], payload["max_goods_num"])
            else:
                rows = request["milestones"] if kind == "boss_milestone" else request["tiers"]
                result = application.claim(actor.user_id, payload["activity_key"], rows,
                                           payload["max_goods_num"], operation_id=operation_id)
            data = {key: getattr(result, key) for key in ("rewards", "names", "name", "rank", "message") if hasattr(result, key)}
            if result.succeeded:
                return ClaimStepResult("applied", data)
            reason = getattr(result, "reason", "") or result.status
            if reason in {"already_claimed", "boss_milestone_claimed"}:
                return ClaimStepResult("already_claimed", data)
            if result.status == "claim_in_progress" and self._legacy_claimed(actor, payload):
                return ClaimStepResult("already_claimed", data)
            return ClaimStepResult("rejected", data, reason, getattr(result, "subject", "") or kind)
        except OperationConflictError:
            return ClaimStepResult("rejected", reason="operation_conflict", subject="request")
        except DomainError as exc:
            if exc.code in {"activity_claim_plan_unreadable", "activity_claim_plan_invalid",
                            "activity_claim_receipt_unreadable", "activity_claim_request_unreadable",
                            "activity_reward_receipt_unreadable", "activity_reward_request_unreadable"}:
                return ClaimStepResult("retryable", reason=exc.details.get("reason", exc.code),
                                       subject=exc.details.get("subject", kind))
            if exc.code.startswith("activity_fixed_") or "write_rejected" in exc.code:
                raise
            return ClaimStepResult("rejected", reason=exc.details.get("reason", exc.code),
                                   subject=exc.details.get("subject", kind))
