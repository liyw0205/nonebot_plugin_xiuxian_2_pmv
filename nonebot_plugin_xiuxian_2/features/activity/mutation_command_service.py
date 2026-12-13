from __future__ import annotations

from ...core.errors import DomainError, OperationConflictError
from ...core.messaging import TextReply
from ...core.player_reasons import reason_text
from ...core.ports import CommandContext
from ...core.result import ReplyPlan


_USER_ACTIONS = {
    "lottery": ("draw_activity_lottery", "lottery"),
    "community": ("claim_community_rewards", "community"),
    "stage_claim": ("claim_stage_rewards", "stage-claim"),
    "claim_all": ("claim_activity_rewards", "claim-all"),
    "task_claim": ("claim_activity_tasks", "task-claim"),
    "pass_claim": ("claim_activity_pass_rewards", "pass-claim"),
    "sign": ("claim_sign", "sign"),
    "rank_claim": ("claim_rank_rewards", "rank-claim"),
    "collect_exchange": ("claim_collect_phrase", "collect-exchange"),
    "collect_synthesis": ("synthesize_collect_token", "collect-synthesis"),
    "point_shop": ("claim_point_shop_item", "point-shop"),
    "boss_claim": ("activity_boss.claim_boss_rewards", "boss-claim"),
}

_REJECTION_TITLES = {
    "lottery": "活动抽奖失败",
    "community": "共建领奖失败",
    "stage_claim": "活动阶段领取失败",
    "claim_all": "活动领取失败",
    "task_claim": "活动任务领取失败",
    "pass_claim": "活动战令领取失败",
    "sign": "活动签到失败",
    "rank_claim": "活动排行领取失败",
    "collect_exchange": "活动兑换失败",
    "collect_synthesis": "活动换字失败",
    "point_shop": "活动购买失败",
}


class ActivityMutationCommandService:
    """Translate neutral command input into existing activity applications."""

    def __init__(self, application):
        self.application = application

    def execute(self, context: CommandContext, action: str, query: str = "") -> ReplyPlan:
        try:
            return self._execute(context, action, query)
        except DomainError as exc:
            reason = "operation_conflict" if isinstance(exc, OperationConflictError) else str(exc.details.get("reason") or exc.code)
            subject = str(exc.details.get("subject") or ("operation" if isinstance(exc, OperationConflictError) else ""))
            return self._rejected(exc.message, reason, subject)

    def _execute(self, context: CommandContext, action: str, query: str) -> ReplyPlan:
        action = str(action)
        user_id = str(context.user_id or "").strip()
        if action in {"config_open", "config_close"}:
            operator_id = user_id
            if not operator_id:
                return self._rejected("未识别配置操作人。", "user_missing", "actor")
            operation_id = self._operation_id(context, action.replace("config_", "config-", 1), operator_id)
            if operation_id is None:
                return self._missing_request()
            result = self.application.config.set_enabled_result(
                operation_id=operation_id,
                enabled=action == "config_open",
                target=query,
                operator_id=operator_id,
            )
            return self._rejected(result.message, result.reason, result.subject)

        if action not in {*_USER_ACTIONS, "boss_attack"}:
            raise ValueError(f"Unknown activity mutation: {action}")
        if not user_id:
            return self._rejected(reason_text("user_missing") or "未找到角色资料。", "user_missing", "actor")
        raw_query = str(query)
        if action == "boss_attack":
            raw_query = raw_query.strip()
            app_action = "activity_boss.use_item_on_boss" if raw_query else "activity_boss.fight_cooperative_boss"
            operation_action = "boss-item" if raw_query else "boss-coop"
        else:
            app_action, operation_action = _USER_ACTIONS[action]
        operation_id = self._operation_id(context, operation_action, user_id)
        if operation_id is None:
            return self._missing_request()
        payload = {"action": app_action}
        if action in {"lottery", "community", "stage_claim", "task_claim", "pass_claim",
                      "rank_claim", "collect_exchange", "collect_synthesis", "point_shop", "boss_claim"}:
            payload["query"] = raw_query
        elif action == "boss_attack" and raw_query:
            payload["query"] = raw_query
        outcome = self.application.execute(
            operation_id=operation_id,
            user_id=user_id,
            payload=payload,
        )
        data = dict(outcome.data or {})
        message = str(outcome.message or data.get("message") or data.get("response") or "")
        if outcome.ok:
            return ReplyPlan(TextReply((message,)))
        reason = str(data.get("reason") or "").strip()
        subject = str(data.get("subject") or "").strip()
        if action in _REJECTION_TITLES and not data.get("reason"):
            message = f"{_REJECTION_TITLES[action]}：{message}"
        if not reason and getattr(outcome, "replayed", False):
            reason = "legacy_rejection"
        return self._rejected(message, reason, subject)

    @staticmethod
    def _operation_id(context: CommandContext, action: str, user_id: str) -> str | None:
        message_id = str(context.message_id or "").strip()
        if not message_id:
            return None
        return f"activity:{action}:{user_id}:{message_id}"

    @staticmethod
    def _missing_request() -> ReplyPlan:
        return ActivityMutationCommandService._rejected(
            "未取得真实消息编号，本次操作未开始，请重新发送指令。",
            "request_missing",
            "operation",
        )

    @staticmethod
    def _rejected(message: str, reason: str, subject: str) -> ReplyPlan:
        return ReplyPlan(TextReply((message,), reason=reason, subject=subject))


__all__ = ["ActivityMutationCommandService"]
