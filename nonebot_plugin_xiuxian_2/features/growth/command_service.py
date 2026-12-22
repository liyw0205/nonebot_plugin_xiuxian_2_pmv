from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

from ...core.errors import DomainError
from ...core.messaging import TextReply
from ...core.ports.contracts import CommandContext
from ...core.result import INTENT_MARKDOWN, ReplyPlan
from ..daily.domain import DailyActor
from .domain import goal_key
from .messages import claim_message, failure, history_message, message, status_message

if TYPE_CHECKING:
    from .application import GrowthGuideApplication


GrowthCommandKind = Literal["status", "claim", "initialize", "records"]


@dataclass(frozen=True)
class GrowthCommand:
    kind: GrowthCommandKind
    category: str | None = None


def parse_growth_command(value: str, *, claiming: bool = False) -> GrowthCommand:
    value = str(value or "").strip()
    if claiming:
        return GrowthCommand("claim", goal_key(value))
    options = {
        "": GrowthCommand("status"),
        "开启": GrowthCommand("initialize"),
        "基础": GrowthCommand("status", "basic"),
        "自选": GrowthCommand("status", "optional"),
        "记录": GrowthCommand("records"),
    }
    return options[value] if value in options else GrowthCommand("status", goal_key(value))


class GrowthCommandService:
    """Execute the growth guide workflow from a host-neutral command context."""

    def __init__(self, application: GrowthGuideApplication) -> None:
        self.application = application

    def execute(
        self,
        context: CommandContext,
        command: GrowthCommand,
    ) -> ReplyPlan:
        if not context.user_id:
            return _reply(failure("user_missing", "actor"))

        actor = _actor(context)
        operation_id = _operation_id(actor, context.message_id)
        if command.kind in {"initialize", "claim"} and not context.message_id:
            return _reply(failure("operation_invalid", "operation"))
        if command.kind in {"initialize", "claim"} and not context.account_id:
            return _reply(failure("operation_invalid", "account"))

        try:
            if command.kind == "claim":
                reply = claim_message(
                    self.application.claim(actor, operation_id, command.category or ""),
                )
            elif command.kind == "records":
                reply = history_message(self.application.repository.claims(actor.user_id))
            else:
                if command.kind == "initialize":
                    self.application.initialize(actor, operation_id)
                reply = status_message(
                    self.application.status(actor, command.category),
                    step_reward=self.application.step_reward(),
                    graduation_reward=self.application.graduation_reward(),
                )
        except DomainError as exc:
            reason = (
                "operation_conflict"
                if "operation_id" in exc.details and exc.code == "conflict"
                else str(exc.details.get("reason") or exc.code)
            )
            reply = failure(reason, str(exc.details.get("subject") or ""))
        return _reply(reply)


def _actor(context: CommandContext) -> DailyActor:
    # Keep the existing adapter/account namespace for historical receipts.
    return DailyActor(
        f"{context.platform}:{context.account_id or ''}", context.user_id or ""
    )


def _operation_id(actor: DailyActor, message_id: str | None) -> str:
    return f"growth:{actor.namespace}:{actor.user_id}:{message_id or ''}"


def _reply(content: TextReply) -> ReplyPlan:
    return ReplyPlan(content, reference=False, intent=INTENT_MARKDOWN)


def growth_help(value: str) -> ReplyPlan:
    if value.strip():
        return _reply(message(("修行目标帮助不需要参数。",)))
    return _reply(message(
        ("修行目标", "开启后记录实际修行，四项基础依次领奖，自选奖励最多两项。", "领取六项奖励后可领取结业奖；成长奖励每个角色只领取一次。"),
        links=(("基础", "修行目标 基础"), ("自选", "修行目标 自选")),
        buttons=(("目标", "修行目标"),),
    ))


__all__ = [
    "GrowthCommand",
    "GrowthCommandService",
    "growth_help",
    "parse_growth_command",
]
