from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Literal

from ...core.errors import DomainError
from ...core.messaging import TextReply
from ...core.ports.contracts import CommandContext
from ...core.result import INTENT_MARKDOWN, ReplyPlan
from .arguments import (
    DailyArgumentError,
    cancellation_arguments,
    claim_arguments,
    confirmation_arguments,
    history_arguments,
    overview_arguments,
    recovery_arguments,
)
from .domain import DailyActor
from .messages import explanation, message


DailyAction = Literal["overview", "claim", "preview", "confirm", "cancel", "history", "help"]


@dataclass(frozen=True)
class DailyCommand:
    action: DailyAction
    arguments: Any = None


def parse_daily_command(action: DailyAction, text: str) -> DailyCommand:
    parsers = {
        "overview": overview_arguments,
        "claim": claim_arguments,
        "preview": recovery_arguments,
        "confirm": confirmation_arguments,
        "cancel": cancellation_arguments,
        "history": history_arguments,
    }
    if action == "help":
        return DailyCommand(action, str(text or "").strip())
    try:
        parser = parsers[action]
    except KeyError as exc:
        raise ValueError(f"unsupported daily action: {action}") from exc
    return DailyCommand(action, parser(text))


class DailyCommandService:
    """Run daily command use cases without importing a host event or matcher."""

    def __init__(self, application) -> None:
        self.application = application

    def execute(
        self,
        context: CommandContext,
        command: DailyCommand,
        *,
        profile: dict[str, Any] | None = None,
    ) -> ReplyPlan:
        if command.action == "help":
            return _reply(_help(command.arguments))
        if not context.user_id:
            return _reply(message(("无法识别当前角色，请重新发送指令。",), reason="user_missing", subject="actor"))

        actor = DailyActor(
            f"{context.platform}:{context.account_id}",
            context.user_id,
        )
        operation_id = f"daily:{command.action}:{actor.namespace}:{actor.user_id}:{context.message_id or ''}"
        if command.action in {"claim", "confirm"} and not context.message_id:
            return _reply(message((explanation("request_missing"),), reason="request_missing", subject="operation"))

        try:
            if command.action == "overview":
                reply = self.application.read(actor, *command.arguments, profile=profile)
            elif command.action == "claim":
                reply = self.application.claim(actor, operation_id, command.arguments)
            elif command.action == "preview":
                reply = self.application.preview(actor, command.arguments)
            elif command.action == "confirm":
                reply = self.application.confirm(actor, operation_id, command.arguments)
            elif command.action == "cancel":
                reply = self.application.cancel(actor)
            else:
                reply = self.application.history(actor, command.arguments)
        except DomainError as exc:
            reason = str(exc.details.get("reason") or exc.code)
            subject = str(exc.details.get("subject") or "")
            reply = message(
                (explanation(reason),),
                buttons=(("记录", "修行领取记录"), ("今日", "今日修行")),
                reason=reason,
                subject=subject,
            )
        return _reply(reply)


def _help(category: str):
    sections = {
        "总览": ("今日修行：查看任务、宗门、宠物、活动、世界事件、悬赏、地图和洞府。", "分类后可附页码，例如：今日修行 活动 2。"),
        "领取": ("修行领取：领取任务、宗门、宠物、活动、魔修的已完成奖励。", "可指定来源，例如：修行领取 活动。悬赏、地图和洞府仍使用各自指令。", "修行领取记录：查询领取与追回结果，可附页码。"),
        "追回": ("修行追回：预览昨日未完成的悬赏、宗门和委托奖励。", "预览会列明费用和奖励；确认修行追回后结算，取消修行追回可取消尚未确认的预览。", "昨日没有保存资格记录的项目不能追回。"),
    }
    if category and category not in sections:
        return message(("修行帮助分类可选：总览、领取、追回。",))
    if category:
        return message(
            (f"修行帮助·{category}", *sections[category]),
            buttons=(("今日", "今日修行"), ("帮助", "修行帮助")),
        )
    return message(
        ("修行帮助", "今日修行汇总可参加、进行中和可领取的事项。"),
        links=tuple((key, f"修行帮助 {key}") for key in sections),
        buttons=(("今日", "今日修行"),),
    )


def daily_help_reply(category: str = "") -> ReplyPlan:
    return _reply(_help(category))


def _reply(content: TextReply) -> ReplyPlan:
    return ReplyPlan(content, intent=INTENT_MARKDOWN)


__all__ = ["DailyCommand", "DailyCommandService", "daily_help_reply", "parse_daily_command"]
