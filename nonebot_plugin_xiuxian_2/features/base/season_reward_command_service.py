from __future__ import annotations

import asyncio
import re
from dataclasses import dataclass
from typing import Any, Literal

from ...core.errors import DomainError
from ...core.messaging import TextReply
from ...core.ports.contracts import CommandContext
from ...core.result import INTENT_MARKDOWN, ReplyPlan
from ..daily.domain import DailyActor
from .season_reward_domain import period, rank_type, reject
from .season_reward_messages import claim_message, failure, history_message, snapshot_message, status_message


SeasonRewardAction = Literal["status", "claim", "history", "snapshot"]


@dataclass(frozen=True)
class SeasonRewardCommand:
    action: SeasonRewardAction
    arguments: tuple[Any, ...]


def parse(action: SeasonRewardAction, text: str) -> SeasonRewardCommand:
    parts = str(text or "").split()
    if action == "status" and len(parts) <= 1:
        arguments = (period(parts[0]) if parts else None,)
    elif action == "claim" and 1 <= len(parts) <= 2:
        arguments = (rank_type(parts[0]), period(parts[1]) if len(parts) == 2 else None)
    elif action == "history" and len(parts) <= 1:
        if parts and (not re.fullmatch(r"[1-9][0-9]{0,4}", parts[0]) or int(parts[0]) > 10000):
            reject("season_invalid_page")
        arguments = (int(parts[0]) if parts else 1,)
    elif action == "snapshot" and 1 <= len(parts) <= 2:
        arguments = (period(parts[0]), rank_type(parts[1]) if len(parts) == 2 else "讨伐")
    else:
        reject("season_invalid_arguments")
    return SeasonRewardCommand(action, arguments)


class SeasonRewardCommandService:
    """Run season reward commands from a normalized host context."""

    def __init__(self, application) -> None:
        self.application = application

    async def execute(self, context: CommandContext, command: SeasonRewardCommand) -> ReplyPlan:
        if not context.user_id:
            return _reply(TextReply(("无法识别当前角色，请重新发送指令。",), reason="user_missing", subject="actor"))
        actor = DailyActor(
            f"{context.platform}:{context.account_id}",
            context.user_id,
        )
        try:
            if command.action == "claim":
                if not context.message_id:
                    return _reply(failure("season_request_missing"))
                operation_id = f"season:{actor.namespace}:{actor.user_id}:{context.message_id}"
                result = await asyncio.to_thread(
                    self.application.claim,
                    actor,
                    operation_id,
                    *command.arguments,
                )
                content = claim_message(result)
            else:
                result = await asyncio.to_thread(
                    getattr(self.application, command.action),
                    actor,
                    *command.arguments,
                )
                content = {
                    "status": status_message,
                    "history": history_message,
                    "snapshot": snapshot_message,
                }[command.action](result)
        except DomainError as exc:
            reason = "operation_conflict" if "operation_id" in exc.details and exc.code == "conflict" else str(
                exc.details.get("reason") or exc.code
            )
            content = failure(reason, str(exc.details.get("subject") or ""))
        return _reply(content)


def _reply(content: TextReply) -> ReplyPlan:
    return ReplyPlan(content, intent=INTENT_MARKDOWN)


__all__ = ["SeasonRewardCommand", "SeasonRewardCommandService", "parse"]
